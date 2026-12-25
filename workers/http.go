package workers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/secretref"
)

// HTTPKind is the job kind HTTPWorker handles.
const HTTPKind = "http"

// defaultHTTPTimeout bounds a request when neither its args nor its attempt sets
// a timeout.
const defaultHTTPTimeout = 5 * time.Minute

// HTTPArgs is the JSON payload for an http job: the request to make and what
// counts as success.
type HTTPArgs struct {
	// Method is the HTTP method. Empty defaults to GET.
	Method string `json:"method,omitempty"`
	// URL is the request URL (required).
	URL string `json:"url"`
	// Headers are request headers to set.
	Headers map[string]string `json:"headers,omitempty"`
	// Body, when non-empty, is the request body.
	Body string `json:"body,omitempty"`
	// TimeoutSeconds, when > 0, bounds the request, in place of HTTPWorker's
	// default. The attempt's own timeout (InsertOpts.Timeout or
	// RunnerConfig.DefaultTimeout) still applies: the shorter of the two ends it.
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
	// SuccessStatus lists the status codes treated as success. Empty means any
	// 2xx.
	SuccessStatus []int `json:"success_status,omitempty"`
}

// Kind names the http job kind so flywheel.Insert/Enqueue can target it.
func (HTTPArgs) Kind() string { return HTTPKind }

// HTTPOutput is the structured Result.Output HTTPWorker persists to
// job_runs.output: the response status, captured (capped) body, and timing.
type HTTPOutput struct {
	Status     int    `json:"status"`
	Body       string `json:"body"`
	DurationMs int64  `json:"duration_ms"`
}

// HTTPWorker calls a URL durably: it records the response status, body, and timing
// into the audit trail and turns a non-success status or transport error into a
// retryable error so flywheel's backoff applies. It reuses flywheel's HTTPDoer
// seam, so it is testable with flywheel.FakeHTTPDoer.
//
// A request that nothing else bounds is given five minutes, so a server that
// accepts the connection and never answers cannot hold the slot for good. A
// timeout set anywhere replaces that default, a longer one included:
// HTTPArgs.TimeoutSeconds, or a deadline the attempt already has from the job's
// InsertOpts.Timeout or the runner's DefaultTimeout.
type HTTPWorker struct {
	// Doer performs the request. Nil uses flywheel.DefaultHTTPDoer(). With Secrets
	// set, one that is neither that nor an *http.Client must itself refuse to follow
	// a redirect to another scheme, host or port: it is given the values, and the
	// worker cannot see where it sends them.
	Doer flywheel.HTTPDoer
	// MaxBodyBytes caps the captured response body stored in HTTPOutput. Zero uses
	// a 64 KiB default.
	MaxBodyBytes int
	// Secrets resolves the ${secret:NAME} references in the job's URL, header values
	// and body when an attempt starts, and masks their values in the body and the
	// error it records. An error shows the URL as the job holds it, and only a
	// general reason when that has a reference. The text of a panic in the Doer is
	// masked too. When the URL has a reference it is left out, unless the panic is an
	// error of the Go runtime, such as a nil map write. A request that holds a value
	// does not follow a redirect to another scheme, host or port: the attempt fails,
	// and names the origin to put in the URL. Nil leaves references as they are and
	// masks nothing.
	Secrets *Secrets
}

// Kind names the http job kind.
func (HTTPWorker) Kind() string { return HTTPKind }

// Work performs the request and captures its outcome. A non-success status or a
// transport error is returned as an error (recorded on the run row); the status
// and captured body are always present in Result.Output. Args that make no valid
// request, such as a missing URL, are a permanent failure. A URL that refers to a
// secret and is not valid is retried instead, since a repaired secret may mend it.
func (w HTTPWorker) Work(ctx context.Context, job *flywheel.Job[HTTPArgs]) (flywheel.Result, error) {
	a := job.Args
	if a.URL == "" {
		return flywheel.Result{}, flywheel.Permanent(errors.New("http: url is required"))
	}
	held, err := w.Secrets.resolve(&a.Headers, &a.URL, &a.Body)
	if err != nil {
		return flywheel.Result{}, fmt.Errorf("http: %w", err)
	}
	// An error shows the URL as the job holds it, never the one that is called.
	storedURL := job.Args.URL
	names, _ := secretref.Names(storedURL)
	secretURL := held.used && len(names) > 0
	if w.Secrets != nil {
		// The Runner records the text of a panic in the Doer, or in the body it returned.
		defer func() {
			if value := recover(); value != nil {
				panic(maskPanic(value, held, secretURL))
			}
		}()
	}

	method := a.Method
	if method == "" {
		method = http.MethodGet
	}
	timeout := time.Duration(a.TimeoutSeconds) * time.Second
	if _, bounded := ctx.Deadline(); timeout <= 0 && !bounded {
		timeout = defaultHTTPTimeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	var body io.Reader
	if a.Body != "" {
		body = strings.NewReader(a.Body)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.URL, body) //nolint:gosec // HTTPWorker intentionally calls operator-configured URLs
	if err != nil {
		if _, invalidURL := errors.AsType[*url.Error](err); invalidURL && secretURL {
			return flywheel.Result{}, errors.New("http: url is not valid once its secrets are in place")
		}
		return flywheel.Result{}, held.maskError(flywheel.Permanent(fmt.Errorf("http: build request: %w", err)))
	}
	for k, v := range a.Headers {
		req.Header.Set(k, v)
	}

	doer := w.Doer
	if doer == nil {
		doer = flywheel.DefaultHTTPDoer()
	}
	if held.used {
		doer = guardRedirects(doer, storedURL)
	}

	start := time.Now()
	resp, err := doer.Do(req)
	if err != nil {
		// The client's error for a refused redirect shows the whole new address.
		if _, refused := errors.AsType[*redirectError](err); refused || secretURL {
			err = hideURL(err, storedURL)
		}
		return flywheel.Result{}, held.maskError(fmt.Errorf("http: %s %s: %w", method, storedURL, err))
	}
	defer func() { _ = resp.Body.Close() }()

	maxBody := w.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxOutputBytes
	}
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(held.captureLimit(maxBody))))
	if readErr != nil {
		if secretURL {
			readErr = hideURL(readErr, storedURL)
		}
		return flywheel.Result{}, held.maskError(fmt.Errorf("http: read body from %s: %w", storedURL, readErr))
	}
	out := HTTPOutput{
		Status:     resp.StatusCode,
		Body:       held.mask(string(bodyBytes), maxBody),
		DurationMs: time.Since(start).Milliseconds(),
	}
	res := flywheel.Result{Output: out}

	if !isSuccessStatus(resp.StatusCode, a.SuccessStatus) {
		return res, held.maskError(fmt.Errorf("http: %s %s returned status %d", method, storedURL, resp.StatusCode))
	}
	return res, nil
}

// maskPanic returns what a panic of the host's client goes on with: value itself, or
// its masked text when that would show a secret. For a URL that holds a secret,
// masking is not enough, as hideURL says, so the text is left out. The exceptions
// are http.ErrAbortHandler and an error of the Go runtime, such as a nil map write.
func maskPanic(value any, held attemptSecrets, secretURL bool) any {
	if secretURL && !isOfRuntime(value) && value != http.ErrAbortHandler {
		return "the text is left out, because it may show the address, which holds a secret"
	}
	text := fmt.Sprint(value)
	if masked := held.replace(text, len(text), false); masked != text {
		return masked
	}
	return value
}

// isOfRuntime reports whether value is a runtime.Error of a type that package runtime
// declares. A host's type can be a runtime.Error too, with any text.
func isOfRuntime(value any) bool {
	if _, ok := value.(runtime.Error); !ok {
		return false
	}
	declared := reflect.TypeOf(value)
	if declared.Kind() == reflect.Pointer {
		declared = declared.Elem()
	}
	return declared.PkgPath() == "runtime"
}

// isSuccessStatus reports whether status counts as success: a member of the
// explicit success list, or any 2xx when the list is empty.
func isSuccessStatus(status int, success []int) bool {
	if len(success) == 0 {
		return status >= http.StatusOK && status < http.StatusMultipleChoices
	}
	return slices.Contains(success, status)
}
