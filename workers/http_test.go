package workers_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// httpJob wraps args in the Job shape HTTPWorker.Work expects.
func httpJob(a workers.HTTPArgs) *flywheel.Job[workers.HTTPArgs] {
	return &flywheel.Job[workers.HTTPArgs]{Kind: workers.HTTPKind, Args: a}
}

func TestHTTPWorkerSuccessCapturesStatusAndBody(t *testing.T) {
	t.Parallel()
	doer := flywheel.NewFakeHTTPDoer().StubURL("https://x.test/ping", http.StatusOK, "pong")
	res, err := workers.HTTPWorker{Doer: doer}.Work(context.Background(), httpJob(workers.HTTPArgs{URL: "https://x.test/ping"}))
	require.NoError(t, err)

	out := res.Output.(workers.HTTPOutput)
	assert.Equal(t, http.StatusOK, out.Status)
	assert.Equal(t, "pong", out.Body)
}

func TestHTTPWorkerNonSuccessStatusIsError(t *testing.T) {
	t.Parallel()
	doer := flywheel.NewFakeHTTPDoer().StubURL("https://x.test/bad", http.StatusInternalServerError, "boom")
	res, err := workers.HTTPWorker{Doer: doer}.Work(context.Background(), httpJob(workers.HTTPArgs{URL: "https://x.test/bad"}))
	require.Error(t, err)
	assert.Equal(t, http.StatusInternalServerError, res.Output.(workers.HTTPOutput).Status, "the status is captured even on failure")
}

func TestHTTPWorkerCustomSuccessStatus(t *testing.T) {
	t.Parallel()
	doer := flywheel.NewFakeHTTPDoer().StubURL("https://x.test/created", http.StatusCreated, "")
	_, err := workers.HTTPWorker{Doer: doer}.Work(context.Background(),
		httpJob(workers.HTTPArgs{URL: "https://x.test/created", SuccessStatus: []int{http.StatusCreated}}))
	require.NoError(t, err, "201 is success when listed in SuccessStatus")
}

func TestHTTPWorkerTransportErrorIsError(t *testing.T) {
	t.Parallel()
	doer := flywheel.NewFakeHTTPDoer().StubError("https://x.test/down", errors.New("connection refused"))
	_, err := workers.HTTPWorker{Doer: doer}.Work(context.Background(), httpJob(workers.HTTPArgs{URL: "https://x.test/down"}))
	require.Error(t, err)
}

func TestHTTPWorkerRequiresURL(t *testing.T) {
	t.Parallel()
	_, err := workers.HTTPWorker{}.Work(context.Background(), httpJob(workers.HTTPArgs{}))
	require.Error(t, err)
}

func TestHTTPWorkerSendsRequestAndUsesDefaultDoer(t *testing.T) {
	t.Parallel()
	var gotMethod, gotHeader, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotHeader = r.Header.Get("X-Test")
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	// A nil Doer falls back to the default real HTTP client.
	res, err := workers.HTTPWorker{}.Work(context.Background(), httpJob(workers.HTTPArgs{
		Method:  http.MethodPost,
		URL:     srv.URL,
		Headers: map[string]string{"X-Test": "v"},
		Body:    "payload",
	}))
	require.NoError(t, err)
	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "v", gotHeader)
	assert.Equal(t, "payload", gotBody)
	assert.Equal(t, "ok", res.Output.(workers.HTTPOutput).Body)
}

// deadlineDoer answers 200 and records how long the request had left.
type deadlineDoer struct {
	left    time.Duration
	bounded bool
}

// Do implements flywheel.HTTPDoer.
func (d *deadlineDoer) Do(req *http.Request) (*http.Response, error) {
	var at time.Time
	if at, d.bounded = req.Context().Deadline(); d.bounded {
		d.left = time.Until(at)
	}
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// TestHTTPWorkerDefaultTimeout proves a request nothing else bounds gets the
// worker's five minutes, and that a timeout set anywhere else (the job's args,
// the job, or the runner) replaces it, a longer one included.
func TestHTTPWorkerDefaultTimeout(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		argsSeconds   int
		job           time.Duration
		runnerDefault time.Duration
		want          time.Duration
	}{
		"nothing set":              {want: 5 * time.Minute},
		"longer in the args":       {argsSeconds: 1800, want: 30 * time.Minute},
		"shorter in the args":      {argsSeconds: 60, want: time.Minute},
		"longer on the job":        {job: 20 * time.Minute, want: 20 * time.Minute},
		"longer on the runner":     {runnerDefault: time.Hour, want: time.Hour},
		"job over runner":          {job: 40 * time.Minute, runnerDefault: time.Minute, want: 40 * time.Minute},
		"args within the runner's": {argsSeconds: 1800, runnerDefault: time.Hour, want: 30 * time.Minute},
		"args over the runner's":   {argsSeconds: 1800, runnerDefault: 10 * time.Minute, want: 10 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newRunnerDB(t)
			doer := &deadlineDoer{}
			reg := flywheel.NewRegistry()
			flywheel.Register(reg, workers.HTTPWorker{Doer: doer})
			runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
				DB: db, Driver: flywheel.NewSQLiteDriver(db), Registry: reg,
				Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1, DefaultTimeout: tc.runnerDefault,
			})
			require.NoError(t, err)
			_, err = flywheel.Insert(t.Context(), flywheel.NewClient(db),
				workers.HTTPArgs{URL: "https://x.test/slow", TimeoutSeconds: tc.argsSeconds}, flywheel.InsertOpts{Timeout: tc.job})
			require.NoError(t, err)
			require.NoError(t, runner.RunUntilIdle(t.Context()))
			require.True(t, doer.bounded, "the request has a deadline")
			assert.LessOrEqual(t, doer.left, tc.want)
			assert.Greater(t, doer.left, tc.want-50*time.Second, "the deadline is the one that applies")
		})
	}
}
