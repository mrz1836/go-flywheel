package workers

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	flywheel "github.com/mrz1836/go-flywheel"
)

// maxRedirects is how many redirects the standard client follows when it is not
// told otherwise.
const maxRedirects = 10

// guardRedirects returns doer so that it sends a request that holds a secret to no
// other origin. The standard client would: it keeps every header on a redirect to
// another host but the few it knows to be credentials. The guarded client is a
// copy, so the caller's is not changed. A doer that is not an *http.Client cannot
// be guarded, and is returned as it is. storedURL is the URL as the job holds it.
func guardRedirects(doer flywheel.HTTPDoer, storedURL string) flywheel.HTTPDoer {
	client, ok := doer.(*http.Client)
	if !ok {
		if doer != flywheel.DefaultHTTPDoer() {
			return doer
		}
		client = http.DefaultClient
	}
	guarded, check := *client, client.CheckRedirect
	guarded.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		// The client's own check comes first: one that follows no redirect sends
		// nothing on, so there is nothing to refuse, and one that changes the
		// address is held to the address it chose.
		if check != nil {
			if err := check(req, via); err != nil {
				return err
			}
		} else if len(via) >= maxRedirects {
			return errors.New("stopped after 10 redirects")
		}
		first := via[0].URL
		if sameOrigin(first, req.URL) {
			return nil
		}
		// The new origin can show a host that is itself a secret, as a redirect from
		// http to https does.
		if !strings.Contains(storedURL, first.Host) {
			return &redirectError{to: "another scheme, host or port"}
		}
		return &redirectError{to: req.URL.Scheme + "://" + req.URL.Host}
	}
	return &guarded
}

// sameOrigin reports whether a and b have one scheme, host and port.
func sameOrigin(a, b *url.URL) bool {
	return a.Scheme == b.Scheme && strings.EqualFold(a.Hostname(), b.Hostname()) && portOf(a) == portOf(b)
}

// portOf returns the port u is served on.
func portOf(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

// redirectError is a redirect that a request holding a secret did not follow. It
// is transient, as other failures of a request are.
type redirectError struct{ to string }

// Error names where the redirect led, without its path, and what to do.
func (e *redirectError) Error() string {
	return "refused a redirect to " + e.to + ": the request holds a secret, so set url to the address it should go to"
}

// hideURL returns err with storedURL in place of the URL that was called, for a
// URL that holds a secret. Masking is not enough there: it skips a short value, and
// an error may show a part of a URL, such as its host. So the text gives one of a
// few known reasons, and nothing that err wraps can be had. What a Doer asks of the
// Runner by its error still holds.
func hideURL(err error, storedURL string) error {
	var hidden error = &hiddenError{reason: failureReason(err), err: err}
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		hidden = &url.Error{Op: urlErr.Op, URL: storedURL, Err: hidden}
	}
	if _, ok := errors.AsType[*flywheel.CancelError](err); ok {
		return flywheel.Cancel(hidden)
	}
	if snooze, ok := errors.AsType[*flywheel.SnoozeError](err); ok {
		return snooze
	}
	if _, ok := errors.AsType[*flywheel.PermanentError](err); ok {
		return flywheel.Permanent(hidden)
	}
	return hidden
}

// failureReason says why a request failed, in words that hold no part of its URL.
func failureReason(err error) string {
	for _, known := range []error{
		context.DeadlineExceeded, context.Canceled, http.ErrSchemeMismatch, io.EOF, io.ErrUnexpectedEOF,
	} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	if refused, ok := errors.AsType[*redirectError](err); ok {
		return refused.Error()
	}
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok {
		if dnsErr.IsNotFound {
			return "no such host"
		}
		return "the host could not be looked up"
	}
	if sysErr, ok := errors.AsType[*os.SyscallError](err); ok {
		return sysErr.Error()
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return "the server's certificate could not be verified"
	}
	if isTimeout(err) {
		return "timed out"
	}
	return "request failed; the cause is left out, because it may show the address, which holds a secret"
}

// isTimeout reports whether err calls itself a timeout, as a net.Error does.
func isTimeout(err error) bool {
	netErr, ok := errors.AsType[net.Error](err)
	return ok && netErr.Timeout()
}

// hiddenError stands for an error that would show a URL that holds a secret, in its
// text or in what it wraps.
type hiddenError struct {
	reason string
	err    error
}

// Error returns the reason alone.
func (e *hiddenError) Error() string { return e.reason }

// Is lets errors.Is ask what the error wraps, which hands nothing out.
func (e *hiddenError) Is(target error) bool { return errors.Is(e.err, target) }

// Timeout is what a *url.Error around this one asks to answer its own Timeout.
func (e *hiddenError) Timeout() bool { return isTimeout(e.err) }
