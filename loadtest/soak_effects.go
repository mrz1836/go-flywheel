//go:build loadtest && unix

package loadtest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// effectsEndpoint is the soak's fake external system: an HTTP endpoint in the
// supervisor that applies each effect once per idempotency key, as a payment
// provider or a mail API does, and remembers every call.
//
// It lives in the supervisor, which no fault ever kills, so like a real external
// API it is never down while the workers and the database fail around it. What
// it records is the evidence for the effects-once check: which keys each job
// sent, and how often.
type effectsEndpoint struct {
	srv *http.Server
	url string

	mu      sync.Mutex
	byJob   map[string]*effectRecord
	calls   int64
	replays int64
}

// The headers a worker sends with each effect.
const (
	idempotencyKeyHeader = "Idempotency-Key"
	effectJobHeader      = "X-Job-Id"
)

// startEffects starts the endpoint on a loopback port.
func startEffects() (*effectsEndpoint, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("loadtest: listen for effects: %w", err)
	}
	e := &effectsEndpoint{byJob: map[string]*effectRecord{}, url: "http://" + ln.Addr().String() + "/effect"}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /effect", e.handle)
	e.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = e.srv.Serve(ln) }()
	return e, nil
}

// handle applies one effect, or answers a repeat from the record.
func (e *effectsEndpoint) handle(w http.ResponseWriter, r *http.Request) {
	key, job := r.Header.Get(idempotencyKeyHeader), r.Header.Get(effectJobHeader)
	if key == "" || job == "" {
		http.Error(w, "an effect needs an Idempotency-Key and an X-Job-Id", http.StatusBadRequest)
		return
	}
	e.mu.Lock()
	e.calls++
	rec := e.byJob[job]
	status := http.StatusCreated
	switch {
	case rec == nil:
		e.byJob[job] = &effectRecord{key: key, calls: 1}
	case rec.key == key:
		rec.calls++
		e.replays++
		status = http.StatusOK
	default:
		rec.calls++
		known := false
		for _, k := range rec.extra {
			if k == key {
				known = true
			}
		}
		if known {
			e.replays++
			status = http.StatusOK
		} else {
			rec.extra = append(rec.extra, key)
		}
	}
	e.mu.Unlock()
	w.WriteHeader(status)
}

// summary counts the endpoint's traffic.
func (e *effectsEndpoint) summary() SoakEffects {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := SoakEffects{Jobs: int64(len(e.byJob)), Calls: e.calls, Replays: e.replays}
	for _, r := range e.byJob {
		s.Keys += 1 + int64(len(r.extra))
	}
	return s
}

// records returns the per-job records. Call it once every worker has stopped.
func (e *effectsEndpoint) records() map[string]*effectRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.byJob
}

// close stops the endpoint.
func (e *effectsEndpoint) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = e.srv.Shutdown(ctx)
}

// effectsClient is a worker's side of the endpoint.
type effectsClient struct {
	url  string
	http *http.Client
}

// errEffectRefused is a call the endpoint answered with neither success code.
var errEffectRefused = errors.New("the effects endpoint refused the call")

// call sends one effect, retrying until the endpoint answers. The endpoint is
// never down, so a failure here is a network blip on the loopback, and retrying
// with the same key is exactly what a worker does with a real provider.
func (c *effectsClient) call(ctx context.Context, jobID, key string) error {
	backoff := 50 * time.Millisecond
	for {
		err := c.once(ctx, jobID, key)
		if err == nil || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("loadtest: call the effects endpoint: %w", ctx.Err())
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, time.Second)
	}
}

// once sends one effect.
func (c *effectsClient) once(ctx context.Context, jobID, key string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(nil))
	if err != nil {
		return fmt.Errorf("loadtest: build an effect request: %w", err)
	}
	req.Header.Set(idempotencyKeyHeader, key)
	req.Header.Set(effectJobHeader, jobID)
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("loadtest: call the effects endpoint: %w", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("loadtest: effects endpoint answered %d: %w", resp.StatusCode, errEffectRefused)
	}
	return nil
}
