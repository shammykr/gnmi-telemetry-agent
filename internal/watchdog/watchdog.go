// Package watchdog supervises a long-running worker goroutine. It restarts
// the worker when it returns, panics, or stops heartbeating (hung), and
// reports health over HTTP.
package watchdog

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"
)

// Worker is supervised code. It must call beat regularly while healthy and
// should return when ctx is cancelled.
type Worker func(ctx context.Context, beat func()) error

// Supervisor runs and restarts one Worker.
type Supervisor struct {
	Name    string
	Worker  Worker
	Timeout time.Duration // heartbeat age after which the worker counts as hung
	Backoff time.Duration // delay before a restart

	gen      atomic.Int64 // current worker generation
	lastBeat atomic.Int64 // unix nanos of the last heartbeat from the current generation
	restarts atomic.Int64

	mu         sync.Mutex
	lastReason string
	lastAt     time.Time
}

// Restarts returns how many times the worker has been restarted.
func (s *Supervisor) Restarts() int64 { return s.restarts.Load() }

// Run supervises until ctx is cancelled.
func (s *Supervisor) Run(ctx context.Context) {
	check := time.NewTicker(s.Timeout / 4)
	defer check.Stop()
	for ctx.Err() == nil {
		gen := s.gen.Add(1)
		s.lastBeat.Store(time.Now().UnixNano())
		wctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("watchdog: %s panicked: %v\n%s", s.Name, r, debug.Stack())
					done <- fmt.Errorf("panic: %v", r)
				}
			}()
			done <- s.Worker(wctx, func() {
				if s.gen.Load() == gen { // ignore beats from an abandoned generation
					s.lastBeat.Store(time.Now().UnixNano())
				}
			})
		}()

		reason := s.wait(ctx, done, check.C)
		cancel() // a hung worker may never see this; it is abandoned and its beats ignored
		if ctx.Err() != nil {
			return
		}
		s.restarts.Add(1)
		s.mu.Lock()
		s.lastReason, s.lastAt = reason, time.Now()
		s.mu.Unlock()
		log.Printf("watchdog: %s %s; restarting in %v (restart #%d)", s.Name, reason, s.Backoff, s.restarts.Load())
		select {
		case <-ctx.Done():
			return
		case <-time.After(s.Backoff):
		}
	}
}

// wait blocks until the worker exits, hangs, or ctx is cancelled, and returns why.
func (s *Supervisor) wait(ctx context.Context, done <-chan error, check <-chan time.Time) string {
	for {
		select {
		case <-ctx.Done():
			return "stopped"
		case err := <-done:
			return fmt.Sprintf("exited: %v", err)
		case <-check:
			if age := s.beatAge(); age > s.Timeout {
				return fmt.Sprintf("hung: no heartbeat for %v", age.Round(time.Millisecond))
			}
		}
	}
}

func (s *Supervisor) beatAge() time.Duration {
	return time.Since(time.Unix(0, s.lastBeat.Load()))
}

// Healthy reports whether the worker heartbeated within Timeout.
func (s *Supervisor) Healthy() bool { return s.beatAge() <= s.Timeout }

// HealthHandler serves /healthz: 200 when healthy, 503 otherwise, with a JSON body.
func (s *Supervisor) HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		body := map[string]any{
			"worker":                s.Name,
			"generation":            s.gen.Load(),
			"restarts":              s.restarts.Load(),
			"last_heartbeat_age_ms": s.beatAge().Milliseconds(),
			"heartbeat_timeout_ms":  s.Timeout.Milliseconds(),
		}
		if s.lastReason != "" {
			body["last_restart_reason"] = s.lastReason
			body["last_restart_at"] = s.lastAt.Format(time.RFC3339)
		}
		s.mu.Unlock()
		code := http.StatusOK
		body["status"] = "ok"
		if !s.Healthy() {
			code = http.StatusServiceUnavailable
			body["status"] = "unhealthy"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	})
}
