// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/internal/decide"
)

// Limiter decides whether a VTN takes a request now. It is asked once for
// every request of a client the VTN has identified and found entitled to
// the operation: a request without a valid token, or without the scope,
// is refused before, and costs a Limiter nothing.
//
// Implementations must be safe for concurrent use, and must not block: a
// request that has to wait is refused, with the time to wait. Allow runs on
// a goroutine of its own while the request waits for it, at most
// Config.DecisionTimeout: one that has not returned by then, or that is not
// called because as many of its calls run as the VTN lets run, refuses the
// request with 503 (ErrDecisionTimedOut), and is counted
// (Server.DecisionStats). One that panics or calls runtime.Goexit refuses
// the request with 500, and is logged.
type Limiter interface {
	// Allow reports whether the request is taken. clientID is the client
	// of the token, and empty for a client that did not authenticate, on a
	// VTN that allows that. op is the operation, as Metrics names it
	// ("GET /events/{id}"). When it returns false, retryAfter is how long
	// the client is told to wait; zero tells it nothing.
	Allow(clientID, op string) (ok bool, retryAfter time.Duration)
}

// limited answers a request the limiter refuses, and reports that it did.
func (s *Server) limited(w http.ResponseWriter, r *http.Request, id auth.Identity) bool {
	if s.limiter == nil {
		return false
	}
	type answer struct {
		ok   bool
		wait time.Duration
	}
	op := r.Pattern
	a, fail, out := decide.Call(r.Context(), s.limiterHook, s.decisionTimeout, decide.Source(r.RemoteAddr), func(context.Context) answer {
		ok, wait := s.limiter.Allow(id.ClientID, op)
		return answer{ok, wait}
	})
	switch out {
	case decide.Returned:
	case decide.Failed:
		// A Limiter that panics takes nothing.
		classify(r, OutcomeLimited, fail)
		s.logger.Report(fail)
		s.problem(w, r, http.StatusInternalServerError, "")
		return true
	case decide.TimedOut, decide.NotCalled:
		classify(r, OutcomeDecisionTimedOut, ErrDecisionTimedOut)
		s.problem(w, r, http.StatusServiceUnavailable, "")
		return true
	case decide.Ended:
		classify(r, OutcomeDecisionEnded, ErrDecisionEnded)
		s.problem(w, r, http.StatusServiceUnavailable, "")
		return true
	}
	ok, wait := a.ok, a.wait
	if ok {
		classify(r, OutcomeAnswered, nil)
		return false
	}
	classify(r, OutcomeLimited, nil)
	if wait > 0 {
		// Whole seconds, rounded up: a client that comes back a moment
		// early is refused again.
		// In int64: an int of 32 bits wraps at 68 years.
		w.Header().Set("Retry-After", strconv.FormatInt(int64(math.Ceil(wait.Seconds())), 10))
	}
	s.problem(w, r, http.StatusTooManyRequests, "too many requests; slow down")
	return true
}

// RateLimiter is a Limiter that gives each client a budget of requests: a
// token bucket per client ID. All clients that do not authenticate share
// one bucket.
type RateLimiter struct {
	rate  float64 // tokens per second
	burst float64

	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
	swept   time.Time
}

type bucket struct {
	tokens float64
	at     time.Time
}

// NewRateLimiter returns a Limiter that lets each client make perSecond
// requests a second on average, and burst at once after a quiet time. A
// burst below 1 is 1. A perSecond of 0 or less, or NaN, takes no request;
// +Inf takes every request.
//
// It is a guard against a client that has gone wrong, a loop without a
// pause, not a defence against an attack: it counts requests of clients it
// knows, after their token was checked. What arrives without a valid token
// is for a gateway before the VTN to limit.
func NewRateLimiter(perSecond float64, burst int) *RateLimiter {
	if burst < 1 {
		burst = 1
	}
	if math.IsNaN(perSecond) {
		perSecond = 0
	}
	return &RateLimiter{rate: perSecond, burst: float64(burst), buckets: map[string]*bucket{}, now: time.Now}
}

// Allow implements Limiter.
func (l *RateLimiter) Allow(clientID, _ string) (bool, time.Duration) {
	if l.rate <= 0 {
		return false, 0
	}
	if math.IsInf(l.rate, 1) {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b := l.buckets[clientID]
	if b == nil {
		b = &bucket{tokens: l.burst, at: now}
		l.buckets[clientID] = b
	}
	b.tokens = math.Min(l.burst, b.tokens+now.Sub(b.at).Seconds()*l.rate)
	b.at = now
	l.sweep(now)
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, seconds((1 - b.tokens) / l.rate)
}

// seconds converts a number of seconds to a Duration, which holds 292
// years: beyond that, the conversion of a float to an integer is not
// defined, and on some processors negative.
func seconds(s float64) time.Duration {
	if s >= math.MaxInt64/float64(time.Second) {
		return math.MaxInt64
	}
	return time.Duration(s * float64(time.Second))
}

// sweep forgets, now and then, the clients whose bucket is full again: a
// client that is not heard of costs no memory. The caller holds the lock.
func (l *RateLimiter) sweep(now time.Time) {
	full := seconds(l.burst / l.rate)
	period := time.Duration(math.MaxInt64)
	if full < period-time.Minute {
		period = full + time.Minute
	}
	if now.Sub(l.swept) < period {
		return
	}
	l.swept = now
	for id, b := range l.buckets {
		if now.Sub(b.at) > full {
			delete(l.buckets, id)
		}
	}
}
