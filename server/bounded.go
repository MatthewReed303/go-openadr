// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"sync/atomic"

	"github.com/otfabric/go-openadr/internal/guard"
)

// gate bounds the calls of one kind of the application's code that the
// VTN makes on a goroutine of its own and gives up on at a bound of its
// own (see boundedCall): while one it gave up on has not returned, no
// other is made, so that a call that never returns costs one goroutine,
// not one per call.
type gate struct {
	stuck atomic.Int32
}

// callOutcome is what became of a bounded call.
type callOutcome int

const (
	// callReturned: the call returned in time.
	callReturned callOutcome = iota
	// callFailed: the call panicked or called runtime.Goexit; it is
	// logged.
	callFailed
	// callAbandoned: the call did not return before ctx ended; it is
	// counted (ServerStats.AbandonedCalls) and keeps its goroutine until
	// it returns.
	callAbandoned
	// callRefused: the call was not made, because one before it that was
	// abandoned has not returned yet.
	callRefused
)

// boundedCall calls f, the application's code that callback names, on a
// goroutine of its own, and waits for it until ctx ends: the bound of the
// library, never only the caller's. g refuses the call while an earlier
// one of its kind that was abandoned still runs. f must not touch what the
// caller keeps: it returns what it has to say.
func boundedCall[T any](s *Server, g *gate, ctx context.Context, callback string, f func(ctx context.Context) T) (T, callOutcome) {
	var zero T
	if g.stuck.Load() > 0 {
		return zero, callRefused
	}
	// 0: running, 1: returned, 2: abandoned.
	var state atomic.Int32
	v, fail, ok := guard.Within(ctx, callback, func() T {
		defer func() {
			if !state.CompareAndSwap(0, 1) {
				// It was abandoned: the next call may be made.
				g.stuck.Add(-1)
			}
		}()
		return f(ctx)
	})
	switch {
	case fail != nil:
		s.reportLater(fail)
		return zero, callFailed
	case !ok:
		if state.CompareAndSwap(0, 2) {
			g.stuck.Add(1)
		}
		s.stats.abandoned.Add(1)
		return zero, callAbandoned
	}
	return v, callReturned
}
