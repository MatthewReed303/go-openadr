// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/otfabric/go-openadr/internal/guard"
)

// gate bounds the calls of one kind of the application's code that the
// VTN makes on a goroutine of its own and gives up on at a bound of its
// own (see boundedCall), by owner: while a call of an owner that was given
// up on has not returned, no other call of that owner is made, so that a
// call that never returns costs one goroutine, not one per call, and holds
// up the calls of its owner only. A gate whose most is above zero also
// bounds the calls given up on that have not returned, of all owners
// together: at most most; past that, no call is made of an owner that has
// none of them. A gate whose most is zero has one owner, "": the calls of
// all are held up by one.
type gate struct {
	most  int
	mu    sync.Mutex
	stuck map[string]int
	total int
}

// admit reports whether a call of owner may be made.
func (g *gate) admit(owner string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.most <= 0 {
		owner = ""
	}
	return g.stuck[owner] <= 0 && (g.most <= 0 || g.total < g.most)
}

// abandoned accounts for a call of owner that was given up on and has not
// returned.
func (g *gate) abandoned(owner string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.most <= 0 {
		owner = ""
	}
	if g.stuck == nil {
		g.stuck = map[string]int{}
	}
	// The call may have returned already, and said so first: the counts
	// come right either way.
	if g.stuck[owner]++; g.stuck[owner] == 0 {
		delete(g.stuck, owner)
	}
	g.total++
}

// returned accounts for a call of owner given up on that has returned.
func (g *gate) returned(owner string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.most <= 0 {
		owner = ""
	}
	if g.stuck == nil {
		g.stuck = map[string]int{}
	}
	if g.stuck[owner]--; g.stuck[owner] == 0 {
		delete(g.stuck, owner)
	}
	g.total--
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

// boundedCall calls f, the application's code that callback names, for
// owner, on a goroutine of its own, and waits for it until ctx ends: the
// bound of the library, never only the caller's. g refuses the call while
// an earlier one of the owner that was abandoned still runs (see gate). f
// must not touch what the caller keeps: it returns what it has to say.
func boundedCall[T any](s *Server, g *gate, owner string, ctx context.Context, callback string, f func(ctx context.Context) T) (T, callOutcome) {
	var zero T
	if !g.admit(owner) {
		return zero, callRefused
	}
	// 0: running, 1: returned, 2: abandoned.
	var state atomic.Int32
	v, fail, ok := guard.Within(ctx, callback, func() T {
		defer func() {
			if !state.CompareAndSwap(0, 1) {
				// It was abandoned: the next call may be made.
				g.returned(owner)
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
			g.abandoned(owner)
		}
		s.stats.abandoned.Add(1)
		return zero, callAbandoned
	}
	return v, callReturned
}
