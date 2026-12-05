// SPDX-License-Identifier: MIT

// Package decide calls a decision hook of the application (an Authorizer,
// a Validator, a Limiter, a verification of a callback URL) with a bound of
// the module's, whatever the context of the request it decides for.
//
// Each call runs on a goroutine of its own and takes a slot of its hook's
// Admission from when it starts until it returns, also when the caller has
// stopped waiting for it: a call that never returns keeps its slot, and is
// not replaced. One source (the network address of a client) holds at most
// a share of the slots, strictly less than all of them. A call that finds
// no slot waits for one within the same bound, and is not made when none
// frees in time. A call the caller
// stopped waiting for is abandoned, and its answer, when it comes, is
// discarded and counted (Late). A decision that cannot be had (the hook did
// not return in time, was not called, panicked or called runtime.Goexit)
// is for the caller to refuse: a failed decision never authorizes.
package decide

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-openadr/internal/appframe"
	"github.com/otfabric/go-openadr/internal/guard"
)

// Admission bounds the calls of one hook that run at once: Most in all, and
// Share of one source. The zero Admission is not usable; use NewAdmission.
type Admission struct {
	most, share int

	mu       sync.Mutex
	total    int
	bySource map[string]int
	// freed is closed, and replaced, when a slot is given back while
	// waiting calls wait for one.
	freed   chan struct{}
	waiting int
}

// NewAdmission returns an Admission of most calls in all (at least 2) and
// share of one source, at least 1 and less than most.
func NewAdmission(most, share int) *Admission {
	most = max(most, 2)
	share = min(max(share, 1), most-1)
	return &Admission{most: most, share: share, bySource: map[string]int{}, freed: make(chan struct{})}
}

// take takes a slot for a call of source, waiting for one until ctx ends,
// and reports whether it did.
func (a *Admission) take(ctx context.Context, source string) bool {
	for {
		a.mu.Lock()
		if a.total < a.most && a.bySource[source] < a.share {
			a.total++
			a.bySource[source]++
			a.mu.Unlock()
			return true
		}
		freed := a.freed
		a.waiting++
		a.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
		}
		a.mu.Lock()
		a.waiting--
		a.mu.Unlock()
		if ctx.Err() != nil {
			return false
		}
	}
}

// give gives back the slot of a call of source that has returned.
func (a *Admission) give(source string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.total--
	if a.bySource[source]--; a.bySource[source] <= 0 {
		delete(a.bySource, source)
	}
	if a.waiting > 0 {
		close(a.freed)
		a.freed = make(chan struct{})
	}
}

// Hook is one decision hook: its admission and its counts.
type Hook struct {
	name string
	adm  *Admission

	running, abandoned              atomic.Int64
	abandonedTotal, late, notCalled atomic.Uint64
}

// NewHook returns the Hook name ("Config.Authorizer"), with an admission of
// its own: hooks do not take each other's slots.
func NewHook(name string, most, share int) *Hook {
	return &Hook{name: name, adm: NewAdmission(most, share)}
}

// Stats are the counts of a Hook.
type Stats struct {
	// Running is the number of calls that have not returned, those
	// abandoned included; Abandoned those of them the caller stopped
	// waiting for.
	Running, Abandoned int
	// AbandonedTotal counts the calls the caller stopped waiting for;
	// Late those of them that returned since, whose answer was discarded;
	// NotCalled the decisions made without calling the hook, because its
	// source or the hook had no slot left, or the request had ended.
	AbandonedTotal, Late, NotCalled uint64
}

// Stats returns the counts of h.
func (h *Hook) Stats() Stats {
	return Stats{
		Running:        int(h.running.Load()),
		Abandoned:      int(h.abandoned.Load()),
		AbandonedTotal: h.abandonedTotal.Load(),
		Late:           h.late.Load(),
		NotCalled:      h.notCalled.Load(),
	}
}

// Outcome is what became of a call.
type Outcome int

const (
	// Returned: the hook returned within the bound; its answer is v.
	Returned Outcome = iota
	// Failed: the hook panicked or called runtime.Goexit; fail says how.
	Failed
	// TimedOut: the hook did not return within the bound, and was
	// abandoned.
	TimedOut
	// Ended: the caller's context ended first: the hook was abandoned, or
	// not called.
	Ended
	// NotCalled: the hook was not called: no slot freed within the bound.
	NotCalled
)

// The states of a call.
const (
	waiting int32 = iota
	returned
	abandoned
)

// Call calls f, the hook h, for source, on a goroutine of its own with a
// context that ends after bound or with ctx, and waits for it as long. f
// must not touch what the caller keeps: it returns what it has to say.
func Call[T any](ctx context.Context, h *Hook, bound time.Duration, source string, f func(ctx context.Context) T) (v T, fail *guard.Failure, out Outcome) {
	var zero T
	cctx, cancel := context.WithTimeout(ctx, bound)
	if Over(ctx) || !h.adm.take(cctx, source) {
		cancel()
		h.notCalled.Add(1)
		if Over(ctx) {
			return zero, nil, Ended
		}
		return zero, nil, NotCalled
	}
	c := &call[T]{h: h, source: source, f: f, ctx: cctx, cancel: cancel, done: make(chan struct{})}
	h.running.Add(1)
	go c.run()
	select {
	case <-c.done:
		return outcomeOf(c.v, c.fail)
	case <-cctx.Done():
	}
	atBound(c.done)
	if !c.state.CompareAndSwap(waiting, abandoned) {
		// It returned as the bound passed.
		<-c.done
		return outcomeOf(c.v, c.fail)
	}
	h.abandoned.Add(1)
	h.abandonedTotal.Add(1)
	if Over(ctx) {
		return zero, nil, Ended
	}
	return zero, nil, TimedOut
}

// Over reports whether ctx has ended. A call that is not made, or given up
// on, because its context ended has no Failure: it says Ended.
func Over(ctx context.Context) bool { return ctx.Err() != nil }

// atBound is called when a call's bound has passed, before the call is
// abandoned, with the channel closed when it returns; the tests replace
// it, to have the call return at that moment.
var atBound = func(done <-chan struct{}) {}

// call is one call of a hook. v and fail are set before done is closed.
type call[T any] struct {
	h      *Hook
	source string
	f      func(context.Context) T
	ctx    context.Context
	cancel context.CancelFunc
	state  atomic.Int32
	done   chan struct{}
	v      T
	fail   *guard.Failure
	ok     bool
}

// RunApp calls the hook, for appframe.Run.
func (c *call[T]) RunApp() { c.v = c.f(c.ctx) }

// run calls the hook and accounts for its return.
func (c *call[T]) run() {
	defer func() {
		if !c.ok {
			value := recover()
			if value == nil {
				// runtime.Goexit; a panic(nil) is recovered as a
				// *runtime.PanicNilError.
				value = guard.Goexit
			}
			c.fail = guard.NewFailure(c.h.name, value)
		}
		c.h.running.Add(-1)
		if !c.state.CompareAndSwap(waiting, returned) {
			// Abandoned: the answer is discarded.
			c.h.abandoned.Add(-1)
			c.h.late.Add(1)
		}
		c.h.adm.give(c.source)
		close(c.done)
		// Only now: the caller must not take its end for the bound.
		c.cancel()
	}()
	appframe.Run(c)
	c.ok = true
}

func outcomeOf[T any](v T, fail *guard.Failure) (T, *guard.Failure, Outcome) {
	if fail != nil {
		var zero T
		return zero, fail, Failed
	}
	return v, nil, Returned
}

// Source is the source of a request for an Admission: the host of a
// network address as net/http has it (RemoteAddr), or the whole address
// when it has no port.
func Source(remoteAddr string) string {
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
		return host
	}
	return remoteAddr
}
