// SPDX-License-Identifier: MIT

// Package lane runs the application's code that a component of the module
// hands over and does not wait for (a metrics hook, the handler of a
// logger, a done function) on a goroutine of its own, one call at a time
// and in the order they were handed over.
//
// The goroutines that do the component's work (a sender's workers, a
// publisher's goroutine, a connection's reader) post a call and go on: a
// call that blocks holds up the calls posted after it, and nothing else.
// What may wait is bounded: past Max calls, an optional call (Post) is
// dropped and counted; a required call (Must), such as a done function
// that a caller waits for, is always queued, and its caller bounds how
// many it posts.
//
// A lane starts its goroutine when a call is posted and ends it when there
// is nothing left, so that a lane that is never closed leaves no goroutine
// behind once it is idle. A call that panics or calls runtime.Goexit costs
// that call: it is reported through the Logger, by a call posted to the
// lane like any other, and the lane goes on (after a Goexit, on a new
// goroutine).
package lane

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/otfabric/go-openadr/internal/appframe"
	"github.com/otfabric/go-openadr/internal/guard"
)

// Stats is what a lane has not run.
type Stats struct {
	// Dropped counts optional calls not queued because Max were waiting.
	Dropped uint64
	// Discarded counts calls given up on when Close ran out of time.
	Discarded uint64
	// Abandoned is 1 while a call was running when Close ran out of time,
	// or when Close was called from a call of the lane, and the lane's
	// goroutine has not ended, 0 otherwise.
	Abandoned uint64
	// AbandonedTotal counts the times Abandoned became 1. It never
	// decreases.
	AbandonedTotal uint64
}

type call struct {
	f        func()
	name     string
	optional bool
	report   bool // a report of a failure: not reported again
}

// Lane is a queue of calls with one goroutine. The zero Lane is not
// usable; use New.
type Lane struct {
	max int
	log guard.Logger

	mu       sync.Mutex
	queue    []call
	head     int
	optional int // optional calls waiting
	running  bool
	inCall   bool // the goroutine is in a call
	closed   bool
	posted   uint64 // calls queued, ever
	finished uint64 // calls run or discarded, ever
	waiters  []waiter
	idle     chan struct{} // closed when not running; nil while idle

	dropped        atomic.Uint64
	discarded      atomic.Uint64
	abandoned      atomic.Bool
	abandonedTotal atomic.Uint64
}

type waiter struct {
	seq  uint64
	done chan struct{}
}

// New returns a lane on which at most max optional calls wait (at least
// 1). Failures of calls are reported through log.
func New(n int, log guard.Logger) *Lane {
	return &Lane{max: max(n, 1), log: log}
}

// Post queues an optional call, and reports whether it was queued: not
// when max are waiting, or the lane is closed. name is what f is, for a
// report of its failure, such as "Metrics.OnDelivered".
func (l *Lane) Post(name string, f func()) bool {
	return l.post(call{f: f, name: name, optional: true})
}

// Must queues a call that is not dropped when max are waiting: its caller
// bounds how many it posts. It reports false only when the lane is closed.
func (l *Lane) Must(name string, f func()) bool {
	return l.post(call{f: f, name: name})
}

func (l *Lane) post(c call) bool {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		if c.optional {
			l.dropped.Add(1)
		}
		return false
	}
	if c.optional {
		if l.optional >= l.max {
			l.mu.Unlock()
			l.dropped.Add(1)
			return false
		}
		l.optional++
	}
	l.push(c)
	l.mu.Unlock()
	return true
}

// push queues c and starts the goroutine when none runs. Called with mu
// held.
func (l *Lane) push(c call) {
	if l.head > 0 && l.head == len(l.queue) {
		clear(l.queue)
		l.queue, l.head = l.queue[:0], 0
	} else if l.head > 0 && l.head >= cap(l.queue)/2 {
		n := copy(l.queue, l.queue[l.head:])
		clear(l.queue[n:])
		l.queue, l.head = l.queue[:n], 0
	}
	l.queue = append(l.queue, c)
	l.posted++
	if !l.running {
		l.running = true
		l.idle = make(chan struct{})
		go l.run()
	}
}

// run makes the calls until none is left.
func (l *Lane) run() {
	for {
		l.mu.Lock()
		if l.head == len(l.queue) {
			l.stop()
			l.mu.Unlock()
			return
		}
		c := l.queue[l.head]
		l.queue[l.head] = call{}
		l.head++
		if c.optional {
			l.optional--
		}
		l.inCall = true
		l.mu.Unlock()

		// A call that ends the goroutine ends run here: invoke has started
		// another, which owns the lane from then.
		l.invoke(c)
		l.mu.Lock()
		l.inCall = false
		l.done()
		l.mu.Unlock()
	}
}

// invoke makes one call. A call that panics is reported. One that ends
// the goroutine with runtime.Goexit makes invoke start a new goroutine for
// the lane, and report it; the goroutine that called invoke ends with the
// call.
func (l *Lane) invoke(c call) {
	returned := false
	defer func() {
		if returned {
			return
		}
		l.mu.Lock()
		l.inCall = false
		l.done()
		if l.head == len(l.queue) {
			l.stop()
		} else {
			go l.run()
		}
		if !c.report {
			l.reportLocked(guard.NewFailure(c.name, guard.Goexit))
		}
		l.mu.Unlock()
	}()
	if fail := guard.Try(c.name, c.f); fail != nil && !c.report {
		l.mu.Lock()
		l.reportLocked(fail)
		l.mu.Unlock()
	}
	returned = true
}

// reportLocked queues the report of a call that did not return normally.
// Called with mu held.
func (l *Lane) reportLocked(fail *guard.Failure) {
	if !l.log.Active() || l.closed || l.optional >= l.max {
		return
	}
	l.optional++
	l.push(call{f: func() { l.log.Report(fail) }, name: "Logger", optional: true, report: true})
}

// done accounts for a call that has been made. Called with mu held.
func (l *Lane) done() {
	l.finished++
	l.wake()
}

// stop marks the goroutine as ended. Called with mu held.
func (l *Lane) stop() {
	l.running = false
	if l.idle != nil {
		close(l.idle)
		l.idle = nil
	}
	l.abandoned.Store(false)
	l.wake()
}

// wake ends the waits of Flush whose calls have all been made. Called with
// mu held.
func (l *Lane) wake() {
	kept := l.waiters[:0]
	for _, w := range l.waiters {
		if w.seq <= l.finished {
			close(w.done)
		} else {
			kept = append(kept, w)
		}
	}
	clear(l.waiters[len(kept):])
	l.waiters = kept
}

// Flush waits until the calls posted before it have been made, or
// discarded, or until ctx ends: then it returns ctx.Err(). It is a barrier,
// not a promise that the calls succeeded. From a call of the lane it
// returns at once (see Own).
func (l *Lane) Flush(ctx context.Context) error {
	if l.Own() {
		return nil
	}
	l.mu.Lock()
	if l.finished >= l.posted {
		l.mu.Unlock()
		return nil
	}
	w := waiter{seq: l.posted, done: make(chan struct{})}
	l.waiters = append(l.waiters, w)
	l.mu.Unlock()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops taking calls and waits until those queued have been made,
// or until ctx ends: then the optional calls still queued are discarded
// and counted (required ones still run, after Close returned),
// a call that is running is abandoned (counted until it returns, after
// which the goroutine ends), and Close returns ctx.Err(). It may be called
// more than once. Called from a call of the lane (see Own) it does not
// wait: the call it runs in is counted as abandoned until the lane's
// goroutine ends, and the calls queued still run after it.
func (l *Lane) Close(ctx context.Context) error {
	inside := appframe.Inside()
	l.mu.Lock()
	l.closed = true
	idle := l.idle
	if idle != nil && inside && l.inCall {
		l.abandonLocked()
		l.mu.Unlock()
		return nil
	}
	l.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
	}
	l.mu.Lock()
	// Optional calls are discarded; required ones still run, after Close
	// has returned.
	kept := l.queue[:0]
	n := 0
	for _, c := range l.queue[l.head:] {
		if c.optional {
			n++
		} else {
			kept = append(kept, c)
		}
	}
	clear(l.queue[len(kept):])
	l.queue, l.head, l.optional = kept, 0, 0
	l.finished += uint64(n)
	l.discarded.Add(uint64(n))
	if l.running && l.inCall {
		l.abandonLocked()
	}
	l.wake()
	l.mu.Unlock()
	return ctx.Err()
}

// abandonLocked counts the call that runs as abandoned. Called with mu
// held.
func (l *Lane) abandonLocked() {
	if l.abandoned.CompareAndSwap(false, true) {
		l.abandonedTotal.Add(1)
	}
}

// Running reports whether a goroutine of the lane is running, for a
// component whose Close checks what it leaves behind.
func (l *Lane) Running() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.running
}

// Waiting returns the number of calls queued and not yet taken by the
// lane's goroutine.
func (l *Lane) Waiting() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.queue) - l.head
}

// Stats returns what the lane has not run.
func (l *Lane) Stats() Stats {
	s := Stats{Dropped: l.dropped.Load(), Discarded: l.discarded.Load(), AbandonedTotal: l.abandonedTotal.Load()}
	if l.abandoned.Load() {
		s.Abandoned = 1
	}
	return s
}

// Own reports whether the caller may run on the lane's goroutine, in one
// of its calls: the lane is in a call, and the caller runs in the
// application's code that the module called (appframe.Inside). It cannot
// tell a call of this lane from one of another component that runs at the
// same time: such a caller is taken for one of this lane's, and does not
// wait for it. It never says false for a call of the lane.
func (l *Lane) Own() bool {
	if !appframe.Inside() {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inCall
}
