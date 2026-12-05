// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"time"
)

// SetReserveWaiting makes s call f each time a write starts to wait for a
// reservation that another write holds. It is set before s serves.
func SetReserveWaiting(s *Server, f func()) { s.reserved.waiting = f }

// HandedOver reports whether s has no notification waiting for its turn or
// being handed over.
func HandedOver(s *Server) bool {
	ts := &s.order
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return len(ts.queues) == 0 && ts.queued == 0 && ts.workers == 0
}

// FlushObservations waits until what s has posted to its observations
// (metrics, OnNotification, log entries) has been called.
func FlushObservations(s *Server, ctx context.Context) error { return s.observations.Flush(ctx) }

// SetHandoffQueue sets the most batches of hand-offs waiting in all, for
// every Server, until the returned function is called.
func SetHandoffQueue(n int) (restore func()) {
	old := handoffQueue
	handoffQueue = n
	return func() { handoffQueue = old }
}

// HoldHandOff has a hand-off worker of s make a hand-off that returns only
// once release is closed, whatever Shutdown does; entered is closed when
// it has begun.
func HoldHandOff(s *Server, entered chan<- struct{}, release <-chan struct{}) {
	s.order.mu.Lock()
	defer s.order.mu.Unlock()
	s.queueLocked("held", []handoff{{owner: "held", f: func() { close(entered); <-release }}})
}

// SetHandoffDrain sets how long Shutdown lets the VTN finish what it was
// given, for every Server, until the returned function is called.
func SetHandoffDrain(d time.Duration) (restore func()) {
	old := handoffDrain
	handoffDrain = d
	return func() { handoffDrain = old }
}
