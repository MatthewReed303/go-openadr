// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	openadr "github.com/otfabric/go-openadr"
)

// reservations are the VTN's mutation reservations. A write reserves what
// it reads before it writes and what its write decides: the object it
// replaces or deletes, the VEN a resource it creates or replaces belongs
// to, and the quota of the client a counted create is for. It holds them
// from its first look at the store to the end of its write. Writes whose
// reservations differ run at the same time; a write that needs one that is
// held waits for it, for at most Config.WriteWait and as long as its
// context lets it, and then fails (HTTP 503). At most mostWaiting writes
// wait for one reservation: one more fails at once (HTTP 503).
//
// The store is never called with mu held: mu guards held and waiters and
// nothing else.
type reservations struct {
	mu sync.Mutex
	// held maps each reserved key to a channel that is closed when the
	// write that holds it ends.
	held map[string]chan struct{}
	// waiters counts, per held key, the writes that wait for it.
	waiters map[string]int
	// wait bounds a write's wait (Config.WriteWait).
	wait time.Duration
	// timeouts and refused count the writes that waited for wait, and
	// those that found mostWaiting waiting.
	timeouts, refused atomic.Uint64
	// waiting, when set (by tests), is called each time a write starts
	// to wait for a reservation.
	waiting func()
}

// reserve takes every key or none. While one of them is held it waits for
// that write to end, for at most rs.wait: it then returns
// errReservationTimeout, or ctx's error when ctx ended first. When
// mostWaiting writes wait for that key already, it returns
// errReservationBusy at once. release gives them back; it is called once,
// when the write has ended, by return, panic or runtime.Goexit.
func (rs *reservations) reserve(ctx context.Context, keys []string) (release func(), err error) {
	// The bound of the wait starts with the first wait: a write that finds
	// its keys free sets no timer.
	var wctx context.Context
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if wctx != nil && wctx.Err() != nil {
			rs.timeouts.Add(1)
			return nil, errReservationTimeout
		}
		rs.mu.Lock()
		var busy chan struct{}
		var key string
		for _, k := range keys {
			if ch, ok := rs.held[k]; ok {
				busy, key = ch, k
				break
			}
		}
		if busy == nil {
			done := make(chan struct{})
			if rs.held == nil {
				rs.held = make(map[string]chan struct{})
			}
			for _, k := range keys {
				rs.held[k] = done
			}
			rs.mu.Unlock()
			return func() {
				rs.mu.Lock()
				for _, k := range keys {
					delete(rs.held, k)
				}
				rs.mu.Unlock()
				close(done)
			}, nil
		}
		if rs.waiters[key] >= mostWaiting {
			rs.mu.Unlock()
			rs.refused.Add(1)
			return nil, errReservationBusy
		}
		if rs.waiters == nil {
			rs.waiters = make(map[string]int)
		}
		rs.waiters[key]++
		rs.mu.Unlock()
		if wctx == nil {
			var cancel context.CancelFunc
			wctx, cancel = context.WithTimeout(ctx, rs.wait)
			defer cancel()
		}
		if rs.waiting != nil {
			rs.waiting()
		}
		select {
		case <-busy:
		case <-wctx.Done():
		}
		rs.mu.Lock()
		if rs.waiters[key]--; rs.waiters[key] <= 0 {
			delete(rs.waiters, key)
		}
		rs.mu.Unlock()
	}
}

// objectKey is the reservation of one object.
func objectKey(t openadr.ObjectType, id string) string {
	return "object " + string(t) + " " + id
}

// quotaKey is the reservation of what a client keeps of one kind, which a
// create that is limited by Limits counts.
func quotaKey(noun, clientID string) string {
	return "quota " + noun + " " + clientID
}
