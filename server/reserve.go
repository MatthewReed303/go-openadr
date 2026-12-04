// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"sync"

	openadr "github.com/otfabric/go-openadr"
)

// reservations are the VTN's mutation reservations. A write reserves what
// it reads before it writes and what its write decides: the object it
// replaces or deletes, the VEN a resource it creates or replaces belongs
// to, and the quota of the client a counted create is for. It holds them
// from its first look at the store to the end of its write. Writes whose
// reservations differ run at the same time; a write that needs one that is
// held waits for it as long as its context lets it, and then fails with
// the context's error (HTTP 503).
//
// The store is never called with mu held: mu guards held and nothing else.
type reservations struct {
	mu sync.Mutex
	// held maps each reserved key to a channel that is closed when the
	// write that holds it ends.
	held map[string]chan struct{}
	// waiting, when set (by tests), is called each time a write starts
	// to wait for a reservation.
	waiting func()
}

// reserve takes every key or none. While one of them is held it waits for
// that write to end, until ctx ends: it then returns ctx's error. release
// gives them back; it is called once, when the write has ended, by return,
// panic or runtime.Goexit.
func (rs *reservations) reserve(ctx context.Context, keys []string) (release func(), err error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rs.mu.Lock()
		var busy chan struct{}
		for _, k := range keys {
			if ch, ok := rs.held[k]; ok {
				busy = ch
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
		rs.mu.Unlock()
		if rs.waiting != nil {
			rs.waiting()
		}
		select {
		case <-busy:
		case <-ctx.Done():
		}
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
