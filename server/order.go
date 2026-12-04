// SPDX-License-Identifier: MIT

package server

import "sync"

// tickets keep the notifications of each object in the order of its
// writes.
//
// A write takes a ticket of its object while it holds the object's
// reservation, so that the tickets of an object are in the order its
// writes were committed. Once it has released the reservation, the write
// prepares its notifications on its own goroutine (the decisions of the
// Authorizer, the reads of the store; see prep) and hands the ticket in
// with them. The notifications of a ticket are handed to the mechanisms
// (the sender, the WebSockets, the MQTT publisher) only after those of
// every ticket before it, by whichever write finds the oldest ticket ready:
// one write at a time per object hands over what is ready, oldest first. A
// later write never waits for the preparation of an earlier one: it hands
// its ticket in and goes on, and the earlier one hands over both. Every
// ticket is handed in within the bound of the preparation
// (Config.NotificationTimeout), or when its write fails.
//
// mu guards the queues and nothing else: no hand-off is made with it held.
type tickets struct {
	mu     sync.Mutex
	queues map[string]*ticketQueue
}

// ticketQueue is the tickets of one object, oldest first. handing says a
// write is handing over the notifications of its ready tickets.
type ticketQueue struct {
	pending []*ticket
	handing bool
}

// ticket is the place of one write in the order of its object's
// notifications.
type ticket struct {
	key   string
	ready bool
	work  []func()
}

// take returns the next ticket of the object key names. A VTN that
// notifies nobody keeps no order, and take returns nil.
func (s *Server) take(key string) *ticket {
	if s.mqtt == nil && s.webhooks == nil && s.sockets == nil {
		return nil
	}
	ts := &s.order
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.queues == nil {
		ts.queues = map[string]*ticketQueue{}
	}
	q := ts.queues[key]
	if q == nil {
		q = &ticketQueue{}
		ts.queues[key] = q
	}
	t := &ticket{key: key}
	q.pending = append(q.pending, t)
	return t
}

// handIn marks t ready with the hand-offs of its notifications, and makes
// those of the ready tickets at the head of its queue, in order, unless
// another write is at it. A nil t has no place in any order: its
// hand-offs are made at once.
func (s *Server) handIn(t *ticket, work []func()) {
	if t == nil {
		for _, f := range work {
			f()
		}
		return
	}
	ts := &s.order
	ts.mu.Lock()
	t.ready, t.work = true, work
	q := ts.queues[t.key]
	if q.handing {
		// The write at it makes these too.
		ts.mu.Unlock()
		return
	}
	q.handing = true
	returned := false
	defer func() {
		if !returned {
			// A hand-off did not return normally (they guard the
			// application's code, so this is the library's own): the
			// next write of the object takes over.
			ts.mu.Lock()
			q.handing = false
			if len(q.pending) == 0 && ts.queues[t.key] == q {
				delete(ts.queues, t.key)
			}
			ts.mu.Unlock()
		}
	}()
	for len(q.pending) > 0 && q.pending[0].ready {
		head := q.pending[0]
		q.pending[0] = nil
		q.pending = q.pending[1:]
		work := head.work
		head.work = nil
		ts.mu.Unlock()
		for _, f := range work {
			f()
		}
		ts.mu.Lock()
	}
	q.handing = false
	if len(q.pending) == 0 {
		delete(ts.queues, t.key)
	}
	ts.mu.Unlock()
	returned = true
}
