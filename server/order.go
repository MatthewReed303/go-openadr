// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"log/slog"
	"sync"
	"time"

	openadr "github.com/otfabric/go-openadr"
)

// tickets keep the notifications of each object in the order of its
// writes, and hand them to the mechanisms on goroutines of the VTN's own.
//
// A write takes a ticket of its object while it holds the object's
// reservation, so that the tickets of an object are in the order its
// writes were committed. Once it has released the reservation, the write
// prepares its notifications (the decisions of the Authorizer, the reads of
// the store, within Config.NotificationTimeout; see prep) and hands the
// ticket in with them, and is answered: it never waits for a hand-off, its
// own or another's.
//
// The ready tickets at the head of an object's queue are taken apart by
// the subscriber the notifications are for (its client: the owner), and
// each part (a batch: the notifications of one write for one owner) is
// queued for that object and owner (a lane), in the order of the tickets.
// The hand-off workers, at most handoffWorkers goroutines, make the
// hand-offs of the lanes one at a time, the owners in turn, one worker per
// owner at most: one subscriber's many notifications, or a mechanism that
// is slow, hold up the notifications of that subscriber and not those of
// another. A lane keeps the batches of at most laneQueue writes, the lanes
// of an owner at most an eighth of handoffQueue (no less than laneQueue),
// and all lanes together at most handoffQueue: past the first, the oldest
// batch of the lane is dropped; past the second, the owner's oldest of its
// longest lane; past the third, that of the owner with the most waiting
// when it has more than this one, and this one otherwise. A dropped batch
// is counted (ServerStats.NotificationsDropped), and the next notification
// handed over for that object and owner says how many were lost before it
// (NotificationLossMetrics, and the log).
//
// mu guards the queues and nothing else: no hand-off is made with it held.
type tickets struct {
	mu     sync.Mutex
	queues map[string]*ticketQueue
	// lanes are the hand-offs waiting, by object and owner; owners are the
	// owners with a lane ready to be handed, in turn, and ready their
	// lanes. busy counts the workers at an owner's lanes, and workers
	// those running; queued counts the batches in all lanes, and waiting
	// the hand-offs in them.
	lanes  map[laneKey]*handoffLane
	owners []string
	ready  map[string][]*handoffLane
	busy   map[string]int
	// owned counts the batches waiting of each owner, and handing is the
	// lane of each owner being handed over.
	owned   map[string]int
	handing map[string]*handoffLane
	workers int
	queued  int
	waiting int
	stopped bool
	idle    chan struct{}
}

// ticketQueue is the tickets of one object, oldest first.
type ticketQueue struct {
	pending []*ticket
}

// ticket is the place of one write in the order of its object's
// notifications.
type ticket struct {
	key   string
	ready bool
	work  []handoff
}

// handoff is the hand-off of one notification to a mechanism; owner is
// the client it is for, empty for a topic of Business Logic.
type handoff struct {
	owner  string
	object openadr.ObjectType
	f      func()
}

// laneKey names the lane of an object and an owner.
type laneKey struct{ object, owner string }

// handoffLane is the batches of hand-offs of one object for one owner,
// oldest first, each the notifications of one write. scheduled says it is
// ready or being handed; lost counts the hand-offs dropped since the last
// one handed over.
type handoffLane struct {
	key       laneKey
	kind      openadr.ObjectType
	queue     [][]handoff
	scheduled bool
	lost      int
}

// Bounds of the hand-offs.
const (
	// handoffWorkers is the most goroutines that make hand-offs.
	handoffWorkers = 8
	// laneQueue is the most writes whose notifications wait for one object
	// and owner.
	laneQueue = 64

	// readsKey is the object of the notifications of reads, which have no
	// ticket and keep no order but their own.
	readsKey = "\x00reads"
)

// handoffQueue is the most batches of hand-offs (see laneQueue) waiting
// in all. A variable for the tests.
var handoffQueue = 16384

// take returns the next ticket of the object key names. A VTN that
// notifies nobody keeps no order, and take returns nil.
func (s *Server) take(key string) *ticket {
	if !s.notifies() {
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

// handIn marks t ready with the hand-offs of its notifications, and queues
// those of the ready tickets at the head of its object's queue, in order,
// for the hand-off workers. It returns at once. A nil t (a read) has no
// place in an object's order: its hand-offs are queued as they are.
func (s *Server) handIn(t *ticket, work []handoff) {
	ts := &s.order
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if t == nil {
		s.queueLocked(readsKey, work)
		return
	}
	t.ready, t.work = true, work
	q := ts.queues[t.key]
	for len(q.pending) > 0 && q.pending[0].ready {
		head := q.pending[0]
		q.pending[0] = nil
		q.pending = q.pending[1:]
		s.queueLocked(head.key, head.work)
		head.work = nil
	}
	if len(q.pending) == 0 {
		delete(ts.queues, t.key)
	}
}

// queueLocked queues the hand-offs of object in the lanes of their owners,
// one batch per owner, and has a worker see to them. Called with
// s.order.mu held.
func (s *Server) queueLocked(object string, work []handoff) {
	ts := &s.order
	if len(work) == 0 {
		return
	}
	if ts.stopped {
		s.stats.handoffsDiscarded.Add(uint64(len(work)))
		return
	}
	if ts.lanes == nil {
		ts.lanes = map[laneKey]*handoffLane{}
		ts.ready = map[string][]*handoffLane{}
		ts.busy = map[string]int{}
		ts.owned = map[string]int{}
		ts.handing = map[string]*handoffLane{}
	}
	var owners []string
	batches := map[string][]handoff{}
	for _, h := range work {
		if _, ok := batches[h.owner]; !ok {
			owners = append(owners, h.owner)
		}
		batches[h.owner] = append(batches[h.owner], h)
	}
	share := max(laneQueue, handoffQueue/8)
	for _, owner := range owners {
		batch := batches[owner]
		k := laneKey{object, owner}
		l := ts.lanes[k]
		if l == nil {
			l = &handoffLane{key: k, kind: batch[0].object}
			ts.lanes[k] = l
		}
		switch {
		case len(l.queue) >= laneQueue:
			s.dropOldestLocked(l)
		case ts.owned[owner] >= share:
			// An owner at its share makes room with its own.
			s.dropOldestLocked(s.longestLaneLocked(owner, l))
		case ts.queued >= handoffQueue:
			// Full in all: the owner with the most waiting makes room,
			// when it has more than this one.
			if victim := s.largestOwnerLocked(); victim != owner && ts.owned[victim] > ts.owned[owner] {
				s.dropOldestLocked(s.longestLaneLocked(victim, nil))
			} else if len(l.queue) > 0 {
				s.dropOldestLocked(l)
			} else {
				// Nothing of this lane to make room with: this batch is
				// dropped. When nothing of the lane is being handed over
				// to tell the loss with, it is told now.
				s.stats.notificationsDropped.Add(uint64(len(batch)))
				if l.scheduled {
					l.lost += len(batch)
				} else {
					delete(ts.lanes, k)
					s.announceLoss(batch[0].object, owner, len(batch)+l.lost)
				}
				continue
			}
		}
		l.queue = append(l.queue, batch)
		ts.queued++
		ts.waiting += len(batch)
		ts.owned[owner]++
		if !l.scheduled {
			l.scheduled = true
			s.readyLocked(l)
		}
	}
	for ts.workers < handoffWorkers && ts.workers < len(ts.owners)+len(ts.busy) {
		ts.workers++
		if ts.workers == 1 {
			ts.idle = make(chan struct{})
		}
		go s.handOffs()
	}
}

// dropOldestLocked drops the oldest batch of l, counted, and has its loss
// told with the next one handed over of l (see handOffs).
func (s *Server) dropOldestLocked(l *handoffLane) {
	ts := &s.order
	oldest := l.queue[0]
	l.queue[0] = nil
	l.queue = l.queue[1:]
	ts.queued--
	ts.waiting -= len(oldest)
	if ts.owned[l.key.owner]--; ts.owned[l.key.owner] == 0 {
		delete(ts.owned, l.key.owner)
	}
	l.lost += len(oldest)
	s.stats.notificationsDropped.Add(uint64(len(oldest)))
}

// longestLaneLocked returns the lane of owner with the most batches
// waiting, prefer when it has as many; owner has some.
func (s *Server) longestLaneLocked(owner string, prefer *handoffLane) *handoffLane {
	ts := &s.order
	best := prefer
	if best != nil && len(best.queue) == 0 {
		best = nil
	}
	consider := func(l *handoffLane) {
		if l != nil && len(l.queue) > 0 && (best == nil || len(l.queue) > len(best.queue)) {
			best = l
		}
	}
	consider(ts.handing[owner])
	for _, l := range ts.ready[owner] {
		consider(l)
	}
	return best
}

// largestOwnerLocked returns the owner with the most batches waiting.
func (s *Server) largestOwnerLocked() string {
	ts := &s.order
	largest, most := "", -1
	for owner, n := range ts.owned {
		if n > most || n == most && owner < largest {
			largest, most = owner, n
		}
	}
	return largest
}

// readyLocked puts l in the turn of its owner. An owner is in turn when it
// has a ready lane and no worker at its lanes; the worker that finishes
// with an owner puts it back in turn when it has more.
func (s *Server) readyLocked(l *handoffLane) {
	ts := &s.order
	owner := l.key.owner
	if len(ts.ready[owner]) == 0 && ts.busy[owner] == 0 {
		ts.owners = append(ts.owners, owner)
	}
	ts.ready[owner] = append(ts.ready[owner], l)
}

// forgetLaneLocked drops a lane that has nothing queued, is not scheduled
// and has no loss to announce.
func (s *Server) forgetLaneLocked(l *handoffLane) {
	ts := &s.order
	if len(l.queue) == 0 && !l.scheduled && l.lost == 0 && ts.lanes[l.key] == l {
		delete(ts.lanes, l.key)
	}
}

// handOffs is a hand-off worker: it takes the next owner in turn, makes
// the oldest hand-off of its first ready lane, and puts the owner back in
// turn when it has more, until no owner is in turn.
func (s *Server) handOffs() {
	ts := &s.order
	ts.mu.Lock()
	defer func() {
		ts.workers--
		if ts.workers == 0 {
			close(ts.idle)
		}
		ts.mu.Unlock()
	}()
	for len(ts.owners) > 0 && !ts.stopped {
		owner := ts.owners[0]
		ts.owners[0] = ""
		ts.owners = ts.owners[1:]
		lanes := ts.ready[owner]
		l := lanes[0]
		if len(lanes) == 1 {
			delete(ts.ready, owner)
		} else {
			lanes[0] = nil
			ts.ready[owner] = lanes[1:]
		}
		if len(l.queue) == 0 {
			// All it had was dropped to make room: its loss is told now.
			l.scheduled = false
			if l.lost > 0 {
				s.announceLoss(l.kind, owner, l.lost)
				l.lost = 0
			}
			s.forgetLaneLocked(l)
			s.inTurnLocked(owner)
			continue
		}
		ts.busy[owner]++
		ts.handing[owner] = l
		batch := l.queue[0]
		h := batch[0]
		batch[0] = handoff{}
		if len(batch) == 1 {
			l.queue[0] = nil
			l.queue = l.queue[1:]
			ts.queued--
			if ts.owned[owner]--; ts.owned[owner] == 0 {
				delete(ts.owned, owner)
			}
		} else {
			l.queue[0] = batch[1:]
		}
		ts.waiting--
		lost := l.lost
		l.lost = 0
		ts.mu.Unlock()

		if lost > 0 {
			s.announceLoss(h.object, h.owner, lost)
		}
		s.handOff(h)

		ts.mu.Lock()
		if ts.stopped {
			return
		}
		if ts.busy[owner]--; ts.busy[owner] == 0 {
			delete(ts.busy, owner)
		}
		delete(ts.handing, owner)
		if len(l.queue) > 0 {
			ts.ready[owner] = append(ts.ready[owner], l)
		} else {
			l.scheduled = false
			if l.lost > 0 {
				// Dropped while this one was handed over, with nothing
				// after them to tell it with: told now.
				s.announceLoss(l.kind, owner, l.lost)
				l.lost = 0
			}
			s.forgetLaneLocked(l)
		}
		s.inTurnLocked(owner)
	}
}

// inTurnLocked puts owner, which no worker is at, back in turn when it has
// lanes ready.
func (s *Server) inTurnLocked(owner string) {
	ts := &s.order
	if len(ts.ready[owner]) > 0 {
		ts.owners = append(ts.owners, owner)
	}
}

// handOff makes one hand-off. The hand-offs guard the application's code
// they call themselves (see deliver); what is left is the library's own.
func (s *Server) handOff(h handoff) {
	h.f()
}

// announceLoss says that lost notifications of object for owner were
// dropped before the one handed over now.
func (s *Server) announceLoss(object openadr.ObjectType, owner string, lost int) {
	s.warnLater("openadr: notifications were dropped because too many were waiting to be handed over",
		slog.String("object", string(object)), slog.String("client", owner), slog.Int("lost_before", lost))
	if m := s.lossMetrics; m != nil {
		s.observations.Post("NotificationLossMetrics.OnNotificationsLost", func() { m.OnNotificationsLost(object, lost) })
	}
}

// handoffDrain bounds how long Shutdown lets the VTN finish what it was
// given before it began, besides its context. A variable for the tests.
var handoffDrain = 2 * time.Second

// drain lets the hand-offs waiting be made, and then the outbox do what
// was posted to it (the answers of the sender, the deliveries the
// hand-offs recorded), for at most handoffDrain and until ctx ends.
// Writes that hand in meanwhile are drained too. What is left then is for
// Shutdown to discard and count; what the outbox recorded stays recorded.
func (s *Server) drain(ctx context.Context) {
	timer := time.NewTimer(handoffDrain)
	defer timer.Stop()
	ts := &s.order
	for {
		ts.mu.Lock()
		// No worker runs only when no owner is in turn or busy: nothing
		// waits.
		workers, idle := ts.workers, ts.idle
		ts.mu.Unlock()
		if workers == 0 {
			break
		}
		select {
		case <-idle:
		case <-timer.C:
			return
		case <-ctx.Done():
			return
		}
	}
	if s.outbox == nil {
		return
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !s.outbox.quiet() {
		select {
		case <-tick.C:
		case <-timer.C:
			return
		case <-ctx.Done():
			return
		}
	}
}

// stopHandOffs discards what waits to be handed over, counted
// (ServerStats.HandoffsDiscarded), and returns a channel closed when no
// worker is making a hand-off.
func (s *Server) stopHandOffs() <-chan struct{} {
	ts := &s.order
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if !ts.stopped {
		ts.stopped = true
		s.stats.handoffsDiscarded.Add(uint64(ts.waiting))
		ts.queued, ts.waiting = 0, 0
		ts.lanes, ts.ready, ts.owners, ts.busy, ts.owned, ts.handing = nil, nil, nil, nil, nil, nil
	}
	if ts.workers == 0 {
		done := make(chan struct{})
		close(done)
		return done
	}
	return ts.idle
}

// deliverContext bounds one hand-off to a mechanism of the application's
// (Config.Webhooks, Config.MQTT): by NotificationTimeout, and by Shutdown.
func (s *Server) deliverContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(s.ctx, s.notifyTimeout)
}

// deliver calls a mechanism of the application for owner, within the
// bound of a hand-off: one that does not return in time is abandoned and
// counted, and while it has not returned g makes no other call of the same
// mechanism for that owner (see gate): those notifications are dropped and
// counted (ServerStats.NotificationsDropped).
func (s *Server) deliver(g *gate, owner, callback string, f func()) {
	ctx, cancel := s.deliverContext()
	defer cancel()
	_, out := boundedCall(s, g, owner, ctx, callback, func(context.Context) struct{} { f(); return struct{}{} })
	if out == callRefused {
		s.stats.notificationsDropped.Add(1)
	}
}
