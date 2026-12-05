// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/server/storage"
)

// ConfirmingSender is a WebhookSender that says what became of a
// notification, which is what it takes to keep notifications until they
// are delivered (Config.Outbox). *webhook.Sender implements it.
type ConfirmingSender interface {
	WebhookSender
	// SendConfirmed is Send, and calls done exactly once: with nil when
	// the webhook confirmed the notification, and with an error when the
	// sender has given up on it. An error that has a method
	// Permanent() bool which returns true says that trying again is of no
	// use; any other, that it may be. done may be called on any goroutine:
	// it hands the result to a goroutine of the VTN and returns at once.
	SendConfirmed(callbackURL, bearerToken string, body []byte, done func(error))
}

// outbox is the part of a VTN that keeps webhook notifications until they
// are delivered.
//
// A notification is recorded before it is handed to the sender, and
// forgotten when the webhook has confirmed it. Whatever is still recorded
// is handed to the sender again: when the VTN starts, which is what makes
// a notification survive a restart, and every so often while it runs,
// which is what makes it survive a webhook that was down for longer than
// the sender's attempts last. Until it is too old to be of use.
//
// The notifications of one callback URL are delivered one at a time and
// oldest first: the next is not handed over before the one before it has
// been confirmed, or refused for good. So their order holds across
// failures and restarts, and a webhook that is down holds up its own
// notifications and nobody else's.
//
// Delivery is at least once: a webhook may see a notification twice, when
// its confirmation was lost with the process.
//
// The outbox does its work from a goroutine of its own: the sender's done
// function only hands the result to it, so that no store call, no clock
// and no log entry runs on the sender's goroutines. That goroutine takes
// the clients in turn, one step of a delivery each (see post). It makes
// each call of the Store, the Outbox, the sender and Config.Now on a
// goroutine of its own, within Config.StoreTimeout, NotificationTimeout
// and a second, and until Shutdown (see storeCall and boundedCall): a
// call that does not return by then is given up and counted, and no other
// of its kind is made until it has returned; the URL is taken up again by
// a later round. Its log entries are written on the observation lane.
//
// What the subscriptions of one client keep recorded is bounded by
// Limits.Deliveries and Limits.DeliveryBytes: a notification past either is
// not recorded, and not sent.
type outbox struct {
	s      *Server
	store  storage.Outbox
	sender ConfirmingSender
	ttl    time.Duration
	every  time.Duration

	mu sync.Mutex
	// busy holds the callback URLs that have a notification with the
	// sender, and more says that one of them was given another meanwhile.
	busy map[string]bool
	more map[string]bool
	// recorded accounts for the deliveries in the store, by ID, and loads
	// sums them up per client; tick counts the loop's readings of the
	// store, to tell what was recorded before one of them.
	recorded map[string]recorded
	loads    map[string]*load
	tick     uint64
	// events are what the goroutine of the outbox is to do next, by the
	// client they are for, each client's in order; turn is the clients
	// with events, in turn, one event each; wake tells the goroutine there
	// are some.
	events map[string][]func()
	turn   []string
	// waiting counts the events posted and not yet done, so that Shutdown
	// can let them be done first (see quiet).
	waiting  int
	wake     chan struct{}
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

func newOutbox(s *Server, store storage.Outbox, sender ConfirmingSender, ttl, every time.Duration) *outbox {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if every <= 0 {
		every = time.Minute
	}
	o := &outbox{s: s, store: store, sender: sender, ttl: ttl, every: every,
		busy: map[string]bool{}, more: map[string]bool{}, recorded: map[string]recorded{}, loads: map[string]*load{},
		events: map[string][]func(){}, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go o.run()
	return o
}

// post hands f, which is for client (see clientKey), to the goroutine of
// the outbox, and reports whether it was taken: not once the outbox is
// stopped. It is all a done function of the sender does.
func (o *outbox) post(client string, f func()) bool {
	o.mu.Lock()
	if o.stopped() {
		o.mu.Unlock()
		return false
	}
	if len(o.events[client]) == 0 {
		o.turn = append(o.turn, client)
	}
	o.events[client] = append(o.events[client], f)
	o.waiting++
	o.mu.Unlock()
	select {
	case o.wake <- struct{}{}:
	default:
	}
	return true
}

// stopped reports whether the outbox has been told to stop.
func (o *outbox) stopped() bool {
	select {
	case <-o.stop:
		return true
	default:
		return false
	}
}

// nextEvent takes the oldest event of the next client in turn, nil when
// there is none or the outbox is stopped: each event is one notification's
// worth of work, so that the clients take turns at the outbox however many
// callback URLs and notifications one of them has.
func (o *outbox) nextEvent() func() {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.turn) == 0 || o.stopped() {
		return nil
	}
	client := o.turn[0]
	o.turn[0] = ""
	o.turn = o.turn[1:]
	queue := o.events[client]
	f := queue[0]
	queue[0] = nil
	if len(queue) == 1 {
		delete(o.events, client)
	} else {
		o.events[client] = queue[1:]
		o.turn = append(o.turn, client)
	}
	return f
}

// clientOfDelivery is the key a recorded delivery is accounted under, or
// that of its subscription when it is not accounted for.
func (o *outbox) clientOfDelivery(d storage.Delivery) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	if r, ok := o.recorded[d.ID]; ok {
		return r.client
	}
	return clientKey("", d.SubscriptionID)
}

// recorded is a delivery as the outbox accounts for it.
type recorded struct {
	// client is whose subscription it is for: the ID of the client, or of
	// the subscription when that cannot be found.
	client string
	size   int
	tick   uint64
}

// load is what the subscriptions of one client keep recorded.
type load struct {
	n, bytes int
	// warned says that a notification past the limits has been logged,
	// and no other is until one is recorded again.
	warned bool
}

// size is what a delivery takes in the store, roughly.
func size(d storage.Delivery) int { return len(d.Body) + len(d.CallbackURL) + len(d.BearerToken) }

// clientOf returns the key that the deliveries of a subscription are
// accounted under, as recorded.
func (o *outbox) clientOf(subscriptionID string) string {
	r, ok := storeCall(o, "Store.Subscriptions", func(ctx context.Context) result[storage.SubscriptionRecord] {
		v, err := o.s.store.Subscriptions().Get(ctx, subscriptionID)
		return result[storage.SubscriptionRecord]{v, err}
	})
	if ok && r.err == nil {
		return clientKey(r.v.ClientID, subscriptionID)
	}
	return clientKey("", subscriptionID)
}

// clientKey is the key the deliveries of a subscription of a client are
// accounted under: the client's, or the subscription's when it has none.
func clientKey(clientID, subscriptionID string) string {
	if clientID != "" {
		return "client " + clientID
	}
	return "subscription " + subscriptionID
}

// admit accounts for d, which is about to be recorded, unless that would
// pass the limits of its client.
// The warning, if any, is logged once o.mu is released, on the goroutine
// of the write that hands the notification over.
func (o *outbox) admit(client string, d storage.Delivery) bool {
	o.mu.Lock()
	l := o.loads[client]
	if l == nil {
		l = &load{}
		o.loads[client] = l
	}
	n := size(d)
	most, bytes := o.s.limits.deliveries, o.s.limits.deliveryBytes
	if most > 0 && l.n+1 > most || bytes > 0 && l.bytes+n > bytes {
		warn := !l.warned
		l.warned = true
		count, total := l.n, l.bytes
		if l.n == 0 {
			delete(o.loads, client)
		}
		o.mu.Unlock()
		if warn {
			o.s.warnLater("openadr: the notifications recorded for the subscriptions of a client are at the limit; more are dropped until some are delivered",
				slog.String("subscription", d.SubscriptionID), slog.Int("deliveries", count), slog.Int("bytes", total))
		}
		return false
	}
	l.warned = false
	// Counted as of the loop's next reading: the store may be read before
	// d is in it.
	o.trackLocked(d.ID, recorded{client: client, size: n, tick: o.tick + 1})
	o.mu.Unlock()
	return true
}

// trackLocked accounts for a recorded delivery. The caller holds o.mu.
func (o *outbox) trackLocked(id string, r recorded) {
	if _, ok := o.recorded[id]; ok {
		return
	}
	o.recorded[id] = r
	l := o.loads[r.client]
	if l == nil {
		l = &load{}
		o.loads[r.client] = l
	}
	l.n++
	l.bytes += r.size
}

// forget stops accounting for a delivery that is no longer recorded.
func (o *outbox) forget(id string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.forgetLocked(id)
}

func (o *outbox) forgetLocked(id string) {
	r, ok := o.recorded[id]
	if !ok {
		return
	}
	delete(o.recorded, id)
	if l := o.loads[r.client]; l != nil {
		l.n--
		l.bytes -= r.size
		if l.n <= 0 {
			delete(o.loads, r.client)
		}
	}
}

// reconcile brings the accounting in line with what the store holds,
// which is pending as read at tick: deliveries a VTN before this one left
// behind are accounted for, and those the store no longer has are not.
func (o *outbox) reconcile(pending []storage.Delivery, tick uint64) {
	ids := make(map[string]bool, len(pending))
	var unknown []storage.Delivery
	o.mu.Lock()
	for _, d := range pending {
		ids[d.ID] = true
		if _, ok := o.recorded[d.ID]; !ok {
			unknown = append(unknown, d)
		}
	}
	for id, r := range o.recorded {
		// What was recorded after the store was read is not in pending.
		if !ids[id] && r.tick < tick {
			o.forgetLocked(id)
		}
	}
	o.mu.Unlock()
	clients := map[string]string{}
	for _, d := range unknown {
		client, ok := clients[d.SubscriptionID]
		if !ok {
			client = o.clientOf(d.SubscriptionID)
			clients[d.SubscriptionID] = client
		}
		o.mu.Lock()
		o.trackLocked(d.ID, recorded{client: client, size: size(d), tick: tick})
		o.mu.Unlock()
	}
}

// warn logs from the goroutine of the outbox, by way of the observation
// lane.
func (o *outbox) warn(msg string, d storage.Delivery, err error) {
	o.s.warnLater(msg, slog.String("delivery", d.ID), slog.String("subscription", d.SubscriptionID), slog.Any("error", err))
}

// result is what a call of the Store or the Outbox returned.
type result[T any] struct {
	v   T
	err error
}

// storeCall calls the Store or the Outbox for the goroutine of the outbox,
// on a goroutine of its own, within Config.StoreTimeout (and until
// Shutdown): one that does not return by then is abandoned and counted
// (ServerStats.AbandonedCalls), and while it has not returned the outbox
// makes no other such call. It reports false when the call did not return
// normally in time, which is logged when it failed: the caller goes on as
// after an error, and the notification stays recorded for the loop to take
// up again.
func storeCall[T any](o *outbox, callback string, f func(ctx context.Context) T) (T, bool) {
	ctx, cancel := o.s.storeContext()
	defer cancel()
	v, out := boundedCall(o.s, &o.s.outboxGate, "", ctx, callback, f)
	return v, out == callReturned
}

// errNowAbandoned is the error of a Config.Now that did not return within
// nowWait, or that was not called because one that did not still runs.
var errNowAbandoned = errors.New("server: Config.Now did not return in time")

// old reports whether d is too old to be of use, by Config.Now, which is
// called on a goroutine of its own and abandoned (and counted) when it
// does not return within nowWait.
func (o *outbox) old(d storage.Delivery) (bool, error) {
	ctx, cancel := context.WithTimeout(o.s.ctx, nowWait)
	defer cancel()
	old, fail, ok, refused := within(o.s, &o.s.nowGate, "", ctx, "Config.Now", func() bool { return o.s.now().Sub(d.Created) > o.ttl })
	switch {
	case refused:
		return false, errNowAbandoned
	case fail != nil:
		o.s.reportLater(fail)
		return false, fail
	case !ok:
		o.s.stats.abandoned.Add(1)
		return false, errNowAbandoned
	}
	return old, nil
}

// send hands a notification that could not be recorded to the sender,
// once, as a VTN without an outbox would.
func (o *outbox) send(owner, callbackURL, bearerToken string, body []byte) {
	o.s.sendWebhook(owner, callbackURL, bearerToken, body)
}

// errNotRecorded is the error of an AddDelivery that did not return
// normally.
var errNotRecorded = errors.New("server: Outbox.AddDelivery did not return normally")

// add records a notification and has the goroutine of the outbox see to
// its delivery. It is a hand-off of a write (see tickets): the delivery's
// metadata was made when the write's notifications were prepared, and
// owner is the client of the subscription. AddDelivery is called on a
// goroutine of its own, within Config.StoreTimeout.
func (o *outbox) add(owner, subscriptionID, callbackURL, bearerToken string, body []byte, meta openadr.Metadata, err error) {
	d := storage.Delivery{ID: meta.ID, SubscriptionID: subscriptionID, CallbackURL: callbackURL, BearerToken: bearerToken, Body: body, Created: meta.Created}
	if err == nil {
		if !o.admit(clientKey(owner, subscriptionID), d) {
			return
		}
		ctx, cancel := o.s.storeContext()
		var out callOutcome
		err, out = boundedCall(o.s, &o.s.addGate, "", ctx, "Outbox.AddDelivery", func(ctx context.Context) error { return o.store.AddDelivery(ctx, d) })
		cancel()
		switch out {
		case callReturned:
		case callFailed, callRefused:
			// It was not recorded: an Outbox.AddDelivery that did not
			// return in time still runs, and none other is made until it
			// has returned.
			err = errNotRecorded
		case callAbandoned:
			// It may be recorded yet: the loop accounts for it and takes
			// it up then, and it is not sent now.
			o.s.warnLater("openadr: a notification was not recorded in time and is sent only if it is recorded later",
				slog.String("delivery", d.ID), slog.String("subscription", d.SubscriptionID))
			o.forget(d.ID)
			return
		}
		if err != nil {
			o.forget(d.ID)
		}
	}
	if err != nil {
		// It cannot be kept: it is sent all the same, once, as a VTN
		// without an outbox would.
		o.s.warnLater("openadr: a notification could not be recorded and will not survive a restart",
			slog.String("delivery", d.ID), slog.String("subscription", d.SubscriptionID), slog.Any("error", err))
		o.send(owner, callbackURL, bearerToken, body)
		return
	}
	o.post(clientKey(owner, subscriptionID), func() { o.pump(callbackURL) })
}

// pump starts delivering what is recorded for a callback URL, unless that
// is going on already.
func (o *outbox) pump(callbackURL string) {
	o.mu.Lock()
	if o.busy[callbackURL] {
		// Whoever is at it is told to look again when it is through.
		o.more[callbackURL] = true
		o.mu.Unlock()
		return
	}
	o.busy[callbackURL] = true
	o.mu.Unlock()
	o.next(callbackURL, nil)
}

// rest ends the delivering for a callback URL, unless more came in.
func (o *outbox) rest(callbackURL string) (resting bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.more[callbackURL] {
		delete(o.more, callbackURL)
		return false
	}
	delete(o.busy, callbackURL)
	return true
}

// release ends the delivering for a callback URL after a failure: the
// loop takes it up again.
func (o *outbox) release(callbackURL string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.busy, callbackURL)
	delete(o.more, callbackURL)
}

// next hands the oldest notification of a callback URL to the sender and
// arranges for the one after it to follow. queue is what is known to be
// recorded for the URL, oldest first; when it is empty the store is asked.
//
// A callback that ends the goroutine (runtime.Goexit) releases the URL, and
// the loop takes it up again.
func (o *outbox) next(callbackURL string, queue []storage.Delivery) {
	returned := false
	defer func() {
		if !returned {
			o.release(callbackURL)
		}
	}()
	o.deliverNext(callbackURL, queue)
	returned = true
}

func (o *outbox) deliverNext(callbackURL string, queue []storage.Delivery) {
	for {
		select {
		case <-o.stop:
			o.release(callbackURL)
			return
		default:
		}
		if len(queue) == 0 {
			r, read := storeCall(o, "Outbox.Deliveries", func(ctx context.Context) result[[]storage.Delivery] {
				v, err := o.deliveriesTo(ctx, callbackURL)
				return result[[]storage.Delivery]{v, err}
			})
			if !read {
				o.release(callbackURL)
				return
			}
			if r.err != nil {
				o.s.warnLater("openadr: the recorded notifications could not be read", slog.Any("error", r.err))
				o.release(callbackURL)
				return
			}
			queue = r.v
			if len(queue) == 0 {
				if o.rest(callbackURL) {
					return
				}
				continue
			}
		}
		d := queue[0]
		queue = queue[1:]

		old, err := o.old(d)
		if err != nil {
			o.release(callbackURL)
			return
		}
		give, owner := "", ""
		if old {
			give = "openadr: a notification is too old to be of use and is given up"
		} else {
			r, got := storeCall(o, "Store.Subscriptions", func(ctx context.Context) result[storage.SubscriptionRecord] {
				v, err := o.s.store.Subscriptions().Get(ctx, d.SubscriptionID)
				return result[storage.SubscriptionRecord]{v, err}
			})
			if !got {
				o.release(callbackURL)
				return
			}
			rec, err := r.v, r.err
			switch {
			case errors.Is(err, openadr.ErrNotFound):
				// Nobody is waiting for it any more.
				give = "openadr: the subscription of a notification is gone and it is given up"
			case err == nil:
				// The subscription as it is now says where to, and with
				// what token.
				owner = rec.ClientID
				if token, ok := webhookToken(rec, d.CallbackURL); ok {
					d.BearerToken = token
				} else {
					give = "openadr: the subscription of a notification no longer names its callback URL and it is given up"
				}
			}
		}
		if give != "" {
			o.warn(give, d, nil)
			_, removed := storeCall(o, "Outbox.RemoveDelivery", func(ctx context.Context) error { return o.store.RemoveDelivery(ctx, d.ID) })
			if !removed {
				o.release(callbackURL)
				return
			}
			// Should it still be there, the loop accounts for it again.
			o.forget(d.ID)
			// The next of the URL is the next turn of its client; once the
			// outbox is stopped there is none.
			rest := queue
			o.post(o.clientOfDelivery(d), func() { o.next(callbackURL, rest) })
			return
		}

		rest := queue
		// settled is taken by whichever comes first: the sender's answer,
		// or a SendConfirmed that did not return normally. The other is
		// ignored, so that the URL has one delivery on its way at most.
		// The answer is handed to the goroutine of the outbox and nothing
		// else is done with it on the sender's.
		var settled atomic.Bool
		client := o.clientOfDelivery(d)
		done := func(err error) {
			if settled.CompareAndSwap(false, true) {
				o.post(client, func() { o.confirmed(callbackURL, d, rest, err) })
			}
		}
		// The sender, within the bound of a hand-off.
		ctx, cancel := o.s.deliverContext()
		var out callOutcome
		if owned := o.s.owned; owned != nil {
			_, out = boundedCall(o.s, &o.s.senderGate, owner, ctx, "WebhookSender.SendFor", func(context.Context) struct{} {
				owned.SendFor(owner, d.CallbackURL, d.BearerToken, d.Body, done)
				return struct{}{}
			})
		} else {
			_, out = boundedCall(o.s, &o.s.senderGate, owner, ctx, "ConfirmingSender.SendConfirmed", func(context.Context) struct{} {
				o.sender.SendConfirmed(d.CallbackURL, d.BearerToken, d.Body, done)
				return struct{}{}
			})
		}
		cancel()
		sent := out == callReturned
		if !sent && settled.CompareAndSwap(false, true) {
			o.release(callbackURL)
		}
		return
	}
}

// confirmed is what the sender said of d: forgotten when it was delivered
// or refused for good, and the next of the URL follows.
func (o *outbox) confirmed(callbackURL string, d storage.Delivery, rest []storage.Delivery, err error) {
	returned := false
	defer func() {
		if !returned {
			// A callback ended the goroutine: the loop takes the URL up.
			o.release(callbackURL)
		}
	}()
	o.settle(callbackURL, d, rest, err)
	returned = true
}

func (o *outbox) settle(callbackURL string, d storage.Delivery, rest []storage.Delivery, err error) {
	var refused interface{ Permanent() bool }
	final := errors.As(err, &refused) && refused.Permanent()
	if err != nil && !final {
		// It stays recorded, and so does what comes after it: the loop
		// takes the URL up again.
		o.release(callbackURL)
		return
	}
	if err != nil {
		o.warn("openadr: a notification was refused for good and is given up", d, err)
	}
	rerr, removed := storeCall(o, "Outbox.RemoveDelivery", func(ctx context.Context) error { return o.store.RemoveDelivery(ctx, d.ID) })
	if !removed {
		o.release(callbackURL)
		return
	}
	if rerr != nil {
		o.warn("openadr: a delivered notification could not be forgotten and may be sent again", d, rerr)
		o.release(callbackURL)
		return
	}
	o.forget(d.ID)
	o.next(callbackURL, rest)
}

// deliveriesTo returns what is recorded for a callback URL, oldest first.
func (o *outbox) deliveriesTo(ctx context.Context, callbackURL string) ([]storage.Delivery, error) {
	if byURL, ok := o.store.(storage.URLOutbox); ok {
		return byURL.DeliveriesTo(ctx, callbackURL)
	}
	all, err := o.store.Deliveries(ctx)
	var queue []storage.Delivery
	for _, d := range all {
		if d.CallbackURL == callbackURL {
			queue = append(queue, d)
		}
	}
	return queue, err
}

// webhookToken returns the bearer token a subscription gives a callback
// URL, and whether it names that URL for a webhook at all.
func webhookToken(rec storage.SubscriptionRecord, callbackURL string) (string, bool) {
	for _, oo := range rec.ObjectOperations {
		if oo.Mechanism != openadr.MechanismWebSocket && oo.CallbackURL == callbackURL {
			return oo.BearerToken, true
		}
	}
	return "", false
}

// run takes up what is recorded and not being delivered: at once, for what
// a VTN before this one left behind, and then every so often.
//
// A callback that ends its goroutine (runtime.Goexit) ends that round: a
// new goroutine takes over.
// do does an event, and accounts for it however it ends.
func (o *outbox) do(f func()) {
	defer func() {
		o.mu.Lock()
		o.waiting--
		o.mu.Unlock()
	}()
	f()
}

// quiet reports whether every event posted to the outbox has been done.
func (o *outbox) quiet() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.waiting == 0
}

func (o *outbox) run() {
	normal := false
	defer func() {
		if normal {
			close(o.done)
			return
		}
		go o.run()
	}()
	o.loop()
	normal = true
}

func (o *outbox) loop() {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		// What was posted before a callback ended the goroutine before
		// this one is done first.
		for f := o.nextEvent(); f != nil; f = o.nextEvent() {
			o.do(f)
		}
		select {
		case <-o.stop:
			return
		case <-o.wake:
			continue
		case <-timer.C:
		}
		o.round()
		timer.Reset(o.every)
	}
}

// round takes up what is recorded and not on its way.
func (o *outbox) round() {
	o.mu.Lock()
	o.tick++
	tick := o.tick
	o.mu.Unlock()
	r, read := storeCall(o, "Outbox.Deliveries", func(ctx context.Context) result[[]storage.Delivery] {
		v, err := o.store.Deliveries(ctx)
		return result[[]storage.Delivery]{v, err}
	})
	if !read {
		return
	}
	if r.err != nil {
		o.s.warnLater("openadr: the recorded notifications could not be read", slog.Any("error", r.err))
		return
	}
	o.reconcile(r.v, tick)
	// Each URL is taken up in a turn of its client.
	seen := map[string]bool{}
	for _, d := range r.v {
		if !seen[d.CallbackURL] {
			seen[d.CallbackURL] = true
			url := d.CallbackURL
			o.post(o.clientOfDelivery(d), func() { o.pump(url) })
		}
	}
}

// stopLoop tells the goroutine of the outbox to stop. It may be called
// more than once and from several goroutines at the same time; done is
// closed when the goroutine has stopped.
func (o *outbox) stopLoop() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stopOnce.Do(func() { close(o.stop) })
}
