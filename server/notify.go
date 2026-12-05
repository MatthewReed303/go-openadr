// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/internal/decide"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/server/storage"
)

// subject is an object something happened to, as the notifications need it.
type subject struct {
	kind openadr.ObjectType
	// programID is the program the object is, or belongs to; empty for an
	// object that belongs to none.
	programID string
	// targeted says the object is a program or event: who sees it is
	// decided by targets. Otherwise it is decided by owner.
	targeted bool
	targets  []string
	// owner is the client ID an object of a VEN carries.
	owner string
	// object returns the object for a subscriber that may see the given
	// targets of it.
	object func(shown []string) any
	// id is the object's own ID, and venID the ven of a resource: where the
	// object is published by MQTT depends on them.
	id, venID string
}

// notifies says the VTN has a way to notify.
func (s *Server) notifies() bool {
	return s.mqtt != nil || s.webhooks != nil || s.sockets != nil
}

// notify tells the subscribers that may see the object what happened to it.
// A subscriber is notified of what a search of its own would show it: the
// objects of its client, and programs and events by the rules for targets,
// with the targets of the subscription in the place of those of a search.
//
// The notifications are prepared on the goroutine of the caller, within
// Config.NotificationTimeout (see prep), and handed in with tk, the ticket
// of the write: they are handed over in the order of the object's writes
// (see tickets). A read has no ticket (nil): its notifications are handed
// over at once.
//
// It runs after the write has succeeded and cannot fail the request.
func (s *Server) notify(ctx context.Context, tk *ticket, op openadr.Operation, sub subject) {
	s.notifyOf(ctx, tk, op, sub.kind, func(context.Context) subject { return sub }, false)
}

// notifyOf is notify for the subject describe returns. When reads says
// describe reads the store, it is called within the bound of the
// preparation.
func (s *Server) notifyOf(ctx context.Context, tk *ticket, op openadr.Operation, kind openadr.ObjectType, describe func(context.Context) subject, reads bool) {
	var (
		work []handoff
		p    *prep
	)
	// Handed in whatever happens: the writes after this one wait for it.
	// What the preparation has to log is logged after that: no code of the
	// application but the calls bounded by the preparation runs while the
	// ticket is held.
	defer func() {
		s.handIn(tk, work)
		if p != nil {
			p.flushLogs()
		}
	}()
	if !s.notifies() {
		return
	}
	p, cancel := s.newPrep(ctx)
	defer cancel()
	var sub subject
	if reads {
		var err error
		if sub, err = read(p, "Store", func(ctx context.Context) (subject, error) { return describe(ctx), nil }); err != nil {
			p.logNotify(subject{kind: kind}, err)
			return
		}
	} else {
		sub = describe(p.ctx)
	}
	// The MQTT binding has topics for what changes an object, and none
	// for a read.
	if s.mqtt != nil && op != openadr.OperationRead {
		p.publish(op, sub)
	}
	if s.webhooks != nil || s.sockets != nil {
		p.subscribers(op, sub)
	}
	work = p.work
}

// prep is the preparation of the notifications of one operation: what it
// reads of the store and the decisions of the Authorizer, each on a
// goroutine of its own and all within Config.NotificationTimeout, after
// which they are given up (ServerStats.AbandonedCalls): a notification
// whose decision did not come in time is not sent
// (ServerStats.NotificationsUndecided). work collects the hand-offs of the
// notifications to the mechanisms, which tickets order.
type prep struct {
	s    *Server
	ctx  context.Context
	work []handoff

	// logs are the entries of the Logger the preparation makes, made by
	// flushLogs once the write's ticket is handed in; flushed says they
	// were. A call given up on that fails later logs at once, on its own
	// goroutine.
	logMu   sync.Mutex
	logs    []func()
	flushed bool
}

// later makes f, an entry of the Logger, after the ticket is handed in, or
// at once when that has happened.
func (p *prep) later(f func()) {
	p.logMu.Lock()
	if !p.flushed {
		p.logs = append(p.logs, f)
		p.logMu.Unlock()
		return
	}
	p.logMu.Unlock()
	f()
}

// logNotify logs, later, that a notification of sub failed with err.
func (p *prep) logNotify(sub subject, err error) {
	p.later(func() { p.s.logNotify(sub, err) })
}

// report logs, later, a call of the application's code that did not
// return normally.
func (p *prep) report(fail *guard.Failure) {
	p.later(func() { p.s.logger.Report(fail) })
}

// flushLogs makes the entries the preparation has collected.
func (p *prep) flushLogs() {
	p.logMu.Lock()
	logs := p.logs
	p.logs, p.flushed = nil, true
	p.logMu.Unlock()
	for _, f := range logs {
		f()
	}
}

// newPrep starts a preparation for an operation whose request has ctx: it
// does not end with the request, which is answered.
func (s *Server) newPrep(ctx context.Context) (*prep, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.notifyTimeout)
	return &prep{s: s, ctx: ctx}, cancel
}

// errPrepTimeout is the error of a read of a preparation that did not
// return within Config.NotificationTimeout.
var errPrepTimeout = errors.New("server: the store did not answer within the bound of the preparation of notifications")

// read calls f, which reads the store, on a goroutine of its own, until
// the preparation runs out of time. One that does not return normally is
// logged and fails with its Failure; one that does not return in time is
// abandoned and counted, and fails with errPrepTimeout.
func read[T any](p *prep, callback string, f func(ctx context.Context) (T, error)) (T, error) {
	type result struct {
		v   T
		err error
	}
	r, fail, ok, refused := within(p.s, p.s.gateOf(callback), "", p.ctx, callback, func() result {
		v, err := f(p.ctx)
		return result{v, err}
	})
	switch {
	case refused:
		return r.v, errPrepNotCalled
	case fail != nil:
		p.report(fail)
		return r.v, fail
	case !ok:
		p.s.stats.abandoned.Add(1)
		return r.v, errPrepTimeout
	}
	return r.v, r.err
}

// allowed is notificationAllowed within the bound of the preparation: a
// decision that does not come in time refuses, and is counted.
func (p *prep) allowed(clientID string, readsAll bool, sub subject, body []byte, nd NotificationDecision) bool {
	s := p.s
	if s.authorizer == nil {
		return true
	}
	// decide reports a decision that comes after p.ctx ended as ended.
	ok, fail, returned, refused := within(s, &s.decisionGate, clientID, p.ctx, "Config.Authorizer", func() bool {
		return s.notificationAllowed(p.ctx, clientID, readsAll, sub, body, nd, p.report)
	})
	switch {
	case refused:
		s.stats.undecided.Add(1)
		return false
	case fail != nil:
		p.report(fail)
		return false
	case !returned:
		s.stats.abandoned.Add(1)
		s.stats.undecided.Add(1)
		return false
	}
	return ok
}

// subscribers prepares the notifications of the subscriptions to webhooks
// and WebSockets.
func (p *prep) subscribers(op openadr.Operation, sub subject) {
	s := p.s
	records, err := read(p, "Store", func(ctx context.Context) ([]storage.SubscriptionRecord, error) {
		return s.store.Subscriptions().List(ctx, storage.SubscriptionFilter{})
	})
	if err != nil {
		p.logNotify(sub, err)
		return
	}
	// Granted targets, per VEN client that subscribes.
	grants := map[string][]string{}
	for _, rec := range records {
		if rec.ProgramID != "" && rec.ProgramID != sub.programID {
			continue
		}
		var matching []openadr.ObjectOperation
		for _, oo := range rec.ObjectOperations {
			if slices.Contains(oo.Objects, sub.kind) && slices.Contains(oo.Operations, op) {
				matching = append(matching, oo)
			}
		}
		if len(matching) == 0 {
			continue
		}

		var shown []string
		if sub.targeted {
			view := targetView{all: rec.ReadsAll, filtered: len(rec.Targets) > 0, match: rec.Targets}
			if !view.all && view.filtered {
				granted, ok := grants[rec.ClientID]
				if !ok {
					if granted, err = p.granted(rec.ClientID); err != nil {
						p.logNotify(sub, err)
						continue
					}
					grants[rec.ClientID] = granted
				}
				view.match = intersect(rec.Targets, granted)
			}
			var visible bool
			if shown, visible = view.show(sub.targets); !visible {
				continue
			}
		} else if !rec.ReadsAll && rec.ClientID != sub.owner {
			continue
		}

		body, err := s.codec.MarshalNotification(openadr.Notification{
			ObjectType: sub.kind, Operation: op, Object: sub.object(shown), Targets: shown,
		})
		if err != nil {
			p.logNotify(sub, err)
			continue
		}
		// One request per callback, and one message to the WebSocket, even
		// when several entries of the subscription ask for it.
		sent := map[string]bool{}
		for _, oo := range matching {
			switch {
			case sent[oo.CallbackURL]:
			case !p.allowed(rec.ClientID, rec.ReadsAll, sub, body, notificationOf(op, rec.ID, oo)):
				// Refused: this one is not sent, the others are asked
				// about on their own.
			case oo.Mechanism == openadr.MechanismWebSocket:
				if s.sockets != nil {
					client := rec.ClientID
					p.work = append(p.work, handoff{owner: client, object: sub.kind, f: func() {
						s.sockets.send(client, body, func() { s.notified(MechanismWebSocket, sub, op) })
					}})
				}
			case s.webhooks != nil:
				owner, subscriptionID, url, token := rec.ClientID, rec.ID, oo.CallbackURL, oo.BearerToken
				if s.outbox != nil {
					// The delivery's ID and time are the write's; the
					// clock is read within the bound of the preparation.
					meta, merr := read(p, "Config.Now", func(context.Context) (openadr.Metadata, error) { return s.created() })
					p.work = append(p.work, handoff{owner: owner, object: sub.kind, f: func() {
						s.notified(MechanismWebhook, sub, op)
						s.outbox.add(owner, subscriptionID, url, token, body, meta, merr)
					}})
				} else {
					p.work = append(p.work, handoff{owner: owner, object: sub.kind, f: func() {
						s.notified(MechanismWebhook, sub, op)
						s.sendWebhook(owner, url, token, body)
					}})
				}
			}
			// The callback URL of a WebSocket entry is empty.
			sent[oo.CallbackURL] = true
		}
	}
}

// granted is grantedTargets within the bound of the preparation.
func (p *prep) granted(clientID string) ([]string, error) {
	return read(p, "Store", func(ctx context.Context) ([]string, error) { return p.s.grantedTargets(ctx, clientID) })
}

// ownedSender is a WebhookSender that keeps the notifications of each
// client apart, so that one client's webhooks cannot hold up another's.
// When Config.Webhooks implements it, every notification is handed to it
// with SendFor, and owner is the client ID of the subscription.
type ownedSender interface {
	SendFor(owner, callbackURL, bearerToken string, body []byte, done func(error))
}

// sendWebhook hands a notification to the sender, without an outbox,
// within the bound of a hand-off (see deliver).
func (s *Server) sendWebhook(owner, url, token string, body []byte) {
	if s.owned != nil {
		s.deliver(&s.webhookGate, owner, "WebhookSender.SendFor", func() { s.owned.SendFor(owner, url, token, body, ignoreResult) })
		return
	}
	s.deliver(&s.webhookGate, owner, "WebhookSender.Send", func() { s.webhooks.Send(url, token, body) })
}

// ignoreResult is the done function of a notification nobody waits for.
func ignoreResult(error) {}

// notificationOf describes, for an Authorizer, the notification of a
// subscription entry.
func notificationOf(op openadr.Operation, subscriptionID string, oo openadr.ObjectOperation) NotificationDecision {
	nd := NotificationDecision{Operation: op, Mechanism: MechanismWebhook, SubscriptionID: subscriptionID, CallbackURL: oo.CallbackURL}
	if oo.Mechanism == openadr.MechanismWebSocket {
		nd.Mechanism, nd.CallbackURL = MechanismWebSocket, ""
	}
	return nd
}

func (s *Server) logNotify(sub subject, err error) {
	s.logger.Error("openadr: notification failed", slog.String("object", string(sub.kind)), slog.Any("error", err))
}

// --- subscriptions

// subscriptionSubject describes a subscription to the notifications: it is
// an object of the client that made it.
func subscriptionSubject(sub openadr.Subscription) subject {
	return subject{kind: openadr.ObjectSubscription, id: sub.ID, programID: sub.ProgramID, owner: sub.ClientID,
		object: func([]string) any { return sub }}
}

// findSubscription loads the subscription named in the path, if the client
// may see it.
func (s *Server) findSubscription(r *http.Request, id auth.Identity) (storage.SubscriptionRecord, error) {
	objectID, err := pathID(r)
	if err != nil {
		return storage.SubscriptionRecord{}, err
	}
	rec, err := s.store.Subscriptions().Get(r.Context(), objectID)
	if err != nil {
		return rec, err
	}
	if !owns(id, rec.ClientID) {
		return storage.SubscriptionRecord{}, errHidden
	}
	return rec, nil
}

// verifyCallbacks checks every callback URL of a subscription that old, the
// subscription it replaces, did not already have. A subscription names at
// most Limits.CallbackURLs distinct URLs; they are verified a few at a
// time, and the first that fails, in the order of objectOperations, is the
// one reported.
func (s *Server) verifyCallbacks(ctx context.Context, source string, sub openadr.Subscription, old *openadr.Subscription) error {
	verified := map[string]bool{}
	if old != nil {
		for _, oo := range old.ObjectOperations {
			if oo.Mechanism != openadr.MechanismWebSocket {
				verified[oo.CallbackURL] = true
			}
		}
	}
	type check struct {
		field, url string
	}
	var checks []check
	distinct := map[string]bool{}
	for i, oo := range sub.ObjectOperations {
		field := fmt.Sprintf("objectOperations[%d]", i)
		if oo.Mechanism == openadr.MechanismWebSocket {
			if s.sockets == nil {
				return &openadr.ValidationError{Field: field + ".mechanism", Reason: "is WEBSOCKET, and this VTN does not notify by WebSocket"}
			}
			continue
		}
		if s.webhooks == nil {
			return &openadr.ValidationError{Field: field + ".mechanism", Reason: "is WEBHOOK, and this VTN does not notify by webhook"}
		}
		if !distinct[oo.CallbackURL] {
			distinct[oo.CallbackURL] = true
			if most := s.limits.callbackURLs; most > 0 && len(distinct) > most {
				return &openadr.ValidationError{Field: field + ".callbackUrl", Reason: fmt.Sprintf("is one more than the %d distinct callback URLs this VTN takes in a subscription", most)}
			}
			if !verified[oo.CallbackURL] {
				checks = append(checks, check{field, oo.CallbackURL})
			}
		}
	}
	urls := make([]string, len(checks))
	for i, c := range checks {
		urls[i] = c.url
	}
	for i, err := range s.verifyAll(ctx, source, urls) {
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, ErrDecisionTimedOut) {
				return ErrDecisionTimedOut
			}
			return &openadr.ValidationError{Field: checks[i].field + ".callbackUrl", Reason: err.Error()}
		}
	}
	// A verification that succeeded after the client went away does not
	// make a subscription for it.
	return ctx.Err()
}

// verifyAll verifies the URLs, verifyAtOnce at a time, all within
// Config.DecisionTimeout, and returns the error of each: ErrDecisionTimedOut
// for one whose Verify did not return in time, or was not called (see
// decide.Call). source is the client's, for the admission of Verify.
func (s *Server) verifyAll(ctx context.Context, source string, urls []string) []error {
	bctx, cancel := context.WithTimeout(ctx, s.decisionTimeout)
	defer cancel()
	errs := make([]error, len(urls))
	var wg sync.WaitGroup
	slots := make(chan struct{}, verifyAtOnce)
	for i := range urls {
		wg.Add(1)
		go s.verifyOne(bctx, source, urls, errs, i, slots, &wg)
	}
	// Each verifyOne returns by the end of bctx: a Verify that runs on is
	// abandoned, and keeps its place in the admission until it returns.
	wg.Wait()
	if ctx.Err() == nil {
		for i, err := range errs {
			if errors.Is(err, context.DeadlineExceeded) {
				errs[i] = ErrDecisionTimedOut
			}
		}
	}
	return errs
}

// errNotVerified is the error of a Verify that did not return normally,
// as the client that named the URL is told it.
var errNotVerified = errors.New("could not be verified")

// verifyOne verifies urls[i] into errs[i] when it has a slot, by a call of
// Verify on a goroutine of its own (decide.Call) that it waits for until
// ctx ends. A Verify that does not return normally is logged, and the URL
// counts as not verified.
func (s *Server) verifyOne(ctx context.Context, source string, urls []string, errs []error, i int, slots chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	select {
	case slots <- struct{}{}:
	case <-ctx.Done():
		errs[i] = ctx.Err()
		return
	}
	defer func() { <-slots }()
	err, fail, out := decide.Call(ctx, s.verifyHook, s.decisionTimeout, source, func(ctx context.Context) error {
		return s.webhooks.Verify(ctx, urls[i])
	})
	switch out {
	case decide.Failed:
		s.logger.Report(fail)
		errs[i] = errNotVerified
	case decide.TimedOut, decide.NotCalled:
		errs[i] = ErrDecisionTimedOut
	case decide.Ended:
		errs[i] = ctx.Err()
	default:
		errs[i] = err
	}
}

// verifyAtOnce is how many callback URLs of one subscription are verified
// at the same time.
const verifyAtOnce = 4

func (s *Server) getSubscription(w http.ResponseWriter, r *http.Request, id auth.Identity) {
	rec, err := s.findSubscription(r, id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !s.authorize(w, r, id, openadr.ObjectSubscription, rec.ID, s.subscriptionCopy(rec.Subscription)) {
		return
	}
	if s.reads {
		s.notify(r.Context(), nil, openadr.OperationRead, subscriptionSubject(rec.Subscription))
	}
	writeObject(s, w, r, http.StatusOK, s.codec.Subscriptions, rec.Subscription)
}

func (s *Server) createSubscription(w http.ResponseWriter, r *http.Request, id auth.Identity) {
	sub, _, err := readObject(s, w, r, s.codec.Subscriptions)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// The VTN writes clientID from the token, and remembers what kind of
	// client subscribed.
	sub.ClientID = id.ClientID
	// Asked before the callback URLs are verified: verifying sends a
	// request to each.
	if !s.authorize(w, r, id, openadr.ObjectSubscription, "", s.subscriptionCopy(sub)) {
		return
	}
	if err = s.verifyCallbacks(r.Context(), decide.Source(r.RemoteAddr), sub, nil); err != nil {
		s.fail(w, r, err)
		return
	}
	if sub.Metadata, err = s.created(); err != nil {
		s.fail(w, r, err)
		return
	}
	rec := storage.SubscriptionRecord{Subscription: sub, ReadsAll: id.IsBusinessLogic()}
	if err := s.storeSubscription(r.Context(), rec); err != nil {
		s.fail(w, r, err)
		return
	}
	writeObject(s, w, r, http.StatusCreated, s.codec.Subscriptions, sub)
}

func (s *Server) updateSubscription(w http.ResponseWriter, r *http.Request, id auth.Identity) {
	old, err := s.findSubscription(r, id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	sub, _, err := readObject(s, w, r, s.codec.Subscriptions)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// Whose subscription it is does not change.
	sub.Metadata, sub.ClientID = old.Metadata, old.ClientID
	if !s.authorize(w, r, id, openadr.ObjectSubscription, old.ID, s.subscriptionCopy(sub)) {
		return
	}
	if err = s.verifyCallbacks(r.Context(), decide.Source(r.RemoteAddr), sub, &old.Subscription); err != nil {
		s.fail(w, r, err)
		return
	}
	sub.Metadata = s.modified(old.Metadata)
	rec := storage.SubscriptionRecord{Subscription: sub, ReadsAll: old.ReadsAll}
	key := objectKey(openadr.ObjectSubscription, old.ID)
	err = s.writeReserved(r.Context(), []string{key}, key, func(ctx context.Context) error {
		return s.store.Subscriptions().Update(ctx, rec)
	}, func(ctx context.Context, tk *ticket) {
		s.notify(ctx, tk, openadr.OperationUpdate, subscriptionSubject(sub))
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeObject(s, w, r, http.StatusOK, s.codec.Subscriptions, sub)
}

func (s *Server) deleteSubscription(w http.ResponseWriter, r *http.Request, id auth.Identity) {
	rec, err := s.findSubscription(r, id)
	if err == nil && !s.authorize(w, r, id, openadr.ObjectSubscription, rec.ID, s.subscriptionCopy(rec.Subscription)) {
		return
	}
	var gone storage.SubscriptionRecord
	if err == nil {
		key := objectKey(openadr.ObjectSubscription, rec.ID)
		err = s.writeReserved(r.Context(), []string{key}, key, func(ctx context.Context) error {
			var err error
			gone, err = s.store.Subscriptions().Delete(ctx, rec.ID)
			return err
		}, func(ctx context.Context, tk *ticket) {
			s.notify(ctx, tk, openadr.OperationDelete, subscriptionSubject(gone.Subscription))
		})
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeObject(s, w, r, http.StatusOK, s.codec.Subscriptions, gone.Subscription)
}

func (s *Server) listSubscriptions(w http.ResponseWriter, r *http.Request, id auth.Identity) {
	pg, err := parsePage(r)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	q := r.URL.Query()
	f := storage.SubscriptionFilter{ClientName: q.Get("clientName"), ClientID: ownerFilter(id)}
	if f.ProgramID, err = queryID(r, "programID"); err != nil {
		s.fail(w, r, err)
		return
	}
	// The objects parameter selects subscriptions to any of the named kinds.
	var kinds []openadr.ObjectType
	for _, o := range q["objects"] {
		switch kind := openadr.ObjectType(o); kind {
		case openadr.ObjectProgram, openadr.ObjectEvent, openadr.ObjectReport,
			openadr.ObjectSubscription, openadr.ObjectVEN, openadr.ObjectResource:
			kinds = append(kinds, kind)
		default:
			s.fail(w, r, invalidParam("objects", "holds a value that is not an object type"))
			return
		}
	}
	all, err := s.store.Subscriptions().List(r.Context(), f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]openadr.Subscription, 0, len(all))
	for _, rec := range all {
		wanted := len(kinds) == 0
		for _, oo := range rec.ObjectOperations {
			wanted = wanted || slices.ContainsFunc(oo.Objects, func(o openadr.ObjectType) bool { return slices.Contains(kinds, o) })
		}
		if wanted {
			out = append(out, rec.Subscription)
		}
	}
	if !s.authorize(w, r, id, openadr.ObjectSubscription, "", nil) {
		return
	}
	if s.reads {
		for _, sub := range paginate(out, pg) {
			s.notify(r.Context(), nil, openadr.OperationRead, subscriptionSubject(sub))
		}
	}
	writeList(s, w, r, s.codec.Subscriptions, out, pg)
}

// subscriptionCopy returns a copy of sub for an Authorizer.
func (s *Server) subscriptionCopy(sub openadr.Subscription) func() any {
	return func() any { return copyOf(s.codec.Subscriptions, sub) }
}

// storeSubscription creates rec, within the client's limit of
// subscriptions, and notifies of it.
func (s *Server) storeSubscription(ctx context.Context, rec storage.SubscriptionRecord) error {
	q := quota{max: s.limits.subscriptions, noun: "subscriptions", count: counter(s.store.Subscriptions(),
		func(c string) storage.SubscriptionFilter { return storage.SubscriptionFilter{ClientID: c} })}
	var keys []string
	if q.max > 0 {
		keys = []string{quotaKey(q.noun, rec.ClientID)}
	}
	return s.writeReserved(ctx, keys, objectKey(openadr.ObjectSubscription, rec.ID), func(ctx context.Context) error {
		if q.max > 0 {
			if err := q.admit(ctx, rec.ClientID); err != nil {
				return err
			}
		}
		return s.store.Subscriptions().Create(ctx, rec)
	}, func(ctx context.Context, tk *ticket) {
		s.notify(ctx, tk, openadr.OperationCreate, subscriptionSubject(rec.Subscription))
	})
}
