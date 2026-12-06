// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/internal/decide"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/wire"
)

// Authorizer decides whether the VTN carries out an operation of a client:
// set it as Config.Authorizer. It returns nil to allow the operation, and
// an error to refuse it.
//
// It is supplemental: the VTN asks it after its own checks, which it
// answers without asking (a bearer token the Validator accepted, the scope
// of the operation, the Limiter, a path and query that are valid, an
// object the client may see, a body that decodes and validates, and the
// access rules of the VTN for a create or an update: a VEN writes only its
// own objects, with the client ID and targets the VTN gives them), and
// before any effect: the store, the verification of a callback URL, a
// notification, the answer. It can only refuse what the VTN would do; it
// cannot widen it. A create, update or delete is checked again by the VTN
// when it is stored, under its lock, as without an Authorizer.
//
// The error selects the answer, a Problem as the specification has it:
// openadr.ErrBadRequest, openadr.ErrInvalid or an *openadr.ValidationError
// 400 (the field and reason of a ValidationError are the detail),
// openadr.ErrUnauthorized 401, openadr.ErrNotFound 404 (to hide that the
// object exists), openadr.ErrConflict 409, openadr.ErrTooManyRequests 429,
// openadr.ErrServer 500, openadr.ErrUnavailable 503, and any other error
// 403. Its text is not sent to the client.
//
// It is asked once for each operation, on a goroutine of its own while the
// request waits for it, with the request's context and a deadline of
// Config.DecisionTimeout: one that has not returned by then, or that is
// not asked because as many of its calls run as the VTN lets run (512, and
// 64 for the client's network address), refuses with ErrDecisionTimedOut
// (503), and is counted (Server.DecisionStats). Its answer, when it comes,
// is discarded. While it runs the request holds its goroutine and its
// connection, and no lock of the VTN.
// It is also asked before each notification the VTN would send to a
// subscription by webhook or WebSocket, and before each message to the
// MQTT topics of one VEN (AuthorizationRequest.Notification), on the
// goroutine of the request that changed the object, with that request's
// context without its cancellation: a refusal drops that notification and
// keeps the subscription. A notification the Outbox records is not asked
// about again when it is sent again.
//
// A decision is for one operation, or one notification; the VTN keeps no
// grant. To end what a client may do, refuse its requests here and revoke
// its token; a WebSocket stays open until the client or Close ends it (its
// notifications are still asked about), and a subscription until it is
// deleted.
//
// A decision about a request that panics or calls runtime.Goexit refuses
// with 500; a decision about a notification that does refuses that
// notification. A decision that returns nil after Close was called, or
// after the context it was given ended, refuses with ErrDecisionEnded
// (503): the VTN cannot take a decision back earlier, since it cannot stop
// the function. One that calls Close itself and allows has refused the same
// way. Each decision, whatever its outcome, is reported to
// Config.OnAuthorization.
type Authorizer func(ctx context.Context, req *AuthorizationRequest) error

// AuthorizationRequest is what an Authorizer decides: a description of
// the operation. Changing it changes nothing the VTN does.
type AuthorizationRequest struct {
	// ID identifies the request among those the VTN took since New, from
	// 1: the ID of its RequestReport. For a notification it is the ID of
	// the request that changed the object.
	ID uint64
	// ClientID and Scopes are what the Validator returned for the bearer
	// token: a validated credential, as far as the Validator validates.
	// For a notification ClientID is that of the token that created the
	// subscription, and Scopes is nil. ClientID is empty and Anonymous
	// set for a request without a token, on a VTN with AllowAnonymous.
	ClientID  string
	Scopes    []string
	Anonymous bool
	// BusinessLogic says the client reads every object (scope read_all):
	// for a notification, the client did when it subscribed.
	BusinessLogic bool
	// RemoteAddr is the network address of the client, as net/http has
	// it: an address, not an identity. Empty for a notification.
	RemoteAddr string
	// Operation names the operation as Metrics does, such as
	// "PUT /events/{id}"; empty for a notification.
	Operation string
	// ObjectType is the kind of object the operation or notification is
	// about, and ObjectID the ID of the object in the path of the request,
	// or of the object of a notification. ObjectType is empty for
	// GET /notifiers, GET /notifiers/ws and the MQTT topic operations,
	// whose ObjectID is the program or ven in their path.
	ObjectType openadr.ObjectType
	ObjectID   string
	// Object is a copy of the object: for a create or an update, as the
	// VTN would store it, with the client ID and the targets its access
	// rules give it and without the metadata of a create; for a read or a
	// delete by ID, as the client may see it; for a notification, as it
	// would be sent. Nil for a search and the operations without an
	// object. Its type is that of the package openadr, such as
	// openadr.Event, or for a subscription openadr.Subscription.
	Object any
	// Query is a copy of the query of the request.
	Query url.Values
	// Notification describes the notification asked about, nil for a
	// request.
	Notification *NotificationDecision
}

// NotificationDecision is the notification an AuthorizationRequest is
// about.
type NotificationDecision struct {
	// Operation is what happened to the object.
	Operation openadr.Operation
	// Mechanism is MechanismWebhook, MechanismWebSocket or MechanismMQTT.
	Mechanism string
	// SubscriptionID is the subscription notified by webhook or
	// WebSocket, CallbackURL the webhook's URL. Topic is the MQTT topic of
	// a ven, and VENID that ven; the client is the ven's.
	SubscriptionID string
	CallbackURL    string
	Topic          string
	VENID          string
}

// ErrDecisionEnded is the refusal of an operation whose Authorizer allowed
// it after Close was called or after the request's context ended, or
// whose Validator accepted its token after that context ended. It matches
// openadr.ErrUnavailable: the VTN answers 503.
var ErrDecisionEnded = fmt.Errorf("%w: server: the decision returned after the request or the server ended", openadr.ErrUnavailable)

// errNotReturned is the error of a decision that ended its goroutine, as a
// report of the request has it.
var errNotReturned = errors.New("server: the decision did not return (runtime.Goexit)")

// DecisionOutcome is how an Authorizer decided.
type DecisionOutcome int

const (
	// DecisionAllowed: the Authorizer returned nil in time.
	DecisionAllowed DecisionOutcome = iota
	// DecisionRefused: it returned an error.
	DecisionRefused
	// DecisionFailed: it panicked or called runtime.Goexit.
	DecisionFailed
	// DecisionEnded: it returned nil after Close was called or the
	// context of the decision ended, or that context ended while it ran;
	// refused with ErrDecisionEnded.
	DecisionEnded
	// DecisionTimedOut: a decision about a request that did not return
	// within Config.DecisionTimeout, or was not asked (see Authorizer);
	// refused with ErrDecisionTimedOut.
	DecisionTimedOut
)

func (o DecisionOutcome) String() string {
	switch o {
	case DecisionAllowed:
		return "allowed"
	case DecisionRefused:
		return "refused"
	case DecisionFailed:
		return "failed"
	case DecisionEnded:
		return "ended"
	case DecisionTimedOut:
		return "timed out"
	}
	return "DecisionOutcome(" + fmt.Sprint(int(o)) + ")"
}

// AuthorizationDecision is a decision of the Authorizer, as
// Config.OnAuthorization receives it. Its stage is "decided": an allowed
// operation may still be refused by the VTN when it stores it, or fail; a
// notification allowed is not one delivered.
type AuthorizationDecision struct {
	// ID is the ID of the request, the key that joins the decision to its
	// RequestReport.
	ID uint64
	// ClientID, Anonymous, RemoteAddr, Operation, ObjectType, ObjectID and
	// Notification are those of the AuthorizationRequest.
	ClientID     string
	Anonymous    bool
	RemoteAddr   string
	Operation    string
	ObjectType   openadr.ObjectType
	ObjectID     string
	Notification *NotificationDecision
	// Outcome is the decision, and Status the HTTP status the VTN answers
	// a refusal with: 0 when allowed, and for a notification.
	Outcome DecisionOutcome
	Status  int
	// Err is the error of a refusal: the Authorizer's, ErrDecisionEnded,
	// or the failure of one that did not return normally. Its text is for
	// the application's log, never sent to the client.
	Err error
	// Duration is how long the Authorizer took.
	Duration time.Duration
}

// refusal is the answer to a refused operation.
type refusal struct {
	status int
	detail string
	err    error
}

// refusalOf returns the answer to err, the refusal of an Authorizer.
func refusalOf(err error) *refusal {
	if invalid, ok := errors.AsType[*openadr.ValidationError](err); ok {
		return &refusal{status: http.StatusBadRequest, detail: invalid.Field + " " + invalid.Reason, err: err}
	}
	for _, m := range []struct {
		target error
		status int
	}{
		{openadr.ErrBadRequest, http.StatusBadRequest},
		{openadr.ErrInvalid, http.StatusBadRequest},
		{openadr.ErrUnauthorized, http.StatusUnauthorized},
		{openadr.ErrNotFound, http.StatusNotFound},
		{openadr.ErrConflict, http.StatusConflict},
		{openadr.ErrTooManyRequests, http.StatusTooManyRequests},
		{openadr.ErrServer, http.StatusInternalServerError},
		{openadr.ErrUnavailable, http.StatusServiceUnavailable},
	} {
		if errors.Is(err, m.target) {
			return &refusal{status: m.status, err: err}
		}
	}
	return &refusal{status: http.StatusForbidden, detail: "the VTN refuses this operation", err: err}
}

// decide asks the Authorizer about ar, and reports the decision to
// OnAuthorization. It returns nil when the operation may go on, and the
// refusal otherwise. t is the request's record, nil for none. report takes
// the Failure of a decision that did not return normally, for the Logger;
// nil reports it at once.
func (s *Server) decide(ctx context.Context, ar *AuthorizationRequest, t *tracked, report func(*guard.Failure)) (ref *refusal) {
	if report == nil {
		report = s.logger.Report
	}
	d := AuthorizationDecision{ID: ar.ID, ClientID: ar.ClientID, Anonymous: ar.Anonymous, RemoteAddr: ar.RemoteAddr,
		Operation: ar.Operation, ObjectType: ar.ObjectType, ObjectID: ar.ObjectID, Notification: ar.Notification}
	if t != nil && ar.Notification == nil {
		// Until it has returned, the request is refused: a decision that
		// ends its goroutine is reported so.
		t.outcome, t.err = OutcomeRefused, errNotReturned
	}
	start := time.Now()
	returned := false
	defer func() {
		if !returned {
			d.Outcome, d.Err, d.Duration = DecisionFailed, errNotReturned, time.Since(start)
			s.reportDecision(d)
		}
	}()
	var (
		aerr            error
		fail            *guard.Failure
		timedOut, ended bool
	)
	if ar.Notification == nil {
		// A request: on a goroutine of its own, within DecisionTimeout.
		var out decide.Outcome
		aerr, fail, out = decide.Call(ctx, s.authorizerHook, s.decisionTimeout, decide.Source(ar.RemoteAddr), func(ctx context.Context) error {
			return s.authorizer(ctx, ar)
		})
		timedOut = out == decide.TimedOut || out == decide.NotCalled
		ended = out == decide.Ended
	} else {
		fail = guard.Try("Config.Authorizer", func() { aerr = s.authorizer(ctx, ar) })
	}
	returned = true
	d.Duration = time.Since(start)
	switch {
	case fail != nil:
		report(fail)
		d.Outcome, d.Err = DecisionFailed, fail
		ref = &refusal{status: http.StatusInternalServerError, err: fail}
	case timedOut:
		d.Outcome, d.Err = DecisionTimedOut, ErrDecisionTimedOut
		ref = &refusal{status: http.StatusServiceUnavailable, err: ErrDecisionTimedOut}
	case ended:
		d.Outcome, d.Err = DecisionEnded, ErrDecisionEnded
		ref = &refusal{status: http.StatusServiceUnavailable, err: ErrDecisionEnded}
	case aerr != nil:
		d.Outcome, d.Err = DecisionRefused, aerr
		ref = refusalOf(aerr)
	case s.closed.Load() || ctx.Err() != nil:
		d.Outcome, d.Err = DecisionEnded, ErrDecisionEnded
		ref = &refusal{status: http.StatusServiceUnavailable, err: ErrDecisionEnded}
	default:
		d.Outcome = DecisionAllowed
	}
	if ref != nil && ar.Notification == nil {
		d.Status = ref.status
	}
	if t != nil && ar.Notification == nil {
		t.outcome, t.err = OutcomeAnswered, nil
		if ref != nil {
			t.outcome, t.err = OutcomeRefused, ref.err
			switch d.Outcome {
			case DecisionEnded:
				t.outcome = OutcomeDecisionEnded
			case DecisionTimedOut:
				t.outcome = OutcomeDecisionTimedOut
			case DecisionAllowed, DecisionRefused, DecisionFailed:
			}
		}
	}
	s.reportDecision(d)
	return ref
}

// reportDecision calls OnAuthorization. One that does not return normally
// is stopped and logged, and changes nothing.
func (s *Server) reportDecision(d AuthorizationDecision) {
	if s.onAuthorization != nil {
		s.logger.CallIsolated("Config.OnAuthorization", func() { s.onAuthorization(d) })
	}
}

// authorize asks the Authorizer about the operation of r, when there is
// one, and answers a refusal. It reports whether the operation may go on.
// object returns a copy of the object the operation is about, or nil.
func (s *Server) authorize(w http.ResponseWriter, r *http.Request, id auth.Identity, kind openadr.ObjectType, objectID string, object func() any) bool {
	if s.authorizer == nil {
		return true
	}
	t := trackOf(r)
	ar := &AuthorizationRequest{ClientID: id.ClientID, Scopes: slices.Clone(id.Scopes), Anonymous: id.ClientID == "",
		BusinessLogic: id.IsBusinessLogic(), RemoteAddr: r.RemoteAddr, Operation: s.opOf(r), ObjectType: kind, ObjectID: objectID}
	if t != nil {
		ar.ID = t.id
	}
	if q := r.URL.Query(); len(q) > 0 {
		ar.Query = q
	}
	if object != nil {
		ar.Object = object()
	}
	ref := s.decide(r.Context(), ar, t, nil)
	if ref == nil {
		return true
	}
	if ref.status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	s.problem(w, r, ref.status, ref.detail)
	return false
}

// notificationAllowed asks the Authorizer, when there is one, whether the
// client of a subscription or a ven is sent a notification. body is the
// notification as it would be sent.
func (s *Server) notificationAllowed(ctx context.Context, clientID string, readsAll bool, sub subject, body []byte, nd NotificationDecision, report func(*guard.Failure)) bool {
	if s.authorizer == nil {
		return true
	}
	ar := &AuthorizationRequest{ClientID: clientID, BusinessLogic: readsAll, ObjectType: sub.kind, ObjectID: sub.id, Notification: &nd}
	if t, ok := ctx.Value(trackKey{}).(*tracked); ok {
		ar.ID = t.id
	}
	if n, err := s.codec.UnmarshalNotification(body); err == nil {
		ar.Object = n.Object
	}
	return s.decide(ctx, ar, nil, report) == nil
}

// copyOf returns a copy of v that shares nothing with it, by way of its
// encoding, for the description of an operation.
func copyOf[T any](c wire.ObjectCodec[T], v T) any {
	if body, err := c.Marshal(v, wire.Object); err == nil {
		if cp, _, err := c.Unmarshal(body); err == nil {
			return cp
		}
	}
	// What cannot be encoded (a store may hold anything) is not described.
	return nil
}

// MetricsExtensions are the optional interfaces of Metrics that the VTN
// found on Config.Metrics, by type assertion, at New.
type MetricsExtensions struct {
	Notification     bool // NotificationMetrics
	Socket           bool // SocketMetrics
	NotificationLoss bool // NotificationLossMetrics
}

// MetricsExtensions returns which optional interfaces of Metrics the
// Config.Metrics of s implements, and so which of their methods the VTN
// calls. A wrapper of a Metrics must implement (and forward) them itself:
// a struct that embeds the Metrics interface implements none of them.
func (s *Server) MetricsExtensions() MetricsExtensions {
	return MetricsExtensions{Notification: s.notifications != nil, Socket: s.socketMetrics != nil, NotificationLoss: s.lossMetrics != nil}
}
