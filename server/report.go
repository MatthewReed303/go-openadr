// SPDX-License-Identifier: MIT

package server

import (
	"fmt"
	"net/http"
	"time"
)

// RequestOutcome is what became of a request, as a RequestReport says.
type RequestOutcome int

const (
	// OutcomeAnswered: the operation was carried out, or refused by its
	// own checks (a body that is not valid, an object that does not
	// exist), and answered with Status.
	OutcomeAnswered RequestOutcome = iota
	// OutcomeNotAnswered: nothing was written, because what the VTN called
	// (a handler of the store, a callback) panicked or called
	// runtime.Goexit; net/http closes the connection. Status is 0.
	OutcomeNotAnswered
	// OutcomeUnauthenticated: 401, no bearer token where one is needed,
	// or one the Validator refused (auth.ErrInvalidToken).
	OutcomeUnauthenticated
	// OutcomeValidatorFailed: the Validator failed otherwise, returned an
	// identity without a client ID, or did not return normally (it
	// panicked or called runtime.Goexit): 500.
	OutcomeValidatorFailed
	// OutcomeScope: 403, the token lacks the scope of the operation.
	OutcomeScope
	// OutcomeLimited: 429, the Limiter refused the request; 500 for a
	// Limiter that panicked or called runtime.Goexit.
	OutcomeLimited
	// OutcomeForbidden: 403 by the access rules of the VTN, such as a
	// BL_VEN_REQUEST of a VEN.
	OutcomeForbidden
	// OutcomeHidden: answered as if the object did not exist (404, or 409
	// for the ven of a resource) because it belongs to another client or
	// has targets the client was not granted.
	OutcomeHidden
	// OutcomeRefused: the Authorizer refused, or failed.
	OutcomeRefused
	// OutcomeDecisionEnded: 503, the Authorizer or the Validator allowed
	// after the request's context ended, or the Authorizer after Close; or
	// the request's context ended while a decision hook ran.
	OutcomeDecisionEnded
	// OutcomeDecisionTimedOut: 503, a decision hook (the Validator, the
	// Limiter, the Authorizer, the verification of a callback URL) did not
	// return within Config.DecisionTimeout or was not called
	// (ErrDecisionTimedOut).
	OutcomeDecisionTimedOut
)

func (o RequestOutcome) String() string {
	switch o {
	case OutcomeAnswered:
		return "answered"
	case OutcomeNotAnswered:
		return "not answered"
	case OutcomeUnauthenticated:
		return "unauthenticated"
	case OutcomeValidatorFailed:
		return "validator failed"
	case OutcomeScope:
		return "scope"
	case OutcomeLimited:
		return "limited"
	case OutcomeForbidden:
		return "forbidden"
	case OutcomeHidden:
		return "hidden"
	case OutcomeRefused:
		return "refused"
	case OutcomeDecisionEnded:
		return "decision ended"
	case OutcomeDecisionTimedOut:
		return "decision timed out"
	}
	return "RequestOutcome(" + fmt.Sprint(int(o)) + ")"
}

// RequestReport is what became of a request, as Config.OnRequestDone
// receives it. Its stage is "answered": the status was written to the
// http.ResponseWriter, which says nothing of whether the client received
// it; for a WebSocket, that the connection was handed over (101).
type RequestReport struct {
	// ID identifies the request among those the VTN took since New, from
	// 1. It is the ID of the AuthorizationRequest and AuthorizationDecision
	// of the request, and of its notifications. It is not a label.
	ID uint64
	// ClientID is the client the Validator named for the token: empty
	// before the token was validated, when it was refused, and for a
	// request without a token, which Anonymous marks on a VTN with
	// AllowAnonymous.
	ClientID  string
	Anonymous bool
	// RemoteAddr is the network address of the client, as net/http has
	// it: an address, not an identity.
	RemoteAddr string
	// Operation names the operation as Metrics does.
	Operation string
	// Status is the HTTP status written, 0 for none.
	Status  int
	Outcome RequestOutcome
	// Err is the error behind the outcome, when there is one: that of the
	// Validator, the Limiter or the Authorizer, ErrDecisionEnded, or the
	// error the VTN answered. Its text is for the application's log.
	Err error
	// Duration is how long the request took to be answered.
	Duration time.Duration
}

// tracked is what the VTN records of a request while it serves it, for
// its RequestReport and its decisions.
type tracked struct {
	id        uint64
	clientID  string
	anonymous bool
	outcome   RequestOutcome
	err       error
}

type trackKey struct{}

// trackOf returns the record of r, nil when the VTN records nothing.
func trackOf(r *http.Request) *tracked {
	t, _ := r.Context().Value(trackKey{}).(*tracked)
	return t
}

// classify records the outcome of r, when the VTN records one.
func classify(r *http.Request, o RequestOutcome, err error) {
	if t := trackOf(r); t != nil {
		t.outcome, t.err = o, err
	}
}

// identified records the client of r.
func identified(r *http.Request, clientID string, anonymous bool) {
	if t := trackOf(r); t != nil {
		t.clientID, t.anonymous = clientID, anonymous
	}
}

// requestDone reports the request t to OnRequestDone.
func (s *Server) requestDone(t *tracked, o *observed, r *http.Request, op string, start time.Time) {
	if s.onRequestDone == nil {
		return
	}
	rep := RequestReport{ID: t.id, ClientID: t.clientID, Anonymous: t.anonymous, RemoteAddr: r.RemoteAddr,
		Operation: op, Status: o.status, Outcome: t.outcome, Err: t.err, Duration: time.Since(start)}
	if o.status == 0 && rep.Outcome == OutcomeAnswered {
		rep.Outcome = OutcomeNotAnswered
	}
	s.logger.CallIsolated("Config.OnRequestDone", func() { s.onRequestDone(rep) })
}
