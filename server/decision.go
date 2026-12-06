// SPDX-License-Identifier: MIT

package server

import (
	"time"

	"github.com/otfabric/go-openadr/internal/decide"
)

// DefaultDecisionTimeout is the bound of the decision hooks of a request
// when Config.DecisionTimeout is zero.
const DefaultDecisionTimeout = 10 * time.Second

// MaxDecisionTimeout is the largest Config.DecisionTimeout.
const MaxDecisionTimeout = time.Minute

// The admission of each decision hook of requests: how many calls run at
// once, those abandoned included, in all and for one source (the host of
// the client's network address). A call holds its place until it returns.
const (
	decisionsMost      = 512
	decisionsPerSource = 64
)

// ErrDecisionTimedOut is the refusal of a request whose decision hook
// (Config.Validator, Config.Limiter, Config.Authorizer, the Verify of
// Config.Webhooks) did not return within Config.DecisionTimeout, or was not
// called because as many of its calls as it may have run already, in all
// or for the same source. It matches openadr.ErrUnavailable: the VTN
// answers 503, and the client may try again. Nothing is done on behalf of
// such a request: a decision not had never authorizes.
var ErrDecisionTimedOut error = &unavailable{detail: "a decision of the VTN was not had in time"}

// DecisionStats counts the calls of one decision hook of requests (see
// Config.DecisionTimeout).
type DecisionStats struct {
	// Running is the number of calls of the hook that have not returned,
	// those the VTN stopped waiting for included; Abandoned those of them
	// the VTN stopped waiting for.
	Running, Abandoned int
	// AbandonedTotal counts the calls the VTN stopped waiting for, at
	// Config.DecisionTimeout or when the request's context ended, whether
	// or not they have returned since. It never decreases.
	AbandonedTotal uint64
	// Late counts the calls that returned after the VTN had stopped
	// waiting for them: their decision was discarded.
	Late uint64
	// NotCalled counts the requests refused without calling the hook,
	// because 512 of its calls ran, or 64 for the same source, or the
	// request had ended.
	NotCalled uint64
}

// ServerDecisionStats counts the calls of the decision hooks of requests.
type ServerDecisionStats struct {
	Validator, Limiter, Authorizer, Verify DecisionStats
}

// DecisionStats returns the counts of the calls of the decision hooks of
// requests since New.
func (s *Server) DecisionStats() ServerDecisionStats {
	return ServerDecisionStats{
		Validator:  decisionStatsOf(s.validatorHook),
		Limiter:    decisionStatsOf(s.limiterHook),
		Authorizer: decisionStatsOf(s.authorizerHook),
		Verify:     decisionStatsOf(s.verifyHook),
	}
}

func decisionStatsOf(h *decide.Hook) DecisionStats {
	st := h.Stats()
	return DecisionStats{Running: st.Running, Abandoned: st.Abandoned, AbandonedTotal: st.AbandonedTotal, Late: st.Late, NotCalled: st.NotCalled}
}
