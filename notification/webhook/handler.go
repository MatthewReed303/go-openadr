// SPDX-License-Identifier: MIT

package webhook

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/decide"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/wire"
	"github.com/otfabric/go-openadr/internal/wire/codecs"
)

// Handler receives the notifications of a VTN: it is what a subscription's
// callback URL points at.
//
// It answers the VTN's verification request (GET with an echo parameter),
// and for every notification (POST) checks the bearer token, decodes the
// body and calls Notify. The VTN is told 200 when Notify returns nil, and
// 500 otherwise, on which it sends the notification again later. A Notify
// that does not return normally is answered 500 too, and logged with its
// stack: through Logger when there is one, and otherwise where the
// http.Server that serves the Handler writes errors, its ErrorLog or the
// standard logger.
//
// Notify may be called concurrently, and with the same notification more
// than once: delivery is at least once. Notifications tell that something
// changed; a client that must not miss anything still polls from time to
// time.
//
// A Handler keeps the admission and the counts of Authorize (see
// DecisionStats) from its first request on: it must not be copied after
// that.
type Handler struct {
	// BearerToken is the token given in the subscription
	// (ObjectOperation.BearerToken). Requests without it are refused. When
	// empty, anyone who can reach the handler can send it notifications.
	BearerToken string
	// Notify is called for each notification. Required.
	Notify func(ctx context.Context, n openadr.Notification) error
	// MaxBodyBytes limits the size of a notification; 1 MiB when zero.
	MaxBodyBytes int64
	// Version is the revision of OpenADR the VTN notifies in:
	// openadr.Version310 when empty, or openadr.Version301.
	Version openadr.Version
	// Logger receives the requests the Handler refuses, at warn level, and
	// the notifications it answers with 500, at error level; see
	// OBSERVABILITY.md. Bodies, tokens, the path and the query are never
	// logged, and what the request chose (its method, the reason a body is
	// not a notification) is cut to 256 bytes and quoted, as is an error of
	// Notify. A handler of the Logger that does not return normally costs
	// its entry and is reported through the Logger. Nil disables logging.
	Logger *slog.Logger
	// Authorize, when set, decides whether a notification is handed to
	// Notify: see NotificationRequest. It is supplemental: it is asked
	// after the bearer token was checked and the body decoded, and can
	// only refuse what the Handler would take. It returns nil to allow,
	// and an error to refuse: the VTN is answered 403, which tells it not
	// to send the notification again, or 503 for an error that matches
	// openadr.ErrUnavailable, after which it does. Its text is not sent.
	// It runs on a goroutine of its own while the request waits for it,
	// with the request's context and a deadline of DecisionTimeout: one
	// that has not returned by then, or that is not called because 256 of
	// its calls run, or 32 for the sender's network address, refuses with
	// 503 (ErrDecisionTimedOut; the VTN sends it again), and is counted
	// (DecisionStats); its answer, when it comes, is discarded. A call keeps
	// its place until it returns. One that panics or calls runtime.Goexit
	// refuses with 500, and is logged as Notify is. One that returns nil
	// after the request's context ended, or that has not returned by then,
	// refuses with 503 (ErrDecisionEnded). It decides one notification,
	// and keeps nothing.
	Authorize func(ctx context.Context, req *NotificationRequest) error
	// DecisionTimeout bounds each call of Authorize, whatever the
	// request's context: DefaultDecisionTimeout when zero or less, and at
	// most MaxDecisionTimeout.
	DecisionTimeout time.Duration
	// OnNotification receives what became of every request the Handler
	// answered or did not; see NotificationReport. It runs on a goroutine
	// of its own while the request's waits for it, after the answer was
	// written, and must return at once. One that does not return normally
	// is logged and changes nothing.
	OnNotification func(NotificationReport)

	// hook is the admission and the counts of Authorize, made when first
	// needed.
	hook atomic.Pointer[decide.Hook]
}

// DefaultDecisionTimeout is the bound of Handler.Authorize when
// Handler.DecisionTimeout is zero.
const DefaultDecisionTimeout = 10 * time.Second

// MaxDecisionTimeout is the largest bound of Handler.Authorize: a larger
// Handler.DecisionTimeout is taken as it.
const MaxDecisionTimeout = time.Minute

// The admission of Authorize: how many calls run at once, those abandoned
// included, in all and for one source (the host of the sender's network
// address).
const (
	decisionsMost      = 256
	decisionsPerSource = 32
)

// ErrDecisionTimedOut is the refusal of a notification whose
// Handler.Authorize did not return within Handler.DecisionTimeout, or was
// not called because as many of its calls ran as the Handler lets run. It
// matches openadr.ErrUnavailable: the Handler answers 503, and the VTN
// sends the notification again. Notify is not called.
var ErrDecisionTimedOut = fmt.Errorf("%w: webhook: Authorize did not return in time", openadr.ErrUnavailable)

// DecisionStats counts the calls of Handler.Authorize.
type DecisionStats struct {
	// Running is the number of calls that have not returned, those the
	// Handler stopped waiting for included; Abandoned those of them the
	// Handler stopped waiting for.
	Running, Abandoned int
	// AbandonedTotal counts the calls the Handler stopped waiting for, at
	// DecisionTimeout or when the request's context ended, whether or not
	// they have returned since. It never decreases.
	AbandonedTotal uint64
	// Late counts the calls that returned after the Handler had stopped
	// waiting for them: their decision was discarded.
	Late uint64
	// NotCalled counts the notifications refused without calling
	// Authorize, because 256 of its calls ran, or 32 for the same source,
	// or the request had ended.
	NotCalled uint64
}

// DecisionStats returns the counts of the calls of Authorize.
func (h *Handler) DecisionStats() DecisionStats {
	st := h.decisions().Stats()
	return DecisionStats{Running: st.Running, Abandoned: st.Abandoned, AbandonedTotal: st.AbandonedTotal, Late: st.Late, NotCalled: st.NotCalled}
}

// decisions returns the Hook of Authorize.
func (h *Handler) decisions() *decide.Hook {
	if k := h.hook.Load(); k != nil {
		return k
	}
	h.hook.CompareAndSwap(nil, decide.NewHook("Authorize", decisionsMost, decisionsPerSource))
	return h.hook.Load()
}

// NotificationRequest is what Handler.Authorize decides: a description of
// the request. Changing it changes nothing the Handler does.
type NotificationRequest struct {
	// Notification is a copy of the notification, decoded.
	Notification openadr.Notification
	// BearerChecked says the request carried Handler.BearerToken: false
	// when the Handler has none, and so anyone who can reach it is here.
	BearerChecked bool
	// RemoteAddr is the network address of the sender, as net/http has
	// it: an address, not an identity.
	RemoteAddr string
	// TLS is the TLS state of the connection, nil without TLS: a client
	// certificate in it was verified by the http.Server's tls.Config, as
	// that configuration verifies, and by nothing here.
	TLS *tls.ConnectionState
}

// ErrDecisionEnded is the refusal of a notification whose Authorize
// allowed it after the request's context ended: the Handler answers 503.
var ErrDecisionEnded = fmt.Errorf("%w: webhook: the decision returned after the request ended", openadr.ErrUnavailable)

// NotificationOutcome is what became of a request to a Handler.
type NotificationOutcome int

const (
	// NotificationDelivered: Notify returned nil, 200.
	NotificationDelivered NotificationOutcome = iota
	// NotificationFailed: Notify returned an error or did not return
	// normally, or the Handler cannot decode (no Notify, a Version it does
	// not have): 500.
	NotificationFailed
	// NotificationUnauthorized: 401, the bearer token was missing or
	// wrong.
	NotificationUnauthorized
	// NotificationRefused: Authorize refused (403, or 503 for
	// openadr.ErrUnavailable), or failed: it panicked or called
	// runtime.Goexit (500).
	NotificationRefused
	// NotificationDecisionEnded: Authorize allowed after the request's
	// context ended, or that context ended while it ran: 503.
	NotificationDecisionEnded
	// NotificationInvalid: 400 or 413, the body is not a notification or
	// too long.
	NotificationInvalid
	// NotificationVerified: the verification request of a VTN (GET with
	// an echo) was answered, 200.
	NotificationVerified
	// NotificationOther: any other request, refused: 400 for a GET
	// without an echo, 405 for another method.
	NotificationOther
	// NotificationNotAnswered: Notify ended the goroutine
	// (runtime.Goexit); net/http closes the connection. Status is 0.
	NotificationNotAnswered
	// NotificationDecisionTimedOut: Authorize did not return within
	// DecisionTimeout, or was not called: 503 (ErrDecisionTimedOut).
	NotificationDecisionTimedOut
)

func (o NotificationOutcome) String() string {
	switch o {
	case NotificationDelivered:
		return "delivered"
	case NotificationFailed:
		return "failed"
	case NotificationUnauthorized:
		return "unauthorized"
	case NotificationRefused:
		return "refused"
	case NotificationDecisionEnded:
		return "decision ended"
	case NotificationInvalid:
		return "invalid"
	case NotificationVerified:
		return "verified"
	case NotificationOther:
		return "other"
	case NotificationNotAnswered:
		return "not answered"
	case NotificationDecisionTimedOut:
		return "decision timed out"
	}
	return "NotificationOutcome(" + strconv.Itoa(int(o)) + ")"
}

// NotificationReport is what became of a request, as
// Handler.OnNotification receives it. Its stage is "answered": the status
// was written to the http.ResponseWriter, and Delivered means Notify
// returned nil, not that the application acted on it.
type NotificationReport struct {
	Outcome NotificationOutcome
	// Status is the HTTP status written, 0 for none.
	Status int
	// ObjectType and Operation are those of the notification, empty when
	// none was decoded.
	ObjectType openadr.ObjectType
	Operation  openadr.Operation
	// RemoteAddr is the network address of the sender: an address, not an
	// identity.
	RemoteAddr string
	// Err is the error behind the outcome: that of Notify or Authorize,
	// ErrDecisionEnded, or why the body is not a notification. Its text
	// may quote the body: it is for the application's log.
	Err error
}

// The messages of the Handler's log entries.
const (
	msgRefused = "webhook: request refused"
	msgFailed  = "webhook: notification failed"
)

// ServeHTTP implements http.Handler.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.OnNotification != nil {
		rep := &NotificationReport{Outcome: NotificationNotAnswered, RemoteAddr: r.RemoteAddr}
		sw := &statusWriter{ResponseWriter: w}
		// Deferred: a request that Notify or Authorize ended is reported
		// too.
		defer h.report(rep, sw)
		w = sw
		r = r.WithContext(context.WithValue(r.Context(), reportKey{}, rep))
	}
	h.serve(w, r)
}

// statusWriter remembers the status written.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(status int) {
	if s.status == 0 {
		s.status = status
	}
	s.ResponseWriter.WriteHeader(status)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

type reportKey struct{}

// outcome records what became of r, when it is reported.
func outcome(r *http.Request, o NotificationOutcome, err error) {
	if rep, ok := r.Context().Value(reportKey{}).(*NotificationReport); ok {
		rep.Outcome, rep.Err = o, err
	}
}

// decoded records the notification of r, when it is reported.
func decoded(r *http.Request, n openadr.Notification) {
	if rep, ok := r.Context().Value(reportKey{}).(*NotificationReport); ok {
		rep.ObjectType, rep.Operation = n.ObjectType, n.Operation
	}
}

// report calls OnNotification.
func (h *Handler) report(rep *NotificationReport, sw *statusWriter) {
	rep.Status = sw.status
	if sw.status == 0 {
		rep.Outcome = NotificationNotAnswered
	}
	h.logger().CallIsolated("Handler.OnNotification", func() { h.OnNotification(*rep) })
}

func (h *Handler) serve(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// The verification request of the VTN. Answering it proves that
		// this endpoint expects notifications; it gives nothing away.
		echo := r.URL.Query().Get("echo")
		if echo == "" || len(echo) > 256 {
			outcome(r, NotificationOther, nil)
			h.refused(r, http.StatusBadRequest, "echo parameter missing or longer than 256 bytes", nil)
			http.Error(w, "an echo parameter is required", http.StatusBadRequest)
			return
		}
		// The echo goes back as it came, as plain text that no browser may
		// take for anything else.
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		outcome(r, NotificationVerified, nil)
		_, _ = io.WriteString(w, echo)
	case http.MethodPost:
		h.receive(w, r)
	default:
		outcome(r, NotificationOther, nil)
		h.refused(r, http.StatusMethodNotAllowed, "method not allowed", nil)
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
	}
}

// logger is the Logger of the Handler, or none.
func (h *Handler) logger() guard.Logger { return guard.NewLogger(h.Logger, "webhook") }

// refused logs a request that is answered with status, a 4xx. err, when
// not nil, may quote the body: it is cut and quoted.
func (h *Handler) refused(r *http.Request, status int, reason string, err error) {
	log := h.logger()
	if !log.Enabled(r.Context(), slog.LevelWarn) {
		return
	}
	attrs := []any{slog.Int("status", status), slog.String("method", quoted(r.Method)), slog.String("reason", reason)}
	if err != nil {
		attrs = append(attrs, slog.String("error", quoted(err.Error())))
	}
	log.Log(r.Context(), slog.LevelWarn, msgRefused, attrs...)
}

// failed logs a notification that is answered with 500. err, when not nil,
// is cut and quoted, as it may quote the notification.
func (h *Handler) failed(r *http.Request, reason string, err error) {
	log := h.logger()
	if !log.Enabled(r.Context(), slog.LevelError) {
		return
	}
	attrs := []any{slog.Int("status", http.StatusInternalServerError), slog.String("reason", reason)}
	if err != nil {
		attrs = append(attrs, slog.String("error", quoted(err.Error())))
	}
	log.Log(r.Context(), slog.LevelError, msgFailed, attrs...)
}

// maxLogged is the most bytes of a string that the request chose, or of an
// error that may quote one, that goes into a log entry.
const maxLogged = 256

// quoted is s for a log entry: cut to maxLogged bytes at a character
// boundary and quoted as a Go string, so that it holds no line break or
// control character; when it was cut, followed by how long it was.
func quoted(s string) string {
	if len(s) <= maxLogged {
		return strconv.Quote(s)
	}
	n := maxLogged
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return strconv.Quote(s[:n]) + "... (" + strconv.Itoa(len(s)) + " bytes)"
}

func (h *Handler) receive(w http.ResponseWriter, r *http.Request) {
	if h.BearerToken != "" {
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		want, got := sha256.Sum256([]byte(h.BearerToken)), sha256.Sum256([]byte(strings.TrimSpace(token)))
		if !strings.EqualFold(scheme, "Bearer") || subtle.ConstantTimeCompare(want[:], got[:]) != 1 {
			outcome(r, NotificationUnauthorized, nil)
			h.refused(r, http.StatusUnauthorized, "bearer token missing or wrong", nil)
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
	}
	limit := h.MaxBodyBytes
	if limit <= 0 {
		limit = 1 << 20
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			outcome(r, NotificationInvalid, err)
			h.refused(r, http.StatusRequestEntityTooLarge, "body longer than MaxBodyBytes", nil)
			http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
			return
		}
		outcome(r, NotificationInvalid, err)
		h.refused(r, http.StatusBadRequest, "body could not be read", err)
		http.Error(w, "the body could not be read", http.StatusBadRequest)
		return
	}
	codec, err := codecs.For(h.Version)
	if err != nil {
		outcome(r, NotificationFailed, err)
		h.failed(r, "Version not supported", err)
		http.Error(w, "webhook.Handler.Version: "+err.Error(), http.StatusInternalServerError)
		return
	}
	n, err := codec.UnmarshalNotification(body)
	if err != nil {
		// Sending it again would not help: 4xx tells the VTN so.
		outcome(r, NotificationInvalid, err)
		h.refused(r, http.StatusBadRequest, "not a notification", err)
		http.Error(w, "not a notification: "+err.Error(), http.StatusBadRequest)
		return
	}
	decoded(r, n)
	if h.Notify == nil {
		outcome(r, NotificationFailed, nil)
		h.failed(r, "no Notify", nil)
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	if h.Authorize != nil && !h.authorize(w, r, codec, body, n) {
		return
	}
	// Until it has returned, Notify has not delivered: one that ends the
	// goroutine leaves the request not answered.
	outcome(r, NotificationNotAnswered, nil)
	if err := h.notify(r, n); err != nil {
		outcome(r, NotificationFailed, err)
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}
	outcome(r, NotificationDelivered, nil)
	w.WriteHeader(http.StatusOK)
}

// authorize asks Authorize about n, and answers a refusal. It reports
// whether n goes to Notify.
func (h *Handler) authorize(w http.ResponseWriter, r *http.Request, codec *wire.Codec, body []byte, n openadr.Notification) bool {
	req := &NotificationRequest{Notification: n, BearerChecked: h.BearerToken != "", RemoteAddr: r.RemoteAddr, TLS: r.TLS}
	// A copy, decoded again: what Authorize does to it does not reach
	// Notify. The body decoded once, so it decodes again.
	if cp, err := codec.UnmarshalNotification(body); err == nil {
		req.Notification = cp
	}
	bound := DefaultDecisionTimeout
	if h.DecisionTimeout > 0 {
		bound = min(h.DecisionTimeout, MaxDecisionTimeout)
	}
	authorize := h.Authorize
	err, fail, out := decide.Call(r.Context(), h.decisions(), bound, decide.Source(r.RemoteAddr), func(ctx context.Context) error {
		return authorize(ctx, req)
	})
	switch out {
	case decide.Returned:
	case decide.Failed:
		outcome(r, NotificationRefused, fail)
		h.logger().Report(fail)
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return false
	case decide.TimedOut, decide.NotCalled:
		outcome(r, NotificationDecisionTimedOut, ErrDecisionTimedOut)
		h.refused(r, http.StatusServiceUnavailable, "Authorize did not return in time", nil)
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return false
	case decide.Ended:
		outcome(r, NotificationDecisionEnded, ErrDecisionEnded)
		h.refused(r, http.StatusServiceUnavailable, "the request ended before Authorize returned", nil)
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return false
	}
	switch {
	case err != nil:
		outcome(r, NotificationRefused, err)
		status := http.StatusForbidden
		if errors.Is(err, openadr.ErrUnavailable) {
			status = http.StatusServiceUnavailable
		}
		h.refused(r, status, "refused by Authorize", nil)
		http.Error(w, http.StatusText(status), status)
		return false
	case r.Context().Err() != nil:
		outcome(r, NotificationDecisionEnded, ErrDecisionEnded)
		h.refused(r, http.StatusServiceUnavailable, "Authorize returned after the request ended", nil)
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return false
	}
	return true
}

// notify calls Notify, and logs an error it returns. One that does not
// return normally is an error too: it is reported through the Logger, as
// the other components of the module report one, and without a Logger
// written where the HTTP server writes errors, as net/http writes a handler
// that does not return normally.
func (h *Handler) notify(r *http.Request, n openadr.Notification) (err error) {
	fail := guard.Try("Notify", func() { err = h.Notify(r.Context(), n) })
	if fail == nil {
		if err != nil {
			h.failed(r, "Notify returned an error", err)
		}
		return err
	}
	if fail.Value() == http.ErrAbortHandler {
		// How a handler asks net/http to abort the response: passed on.
		panic(http.ErrAbortHandler)
	}
	if log := h.logger(); log.Active() {
		log.Report(fail)
		return fail
	}
	entry := fmt.Sprintf("webhook: callback did not return normally: callback=Notify value=%v\n%s", fail.Value(), fail.Stack())
	if srv, ok := r.Context().Value(http.ServerContextKey).(*http.Server); ok && srv.ErrorLog != nil {
		srv.ErrorLog.Print(entry)
	} else {
		log.Print(entry)
	}
	return fail
}
