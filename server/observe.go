// SPDX-License-Identifier: MIT

package server

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	openadr "github.com/otfabric/go-openadr"
)

// Metrics receives a callback for every request a VTN serves. The
// callbacks run on a goroutine of their own while the goroutine of the
// request waits for them, without a lock of the VTN held, and must not
// block: count, observe, return. Implementations must be safe for
// concurrent use. A callback that does not return normally, by a panic or
// runtime.Goexit, is logged (see Config.Logger), and the request goes on
// as if it had returned.
//
// The optional extensions below are found by type assertion: a wrapper of
// a Metrics must implement and forward them itself, and
// Server.MetricsExtensions says which were found.
//
// op names the operation by method and path as the specification writes
// it, such as "GET /events" or "PUT /programs/{id}". A request that is not
// an operation of the VTN (an unknown path, a method the path does not
// have) is "other". The set of values is small and fixed, so op is fit to
// be a label; the path of the request, with its IDs, would not be.
//
// A value that also implements NotificationMetrics or SocketMetrics is
// told of those too.
//
// Where a client can see an effect, the callback for it comes first: the
// opening of a WebSocket (OnResponse and OnSocketOpened) is reported
// before the handshake is answered, and a notification before it is
// handed to the sender, the broker or the WebSocket. A reading of the
// metrics taken after such an effect was observed includes it. An ordinary
// response is reported when the handler has written it, which its client
// may see a moment earlier.
type Metrics interface {
	// OnRequest is called when a request arrives.
	OnRequest(op string)
	// OnResponse is called when it has been answered, with the HTTP status
	// and how long that took. A request that opens a WebSocket is answered
	// when the WebSocket is open (status 101), not when it closes.
	OnResponse(op string, status int, duration time.Duration)
}

// The mechanisms of a notification, as NotificationMetrics names them.
const (
	MechanismWebhook   = string(openadr.MechanismWebhook)
	MechanismWebSocket = string(openadr.MechanismWebSocket)
	MechanismMQTT      = "MQTT"
)

// NotificationMetrics is an optional extension of Metrics. Its callback
// runs on a goroutine of the VTN's own, one call at a time, with the log
// entries of the VTN's own goroutines, when a notification is handed over:
// after the request that changed the object may have been answered, and
// never while a hand-off or a response waits for it. At most 256 wait;
// past that they are dropped and counted (ServerStats.ObservationsDropped).
type NotificationMetrics interface {
	// OnNotification is called for every notification the VTN hands to a
	// mechanism: one per webhook request queued, per message published to
	// the broker, and per WebSocket it is queued for. What becomes of it
	// after is for the metrics of the sender and the publisher to say.
	OnNotification(mechanism string, object openadr.ObjectType, operation openadr.Operation)
}

// NotificationLossMetrics is an optional extension of Metrics. Its
// callback runs on a goroutine of the VTN's own, with the other callbacks
// of the hand-offs (see NotificationMetrics).
type NotificationLossMetrics interface {
	// OnNotificationsLost is called before a notification of an object
	// is handed over for a subscriber, when lostBefore notifications of
	// the same object for the same subscriber were dropped before it
	// because too many were waiting to be handed over
	// (ServerStats.NotificationsDropped).
	OnNotificationsLost(object openadr.ObjectType, lostBefore int)
}

// Reasons a WebSocket ends, as SocketMetrics names them.
const (
	// SocketClosed: the client closed it, or the connection was lost.
	SocketClosed = "closed"
	// SocketSlow: the VTN closed it because its queue was full.
	SocketSlow = "slow"
	// SocketShutdown: the VTN closed it because it is shutting down.
	SocketShutdown = "shutdown"
)

// SocketMetrics is an optional extension of Metrics, for a VTN with
// Config.WebSocket. Its callbacks run for the request that opened the
// WebSocket, without a lock of the VTN held, as those of Metrics do.
type SocketMetrics interface {
	// OnSocketOpened is called when a client has opened a WebSocket.
	OnSocketOpened()
	// OnSocketClosed is called when one has ended, with the reason.
	OnSocketClosed(reason string)
}

// opOf names a request for metrics and logs: the pattern of its route.
func (s *Server) opOf(r *http.Request) string {
	_, pattern := s.mux.Handler(r)
	// The patterns of operations begin with their method; those of the
	// fallbacks, for an unknown path or method, do not.
	if !strings.Contains(pattern, " ") {
		return "other"
	}
	return pattern
}

// observed is a response of which the status is remembered.
type observed struct {
	http.ResponseWriter
	status int
	once   sync.Once
	done   func(status int)
}

func (o *observed) WriteHeader(status int) {
	if o.status == 0 {
		o.status = status
	}
	o.ResponseWriter.WriteHeader(status)
}

func (o *observed) Write(b []byte) (int, error) {
	if o.status == 0 {
		o.status = http.StatusOK
	}
	return o.ResponseWriter.Write(b)
}

// Unwrap lets http.ResponseController reach what the wrapped writer can do.
func (o *observed) Unwrap() http.ResponseWriter { return o.ResponseWriter }

// Hijack hands the connection over, for a WebSocket. The request counts as
// answered from here: what follows is the WebSocket's life, not the time
// it took to answer.
func (o *observed) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(o.ResponseWriter).Hijack()
	if err == nil {
		if o.status == 0 {
			o.status = http.StatusSwitchingProtocols
		}
		o.finish(http.StatusSwitchingProtocols)
	}
	return conn, rw, err
}

func (o *observed) finish(status int) {
	if o.done != nil {
		o.once.Do(func() { o.done(status) })
	}
}

// observe serves a request and reports it to the metrics, the log and
// OnRequestDone.
func (s *Server) observe(w http.ResponseWriter, r *http.Request) {
	debug := s.logger.Enabled(r.Context(), slog.LevelDebug)
	if s.metrics == nil && !debug && !s.tracking {
		s.mux.ServeHTTP(w, r)
		return
	}
	op, start := s.opOf(r), time.Now()
	o := &observed{ResponseWriter: w}
	if s.tracking {
		t := &tracked{id: s.requests.Add(1)}
		r = r.WithContext(context.WithValue(r.Context(), trackKey{}, t))
		// Deferred: a request whose handler did not return normally is
		// reported too, as not answered.
		defer s.requestDone(t, o, r, op, start)
	}
	if s.metrics != nil || debug {
		s.metric("Metrics.OnRequest", func(m Metrics) { m.OnRequest(op) })
		o.done = func(status int) {
			duration := time.Since(start)
			s.metric("Metrics.OnResponse", func(m Metrics) { m.OnResponse(op, status, duration) })
			if debug {
				// The operation, not the path: IDs stay out of the log unless
				// asked for by a failure, which logError reports.
				s.logger.Log(r.Context(), slog.LevelDebug, "openadr: request", slog.String("op", op), slog.Int("status", status), slog.Duration("duration", duration))
			}
		}
	}
	s.mux.ServeHTTP(o, r)
	if o.status == 0 {
		// net/http answers 200 for a handler that returned and wrote
		// nothing.
		o.status = http.StatusOK
	}
	o.finish(o.status)
}

// notified reports a notification handed to a mechanism, on the
// observation lane: a callback that blocks holds up other callbacks and
// log entries of the VTN's own goroutines, which are dropped and counted
// past observationQueue, and never a hand-off or a response.
func (s *Server) notified(mechanism string, sub subject, op openadr.Operation) {
	if m := s.notifications; m != nil {
		kind := sub.kind
		s.observations.Post("NotificationMetrics.OnNotification", func() { m.OnNotification(mechanism, kind, op) })
	}
}

// metric calls a callback of the Metrics, when there are any.
func (s *Server) metric(callback string, f func(Metrics)) {
	if s.metrics != nil {
		s.logger.CallIsolated(callback, func() { f(s.metrics) })
	}
}
