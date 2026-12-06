// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard"
)

// The bounds of what the VTN waits for, when Config leaves them zero.
const (
	// defaultNotificationTimeout bounds the preparation of the
	// notifications of one operation (Config.NotificationTimeout).
	defaultNotificationTimeout = 10 * time.Second
	// defaultWriteWait bounds the wait of a write for a reservation
	// (Config.WriteWait).
	defaultWriteWait = 5 * time.Second
	// defaultStoreTimeout bounds the store calls of a write, and each
	// store call of the VTN's own goroutines (Config.StoreTimeout).
	defaultStoreTimeout = 10 * time.Second
	// closeWait bounds Close.
	closeWait = 5 * time.Second
	// shutdownLimit bounds Shutdown, whatever its context.
	shutdownLimit = 30 * time.Second
	// stuckMost is how many calls of one kind given up on may run in all
	// (see gate): the reads and the decisions of the preparation of
	// notifications, Config.Now, and the store calls of writes.
	stuckMost = 16
	// nowWait bounds a call of Config.Now on the goroutine of the outbox.
	nowWait = time.Second
	// mostWaiting is how many writes wait for one reservation: one more is
	// answered 503 at once.
	mostWaiting = 16
	// observationQueue is how many log entries of the VTN's own goroutines
	// wait for the Logger: past it they are dropped and counted.
	observationQueue = 256
)

// ServerStats is what a VTN gave up waiting for, and what it refused, so
// that it stays bounded whatever the application's code does: see
// Server.Stats. Every field counts from New on.
type ServerStats struct {
	// AbandonedCalls counts calls of the application's code that the VTN
	// stopped waiting for because they did not return in time: the store
	// calls of a write (StoreTimeout), the reads and Authorizer decisions
	// that prepare notifications (NotificationTimeout), and the Outbox,
	// Store and Now as the outbox calls them. Each keeps running on a
	// goroutine of its own until it returns; what it returns then is
	// discarded, except for the store calls of a write (UncertainWrites).
	// AbandonedCallsRunning is how many of them have not returned yet:
	// while one runs, no other call of the same kind is made for the same
	// owner (the same subscriber, for the Authorizer's decisions about
	// notifications; the same object, for the store calls of a write; any
	// other read of the preparation, or Config.Now), nor any of that kind
	// while 16 run.
	AbandonedCalls, AbandonedCallsRunning uint64
	// CallsRefused counts the calls of the application's code that were
	// not made because of the calls given up on that still ran, or because
	// the bound they were to be made within had ended: a read of the
	// preparation of notifications fails, a decision about a notification
	// refuses (NotificationsUndecided), a write is answered 503 at once.
	CallsRefused uint64
	// UncertainWrites counts writes answered 503 because their store
	// calls had not returned within StoreTimeout. Such a write may still
	// take effect: it keeps its reservations until its store calls return,
	// and when they succeed its notifications are sent, in order.
	UncertainWrites uint64
	// ReservationTimeouts counts writes answered 503 because another write
	// of the same object held it for longer than WriteWait.
	ReservationTimeouts uint64
	// ReservationsRefused counts writes answered 503 at once because 16
	// others were already waiting for the same object.
	ReservationsRefused uint64
	// NotificationsUndecided counts notifications not sent because the
	// Authorizer had not decided about them within NotificationTimeout.
	NotificationsUndecided uint64
	// NotificationsDropped counts notifications not handed over: because
	// too many were waiting for the same object and subscriber, for the
	// subscriber, or in all (the subscriber's oldest is dropped, and the
	// next one handed over says how many were lost before it:
	// NotificationLossMetrics), or because a call of the same mechanism
	// (Config.Webhooks for the same subscriber, Config.MQTT) that was given
	// up on had not returned yet. HandoffsDiscarded counts those still
	// waiting when Shutdown had let the VTN hand over what waited for as
	// long as it does.
	NotificationsDropped, HandoffsDiscarded uint64
	// ObservationsDropped counts log entries of the VTN's own goroutines
	// (the outbox) that were dropped because 256 were waiting for the
	// Logger; ObservationsDiscarded those still waiting when Shutdown ran
	// out of time.
	ObservationsDropped   uint64
	ObservationsDiscarded uint64
	// ShutdownAbandoned counts what a Shutdown (or Close) stopped waiting
	// for when its context or its own bound ended: the goroutine of the outbox, the
	// hand-offs being made, each WebSocket still being served, and a log
	// entry being written.
	ShutdownAbandoned uint64
}

// stuckRunning returns the calls given up on that have not returned, of
// every gate.
func (s *Server) stuckRunning() int {
	n := 0
	for _, g := range []*gate{&s.webhookGate, &s.mqttGate, &s.addGate, &s.outboxGate, &s.senderGate, &s.readGate, &s.nowGate, &s.decisionGate, &s.commitGate} {
		n += g.running()
	}
	return n
}

// stats are the counters of ServerStats.
type stats struct {
	abandoned, uncertain, undecided, shutdown, refused atomic.Uint64
	// Of the hand-offs (see tickets).
	notificationsDropped, handoffsDiscarded atomic.Uint64
}

// Stats returns what the VTN gave up waiting for, and what it refused; see
// ServerStats.
func (s *Server) Stats() ServerStats {
	ls := s.observations.Stats()
	return ServerStats{
		AbandonedCalls:         s.stats.abandoned.Load(),
		AbandonedCallsRunning:  uint64(s.stuckRunning()),
		CallsRefused:           s.stats.refused.Load(),
		UncertainWrites:        s.stats.uncertain.Load(),
		ReservationTimeouts:    s.reserved.timeouts.Load(),
		ReservationsRefused:    s.reserved.refused.Load(),
		NotificationsUndecided: s.stats.undecided.Load(),
		NotificationsDropped:   s.stats.notificationsDropped.Load(),
		HandoffsDiscarded:      s.stats.handoffsDiscarded.Load(),
		ObservationsDropped:    ls.Dropped,
		ObservationsDiscarded:  ls.Discarded,
		ShutdownAbandoned:      s.stats.shutdown.Load(),
	}
}

// unavailable is the error of a write the VTN answers 503 because it could
// not do it in time, or 504 (status) when it may still take effect; detail
// tells the client why.
type unavailable struct {
	detail string
	status int
}

func (u *unavailable) Error() string { return "server: " + u.detail }
func (u *unavailable) Unwrap() error { return openadr.ErrUnavailable }

var (
	// errUncertain is the error of a write whose store calls did not
	// return within StoreTimeout.
	// It is answered 504, as a gateway that got no answer: a client must
	// not take it for a refusal and repeat a create.
	errUncertain error = &unavailable{detail: "the store did not answer in time; the write may still take effect", status: http.StatusGatewayTimeout}
	// errReservationTimeout is the error of a write that waited
	// WriteWait for another write of the same object.
	errReservationTimeout error = &unavailable{detail: "another write of the same object did not end in time"}
	// errReservationBusy is the error of a write that found the most
	// writes waiting for the same object.
	errReservationBusy error = &unavailable{detail: "too many writes of the same object are waiting"}
	// errStoreBusy is the error of a write whose store calls were not
	// made, because store calls given up on still run (see commit).
	errStoreBusy error = &unavailable{detail: "the store has not returned from earlier writes"}
)

// errStoreNotReturned is what a write's store calls are until they have
// returned.
var errStoreNotReturned = errors.New("server: the store did not return normally")

// commitState is where the goroutine of a write's store calls and the
// request that waits for it meet: whichever comes second learns what the
// other did.
type commitState struct {
	mu        sync.Mutex
	returned  bool
	abandoned bool
	err       error
}

// commit runs f, the store calls of a write that holds the reservations
// release gives back, on a goroutine of its own, for at most StoreTimeout
// and as long as ctx lets it. owner is the object written: while store
// calls of a write of it that were given up on have not returned, or those
// of stuckMost writes, f is not called, the reservations are released and
// the write fails with errStoreBusy (counted in CallsRefused). When f returns in time, commit releases the
// reservations and returns f's error, and abandoned is false; when f did
// not return normally, it returns its Failure as fail, for the caller to
// end its own goroutine the same way once it has handed in its ticket
// (raise): the store is called as if on the request's goroutine.
//
// When f does not, the write is uncertain: commit counts it and returns
// errUncertain and abandoned true, and the reservations stay held until f
// returns. Then, on f's goroutine, they are released and later is called
// with f's error: it hands over the write's notifications, or ends its
// ticket. The request has long been answered.
func (s *Server) commit(ctx context.Context, owner string, release func(), f func(ctx context.Context) error, later func(err error)) (abandoned bool, fail *guard.Failure, err error) {
	if !s.commitGate.admit(owner) {
		release()
		s.stats.refused.Add(1)
		return false, nil, errStoreBusy
	}
	cctx, cancel := context.WithTimeout(ctx, s.storeTimeout)
	st := &commitState{}
	done := make(chan struct{})
	go func() {
		ferr, returned := errStoreNotReturned, false
		defer func() {
			if !returned {
				// runtime.Goexit: the deferred calls still run.
				ferr = guard.NewFailure("Store", guard.Goexit)
			}
			st.mu.Lock()
			if !st.abandoned {
				st.returned, st.err = true, ferr
				st.mu.Unlock()
				close(done)
				return
			}
			st.mu.Unlock()
			cancel()
			s.commitGate.returned(owner)
			if fail, ok := errors.AsType[*guard.Failure](ferr); ok {
				s.logger.Report(fail)
			}
			release()
			later(ferr)
		}()
		if fail := guard.Try("Store", func() { ferr = f(cctx) }); fail != nil {
			ferr = fail
		}
		returned = true
	}()
	select {
	case <-done:
	case <-cctx.Done():
		st.mu.Lock()
		if !st.returned {
			st.abandoned = true
			s.commitGate.abandoned(owner)
			st.mu.Unlock()
			s.stats.uncertain.Add(1)
			s.stats.abandoned.Add(1)
			return true, nil, errUncertain
		}
		st.mu.Unlock()
		<-done
	}
	// Not before f has returned: the context it was given ending would
	// look like its time running out.
	cancel()
	release()
	if fail, ok := errors.AsType[*guard.Failure](st.err); ok {
		return false, fail, nil
	}
	return false, nil, st.err
}

// raise ends the goroutine of a request as fail, a call that commit made
// on its behalf, ended its own: by panicking with the same value, or by
// runtime.Goexit.
func raise(fail *guard.Failure) {
	if fail.Value() == any(guard.Goexit) {
		runtime.Goexit()
	}
	panic(fail.Value())
}

// storeContext is the context of a store call of the VTN's own goroutines:
// it ends after StoreTimeout, and when Shutdown starts.
func (s *Server) storeContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(s.ctx, s.storeTimeout)
}

// warnLater logs a warning from a goroutine of the VTN's own: the entry is
// written on the observation lane, so that a Logger that blocks holds up
// other entries and nothing else.
func (s *Server) warnLater(msg string, args ...any) {
	if s.logger.Active() {
		s.observations.Post("Logger", func() { s.logger.Warn(msg, args...) })
	}
}

// reportLater is warnLater for a call that did not return normally.
func (s *Server) reportLater(fail *guard.Failure) {
	if fail != nil && s.logger.Active() {
		s.observations.Post("Logger", func() { s.logger.Report(fail) })
	}
}

// Shutdown ends what the Server has running of its own: the WebSockets of
// its clients, which the HTTP server that serves it does not close when it
// shuts down, because those connections are no longer its own; the
// hand-offs of notifications, which it first lets the VTN make, and the
// outbox take up, for up to 2 seconds (and until ctx ends), with the
// mechanisms and the outbox still running, and of which those still
// waiting then are discarded and counted (ServerStats.HandoffsDiscarded);
// the sending again of
// recorded notifications (Config.Outbox); and the log entries and metrics
// of its own goroutines. New WebSockets are refused after, and an
// Authorizer decision that allows refuses. The store calls of the VTN's
// own goroutines are given a context that ends now.
//
// Shutdown waits for all of that to end, or for ctx to end, and at most 30
// seconds whatever ctx: then it stops waiting, counts what it left running
// (ServerStats.ShutdownAbandoned), and returns ctx's error, or one that
// matches context.DeadlineExceeded when its own bound ended the wait. It
// may be called more than once and from several goroutines at the same
// time, from a callback too.
func (s *Server) Shutdown(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, shutdownLimit)
	defer cancel()
	// From here a decision that allows has refused (Authorizer).
	s.closed.Store(true)
	// What waits to be handed over is handed over first, and the outbox
	// does what was posted to it, for a bounded time, while the mechanisms
	// and the outbox still run.
	s.drain(ctx)
	s.cancel()
	var left int
	if s.outbox != nil {
		s.outbox.stopLoop()
	}
	handing := s.stopHandOffs()
	var drained <-chan struct{}
	var serving func() int
	if s.sockets != nil {
		drained, serving = s.sockets.close()
	}
	select {
	case <-handing:
	case <-ctx.Done():
		left++
	}
	if s.outbox != nil {
		select {
		case <-s.outbox.done:
		case <-ctx.Done():
			left++
		}
	}
	if drained != nil {
		select {
		case <-drained:
		case <-ctx.Done():
			left += serving()
		}
	}
	err := s.observations.Close(ctx)
	if err != nil && s.observations.Stats().Abandoned > 0 {
		left++
	}
	if left > 0 {
		s.stats.shutdown.Add(uint64(left))
		err = ctx.Err()
	}
	return err
}

// Close is Shutdown for at most 5 seconds.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), closeWait)
	defer cancel()
	return s.Shutdown(ctx)
}
