// SPDX-License-Identifier: MIT

// Package websocket receives the notifications of a VTN over a WebSocket.
//
// WebSocket notifications are not part of OpenADR 3.1.0. They are an
// extension of OpenLEADR, which this module's VTN shares: a client
// subscribes with the mechanism WEBSOCKET in place of a callback URL, opens
// GET /notifiers/ws with its bearer token, and is sent what it subscribed
// to. Unlike a webhook this needs no address the VTN can reach, and unlike
// MQTT no broker. GET /notifiers says whether a VTN has it.
//
//	sub, err := websocket.NewSubscriber(websocket.SubscriberConfig{
//		Dial:   ven.NotificationStream,
//		Notify: func(ctx context.Context, n openadr.Notification) { ... },
//	})
package websocket

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/internal/appframe"
	"github.com/otfabric/go-openadr/internal/backoff"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/lane"
)

// SubscriberConfig configures a Subscriber.
type SubscriberConfig struct {
	// Dial opens the WebSocket: the NotificationStream method of a VEN or
	// BL client. Required. A Dial that does not return normally counts as
	// one that failed, and is logged as Notify below.
	Dial func(ctx context.Context) (*client.NotificationStream, error)
	// Notify is called for each notification, one at a time, in the order
	// the VTN sends them, on a goroutine of the Subscriber that does not
	// read the connection. Required. It should return soon: what arrives
	// meanwhile waits in a queue (see Queue). It may call Close (see
	// Close). A Notify that does not return normally is logged at error
	// level, as "websocket: callback did not return normally" with the
	// fields callback, value and stack, and the Subscriber goes on with
	// the next notification.
	Notify func(ctx context.Context, n openadr.Notification)
	// Queue is the number of received notifications that may wait for
	// Notify; 256 when zero. One that arrives while the queue is full is
	// dropped: counted (Dropped of Stats) and logged.
	Queue int
	// KeepAlive is how often the VTN is pinged; a connection on which
	// nothing is heard for two and a half times as long is given up and
	// opened again. 30 seconds when zero.
	KeepAlive time.Duration
	// Backoff is the wait before a second attempt to connect, doubled for
	// each one after, up to a minute; 1 second when zero.
	Backoff time.Duration
	// Logger receives connection failures. Nil disables logging.
	Logger *slog.Logger
	// Metrics receives a callback for what happens; see Metrics. Nil
	// disables them.
	Metrics Metrics
}

// Metrics receives a callback for what a Subscriber does. The callbacks
// never run on the goroutine that reads the connection. OnReceived runs
// on the goroutine that calls Notify, just before it. The others are
// handed to a goroutine of their own, one at a time and in order, and
// nothing waits for them: up to 256 may wait, and those that come while
// 256 do are not made, and are counted (ObservationsDropped of Stats). So
// it is for the entries of the Logger. A callback that blocks holds up the
// callbacks and entries after it, and nothing else; it should still return
// soon. A callback that does not return normally is logged as Notify is,
// and the Subscriber goes on as if it had returned. So is the handler of
// the Logger, which loses that entry.
type Metrics interface {
	// OnConnected is called when the WebSocket is open; Ready waits for
	// it.
	OnConnected()
	// OnDisconnected is called when it has ended, with the reason.
	OnDisconnected(err error)
	// OnReceived is called for every notification handed to Notify,
	// before it is. A notification is not handed to Notify when the
	// Subscriber was closed meanwhile, by OnReceived for one.
	OnReceived()
}

// Stats are counts of what a Subscriber did and did not do, kept by the
// Subscriber whether or not it has Metrics.
type Stats struct {
	// Received counts the notifications received from the VTN.
	Received uint64
	// Delivered counts the notifications handed to Notify.
	Delivered uint64
	// Dropped counts the notifications not queued because Queue were
	// waiting.
	Dropped uint64
	// Discarded counts the notifications received and not handed to Notify
	// because the Subscriber was closed.
	Discarded uint64
	// ObservationsDropped counts the Metrics callbacks and log entries not
	// made because 256 were waiting, or because the Subscriber was closed.
	ObservationsDropped uint64
	// ObservationsDiscarded counts those given up when Close ran out of
	// time.
	ObservationsDiscarded uint64
	// AbandonedCallbacks counts the calls of the application (Notify, a
	// Metrics callback, an entry of the Logger) that were in progress when
	// Close ran out of time and have not returned: at most one Notify and
	// one other. AbandonedCallbacksTotal counts every such call, whether or
	// not it has returned since.
	AbandonedCallbacks, AbandonedCallbacksTotal uint64
}

// observations is the most Metrics callbacks and log entries that wait.
const observations = 256

// closeBound is how long Close waits.
const closeBound = 5 * time.Second

// closeLimit is the most Shutdown waits, whatever its context.
const closeLimit = 30 * time.Second

// Subscriber receives the notifications a VTN sends over a WebSocket. It
// keeps the connection up: when it is lost, it connects again.
//
// What happens while the Subscriber is not connected is missed: a VTN does
// not keep notifications for a client that is away. As with webhooks and
// MQTT, a client that must not miss a change still searches from time to
// time, and does so after every reconnect; Sessions tells when.
type Subscriber struct {
	cfg  SubscriberConfig
	log  guard.Logger
	stop chan struct{}
	done chan struct{}
	// ctx is that of Notify and Dial, ended by Close.
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	connected chan struct{} // closed while connected
	sessions  int
	stream    *client.NotificationStream

	// deliveries calls Notify, one notification at a time; obs the other
	// callbacks and the Logger's entries.
	deliveries, obs *lane.Lane
	// dialing is set while run calls Dial: a Shutdown called from the
	// application's code meanwhile does not wait for run.
	dialing atomic.Bool

	received, delivered, dropped, discarded atomic.Uint64
}

// NewSubscriber returns a running Subscriber. It does not wait for the
// VTN; use Ready for that.
func NewSubscriber(cfg SubscriberConfig) (*Subscriber, error) {
	switch {
	case cfg.Dial == nil:
		return nil, fmt.Errorf("%w: websocket: a Subscriber needs Dial", openadr.ErrConfiguration)
	case cfg.Notify == nil:
		return nil, fmt.Errorf("%w: websocket: a Subscriber needs Notify", openadr.ErrConfiguration)
	}
	if cfg.KeepAlive <= 0 {
		cfg.KeepAlive = 30 * time.Second
	}
	if cfg.Backoff <= 0 {
		cfg.Backoff = time.Second
	}
	if cfg.Queue <= 0 {
		cfg.Queue = 256
	}
	log := guard.NewLogger(cfg.Logger, "websocket")
	ctx, cancel := context.WithCancel(context.Background())
	s := &Subscriber{cfg: cfg, log: log, stop: make(chan struct{}), done: make(chan struct{}), connected: make(chan struct{}),
		ctx: ctx, cancel: cancel, deliveries: lane.New(cfg.Queue, log), obs: lane.New(observations, log)}
	go s.run()
	return s, nil
}

// Ready waits until the Subscriber is connected: from then on, what the
// VTN sends is received. It also waits, within ctx, until the Metrics
// callbacks handed over before, OnConnected for that connection among
// them, have been called: whoever is told the Subscriber is ready finds it
// in the metrics.
func (s *Subscriber) Ready(ctx context.Context) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.obs.Flush(ctx)
}

func (s *Subscriber) ready(ctx context.Context) error {
	closed := fmt.Errorf("%w: the WebSocket subscriber", openadr.ErrClosed)
	select {
	case <-s.done:
		return closed
	default:
	}
	s.mu.Lock()
	connected := s.connected
	s.mu.Unlock()
	select {
	case <-connected:
		return nil
	case <-s.done:
		return closed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Sessions is the number of times the Subscriber has connected. It grows
// by one with every reconnect: a client that searches after a reconnect
// watches it.
func (s *Subscriber) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions
}

// Stats returns what the Subscriber has done and not done so far.
func (s *Subscriber) Stats() Stats {
	d, o := s.deliveries.Stats(), s.obs.Stats()
	return Stats{
		Received:                s.received.Load(),
		Delivered:               s.delivered.Load(),
		Dropped:                 s.dropped.Load(),
		Discarded:               s.discarded.Load() + d.Discarded,
		ObservationsDropped:     o.Dropped,
		ObservationsDiscarded:   o.Discarded,
		AbandonedCallbacks:      d.Abandoned + o.Abandoned,
		AbandonedCallbacksTotal: d.AbandonedTotal + o.AbandonedTotal,
	}
}

// Close is Shutdown with a context that ends after 5 seconds.
func (s *Subscriber) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), closeBound)
	defer cancel()
	return s.Shutdown(ctx)
}

// Shutdown disconnects and stops the Subscriber, ends the context of
// Notify, and waits until it has stopped and a Notify in progress has
// returned, or until ctx ends or 30 seconds have passed: past that bound
// it does what it does when ctx ends, and returns an error that matches
// context.DeadlineExceeded. Notifications that were received and not
// yet handed to Notify are not: they are counted (Discarded of Stats). It
// then waits, until ctx ends, for the Metrics callbacks and log entries
// handed over before; those still waiting when ctx has ended are
// discarded. When ctx ends first, a Notify or other callback in progress is
// abandoned (AbandonedCallbacks of Stats) and Shutdown returns ctx.Err();
// what the Subscriber itself does to stop is its own code, which ends
// promptly. No Notify begins after Shutdown has returned.
//
// Shutdown and Close may be called more than once, from several goroutines
// at the same time, and from Notify, Dial, the Metrics callbacks and the
// Logger's handler. From one of those they do not wait for the callbacks
// of the Subscriber, the one they are called from included: from Dial they
// return at once, and from the others when the Subscriber has stopped
// receiving; the callbacks still handed over run once the one in progress
// has returned. They tell that they run in such a callback by the frame
// through which the module calls the application's code, while Dial or a
// callback of the Subscriber runs: one called at that time from a callback
// of another component of the module is taken for one of those.
func (s *Subscriber) Shutdown(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, closeLimit)
	defer cancel()
	s.mu.Lock()
	select {
	case <-s.stop:
	default:
		close(s.stop)
		s.cancel()
	}
	stream := s.stream
	s.mu.Unlock()
	if stream != nil {
		_ = stream.Close()
	}
	inside := appframe.Inside()
	if inside && s.dialing.Load() {
		// Dial, on the goroutine that Shutdown would wait for: it stops
		// once Dial has returned.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), closeBound)
			defer cancel()
			_ = s.Shutdown(ctx)
		}()
		return nil
	}
	var err error
	select {
	case <-s.done:
	default:
		select {
		case <-s.done:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if inside && (s.deliveries.Own() || s.obs.Own()) {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), closeBound)
			defer cancel()
			_ = s.closeLanes(ctx)
		}()
		return err
	}
	if e := s.closeLanes(ctx); err == nil {
		err = e
	}
	return err
}

// closeLanes closes the lane of Notify and that of the other callbacks
// within ctx.
func (s *Subscriber) closeLanes(ctx context.Context) error {
	err := s.deliveries.Close(ctx)
	if e := s.obs.Close(ctx); err == nil {
		err = e
	}
	return err
}

// receive queues a notification for Notify. It runs on the goroutine that
// reads the connection and never waits for the application.
func (s *Subscriber) receive(n openadr.Notification) {
	s.received.Add(1)
	if s.deliveries.Post("Notify", func() { s.deliver(n) }) {
		return
	}
	if s.stopped() {
		s.discarded.Add(1)
		return
	}
	s.dropped.Add(1)
	s.warn("websocket: notification queue full, notification dropped", nil)
}

// deliver hands n to OnReceived and Notify, on the goroutine of
// deliveries, unless the Subscriber was closed.
func (s *Subscriber) deliver(n openadr.Notification) {
	if s.stopped() {
		s.discarded.Add(1)
		return
	}
	if m := s.cfg.Metrics; m != nil {
		if fail := guard.Try("Metrics.OnReceived", m.OnReceived); fail != nil && s.log.Active() {
			s.post("Logger", func() { s.log.Report(fail) })
		}
		// Not after a Close that came meanwhile, from OnReceived for one.
		if s.stopped() {
			s.discarded.Add(1)
			return
		}
	}
	s.delivered.Add(1)
	s.cfg.Notify(s.ctx, n)
}

// stopped reports whether Close has been called.
func (s *Subscriber) stopped() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

// post hands f to the lane of the callbacks other than Notify; dropped and
// counted when it is full. A failure of f is reported in the same call, so
// that a Flush or Close of the lane covers the report too.
func (s *Subscriber) post(callback string, f func()) {
	s.obs.Post(callback, func() {
		s.log.Report(guard.Try(callback, f))
	})
}

// warn hands a log entry over, when there is a Logger.
func (s *Subscriber) warn(msg string, err error) {
	if s.log.Active() {
		attrs := []any{}
		if err != nil {
			attrs = append(attrs, slog.Any("error", err))
		}
		s.post("Logger", func() { s.log.Warn(msg, attrs...) })
	}
}

// metric hands a callback of the Metrics over, when there are any.
func (s *Subscriber) metric(callback string, f func(Metrics)) {
	if m := s.cfg.Metrics; m != nil {
		s.post(callback, func() { f(m) })
	}
}

// run runs the Subscriber until it is closed. A Dial that ends its
// goroutine with runtime.Goexit makes a new goroutine take over, as after
// a lost connection.
func (s *Subscriber) run() {
	normal := false
	defer func() {
		if normal {
			close(s.done)
			return
		}
		go s.run()
	}()
	s.loop()
	normal = true
}

func (s *Subscriber) loop() {
	ctx := s.ctx

	wait, last := s.cfg.Backoff, ""
	for ctx.Err() == nil {
		dialCtx, dialCancel := context.WithTimeout(ctx, 30*time.Second)
		var (
			stream *client.NotificationStream
			err    error
		)
		s.dialing.Store(true)
		fail := func() *guard.Failure {
			// Also when Dial ends the goroutine (runtime.Goexit).
			defer s.dialing.Store(false)
			return guard.Try("Dial", func() { stream, err = s.cfg.Dial(dialCtx) })
		}()
		if fail != nil {
			if s.log.Active() {
				s.post("Logger", func() { s.log.Report(fail) })
			}
			stream, err = nil, fail
		}
		dialCancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			// Once per change of its text, not once per attempt.
			if err.Error() != last {
				last = err.Error()
				s.warn("websocket: cannot connect to the VTN", err)
			}
			select {
			case <-s.stop:
				return
			case <-time.After(wait):
			}
			wait = backoff.Double(wait, time.Minute)
			continue
		}
		wait, last = s.cfg.Backoff, ""
		stream.KeepAlive(s.cfg.KeepAlive)

		s.mu.Lock()
		select {
		case <-s.stop:
			s.mu.Unlock()
			_ = stream.Close()
			return
		default:
		}
		// From here Close finds the stream, and ends it.
		s.stream = stream
		s.mu.Unlock()
		// Handed over before Ready returns, which waits for it.
		s.metric("Metrics.OnConnected", Metrics.OnConnected)
		s.mu.Lock()
		s.sessions++
		close(s.connected)
		s.mu.Unlock()

		for {
			n, err := stream.Next()
			if err != nil {
				if !s.stopped() {
					s.warn("websocket: connection to the VTN lost", err)
				}
				s.metric("Metrics.OnDisconnected", func(m Metrics) { m.OnDisconnected(err) })
				break
			}
			s.receive(n)
		}
		_ = stream.Close()
		s.mu.Lock()
		s.stream = nil
		s.connected = make(chan struct{})
		s.mu.Unlock()

		// A VTN that accepts and drops at once is not hammered.
		select {
		case <-s.stop:
			return
		case <-time.After(s.cfg.Backoff):
		}
	}
}
