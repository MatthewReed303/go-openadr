// SPDX-License-Identifier: MIT

// Package mqtt is the MQTT binding of OpenADR 3 notifications, for both
// sides: Publisher sends a VTN's notifications to a broker, and Subscriber
// receives them in a client.
//
// The broker is not part of this module: a VTN that notifies by MQTT runs
// one, and its access control decides who may read which topic. See
// SECURITY.md.
package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/backoff"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/lane"
	imqtt "github.com/otfabric/go-openadr/internal/mqtt"
	"github.com/otfabric/go-openadr/internal/tlssession"
	v310 "github.com/otfabric/go-openadr/internal/wire/v310"
)

// TokenSource gives a token: the Tokens of a Broker. A *client.VEN and a
// *client.BL are TokenSources, giving the bearer token they send the VTN.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// Broker says how to reach and log in to a broker.
type Broker struct {
	// URL is the address of the broker: mqtt://host:1883 or mqtts://host:8883.
	URL string
	// ClientID identifies this client to the broker. Two connections with
	// the same ID take each other's place, so it has to be unique among the
	// clients of the broker. When empty the broker assigns one.
	ClientID string
	Username string
	Password string
	// Tokens, when set, gives the password of each connection in place of
	// Password: a token, asked for before every attempt to connect, the
	// first and each after a lost connection, so that it is fresh each time.
	// It is what a client that logs in with its OAuth2 token
	// (openadr.MQTTBearerToken) sets: its *client.VEN or *client.BL. It
	// runs on the goroutine of the attempt and within its bound, as the
	// callbacks of TLS do (its context ends when the attempt is given up or
	// the Publisher or Subscriber stops); an error it returns fails the
	// attempt, and the next is made after the usual wait.
	Tokens TokenSource
	// TLS configures a connection to an mqtts URL; the defaults of
	// crypto/tls when nil. Its callbacks (VerifyPeerCertificate,
	// GetClientCertificate and the like) run during the handshake, on a
	// goroutine of the connection attempt's own, never on the goroutine
	// that publishes or reads: an attempt that has not returned 30 seconds
	// after it began, or when the Publisher or Subscriber stops, is given
	// up and counted (AbandonedDials of Stats), and no other attempt is
	// made until it has returned. After the handshake no code of it runs on
	// the goroutine that reads the connection: Put of a ClientSessionCache,
	// which a session ticket from the broker calls, runs on the goroutine of
	// the Publisher's or Subscriber's own, one at a time and in order (16
	// may wait; one that comes while 16 do is not made, and is counted in
	// TLSSessionsDropped of Stats); Time is called during the handshake and
	// once more at its end, in VerifyConnection, and the time a session
	// ticket asks for after it follows from that reading; renegotiation is
	// never accepted, whatever Renegotiation says; and Rand is
	// crypto/rand, whatever Rand says.
	TLS *tls.Config
	// Backoff is the wait before a second attempt to connect, doubled for
	// each one after, up to a minute; 1 second when zero. It is also the
	// wait, doubled in the same way, before connecting again after a
	// connection that was lost: a broker that drops every connection at
	// once is not dialled again at once.
	Backoff time.Duration
}

func (b Broker) options() imqtt.Options {
	return imqtt.Options{ClientID: b.ClientID, Username: b.Username, Password: b.Password, TLS: b.TLS,
		KeepAlive: time.Duration(keepAlive.Load())}
}

// keepAlive is the keep-alive period of new connections, that of package
// internal/mqtt when zero; tests shorten it.
var keepAlive atomic.Int64

// firstWait is the wait before a second attempt to connect.
func (b Broker) firstWait() time.Duration {
	if b.Backoff <= 0 {
		return time.Second
	}
	return b.Backoff
}

// afterSession is the wait after a session that lasted as long as it did: a
// session of more than a minute is not part of a run of failures, and the
// waits start again.
func (b Broker) afterSession(lasted, wait time.Duration) time.Duration {
	if lasted > time.Minute {
		return b.firstWait()
	}
	return wait
}

// nextWait doubles a wait up to a minute, never past what a Duration holds.
func nextWait(wait time.Duration) time.Duration { return backoff.Double(wait, time.Minute) }

// pause waits before the broker is tried again, and reports false when
// stop was closed meanwhile.
func pause(stop <-chan struct{}, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

// connect dials until it succeeds or stop is closed. Each failure is
// reported once per change of its text, not once per attempt. The dials are
// made on a goroutine of their own (see dialer).
func (b Broker) connect(stop <-chan struct{}, o imqtt.Options, report func(error), d *dialer) *imqtt.Conn {
	wait := b.firstWait()
	last := ""
	for {
		conn, err := d.dial(stop, b.URL, o, b.Tokens)
		if err == nil {
			return conn
		}
		if errors.Is(err, errStopped) {
			return nil
		}
		if err.Error() != last {
			last = err.Error()
			report(err)
		}
		if !pause(stop, wait) {
			return nil
		}
		wait = nextWait(wait)
	}
}

// dialTimeout bounds a connection attempt: the TCP connection, the TLS
// handshake and the CONNECT.
const dialTimeout = 30 * time.Second

// dialBroker makes a connection to the broker; the tests replace it.
var dialBroker = imqtt.Dial

// errStopped is what dial returns when stop was closed while it waited.
var errStopped = errors.New("mqtt: stopped")

// errDialAbandoned is the error of a connection attempt that did not end
// within dialTimeout after its context ended, and errDialRunning that of
// one not made because such an attempt still runs.
var (
	errDialAbandoned = errors.New("mqtt: the connection attempt did not return within its bound, and was given up")
	errDialRunning   = errors.New("mqtt: no connection attempt made: an earlier one that was given up has not returned")
)

// dialer makes the connection attempts of a Publisher or a Subscriber, each
// on a goroutine of its own: the TLS handshake runs the callbacks of
// Broker.TLS, the application's code, and one that does not return holds
// that goroutine only. An attempt that has not returned within dialTimeout,
// or when the Publisher or Subscriber stops, is given up and counted; while
// it runs, no other attempt is made (at most one such goroutine), and when
// it returns the connection it made, if any, is closed. Each attempt
// has a configuration of puts, which keeps the code of Broker.TLS off the
// goroutine that reads the connection.
type dialer struct {
	abandoned atomic.Int64
	total     atomic.Uint64
	puts      *tlssession.Puts
}

// dialResult is what a connection attempt returns.
type dialResult struct {
	conn *imqtt.Conn
	err  error
}

// atDialBound is called when the bound of a connection attempt has passed,
// or stop was closed, before the attempt is given up, with the channel of
// its result; the tests replace it, to have the attempt return at that
// moment.
var atDialBound = func(chan dialResult) {}

// dial makes one connection attempt, and waits for it until it ends,
// dialTimeout passes or stop is closed. With tokens, the attempt asks it
// for the password of the connection first.
func (d *dialer) dial(stop <-chan struct{}, url string, o imqtt.Options, tokens TokenSource) (*imqtt.Conn, error) {
	select {
	case <-stop:
		return nil, errStopped
	default:
	}
	if d.abandoned.Load() > 0 {
		return nil, errDialRunning
	}
	o.TLS = d.puts.Config(o.TLS)
	ctx, cancel := context.WithTimeout(context.Background(), dialTimeout)
	defer cancel()
	done := make(chan dialResult, 1)
	// 0: running, 1: returned, 2: abandoned.
	var state atomic.Int32
	go func() {
		r := dialResult{err: errors.New("mqtt: the connection attempt did not return normally")}
		defer func() {
			if !state.CompareAndSwap(0, 1) {
				if r.conn != nil {
					_ = r.conn.Close()
				}
				d.abandoned.Add(-1)
			}
			done <- r
		}()
		if tokens != nil {
			var (
				pw  string
				err error
			)
			if fail := guard.Try("Broker.Tokens", func() { pw, err = tokens.Token(ctx) }); fail != nil {
				r.err = fail
				return
			}
			if err != nil {
				r.err = fmt.Errorf("mqtt: the token for the broker: %w", err)
				return
			}
			o.Password = pw
		}
		if fail := guard.Try("Broker.TLS", func() { r.conn, r.err = dialBroker(ctx, url, o) }); fail != nil {
			r.conn, r.err = nil, fail
		}
	}()
	stopped := false
	select {
	case r := <-done:
		return r.conn, r.err
	case <-ctx.Done():
	case <-stop:
		stopped = true
		cancel()
	}
	atDialBound(done)
	// Counted before it is given up, so that the attempt, which uncounts
	// it when it returns, never makes the count negative.
	d.abandoned.Add(1)
	if !state.CompareAndSwap(0, 2) {
		// It returned as its bound passed or as stop was closed.
		d.abandoned.Add(-1)
		r := <-done
		if stopped && r.conn != nil {
			_ = r.conn.Close()
			return nil, errStopped
		}
		return r.conn, r.err
	}
	d.total.Add(1)
	if stopped {
		return nil, errStopped
	}
	return nil, errDialAbandoned
}

// Metrics receives a callback for what a Publisher or a Subscriber does.
// A Publisher calls OnPublished and OnDropped, a Subscriber OnReceived and
// OnDropped, and both the two about the connection.
//
// The callbacks never run on a goroutine that publishes or reads a
// connection, nor on the caller's of Publish. OnReceived runs on the
// goroutine that calls Notify, just before it. The others are handed to a
// goroutine of their own, one at a time and in order, and nothing waits
// for them: up to 256 may wait, and those that come while 256 do are not
// made, and are counted (ObservationsDropped of Stats). So it is for the
// entries of the Logger. A callback that blocks holds up the callbacks and
// entries after it, and nothing else; it should still return soon.
// Implementations must be safe for concurrent use.
//
// A callback that does not return normally is logged at error level, as
// "mqtt: callback did not return normally" with the fields callback,
// value and stack, and the Publisher or Subscriber goes on as if it had
// returned. So is the handler of the Logger, which loses that entry.
type Metrics interface {
	// OnConnected is called when a connection to the broker is made, and,
	// for a Subscriber, the subscriptions with it; Ready waits for it.
	OnConnected()
	// OnDisconnected is called when a connection is lost or given up, with
	// the reason.
	OnDisconnected(err error)
	// OnPublished is called when the broker has confirmed a notification.
	OnPublished()
	// OnDropped is called when a notification is not queued, because the
	// queue is full: for a Publisher, the broker has been away for too
	// long; for a Subscriber, Notify has fallen behind. It is also called
	// for a notification that a Publisher cannot send, a topic with a
	// wildcard or NUL or a topic or body too long, which is dropped
	// instead of sent again.
	OnDropped()
	// OnReceived is called for every notification a Subscriber hands to
	// its Notify function, before it does, on the goroutine of Notify. A
	// notification is not handed to Notify when the Subscriber was closed
	// meanwhile, by OnReceived for one.
	OnReceived()
}

// LateAckMetrics is an extension of Metrics: a Metrics value of a Publisher
// or a Subscriber that also has OnLateAck is told of every acknowledgement
// from the broker that nothing waits for.
type LateAckMetrics interface {
	// OnLateAck is called for an acknowledgement (PUBACK, SUBACK or
	// UNSUBACK) of a packet identifier that no request of the connection
	// waits for: the answer to a publish or a subscription that was given
	// up on, which came after all, or one that answers nothing. It is
	// dropped, and completes no other request. OnLateAck is handed over as
	// the other callbacks are, not called on the goroutine that reads the
	// connection; one that does not return normally is logged in the same
	// way.
	OnLateAck()
}

// observations is the most Metrics callbacks and log entries that wait.
const observations = 256

// observer hands the Metrics callbacks and the entries of the Logger of a
// Publisher or a Subscriber to a lane: the goroutines that publish and
// read hand them over and go on.
type observer struct {
	lane *lane.Lane
	log  guard.Logger
	m    Metrics
}

func newObserver(log guard.Logger, m Metrics) *observer {
	return &observer{lane: lane.New(observations, log), log: log, m: m}
}

// post hands f to the lane; dropped and counted when the lane is full. A
// failure of f is reported in the same call, so that a Flush or Close of
// the lane covers the report too.
func (o *observer) post(callback string, f func()) {
	o.lane.Post(callback, func() {
		o.log.Report(guard.Try(callback, f))
	})
}

// metric hands a callback of the Metrics over, when there are any.
func (o *observer) metric(callback string, f func(Metrics)) {
	if m := o.m; m != nil {
		o.post(callback, func() { f(m) })
	}
}

// warn hands a log entry over, when there is a Logger.
func (o *observer) warn(msg string, attrs ...any) {
	if o.log.Active() {
		o.post("Logger", func() { o.log.Warn(msg, attrs...) })
	}
}

// report hands the report of a callback that did not return normally over.
func (o *observer) report(fail *guard.Failure) {
	if fail != nil && o.log.Active() {
		o.post("Logger", func() { o.log.Report(fail) })
	}
}

// flush waits until what was handed over has been called, or ctx ends.
func (o *observer) flush(ctx context.Context) error { return o.lane.Flush(ctx) }

// lateAck is the OnLateAck of a connection: it counts, and hands the
// OnLateAck of the Metrics over when they have one.
func (o *observer) lateAck(count *atomic.Uint64) func() {
	late, _ := o.m.(LateAckMetrics)
	return func() {
		count.Add(1)
		if late != nil {
			o.post("Metrics.OnLateAck", late.OnLateAck)
		}
	}
}

// PublisherConfig configures a Publisher.
type PublisherConfig struct {
	Broker
	// Queue is the number of notifications that may wait; 1024 when zero. A
	// notification for a full queue is dropped.
	Queue int
	// Logger receives connection failures and dropped notifications. Nil
	// disables logging.
	Logger *slog.Logger
	// Metrics receives a callback for what happens; see Metrics. Nil
	// disables them.
	Metrics Metrics
}

// PublisherStats are counts of what a Publisher did and did not do, kept by
// the Publisher whether or not it has Metrics.
type PublisherStats struct {
	// Published counts the notifications the broker has confirmed.
	Published uint64
	// Dropped counts the notifications not queued because the queue was
	// full, and those MQTT cannot carry (see Metrics.OnDropped).
	Dropped uint64
	// Discarded counts the notifications given up when the context of Close
	// ended: those still queued, and one waiting for its acknowledgement.
	Discarded uint64
	// LateAcks counts the acknowledgements nothing waited for (see
	// LateAckMetrics).
	LateAcks uint64
	// ObservationsDropped counts the Metrics callbacks and log entries not
	// made because 256 were waiting, or because the Publisher was closed.
	ObservationsDropped uint64
	// ObservationsDiscarded counts those given up when the context of
	// Close ended.
	ObservationsDiscarded uint64
	// AbandonedCallbacks is 1 while a Metrics callback or an entry of the
	// Logger that was in progress when Close stopped waiting has not
	// returned, 0 otherwise; AbandonedCallbacksTotal counts every such
	// callback, whether or not it has returned since.
	AbandonedCallbacks, AbandonedCallbacksTotal uint64
	// AbandonedDials is 1 while a connection attempt that was given up has
	// not returned, 0 otherwise; AbandonedDialsTotal counts every attempt
	// given up (see Broker.TLS).
	AbandonedDials, AbandonedDialsTotal uint64
	// TLSSessionsDropped counts the session tickets from the broker not
	// handed to the ClientSessionCache of Broker.TLS, because 16 waited
	// for its Put (see Broker.TLS).
	TLSSessionsDropped uint64
}

// Publisher sends notifications to a broker, in the order they were given,
// at QoS 1. While the broker cannot be reached they wait, up to the size of
// the queue, and the connection is tried again.
//
// Delivery to the broker is at least once while the Publisher runs. It is
// not durable: what is queued when the process stops is lost. What the
// broker does for a client that is not connected is the broker's business;
// with the clean sessions the Subscriber of this package uses, such a client
// misses the message.
//
// A Publisher is safe for concurrent use. Close it to stop it.
type Publisher struct {
	cfg      PublisherConfig
	log      guard.Logger
	queue    chan message
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	// running bounds what run waits for; Close ends it, with stop. It is a
	// pointer so that Publisher stays comparable.
	running *runContext
	// obs runs the Metrics callbacks and the Logger's entries. A pointer,
	// as running.
	obs *observer
	// counts are what Stats returns. A pointer, as running.
	counts *publisherCounts
	// dialer makes the connection attempts. A pointer, as running.
	dialer *dialer

	mu     sync.Mutex
	closed bool
}

type publisherCounts struct {
	published, dropped, discarded, lateAcks atomic.Uint64
}

type message struct {
	topic string
	body  []byte
}

// NewPublisher returns a running Publisher. It does not wait for the
// broker: the connection is made in the background.
func NewPublisher(cfg PublisherConfig) (*Publisher, error) {
	if err := checkURL(cfg.URL); err != nil {
		return nil, fmt.Errorf("%w: %w", openadr.ErrConfiguration, err)
	}
	if cfg.Queue <= 0 {
		cfg.Queue = 1024
	}
	log := guard.NewLogger(cfg.Logger, "mqtt")
	p := &Publisher{cfg: cfg, log: log, queue: make(chan message, cfg.Queue), stop: make(chan struct{}), done: make(chan struct{}),
		obs: newObserver(log, cfg.Metrics), counts: &publisherCounts{}}
	p.dialer = &dialer{puts: tlssession.New(log)}
	ctx, cancel := context.WithCancel(context.Background())
	p.running = &runContext{ctx: ctx, cancel: cancel}
	go p.run()
	return p, nil
}

func checkURL(uri string) error {
	_, _, _, err := imqtt.ParseURL(uri)
	return err
}

// Publish queues a notification for a topic and returns at once. A
// notification for a full queue is dropped: counted, logged and reported
// to OnDropped, none of which Publish waits for.
func (p *Publisher) Publish(topic string, body []byte) {
	if !p.enqueue(message{topic: topic, body: body}) {
		p.counts.dropped.Add(1)
		p.obs.warn("mqtt: queue full, notification dropped", slog.String("topic", clip(topic)))
		p.obs.metric("Metrics.OnDropped", Metrics.OnDropped)
	}
}

// enqueue queues m, and reports false when the queue is full. After Close
// it drops m and reports true: there is nothing to report.
func (p *Publisher) enqueue(m message) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return true
	}
	select {
	case p.queue <- m:
		return true
	default:
		return false
	}
}

// Stats returns what the Publisher has done and not done so far.
func (p *Publisher) Stats() PublisherStats {
	o := p.obs.lane.Stats()
	return PublisherStats{
		Published:               p.counts.published.Load(),
		Dropped:                 p.counts.dropped.Load(),
		Discarded:               p.counts.discarded.Load(),
		LateAcks:                p.counts.lateAcks.Load(),
		ObservationsDropped:     o.Dropped,
		ObservationsDiscarded:   o.Discarded,
		AbandonedCallbacks:      o.Abandoned,
		AbandonedCallbacksTotal: o.AbandonedTotal,
		AbandonedDials:          uint64(p.dialer.abandoned.Load()),
		AbandonedDialsTotal:     p.dialer.total.Load(),
		TLSSessionsDropped:      p.dialer.puts.Dropped(),
	}
}

// Close stops accepting notifications and waits until those that are queued
// have reached the broker, or until ctx ends or 30 seconds have passed,
// whichever is first. When the wait ends first, what is queued and a
// PUBLISH waiting for its acknowledgement are given up and counted
// (Discarded of Stats), a connection attempt in progress is given up
// (AbandonedDials of Stats), and Close waits up to 5 more seconds for the
// Publisher's goroutine to close its connection and end. Then Close waits,
// within the same bound, for the Metrics callbacks and log entries handed
// over before; those still waiting when it has ended are discarded, and
// one in progress is abandoned (see Stats). Close returns ctx.Err(), or an
// error that matches context.DeadlineExceeded when its own bound ended the
// wait, and nil otherwise. It may be called more than once and from several
// goroutines at the same time; each call waits in the same way.
//
// Close may also be called from the Metrics callbacks and the Logger's
// handler. There it does not wait: it stops accepting notifications and
// returns nil at once, and the Publisher goes on until what is queued has
// reached the broker or the wait has ended, as it does for a Close on
// another goroutine. Close tells that it runs in such a callback by the
// frame through which the module calls the application's code, while a
// callback of the Publisher runs: one called at that time from a callback
// of another component of the module does not wait either.
func (p *Publisher) Close(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()
	if p.obs.lane.Own() {
		go func() { _ = p.wait(ctx) }()
		return nil
	}
	return p.wait(ctx)
}

// closeLimit is the most Close and Shutdown wait, whatever their context.
const closeLimit = 30 * time.Second

// wait waits until run has ended, or until ctx or closeLimit ends: then
// what is queued, and a PUBLISH waiting for its acknowledgement, are given
// up, and it waits for run, which runs no code of the application: it
// closes its connection, within 2 seconds, and ends. A connection attempt
// in progress runs on a goroutine of its own, which run does not wait for.
// Then it closes the lane of the Metrics within ctx.
func (p *Publisher) wait(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, closeLimit)
	defer cancel()
	select {
	case <-p.done:
	case <-ctx.Done():
		p.stopOnce.Do(func() {
			close(p.stop)
			p.running.cancel()
		})
		<-p.done
	}
	if err := p.obs.lane.Close(ctx); err != nil {
		return err
	}
	return ctx.Err()
}

// run publishes what is queued until the Publisher is closed.
func (p *Publisher) run() {
	defer func() {
		p.running.cancel()
		close(p.done)
	}()
	p.publishAll()
}

func (p *Publisher) publishAll() {
	o := p.cfg.options()
	o.OnLateAck = p.obs.lateAck(&p.counts.lateAcks)
	var (
		conn *imqtt.Conn
		// current is the message being published.
		current *message
	)
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
		select {
		case <-p.stop:
			// Close gave up: what was not sent is counted. Close closed
			// the queue before stop.
			if current != nil {
				p.counts.discarded.Add(1)
			}
			for range p.queue {
				p.counts.discarded.Add(1)
			}
		default:
		}
	}()
	// wait is the pause after a connection that took a message and lost
	// it: a broker that accepts every connection and drops it at the first
	// PUBLISH is not dialled again at once, and for ever.
	wait := p.cfg.firstWait()
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		m, ok := <-p.queue
		if !ok {
			return
		}
		current = &m
		// Until the broker has it: a message that failed is sent again on
		// the next connection, before anything that came after it.
		for {
			if conn == nil {
				conn = p.cfg.connect(p.stop, o, func(err error) {
					p.obs.warn("mqtt: cannot connect to the broker", slog.Any("error", err))
				}, p.dialer)
				if conn == nil {
					return // closed while the broker was away
				}
				p.obs.metric("Metrics.OnConnected", Metrics.OnConnected)
			}
			ctx, cancel := context.WithTimeout(p.running.ctx, 30*time.Second)
			err := conn.Publish(ctx, m.topic, m.body)
			cancel()
			if err == nil {
				p.counts.published.Add(1)
				p.obs.metric("Metrics.OnPublished", Metrics.OnPublished)
				wait = p.cfg.firstWait()
				break
			}
			if errors.Is(err, imqtt.ErrTopic) || errors.Is(err, imqtt.ErrTooLong) {
				// Fails on every connection: sending it again would hold
				// up the queue for ever. The connection is not affected.
				p.counts.dropped.Add(1)
				p.obs.warn("mqtt: notification cannot be published, dropped", slog.String("topic", clip(m.topic)), slog.String("error", clip(err.Error())))
				p.obs.metric("Metrics.OnDropped", Metrics.OnDropped)
				break
			}
			if p.running.ctx.Err() != nil {
				return // Close gave up on it; the connection is closed on the way out
			}
			p.obs.metric("Metrics.OnDisconnected", func(m Metrics) { m.OnDisconnected(err) })
			p.obs.warn("mqtt: publishing failed, reconnecting", slog.String("topic", clip(m.topic)), slog.Any("error", err))
			_ = conn.Close()
			conn = nil
			if !pause(p.stop, wait) {
				return
			}
			wait = nextWait(wait)
		}
		current = nil
	}
}

// runContext is the context of a Publisher's run goroutine.
type runContext struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// maxLogged is the most bytes of a string from the broker, or of an error
// that quotes one, that goes into a log entry.
const maxLogged = 256

// clip shortens s to maxLogged bytes, at a character boundary, and says
// how long it was.
func clip(s string) string {
	if len(s) <= maxLogged {
		return s
	}
	n := maxLogged
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return fmt.Sprintf("%s... (%d bytes)", s[:n], len(s))
}

// SubscriberConfig configures a Subscriber.
type SubscriberConfig struct {
	Broker
	// Topics are the topic filters to subscribe to, as a VTN names them in
	// its topic operations (see the MQTTTopics method of the clients).
	// Required.
	Topics []string
	// Notify is called for each notification, one at a time, in the order
	// the broker delivers them, on a goroutine of the Subscriber that does
	// not read the connection. Required. It should return soon: what
	// arrives meanwhile waits in a queue (see Queue). It may call Close
	// (see Close). A Notify that does not return normally is logged at
	// error level, as "mqtt: callback did not return normally" with the
	// fields callback, value and stack, and the Subscriber goes on with the
	// next.
	Notify func(ctx context.Context, topic string, n openadr.Notification)
	// Queue is the number of received notifications that may wait for
	// Notify; 256 when zero. A notification is acknowledged to the broker
	// when it is queued. One that arrives while the queue is full is
	// dropped: counted (Dropped of Stats), logged and reported to
	// Metrics.OnDropped.
	Queue int
	// Logger receives connection failures and messages that are not
	// notifications. Nil disables logging.
	Logger *slog.Logger
	// Metrics receives a callback for what happens; see Metrics. Nil
	// disables them.
	Metrics Metrics
}

// SubscriberStats are counts of what a Subscriber did and did not do, kept
// by the Subscriber whether or not it has Metrics.
type SubscriberStats struct {
	// Received counts the notifications received from the broker.
	Received uint64
	// Delivered counts the notifications handed to Notify.
	Delivered uint64
	// Dropped counts the notifications not queued because Queue were
	// waiting.
	Dropped uint64
	// Discarded counts the notifications received and not handed to Notify
	// because the Subscriber was closed.
	Discarded uint64
	// LateAcks counts the acknowledgements nothing waited for (see
	// LateAckMetrics).
	LateAcks uint64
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
	// AbandonedDials is 1 while a connection attempt that was given up has
	// not returned, 0 otherwise; AbandonedDialsTotal counts every attempt
	// given up (see Broker.TLS).
	AbandonedDials, AbandonedDialsTotal uint64
	// TLSSessionsDropped counts the session tickets from the broker not
	// handed to the ClientSessionCache of Broker.TLS, because 16 waited
	// for its Put (see Broker.TLS).
	TLSSessionsDropped uint64
}

// closeBound is how long Close waits.
const closeBound = 5 * time.Second

// Subscriber receives the notifications a VTN publishes on a broker. It
// keeps the connection up: when it is lost, it connects and subscribes
// again.
//
// What is published while the Subscriber is not connected is missed: it
// uses clean sessions. A message may arrive twice. As with webhooks, a
// client that must not miss a change still polls from time to time, and
// does so after every reconnect; Connected tells when.
type Subscriber struct {
	cfg      SubscriberConfig
	log      guard.Logger
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	// ctx is that of Notify, ended by Close.
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	connected chan struct{} // closed while subscribed
	sessions  int

	// deliveries calls Notify, one notification at a time.
	deliveries *lane.Lane
	// obs runs the other callbacks and the Logger's entries.
	obs *observer
	// dialer makes the connection attempts.
	dialer dialer

	received, delivered, dropped, discarded, lateAcks atomic.Uint64
}

var codec = v310.Codec()

// NewSubscriber returns a running Subscriber. It does not wait for the
// broker; use Ready for that.
func NewSubscriber(cfg SubscriberConfig) (*Subscriber, error) {
	s, err := newSubscriber(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", openadr.ErrConfiguration, err)
	}
	return s, nil
}

func newSubscriber(cfg SubscriberConfig) (*Subscriber, error) {
	if err := checkURL(cfg.URL); err != nil {
		return nil, err
	}
	if len(cfg.Topics) == 0 {
		return nil, errors.New("mqtt: a Subscriber needs Topics")
	}
	if slices.Contains(cfg.Topics, "") {
		return nil, errors.New("mqtt: an empty topic filter")
	}
	if cfg.Notify == nil {
		return nil, errors.New("mqtt: a Subscriber needs Notify")
	}
	if cfg.Queue <= 0 {
		cfg.Queue = 256
	}
	log := guard.NewLogger(cfg.Logger, "mqtt")
	ctx, cancel := context.WithCancel(context.Background())
	s := &Subscriber{cfg: cfg, log: log, stop: make(chan struct{}), done: make(chan struct{}), connected: make(chan struct{}),
		ctx: ctx, cancel: cancel, deliveries: lane.New(cfg.Queue, log), obs: newObserver(log, cfg.Metrics)}
	s.dialer.puts = tlssession.New(log)
	go s.run()
	return s, nil
}

// Ready waits until the Subscriber is connected and subscribed: from then
// on, what the VTN publishes is received. It also waits, within ctx, until
// the Metrics callbacks handed over before, OnConnected for that connection
// among them, have been called: whoever is told the Subscriber is ready
// finds it in the metrics.
func (s *Subscriber) Ready(ctx context.Context) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	return s.obs.flush(ctx)
}

func (s *Subscriber) ready(ctx context.Context) error {
	closed := fmt.Errorf("%w: the MQTT subscriber", openadr.ErrClosed)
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

// Sessions is the number of times the Subscriber has connected and
// subscribed. It grows by one with every reconnect: a client that polls
// after a reconnect watches it.
func (s *Subscriber) Sessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions
}

// Stats returns what the Subscriber has done and not done so far.
func (s *Subscriber) Stats() SubscriberStats {
	d, o := s.deliveries.Stats(), s.obs.lane.Stats()
	return SubscriberStats{
		Received:                s.received.Load(),
		Delivered:               s.delivered.Load(),
		Dropped:                 s.dropped.Load(),
		Discarded:               s.discarded.Load() + d.Discarded,
		LateAcks:                s.lateAcks.Load(),
		ObservationsDropped:     o.Dropped,
		ObservationsDiscarded:   o.Discarded,
		AbandonedCallbacks:      d.Abandoned + o.Abandoned,
		AbandonedCallbacksTotal: d.AbandonedTotal + o.AbandonedTotal,
		AbandonedDials:          uint64(s.dialer.abandoned.Load()),
		AbandonedDialsTotal:     s.dialer.total.Load(),
		TLSSessionsDropped:      s.dialer.puts.Dropped(),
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
// promptly; a connection attempt in progress is given up (AbandonedDials of
// Stats). No Notify begins after Shutdown has returned.
//
// Shutdown and Close may be called more than once, from several goroutines
// at the same time, and from Notify, the Metrics callbacks and the
// Logger's handler. From one of those they do not wait for the callbacks
// of the Subscriber, the one they are called from included: they return
// when the Subscriber has stopped receiving, and the callbacks still
// handed over run once the one in progress has returned. They tell that
// they run in such a callback by the frame through which the module calls
// the application's code, while a callback of the Subscriber runs: one
// called at that time from a callback of another component of the module
// does not wait for the callbacks either.
func (s *Subscriber) Shutdown(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, closeLimit)
	defer cancel()
	s.stopOnce.Do(func() {
		close(s.stop)
		s.cancel()
	})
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
	if s.deliveries.Own() || s.obs.lane.Own() {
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
	if e := s.obs.lane.Close(ctx); err == nil {
		err = e
	}
	return err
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

// receive queues a notification for Notify. It runs on the goroutine that
// reads the connection and never waits for the application.
func (s *Subscriber) receive(topic string, n openadr.Notification) {
	s.received.Add(1)
	if s.deliveries.Post("Notify", func() { s.deliver(topic, n) }) {
		return
	}
	if s.stopped() {
		s.discarded.Add(1)
		return
	}
	s.dropped.Add(1)
	s.obs.warn("mqtt: notification queue full, notification dropped", slog.String("topic", clip(topic)))
	s.obs.metric("Metrics.OnDropped", Metrics.OnDropped)
}

// deliver hands n to OnReceived and Notify, on the goroutine of
// deliveries, unless the Subscriber was closed.
func (s *Subscriber) deliver(topic string, n openadr.Notification) {
	if s.stopped() {
		s.discarded.Add(1)
		return
	}
	if m := s.cfg.Metrics; m != nil {
		s.obs.report(guard.Try("Metrics.OnReceived", m.OnReceived))
		// Not after a Close that came meanwhile, from OnReceived for one.
		if s.stopped() {
			s.discarded.Add(1)
			return
		}
	}
	s.delivered.Add(1)
	s.cfg.Notify(s.ctx, topic, n)
}

// run runs the Subscriber until it is closed. No code of the application
// runs on it, nor on the goroutine that reads a connection.
func (s *Subscriber) run() {
	defer close(s.done)
	s.loop()
}

func (s *Subscriber) loop() {
	ctx := s.ctx
	o := s.cfg.options()
	o.OnLateAck = s.obs.lateAck(&s.lateAcks)
	o.OnMessage = func(topic string, payload []byte) {
		n, err := codec.UnmarshalNotification(payload)
		if err != nil {
			s.obs.warn("mqtt: a message that is not a notification", slog.String("topic", clip(topic)), slog.String("error", clip(err.Error())))
			return
		}
		s.receive(topic, n)
	}
	// wait is the pause after a session that was lost: a broker that
	// accepts every connection and subscription and drops it at once is
	// not dialled again at once, and for ever.
	wait := s.cfg.firstWait()
	for {
		conn := s.cfg.connect(s.stop, o, func(err error) {
			s.obs.warn("mqtt: cannot connect to the broker", slog.Any("error", err))
		}, &s.dialer)
		if conn == nil {
			return
		}
		subCtx, subCancel := context.WithTimeout(ctx, 30*time.Second)
		err := conn.Subscribe(subCtx, s.cfg.Topics...)
		subCancel()
		if err == nil {
			wait = s.cfg.afterSession(s.session(conn), wait)
		} else {
			_ = conn.Close()
			if ctx.Err() != nil {
				return
			}
			s.obs.warn("mqtt: subscribing failed", slog.Any("error", err))
		}
		if !pause(s.stop, wait) {
			return
		}
		wait = nextWait(wait)
	}
}

// session runs a subscribed connection until it is lost or the subscriber
// stops, and returns how long it lasted.
func (s *Subscriber) session(conn *imqtt.Conn) time.Duration {
	s.obs.metric("Metrics.OnConnected", Metrics.OnConnected)
	s.mu.Lock()
	s.sessions++
	close(s.connected)
	s.mu.Unlock()
	began := time.Now()

	select {
	case <-conn.Done():
		err := conn.Err()
		s.obs.metric("Metrics.OnDisconnected", func(m Metrics) { m.OnDisconnected(err) })
		s.obs.warn("mqtt: connection to the broker lost", slog.Any("error", err))
	case <-s.stop:
		// The pause that follows sees stop and ends the run.
		_ = conn.Close()
	}
	s.mu.Lock()
	s.connected = make(chan struct{})
	s.mu.Unlock()
	return time.Since(began)
}
