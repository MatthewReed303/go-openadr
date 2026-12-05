// SPDX-License-Identifier: MIT

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/notification/websocket"
	"github.com/otfabric/go-openadr/server"
	"github.com/otfabric/go-openadr/server/storage"
)

// tallies is a client's Metrics: how every call ended, by operation.
type tallies struct {
	mu                                  sync.Mutex
	requests, responses, errs, timeouts map[string]int
	attempts                            atomic.Int64
}

func newTallies() *tallies {
	return &tallies{requests: map[string]int{}, responses: map[string]int{}, errs: map[string]int{}, timeouts: map[string]int{}}
}

func (m *tallies) inc(of map[string]int, op string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	of[op]++
}

func (m *tallies) OnRequest(op string)                         { m.inc(m.requests, op) }
func (m *tallies) OnResponse(op string, _ time.Duration)       { m.inc(m.responses, op) }
func (m *tallies) OnError(op string, _ time.Duration, _ error) { m.inc(m.errs, op) }
func (m *tallies) OnTimeout(op string, _ time.Duration)        { m.inc(m.timeouts, op) }
func (m *tallies) OnAttempt(string, int, time.Duration, error) { m.attempts.Add(1) }

func (m *tallies) total(of map[string]int) (n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, v := range of {
		n += v
	}
	return n
}

// A client with a retry policy on a network that cuts a third of its
// connections: its calls succeed without the caller doing anything, where
// repeating them is safe, and a create leaves one object of its name.
func TestChaosRetryPolicy(t *testing.T) {
	seed := chaosSeed(t)
	vtn := start(t, options{})
	proxy := newFlakyProxy(t, strings.TrimPrefix(vtn.Server.URL, "https://"), seed)
	ctx := context.Background()
	metrics := newTallies()
	transport := &creates{RoundTripper: vtn.HTTP.Transport.(*http.Transport).Clone(), attempts: map[string]int{}}
	bl, err := client.NewBL(client.Config{
		BaseURL: proxy.url(vtn), HTTPClient: &http.Client{Transport: transport, Timeout: 5 * time.Second},
		Credentials: &client.Credentials{ClientID: "bl", ClientSecret: "bl-secret", TokenURL: proxy.url(vtn) + "/auth/token"},
		RetryPolicy: client.NewExponentialBackoff(client.ExponentialBackoffConfig{BaseDelay: time.Millisecond, MaxDelay: 20 * time.Millisecond, MaxAttempts: 40, RetryOnTimeout: true}),
		// The caller takes on what a repeated create can do, and looks at
		// the answer: a conflict on a name it chose is its own first try.
		RetryCreates: true,
		Metrics:      metrics,
	})
	if err != nil {
		t.Fatal(err)
	}

	proxy.on.Store(true)
	const writers = 6
	perWriter := rounds(30)
	fail := &failures{t: t}
	var (
		wg        sync.WaitGroup
		conflicts atomic.Int64
		stormOver atomic.Bool
		mu        sync.Mutex
		kept      = map[string]bool{} // created, and not deleted
		deleted   = map[string]bool{}
		conflict  = map[string]bool{}
	)
	mark := func(of map[string]bool, name string) {
		mu.Lock()
		of[name] = true
		mu.Unlock()
	}
	storm := make(chan struct{})
	go func() {
		defer close(storm)
		for range 5 {
			time.Sleep(40 * time.Millisecond)
			proxy.cutAll()
		}
		stormOver.Store(true)
	}()
	for wkr := range writers {
		wg.Go(func() {
			for i := 0; i < perWriter || !stormOver.Load(); i++ {
				name := fmt.Sprintf("program-%d-%d", wkr, i)
				p, err := bl.CreateProgram(context.WithValue(ctx, createOf{}, name), openadr.Program{Name: name})
				switch {
				case errors.Is(err, openadr.ErrConflict):
					// The first attempt arrived and its answer did not.
					conflicts.Add(1)
					mark(kept, name)
					mark(conflict, name)
					continue
				case err != nil:
					fail.add("creating %s: %v", name, err)
					continue
				}
				// Reads, updates and deletes need no such care.
				if _, err := bl.Program(ctx, p.ID); err != nil {
					fail.add("reading %s: %v", name, err)
				}
				p.Targets = []string{"t"}
				if _, err := bl.UpdateProgram(ctx, p); err != nil {
					fail.add("updating %s: %v", name, err)
				}
				if i%3 == 0 {
					// A delete that is repeated finds nothing the second time.
					if _, err := bl.DeleteProgram(ctx, p.ID); err != nil && !errors.Is(err, openadr.ErrNotFound) {
						fail.add("deleting %s: %v", name, err)
					}
					mark(deleted, name)
					continue
				}
				mark(kept, name)
			}
		})
	}
	wg.Wait()
	<-storm
	proxy.on.Store(false)
	if proxy.cuts.Load() == 0 {
		t.Fatal("no connection was cut")
	}
	consistent(t, vtn.Store)
	// Every program kept exists, and no other, but one: the first attempt
	// of a create that was tried again (RetryCreates) may reach the store
	// after the second, which the caller was answered. While the second's
	// program exists, the first is refused for its name, and it is the
	// conflict a caller sees when the second attempt is the later one
	// (above). Once that program is deleted, the name is free, and the
	// first attempt's program stays: the caller took that on with
	// RetryCreates, and finds it by its name.
	all, _ := vtn.Store.Programs().List(ctx, storage.ProgramFilter{})
	late := 0
	for _, p := range all {
		switch {
		case kept[p.Name]:
			delete(kept, p.Name)
		case deleted[p.Name] && transport.tried(p.Name) > 1:
			late++
		default:
			t.Errorf("program %s (%s) exists, and was not meant to", p.Name, p.ID)
		}
	}
	for name := range kept {
		t.Errorf("program %s does not exist, and was meant to", name)
	}
	for name := range conflict {
		if n := transport.tried(name); n < 2 {
			t.Errorf("the create of %s was answered with a conflict after %d attempts", name, n)
		}
	}

	// The metrics add up: every call that began ended, one way.
	requests := metrics.total(metrics.requests)
	ended := metrics.total(metrics.responses) + metrics.total(metrics.errs) + metrics.total(metrics.timeouts)
	if requests == 0 || requests != ended {
		t.Errorf("%d calls began and %d ended", requests, ended)
	}
	if retried := metrics.attempts.Load() - int64(requests); retried <= 0 {
		t.Errorf("%d attempts for %d calls: nothing was retried", metrics.attempts.Load(), requests)
	}
	metrics.mu.Lock()
	for op := range metrics.requests {
		if strings.Count(op, "/") > 2 || strings.ContainsAny(op, "0123456789") {
			t.Errorf("an operation is named %q: not fit to be a label", op)
		}
	}
	metrics.mu.Unlock()
	t.Logf("%d connections cut; %d calls in %d attempts; %d creates answered with a conflict for their own first attempt; %d first attempts stored after their program was deleted",
		proxy.cuts.Load(), requests, metrics.attempts.Load(), conflicts.Load(), late)
}

// With RetryCreates, a create whose answer was lost is sent again, and
// the first attempt may reach the store after the second: here, after
// the second attempt's program was answered and deleted. The name is
// then free, and the first attempt creates its program.
func TestRetriedCreateAppliedAfterDelete(t *testing.T) {
	mem := storage.NewMemory()
	held := &heldCreate{Collection: mem.Programs(), entered: make(chan struct{}), release: make(chan struct{})}
	vtn := start(t, options{store: heldStore{Store: mem, programs: held}})
	first := &answerLost{RoundTripper: vtn.HTTP.Transport, entered: held.entered, done: make(chan int, 1)}
	t.Cleanup(func() { held.free() })
	ctx := context.Background()
	bl, err := client.NewBL(client.Config{
		BaseURL: vtn.URL, HTTPClient: &http.Client{Transport: first, Timeout: 30 * time.Second},
		Credentials:  &client.Credentials{ClientID: "bl", ClientSecret: "bl-secret", TokenURL: vtn.URL + "/auth/token"},
		RetryPolicy:  client.NewExponentialBackoff(client.ExponentialBackoffConfig{BaseDelay: time.Millisecond, MaxDelay: time.Millisecond, MaxAttempts: 2}),
		RetryCreates: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// The first attempt reaches the store and is held there; its caller is
	// told the connection was lost, and the second attempt creates the
	// program.
	p, err := bl.CreateProgram(ctx, openadr.Program{Name: "late"})
	if err != nil {
		t.Fatalf("creating: %v", err)
	}
	if _, err := bl.DeleteProgram(ctx, p.ID); err != nil {
		t.Fatalf("deleting: %v", err)
	}
	held.free()
	if status := <-first.done; status != http.StatusCreated {
		t.Fatalf("the first attempt was answered %d", status)
	}

	all, err := mem.Programs().List(ctx, storage.ProgramFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].Name != "late" || all[0].ID == p.ID {
		t.Fatalf("the store holds %+v; want the first attempt's program, not %s", all, p.ID)
	}
}

// heldStore is a store whose programs are a heldCreate.
type heldStore struct {
	storage.Store
	programs *heldCreate
}

func (s heldStore) Programs() storage.Collection[openadr.Program, storage.ProgramFilter] {
	return s.programs
}

// heldCreate holds the first Create of a program until it is freed.
type heldCreate struct {
	storage.Collection[openadr.Program, storage.ProgramFilter]
	once, freed sync.Once
	entered     chan struct{}
	release     chan struct{}
}

func (c *heldCreate) Create(ctx context.Context, v openadr.Program) error {
	first := false
	c.once.Do(func() { first = true })
	if first {
		close(c.entered)
		<-c.release
	}
	return c.Collection.Create(ctx, v)
}

func (c *heldCreate) free() { c.freed.Do(func() { close(c.release) }) }

// answerLost sends the first create of a program on, and tells its
// caller the connection was lost once the request has reached the store.
// The status the VTN answers it is sent on done.
type answerLost struct {
	http.RoundTripper
	once    sync.Once
	entered <-chan struct{}
	done    chan int
}

func (a *answerLost) RoundTrip(r *http.Request) (*http.Response, error) {
	first := false
	if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/programs") {
		a.once.Do(func() { first = true })
	}
	if !first {
		return a.RoundTripper.RoundTrip(r)
	}
	go func() {
		resp, err := a.RoundTripper.RoundTrip(r.Clone(context.WithoutCancel(r.Context())))
		if err != nil {
			a.done <- 0
			return
		}
		_ = resp.Body.Close()
		a.done <- resp.StatusCode
	}()
	select {
	case <-a.entered:
		return nil, io.ErrUnexpectedEOF
	case <-time.After(10 * time.Second):
		return nil, errors.New("the first create did not reach the store")
	}
}

// createOf is the key of the name of the program a create is for, in the
// context of the call.
type createOf struct{}

// creates counts the attempts of each create of a program.
type creates struct {
	http.RoundTripper
	mu       sync.Mutex
	attempts map[string]int
}

func (c *creates) RoundTrip(r *http.Request) (*http.Response, error) {
	if name, ok := r.Context().Value(createOf{}).(string); ok && r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/programs") {
		c.mu.Lock()
		c.attempts[name]++
		c.mu.Unlock()
	}
	return c.RoundTripper.RoundTrip(r)
}

// tried returns how many attempts the create of name made.
func (c *creates) tried(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.attempts[name]
}

// socketTallies is the Metrics of a WebSocket subscriber and of the VTN's
// side of it.
type socketTallies struct {
	connected, disconnected, received atomic.Int64
	opened, closed                    atomic.Int64
	notifications                     atomic.Int64
}

func (m *socketTallies) OnConnected()         { m.connected.Add(1) }
func (m *socketTallies) OnDisconnected(error) { m.disconnected.Add(1) }
func (m *socketTallies) OnReceived()          { m.received.Add(1) }

// And as a server's metrics.
type vtnTallies struct{ *socketTallies }

func (vtnTallies) OnRequest(string)                      {}
func (vtnTallies) OnResponse(string, int, time.Duration) {}
func (m vtnTallies) OnSocketOpened()                     { m.opened.Add(1) }
func (m vtnTallies) OnSocketClosed(string)               { m.closed.Add(1) }
func (m vtnTallies) OnNotification(mechanism string, _ openadr.ObjectType, _ openadr.Operation) {
	if mechanism == server.MechanismWebSocket {
		m.notifications.Add(1)
	}
}

// Both ends of a WebSocket report what they see, and they see the same.
func TestWebSocketMetrics(t *testing.T) {
	ctx := context.Background()
	m := &socketTallies{}
	vtn := start(t, options{websocket: &server.WebSocketConfig{}, metrics: vtnTallies{m}})
	if _, err := vtn.VEN1.CreateSubscription(ctx, openadr.Subscription{ClientName: "ven-1", ObjectOperations: bySocket(openadr.ObjectProgram)}); err != nil {
		t.Fatal(err)
	}
	sub, err := websocket.NewSubscriber(websocket.SubscriberConfig{Dial: vtn.VEN1.NotificationStream, Metrics: m,
		Notify: func(context.Context, openadr.Notification) {}})
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		mustProgram(t, vtn.BL, openadr.Program{Name: fmt.Sprintf("program-%d", i)})
	}
	eventually(t, "five notifications were sent and received", func() bool {
		return m.notifications.Load() == 5 && m.received.Load() == 5
	})
	if m.connected.Load() != 1 || m.opened.Load() != 1 || m.disconnected.Load() != 0 || m.closed.Load() != 0 {
		t.Errorf("connected %d, opened %d, disconnected %d, closed %d", m.connected.Load(), m.opened.Load(), m.disconnected.Load(), m.closed.Load())
	}
	_ = sub.Close()
	eventually(t, "both ends reported the end of the WebSocket", func() bool {
		return m.disconnected.Load() == 1 && m.closed.Load() == 1
	})
}

// What a constructor refuses, and what is used after it was closed, match
// the sentinels for it, in every package.
func TestSentinelsAcrossPackages(t *testing.T) {
	if _, err := client.NewVEN(client.Config{}); !errors.Is(err, openadr.ErrConfiguration) {
		t.Errorf("a client without a URL: %v", err)
	}
	if _, err := client.NewBL(client.Config{BaseURL: "ftp://x"}); !errors.Is(err, openadr.ErrConfiguration) {
		t.Errorf("a client with a URL that is not HTTP: %v", err)
	}
	if _, err := websocket.NewSubscriber(websocket.SubscriberConfig{}); !errors.Is(err, openadr.ErrConfiguration) {
		t.Errorf("a subscriber without Dial: %v", err)
	}
	vtn := start(t, options{websocket: &server.WebSocketConfig{}})
	stream, err := vtn.VEN1.NotificationStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if _, err := stream.Next(); !errors.Is(err, openadr.ErrClosed) {
		t.Errorf("Next on a closed stream: %v", err)
	}
	// An answer the client cannot read is the VTN's fault, and says so.
	broken := newPlainServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"not":"a list"}`)) }))
	lost, err := client.NewVEN(client.Config{BaseURL: broken})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lost.Programs(context.Background(), client.ProgramQuery{}); !errors.Is(err, openadr.ErrProtocol) {
		t.Errorf("an answer that is not a list: %v", err)
	}
	// A VTN that has an operation not: 501, which is also a server error.
	plain := start(t, options{noWebhooks: true})
	_, err = plain.VEN1.Subscriptions(context.Background(), client.SubscriptionQuery{})
	if !errors.Is(err, openadr.ErrNotImplemented) || !errors.Is(err, openadr.ErrServer) || errors.Is(err, openadr.ErrUnavailable) {
		t.Errorf("subscriptions on a VTN that cannot notify: %v", err)
	}
	// Credentials the token service does not know.
	stranger, err := client.NewVEN(client.Config{BaseURL: vtn.URL, HTTPClient: vtn.HTTP, Credentials: &client.Credentials{ClientID: "nobody", ClientSecret: "nothing"}})
	if err != nil {
		t.Fatal(err)
	}
	var tokenErr *client.TokenError
	if _, err := stranger.Programs(context.Background(), client.ProgramQuery{}); !errors.As(err, &tokenErr) || !errors.Is(err, openadr.ErrUnauthorized) {
		t.Errorf("unknown credentials: %v", err)
	}
}

// Metrics must not lag behind what a client has seen: when a client knows
// its WebSocket is open, the VTN has counted it; when a subscriber says it
// is ready, it has reported being connected. Many clients at once, opening,
// reading and closing, and each checks after every step. A notification
// is counted (OnNotification) on the VTN's goroutine of observations,
// which no hand-off waits for: every one a client read is counted once
// that goroutine has caught up.
//
// This is not a matter of taste. A gauge that is read right after the
// event it is to show, by a test or by an alert, and does not show it yet,
// is a gauge that is wrong some of the time.
func TestMetricsAreNotBehind(t *testing.T) {
	ctx := context.Background()
	m := &socketTallies{}
	vtn := start(t, options{websocket: &server.WebSocketConfig{MaxPerClient: 64, Queue: 4096}, metrics: vtnTallies{m}})
	if _, err := vtn.VEN1.CreateSubscription(ctx, openadr.Subscription{ClientName: "ven-1", ObjectOperations: bySocket(openadr.ObjectProgram)}); err != nil {
		t.Fatal(err)
	}
	fail := &failures{t: t}
	const clients = 16
	rounds := rounds(25)
	var (
		wg           sync.WaitGroup
		seenOpen     atomic.Int64 // WebSockets a client has seen open
		seenReceived atomic.Int64 // notifications a client has read
		created      atomic.Int64
	)
	for c := range clients {
		wg.Go(func() {
			for i := range rounds {
				stream, err := vtn.VEN1.NotificationStream(ctx)
				if err != nil {
					fail.add("opening a WebSocket: %v", err)
					return
				}
				// The client knows it is open: so does the VTN.
				if seen, counted := seenOpen.Add(1), m.opened.Load(); counted < seen {
					fail.add("%d WebSockets were seen open by clients, and the VTN had counted %d", seen, counted)
				}
				// Something to be told of, and the reading of it.
				if _, err := vtn.BL.CreateProgram(ctx, openadr.Program{Name: fmt.Sprintf("program-%d-%d", c, i)}); err != nil {
					fail.add("creating a program: %v", err)
				}
				created.Add(1)
				if _, err := stream.Next(); err != nil {
					fail.add("reading a notification: %v", err)
				} else {
					seenReceived.Add(1)
				}
				_ = stream.Close()
			}
		})
	}
	wg.Wait()
	eventually(t, "every notification read by a client counted", func() bool { return m.notifications.Load() >= seenReceived.Load() })
	if m.opened.Load() != int64(clients*rounds) {
		t.Errorf("%d WebSockets were opened, and %d counted", clients*rounds, m.opened.Load())
	}
	// Every one that was opened is reported closed, once the VTN has
	// noticed, and none twice.
	eventually(t, "every WebSocket was reported closed", func() bool { return m.closed.Load() == m.opened.Load() })
	time.Sleep(50 * time.Millisecond)
	if m.closed.Load() != m.opened.Load() {
		t.Errorf("%d opened, %d closed", m.opened.Load(), m.closed.Load())
	}

	// The subscriber's side: ready means reported.
	for range rounds {
		sm := &socketTallies{}
		sub, err := websocket.NewSubscriber(websocket.SubscriberConfig{Dial: vtn.VEN1.NotificationStream, Metrics: sm,
			Notify: func(context.Context, openadr.Notification) {}})
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Ready(ctx); err != nil {
			t.Fatal(err)
		}
		if sm.connected.Load() != 1 {
			t.Fatalf("a subscriber was ready and had reported %d connections", sm.connected.Load())
		}
		_ = sub.Close()
		if sm.disconnected.Load() != 1 {
			t.Fatalf("a subscriber was closed and had reported %d disconnections", sm.disconnected.Load())
		}
	}
}
