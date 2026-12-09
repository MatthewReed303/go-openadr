// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/internal/guard"
	imqtt "github.com/otfabric/go-openadr/internal/mqtt"
	"github.com/otfabric/go-openadr/internal/mqtttest"
)

const boundBroker = "mqtt://broker.test:1883"

// fakeDial replaces dialBroker for the test. With hold, a connection
// attempt ignores its context, as the application's Broker.TLS callbacks
// may, until the returned release is called; without, it ends with its
// context. in counts the attempts in progress.
func fakeDial(t *testing.T, hold bool) (in *atomic.Int32, release func()) {
	t.Helper()
	in = new(atomic.Int32)
	gate := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	saved := dialBroker
	dialBroker = func(ctx context.Context, _ string, _ imqtt.Options) (*imqtt.Conn, error) {
		in.Add(1)
		defer in.Add(-1)
		if hold {
			<-gate
			return nil, errors.New("released")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	t.Cleanup(func() { dialBroker = saved })
	return in, release
}

// gated returns a callback that blocks until the returned release is
// called.
func gated() (block func(), release func()) {
	gate := make(chan struct{})
	var once sync.Once
	return func() { <-gate }, func() { once.Do(func() { close(gate) }) }
}

// Close with a context that never ends waits for a Metrics callback that
// does not return only as long as its own bound: it returns an error that
// matches context.DeadlineExceeded, and counts the callback abandoned.
func TestPublisherCloseWithoutDeadlineIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, releaseDial := fakeDial(t, false)
		defer releaseDial()
		p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: boundBroker}})
		if err != nil {
			t.Fatal(err)
		}
		block, release := gated()
		defer release()
		p.obs.post("Metrics.OnConnected", block)
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- p.Close(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close(context.Background()) = %v, want an error that matches context.DeadlineExceeded", err)
			}
			if st := p.Stats(); st.AbandonedCallbacks != 1 {
				t.Errorf("AbandonedCallbacks = %d, want 1", st.AbandonedCallbacks)
			}
		default:
			t.Errorf("Close(context.Background()) has not returned 1h (fake time) after it began, while a Metrics callback blocks")
			release()
			t.Log(<-done)
			return
		}
		release()
		synctest.Wait()
	})
}

// Close called from a Metrics callback returns at once, and the wait it
// leaves to run by itself is bounded too: a later callback that does not
// return is abandoned within the bound, and counted.
func TestPublisherCloseFromACallbackIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, releaseDial := fakeDial(t, false)
		defer releaseDial()
		p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: boundBroker}})
		if err != nil {
			t.Fatal(err)
		}
		closed := make(chan error, 1)
		p.obs.post("Metrics.OnConnected", func() { closed <- p.Close(context.Background()) })
		block, release := gated()
		defer release()
		p.obs.post("Metrics.OnPublished", block)
		synctest.Wait()
		if err := <-closed; err != nil {
			t.Errorf("Close from a callback = %v, want nil", err)
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		if st := p.Stats(); st.AbandonedCallbacks != 1 {
			t.Errorf("1h (fake time) after a Close from a callback, while a later callback blocks: AbandonedCallbacks = %d, want 1 (the wait has no bound)", st.AbandonedCallbacks)
		}
		release()
		synctest.Wait()
	})
}

// A connection attempt that does not end with its context (the
// application's Broker.TLS callbacks run in it) is given up at its bound
// and counted; no other is made while it runs, and Close, with a context
// that never ends, returns within its own bound.
func TestPublisherDialIsAbandonedAtItsBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, releaseDial := fakeDial(t, true)
		defer releaseDial()
		p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: boundBroker}})
		if err != nil {
			t.Fatal(err)
		}
		p.Publish("bound/topic", []byte(eventNotification))
		time.Sleep(time.Hour)
		synctest.Wait()
		if n := in.Load(); n != 1 {
			t.Errorf("%d connection attempts in progress, want 1", n)
		}
		if st := p.Stats(); st.AbandonedDials != 1 || st.AbandonedDialsTotal != 1 {
			t.Errorf("AbandonedDials %d, AbandonedDialsTotal %d, want 1 and 1", st.AbandonedDials, st.AbandonedDialsTotal)
		}
		done := make(chan error, 1)
		go func() { done <- p.Close(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close(context.Background()) = %v, want an error that matches context.DeadlineExceeded", err)
			}
			if st := p.Stats(); st.Discarded != 1 {
				t.Errorf("Discarded = %d, want 1", st.Discarded)
			}
		default:
			t.Errorf("Close(context.Background()) has not returned 1h (fake time) after it began, while a connection attempt blocks")
			releaseDial()
			t.Log(<-done)
			return
		}
		releaseDial()
		synctest.Wait()
		if st := p.Stats(); st.AbandonedDials != 0 || st.AbandonedDialsTotal != 1 {
			t.Errorf("after the attempt returned: AbandonedDials %d, AbandonedDialsTotal %d, want 0 and 1", st.AbandonedDials, st.AbandonedDialsTotal)
		}
	})
}

// A Close with a short deadline returns when its context ends, while a
// connection attempt blocks: the Publisher's goroutine does not wait for
// the attempt.
func TestPublisherCloseWhileDialBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, releaseDial := fakeDial(t, true)
		defer releaseDial()
		p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: boundBroker}})
		if err != nil {
			t.Fatal(err)
		}
		p.Publish("bound/topic", []byte(eventNotification))
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- p.Close(ctx) }()
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Close = %v, want context.DeadlineExceeded", err)
			}
		default:
			t.Errorf("Close(ctx with a 200ms deadline) has not returned 1s later, while a connection attempt blocks")
			releaseDial()
			t.Log(<-done)
			return
		}
		releaseDial()
		synctest.Wait()
	})
}

// A callback that Close stopped waiting for stays counted once it has
// returned: AbandonedCallbacksTotal never decreases.
func TestPublisherAbandonedCallbacksHaveATotal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, releaseDial := fakeDial(t, false)
		defer releaseDial()
		p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: boundBroker}})
		if err != nil {
			t.Fatal(err)
		}
		block, release := gated()
		defer release()
		p.obs.post("Metrics.OnConnected", block)
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = p.Close(ctx)
		cancel()
		during := p.Stats()
		release()
		synctest.Wait()
		after := p.Stats()
		if during.AbandonedCallbacks != 1 || after.AbandonedCallbacks != 0 || during.AbandonedCallbacksTotal != 1 || after.AbandonedCallbacksTotal != 1 {
			t.Errorf("AbandonedCallbacks %d/%d, AbandonedCallbacksTotal %d/%d while it ran/after it returned, want 1/0 and 1/1",
				during.AbandonedCallbacks, after.AbandonedCallbacks, during.AbandonedCallbacksTotal, after.AbandonedCallbacksTotal)
		}
	})
}

// blockedSubscriber returns a Subscriber whose Notify blocks until the
// returned release is called, and which has been handed one notification.
func blockedSubscriber(t *testing.T) (*Subscriber, func()) {
	t.Helper()
	block, release := gated()
	entered := make(chan struct{})
	s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: boundBroker}, Topics: []string{"bound/#"},
		Notify: func(context.Context, string, openadr.Notification) { close(entered); block() }})
	if err != nil {
		t.Fatal(err)
	}
	s.receive("bound/topic", openadr.Notification{})
	<-entered
	return s, release
}

// Shutdown with a context that never ends waits for a Notify that does not
// return only as long as its own bound: it returns an error that matches
// context.DeadlineExceeded, and counts the Notify abandoned.
func TestSubscriberShutdownWithoutDeadlineIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, releaseDial := fakeDial(t, false)
		defer releaseDial()
		s, release := blockedSubscriber(t)
		defer release()
		done := make(chan error, 1)
		go func() { done <- s.Shutdown(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Shutdown(context.Background()) = %v, want an error that matches context.DeadlineExceeded", err)
			}
			if st := s.Stats(); st.AbandonedCallbacks != 1 {
				t.Errorf("AbandonedCallbacks = %d, want 1", st.AbandonedCallbacks)
			}
		default:
			t.Errorf("Shutdown(context.Background()) has not returned 1h (fake time) after it began, while Notify blocks")
			release()
			t.Log(<-done)
			return
		}
		release()
		synctest.Wait()
	})
}

// A Notify that Shutdown stopped waiting for stays counted once it has
// returned: AbandonedCallbacksTotal never decreases.
func TestSubscriberAbandonedCallbacksHaveATotal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, releaseDial := fakeDial(t, false)
		defer releaseDial()
		s, release := blockedSubscriber(t)
		defer release()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = s.Shutdown(ctx)
		cancel()
		during := s.Stats()
		release()
		synctest.Wait()
		after := s.Stats()
		if during.AbandonedCallbacks != 1 || after.AbandonedCallbacks != 0 || during.AbandonedCallbacksTotal != 1 || after.AbandonedCallbacksTotal != 1 {
			t.Errorf("AbandonedCallbacks %d/%d, AbandonedCallbacksTotal %d/%d while it ran/after it returned, want 1/0 and 1/1",
				during.AbandonedCallbacks, after.AbandonedCallbacks, during.AbandonedCallbacksTotal, after.AbandonedCallbacksTotal)
		}
	})
}

// Shutdown with a context that never ends does not wait for a connection
// attempt that ignores its context: the attempt is given up and counted.
func TestSubscriberShutdownWhileDialBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		in, releaseDial := fakeDial(t, true)
		defer releaseDial()
		s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: boundBroker}, Topics: []string{"bound/#"},
			Notify: func(context.Context, string, openadr.Notification) {}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if in.Load() != 1 {
			t.Fatalf("%d connection attempts in progress, want 1", in.Load())
		}
		done := make(chan error, 1)
		go func() { done <- s.Shutdown(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Shutdown(context.Background()) = %v, want nil", err)
			}
			if st := s.Stats(); st.AbandonedDials != 1 || st.AbandonedDialsTotal != 1 {
				t.Errorf("AbandonedDials %d, AbandonedDialsTotal %d, want 1 and 1", st.AbandonedDials, st.AbandonedDialsTotal)
			}
		default:
			t.Errorf("Shutdown(context.Background()) has not returned 1h (fake time) after it began, while a connection attempt blocks")
			releaseDial()
			t.Log(<-done)
			return
		}
		releaseDial()
		synctest.Wait()
	})
}

// connectingDial replaces dialBroker for the test: an attempt connects to
// broker, hands the connection to conns, and returns it when its context
// ends or, with hold, only when the returned release is called.
func connectingDial(t *testing.T, broker string, hold bool) (conns chan *imqtt.Conn, release func()) {
	t.Helper()
	conns = make(chan *imqtt.Conn, 1)
	gate := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	saved := dialBroker
	dialBroker = func(ctx context.Context, _ string, o imqtt.Options) (*imqtt.Conn, error) {
		c, err := imqtt.Dial(context.Background(), broker, o)
		if err != nil {
			return nil, err
		}
		conns <- c
		if hold {
			<-gate
		} else {
			<-ctx.Done()
		}
		return c, nil
	}
	t.Cleanup(func() { release(); dialBroker = saved })
	return conns, release
}

// returnAtTheBound makes a connection attempt return as it is given up.
func returnAtTheBound(t *testing.T) {
	t.Helper()
	saved := atDialBound
	atDialBound = func(done chan dialResult) { r := <-done; done <- r }
	t.Cleanup(func() { atDialBound = saved })
}

// A connection attempt that returns as its bound passes is not given up:
// its result is the dial's.
func TestDialReturnsAtItsBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fakeDial(t, false)
		returnAtTheBound(t)
		var d dialer
		if _, err := d.dial(nil, boundBroker, imqtt.Options{}, nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("dial = %v, want the attempt's own error", err)
		}
		if d.abandoned.Load() != 0 || d.total.Load() != 0 {
			t.Errorf("abandoned %d, total %d; want none", d.abandoned.Load(), d.total.Load())
		}
	})
}

// A connection that an attempt makes as the Publisher or Subscriber stops
// is closed, and the dial says it stopped.
func TestDialClosesTheConnectionOfAStoppedAttempt(t *testing.T) {
	broker, err := mqtttest.Start(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	conns, _ := connectingDial(t, broker.URL(), false)
	returnAtTheBound(t)
	var d dialer
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := d.dial(stop, broker.URL(), imqtt.Options{ClientID: "stopped"}, nil)
		done <- err
	}()
	c := <-conns
	close(stop)
	if err := <-done; !errors.Is(err, errStopped) {
		t.Errorf("dial = %v, want errStopped", err)
	}
	<-c.Done()
	if d.abandoned.Load() != 0 || d.total.Load() != 0 {
		t.Errorf("abandoned %d, total %d; want none", d.abandoned.Load(), d.total.Load())
	}
}

// A connection that an attempt given up on makes when it returns is
// closed.
func TestDialClosesTheConnectionOfAnAbandonedAttempt(t *testing.T) {
	broker, err := mqtttest.Start(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	conns, release := connectingDial(t, broker.URL(), true)
	var d dialer
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := d.dial(stop, broker.URL(), imqtt.Options{ClientID: "abandoned"}, nil)
		done <- err
	}()
	c := <-conns
	close(stop)
	if err := <-done; !errors.Is(err, errStopped) {
		t.Errorf("dial = %v, want errStopped", err)
	}
	if d.abandoned.Load() != 1 || d.total.Load() != 1 {
		t.Errorf("abandoned %d, total %d while the attempt runs; want 1, 1", d.abandoned.Load(), d.total.Load())
	}
	release()
	<-c.Done()
}

// A Broker.TLS callback that panics fails the attempt, with the panic.
func TestDialOfATLSCallbackThatPanics(t *testing.T) {
	saved := dialBroker
	dialBroker = func(context.Context, string, imqtt.Options) (*imqtt.Conn, error) { panic("tls") }
	defer func() { dialBroker = saved }()
	var d dialer
	_, err := d.dial(nil, boundBroker, imqtt.Options{}, nil)
	var fail *guard.Failure
	if !errors.As(err, &fail) || fail.Value() != "tls" {
		t.Errorf("dial = %v, want the panic of the callback", err)
	}
}
