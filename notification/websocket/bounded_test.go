// SPDX-License-Identifier: MIT

package websocket

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
)

// Shutdown with a context that never ends waits for a Dial that ignores
// its context only as long as its own bound, and returns an error that
// matches context.DeadlineExceeded.
func TestShutdownWithoutDeadlineIsBoundedWhileDialBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		s, err := NewSubscriber(SubscriberConfig{
			Dial: func(context.Context) (*client.NotificationStream, error) {
				<-release
				return nil, errors.New("released")
			},
			Notify: func(context.Context, openadr.Notification) {}})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		done := make(chan error, 1)
		go func() { done <- s.Shutdown(context.Background()) }()
		time.Sleep(time.Hour)
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("Shutdown(context.Background()) = %v, want an error that matches context.DeadlineExceeded", err)
			}
		default:
			t.Errorf("Shutdown(context.Background()) has not returned 1h (fake time) after it began, while Dial blocks")
			close(release)
			t.Log(<-done)
			return
		}
		close(release)
		synctest.Wait()
	})
}

// blockedNotify returns a Subscriber whose Notify blocks until the
// returned release is called, and which has been handed one notification.
func blockedNotify(t *testing.T) (*Subscriber, func()) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	entered := make(chan struct{})
	s, err := NewSubscriber(SubscriberConfig{
		Dial: func(ctx context.Context) (*client.NotificationStream, error) { <-ctx.Done(); return nil, ctx.Err() },
		Notify: func(context.Context, openadr.Notification) {
			close(entered)
			<-gate
		}})
	if err != nil {
		t.Fatal(err)
	}
	s.receive(openadr.Notification{})
	<-entered
	return s, release
}

// Shutdown with a context that never ends waits for a Notify that does not
// return only as long as its own bound: it returns an error that matches
// context.DeadlineExceeded, and counts the Notify abandoned.
func TestShutdownWithoutDeadlineIsBoundedWhileNotifyBlocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, release := blockedNotify(t)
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
func TestAbandonedCallbacksHaveATotal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, release := blockedNotify(t)
		defer release()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := s.Shutdown(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Shutdown = %v, want context.DeadlineExceeded", err)
		}
		during := s.Stats()
		release()
		synctest.Wait()
		after := s.Stats()
		if during.AbandonedCallbacks != 1 || after.AbandonedCallbacks != 0 {
			t.Errorf("AbandonedCallbacks = %d while Notify ran and %d after it returned, want 1 and 0", during.AbandonedCallbacks, after.AbandonedCallbacks)
		}
		if during.AbandonedCallbacksTotal != 1 || after.AbandonedCallbacksTotal != 1 {
			t.Errorf("AbandonedCallbacksTotal = %d while Notify ran and %d after it returned, want 1 and 1", during.AbandonedCallbacksTotal, after.AbandonedCallbacksTotal)
		}
	})
}
