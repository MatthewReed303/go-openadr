// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/auth"
	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/guard/guardtest"
	"github.com/otfabric/go-openadr/server/storage"
)

// The errors of a write the VTN could not do in time say why, and are
// openadr.ErrUnavailable.
func TestUnavailableErrors(t *testing.T) {
	for err, want := range map[error]string{
		errUncertain:          "server: the store did not answer in time; the write may still take effect",
		errReservationTimeout: "server: another write of the same object did not end in time",
		errReservationBusy:    "server: too many writes of the same object are waiting",
	} {
		if got := err.Error(); got != want {
			t.Errorf("Error() = %q, want %q", got, want)
		}
		if !errors.Is(err, openadr.ErrUnavailable) {
			t.Errorf("%v is not openadr.ErrUnavailable", err)
		}
	}
}

// commitServer is a Server with what commit uses.
func commitServer(h *guardtest.Handler) *Server {
	return &Server{storeTimeout: time.Minute, logger: guard.NewLogger(h.Logger(), "server")}
}

// A store call that ends its goroutine with runtime.Goexit in time is
// returned as a Failure, for the request to end its own the same way; the
// reservations are released.
func TestCommitOfAStoreThatGoexits(t *testing.T) {
	s := commitServer(guardtest.NewHandler())
	released := false
	abandoned, fail, err := s.commit(context.Background(), "o", func() { released = true },
		func(context.Context) error { runtime.Goexit(); return nil },
		func(error) { t.Error("later was called for a write that was not given up on") })
	if abandoned || err != nil || fail == nil || fail.Value() != any(guard.Goexit) || !released {
		t.Errorf("abandoned %v, fail %v, err %v, released %v; want the Goexit as a Failure, released", abandoned, fail, err, released)
	}
}

// A store call that does not return normally after its write was given
// up on is reported, and later is told so, once the reservations are
// released.
func TestCommitOfAStoreThatFailsAfterItWasGivenUp(t *testing.T) {
	for _, mode := range []string{"panic", "goexit"} {
		t.Run(mode, func(t *testing.T) {
			h := guardtest.NewHandler()
			s := commitServer(h)
			// The write's time has run out before its store call returns.
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			proceed, released := make(chan struct{}), make(chan struct{})
			later := make(chan error, 1)
			abandoned, fail, err := s.commit(ctx, "o", func() { close(released) }, func(context.Context) error {
				<-proceed
				if mode == "panic" {
					panic("stopped by test")
				}
				runtime.Goexit()
				return nil
			}, func(err error) { later <- err })
			if !abandoned || fail != nil || err != errUncertain || s.stats.uncertain.Load() != 1 {
				t.Fatalf("abandoned %v, fail %v, err %v, uncertain %d; want the write given up on", abandoned, fail, err, s.stats.uncertain.Load())
			}
			close(proceed)
			var f *guard.Failure
			select {
			case err := <-later:
				if !errors.As(err, &f) {
					t.Fatalf("later got %v, want a Failure", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("later was not called")
			}
			select {
			case <-released:
			default:
				t.Error("the reservations were not released before later")
			}
			reported := false
			for _, e := range h.Entries() {
				reported = reported || e.Level == slog.LevelError && e.Attrs["callback"] == "Store"
			}
			if !reported {
				t.Errorf("the store call that ended %s was not reported: %v", mode, h.Entries())
			}
		})
	}
}

// A store call that returns as its write's time runs out is not given up
// on: the write has what it returned. With one P, the call's goroutine
// runs to its end after it ended the context, before commit sees that.
func TestCommitOfAStoreThatReturnsAsItsTimeRunsOut(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	s := commitServer(guardtest.NewHandler())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stored := errors.New("stored, late")
	released := false
	abandoned, fail, err := s.commit(ctx, "o", func() { released = true },
		func(context.Context) error { cancel(); return stored },
		func(error) { t.Error("later was called for a write that was not given up on") })
	if abandoned || fail != nil || err != stored || !released || s.stats.uncertain.Load() != 0 {
		t.Errorf("abandoned %v, fail %v, err %v, released %v; want what the store returned", abandoned, fail, err, released)
	}
}

// raise ends the goroutine it runs on as the call that commit made ended
// its own: runtime.Goexit, or a panic with the same value.
func TestRaise(t *testing.T) {
	for _, value := range []any{guard.Goexit, "stopped by test"} {
		ended := make(chan any, 1)
		go func() {
			returned := false
			defer func() {
				if returned {
					ended <- "returned"
					return
				}
				ended <- recover()
			}()
			raise(guard.NewFailure("Store", value))
			returned = true
		}()
		got := <-ended
		want := value
		if value == any(guard.Goexit) {
			want = nil // recover returns nil while runtime.Goexit unwinds
		}
		if got != want {
			t.Errorf("raise(%v): the goroutine ended with %v, want %v", value, got, want)
		}
	}
}

// noTokens validates no token.
var noTokens = auth.ValidatorFunc(func(context.Context, string) (auth.Identity, error) {
	return auth.Identity{}, errors.New("no token is valid")
})

// Shutdown counts a callback of its observation lane that it left running
// when its context ended.
func TestShutdownCountsAnObservationLeftRunning(t *testing.T) {
	s, err := New(Config{Store: storage.NewMemory(), Validator: noTokens, TokenURL: "https://idp.example/token"})
	if err != nil {
		t.Fatal(err)
	}
	entered, block := make(chan struct{}), make(chan struct{})
	defer close(block)
	s.observations.Post("test", func() { close(entered); <-block })
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Shutdown = %v, want context.Canceled", err)
	}
	if st := s.Stats(); st.ShutdownAbandoned < 1 || s.observations.Stats().Abandoned != 1 {
		t.Errorf("ShutdownAbandoned %d, observations abandoned %d; want the running one counted", st.ShutdownAbandoned, s.observations.Stats().Abandoned)
	}
}
