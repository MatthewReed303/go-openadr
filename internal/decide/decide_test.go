// SPDX-License-Identifier: MIT

package decide

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-openadr/internal/guard"
)

func TestNewAdmissionClamps(t *testing.T) {
	for _, tc := range []struct{ most, share, wantMost, wantShare int }{
		{0, 0, 2, 1},
		{1, 5, 2, 1},
		{8, 8, 8, 7},
		{8, 0, 8, 1},
		{512, 64, 512, 64},
	} {
		a := NewAdmission(tc.most, tc.share)
		if a.most != tc.wantMost || a.share != tc.wantShare {
			t.Errorf("NewAdmission(%d, %d) = %d, %d, want %d, %d", tc.most, tc.share, a.most, a.share, tc.wantMost, tc.wantShare)
		}
	}
}

func TestSource(t *testing.T) {
	for in, want := range map[string]string{"192.0.2.1:1234": "192.0.2.1", "[2001:db8::1]:80": "2001:db8::1", "pipe": "pipe", "": ""} {
		if got := Source(in); got != want {
			t.Errorf("Source(%q) = %q, want %q", in, got, want)
		}
	}
}

// Each outcome of a call, and the counts it leaves.
func TestCallOutcomes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHook("Hook", 4, 2)
		if v, fail, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { return 7 }); v != 7 || fail != nil || out != Returned {
			t.Errorf("returned: %d %v %v", v, fail, out)
		}
		if _, fail, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { panic("p") }); fail == nil || out != Failed {
			t.Errorf("panic: %v %v", fail, out)
		}
		if _, fail, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { runtime.Goexit(); return 0 }); fail == nil || fail.Value() != guard.Goexit || out != Failed {
			t.Errorf("Goexit: %v %v", fail, out)
		}
		ended, cancel := context.WithCancel(context.Background())
		cancel()
		if _, _, out := Call(ended, h, time.Second, "a", func(context.Context) int { return 1 }); out != Ended {
			t.Errorf("ended before: %v", out)
		}
		if st := h.Stats(); st != (Stats{NotCalled: 1}) {
			t.Errorf("Stats = %+v", st)
		}

		release := make(chan struct{})
		if _, _, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { <-release; return 1 }); out != TimedOut {
			t.Errorf("timed out: %v", out)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() { time.Sleep(100 * time.Millisecond); cancel() }()
		if _, _, out := Call(ctx, h, time.Second, "b", func(context.Context) int { <-release; return 1 }); out != Ended {
			t.Errorf("ended while it ran: %v", out)
		}
		if st := h.Stats(); st != (Stats{Running: 2, Abandoned: 2, AbandonedTotal: 2, NotCalled: 1}) {
			t.Errorf("Stats while two run = %+v", st)
		}
		close(release)
		synctest.Wait()
		if st := h.Stats(); st != (Stats{AbandonedTotal: 2, Late: 2, NotCalled: 1}) {
			t.Errorf("Stats after they returned = %+v", st)
		}
	})
}

// A call that finds no slot waits for one within its bound: it is made when
// one frees in time, and not made otherwise. One source has at most its
// share of the slots; another source still has a slot.
func TestCallWaitsForASlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHook("Hook", 3, 2)
		release := make(chan struct{})
		for range 2 {
			if _, _, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { <-release; return 0 }); out != TimedOut {
				t.Fatalf("out = %v", out)
			}
		}
		if _, _, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { return 0 }); out != NotCalled {
			t.Errorf("past the share of a source: %v", out)
		}
		if v, _, out := Call(context.Background(), h, time.Second, "b", func(context.Context) int { return 2 }); out != Returned || v != 2 {
			t.Errorf("another source: %d %v", v, out)
		}
		done := make(chan Outcome, 1)
		go func() {
			_, _, out := Call(context.Background(), h, time.Second, "a", func(context.Context) int { return 3 })
			done <- out
		}()
		synctest.Wait()
		close(release)
		if out := <-done; out != Returned {
			t.Errorf("a call that waited for a slot that freed: %v", out)
		}
		synctest.Wait()
		if st := h.Stats(); st != (Stats{AbandonedTotal: 2, Late: 2, NotCalled: 1}) {
			t.Errorf("Stats = %+v", st)
		}
	})
}

// A hook's context ends with the bound, and its error says so.
func TestCallContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := NewHook("Hook", 2, 1)
		_, _, out := Call(context.Background(), h, time.Second, "a", func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(time.Millisecond)
			return ctx.Err()
		})
		if out != TimedOut {
			t.Errorf("out = %v", out)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if st := h.Stats(); st.Late != 1 || st.Running != 0 {
			t.Errorf("Stats = %+v", st)
		}
		err, _, out := Call(context.Background(), h, time.Second, "a", func(ctx context.Context) error { return errors.New("no") })
		if out != Returned || err == nil {
			t.Errorf("an error is an answer: %v %v", err, out)
		}
	})
}

// A call that returns as its bound passes is not abandoned: its answer is
// the caller's.
func TestCallReturnsAtTheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		saved := atBound
		atBound = func(done <-chan struct{}) { <-done }
		defer func() { atBound = saved }()
		h := NewHook("Hook", 2, 1)
		v, fail, out := Call(context.Background(), h, time.Second, "a", func(ctx context.Context) int {
			<-ctx.Done()
			return 5
		})
		if v != 5 || fail != nil || out != Returned {
			t.Errorf("Call = %d %v %v, want 5 returned", v, fail, out)
		}
		if st := h.Stats(); st != (Stats{}) {
			t.Errorf("Stats = %+v", st)
		}
	})
}
