// SPDX-License-Identifier: MIT

package lane_test

import (
	"context"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/guard/guardtest"
	"github.com/otfabric/go-openadr/internal/lane"
	"github.com/otfabric/go-openadr/internal/leakcheck"
)

func TestMain(m *testing.M) { leakcheck.Main(m) }

func flush(t *testing.T, l *lane.Lane) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := l.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// Calls run one at a time, in the order they were posted, and the lane's
// goroutine ends when nothing is left.
func TestOrderAndIdle(t *testing.T) {
	l := lane.New(16, guard.Logger{})
	var mu sync.Mutex
	var got []int
	for i := range 10 {
		if !l.Post("n", func() { mu.Lock(); got = append(got, i); mu.Unlock() }) {
			t.Fatalf("post %d refused", i)
		}
	}
	flush(t, l)
	mu.Lock()
	if !slices.Equal(got, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) {
		t.Errorf("calls ran as %v", got)
	}
	mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for l.Running() && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if l.Running() {
		t.Error("the goroutine did not end when the lane was idle")
	}
	if err := l.Flush(context.Background()); err != nil {
		t.Errorf("Flush of an idle lane: %v", err)
	}
}

// C5: while a call blocks, optional calls past max are dropped and
// counted; required calls are queued all the same. The poster never waits.
func TestBoundAndRequiredCalls(t *testing.T) {
	l := lane.New(2, guard.Logger{})
	entered, release := make(chan struct{}), make(chan struct{})
	l.Post("block", func() { close(entered); <-release })
	<-entered
	ran := 0
	var mu sync.Mutex
	count := func() { mu.Lock(); ran++; mu.Unlock() }
	for range 5 {
		l.Post("optional", count)
	}
	for range 3 {
		if !l.Must("required", count) {
			t.Fatal("a required call was refused")
		}
	}
	if s := l.Stats(); s.Dropped != 3 {
		t.Errorf("dropped %d, want 3", s.Dropped)
	}
	close(release)
	flush(t, l)
	if ran != 5 {
		t.Errorf("%d calls ran, want 2 optional and 3 required", ran)
	}
}

// C10: a call that panics or calls runtime.Goexit costs that call; it is
// reported through the Logger and the calls after it run.
func TestCallsThatDoNotReturn(t *testing.T) {
	h := guardtest.NewHandler()
	l := lane.New(8, guard.NewLogger(h.Logger(), "test"))
	after := make(chan struct{}, 2)
	l.Post("Metrics.OnPanic", guardtest.Stop)
	l.Post("after", func() { after <- struct{}{} })
	l.Post("Metrics.OnGoexit", runtime.Goexit)
	l.Post("after", func() { after <- struct{}{} })
	for range 2 {
		select {
		case <-after:
		case <-time.After(10 * time.Second):
			t.Fatal("a call after one that did not return did not run")
		}
	}
	flush(t, l)
	var names []string
	for _, e := range h.Entries() {
		names = append(names, e.Attrs["callback"])
	}
	if !slices.Contains(names, "Metrics.OnPanic") || !slices.Contains(names, "Metrics.OnGoexit") {
		t.Errorf("reported: %v", names)
	}
}

// A Goexit as the last call ends the lane's goroutine, and the next post
// starts another.
func TestGoexitLastCall(t *testing.T) {
	l := lane.New(8, guard.Logger{})
	l.Post("Goexit", runtime.Goexit)
	flush(t, l)
	ran := make(chan struct{})
	l.Post("after", func() { close(ran) })
	select {
	case <-ran:
	case <-time.After(10 * time.Second):
		t.Fatal("no call after a Goexit")
	}
}

// A report of a failure that itself does not return normally is not
// reported again.
func TestReportThatFails(t *testing.T) {
	h := guardtest.NewHandler()
	h.FailWhen(func(guardtest.Entry) bool { return true })
	l := lane.New(8, guard.NewLogger(h.Logger(), "test"))
	l.Post("Metrics.OnPanic", guardtest.Stop)
	flush(t, l)
	time.Sleep(10 * time.Millisecond)
	flush(t, l)
}

// C11: Close drains what is queued; when its context ends first, what is
// queued is discarded and counted, the running call is abandoned and
// counted until it returns, and nothing more runs.
func TestClose(t *testing.T) {
	l := lane.New(8, guard.Logger{})
	ran := make(chan struct{}, 4)
	for range 3 {
		l.Post("n", func() { ran <- struct{}{} })
	}
	if err := l.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(ran) != 3 {
		t.Errorf("%d calls ran before Close returned", len(ran))
	}
	if l.Post("late", func() {}) || l.Must("late", func() {}) {
		t.Error("a call was taken after Close")
	}
	if err := l.Close(context.Background()); err != nil {
		t.Errorf("second Close: %v", err)
	}

	l = lane.New(8, guard.Logger{})
	entered, release := make(chan struct{}), make(chan struct{})
	l.Post("block", func() { close(entered); <-release })
	<-entered
	extra := false
	required := make(chan struct{})
	l.Post("queued", func() { extra = true })
	l.Must("queued", func() { close(required) })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := l.Close(ctx); err != context.DeadlineExceeded {
		t.Fatalf("Close with a blocked call: %v", err)
	}
	if s := l.Stats(); s.Discarded != 1 || s.Abandoned != 1 {
		t.Errorf("stats %+v, want the optional call discarded and 1 abandoned", s)
	}
	close(release)
	select {
	case <-required:
	case <-time.After(10 * time.Second):
		t.Fatal("a required call was not made after Close ran out of time")
	}
	deadline := time.Now().Add(5 * time.Second)
	for l.Running() && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if l.Running() || extra {
		t.Errorf("running %v, the discarded call ran %v", l.Running(), extra)
	}
	if s := l.Stats(); s.Abandoned != 0 {
		t.Errorf("abandoned %d after the call returned", s.Abandoned)
	}
}

// C4: Close and Flush from a call of the lane do not wait for themselves.
func TestCloseAndFlushFromACall(t *testing.T) {
	l := lane.New(8, guard.Logger{})
	done := make(chan error, 2)
	l.Post("flush", func() { done <- l.Flush(context.Background()) })
	l.Post("close", func() { done <- l.Close(context.Background()) })
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("from a call: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Flush or Close from a call waited for itself")
		}
	}
}

// Flush whose context ends returns its error, and a Flush waits only for
// what was posted before it.
func TestFlushContext(t *testing.T) {
	l := lane.New(8, guard.Logger{})
	entered, release := make(chan struct{}), make(chan struct{})
	l.Post("block", func() { close(entered); <-release })
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := l.Flush(ctx); err != context.DeadlineExceeded {
		t.Errorf("Flush: %v", err)
	}
	close(release)
	flush(t, l)
}

func TestOwn(t *testing.T) {
	l := lane.New(4, guard.Logger{})
	if l.Own() {
		t.Error("Own on the test's goroutine")
	}
	got := make(chan bool, 1)
	l.Post("own", func() { got <- l.Own() })
	if !<-got {
		t.Error("Own in a call of the lane: false")
	}
	if err := l.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// A call posted while the lane's goroutine is past half of what was
// queued moves what still waits to the front of the queue: the calls run
// in the order they were posted all the same.
func TestPostPastHalfTheQueue(t *testing.T) {
	l := lane.New(16, guard.Logger{})
	var mu sync.Mutex
	var got []int
	add := func(i int) { mu.Lock(); got = append(got, i); mu.Unlock() }
	entered, release := make(chan struct{}), make(chan struct{})
	for i := range 8 {
		if !l.Post("n", func() {
			if i == 5 {
				close(entered)
				<-release
			}
			add(i)
		}) {
			t.Fatalf("post %d refused", i)
		}
	}
	<-entered // six of eight taken
	if !l.Post("n", func() { add(8) }) {
		t.Fatal("post 8 refused")
	}
	close(release)
	flush(t, l)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(got, []int{0, 1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Errorf("calls ran as %v", got)
	}
}
