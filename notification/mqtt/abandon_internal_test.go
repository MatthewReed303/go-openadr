// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/internal/guard"
)

// waitingIn reports whether a goroutine is blocked in a select in fn.
func waitingIn(fn string) bool {
	buf := make([]byte, 1<<20)
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, "[select") && strings.Contains(g, fn) {
			return true
		}
	}
	return false
}

// A Close whose context has ended waits for run while run is in the
// library's code, and returns as soon as run enters a callback.
func TestPublisherWaitEndsWhenACallbackBegins(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	run, stopRun := context.WithCancel(context.Background())
	defer stopRun()
	p := &Publisher{stop: make(chan struct{}), done: make(chan struct{}), calls: &guard.Calls{},
		running: &runContext{ctx: run, cancel: stopRun}}
	cancel()
	returned := make(chan error, 1)
	go func() { returned <- p.wait(ctx) }()
	for deadline := time.Now().Add(10 * time.Second); !waitingIn("mqtt.(*Publisher).wait"); runtime.Gosched() {
		if time.Now().After(deadline) {
			t.Fatal("wait did not wait for run")
		}
	}
	select {
	case err := <-returned:
		t.Fatalf("wait returned %v while run was in the library's code", err)
	default:
	}
	leave := p.calls.Enter()
	defer leave()
	select {
	case err := <-returned:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("wait: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return when run entered a callback")
	}
	select {
	case <-p.stop:
	default:
		t.Fatal("wait did not stop run")
	}
}
