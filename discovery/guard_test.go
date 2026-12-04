// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/otfabric/go-openadr/internal/guard/guardtest"
)

// unsendable is a socket on which nothing can be sent.
type unsendable struct{ net.PacketConn }

func (unsendable) WriteTo([]byte, net.Addr) (int, error) { return 0, errors.New("the link is down") }

// downHost is a host whose link takes nothing.
type downHost struct{ fakeHost }

func (h downHost) member(l link) (net.PacketConn, error) {
	c, err := h.fakeHost.member(l)
	return unsendable{c}, err
}

// A handler of the Logger that does not return normally loses its entry,
// which is reported, and the Advertiser goes on.
func TestLoggerThatDoesNotReturnNormally(t *testing.T) {
	n := newFakeNet("10.0.0.1")
	h := guardtest.NewHandler()
	h.FailWhen(func(e guardtest.Entry) bool { return !strings.HasSuffix(e.Message, guardtest.Message) })
	ad := advertise(t, downHost{n.host(0).(fakeHost)}, Advertisement{Instance: "Gate", Host: "gate", Port: 8443, Logger: h.Logger()})
	h.WaitFailures(t, "Logger", 1)
	if entries := h.Entries(); !strings.Contains(entries[0].Message, "cannot send") {
		t.Errorf("the lost entry: %+v", entries[0])
	}
	if err := ad.Close(); err != nil {
		t.Error(err)
	}
}

// L1, L2: Close from several goroutines at once, and again after.
func TestAdvertiserCloseFromSeveralGoroutines(t *testing.T) {
	n := newFakeNet("10.0.0.1")
	for range 50 {
		ad := advertise(t, n.host(0), Advertisement{Instance: "Gate", Host: "gate", Port: 8443})
		var start, all sync.WaitGroup
		start.Add(1)
		for range 8 {
			all.Go(func() {
				start.Wait()
				_ = ad.Close()
			})
		}
		start.Done()
		all.Wait()
		if err := ad.Close(); err != nil {
			t.Errorf("Close again: %v", err)
		}
	}
}

// refusing is a socket that cannot send to one address.
type refusing struct {
	net.PacketConn
	to net.IP
}

func (r refusing) WriteTo(b []byte, to net.Addr) (int, error) {
	if u, ok := to.(*net.UDPAddr); ok && u.IP.Equal(r.to) {
		return 0, errors.New("no route")
	}
	return r.PacketConn.WriteTo(b, to)
}

// refusingHost is a host whose sockets cannot send to one address.
type refusingHost struct {
	fakeHost
	to net.IP
}

func (h refusingHost) member(l link) (net.PacketConn, error) {
	c, err := h.fakeHost.member(l)
	return refusing{c, h.to}, err
}

// C1, C8: a querier whose answers cannot be sent makes the Advertiser log;
// with the Logger's handler blocked, other queriers are still answered,
// the entries past the queue are dropped and counted, and Close returns
// within its bound with the call abandoned.
func TestBlockedLoggerDoesNotStopAnswers(t *testing.T) {
	n := newFakeNet("10.0.0.1", "10.0.0.2", "10.0.0.3")
	entered, release := make(chan struct{}, 1), make(chan struct{})
	h := &blockingHandler{entered: entered, release: release}
	ad := advertise(t, refusingHost{n.host(0).(fakeHost), net.ParseIP("10.0.0.2")},
		Advertisement{Instance: "Gate", Host: "gate", Port: 8443, Logger: slog.New(h)})
	browse(t, n.host(1), Options{})
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was logged for the querier that cannot be answered")
	}
	for range 2 * logQueue {
		browse(t, n.host(1), Options{Timeout: 10 * time.Millisecond})
	}
	if vtns := browse(t, n.host(2), Options{}); len(vtns) != 1 {
		t.Fatalf("another querier found %d VTNs while the Logger blocks", len(vtns))
	}
	if s := ad.Stats(); s.SendFailures == 0 || s.LogEntriesDropped == 0 {
		t.Errorf("stats %+v: want send failures and dropped entries", s)
	}
	defer func(d time.Duration) { closeTimeout = d }(closeTimeout)
	closeTimeout = 100 * time.Millisecond
	start := time.Now()
	err := ad.Close()
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
		t.Errorf("Close with the handler blocked: %v after %v", err, time.Since(start))
	}
	if s := ad.Stats(); s.AbandonedLogCalls != 1 || s.LogEntriesDiscarded == 0 {
		t.Errorf("stats after Close %+v: want the call abandoned and the queue discarded", s)
	}
	if err2 := ad.Close(); err2 == nil || err2.Error() != err.Error() {
		t.Errorf("Close again: %v", err2)
	}
	close(release)
}

// blockingHandler blocks every entry until release is closed.
type blockingHandler struct {
	entered chan struct{}
	release chan struct{}
}

func (h *blockingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *blockingHandler) Handle(context.Context, slog.Record) error {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-h.release
	return nil
}
func (h *blockingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *blockingHandler) WithGroup(string) slog.Handler      { return h }

// C4: Close from the Logger's handler does not wait for itself.
func TestCloseFromTheLogger(t *testing.T) {
	n := newFakeNet("10.0.0.1")
	var ad *Advertiser
	ready := make(chan struct{})
	closed := make(chan error, 1)
	h := &closingHandler{f: func() { <-ready; closed <- ad.Close() }}
	ad = advertise(t, downHost{n.host(0).(fakeHost)}, Advertisement{Instance: "Gate", Host: "gate", Port: 8443, Logger: slog.New(h)})
	close(ready)
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close from the handler: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close from the Logger's handler did not return")
	}
}

type closingHandler struct {
	once sync.Once
	f    func()
}

func (h *closingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *closingHandler) Handle(context.Context, slog.Record) error {
	h.once.Do(h.f)
	return nil
}
func (h *closingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *closingHandler) WithGroup(string) slog.Handler      { return h }

// timeout is a read deadline that passed.
type timeout struct{}

func (timeout) Error() string   { return "i/o timeout" }
func (timeout) Timeout() bool   { return true }
func (timeout) Temporary() bool { return true }

// broken is a socket on which nothing can be sent, and whose reads time
// out once and then fail.
type broken struct {
	net.PacketConn
	reads *atomic.Int32
}

func (broken) WriteTo([]byte, net.Addr) (int, error) { return 0, errors.New("the link is down") }
func (b broken) ReadFrom([]byte) (int, net.Addr, error) {
	if b.reads.Add(1) == 1 {
		return 0, nil, timeout{}
	}
	return 0, nil, errors.New("the socket is gone")
}

type brokenHost struct{ fakeHost }

func (h brokenHost) member(l link) (net.PacketConn, error) {
	c, err := h.fakeHost.member(l)
	return broken{c, new(atomic.Int32)}, err
}

// Failures to send and receive are counted without a Logger too.
func TestStatsWithoutLogger(t *testing.T) {
	n := newFakeNet("10.0.0.1")
	ad := advertise(t, brokenHost{n.host(0).(fakeHost)}, Advertisement{Instance: "Gate", Host: "gate", Port: 8443})
	deadline := time.Now().Add(10 * time.Second)
	for {
		s := ad.Stats()
		if s.SendFailures > 0 && s.ReceiveFailures == 1 {
			if s.LogEntriesDropped != 0 {
				t.Errorf("stats %+v: entries dropped without a Logger", s)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stats %+v: want send failures and one receive failure", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := ad.Close(); err != nil {
		t.Error(err)
	}
}
