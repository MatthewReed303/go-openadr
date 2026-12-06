// SPDX-License-Identifier: MIT

package tlssession

import (
	"crypto/rand"
	"crypto/tls"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/otfabric/go-openadr/internal/guard"
)

// gatedCache is a ClientSessionCache whose Put blocks until released.
type gatedCache struct {
	gets, puts atomic.Int32
	release    chan struct{}
}

func (c *gatedCache) Get(string) (*tls.ClientSessionState, bool) { c.gets.Add(1); return nil, false }
func (c *gatedCache) Put(string, *tls.ClientSessionState) {
	c.puts.Add(1)
	<-c.release
}

func TestConfigOfNothingIsNothing(t *testing.T) {
	if New(guard.Logger{}).Config(nil) != nil {
		t.Error("Config(nil) is not nil")
	}
}

// Renegotiation is never accepted and Rand is crypto/rand; without a
// ClientSessionCache, Time is the application's.
func TestConfigWithoutCache(t *testing.T) {
	now := func() time.Time { return time.Unix(1, 0) }
	app := &tls.Config{Renegotiation: tls.RenegotiateFreelyAsClient, Rand: rand.Reader, Time: now}
	cfg := New(guard.Logger{}).Config(app)
	if cfg == app || cfg.Renegotiation != tls.RenegotiateNever || cfg.Rand != nil {
		t.Errorf("Config = %+v", cfg)
	}
	if cfg.ClientSessionCache != nil || cfg.Time().Unix() != 1 || cfg.VerifyConnection != nil {
		t.Error("without a ClientSessionCache, Time or VerifyConnection changed")
	}
	if app.Renegotiation != tls.RenegotiateFreelyAsClient || app.Rand == nil {
		t.Error("the application's configuration changed")
	}
}

// Put returns at once while the application's blocks; the calls are made
// in order, at most Max wait, and those beyond are dropped and counted.
// Get is the application's.
func TestPutIsHandedOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := &gatedCache{release: make(chan struct{})}
		p := New(guard.Logger{})
		cfg := p.Config(&tls.Config{ClientSessionCache: app})
		if cfg.Time != nil || cfg.VerifyConnection != nil {
			t.Error("without Time, Time or VerifyConnection is set")
		}
		cfg.ClientSessionCache.Get("k")
		cfg.ClientSessionCache.Put("k", nil)
		synctest.Wait()
		for range Max + 2 {
			cfg.ClientSessionCache.Put("k", nil)
		}
		synctest.Wait()
		if app.gets.Load() != 1 || app.puts.Load() != 1 {
			t.Errorf("Get %d, Put %d; want 1, 1 (one Put runs, blocked)", app.gets.Load(), app.puts.Load())
		}
		if n := p.Dropped(); n != 2 {
			t.Errorf("Dropped = %d, want 2", n)
		}
		close(app.release)
		synctest.Wait()
		if n := app.puts.Load(); n != Max+1 {
			t.Errorf("Put called %d times, want %d", n, Max+1)
		}
	})
}

// With a ClientSessionCache and Time, the clock is the application's until
// VerifyConnection, which reads it once more, after the application's
// VerifyConnection; then the time follows from that reading. A
// VerifyConnection that fails fails, and reads no clock.
func TestClockIsReadUntilTheEndOfTheHandshake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		app := func() time.Time { calls.Add(1); return time.Unix(1000, 0) }
		refuse := errors.New("refused")
		var verified atomic.Int32
		cfg := New(guard.Logger{}).Config(&tls.Config{ClientSessionCache: &gatedCache{}, Time: app,
			VerifyConnection: func(tls.ConnectionState) error {
				if verified.Add(1) == 1 {
					return refuse
				}
				return nil
			}})
		if cfg.Time().Unix() != 1000 || calls.Load() != 1 {
			t.Fatalf("before the end of the handshake: %d calls", calls.Load())
		}
		if err := cfg.VerifyConnection(tls.ConnectionState{}); !errors.Is(err, refuse) || calls.Load() != 1 {
			t.Errorf("VerifyConnection = %v, %d calls", err, calls.Load())
		}
		if err := cfg.VerifyConnection(tls.ConnectionState{}); err != nil || calls.Load() != 2 {
			t.Errorf("VerifyConnection = %v, %d calls", err, calls.Load())
		}
		time.Sleep(time.Minute)
		if got := cfg.Time().Unix(); got != 1060 || calls.Load() != 2 {
			t.Errorf("after the handshake: %d, %d calls; want 1060, 2", got, calls.Load())
		}
	})
}

// Without an application VerifyConnection the end of the handshake reads
// the clock.
func TestClockWithoutVerifyConnection(t *testing.T) {
	var calls atomic.Int32
	cfg := New(guard.Logger{}).Config(&tls.Config{ClientSessionCache: &gatedCache{}, Time: func() time.Time { calls.Add(1); return time.Now() }})
	if err := cfg.VerifyConnection(tls.ConnectionState{}); err != nil || calls.Load() != 1 {
		t.Errorf("VerifyConnection = %v, %d calls", err, calls.Load())
	}
	cfg.Time()
	if calls.Load() != 1 {
		t.Errorf("%d calls after the handshake", calls.Load())
	}
}

func TestNeeded(t *testing.T) {
	for _, tc := range []struct {
		cfg  *tls.Config
		want bool
	}{
		{nil, false},
		{&tls.Config{}, false},
		{&tls.Config{Time: time.Now, NextProtos: []string{"h2"}}, false},
		{&tls.Config{ClientSessionCache: &gatedCache{}}, true},
		{&tls.Config{Renegotiation: tls.RenegotiateOnceAsClient}, true},
		{&tls.Config{Rand: rand.Reader}, true},
	} {
		if got := Needed(tc.cfg); got != tc.want {
			t.Errorf("Needed(%+v) = %v, want %v", tc.cfg, got, tc.want)
		}
	}
}
