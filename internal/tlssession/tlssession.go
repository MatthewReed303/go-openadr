// SPDX-License-Identifier: MIT

// Package tlssession keeps the application's code of a tls.Config off the
// goroutine that reads a TLS connection. After the handshake crypto/tls
// calls the ClientSessionCache's Put, and Config.Time, for a session
// ticket from the server, on the goroutine that reads, and a request for
// renegotiation would run the handshake, with its callbacks, there too.
// Config returns a copy of the application's configuration in which Put is
// handed to a goroutine of the package's own (a lane: in order, at most
// Max waiting, those beyond dropped and counted), Config.Time is the
// application's clock until the end of the handshake and is derived from
// it after, renegotiation is never accepted, and Rand is crypto/rand.
package tlssession

import (
	"crypto/tls"
	"sync/atomic"
	"time"

	"github.com/otfabric/go-openadr/internal/guard"
	"github.com/otfabric/go-openadr/internal/lane"
)

// Max is how many calls of Put may wait; those beyond are dropped and
// counted.
const Max = 16

// Puts is the goroutine of the calls of Put of the configurations it
// makes. A Put that does not return holds up the calls of Put after it,
// and nothing else; the goroutine ends when no call waits.
type Puts struct{ lane *lane.Lane }

// New returns a Puts that reports through log a Put that does not return
// normally.
func New(log guard.Logger) *Puts { return &Puts{lane: lane.New(Max, log)} }

// Dropped counts the calls of Put not made because Max were waiting.
func (p *Puts) Dropped() uint64 { return p.lane.Stats().Dropped }

// Needed reports whether cfg runs, or lets crypto/tls run, code of the
// application on the goroutine that reads a connection after the
// handshake: whether Config changes what it does.
func Needed(cfg *tls.Config) bool {
	return cfg != nil && (cfg.ClientSessionCache != nil || cfg.Renegotiation != tls.RenegotiateNever || cfg.Rand != nil)
}

// Config returns the configuration of one connection made with cfg (see
// the package documentation); nil for nil. Get of the ClientSessionCache
// is the application's, called during the handshake. The clock is read
// once more at the end of the handshake, in VerifyConnection, after the
// application's VerifyConnection when it has one; from then on the time
// is that reading plus the time elapsed since. A configuration is for one
// connection: the clock of a second one would not be read again.
func (p *Puts) Config(cfg *tls.Config) *tls.Config {
	if cfg == nil {
		return nil
	}
	cfg = cfg.Clone()
	cfg.Rand = nil
	cfg.Renegotiation = tls.RenegotiateNever
	if cfg.ClientSessionCache == nil {
		return cfg
	}
	cfg.ClientSessionCache = &cache{app: cfg.ClientSessionCache, puts: p}
	if cfg.Time == nil {
		return cfg
	}
	k := &clock{app: cfg.Time}
	cfg.Time = k.now
	verify := cfg.VerifyConnection
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		if verify != nil {
			if err := verify(cs); err != nil {
				return err
			}
		}
		k.freeze()
		return nil
	}
	return cfg
}

// cache is the ClientSessionCache of a connection in place of the
// application's.
type cache struct {
	app  tls.ClientSessionCache
	puts *Puts
}

func (c *cache) Get(key string) (*tls.ClientSessionState, bool) { return c.app.Get(key) }

func (c *cache) Put(key string, cs *tls.ClientSessionState) {
	c.puts.lane.Post("ClientSessionCache.Put", func() { c.app.Put(key, cs) })
}

// clock is Config.Time of a connection with a ClientSessionCache.
type clock struct {
	app    func() time.Time
	frozen atomic.Pointer[frozen]
}

type frozen struct {
	at    time.Time // the application's clock at freeze
	since time.Time // the local clock at freeze, for its monotonic reading
}

func (k *clock) now() time.Time {
	if f := k.frozen.Load(); f != nil {
		return f.at.Add(time.Since(f.since))
	}
	return k.app()
}

func (k *clock) freeze() { k.frozen.Store(&frozen{at: k.app(), since: time.Now()}) }
