// SPDX-License-Identifier: MIT

package client

import (
	"crypto/rand"
	"crypto/tls"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/otfabric/go-openadr/internal/tlssession"
)

// gatedSessions is a ClientSessionCache whose Put blocks until released.
type gatedSessions struct {
	puts    atomic.Int32
	release chan struct{}
}

func (*gatedSessions) Get(string) (*tls.ClientSessionState, bool) { return nil, false }
func (c *gatedSessions) Put(string, *tls.ClientSessionState) {
	c.puts.Add(1)
	<-c.release
}

// The TLS configuration of a notification stream over an *http.Transport
// is a copy whose Put returns at once while the application's blocks,
// which drops and counts past 16 waiting, never renegotiates and uses
// crypto/rand; the client's own transport is unchanged.
func TestStreamTLSConfigurationKeepsPutOffTheReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		app := &gatedSessions{release: make(chan struct{})}
		own := &tls.Config{ClientSessionCache: app, Renegotiation: tls.RenegotiateFreelyAsClient, Rand: rand.Reader}
		tr := &http.Transport{TLSClientConfig: own}
		ven, err := NewVEN(Config{BaseURL: "https://vtn.test", HTTPClient: &http.Client{Transport: tr}})
		if err != nil {
			t.Fatal(err)
		}
		hc, done := ven.core.streamClient()
		defer done()
		st, ok := hc.Transport.(*http.Transport)
		if !ok || st == tr {
			t.Fatalf("the stream's transport is %T %p, want a copy of %p", hc.Transport, hc.Transport, tr)
		}
		cfg := st.TLSClientConfig
		if cfg.Renegotiation != tls.RenegotiateNever || cfg.Rand != nil {
			t.Errorf("Renegotiation %v, Rand %v", cfg.Renegotiation, cfg.Rand)
		}
		if tr.TLSClientConfig != own || own.Renegotiation != tls.RenegotiateFreelyAsClient {
			t.Error("the client's transport changed")
		}
		cfg.ClientSessionCache.Put("k", nil)
		synctest.Wait()
		for range tlssession.Max + 2 {
			cfg.ClientSessionCache.Put("k", nil)
		}
		if n := app.puts.Load(); n != 1 {
			t.Errorf("Put of the application called %d times, want 1 (blocked)", n)
		}
		if st := ven.StreamStats(); st.TLSSessionsDropped != 2 {
			t.Errorf("StreamStats = %+v, want 2 dropped", st)
		}
		close(app.release)
		synctest.Wait()
	})
}

// A transport that is not an *http.Transport, or one whose TLS
// configuration lets crypto/tls run no code of the application after the
// handshake, is used as it is.
func TestStreamClientOfOtherTransports(t *testing.T) {
	for _, hc := range []*http.Client{{}, {Transport: &http.Transport{}}, {Transport: &http.Transport{TLSClientConfig: &tls.Config{NextProtos: []string{"http/1.1"}}}},
		{Transport: roundTripFunc(nil)}} {
		bl, err := NewBL(Config{BaseURL: "https://vtn.test", HTTPClient: hc})
		if err != nil {
			t.Fatal(err)
		}
		got, done := bl.core.streamClient()
		done()
		if got != bl.core.hc {
			t.Errorf("transport %T: the stream has another client", hc.Transport)
		}
		if st := bl.StreamStats(); st != (StreamStats{}) {
			t.Errorf("StreamStats = %+v", st)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
