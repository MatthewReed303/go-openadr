// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	openadr "github.com/otfabric/go-openadr"
	imqtt "github.com/otfabric/go-openadr/internal/mqtt"
)

// pipeBroker is an MQTT broker over TLS 1.3 on net.Pipe, for synctest: it
// answers CONNECT, PUBLISH (QoS 1), PINGREQ and SUBSCRIBE, sends a
// message (QoS 1) after a SUBACK, and sends a session ticket, as
// crypto/tls does, after the handshake. It counts the connections, the
// pings and the acknowledgements it receives.
type pipeBroker struct {
	cert                 tls.Certificate
	conns, pings, pubAck atomic.Int32
}

// newPipeBroker returns a broker with a certificate for broker.test, and
// the pool of the clients that trust it. The certificate is valid from
// 1999 to 2100: the fake clock of synctest starts in 2000.
func newPipeBroker(t *testing.T) (*pipeBroker, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "broker.test"}, DNSNames: []string{"broker.test"},
		NotBefore: time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC), NotAfter: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	b := &pipeBroker{cert: tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}}
	restore := imqtt.ReplaceDial(func(context.Context, string) (net.Conn, error) {
		client, server := net.Pipe()
		go b.serve(server)
		return client, nil
	})
	t.Cleanup(restore)
	return b, pool
}

func (b *pipeBroker) serve(nc net.Conn) {
	defer func() { _ = nc.Close() }()
	b.conns.Add(1)
	c := tls.Server(nc, &tls.Config{Certificates: []tls.Certificate{b.cert}, MinVersion: tls.VersionTLS13})
	if err := c.Handshake(); err != nil {
		return
	}
	if p, err := imqtt.ReadPacket(c); err != nil || p.Type != imqtt.TypeConnect {
		return
	}
	if _, err := c.Write([]byte{imqtt.TypeConnack << 4, 2, 0, 0}); err != nil {
		return
	}
	for {
		p, err := imqtt.ReadPacket(c)
		if err != nil {
			return
		}
		var answer []byte
		switch p.Type {
		case imqtt.TypePublish:
			_, _, _, id, err := imqtt.ParsePublish(p)
			if err != nil {
				return
			}
			answer = imqtt.Ack(imqtt.TypePuback, id).Encode()
		case imqtt.TypePingreq:
			b.pings.Add(1)
			answer = []byte{imqtt.TypePingresp << 4, 0}
		case imqtt.TypeSubscribe:
			id, _, err := imqtt.Uint16(p.Body)
			if err != nil {
				return
			}
			msg, err := imqtt.Publish("events/1", []byte("{}"), 1, 7, false)
			if err != nil {
				return
			}
			answer = append(imqtt.Packet{Type: imqtt.TypeSuback, Body: []byte{byte(id >> 8), byte(id), 1}}.Encode(), msg.Encode()...)
		case imqtt.TypePuback:
			b.pubAck.Add(1)
			continue
		case imqtt.TypeDisconnect:
			return
		}
		if _, err := c.Write(answer); err != nil {
			return
		}
	}
}

// blockingCache is a ClientSessionCache whose Put blocks until released.
type blockingCache struct {
	puts    atomic.Int32
	release chan struct{}
	once    sync.Once
}

func (*blockingCache) Get(string) (*tls.ClientSessionState, bool) { return nil, false }
func (c *blockingCache) Put(string, *tls.ClientSessionState) {
	c.puts.Add(1)
	<-c.release
}
func (c *blockingCache) open() { c.once.Do(func() { close(c.release) }) }

// A ClientSessionCache whose Put blocks, and a clock (Config.Time) that
// blocks once the handshake is done, hold up neither the connection nor
// its keep-alive when the broker sends a session ticket: the notifications
// are acknowledged, the pings answered, and the connection kept. Put is
// called, off the goroutines of the connection.
func TestBlockingSessionCacheHoldsNoConnection(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cache, clock bool
	}{{"NoCache", false, false}, {"Cache", true, false}, {"CacheAndClock", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				setKeepAlive(t, time.Second)
				b, pool := newPipeBroker(t)
				cache := &blockingCache{release: make(chan struct{})}
				defer cache.open()
				cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
				if tc.cache {
					cfg.ClientSessionCache = cache
				}
				clockRelease := make(chan struct{})
				var clockOnce sync.Once
				openClock := func() { clockOnce.Do(func() { close(clockRelease) }) }
				defer openClock()
				var handshaken atomic.Bool
				var afterHandshake atomic.Int32
				if tc.clock {
					cfg.VerifyConnection = func(tls.ConnectionState) error { handshaken.Store(true); return nil }
					cfg.Time = func() time.Time {
						// The first call after the handshake (freeze) returns;
						// a later one blocks.
						if handshaken.Load() && afterHandshake.Add(1) > 1 {
							<-clockRelease
						}
						return time.Now()
					}
				}
				p, err := NewPublisher(PublisherConfig{Broker: Broker{URL: "mqtts://broker.test:8883", TLS: cfg}})
				if err != nil {
					t.Fatal(err)
				}
				p.Publish("events/1", []byte("{}"))
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if st := p.Stats(); st.Published != 1 {
					t.Errorf("Published = %d, want 1: the notification was not acknowledged (Stats %+v)", st.Published, st)
				}
				if n := b.pings.Load(); n < 2 {
					t.Errorf("%d pings answered in 5s with a keep-alive of 1s", n)
				}
				if n := b.conns.Load(); n != 1 {
					t.Errorf("%d connections, want 1", n)
				}
				if n := cache.puts.Load(); tc.cache && n != 1 {
					t.Errorf("Put called %d times, want 1", n)
				}
				if tc.clock && afterHandshake.Load() != 1 {
					t.Errorf("the clock was called %d times after the handshake, want 1", afterHandshake.Load())
				}
				cache.open()
				openClock()
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				if err := p.Close(ctx); err != nil {
					t.Errorf("Close = %v", err)
				}
			})
		})
	}
}

// The same for a Subscriber: it subscribes, acknowledges a message and
// keeps its connection while Put and the clock block.
func TestBlockingSessionCacheHoldsNoSubscriberConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		setKeepAlive(t, time.Second)
		b, pool := newPipeBroker(t)
		cache := &blockingCache{release: make(chan struct{})}
		defer cache.open()
		clockRelease := make(chan struct{})
		var clockOnce sync.Once
		openClock := func() { clockOnce.Do(func() { close(clockRelease) }) }
		defer openClock()
		var handshaken atomic.Bool
		var afterHandshake atomic.Int32
		cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13, ClientSessionCache: cache,
			VerifyConnection: func(tls.ConnectionState) error { handshaken.Store(true); return nil },
			Time: func() time.Time {
				if handshaken.Load() && afterHandshake.Add(1) > 1 {
					<-clockRelease
				}
				return time.Now()
			}}
		s, err := NewSubscriber(SubscriberConfig{Broker: Broker{URL: "mqtts://broker.test:8883", TLS: cfg}, Topics: []string{"events/+"},
			Notify: func(context.Context, string, openadr.Notification) {}})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if n := b.pubAck.Load(); n != 1 {
			t.Errorf("%d messages acknowledged, want 1", n)
		}
		if n := b.pings.Load(); n < 2 {
			t.Errorf("%d pings answered in 5s with a keep-alive of 1s", n)
		}
		if n := b.conns.Load(); n != 1 {
			t.Errorf("%d connections, want 1", n)
		}
		if n := cache.puts.Load(); n != 1 {
			t.Errorf("Put called %d times, want 1", n)
		}
		if st := s.Stats(); st.TLSSessionsDropped != 0 {
			t.Errorf("TLSSessionsDropped = %d", st.TLSSessionsDropped)
		}
		cache.open()
		openClock()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown = %v", err)
		}
	})
}
