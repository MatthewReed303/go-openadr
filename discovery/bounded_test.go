// SPDX-License-Identifier: MIT

package discovery

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

// A call of the Logger's handler that Close stopped waiting for stays
// counted once it has returned: AbandonedLogCallsTotal never decreases.
func TestAbandonedLogCallsHaveATotal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newFakeNet("10.0.0.1")
		ad, err := Advertise(Advertisement{Instance: "Gate", Host: "gate", Port: 8443, net: n.host(0)})
		if err != nil {
			t.Fatal(err)
		}
		entered, release := make(chan struct{}), make(chan struct{})
		ad.log.Post("Logger", func() { close(entered); <-release })
		<-entered
		if err := ad.Close(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Close with the handler blocked = %v, want context.DeadlineExceeded", err)
		}
		during := ad.Stats()
		close(release)
		synctest.Wait()
		after := ad.Stats()
		if during.AbandonedLogCalls != 1 || after.AbandonedLogCalls != 0 || during.AbandonedLogCallsTotal != 1 || after.AbandonedLogCallsTotal != 1 {
			t.Errorf("AbandonedLogCalls %d/%d, AbandonedLogCallsTotal %d/%d while it ran/after it returned, want 1/0 and 1/1",
				during.AbandonedLogCalls, after.AbandonedLogCalls, during.AbandonedLogCallsTotal, after.AbandonedLogCallsTotal)
		}
	})
}
