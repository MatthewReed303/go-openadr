// SPDX-License-Identifier: MIT

package e2e_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
	"github.com/otfabric/go-openadr/server"
)

// An application policy on top of the VTN's: ven-2 may not see programs
// whose name starts with "private", nor be notified of them, and may not
// write reports. The clients see the refusals as the specification has
// them, and every decision and request is reported.
func TestAuthorizerPolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var mu sync.Mutex
	var decisions []server.AuthorizationDecision
	var reports []server.RequestReport
	private := func(object any) bool {
		p, ok := object.(openadr.Program)
		return ok && strings.HasPrefix(p.Name, "private")
	}
	vtn := start(t, options{
		websocket: &server.WebSocketConfig{},
		authorizer: func(_ context.Context, req *server.AuthorizationRequest) error {
			if req.ClientID != "ven-2" {
				return nil
			}
			switch {
			case private(req.Object):
				return openadr.ErrNotFound
			case req.Notification == nil && req.Operation == "POST /reports":
				return errors.New("ven-2 does not report")
			}
			return nil
		},
		onAuthorization: func(d server.AuthorizationDecision) { mu.Lock(); decisions = append(decisions, d); mu.Unlock() },
		onRequestDone:   func(r server.RequestReport) { mu.Lock(); reports = append(reports, r); mu.Unlock() },
	})

	streams := map[string]*client.NotificationStream{}
	for name, ven := range map[string]*client.VEN{"ven-1": vtn.VEN1, "ven-2": vtn.VEN2} {
		if _, err := ven.CreateSubscription(ctx, openadr.Subscription{ClientName: name, ObjectOperations: bySocket(openadr.ObjectProgram)}); err != nil {
			t.Fatal(err)
		}
		stream, err := ven.NotificationStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		streams[name] = stream
	}

	secret := mustProgram(t, vtn.BL, openadr.Program{Name: "private-tariff"})
	public := mustProgram(t, vtn.BL, openadr.Program{Name: "tariff"})
	if _, err := vtn.VEN1.Program(ctx, secret.ID); err != nil {
		t.Errorf("ven-1 reads the private program: %v", err)
	}
	if _, err := vtn.VEN2.Program(ctx, secret.ID); !errors.Is(err, openadr.ErrNotFound) {
		t.Errorf("ven-2 reads the private program: %v", err)
	}
	if _, err := vtn.VEN2.Program(ctx, public.ID); err != nil {
		t.Errorf("ven-2 reads the public program: %v", err)
	}
	event := mustEvent(t, vtn.BL, openadr.Event{ProgramID: public.ID})
	if _, err := vtn.VEN2.CreateReport(ctx, openadr.Report{EventID: event.ID, ClientName: "two", Resources: []openadr.ReportResource{}}); !errors.Is(err, openadr.ErrForbidden) {
		t.Errorf("ven-2 reports: %v", err)
	}
	if reps, err := vtn.BL.Reports(ctx, client.ReportQuery{}); err != nil || len(reps) != 0 {
		t.Errorf("reports stored: %d, %v", len(reps), err)
	}

	// ven-1 is told of both programs, ven-2 of the public one only: its
	// first notification is the second program.
	for name, want := range map[string]string{"ven-1": secret.ID, "ven-2": public.ID} {
		n, err := next(ctx, streams[name])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if p, ok := n.Object.(openadr.Program); !ok || p.ID != want {
			t.Errorf("%s was first told of %+v, want program %s", name, n.Object, want)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	var refusedRead, refusedReport, refusedNotification bool
	for _, d := range decisions {
		if d.ClientID != "ven-2" || d.Outcome != server.DecisionRefused {
			continue
		}
		switch {
		case d.Notification != nil && d.Notification.Mechanism == server.MechanismWebSocket && d.ObjectID == secret.ID:
			refusedNotification = true
		case d.Operation == "GET /programs/{id}" && d.Status == 404 && d.ObjectID == secret.ID:
			refusedRead = true
		case d.Operation == "POST /reports" && d.Status == 403:
			refusedReport = true
		}
	}
	if !refusedRead || !refusedReport || !refusedNotification {
		t.Errorf("decisions reported: read %v, report %v, notification %v", refusedRead, refusedReport, refusedNotification)
	}
	refused := 0
	for _, r := range reports {
		if r.Outcome == server.OutcomeRefused {
			refused++
			if r.ClientID != "ven-2" || r.RemoteAddr == "" || r.ID == 0 {
				t.Errorf("report %+v", r)
			}
		}
	}
	if refused != 2 {
		t.Errorf("%d requests reported refused, want 2", refused)
	}
}

// next reads the next notification of a stream, or fails when ctx ends.
func next(ctx context.Context, s *client.NotificationStream) (openadr.Notification, error) {
	type result struct {
		n   openadr.Notification
		err error
	}
	got := make(chan result, 1)
	go func() { n, err := s.Next(); got <- result{n, err} }()
	select {
	case r := <-got:
		return r.n, r.err
	case <-ctx.Done():
		return openadr.Notification{}, ctx.Err()
	}
}
