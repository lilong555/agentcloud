package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lilong555/agentcloud/internal/adapters/dynamo"
	"github.com/lilong555/agentcloud/internal/signals"
)

func TestOnlineBaselineRotatesIdentityWithoutState(t *testing.T) {
	var registrations atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input signals.Binding
		if r.URL.Path != "/v1/execution/bindings" || json.NewDecoder(r.Body).Decode(&input) != nil {
			t.Errorf("unexpected control RPC: %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		registrations.Add(1)
		_ = json.NewEncoder(w).Encode(dynamo.Receipt{ProtocolVersion: 1, Accepted: true, Reconciled: true,
			Binding: input, RoutingSessionID: "ac:id", BindingGeneration: newID(), InferenceLease: newID()})
	}))
	defer endpoint.Close()
	client, err := dynamo.NewClient(endpoint.URL, "test-control-token-0123456789abcdef", nil)
	if err != nil {
		t.Fatal(err)
	}
	b := &DynamoBridge{Client: client, SourceID: "test"}
	s := &Session{TenantID: "a", SessionID: "online", WorkspaceID: "w", Actor: Actor{UID: "uid"}, Epoch: 1, AblationGroup: "D"}
	if _, err = b.Headers(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	for _, epoch := range []uint64{1, 2, 2} {
		s.Epoch = epoch
		if err := b.Send(context.Background(), s, ""); err != nil {
			t.Fatal(err)
		}
	}
	if registrations.Load() != 2 {
		t.Fatalf("wanted one registration per epoch, got %d", registrations.Load())
	}
}

func TestOnlineNativeBindingRequiresVerifiedActor(t *testing.T) {
	client, err := dynamo.NewClient("http://127.0.0.1:18081", "test-control-token-0123456789abcdef", nil)
	if err != nil {
		t.Fatal(err)
	}
	bridge := &DynamoBridge{Client: client, SourceID: "test"}
	for _, addr := range []string{"https://model.invalid/v1", "http://127.0.0.1:18080/other", "http://user@127.0.0.1", "mock://deterministic"} {
		cfg := testConfig(t)
		cfg.ModelURL, cfg.Signals, cfg.DetachedInference = addr, bridge, true
		if c, err := New(context.Background(), cfg); err == nil {
			c.Close()
			t.Fatalf("unsafe lease endpoint accepted: %s", addr)
		}
	}
	for _, rejectCreate := range []bool{true, false} {
		cfg := testConfig(t)
		backend, server := admissionFixture(t)
		server.createReject = rejectCreate
		cfg.Backend, cfg.Signals = backend, bridge
		cfg.ModelURL = "http://127.0.0.1:18080/v1"
		cfg.InitialQueuedInference, cfg.DetachedInference = true, true
		cfg.TurnIdleTTL, cfg.SchedulerInterval = time.Minute, time.Hour
		c := newTestController(t, cfg)
		s, err := c.Create(context.Background(), "tenant-a", CreateSession{SessionID: "q", WorkspaceID: "q", ActorName: "q"})
		if err != nil || s.State != "WAITING_CAPACITY" {
			t.Fatal("expected capacity refusal", err)
		}
		c.lock()
		allowed := c.initialInferenceLocked(s, nil)
		c.mu.Unlock()
		if allowed == rejectCreate {
			t.Fatalf("wrong inference gate for UID %q", s.ActorUID)
		}
		if rejectCreate {
			_, err = c.Submit("tenant-a", "q", "first", []byte("{}"))
			assertCode(t, err, "admission_closed")
			_, err = c.Request("tenant-a", "q", "first", 0)
			assertCode(t, err, "request_not_found")
		}
	}
}

func TestTurnFeedbackOnlyForLiveWindow(t *testing.T) {
	cfg := testConfig(t)
	cfg.TurnIdleTTL, cfg.SchedulerInterval = 30*time.Second, time.Hour
	cfg.Signals = &experimentSignal{}
	c := newTestController(t, cfg)
	createTestSession(t, c, "tenant-a", "online")
	w := IdleWindowRequest{ExpectedEpoch: 1, OperationID: "complete", Phase: "START", TTLMS: 60000}
	for _, step := range []struct{ phase, expected string }{{"START", "PARKED"}, {"END", "RUNNING_FAST"}} {
		w.Phase = step.phase
		if _, err := c.ObserveIdle(context.Background(), "tenant-a", "online", w); err != nil {
			t.Fatal(err)
		}
		c.lock()
		last := c.state.Events[len(c.state.Events)-1]
		c.mu.Unlock()
		if last.Kind != "signal.applied" || last.Detail != step.expected {
			t.Fatalf("unexpected window signal %+v", last)
		}
	}
}
