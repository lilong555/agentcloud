package control

import (
	"context"
	"testing"
	"time"

	"github.com/lilong555/agentcloud/internal/adapters/dynamo"
)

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
