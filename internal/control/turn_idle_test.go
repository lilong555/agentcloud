package control

import (
	"context"
	"testing"
	"time"
)

func TestTurnOnlyExternalSuspendAndInference(t *testing.T) {
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.TurnIdleTTL = 30 * time.Millisecond
	cfg.SchedulerInterval = 5 * time.Millisecond
	cfg.DetachedInference = true
	c := newTestController(t, cfg)
	s := createTestSession(t, c, "tenant-a", "warm")
	const payload = `{"messages":[{"role":"user","content":"hello"}]}`
	if _, err := c.Submit("tenant-a", "warm", "first", []byte(payload)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { r, _ := c.Request("tenant-a", "warm", "first", 0); return r.Status == "COMPLETED" })
	idle := IdleWindowRequest{OperationID: "turn1", ExpectedEpoch: s.Epoch, Phase: "START", TTLMS: 10000}
	_, err := c.ObserveIdle(ctx, "tenant-a", "warm", idle)
	assertCode(t, err, "turn_not_idle")
	if _, err = c.Request("tenant-a", "warm", "first", s.Epoch); err != nil {
		t.Fatal(err)
	}
	c.lock()
	_, ok := c.turnCandidateLocked(time.Now().Add(2 * time.Second))
	c.mu.Unlock()
	if ok {
		t.Fatal("intra-turn inference armed the timer")
	}
	if _, err = c.ObserveIdle(ctx, "tenant-a", "warm", idle); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { r, _ := c.Get("tenant-a", "warm"); return r.State == "SUSPENDED" })
	idle.Phase = "END"
	if _, err = c.ObserveIdle(ctx, "tenant-a", "warm", idle); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Submit("tenant-a", "warm", "return", []byte(payload)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { r, _ := c.Request("tenant-a", "warm", "return", 0); return r.Status == "COMPLETED" })
	_, err = c.Request("tenant-a", "warm", "return", s.Epoch+1)
	assertCode(t, err, "stale_epoch")
	if _, err = c.Request("tenant-a", "warm", "return", s.Epoch); err != nil {
		t.Fatal(err)
	}
	r, _ := c.Get("tenant-a", "warm")
	if r.State != "SUSPENDED" || r.Gate != "CLOSED" {
		t.Fatal("model work woke the Actor")
	}
	for _, change := range []func(*Session){
		func(s *Session) { s.Mode = "in-actor" }, func(s *Session) { s.Manifest.State = "PENDING" },
		func(s *Session) { s.Actor.UID = "wrong" }, func(s *Session) { s.ReceiptWatermark++ },
		func(s *Session) { s.State = "RECOVERY_REQUIRED" },
	} {
		clone := copyValue(r)
		change(clone)
		if c.detachedInference(clone) {
			t.Fatal("invalid state admitted")
		}
	}
	// A rejected tool publishes a native resume demand. Verify that the
	// request itself was fenced and only the demand survives.
	_, err = c.Tool(ctx, "tenant-a", "warm", ToolRequest{ID: "forbidden", Kind: "file_write", Path: "f", Epoch: s.Epoch})
	assertCode(t, err, "admission_closed")

	waitFor(t, func() bool {
		state, _ := c.Get("tenant-a", "warm")
		return state.State == "RUNNING" && state.Epoch == s.Epoch+1 && state.Tools["forbidden"] == nil
	})

}

func TestPressureLRUAndReturningUserFence(t *testing.T) {
	cfg := testConfig(t)
	cfg.SchedulerInterval = time.Hour
	cfg.TurnIdleTTL = 30 * time.Second
	c := newTestController(t, cfg)
	for _, sid := range []string{"first", "second", "wait"} {
		createTestSession(t, c, "tenant-a", sid)
	}
	c.lock()
	now := time.Now().UTC()
	a, _ := c.find("tenant-a", "first")
	b, _ := c.find("tenant-a", "second")
	w, _ := c.find("tenant-a", "wait")
	for i, s := range []*Session{a, b} {
		s.IdleSince = now.Add(time.Duration(i-5) * time.Second)
		s.IdleWindows = map[string]*IdleWindow{"idle": {OperationID: "idle", Epoch: 1, StartedAt: s.IdleSince, ExpiresAt: now.Add(time.Hour)}}
	}
	_, early := c.turnCandidateLocked(now)
	w.State = "WAITING_CAPACITY"
	w.Admissions["initial"].Status = "WAITING_CAPACITY"
	choice, ok := c.turnCandidateLocked(now)
	a.ActiveTools = 1
	other, next := c.turnCandidateLocked(now)
	a.ActiveTools = 0
	a.IdleWindows["idle"].FinishedAt = &now
	c.mu.Unlock()
	if early || !ok || !next || choice.reason != "pressure" || choice.session != "first" || other.session != "second" {
		t.Fatal("unexpected LRU selection", choice, other)
	}
	ctx := context.WithValue(context.Background(), turnKey{}, choice)
	_, _, err := c.Lifecycle(ctx, "tenant-a", "first", "suspend", LifecycleRequest{OperationID: "race", ExpectedEpoch: 1})
	assertCode(t, err, "turn_changed")
}
