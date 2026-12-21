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
	c.cfg.TurnTTLOnly = true
	_, pressureOnly := c.turnCandidateLocked(now)
	expired, byTTL := c.turnCandidateLocked(now.Add(30 * time.Second))
	c.cfg.TurnTTLOnly = false
	a.ActiveTools = 1
	other, next := c.turnCandidateLocked(now)
	a.ActiveTools = 0
	a.IdleWindows["idle"].FinishedAt = &now
	c.mu.Unlock()
	if early || pressureOnly || !byTTL || expired.reason != "ttl" || !ok || !next || choice.reason != "pressure" || choice.session != "first" || other.session != "second" {
		t.Fatal("unexpected LRU selection", choice, other)
	}
	ctx := context.WithValue(context.Background(), turnKey{}, choice)
	_, _, err := c.Lifecycle(ctx, "tenant-a", "first", "suspend", LifecycleRequest{OperationID: "race", ExpectedEpoch: 1})
	assertCode(t, err, "turn_changed")
}

func TestFirstModelInNativeQueue(t *testing.T) {
	for _, rejectCreate := range []bool{false, true} {
		cfg := testConfig(t)
		backend, server := admissionFixture(t)
		server.createReject = rejectCreate
		cfg.Backend, cfg.SchedulerInterval = backend, time.Hour
		cfg.InitialQueuedInference = true
		c := newTestController(t, cfg)
		ctx := context.Background()
		s, err := c.Create(ctx, "tenant-a", CreateSession{SessionID: "q", WorkspaceID: "q", ActorName: "q"})
		if err != nil || s.State != "WAITING_CAPACITY" {
			t.Fatal("native capacity rejection expected", err)
		}
		for _, invalid := range []func(*Session){
			func(s *Session) { s.Mode = "in-actor" },
			func(s *Session) { s.Actor.UID = "other" },
			func(s *Session) { s.State = "RECOVERY_REQUIRED" },
			func(s *Session) { s.State = "CREATING"; s.Admissions["initial"].Status = "ATTEMPTING" },
		} {
			clone := copyValue(s)
			invalid(clone)
			c.lock()
			allowed := c.initialInferenceLocked(clone, nil)
			c.mu.Unlock()
			if allowed {
				t.Fatal("invalid initial admission allowed inference")
			}
		}
		payload := []byte(`{"messages":[{"role":"user","content":"hello"}]}`)
		if _, err := c.Submit("tenant-a", "q", "m", payload); err != nil {
			t.Fatal(err)
		}
		waitFor(t, func() bool { r, _ := c.Request("tenant-a", "q", "m", 0); return r.Status == "COMPLETED" })
		_, err = c.Request("tenant-a", "q", "m", 2)
		assertCode(t, err, "stale_epoch")
		receipt, err := c.Request("tenant-a", "q", "m", 1)
		if err != nil || receipt.ClaimedEpoch != 1 {
			t.Fatal("expected claim on original execution epoch", err)
		}
		dup, err := c.Submit("tenant-a", "q", "m", payload)
		if err != nil || dup.AttemptID != receipt.AttemptID {
			t.Fatal("replayed initial model", err)
		}
		_, err = c.Submit("tenant-a", "q", "m2", payload)
		assertCode(t, err, "admission_closed")
		_, err = c.Tool(ctx, "tenant-a", "q", ToolRequest{ID: "blocked", Kind: "file_write", Path: "f", Epoch: 1})
		assertCode(t, err, "admission_closed")
		server.mu.Lock()
		server.createReject, server.capacity = false, 1
		server.mu.Unlock()
		c.lock()
		c.notifyCapacityReleaseLocked(100)
		err = c.persist()
		c.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		c.wakeAdmission()
		waitFor(t, func() bool { ready, _ := c.Get("tenant-a", "q"); return ready.State == "RUNNING" })
		ready, _ := c.Get("tenant-a", "q")
		if ready.Epoch != s.Epoch || ready.Gate != "OPEN" || len(ready.Tools) != 0 ||
			(s.ActorUID != "" && ready.ActorUID != s.ActorUID) {
			t.Fatal("invalid handoff after release")
		}
	}
}

func TestShortReturnRearmsSameEpochIdleTimer(t *testing.T) {
	cfg := testConfig(t)
	cfg.TurnIdleTTL, cfg.SchedulerInterval = 30*time.Second, time.Hour
	c := newTestController(t, cfg)
	s := createTestSession(t, c, "tenant-a", "consecutive")
	observe := func(id, phase string) *IdleWindow {
		t.Helper()
		w, err := c.ObserveIdle(context.Background(), s.TenantID, s.SessionID, IdleWindowRequest{
			OperationID: id, ExpectedEpoch: s.Epoch, Phase: phase, TTLMS: 600000,
		})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	candidate := func(now time.Time) (turnCandidate, bool) {
		c.lock()
		defer c.mu.Unlock()
		return c.turnCandidateLocked(now)
	}
	observe("think-m3", "START")
	observe("think-m3", "END")
	if _, err := c.Submit(s.TenantID, s.SessionID, "m8", []byte(`{"messages":[]}`)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { r, _ := c.Request(s.TenantID, s.SessionID, "m8", 0); return r.Status == "COMPLETED" })
	if _, err := c.Request(s.TenantID, s.SessionID, "m8", s.Epoch); err != nil {
		t.Fatal(err)
	}
	// Reusing the previous turn's identity retrieves its closed receipt.
	stale := observe("think-m3", "START")
	if _, ok := candidate(time.Now().Add(cfg.TurnIdleTTL)); ok || stale.FinishedAt == nil {
		t.Fatal("closed window was reopened")
	}
	fresh := observe("think-m8", "START")
	observe("think-m3", "END")
	if _, ok := candidate(fresh.StartedAt.Add(cfg.TurnIdleTTL - time.Millisecond)); ok {
		t.Fatal("new turn inherited old deadline")
	}
	if selected, ok := candidate(fresh.StartedAt.Add(cfg.TurnIdleTTL)); !ok || selected.window != "think-m8" {
		t.Fatal("second idle window did not arm")
	}
}

func TestInitialModelReceiptSurvivesAdmissionRestart(t *testing.T) {
	cfg := testConfig(t)
	cfg.DatabaseURL = isolatedControllerDatabase(t)
	backend, _ := admissionFixture(t)
	cfg.Backend, cfg.SchedulerInterval = backend, time.Hour
	ctx := context.Background()
	c, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if c != nil {
			_ = c.Close()
		}
	}()
	restart := func() {
		t.Helper()
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		c, err = New(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	s, err := c.Create(ctx, "tenant-a", CreateSession{SessionID: "q", WorkspaceID: "q", ActorName: "q"})
	if err != nil || s.State != "WAITING_CAPACITY" {
		t.Fatal("expected durable capacity wait", err)
	}
	payload := []byte(`{"messages":[]}`)
	_, err = c.Submit("tenant-a", "q", "prompt", payload)
	assertCode(t, err, "admission_closed")
	cfg.InitialQueuedInference = true
	restart()
	if _, err = c.Submit("tenant-a", "q", "prompt", payload); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { r, _ := c.Request("tenant-a", "q", "prompt", 0); return r.Status == "COMPLETED" })
	before, _ := c.Request("tenant-a", "q", "prompt", 0)
	restart()
	after, err := c.Request("tenant-a", "q", "prompt", s.Epoch)
	if err != nil || after.AttemptID != before.AttemptID || after.ClaimedEpoch != s.Epoch {
		t.Fatal("lost original model result", err)
	}
	current, _ := c.Get("tenant-a", "q")
	if current.ActorUID != s.ActorUID || current.Gate != "CLOSED" || current.State != "WAITING_CAPACITY" ||
		!current.Admissions["initial"].RequestedAt.Equal(s.Admissions["initial"].RequestedAt) {
		t.Fatal("restart changed queued actor identity or original arrival")
	}
}
