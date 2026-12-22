package control

import (
	"context"
	"time"
)

// External harnesses publish START only after delivering a complete turn and
// releasing background work. Generic model/tool completions never arm this timer.
type turnCandidate struct {
	tenant, session, window, reason string
	epoch                           uint64
	since                           time.Time
}
type turnKey struct{}

func (c *Controller) turnQuietLocked(s *Session) bool {
	if s.Mode != "external" || s.State != "RUNNING" || s.Gate != "OPEN" ||
		!boundarySafe(s) || s.ReceiptWatermark != s.NextReceipt || pendingAdmission(s) ||
		(s.Autonomous != nil && s.Autonomous.ReturnDemand) {
		return false
	}
	for _, r := range c.state.Requests {
		if r.TenantID == s.TenantID && r.SessionID == s.SessionID &&
			(r.Status != "COMPLETED" || r.ClaimedEpoch == 0) {
			return false
		}
	}
	return true
}

func (c *Controller) hasModelReceiptLocked(s *Session) bool {
	for _, r := range c.state.Requests {
		if r.TenantID == s.TenantID && r.SessionID == s.SessionID && r.Status == "COMPLETED" {
			return true
		}
	}
	return false
}

func (c *Controller) activeTurnWindowLocked(s *Session, now time.Time) *IdleWindow {
	if s.IdleSince.IsZero() || !c.turnQuietLocked(s) {
		return nil
	}
	for _, w := range s.IdleWindows {
		if w.Epoch == s.Epoch && w.FinishedAt == nil && w.StartedAt.Equal(s.IdleSince) &&
			now.Before(w.ExpiresAt) && !w.StartedAt.After(now) {
			return w
		}
	}
	return nil
}

func (c *Controller) turnCandidateLocked(now time.Time) (turnCandidate, bool) {
	var oldest turnCandidate
	pressure := false
	for k, s := range c.state.Sessions {
		if d := activeAdmission(s); d != nil && d.Status == "WAITING_CAPACITY" && !d.WakePending {
			pressure = true
		}
		if w := c.activeTurnWindowLocked(s, now); w != nil {
			if oldest.window == "" || w.StartedAt.Before(oldest.since) ||
				(w.StartedAt.Equal(oldest.since) && k < key(oldest.tenant, oldest.session)) {
				oldest = turnCandidate{s.TenantID, s.SessionID, w.OperationID, "ttl", s.Epoch, w.StartedAt}
			}
		}
	}
	if oldest.window == "" {
		return oldest, false
	}
	if now.Sub(oldest.since) >= c.cfg.TurnIdleTTL {
		return oldest, true
	}
	// The short grace prevents an immediate re-eviction under contention.
	oldest.reason = "pressure"
	return oldest, !c.cfg.TurnTTLOnly && pressure && now.Sub(oldest.since) >= time.Second
}

// A durable capacity rejection is the earliest point at which an external
// harness can run its first, workspace-independent model request. The tool
// gate stays closed until Ensure has attached the original execution epoch.
// A retry may run between model registration and collection of its receipt.
func (c *Controller) initialInferenceLocked(s *Session, claim *ModelRequest) bool {
	if !c.cfg.InitialQueuedInference || s.Mode != "external" || s.Epoch != 1 ||
		s.Gate != "CLOSED" || s.NextReceipt != 0 || s.ActiveTools != 0 || s.ToolRecovery != nil {
		return false
	}
	d := s.Admissions["initial"]
	if d == nil || d.Kind != "initial_admission" || d.Epoch != s.Epoch ||
		d.TenantID != s.TenantID || d.SessionID != s.SessionID || d.ReadyAt != nil {
		return false
	}
	waiting := s.State == "WAITING_CAPACITY" && d.Status == "WAITING_CAPACITY" && !d.WaitingSince.IsZero()
	retrying := s.State == "CREATING" && d.Status == "ATTEMPTING" && d.AttemptCount > 1
	if !waiting && !retrying {
		return false
	}
	// A rejected Create can have no Actor yet. A rejected Resume must
	// still point to the same verified, unassigned initial Actor.
	if d.InitialActor == nil {
		if c.cfg.Signals != nil || s.ActorUID != "" || s.Actor.UID != "" {
			return false
		}
	} else if s.ActorUID != s.Actor.UID || !initialActorMatches(s, *d.InitialActor) || d.InitialActor.AssignedWorker != "" {
		return false
	}
	for _, r := range c.state.Requests {
		if r.TenantID == s.TenantID && r.SessionID == s.SessionID && r != claim {
			return false
		}
	}
	return true
}

// One eviction in flight per controller. The existing lifecycle transaction
// rechecks the same window under its gate lock before changing any state.
func (c *Controller) turnIdleLoop() {
	defer c.workers.Done()
	tick := time.NewTicker(c.cfg.SchedulerInterval)
	defer tick.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-tick.C:
			c.lock()
			var selected turnCandidate
			var ok bool
			if c.ready() == nil {
				selected, ok = c.turnCandidateLocked(time.Now())
			}
			c.mu.Unlock()
			if !ok {
				continue
			}
			ctx := context.WithValue(c.ctx, turnKey{}, selected)
			_, _, _ = c.Lifecycle(ctx, selected.tenant, selected.session, "suspend", LifecycleRequest{
				OperationID: "turn-" + selected.reason + "-" + newID(), ExpectedEpoch: selected.epoch,
			})
		}
	}
}

// Only the authenticated External Harness may submit and collect model work
// against a stationary, committed suspended session. Tool admission stays shut.
func (c *Controller) detachedInference(s *Session) bool {
	m := s.Manifest
	return c.cfg.DetachedInference && s.Mode == "external" && s.State == "SUSPENDED" &&
		(c.cfg.Signals == nil || (s.ActorUID != "" && s.ActorUID == s.Actor.UID)) &&
		s.Gate == "CLOSED" && !pendingAdmission(s) && s.ActiveTools == 0 && unknownTools(s) == nil &&
		m != nil && m.State == "COMMITTED" && m.ActorUID == s.Actor.UID && m.Epoch == s.Epoch &&
		m.SnapshotUUID == s.Actor.SnapshotUUID && m.SnapshotGeneration == s.Actor.SnapshotGeneration &&
		m.ReceiptWatermark == s.ReceiptWatermark && s.ReceiptWatermark == s.NextReceipt
}
