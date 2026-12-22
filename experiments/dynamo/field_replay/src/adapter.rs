//! Unpinned, single-worker Dynamo native classifier for the implementation check.
use crate::{
    native::{
        ThunderAgentConfig,
        request_classifier::{
            capacity::WorkerCapacitySnapshot,
            execution_feedback::{ExecutionBinding, SandboxState, SandboxStateUpdate},
            scheduler::{RequestRegistration, State, WaitStatus},
        },
    },
    plugins::request_classifier::{ClassifyEvent, RequestProgress, RequestProgressUpdater},
    protocols::WorkerWithDpRank,
};
use anyhow::{Result, ensure};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Notify;

const WORKER: WorkerWithDpRank = WorkerWithDpRank::new(1, 0);
pub struct Native {
    state: State,
    capacities: WorkerCapacitySnapshot,
    epoch: Instant,
    pending: BTreeMap<usize, Arc<Notify>>,
    growing: BTreeMap<usize, RequestProgressUpdater>,
    pub forced: usize,

    pub parked: usize,
    feedback: bool,
    windows: BTreeMap<usize, u64>,
    seq: u64,
}
fn binding(id: usize) -> ExecutionBinding {
    ExecutionBinding {
        source_id: "offline".into(),
        tenant_id: "tracelab".into(),
        workspace_id: id.to_string(),
        session_id: id.to_string(),
        actor_uid: format!("sim-{id}"),
        epoch: 1,
    }
}
impl Native {
    pub fn new(cap: usize, feedback: bool) -> Result<Self> {
        let cfg = ThunderAgentConfig {
            buffer_per_program: 0,
            scheduler_interval_seconds: 0.05,
            session_retention_seconds: 300.,
            resume_timeout_seconds: 10.,
            acting_token_weight: 1.,
            acting_decay_tau_seconds: 1.,
            ..Default::default()
        };
        cfg.validate()?;
        Ok(Self {
            state: State::new(cfg),
            capacities: WorkerCapacitySnapshot::new([(WORKER, cap)]),
            epoch: Instant::now(),
            pending: BTreeMap::new(),
            growing: BTreeMap::new(),
            forced: 0,
            parked: 0,
            feedback,
            windows: BTreeMap::new(),
            seq: 0,
        })
    }

    fn publish(&mut self, id: usize, t: u64, state: SandboxState) -> Result<()> {
        let wall = chrono::DateTime::from_timestamp_nanos(t as i64);
        self.seq += 1;
        self.state.update_execution_state(
            SandboxStateUpdate {
                protocol_version: 1,
                binding: binding(id),
                sequence: self.seq,
                observed_at: wall,
                ttl_ms: 5000,
                state,
                estimated_return_ms: 0,
            },
            self.epoch + Duration::from_nanos(t),
            wall,
        )?;
        Ok(())
    }

    pub fn request(&mut self, id: usize, n: usize, t: u64, first: bool) -> Result<bool> {
        if first {
            self.state
                .register_execution_binding(binding(id), self.epoch + Duration::from_nanos(t))?;
        }
        if self.windows.remove(&id).is_some() {
            self.publish(id, t, SandboxState::RunningFast)?;
        }
        let (progress, update) = RequestProgress::new(n);
        let key = id.to_string();
        let req = RequestRegistration::new(key.clone(), key.clone(), n, progress, false);
        let notice =
            self.state
                .register(req, &self.capacities, self.epoch + Duration::from_nanos(t))?;
        ensure!(self.growing.insert(id, update).is_none());
        match self.state.wait_status(&key, &notice) {
            WaitStatus::Waiting => {
                self.pending.insert(id, notice);

                Ok(false)
            }
            WaitStatus::Released(Some(WORKER)) => Ok(true),
            _ => anyhow::bail!("worker mismatch"),
        }
    }
    pub fn tick(&mut self, t: u64) -> Result<()> {
        if t.is_multiple_of(2_000_000_000) {
            for (&id, &start) in &self.windows.clone() {
                if t - start < 600_000_000_000 {
                    self.publish(id, t, SandboxState::Parked)?;
                } else {
                    self.publish(id, t, SandboxState::RunningFast)?;
                    self.windows.remove(&id);
                }
            }
        }
        self.forced += self
            .state
            .reconcile(&self.capacities, self.epoch + Duration::from_nanos(t))
            .forced_resumes;
        Ok(())
    }

    pub fn released(&mut self) -> Result<Vec<usize>> {
        let mut ready = vec![];
        for (&id, notice) in &self.pending {
            match self.state.wait_status(&id.to_string(), notice) {
                WaitStatus::Released(Some(WORKER)) => ready.push(id),
                WaitStatus::Waiting => (),
                _ => anyhow::bail!("lost registration"),
            }
        }
        for id in &ready {
            self.pending.remove(id);
        }

        Ok(ready)
    }
    pub fn sent(&mut self, id: usize, t: u64) {
        self.state.on_event(
            ClassifyEvent::Sent {
                request_id: id.to_string(),
                worker: WORKER,
            },
            &self.capacities,
            self.epoch + Duration::from_nanos(t),
        );
    }
    pub fn progress(&self, id: usize, n: usize) {
        self.growing[&id].update_context_tokens(n);
    }
    pub fn complete(
        &mut self,
        id: usize,
        n: usize,
        t: u64,
        last: bool,
        turn_end: bool,
    ) -> Result<()> {
        let now = self.epoch + Duration::from_nanos(t);
        let key = id.to_string();
        self.state.on_event(
            ClassifyEvent::Completed {
                request_id: key.clone(),
                worker: WORKER,
                context_tokens: Some(n),
            },
            &self.capacities,
            now,
        );
        self.growing.remove(&id);
        if last {
            // End notification is sent only after the last real decode. It never runs on the engine.
            let end = format!("final-{id}");
            let req = RequestRegistration::new(
                end.clone(),
                key.clone(),
                0,
                RequestProgress::new(0).0,
                true,
            );
            let notice = self.state.register(req, &self.capacities, now)?;
            ensure!(matches!(
                self.state.wait_status(&end, &notice),
                WaitStatus::Released(_)
            ));
            self.state.on_event(
                ClassifyEvent::Completed {
                    request_id: end,
                    worker: WORKER,
                    context_tokens: None,
                },
                &self.capacities,
                now,
            );
            ensure!(!self.state.programs.contains_key(&key));
            self.state.retire_execution_binding(&key)?;
        } else if self.feedback && turn_end {
            self.parked += 1;
            self.windows.insert(id, t);
            self.publish(id, t, SandboxState::Parked)?;
        }
        Ok(())
    }
    pub fn finished(&self) -> Result<()> {
        ensure!(
            self.pending.is_empty()
                && self.state.requests.is_empty()
                && self.state.programs.is_empty()
        );
        ensure!(self.windows.is_empty());
        Ok(())
    }
}
