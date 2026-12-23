//! Differential admission checks with a single unpinned worker and no execution updates.
#![allow(dead_code, unused_imports)]
extern crate self as dynamo_kv_router;

#[path = "../../../../../experiments/dynamo/field_replay/src/native.rs"]
mod delivery;
pub use delivery::{plugins, protocols};
mod reference {
    include!(concat!(env!("OUT_DIR"), "/reference.rs"));
}

use delivery::request_classifier::execution_feedback::ExecutionBinding;
use plugins::request_classifier::{ClassifyEvent, RequestProgress};
use protocols::WorkerWithDpRank;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
const WORKER: WorkerWithDpRank = WorkerWithDpRank::new(1, 0);

macro_rules! ledger {
    ($state:expr) => {{
        let mut out = BTreeMap::new();
        for (k, v) in &$state.programs {
            out.insert(
                k.clone(),
                (
                    format!("{:?}", v.lifecycle),
                    v.assigned_worker,
                    v.step_count,
                ),
            );
        }
        (format!("{:?}", $state.telemetry()), out)
    }};
}

fn main() {
    use delivery::request_classifier as a;
    use reference::request_classifier as b;
    let mut checks = 0;
    let mut waits = 0;
    let mut releases = 0;
    let mut forced = 0;
    let mut pauses = 0;
    let mut finals = 0;
    for cap in [1148928, 286720, 131072] {
        for seed in 0..32_u64 {
            let original = reference::ThunderAgentConfig::default();
            let delivered = delivery::ThunderAgentConfig::default();
            assert_eq!(
                format!("{original:?}"),
                format!("{delivered:?}").replace("cache_reselect: false, ", "")
            );
            let mut reference = b::scheduler::State::new(original);
            let mut actual = a::scheduler::State::new(delivered);
            let ca = a::capacity::WorkerCapacitySnapshot::new([(WORKER, cap)]);
            let cb = b::capacity::WorkerCapacitySnapshot::new([(WORKER, cap)]);
            let mut now = Instant::now();
            let mut pending = BTreeMap::new();
            let mut active = BTreeMap::new();
            let mut rng = seed + 1;
            for step in 0..210 {
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                let k = format!("ac:{:02}", (rng >> 32) % 24);
                now += if step % 60 == 59 {
                    Duration::from_secs(1801)
                } else {
                    Duration::from_millis(250)
                };
                if step % 5 == 0 || step % 60 == 59 {
                    let x = actual.reconcile(&ca, now);
                    let y = reference.reconcile(&cb, now);
                    assert_eq!((x.changed, x.forced_resumes), (y.changed, y.forced_resumes));
                    forced += x.forced_resumes;
                }
                if !pending.contains_key(&k) && !active.contains_key(&k) && step < 180 {
                    let n = 10000 + ((rng >> 16) % 93000) as usize;
                    let terminal = step % 11 == 0;
                    actual
                        .register_execution_binding(
                            ExecutionBinding {
                                source_id: "runner".into(),
                                tenant_id: "tenant-a".into(),
                                workspace_id: k.clone(),
                                session_id: k.clone(),
                                actor_uid: format!("actor-{k}"),
                                epoch: 1,
                            },
                            now,
                        )
                        .unwrap();
                    let (p, u) = RequestProgress::new(n);
                    let (q, v) = RequestProgress::new(n);
                    let req = format!("attempt-{step}");
                    let x = actual
                        .register(
                            a::scheduler::RequestRegistration::new(
                                req.clone(),
                                k.clone(),
                                n,
                                p,
                                terminal,
                            ),
                            &ca,
                            now,
                        )
                        .unwrap();
                    let y = reference
                        .register(
                            b::scheduler::RequestRegistration::new(
                                req.clone(),
                                k.clone(),
                                n,
                                q,
                                terminal,
                            ),
                            &cb,
                            now,
                        )
                        .unwrap();
                    pending.insert(k.clone(), (req, x, y, u, v, n, terminal));
                }
                for key in pending.keys().cloned().collect::<Vec<_>>() {
                    let (req, x, y, _, _, _, _) = &pending[&key];
                    let xs = actual.wait_status(req, x);
                    let ys = reference.wait_status(req, y);
                    assert_eq!(format!("{xs:?}"), format!("{ys:?}"));
                    if xs == a::scheduler::WaitStatus::Waiting {
                        waits += 1;
                        continue;
                    }
                    assert!(matches!(xs, a::scheduler::WaitStatus::Released(_)));
                    releases += 1;
                    let (req, _, _, u, v, n, terminal) = pending.remove(&key).unwrap();
                    let sent = || ClassifyEvent::Sent {
                        request_id: req.clone(),
                        worker: WORKER,
                    };
                    assert_eq!(
                        actual.on_event(sent(), &ca, now),
                        reference.on_event(sent(), &cb, now)
                    );
                    u.update_context_tokens(n + 241);
                    v.update_context_tokens(n + 241);
                    active.insert(key, (req, n + 241, step + 3, terminal, u, v));
                }
                for key in active.keys().cloned().collect::<Vec<_>>() {
                    if active[&key].2 > step {
                        continue;
                    }
                    let (req, n, _, terminal, _, _) = active.remove(&key).unwrap();
                    let event = || {
                        if step % 17 == 0 {
                            ClassifyEvent::Aborted {
                                request_id: req.clone(),
                                worker: Some(WORKER),
                                error: None,
                            }
                        } else {
                            ClassifyEvent::Completed {
                                request_id: req.clone(),
                                worker: WORKER,
                                context_tokens: Some(n),
                            }
                        }
                    };
                    assert_eq!(
                        actual.on_event(event(), &ca, now),
                        reference.on_event(event(), &cb, now)
                    );
                    if terminal {
                        finals += 1;
                    }
                }
                assert_eq!(
                    ledger!(actual),
                    ledger!(reference),
                    "capacity {cap}, seed {seed}, step {step}"
                );
                checks += 1;
                pauses += usize::from(actual.telemetry().paused_programs > 0);
            }
        }
    }
    assert!(checks > 0 && waits > 0 && releases > 0 && forced > 0 && pauses > 0 && finals > 0);
    println!(
        "{{\"checks\":{checks},\"waiting_observations\":{waits},\"releases\":{releases},\"forced\":{forced},\"steps_with_pauses\":{pauses},\"final_events\":{finals},\"differences\":0}}"
    );
}
