//! Isolated native admission replay with the Dynamo Mocker engine.
extern crate self as dynamo_kv_router;
mod native;
pub use native::{plugins, protocols};
mod adapter;

use aisimulate_core::engine::{
    Backend, Command, CommandResult, EngineConfig, EngineFactory, Request, TimingModelConfig,
    generalized::{EngineIdentity, PassId, SchedulerCommand},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{cmp::Reverse, collections::BinaryHeap, env, fs, io, num::NonZeroU32};
use uuid::Uuid;

const BLOCK: usize = 16;
const TICK: u64 = 50_000_000;
const MS: f64 = 1_000_000.;

#[derive(Deserialize)]
struct Program {
    id: String,
    calls: Vec<Call>,
}
#[derive(Deserialize)]
struct Call {
    prompt: usize,
    blocks: Vec<u32>,
    output: usize,
    gap_ns: Option<u64>,
    turn_end: bool,
}
impl Call {
    fn tokens(&self) -> Vec<u32> {
        self.blocks
            .iter()
            .flat_map(|&label| std::iter::repeat_n(label, BLOCK))
            .take(self.prompt)
            .collect()
    }
}
#[derive(Default, Serialize)]
struct Step {
    chain: usize,
    turn: usize,
    prompt: usize,
    output: usize,
    arrival: u64,
    sent: u64,
    first: Option<u64>,
    done: u64,
    cached: usize,
    generated: usize,
}
#[derive(Default, Serialize)]
struct Run {
    arm: String,
    cap: usize,
    concurrency: usize,
    steps: Vec<Step>,
    duration: u64,
    prefill: u64,
    preemptions: u64,
    peak_blocks: u64,

    parked: usize,
    forced: usize,
    queued: usize,
    completed: usize,
    finished: usize,
}
#[derive(Clone, Copy, Default)]
struct Cursor {
    turn: usize,
    step: usize,
}
type Events = BinaryHeap<Reverse<(u64, usize)>>;

fn run(programs: &[Program], order: &[usize], arm: &str, cap: usize, width: usize) -> Result<Run> {
    ensure!(width > 0 && width <= order.len() && cap > 0 && cap.is_multiple_of(BLOCK));
    let mut ids = order.to_vec();
    ids.sort_unstable();
    ids.dedup();
    ensure!(ids.len() == order.len() && ids.last().unwrap() < &programs.len());
    let mut n = 0;
    for &i in order {
        let calls = &programs[i].calls;
        ensure!(!calls.is_empty());
        for (j, c) in calls.iter().enumerate() {
            ensure!(c.output > 0 && c.prompt > 0 && c.prompt + c.output <= cap);
            ensure!(c.blocks.len() == c.prompt.div_ceil(BLOCK));
            ensure!(c.gap_ns.is_none() == (j + 1 == calls.len()));

            n += 1;
        }
    }
    ensure!(matches!(arm, "D" | "E"));
    let mut port = adapter::Native::new(cap, arm == "E")?;
    let mut engine = EngineFactory::new(EngineConfig {
        block_size: BLOCK,
        num_gpu_blocks: cap / BLOCK,
        max_num_seqs: 2,
        max_num_batched_tokens: 4096,
        enable_prefix_caching: true,
        enable_chunked_prefill: true,
        timing_model: TimingModelConfig::Polynomial,
        ..EngineConfig::for_backend(Backend::Vllm)
    })?
    .build(EngineIdentity::new(0), NonZeroU32::new(1).unwrap())?;
    let mut result = Run {
        arm: arm.into(),
        cap,
        concurrency: width,
        ..Default::default()
    };
    let mut cursors = vec![Cursor::default(); order.len()];
    let mut arrivals = Events::new();
    for i in 0..width {
        arrivals.push(Reverse((0, i)));
    }
    let mut next = width;
    let mut tick = TICK;
    let mut pass: Option<(u64, PassId, f64)> = None;
    let mut now = 0;
    let mut stuck = 0;
    let mut pressure = 0;
    let mut ready = Vec::new();
    while result.completed < n {
        let finish = pass.map_or(u64::MAX, |p| p.0);
        let arrival = arrivals.peek().map_or(u64::MAX, |e| e.0.0);
        let t = tick.min(arrival).min(finish);
        ensure!(t >= now && t < 604_800_000_000_000, "nonconvergence at {t}");
        stuck = if t == now { stuck + 1 } else { 0 };
        ensure!(stuck < 1000, "engine stalled");
        now = t;
        if t == finish {
            let (_, id, end) = pass.take().unwrap();
            for rank in engine.complete_pass(id, end)?.effects.by_rank {
                let effect = rank.effects;
                let metrics = effect.metrics;
                ensure!(metrics.active_blocks + metrics.inactive_blocks <= metrics.total_blocks);
                result.peak_blocks = result
                    .peak_blocks
                    .max(metrics.active_blocks + metrics.inactive_blocks);
                result.prefill += effect.forward_pass_metrics.sum_prefill_tokens;
                result.preemptions = result.preemptions.max(metrics.preemptions_total);
                for output in effect.outputs {
                    let key = output.request_id.as_u128() as usize;
                    let slot = key >> 32;
                    let idx = slot - 1;
                    let cur = &mut cursors[idx];
                    let r = &mut result.steps[cur.step];
                    ensure!((key & 0xffff_ffff) == cur.turn + 1 && !output.rejected && r.done == 0);
                    if let Some(hit) = output.cached_tokens {
                        ensure!(hit <= r.prompt && r.first.is_none());
                        r.cached = hit;
                    }
                    if output.token_id.is_some() {
                        r.first.get_or_insert(t);
                        r.generated += 1;
                        port.progress(idx, r.prompt + r.generated);
                    }
                    if output.completed {
                        ensure!(r.first.is_some() && r.generated == r.output);
                        r.done = t;
                        result.completed += 1;
                        let c = &programs[order[idx]].calls[cur.turn];
                        port.complete(idx, r.prompt + r.output, t, c.gap_ns.is_none(), c.turn_end)?;
                        if let Some(gap) = c.gap_ns {
                            cur.turn += 1;
                            arrivals.push(Reverse((t + gap, idx)));
                        } else {
                            result.finished += 1;
                            if next < order.len() {
                                arrivals.push(Reverse((t, next)));
                                next += 1;
                            }
                        }
                    }
                }
            }
        }
        // Completion can release queued requests before the next heartbeat.
        if t == tick {
            port.tick(t)?;
            tick += TICK;
        }
        ready.extend(port.released()?);
        while arrivals.peek().is_some_and(|r| r.0.0 == t) {
            let Reverse((_, idx)) = arrivals.pop().unwrap();
            let cur = &mut cursors[idx];
            let c = &programs[order[idx]].calls[cur.turn];
            cur.step = result.steps.len();
            result.steps.push(Step {
                chain: order[idx],
                turn: cur.turn,
                prompt: c.prompt,
                output: c.output,
                arrival: t,
                ..Default::default()
            });
            let admitted = port.request(idx, c.prompt, t, cur.turn == 0)?;
            if admitted {
                ready.push(idx);
            } else {
                result.queued += 1;
            }
        }
        for idx in ready.drain(..) {
            let cur = &cursors[idx];
            let p = &programs[order[idx]];
            let c = &p.calls[cur.turn];
            let uid = Uuid::from_u128((((idx + 1) as u128) << 32) | (cur.turn + 1) as u128);
            let req = Request {
                request_id: uid,
                tokens: c.tokens(),
                max_output_tokens: c.output,
                output_token_ids: None,
                session_id: Some(p.id.clone()),
                images: vec![],
                kv_hint: None,
            };
            let effects = engine.apply_command_effects(
                SchedulerCommand::new(0, Command::Submit(req)),
                t as f64 / MS,
            )?;
            ensure!(effects.by_rank[0].effects.result == CommandResult::Submitted(uid));
            result.steps[cur.step].sent = t;
            port.sent(idx, t);
        }
        if pass.is_none() && engine.is_ready() {
            let start = engine.execute_pass(t as f64 / MS)?.context("no pass")?;
            pressure += start
                .by_rank
                .iter()
                .map(|r| r.effects.pressure_events.len() as u64)
                .sum::<u64>();
            pass = Some((
                (start.end_ms * MS).ceil() as u64,
                start.pass_id,
                start.end_ms,
            ));
        }
        ensure!(
            pass.is_some() || engine.is_drained(),
            "unexpected internal wait"
        );
    }
    ensure!(
        result.completed == result.steps.len()
            && result.finished == order.len()
            && engine.is_drained()
    );
    ensure!(arrivals.is_empty() && pressure == result.preemptions);
    port.finished()?;

    result.parked = port.parked;
    result.forced = port.forced;
    result.duration = now;
    Ok(result)
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    ensure!(
        args.len() == 6,
        "field-replay programs.json order.json arm tokens parallelism"
    );
    let programs: Vec<Program> = serde_json::from_slice(&fs::read(&args[1])?)?;
    let order: Vec<usize> = serde_json::from_slice(&fs::read(&args[2])?)?;
    let log = run(
        &programs,
        &order,
        &args[3],
        args[4].parse()?,
        args[5].parse()?,
    )?;
    serde_json::to_writer(io::stdout().lock(), &log)?;
    Ok(())
}
