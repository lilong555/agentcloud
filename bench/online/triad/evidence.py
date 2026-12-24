"""Export an offline-verifiable subset of the validated, payload-free receipts."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
from statistics import mean
import tempfile
import zipfile

from bench.online.live import require, save, stamp
from bench.online.triad import (
    audit,
    compare,
    crosscheck,
    denominators,
    design,
    plan,
    repeatability,
)


def read(path):
    return json.loads(path.read_bytes())


def table(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def device_totals(path, z):
    """Include warmups, retirement, gaps and all groups for an additional global check."""
    first = last = None
    errors = samples = 0
    with gzip.open(path / "service.jsonl.gz") as f:
        for row in map(json.loads, f):
            if "error" in row:
                errors += 1
                continue
            first = first or row
            last = row
            samples += 1
    requests = [
        x
        for k in z.namelist()
        if k.endswith("/engine/upstream.jsonl")
        for x in map(json.loads, z.read(k).splitlines())
    ]
    expected = {
        "request_queue_time_seconds_count": len(requests),
        "prompt_tokens_total": sum(x["prompt"] for x in requests),
        "generation_tokens_total": sum(x["output"] for x in requests),
    }
    delta = {k: last[k] - first[k] - v for k, v in expected.items()}
    return dict(expected, samples=samples, sampling_errors=errors, unassigned=delta)


def renewal(events, sid, start, arrival, dispatch, end):
    """Attribute only the same session's journal entries to this return interval."""
    times = [
        (stamp(row[1]), row[4])
        for row in events
        if row[2] == sid and row[4] in ("signal.applied", "signal.pending")
    ]
    pending = [
        t for t, kind in times if start <= t < dispatch and kind == "signal.pending"
    ]
    resumed = [
        t for t, kind in times if arrival <= t < end and kind == "signal.applied"
    ]
    return dict(
        pending_idle=sum(t < arrival for t in pending),
        pending_reentry=sum(t >= arrival for t in pending),
        first_pending_since_end_s=min(pending) - start if pending else None,
        last_pending_from_arrival_s=max(pending) - arrival if pending else None,
        first_applied_from_arrival_s=min(resumed) - arrival if resumed else None,
    )


def footprint(z, spec, rows):
    """Before-return charges are point samples, separate from accumulated capacity."""
    root = "triad/" + spec["folder"] + "/"
    tasks = [
        json.loads(z.read(key))
        for key in z.namelist()
        if key.startswith(root + "tt") and key.endswith(".json")
    ]
    # Only the union of the affected calls is exported, together with the
    # matched controls. Offset and first-fragment clocks use the same origin.
    by_index = {t["index"]: t for t in tasks}
    events = (
        list(map(json.loads, z.read(root + "events.jsonl").splitlines()))
        if spec["cohort"] == "core" and spec["arm"] == "J"
        else []
    )
    for r in rows:
        task = by_index[r["session"]]
        request = task["requests"][r["call"]]
        sent = request["sent"]
        r["turn_to_dispatch_s"] = sent - task["turns"][r["turn"]]["arrival"]
        turn = task["turns"][r["turn"]]
        if r["trigger"] == "return" and turn["gap_ms"] > 600000:
            snapshot = task["turns"][r["turn"] - 1].get("before_return") or {}
            r["long_return"] = dict(
                arm=spec["arm"],
                session=r["session"],
                turn=r["turn"],
                call=r["call"],
                gap_ms=turn["gap_ms"],
                actor=r["actor"],
                program_before=snapshot.get("program_present"),
                state_before=snapshot.get("state"),
                fresh_before=snapshot.get("fresh"),
                program_after=(request["after"] or {}).get("program_present"),
                admission_ms=r["gate_ms"],
                ttft_s=r["ttft"],
                resumed_in_turn="resume_start" in turn,
                ram_match=turn.get("ram_match"),
                **renewal(
                    events,
                    task["session"],
                    task["turns"][r["turn"] - 1]["end"],
                    turn["arrival"],
                    sent,
                    turn["end"],
                ),
            )
    final = [t["requests"][-1] for t in tasks]
    snaps = [
        u["before_return"]
        for t in tasks
        for u in t["turns"]
        if u.get("before_return") and u["before_return"]["program_present"]
    ]
    returns = [u for t in tasks for u in t["turns"][1:]]
    required = [u for u in returns if u["gap_ms"] >= 1500]
    require(
        len(snaps) == spec["programs"]
        and spec["before_return"] == (0 if spec["arm"] == "B0" else len(required)),
        "inconsistent return state denominator",
    )
    last = max(t["completed"] for t in tasks)
    return dict(
        snapshot_baseline=sum(s["baseline_tokens"] for s in snaps) if snaps else None,
        snapshot_charged=sum(s["logical_budget_tokens"] for s in snaps)
        if snaps
        else None,
        snapshot_suspended=sum(s["state"] == "SUSPENDED" for s in snaps)
        if snaps
        else None,
        snapshot_parked=sum(s["state"] == "PARKED" for s in snaps) if snaps else None,
        long_returns=sum(u["gap_ms"] > 600000 for u in returns),
        setup_mean_s=mean(t["setup_end"] - t["setup_start"] for t in tasks),
        rpc_steps=sum(len(r["steps"]) for t in tasks for r in t["requests"]),
        retire_sent_before_end=sum(r["sent"] < last for r in final),
        retire_delays=sum((r["admission_ms"] or 0) >= 100 for r in final)
        if spec["arm"] != "B0"
        else None,
    )


def batch_row(z, entry):
    s = entry["summary"]
    rows = entry["rows"]
    engine = s["service"]
    counters = engine["deltas"]
    events = s["events"] or {}
    pending = events.get("pending_by_phase", {})
    direct = [r for r in rows if r["trigger"] != "auto"]
    out = {
        k: s[k]
        for k in (
            "run",
            "folder",
            "case",
            "slot",
            "cohort",
            "arm",
            "seed",
            "mean_step",
            "slots",
            "actor_mib",
            "capacity",
            "short_timeout",
            "count",
            "elapsed",
            "models",
            "retire",
            "ordinary_prompt",
            "ordinary_output",
            "windows_min",
            "calls_per_s",
            "max_lag",
            "late_first",
            "retries",
            "restores",
            "suspends",
            "pressure",
            "tools",
            "deleted",
            "admitted_ge100",
            "direct_ge100",
            "pause_events",
            "before_return",
            "programs",
            "idle_discount",
            "max_post_inference_waiting",
            "max_other_open",
        )
    }
    out.update(
        business=len(rows),
        direct=len(direct),
        direct_tools=sum(r["kind"] == "tool_arguments" for r in direct),
        output_capped=sum(r["finish"] == "length" for r in rows),
        tool_finishes=sum(r["finish"] == "tool_calls" for r in rows),
        stop_finishes=sum(r["finish"] == "stop" for r in rows),
        output_p50=audit.quantile([r["output"] for r in rows], 0.50),
        output_p95=audit.quantile([r["output"] for r in rows], 0.95),
        feedback_events=sum(events.get("signals", {}).values()) if events else None,
        pending_final=pending.get("during_final", 0) if events else None,
        pending_business=pending.get("business", 0) if events else None,
        pending_other=pending.get("other_teardown", 0) if events else None,
        binding_pending=events.get("binding_pending"),
        **footprint(z, s, rows),
        **s["resource"],
        apc_hits=counters["prefix_cache_hits_total"],
        apc_queries=counters["prefix_cache_queries_total"],
        preemptions=counters["num_preemptions_total"],
        spec_accepted=counters.get("spec_decode_num_accepted_tokens_total"),
        spec_draft=counters.get("spec_decode_num_draft_tokens_total"),
        service_gap_s=engine["sample_gap_s"],
        busy=engine["sampled_busy"],
        queued=engine["sampled_waiting"],
        peak_queue=engine["peak_sample"]["num_requests_waiting"],
        peak_kv=engine["peak_sample"]["kv_cache_usage_perc"],
    )
    for k in ("queue_time", "decode_time", "prefill_time"):
        out["engine_" + k + "_s"] = (
            engine["sums"]["request_" + k + "_seconds_sum"] / s["models"]
        )
    for field in (
        "users",
        "initial",
        "returning",
        "turns",
        "session_s",
        "active_s",
        "initial_wait_s",
        "resume_wait_s",
        "all_calls",
        "gate",
    ):
        for key in ("mean", "p50", "p95", "max"):
            prefix = "gate_ms" if field == "gate" else field
            out[prefix + "_" + key] = (s[field] or {}).get(key)
    for k, v in s["user_goodput_min"].items():
        out["goodput_" + k] = v
    for k in ("to_dispatch", "router_s", "upstream_s", "gate_ms"):
        out["direct_" + k] = (
            mean(r[k] for r in direct) if direct[0][k] is not None else None
        )
    return out


def delayed_trios(groups):
    """Return the union of delayed request identities, including their faster counterparts."""
    for name, block in sorted(groups.items()):
        for trio in zip(*(block[a] for a in plan.ARMS), strict=True):
            if max(r["gate_ms"] for r in trio[1:]) < 100:
                continue
            x = trio[0]
            out = dict(
                case=name,
                session=x["session"],
                call=x["call"],
                turn=x["turn"],
                trigger=x["trigger"],
                prompt=x["prompt"],
            )
            for arm, r in zip(plan.ARMS, trio, strict=True):
                for key in (
                    "gate_ms",
                    "ttft",
                    "turn_to_dispatch_s",
                    "to_dispatch",
                    "post_inference_waiting",
                    "other_open",
                    "actor",
                ):
                    out[arm + "_" + key] = r[key]
                out[arm + "_full_turn_s"] = next(
                    y["turn_s"]
                    for y in block[arm]
                    if (y["session"], y["turn"]) == (r["session"], r["turn"])
                    and y["turn_s"] is not None
                )
            yield out


def inventory(path, report, blocks, seen):
    payload = read(path / "verified.json")
    manifest = payload["manifest"]
    run = manifest["run"]
    require(
        run == str(report["run"])
        and manifest["commit"] == report["commit"]
        and report["cleanup"] == "passed"
        and report["stage"] == "replay"
        and manifest["sha"] == plan.DIGEST
        and payload["metrics"] == audit.file_hash(path / "service.jsonl.gz")
        and payload["receipts"] == "sha256:" + audit.file_hash(path / "receipts.zip")
        and payload["receipts"] == read(path / "artifact.json")[0]["digest"],
        "receipt provenance or cleanup",
    )
    rows = []
    with zipfile.ZipFile(path / "receipts.zip") as z:
        runtime = {
            k: v
            for k, v in payload["runtime"].items()
            if k not in ("collected", "health_log_sha256")
        }
        build = json.loads(z.read("provenance.json"))
        engine = dict(
            runtime=runtime,
            wheel=manifest["wheel"],
            upstream=build["upstream_commit"],
            wheel_sha256=build["wheel_sha256"],
            overlay=build["overlay_manifest_sha256"],
            core=build["core_sha256"],
        )
        for item, planned in zip(payload["results"], report["arms"], strict=True):
            s = item["summary"]
            require(
                s["folder"] == planned["folder"]
                and not planned["failures"]
                and not planned["pending"]
                and planned["fully_auditable"]
                and planned["observed"] == planned["planned"]
                and planned["direct_observed"] == s["users"]["n"]
                and planned["direct_over300s"] == s["late_first"]
                and len(item["first_blocks"]) == s["count"] + 1
                and seen.isdisjoint(item["first_blocks"]),
                "eligibility or cache overlap",
            )
            seen.update(item["first_blocks"])
            if s["case"] not in {"pilot", "aa"}:
                key = "long" if s["case"].startswith("long-") else s["case"]
                group = blocks.setdefault(key, {})
                require(s["arm"] not in group, "duplicate batch arm")
                group[s["arm"]] = item["rows"]
            rows.append(batch_row(z, item))
        identity = dict(
            run=run,
            case=manifest["case"],
            commit=manifest["commit"],
            attempt=manifest["attempt"],
            artifact=payload["receipts"],
            service_sha256=payload["metrics"],
            cleanup=report["cleanup"],
            runner={k: v for k, v in payload["runner"].items() if k != "access"},
            python=manifest["python"],
            totals=device_totals(path, z),
        )
    return engine, identity, rows


def extract(paths, population_path, parity_path, out, partial=False):
    """Run with archives on the data host. No prompts or raw logs enter the output."""
    paths = sorted(paths, key=lambda p: int(p.name.rsplit("-", 1)[-1]))
    out.mkdir(parents=True, exist_ok=True)
    groups = {}
    identities = []
    rows = []
    failed = []
    seen = set()
    good = []
    pilot = aa = engine = None
    for path in paths:
        report = denominators.inventory(path)
        if report["conclusion"] != "success":
            failed.append(report)
            continue
        current, metadata, flat = inventory(path, report, groups, seen)
        engine = engine or current
        require(engine == current, "runtime drift")
        identities.append(metadata)
        rows.extend(flat)
        if report["case"] == "pilot":
            require(pilot is None, "multiple calibration inputs")
            pilot = design.freeze(read(path / "verified.json"))
            require(pilot == read(plan.FREEZE), "wrong calibration")
        elif report["case"] == "aa":
            require(aa is None, "duplicate A/A")
            aa = repeatability.characterize(read(path / "verified.json"))
        else:
            good.append(path)
            continue
        for (_, arm, _, source), x in zip(
            crosscheck.recompute(path), flat, strict=True
        ):
            require(
                arm == x["arm"]
                and source["users"]["p95"] == x["users_p95"]
                and source["ordinary"] == x["business"]
                and source["restores"] == x["restores"]
                and source["gate"] == x["admitted_ge100"]
                and source["windows_min"] == x["windows_min"],
                "repeatability mismatch",
            )
    require(pilot and (aa or partial), "missing calibration or A/A")
    with tempfile.TemporaryDirectory() as folder:
        bundle = Path(folder)
        result = compare.render([p / "verified.json" for p in good], bundle, partial)
        raw = crosscheck.check_report(good, bundle, not partial)
        (out / "direct.csv").write_bytes((bundle / "direct.csv").read_bytes())
    all_arms = Counter(x["case"] for x in rows)
    require(all_arms["pilot"] == 3 and (partial or all_arms["aa"] == 9), "case count")
    table(out / "batches.csv", rows)
    if "long" in groups:
        table(
            out / "returns.csv",
            [
                r["long_return"]
                for a in plan.ARMS
                for r in groups["long"][a]
                if "long_return" in r
            ],
        )
    delays = list(delayed_trios(groups))
    if delays:
        table(out / "delays.csv", delays)
    else:
        (out / "delays.csv").write_text("case,session,call,turn,trigger,prompt\n")
    save(
        out / "sources.json",
        dict(
            engine=engine,
            attempts=identities,
            failed=failed,
            parity=read(parity_path),
            population=read(population_path),
            unique_first_blocks=len(seen),
            independently_checked=raw,
            direct_sha256=result["direct_sha256"],
        ),
    )
    save(
        out / "contrasts.json",
        dict(
            main=result["main"],
            repeatability=aa,
            long_sensitivity=result.get("long_sensitivity"),
            history={
                label: {k: v for k, v in block.items() if k != "paired"}
                for label, block in result.get("natural", {}).items()
            },
        ),
    )
    print(
        "Arms",
        len(rows),
        "delayed triplets",
        len(delays),
        "failed attempts",
        len(failed),
        raw,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", type=Path, nargs="+")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--population", type=Path, required=True)
    parser.add_argument("--parity", type=Path, required=True)
    parser.add_argument(
        "--partial", action="store_true", help="allow missing secondary blocks"
    )
    args = parser.parse_args()
    extract(args.inputs, args.population, args.parity, args.out, args.partial)
