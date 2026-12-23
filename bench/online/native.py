"""Pair native ThunderAgent with and without authenticated online Actor feedback."""

from argparse import Namespace
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time

from bench.online import live
from bench.online import context_inputs, flow_inputs
from bench.online.live import require, save
from bench.online.native_worker import (
    LIMIT,
    VOCAB,
    IDS_SHA,
    read_ids,
    text_hash,
    FULL_CAPACITY,
    QUOTA,
)
from bench.online.qwen import MODEL
from bench.online.workloads import digest, messages
from experiments.dynamo.native_mocker import Stack, PYTHON, ROOT, request
from runtime.client import CloudError


@contextmanager
def frontend(folder, capacity, private, original_ids, *, arm=None, short_timeout=False):
    from bench.online.triad import prompt

    triad = original_ids == prompt.PROTOCOL
    require(
        (arm in {"B0", "B1", "J"} if triad else arm is None and not short_timeout),
        "unrecognized frontend policy",
    )
    plain = arm == "B0"
    long_context = triad or original_ids in (
        context_inputs.PROTOCOL,
        flow_inputs.PROTOCOL,
    )
    if triad:
        inputs = prompt.Inventory()
    elif original_ids == flow_inputs.PROTOCOL:
        inputs = flow_inputs.Inventory()
    elif long_context:
        inputs = {k: v["ids"] for k, v in context_inputs.load().items()}
    else:
        inputs = read_ids(original_ids, capacity in (FULL_CAPACITY, QUOTA))
    folder.mkdir(parents=True, exist_ok=True)
    ledger = (folder / "upstream.jsonl").resolve()
    ledger.write_text("")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp)
        stack = Stack(
            Namespace(
                port=18080,
                control_port=18081,
                runtime_dir=path,
                request_only=plain,
                soft_affinity=triad,
                max_model_len=context_inputs.WINDOW if long_context else 8192,
                kv_cache_block_size=context_inputs.BLOCK if long_context else 16,
            ),
            path,
        )

        def worker(model, env):
            # Both directions bypass the bootstrap tokenizer. Dynamo validates
            # nvext.token_data against this bound and receives predecoded text.
            cfg = json.loads((model / "config.json").read_text())
            save(model / "config.json", dict(cfg, vocab_size=VOCAB))
            policy = path / "thunderagent.yaml"
            if plain:
                policy.unlink()
            elif triad:
                params = (
                    (
                        "  parameters:\n    resume_timeout_seconds: 10.0\n"
                        "    scheduler_interval_seconds: 0.05\n"
                    )
                    if short_timeout
                    else ""
                )
                policy.write_text(
                    "request_classifier:\n  type: thunderagent\n"
                    + params
                    + "worker_selection:\n  aggregated: thunderagent\n"
                )
            else:
                policy.write_text(
                    policy.read_text().replace(
                        "acting_decay_tau_seconds: 100.0",
                        "acting_decay_tau_seconds: 1.0",
                    )
                )
            env = dict(
                env,
                PYTHONPATH=str(ROOT) + os.pathsep + env["PYTHONPATH"],
                AGENTCLOUD_ONLINE_QWEN4=private,
                AGENTCLOUD_ONLINE_IDS=original_ids,
            )
            env.pop("AGENTCLOUD_DYNAMO_TOKEN", None)
            return (
                "worker",
                [
                    str(PYTHON),
                    "-u",
                    "-m",
                    "bench.online.native_worker",
                    str(model),
                    str(ledger),
                    str(capacity),
                ],
                env,
            )

        try:
            os.environ["AGENTCLOUD_DYNAMO_TOKEN"] = secrets.token_hex(32)
            stack.start(worker)
            os.environ.pop("AGENTCLOUD_DYNAMO_TOKEN")
            if triad:
                cmd = stack.commands[0]["command"]
                require(("--router-policy-config" in cmd) != plain, "wrong classifier")
                save(
                    folder / "route.json",
                    dict(
                        arm=arm,
                        kv_mode=cmd[cmd.index("--router-mode") + 1],
                        policy=(path / "thunderagent.yaml").read_text()
                        if not plain
                        else None,
                        affinity=cmd[cmd.index("--router-session-affinity-mode") + 1],
                        ttl=int(
                            cmd[cmd.index("--router-session-affinity-ttl-secs") + 1]
                        ),
                        capacity=capacity,
                    ),
                )
            if plain:
                import socket

                with socket.socket() as sock:
                    require(
                        sock.connect_ex(("127.0.0.1", 18081)) != 0, "control port open"
                    )
                print(
                    "Dynamo default KV router ready without program control", flush=True
                )
                yield stack, inputs, ledger
                return
            status, caps = stack.control_call("capabilities")
            require(
                status == 200
                and all(
                    caps[k]
                    for k in (
                        "trusted_bindings",
                        "native_frontend",
                        "admission_history",
                        "execution_feedback",
                        "binding_finalization",
                    )
                )
                and caps["classifier_count"] == 1
                and caps["active_bindings"] == 0,
                "classifier readiness",
            )
            print("Native classifier and restricted Qwen worker ready", flush=True)
            yield stack, inputs, ledger
        except Exception:
            # Never upload worker logs, control receipts, private endpoints or credentials.
            for file in path.glob("*.log"):
                for line in file.read_text(errors="replace").splitlines()[-60:]:
                    if line.strip().startswith(
                        (
                            "KeyError:",
                            "ValueError:",
                            "TypeError:",
                            "ModuleNotFoundError:",
                            "ImportError:",
                            "AttributeError:",
                            "RuntimeError:",
                        )
                    ):
                        if not any(
                            x in line.lower()
                            for x in (
                                "http://",
                                "https://",
                                "lease",
                                "bearer",
                                "credential",
                                "secret",
                            )
                        ):
                            print(file.stem, line[:180])
            raise
        finally:
            os.environ.pop("AGENTCLOUD_DYNAMO_TOKEN", None)
            stack.close()


def match_stream(ledger, index, key, content, row):
    entries = [json.loads(line) for line in ledger.read_text().splitlines()]
    require(len(entries) == index + 1, "one upstream call per inference")
    upstream = entries[index]
    require(
        upstream["prompt_sha256"] == key
        and upstream["text_sha256"] == text_hash(content)
        and all(upstream[k] == row[k] for k in ("prompt", "output", "finish")),
        "Qwen/Dynamo stream mismatch",
    )


def preflight(stack, inputs, ledger):
    msgs = messages("he-0", 0)
    key = digest("he-0", msgs)
    code, result = request(
        stack.front,
        "/v1/chat/completions",
        dict(
            model=MODEL,
            messages=msgs,
            nvext={"token_data": inputs[key]},
            max_tokens=LIMIT,
            temperature=0,
        ),
        headers={
            "X-Dynamo-Session-ID": "online-probe",
            "X-Dynamo-Session-Final": "true",
        },
        timeout=95,
    )
    require(code == 200, f"frontend HTTP {code}")
    choice = result["choices"][0]
    usage = result["usage"]
    match_stream(
        ledger,
        0,
        key,
        choice["message"]["content"],
        dict(
            prompt=usage["prompt_tokens"],
            output=usage["completion_tokens"],
            finish=choice["finish_reason"],
        ),
    )
    print("Dynamo to Qwen token and content checks passed", flush=True)


def native(c, sid):
    return c.call("GET", c.path(sid) + "/native")


def budget_receipt(snapshot):
    """The online gate and the artifact auditor consume the same projection."""
    row = {
        key: snapshot[key]
        for key in (
            "program_present",
            "state",
            "sequence",
            "fresh",
            "phase",
            "lifecycle",
            "baseline_tokens",
            "logical_budget_tokens",
            "execution_multiplier",
        )
    }
    # The Go uint64 session counter uses omitempty for zero.
    row["session_active_requests"] = snapshot.get("session_active_requests", 0)
    return row


def verify_budget(snapshot, state, multiplier):
    base = snapshot["baseline_tokens"]
    return (
        snapshot.get("program_present") is True
        and snapshot["phase"] == "Acting"
        and snapshot["lifecycle"] == "Active"
        and base
        and snapshot.get("session_active_requests") == 0
        and snapshot["state"] == state
        and snapshot["fresh"] == bool(state)
        and (snapshot["sequence"] > 0) == bool(state)
        and snapshot["execution_multiplier"] == multiplier
        and snapshot["logical_budget_tokens"] == int(base * multiplier)
    )


def observe(c, actor, report, label, state, multiplier):
    if report["group"] == "D":
        state, multiplier = None, 1.0
    deadline = time.monotonic() + 7
    while True:
        receipt = native(c, actor["session_id"])
        snapshot = budget_receipt(receipt["snapshot"])
        binding = receipt["binding"]
        require(
            binding["actor_uid"] == actor["actor_uid"]
            and binding["epoch"] == actor["epoch"]
            and binding["session_id"] == actor["session_id"]
            and receipt["binding_generation"],
            "native binding",
        )
        if verify_budget(snapshot, state, multiplier):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"{label}: phase={snapshot['phase']} state={snapshot['state']} weight={snapshot['execution_multiplier']} budget={snapshot['logical_budget_tokens']}"
            )
        time.sleep(0.06)
    report["states"][label] = snapshot
    print(report["group"], label, report["states"][label], flush=True)
    return dict(
        receipt["binding"],
        registration_generation=receipt["binding_generation"],
        protocol_version=1,
    )


def call_model(c, actor, source, turn, terminal, inputs, ledger, previous, report):
    sid, epoch = actor["session_id"], actor["epoch"]
    msgs = messages(source, turn)
    key = digest(source, msgs)
    output = []
    observation = {"waiting_seen": False, "reasoning": None}

    def sample():
        if observation["reasoning"] is not None:
            return
        try:
            snap = native(c, sid)["snapshot"]
        except CloudError as exc:
            # DISPATCHING is persisted before the lease registration RPC.
            if exc.code == "native_observation_unavailable":
                return
            raise
        if snap.get("session_waiting_requests"):
            observation["waiting_seen"] = True
        elif (
            snap["phase"] == "Reasoning"
            and snap["lifecycle"] == "Active"
            and snap.get("session_active_requests")
        ):
            require(
                snap["baseline_tokens"]
                and snap["logical_budget_tokens"] == snap["baseline_tokens"],
                "discounted reasoning",
            )
            observation["reasoning"] = {
                k: snap[k]
                for k in (
                    "baseline_tokens",
                    "logical_budget_tokens",
                    "state",
                    "execution_multiplier",
                )
            }

    row = live.invoke(
        c,
        sid,
        epoch,
        sid + "-" + source + "-" + str(turn),
        msgs,
        LIMIT,
        capture=output,
        token_ids=inputs[key],
        terminal=terminal,
        on_dispatch=None if terminal else sample,
    )
    match_stream(ledger, previous + len(report["calls"]), key, output[0], row)
    snap = native(c, sid)["snapshot"]
    matches = [
        x
        for x in snap.get("admission_history", [])
        if x["client_request_id"] == row["attempt"]
    ]
    require(
        len(matches) == 1 and matches[0]["wait_ms"] >= 0,
        "missing or repeated Rust admission",
    )
    if terminal:
        current = c.session(sid)
        require(
            current.get("dynamo_finalized_epoch") == epoch
            and current["dynamo_finalized"]
            and not snap["program_present"]
            and not snap.get("session_active_requests")
            and snap["final_events"] > 0,
            "native FINAL",
        )
    report["calls"].append(
        dict(
            **row,
            source=source,
            turn=turn,
            terminal=terminal,
            admission_ms=matches[0]["wait_ms"],
            epoch=epoch,
            submitted_in=actor["state"],
            **observation,
        )
    )
    print(
        report["group"],
        source,
        turn,
        actor["state"],
        "matched admission and stream",
        flush=True,
    )


def trial(stack, inputs, ledger, group, previous, folder):
    report = dict(group=group, states={}, calls=[])
    sid = "online-" + secrets.token_hex(4)
    peer, other = sid + "-peer", sid + "-other"
    with live.coordinator(folder, True, queued_inference=True, native=stack) as c:
        actor = live.create(c, sid, group=group)
        before = live.memory(c, sid, 1, True)
        live.create(c, other, group=group)
        call_model(c, actor, "he-0", 0, False, inputs, ledger, previous, report)
        original = observe(c, actor, report, "running", "RUNNING_FAST", 1)
        live.idle(c, sid, 1, "START", sid + "-turn")
        observe(c, actor, report, "idle", "PARKED", 0.1)
        # This real third admission on two slots drives the pressure reclaim.
        waiting = live.create(c, peer, group=group, queued_inference=True)
        # FINAL bypasses normal budget admission. The competing call must be
        # ordinary, followed by a distinct real request that retires its program.
        call_model(c, waiting, "he-1", 0, False, inputs, ledger, previous, report)
        admitted = live.wait_state(c, peer, {"RUNNING"})
        demand = admitted["admissions"]["initial"]
        require(demand["attempt_count"] >= 2, "missing real capacity rejection")
        report["queue"] = dict(
            attempts=demand["attempt_count"],
            ready=live.stamp(demand["ready_at"]),
            dispatched_before_ready=report["calls"][-1]["sent"]
            < live.stamp(demand["ready_at"]),
        )
        call_model(c, admitted, "he-2", 0, True, inputs, ledger, previous, report)
        sleeping = live.wait_state(c, sid, {"SUSPENDED"})
        require(
            sleeping["manifest"]["fidelity"] == "MEMORY"
            and any(k.startswith("turn-pressure-") for k in sleeping["lifecycle"]),
            "pressure MEMORY",
        )
        observe(c, sleeping, report, "suspended", "SUSPENDED", 0)
        live.idle(c, sid, 1, "END", sid + "-turn")
        call_model(c, sleeping, "he-0", 1, False, inputs, ledger, previous, report)
        require(
            report["calls"][-1]["reasoning"],
            "missing in-flight detached reasoning receipt",
        )
        require(c.session(sid)["state"] == "SUSPENDED", "inference woke Actor")
        observe(c, sleeping, report, "detached", "SUSPENDED", 0)
        c.lifecycle(peer, "suspend", 1, "peer-complete")
        try:
            c.tool(sid, 1, "blocked", "file_write", path="closed", content="denied")
        except CloudError as exc:
            require(exc.code == "admission_closed", "tool fence")
        else:
            raise RuntimeError("sleeping write accepted")
        ready = live.wait_state(c, sid, {"RUNNING"})
        require(
            ready["epoch"] == 2
            and ready["actor_uid"] == actor["actor_uid"]
            and ready["actual_fidelity"] == "MEMORY"
            and "blocked" not in ready["tools"]
            and live.memory(c, sid, 2) == before,
            "restored RAM or identity mismatch",
        )
        report.update(ram_match=True, write_fenced=True)
        restored = observe(c, ready, report, "restored", "RUNNING_FAST", 1)
        require(
            restored["registration_generation"] != original["registration_generation"],
            "epoch did not rotate native generation",
        )
        status, denied = stack.control_call("session", original)
        require(
            status == 409 and denied["error"] == "stale_generation",
            "stale binding survived restore",
        )
        report["retired_epoch_rejected"] = True
        report["generation_rotated"] = True
        call_model(c, ready, "he-2", 0, True, inputs, ledger, previous, report)
        for item, epoch in ((sid, 2), (other, 1)):
            c.lifecycle(item, "suspend", epoch, "done")
        # Check after at least one Coordinator refresh of the finalized sessions.
        time.sleep(2.2)
        status, caps = stack.control_call("capabilities")
        require(status == 200 and caps["active_bindings"] == 0, "unretired bindings")
        report["active_bindings"] = caps["active_bindings"]
    save(folder / "trial.json", report)
    return report


def main():
    check = sys.argv[1:] == ["--preflight"]
    folder = live.OUT / ("native-preflight" if check else "native")
    private = os.environ.pop("AGENTCLOUD_ONLINE_QWEN4")
    original_ids = os.environ.pop("AGENTCLOUD_ONLINE_IDS")
    if check:
        with frontend(folder, 8192, private, original_ids) as (stack, inputs, ledger):
            preflight(stack, inputs, ledger)
        return
    trials = []
    for capacity, order in ((8192, "DE"), (320, "ED")):
        root = folder / str(capacity)
        with frontend(root, capacity, private, original_ids) as (stack, inputs, ledger):
            previous = 0
            for group in order:
                data = trial(stack, inputs, ledger, group, previous, root / group)
                data["logical_capacity"] = capacity
                previous += len(data["calls"])
                trials.append(data)
    save(
        folder / "summary.json",
        dict(
            model=MODEL,
            input_ids_sha256=IDS_SHA,
            wheel_run=os.environ["LIFECYCLE_KV_WHEEL_RUN_ID"],
            commit=os.environ["GITHUB_SHA"],
            trials=trials,
            status="passed",
        ),
    )


if __name__ == "__main__":
    main()
