"""Isolated x86 Substrate, Go coordinator and remote Qwen4. No mock fallback."""

from contextlib import contextmanager
import datetime as dt
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import threading
import time

from bench.online.qwen import MODEL, credentials
from bench.postgres import connection, execute
from bench.worker_readiness import placement_capacity
from runtime.client import Client, CloudError

OUT = Path("artifacts/online")
CLIENT = Path("artifacts/substrate/client")
ACTOR_BYTES = 896 * 2**20
TTL = 30


def require(cond, why):
    if not cond:
        raise RuntimeError(why)


def save(file, row):
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(
        json.dumps(row, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    )


def stamp(t):
    return dt.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(5)


class Workers:
    def __init__(self, folder, actor_bytes=ACTOR_BYTES):
        self.actor_bytes = actor_bytes
        self.file = folder / "workers.jsonl"
        self.ready = threading.Event()
        self.slots = 0

    def consume(self, process):
        workers = {}
        with self.file.open("w", buffering=1) as out:
            for line in process.stdout:
                row = json.loads(line)
                if "worker_inventory" in row:
                    if len(workers) == 2 and set(workers) == set(
                        row["worker_inventory"]
                    ):
                        if all(
                            x and x["total_slots"] == x["available_slots"]
                            for x in workers.values()
                        ):
                            self.slots = sum(x["total_slots"] for x in workers.values())
                            self.ready.set()
                    workers = {}
                elif (
                    row.get("worker_pool") == "agentcloud"
                    and row.get("worker_namespace") == "agentcloud"
                ):
                    cap = placement_capacity(
                        row,
                        dict(
                            actor_memory_bytes=self.actor_bytes,
                            actor_cpu_millicores=200,
                        ),
                    )
                    workers[row["worker_name"]] = cap
                    record = dict(
                        at=row["at"],
                        worker_name=row["worker_name"],
                        assignments={
                            "actorAssignments": [
                                dict(
                                    actorUid=a.get("actorUid")
                                    or a.get("actor", {}).get("uid"),
                                    resources={
                                        "memoryBytes": a.get("resources", {}).get(
                                            "memoryBytes"
                                        )
                                    },
                                )
                                for a in row["assignments"].get("actorAssignments", [])
                            ]
                        },
                        sample=row["observation"],
                        capacity=cap,
                        allocated=row["worker_allocated"],
                    )
                    print(json.dumps(record), file=out)


def cleanup(client, temp, path):
    objects = {}
    evidence = []
    for s in client.call("GET", "/v1/sessions")["sessions"]:
        actor = s["actor"]
        if actor.get("uid"):
            objects[actor["uid"]] = dict(
                name=actor["name"], kind="actor", uid=actor["uid"]
            )
        for r in s["lifecycle"].values():
            m = r.get("manifest") or {}
            if m.get("retained_tag_uid"):
                objects[m["retained_tag_uid"]] = dict(
                    name=m["retained_tag"], kind="tag", uid=m["retained_tag_uid"]
                )
        evidence.append(
            dict(
                session=s["session_id"],
                uid=s.get("actor_uid"),
                state=s["state"],
                epoch=s["epoch"],
                fidelity=s["actual_fidelity"],
                watermark=s["receipt_watermark"],
                tools=len(s["tools"]),
                tool_clock=[
                    {
                        k: t.get(k)
                        for k in (
                            "receipt_seq",
                            "epoch",
                            "status",
                            "started_at",
                            "finished_at",
                        )
                    }
                    for t in s["tools"].values()
                ],
                admissions=[
                    {
                        k: r.get(k)
                        for k in (
                            "kind",
                            "status",
                            "requested_at",
                            "ready_at",
                            "capacity_wait_ms",
                            "attempt_count",
                        )
                    }
                    for r in s["admissions"].values()
                ],
                lifecycle=[
                    dict(
                        id=k,
                        status=v["status"],
                        action=v["action"],
                        epoch=v["epoch"],
                        fidelity=(v.get("manifest") or {}).get("fidelity"),
                    )
                    for k, v in s["lifecycle"].items()
                ],
            )
        )
    save(path / "sessions.json", evidence)
    objfile = temp / "cleanup.json"
    save(objfile, list(objects.values()))
    with (path / "cleanup.jsonl").open("w") as log:
        subprocess.run(
            ["artifacts/substrate/bench-cleanup", "--objects", str(objfile)],
            stdout=log,
            check=True,
            timeout=150,
        )


@contextmanager
def coordinator(
    folder,
    detached,
    *,
    ttl_only=False,
    queued_inference=False,
    native=None,
    model_timeout=100,
    request_only_url=None,
    actor_bytes=ACTOR_BYTES,
    slots=2,
):
    folder.mkdir(parents=True, exist_ok=True)
    require(not (native and request_only_url), "ambiguous model path")
    base, key = (
        (request_only_url, "")
        if request_only_url
        else (native.front, "")
        if native
        else credentials()
    )
    admin = os.environ["AGENTCLOUD_TEST_PG_ADMIN"]
    db = "online_" + secrets.token_hex(6)
    token = secrets.token_hex(24)
    client = Client("http://127.0.0.1:18103", token, timeout=100)
    workers = Workers(folder, actor_bytes)
    with (
        tempfile.TemporaryDirectory() as temp,
        (Path(temp) / "server.log").open("w") as log,
    ):
        env = dict(
            os.environ,
            AGENTCLOUD_TOKENS=token
            + ("=tenant-a" if native or request_only_url else "=online"),
            AGENTCLOUD_DATABASE_URL=connection(admin, db),
            AGENTCLOUD_RUNTIME_TOKEN=(CLIENT / "runtime-token").read_text().strip(),
            AGENTCLOUD_MODEL_URL=base,
            AGENTCLOUD_MODEL_API_KEY=key,
        )
        env.pop("AGENTCLOUD_ONLINE_QWEN4", None)
        cmd = [
            "bin/agentcloud",
            "serve",
            "--listen",
            "127.0.0.1:18103",
            "--backend",
            "substrate",
            "--actor-template",
            "agentcloud-matrix",
            "--data-dir",
            temp,
            "--model-concurrency",
            "8",
            "--model-timeout",
            f"{model_timeout}s",
            "--turn-idle-ttl",
            f"{TTL}s",
            "--substrate-ca",
            str(CLIENT / "ca.pem"),
            "--substrate-token-file",
            str(CLIENT / "token"),
            "--substrate-client-cert",
            str(CLIENT / "router-cert.pem"),
            "--substrate-client-key",
            str(CLIENT / "router-key.pem"),
        ]
        if detached:
            cmd.append("--external-suspended-inference")
        if ttl_only:
            cmd.append("--turn-idle-ttl-only")
        if queued_inference:
            cmd.append("--external-queued-inference")
        if native:
            env.update(
                AGENTCLOUD_DYNAMO_CONTROL_URL=native.control,
                AGENTCLOUD_DYNAMO_TOKEN=native.token,
            )
            cmd.append("--enable-experiment-controls")
        execute(admin, "CREATE DATABASE " + db)
        process = probe = reader = None
        online = False
        try:
            process = subprocess.Popen(cmd, stdout=log, stderr=log, env=env)
            for _ in range(150):
                require(process.poll() is None, "coordinator exited before readiness")
                try:
                    caps = client.call("GET", "/v1/capabilities")
                    require(
                        caps["execution_backend"] == "substrate"
                        and caps["journal_backend"] == "postgresql"
                        and not caps["autonomous_scheduler_enabled"],
                        "unexpected controller",
                    )
                    online = True
                    if request_only_url:
                        require(
                            not caps["execution_feedback"],
                            "unexpected execution bridge",
                        )
                    if native:
                        require(
                            caps["execution_feedback"]
                            and caps["experiment_controls_enabled"],
                            "missing native bridge",
                        )
                    break
                except OSError:
                    time.sleep(0.1)
            require(online, "coordinator readiness timeout")
            probe = subprocess.Popen(
                ["artifacts/substrate/bench-worker-probe"],
                stdout=subprocess.PIPE,
                text=True,
                env={
                    k: v
                    for k, v in os.environ.items()
                    if k != "AGENTCLOUD_ONLINE_QWEN4"
                },
            )
            reader = threading.Thread(
                target=workers.consume, args=(probe,), daemon=True
            )
            reader.start()
            require(
                workers.ready.wait(120) and workers.slots == slots,
                f"expected {slots} idle native slots, observed {workers.slots}",
            )
            yield client
        finally:
            try:
                if online:
                    cleanup(client, Path(temp), folder)
            finally:
                if probe:
                    stop(probe)
                if reader:
                    reader.join(5)
                if process:
                    stop(process)
                execute(admin, "DROP DATABASE " + db + " WITH (FORCE)")


def wait_state(c, sid, allowed, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        s = c.session(sid)
        require(s["state"] != "RECOVERY_REQUIRED", "unresolved effect or lifecycle")
        if s["state"] in allowed:
            return s
        time.sleep(0.07)
    raise TimeoutError("waiting for " + str(allowed))


def create(c, sid, *, queued_inference=False, group="", require_identity=False):
    accepted = c.call(
        "POST",
        "/v1/sessions",
        dict(
            session_id=sid,
            workspace_id=sid,
            actor_name="ac-" + sid,
            mode="external",
            profile="coding",
            ablation_group=group,
        ),
    )
    if queued_inference and accepted["state"] == "WAITING_CAPACITY":
        require(
            accepted["gate"] == "CLOSED" and accepted["mode"] == "external",
            "unsafe initial wait",
        )
        if (not group and not require_identity) or accepted.get("actor_uid"):
            return accepted
    return wait_state(c, sid, {"RUNNING"})


def resume(c, sid, s, *, timeout=120):
    if s["state"] == "SUSPENDED":
        c.call(
            "POST",
            c.path(sid) + "/return-demand",
            dict(operation_id="back-" + str(s["epoch"]), expected_epoch=s["epoch"]),
        )
        ready = wait_state(c, sid, {"RUNNING"}, timeout=timeout)
        require(
            ready["epoch"] == s["epoch"] + 1
            and ready["actual_fidelity"] == "MEMORY"
            and ready["actor_uid"] == s["actor_uid"],
            "memory restore identity",
        )
        return ready
    return s


def idle(c, sid, epoch, phase, turn_id):
    # Multiple short turns may run in one epoch. The last model request
    # identifies the turn and remains stable on an HTTP retry.
    return c.call(
        "POST",
        c.path(sid) + "/idle-window",
        dict(
            expected_epoch=epoch,
            operation_id="think-" + turn_id,
            phase=phase,
            ttl_ms=600000,
        ),
    )


def invoke(
    c,
    sid,
    epoch,
    request,
    messages,
    limit,
    *,
    tools=None,
    capture=None,
    token_ids=None,
    terminal=False,
    on_dispatch=None,
    timeout=110,
    poll_interval=0.045,
):
    payload = dict(
        model=MODEL,
        messages=messages,
        stream=True,
        stream_options={"include_usage": True},
        reasoning_effort="none",
        temperature=0,
        max_tokens=limit,
    )
    if tools:
        payload["tools"] = tools
    if token_ids is not None:
        payload.pop("reasoning_effort")
        payload["nvext"] = {"token_data": token_ids}
    if terminal:
        c.call(
            "POST",
            c.path(sid) + "/requests",
            dict(logical_request_id=request, payload=payload, terminal_turn=True),
        )
    else:
        c.request(sid, request, payload)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = c.get_request(sid, request)
        if on_dispatch and r["status"] == "DISPATCHING":
            on_dispatch()
        if r["status"] == "COMPLETED":
            receipt = c.claim(sid, request, epoch)
            out = receipt["result"]
            choice = out["choices"][0]
            require(
                receipt["claimed_epoch"] == epoch
                and out["model"] == MODEL
                and choice["finish_reason"]
                and r.get("first_token_at")
                and out["usage"]["completion_tokens"] > 0,
                f"incomplete SSE response: finish={choice.get('finish_reason')}, first_kind={r.get('first_token_kind')}, usage={bool(out.get('usage'))}",
            )
            if capture is not None:
                capture.append(choice["message"].get("content") or "")
            return dict(
                first=stamp(r["first_token_at"]),
                kind=r["first_token_kind"],
                sent=stamp(r["dispatched_at"]),
                done=stamp(r["updated_at"]),
                attempt=r["attempt_id"],
                finish=choice["finish_reason"],
                prompt=out["usage"]["prompt_tokens"],
                output=out["usage"]["completion_tokens"],
            )
        require(
            r["status"] in ("PENDING", "DISPATCHING"),
            "Qwen request failed: " + r["status"],
        )
        time.sleep(poll_interval)
    raise TimeoutError("upstream completion timeout")


def memory(c, sid, epoch, initial=False, *, mib=16):
    if initial:
        source = Path("bench/workloads/actor_mix.py").read_text()
        r = c.tool(
            sid, epoch, "install", "file_write", path="actor_mix.py", content=source
        )
        require(r["status"] == "COMPLETED", "probe installation")
    require(mib in {16, 64}, "unsupported working set")
    cmd = "python3 actor_mix.py " + (
        f"start --memory-mib {mib}" if initial else "proof"
    )
    r = c.tool(sid, epoch, "proof-" + str(epoch), "shell", command=cmd)
    require(r["status"] == "COMPLETED" and r["result"]["exit_code"] == 0, "probe read")
    proof = json.loads(r["result"]["stdout"])
    require(proof["heap_bytes"] == mib * 2**20, "working set mismatch")
    return [proof[k] for k in ("nonce", "heap_sha256", "pid", "ast_identity")]


def smoke():
    sid = "turn-" + secrets.token_hex(4)
    folder = OUT / "smoke"
    with coordinator(folder, True) as c:
        s = create(c, sid)
        epoch = s["epoch"]
        before = memory(c, sid, epoch, True)
        msgs = [
            dict(
                role="user",
                content="修复折扣计算与购物车汇总错误，覆盖小数舍入与多件商品，保留现有4项测试。",
            )
        ]
        first = invoke(c, sid, epoch, sid + "-model", msgs, 48)
        idle(c, sid, epoch, "START", sid + "-model")
        start = time.monotonic()
        s = wait_state(c, sid, {"SUSPENDED"}, 75)
        elapsed = time.monotonic() - start
        require(
            elapsed >= TTL - 0.5 and s["manifest"]["fidelity"] == "MEMORY",
            "unexpected timer or fidelity",
        )
        idle(c, sid, epoch, "END", sid + "-model")
        follow = invoke(c, sid, epoch, sid + "-follow", msgs, 48)
        require(c.session(sid)["state"] == "SUSPENDED", "inference forced a resume")
        try:
            c.tool(sid, epoch, "denied", "file_write", path="closed", content="denied")
        except CloudError as exc:
            require(exc.code == "admission_closed", "unexpected gate response")
        else:
            raise RuntimeError("tool bypassed gate")
        t = time.monotonic()
        ready = wait_state(c, sid, {"RUNNING"})
        require(
            ready["epoch"] == epoch + 1
            and ready["actual_fidelity"] == "MEMORY"
            and "denied" not in ready["tools"],
            "gated write or resume identity",
        )
        restore = time.monotonic() - t
        require(memory(c, sid, ready["epoch"]) == before, "lost memory continuity")
        c.lifecycle(sid, "suspend", ready["epoch"], "terminal")
        save(
            folder / "smoke.json",
            dict(
                status="passed",
                model=MODEL,
                first=first,
                detached=follow,
                ttl=TTL,
                idle_to_committed_s=elapsed,
                resume_ready_s=restore,
                ram_match=True,
                write_fenced=True,
            ),
        )
    print("MEMORY + Qwen4 smoke passed", flush=True)


if __name__ == "__main__":
    smoke()
