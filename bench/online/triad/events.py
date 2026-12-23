"""Retain only clock, operation class and public state from the existing event API."""

from contextlib import contextmanager
import json
import threading
from bench.online.live import require
from runtime.client import Client

VALID = {"RUNNING_FAST", "HEAVY_TOOL", "SUSPENDED", "PARKED", "RESUMING"}


def project(raw):
    kind = raw["kind"]
    record = [raw[k] for k in ("sequence", "at", "session_id")]
    record.extend([raw.get("epoch", 0), kind, raw.get("state")])
    detail = raw.get("detail", "")
    safe = None
    if kind == "signal.applied":
        require(detail in VALID, "unknown feedback")
        safe = detail
    return record + [safe]


@contextmanager
def capture(folder, client):
    other = Client(client.base_url, client.token, timeout=20)
    cursor = 0
    stop = threading.Event()
    failures = []

    def fetch():
        nonlocal cursor
        reply = other.call("GET", "/v1/events?after_seq=" + str(cursor))
        rows = [project(ev) for ev in reply["events"]]
        require(
            [x[0] for x in rows] == list(range(cursor + 1, reply["last_sequence"] + 1)),
            "event gap",
        )
        with (folder / "events.jsonl").open("a") as out:
            for x in rows:
                print(json.dumps(x, separators=(",", ":")), file=out)
        cursor = reply["last_sequence"]

    def collect():
        while not stop.wait(30):
            try:
                fetch()
            except Exception as exc:
                failures.append(type(exc).__name__)

    thread = threading.Thread(target=collect, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(25)
        require(not thread.is_alive(), "event reader stuck")
        fetch()
        print(
            "Coordinator observations",
            cursor,
            "transient read failures",
            len(failures),
            flush=True,
        )
