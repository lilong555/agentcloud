"""One bounded reader per run. No request bodies, headers, endpoints or model text."""

import json
from pathlib import Path
import sys
import time
import urllib.request

from bench.online.observe import COUNTERS, fields

COUNTERS.update(
    {
        "request_queue_time_seconds_sum",
        "request_inference_time_seconds_sum",
        "request_prefill_time_seconds_sum",
        "request_decode_time_seconds_sum",
        "time_to_first_token_seconds_sum",
        "spec_decode_num_draft_tokens_total",
        "spec_decode_num_accepted_tokens_total",
        "request_queue_time_seconds_count",
    }
)


def collect(seconds):
    if not (1 <= seconds <= 16000):
        raise ValueError("invalid observation duration")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    end = time.monotonic() + seconds
    while time.monotonic() < end and not Path("STOP").exists():
        t = time.monotonic()
        try:
            with opener.open("http://127.0.0.1:18440/metrics", timeout=2) as reply:
                values = fields(reply.read().decode().splitlines())
        except OSError as exc:
            values = {"error": type(exc).__name__}
        print(json.dumps(dict(at=time.time(), **values)), flush=True)
        time.sleep(max(0, 0.5 + t - time.monotonic()))


if __name__ == "__main__":
    collect(int(sys.argv[1]))
