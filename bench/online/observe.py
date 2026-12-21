"""Read the colocated serving counters. Output only aggregate allowlisted fields."""

import json
import re
import sys
import time
import urllib.request

COUNTERS = {
    "num_requests_running",
    "num_requests_waiting",
    "kv_cache_usage_perc",
    "prefix_cache_queries_total",
    "prefix_cache_hits_total",
    "num_preemptions_total",
    "prompt_tokens_total",
    "generation_tokens_total",
    "request_success_total",
}


def fields(lines):
    values = {}
    for line in lines:
        match = re.match(r"^vllm:(\w+)\{([^}]*)\}\s+(\S+)", line)
        if not match:
            continue
        metric, labels, count = match.groups()
        if metric not in COUNTERS or 'model_name="Qwen4-35B-A3B"' not in labels:
            continue
        if metric == "request_success_total":
            reason = re.search(r'finished_reason="([a-z_]+)"', labels)
            if not reason:
                continue
            metric += "_" + reason[1]
        values[metric] = values.get(metric, 0) + float(count)
    return values


if __name__ == "__main__":
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    deadline = time.monotonic() + min(int(sys.argv[1]), 3600)
    while time.monotonic() < deadline:
        begin = time.monotonic()
        try:
            with opener.open("http://127.0.0.1:18440/metrics", timeout=3) as response:
                values = fields(response.read().decode().splitlines())
        except OSError as exc:
            values = dict(error=type(exc).__name__)
        print(json.dumps(dict(at=time.time(), **values)), flush=True)
        time.sleep(max(0, 1 - time.monotonic() + begin))
