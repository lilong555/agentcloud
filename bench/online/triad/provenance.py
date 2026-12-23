"""Collect an allowlist of runtime settings, without service credentials or URLs."""

import ast
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request


def snapshot(log):
    # The running endpoint publishes the resolved block size for the hybrid model.
    with urllib.request.urlopen(
        "http://127.0.0.1:18440/metrics", timeout=4
    ) as response:
        lines = response.read().decode().splitlines()
    cache = next(line for line in lines if line.startswith("vllm:cache_config_info{"))
    kv = dict(re.findall(r'(\w+)="([^"]*)"', cache))
    keys = "block_size enable_prefix_caching kv_cache_size_tokens kv_cache_max_concurrency num_gpu_blocks mamba_block_size gpu_memory_utilization".split()
    published = {k: kv[k] for k in keys}
    with log.open(errors="replace") as f:
        header = f.read(256 * 1024)
    args = re.search(r"non-default args: (\{.*\})", header)[1]
    important = "dtype max_model_len tensor_parallel_size enable_expert_parallel max_num_seqs max_num_batched_tokens enable_prefix_caching enable_chunked_prefill scheduling_policy block_size gpu_memory_utilization".split()
    settings = {}
    for k in important:
        match = re.search(r"'" + k + r"': ('\w+'|True|False|[0-9.]+)(?:,|\})", args)
        settings[k] = ast.literal_eval(match[1]) if match else None
    scheduler = log.parent / "rt/vllm-workspace/vllm/vllm/config/scheduler.py"
    source = scheduler.read_bytes()
    default = re.search(rb'policy: SchedulerPolicy = "(\w+)"', source)[1].decode()
    engine = re.search(r"Initializing a V1 LLM engine \(([^)]+)\)", header)[1]
    mtp = re.search(
        r"SpeculativeConfig\(method='(\w+)'.*?num_spec_tokens=(\d+)\)", header
    )
    hardware = subprocess.check_output(["npu-smi", "info"], text=True, timeout=15)
    chips = re.findall(r"\|\s+\d+\s+(Ascend\S*)\s+\|\s*(\w+)", hardware)
    npu_version = re.search(r"npu-smi (\S+)", hardware)[1]
    with urllib.request.urlopen("http://127.0.0.1:18440/v1/models", timeout=5) as f:
        catalog = json.load(f)["data"]
    model = next(x for x in catalog if x["id"] == "Qwen4-35B-A3B")
    return dict(
        collected=time.time(),
        engine=engine,
        name=model["id"],
        max_len=model["max_model_len"],
        config=settings,
        scheduler_default=default,
        scheduler_sha256=hashlib.sha256(source).hexdigest(),
        cache=published,
        mtp=mtp.groups() if mtp else None,
        chips=chips,
        driver=npu_version,
        health_log_sha256=hashlib.sha256(hardware.encode()).hexdigest(),
    )


if __name__ == "__main__":
    print(json.dumps(snapshot(Path(sys.argv[1])), sort_keys=True))
