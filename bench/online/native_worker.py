"""Restricted Dynamo token worker for real Qwen4 streams on the reviewed online panel."""

import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys

from bench.online.qwen import MODEL, credentials
from bench.online.workloads import COUNTS, digest, messages

PANEL = (("he-0", 0), ("he-0", 1), ("he-1", 0), ("he-2", 0))
LIMIT = 32
VOCAB = 248320
IDS_SHA = "f3ce264fc8a9c224bbf7924ec38cc63d315e6ca20732e79ffaafa97e93c96ee8"


def prompts():
    return {
        digest(source, msgs): {"messages": msgs}
        for source, turn in PANEL
        for msgs in [messages(source, turn)]
    }


def verified_ids(ids):
    if set(ids) != set(prompts()):
        raise ValueError("unrecognized prompt set")
    for key, tokens in ids.items():
        if len(tokens) != COUNTS[key] or any(
            type(i) is not int or not 0 <= i < VOCAB for i in tokens
        ):
            raise ValueError("invalid input token sequence")
    if len({tuple(seq) for seq in ids.values()}) != len(ids):
        raise ValueError("ambiguous token sequence")
    if text_hash(json.dumps(ids, sort_keys=True)) != IDS_SHA:
        raise ValueError("tokenizer or template differs from the reviewed inputs")
    return ids


def output_ids(choice):
    entries = (choice.get("logprobs") or {}).get("content") or []
    result = []
    for entry in entries:
        label = entry["token"]
        if not label.startswith("token_id:") or not label[9:].isdigit():
            raise ValueError("missing generated token identity")
        token = int(label[9:])
        if not 0 <= token < VOCAB:
            raise ValueError("generated token outside model vocabulary")
        result.append(token)
    return result


def text_hash(content):
    return hashlib.sha256(content.encode()).hexdigest()


async def serve(model_path, ledger, capacity):
    import aiohttp
    from dynamo.llm import (
        ModelInput,
        ModelRuntimeConfig,
        ModelType,
        WorkerType,
        register_model,
    )
    from dynamo.runtime import DistributedRuntime

    base, key = credentials()
    ids = verified_ids(json.loads(os.environ.pop("AGENTCLOUD_ONLINE_IDS")))
    registry = {tuple(v): k for k, v in ids.items()}
    inputs = prompts()

    async def generate(request, context):
        # This worker recognizes exact token sequences only. Never forward
        # caller headers, model options, leases, or arbitrary text to the NPU.
        prompt = registry.get(tuple(request["token_ids"]))
        if not prompt or request["stop_conditions"]["max_tokens"] != LIMIT:
            raise ValueError("unreviewed request")
        payload = dict(
            **inputs[prompt],
            model=MODEL,
            temperature=0,
            max_tokens=LIMIT,
            reasoning_effort="none",
            stream=True,
            stream_options={"include_usage": True},
            logprobs=True,
            return_tokens_as_token_ids=True,
        )
        count = 0
        text = ""
        finish = usage = None
        done = False
        async with client.post(
            base + "/chat/completions",
            json=payload,
            allow_redirects=False,
            headers={"Authorization": "Bearer " + key},
        ) as stream:
            if stream.status != 200:
                raise RuntimeError(f"upstream HTTP {stream.status}")
            async for line in stream.content:
                if not line.startswith(b"data:"):
                    continue
                row = line[5:].strip()
                if row == b"[DONE]":
                    done = True
                    break
                event = json.loads(row)
                if event.get("model") != MODEL:
                    raise ValueError("upstream identity mismatch")
                usage = event.get("usage") or usage
                for choice in event["choices"]:
                    tokens = output_ids(choice)
                    delta = choice["delta"].get("content") or ""
                    count += len(tokens)
                    text += delta
                    finish = choice.get("finish_reason") or finish
                    if tokens or delta:
                        yield {"token_ids": tokens, "text": delta}
        if not (
            done
            and finish in {"stop", "length"}
            and text
            and usage
            and usage["prompt_tokens"] == len(ids[prompt])
            and usage["completion_tokens"] == count
            and 0 < count <= LIMIT
        ):
            raise ValueError(
                f"upstream stream mismatch done={done} finish={finish} count={count}"
            )
        with ledger.open("a") as out:
            print(
                json.dumps(
                    dict(
                        prompt_sha256=prompt,
                        prompt=len(ids[prompt]),
                        output=count,
                        text_sha256=text_hash(text),
                        finish=finish,
                    )
                ),
                file=out,
            )
        yield {"token_ids": [], "text": "", "finish_reason": finish}

    config = ModelRuntimeConfig()
    config.context_length = 8192
    # The logical worker ceiling is a test input, independent of vLLM memory.
    if capacity not in (320, 8192):
        raise ValueError("unknown admission boundary")
    config.total_kv_blocks = capacity // 16
    config.max_num_seqs = 8
    config.kv_event_publishing_enabled = False
    runtime = DistributedRuntime(
        asyncio.get_running_loop(), "file", "tcp", event_plane="zmq"
    )
    endpoint = runtime.endpoint(os.environ["DYN_NAMESPACE"] + ".qwen.generate")
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=85)) as client:
        await register_model(
            ModelInput.Tokens,
            ModelType.Chat,
            endpoint,
            model_path,
            MODEL,
            worker_type=WorkerType.Aggregated,
            kv_cache_block_size=16,
            runtime_config=config,
        )
        await endpoint.serve_endpoint(generate)


if __name__ == "__main__":
    if sys.argv[1:] == ["inputs"]:
        print(json.dumps(prompts()))
    else:
        os.chdir(Path(__file__).resolve().parents[2])
        asyncio.run(serve(sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])))
