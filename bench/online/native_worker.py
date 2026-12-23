"""Restricted Dynamo token worker for real Qwen4 streams on the reviewed online panel."""

import asyncio
import base64
from contextlib import asynccontextmanager
import hashlib
import json
import lzma
import os
from pathlib import Path
import sys
import time

from bench.online.qwen import MODEL, credentials
from bench.online import context_inputs, flow_inputs
from bench.online.triad import prompt as shape
from bench.online.workloads import COUNTS, FIXED, TOOLS, digest, messages, sequence

PANEL = (("he-0", 0), ("he-0", 1), ("he-1", 0), ("he-2", 0))
LIMIT = 32
VOCAB = 248320
IDS_SHA = "f3ce264fc8a9c224bbf7924ec38cc63d315e6ca20732e79ffaafa97e93c96ee8"
FIELD_SHA = "c292a5b193fdf56ab5867072b176014089a8d628fa3b2650d8a1c6dead68cbac"
FIELD_LIMIT = 64
FULL_CAPACITY = 660673 // 16 * 16
QUOTA = 10240


def prompts(field=False):
    if field:
        return {
            digest(source, msgs): dict(messages=msgs, tools=TOOLS)
            for source in FIXED
            for _, _, msgs, _ in sequence(source)
        }
    return {
        digest(source, msgs): {"messages": msgs}
        for source, turn in PANEL
        for msgs in [messages(source, turn)]
    }


def verified_ids(ids, field=False):
    if set(ids) != set(prompts(field)):
        raise ValueError("unrecognized prompt set")
    for key, tokens in ids.items():
        if (
            not tokens
            or (not field and len(tokens) != COUNTS[key])
            or any(type(i) is not int or not 0 <= i < VOCAB for i in tokens)
        ):
            raise ValueError("invalid input token sequence")
    if len({tuple(seq) for seq in ids.values()}) != len(ids):
        raise ValueError("ambiguous token sequence")
    if text_hash(json.dumps(ids, sort_keys=True)) != (FIELD_SHA if field else IDS_SHA):
        raise ValueError("tokenizer or template differs from the reviewed inputs")
    return ids


def read_ids(value, field):
    if field:
        value = lzma.decompress(base64.b64decode(value, validate=True))
    return verified_ids(json.loads(value), field)


def fragment(delta):
    """Only the real model's nonempty text or argument bytes count for TTFT."""
    if delta.get("content"):
        return "content", delta["content"]
    return "tool_arguments", "".join(
        part.get("function", {}).get("arguments") or ""
        for part in (delta.get("tool_calls") or [])
    )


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


@asynccontextmanager
async def open_stream(post, *, flow):
    """Only retry an explicit pre-stream rejection on this inert replay worker."""
    rejections = []
    for delay in (0, 1, 3) if flow else (0,):
        if delay:
            await asyncio.sleep(delay)
        async with post() as stream:
            if stream.status == 200:
                yield stream, rejections
                return
            if stream.status not in (429, 503) or not flow:
                raise RuntimeError(f"upstream HTTP {stream.status}")
            rejections.append(stream.status)
    raise RuntimeError(f"upstream rejected all attempts: {rejections}")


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
    raw = os.environ.pop("AGENTCLOUD_ONLINE_IDS")
    flow = raw == flow_inputs.PROTOCOL
    triad = raw == shape.PROTOCOL
    long_context = raw == context_inputs.PROTOCOL or flow or triad
    field = capacity in (FULL_CAPACITY, QUOTA) or long_context
    limit = FIELD_LIMIT if field else LIMIT
    if triad:
        inventory = shape.Inventory()
    elif flow:
        inventory = flow_inputs.Inventory()
    elif long_context:
        reviewed = context_inputs.load()
        ids = {k: v["ids"] for k, v in reviewed.items()}
        inputs = {k: context_inputs.body(v["messages"]) for k, v in reviewed.items()}
    else:
        ids = read_ids(raw, field)
        inputs = prompts(field)
    if not flow and not triad:
        registry = {tuple(v): k for k, v in ids.items()}

    async def generate(request, context):
        accepted = time.time()
        # This worker recognizes exact token sequences only. Never forward
        # caller headers, model options, leases, or arbitrary text to the NPU.
        requested = request["stop_conditions"]["max_tokens"]
        fixed = False
        if triad:
            prompt, chat, work = inventory.resolve(
                list(request["token_ids"]), requested
            )
            fixed = work is not None
            if fixed:
                requested = work
        elif flow:
            prompt, chat = inventory.resolve(list(request["token_ids"]), requested)
        else:
            prompt = registry.get(tuple(request["token_ids"]))
            if not prompt or requested != limit:
                raise ValueError("unreviewed request")
            chat = inputs[prompt]
        expected = len(request["token_ids"])
        payload = dict(
            **chat,
            model=MODEL,
            temperature=0,
            max_tokens=requested,
            reasoning_effort="none",
            stream=True,
            stream_options={"include_usage": True},
            logprobs=True,
            return_tokens_as_token_ids=True,
        )
        count = 0
        if fixed:
            payload.update(min_tokens=requested, ignore_eos=True)
        started = time.time()
        first = None
        pending_ids, pending_text = [], ""
        text = ""
        first_kind = None
        finish = usage = None
        done = False

        def post():
            return client.post(
                base + "/chat/completions",
                json=payload,
                allow_redirects=False,
                headers={"Authorization": "Bearer " + key},
            )

        async with open_stream(post, flow=flow or triad) as (stream, rejections):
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
                    kind, delta = fragment(choice["delta"])
                    if delta and first_kind is None:
                        first_kind = kind
                        first = time.time()
                    count += len(tokens)
                    text += delta
                    finish = choice.get("finish_reason") or finish
                    if tokens or delta:
                        if fixed and first is not None and text != delta:
                            # Bound legacy Go SSE framing overhead while forwarding the
                            # first visible chunk immediately and preserving all IDs.
                            pending_ids.extend(tokens)
                            pending_text += delta
                            if len(pending_ids) >= 8:
                                yield {"token_ids": pending_ids, "text": pending_text}
                                pending_ids, pending_text = [], ""
                        else:
                            yield {"token_ids": tokens, "text": delta}
        if pending_ids or pending_text:
            yield {"token_ids": pending_ids, "text": pending_text}
        if not (
            done
            and (finish in {"stop", "length"} or (field and finish == "tool_calls"))
            and text
            and usage
            and usage["prompt_tokens"] == expected
            and usage["completion_tokens"] == count
            and 0 < count <= requested
            and (not fixed or count == requested)
        ):
            raise ValueError(
                f"upstream stream mismatch done={done} finish={finish} count={count} "
                f"expected={expected} actual={(usage or {}).get('prompt_tokens')} text={bool(text)}"
            )
        with ledger.open("a") as out:
            print(
                json.dumps(
                    dict(
                        prompt_sha256=prompt,
                        prompt=expected,
                        output=count,
                        text_sha256=text_hash(text),
                        finish="stop" if finish == "tool_calls" else finish,
                        raw_finish=finish,
                        first_kind=first_kind,
                        **(
                            dict(
                                accepted=accepted,
                                started=started,
                                first=first,
                                finished=time.time(),
                            )
                            if triad
                            else {}
                        ),
                        **(
                            {
                                "pre_stream_rejections": rejections,
                                "cached": (
                                    usage.get("prompt_tokens_details") or {}
                                ).get("cached_tokens"),
                            }
                            if flow or triad
                            else {}
                        ),
                    )
                ),
                file=out,
            )
        yield {
            "token_ids": [],
            "text": "",
            "finish_reason": "stop" if finish == "tool_calls" else finish,
        }

    block_size = context_inputs.BLOCK if long_context else 16
    config = ModelRuntimeConfig()
    config.context_length = context_inputs.WINDOW if long_context else 8192
    # The logical worker ceiling is a test input, independent of vLLM memory.
    if long_context:
        if not (
            context_inputs.WINDOW <= capacity <= 2097152 and capacity % block_size == 0
        ):
            raise ValueError("invalid measured capacity")
    elif capacity not in (320, 8192, QUOTA, FULL_CAPACITY):
        raise ValueError("unknown admission boundary")
    config.total_kv_blocks = capacity // block_size
    config.max_num_seqs = 2 if field else 8
    config.kv_event_publishing_enabled = False
    runtime = DistributedRuntime(
        asyncio.get_running_loop(), "file", "tcp", event_plane="zmq"
    )
    endpoint = runtime.endpoint(os.environ["DYN_NAMESPACE"] + ".qwen.generate")
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=360 if long_context else 85)
    ) as client:
        await register_model(
            ModelInput.Tokens,
            ModelType.Chat,
            endpoint,
            model_path,
            MODEL,
            worker_type=WorkerType.Aggregated,
            kv_cache_block_size=block_size,
            runtime_config=config,
        )
        await endpoint.serve_endpoint(generate)


if __name__ == "__main__":
    if sys.argv[1:] == ["inputs"]:
        print(json.dumps(prompts()))
    elif sys.argv[1:] == ["field-inputs"]:
        print(json.dumps(prompts(True)))
    elif sys.argv[1:] == ["pack"]:
        ids = verified_ids(json.load(sys.stdin), True)
        sys.stdout.write(
            base64.b64encode(
                lzma.compress(json.dumps(ids, sort_keys=True).encode())
            ).decode()
        )
    else:
        os.chdir(Path(__file__).resolve().parents[2])
        asyncio.run(serve(sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])))
