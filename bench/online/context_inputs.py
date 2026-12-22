"""Rebuild and authenticate the public SWE-Together Qwen4 panel off the serving path."""

import base64
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import struct
import sys
import time
import urllib.request

ROOT = Path("artifacts/long-context")
SOURCES = ROOT / "source"
MANIFEST = Path(__file__).with_name("context_panel.json")
PANEL = json.loads(MANIFEST.read_text())
REVISION = "e9ce8cfcbe2804a959799726f416e63686ea1824"
MODEL_FILES = {
    "encoding_qwen4.py": "eb8360a87317b04d53d219b6fdad84424c97af352f7787ede0148855c4cb439b",
    "tiktoken.model": "0962a705e31bbe4a227efd28017240ad97378a5aeb16ea0fa0b818048dda7315",
    "tokenizer_config.json": "905ca410d792e6ac350c8b3047f49ea51ab5e9a2e83f054226a68cf458112d15",
}
LIMIT = 64
WINDOW = 131072
# Effective attention cache block from vLLM cache_config_info (hybrid model).
BLOCK = 2048
PROTOCOL = "swe-together-128k"
PHASES = ("previous", "return", "retire")


def require(ok, why):
    if not ok:
        raise ValueError(why)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def compact(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def token_hash(ids):
    return sha(struct.pack(f"<{len(ids)}I", *ids))


def get(name, expected, urls):
    path = SOURCES / name
    if path.exists():
        require(sha(path.read_bytes()) == expected, "invalid cached file: " + name)
        return path
    for i in range(3):
        for url in urls:
            try:
                with urllib.request.urlopen(url, timeout=35) as response:
                    data = response.read(8 * 1024 * 1024)
            except OSError:
                continue
            if sha(data) == expected:
                path.write_bytes(data)
                return path
        time.sleep(1 + i)
    raise ValueError("unavailable pinned source: " + name)


def encoder():
    import tiktoken

    files = {
        name: get(
            name,
            digest,
            [
                "https://modelscope.cn/models/Qwen/Qwen4-35B-A3B/resolve/master/"
                + name,
                "https://huggingface.co/Qwen/Qwen4-35B-A3B/resolve/main/" + name,
            ],
        )
        for name, digest in MODEL_FILES.items()
    }
    # The official encoder is imported only after its full SHA-256 check.
    spec = importlib.util.spec_from_file_location(
        "agentcloud_qwen4_encoding", files["encoding_qwen4.py"]
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    ranks = {
        base64.b64decode(t): int(i)
        for t, i in (
            line.split() for line in files["tiktoken.model"].read_bytes().splitlines()
        )
    }
    cfg = json.loads(files["tokenizer_config.json"].read_bytes())[
        "added_tokens_decoder"
    ]
    specials = {
        cfg[str(i)]["content"] if str(i) in cfg else f"<|reserved_token_{i}|>": i
        for i in range(len(ranks), 248320)
    }
    enc = tiktoken.Encoding(
        name="qwen4",
        mergeable_ranks=ranks,
        special_tokens=specials,
        pat_str=r"(?i:'s|'t|'re|'ve|'m|'ll|'d)|[^\r\n\p{L}\p{N}]?[\p{L}\p{M}]+|\p{N}| ?[^\s\p{L}\p{M}\p{N}]+[\r\n]*|\s*[\r\n]+|\s+(?!\S)|\s+",
    )

    class Segments:
        def tokenize_segment(self, text, *, allow_special=False):
            return (
                enc.encode(text, allowed_special="all")
                if allow_special
                else enc.encode_ordinary(text)
            )

        def decode(self, ids, **kwargs):
            return enc.decode(ids, **kwargs)

    return module.Qwen4ChatEncoder(Segments())


def project(messages, *, complete=False):
    """Visible plain-text and tool history only. Never execute historical commands."""
    chat = []
    for i, m in enumerate(messages):
        value = m.get("content", "")
        blocks = value if isinstance(value, list) else []
        text = (
            value
            if isinstance(value, str)
            else "\n".join(b["text"] for b in blocks if b["type"] == "text")
        )
        calls = (
            [b for b in blocks if b["type"] == "tool_use"] or m.get("tool_uses") or []
        )
        if m["role"] == "assistant":
            if not calls and not text.strip():
                continue
            reply = dict(role="assistant", content=text)
            chat.append(reply)
            for j, call in enumerate(calls):
                cid = call.get("id") or f"local-{i}-{j}"
                reply.setdefault("tool_calls", []).append(
                    dict(
                        id=cid,
                        type="function",
                        function=dict(
                            name=call.get("name") or call["tool"],
                            arguments=compact(call["input"]),
                        ),
                    )
                )
                if "output" in call:
                    out = call["output"]
                    if isinstance(out, dict):
                        out = out.get("text", out.get("output"))
                    require(out is not None, "missing embedded result")
                    chat.append(
                        dict(
                            role="tool",
                            tool_call_id=cid,
                            content=out if isinstance(out, str) else compact(out),
                        )
                    )
        else:
            for b in blocks:
                if b["type"] == "tool_result":
                    body = b["content"]
                    if isinstance(body, list):
                        body = "\n".join(
                            x["text"] if x["type"] == "text" else compact(x)
                            for x in body
                        )
                    chat.append(
                        dict(role="tool", tool_call_id=b["tool_use_id"], content=body)
                    )
            if text.strip():
                chat.append(dict(role="user", content=text))
    if complete:
        require(
            chat
            and chat[0]["role"] == "user"
            and chat[-1]["role"] == "assistant"
            and not chat[-1].get("tool_calls"),
            "incomplete turn",
        )
        return chat
    require(
        chat[-1]["role"] == "user"
        and chat[-2]["role"] == "assistant"
        and not chat[-2].get("tool_calls"),
        "return boundary",
    )
    require(
        chat[-3]["role"] in {"tool", "user"} and chat[0]["role"] == "user",
        "prior generation boundary",
    )
    return chat


def schemas(messages):
    seen = {}
    for m in messages:
        for t in m.get("tool_calls", []):
            f = t["function"]
            obj = seen.setdefault(f["name"], {})
            for name, v in json.loads(f["arguments"]).items():
                obj.setdefault(name, set()).add(
                    {
                        str: "string",
                        int: "integer",
                        bool: "boolean",
                        float: "number",
                        list: "array",
                        dict: "object",
                        type(None): "null",
                    }[type(v)]
                )
    return [
        dict(
            type="function",
            function=dict(
                name=name,
                description=None,
                parameters=dict(
                    type="object",
                    properties={
                        k: {"type": next(iter(types))} if len(types) == 1 else {}
                        for k, types in params.items()
                    },
                ),
            ),
        )
        for name, params in seen.items()
    ]


def body(messages):
    # Only names and argument types actually present in this prefix.
    # The endpoint serializes the schema and parses SSE; it executes no tools.
    tools = schemas(messages)
    return (
        dict(messages=messages, tools=tools, tool_choice="auto")
        if tools
        else dict(messages=messages)
    )


def validate(data):
    require(len(PANEL) == len({p["task"] for p in PANEL}) == 16, "panel size")
    require(
        set(data) == {r[phase + "_sha256"] for r in PANEL for phase in PHASES}
        and len(data) == 48,
        "manifest mismatch",
    )
    for r in PANEL:
        for phase in PHASES:
            key = r[phase + "_sha256"]
            entry = data[key]
            ids = entry["ids"]
            require(
                0 < len(ids) <= WINDOW - 1024
                and all(type(x) is int and 0 <= x < 248320 for x in ids)
                and token_hash(ids) == key
                and sha(compact(entry["messages"]).encode()) == r[phase + "_messages"]
                and sha(compact(body(entry["messages"])).encode())
                == r[phase + "_body"],
                "unapproved history or tokens",
            )
            require(
                len(ids)
                == r[
                    {
                        "previous": "before",
                        "return": "tokens",
                        "retire": "retire_tokens",
                    }[phase]
                ],
                "length mismatch",
            )
    return data


def load():
    return validate(json.loads((ROOT / "inputs.json").read_bytes()))


def prepare():
    os.umask(0o077)
    SOURCES.mkdir(exist_ok=True, parents=True)
    enc = encoder()
    output = {}
    for r in PANEL:
        k = r["task"]
        path = get(
            k + ".json",
            r["source_sha256"],
            [
                f"https://raw.githubusercontent.com/Togetherbench/SWE-Together/{REVISION}/tasks/{k}/original_session.json",
                f"https://cdn.jsdelivr.net/gh/Togetherbench/SWE-Together@{REVISION}/tasks/{k}/original_session.json",
            ],
        )
        chat = project(
            json.loads(path.read_bytes())["messages"][: r["message_index"] + 1]
        )
        for phase, messages in zip(PHASES, (chat[:-2], chat, chat[:1]), strict=True):
            ids = enc.render_tokens(
                messages,
                tools=schemas(messages),
                reasoning_effort="off",
                add_generation_prompt=True,
            )
            key = token_hash(ids)

            require(key == r[phase + "_sha256"], "changed phase input")
            require(
                sha(compact(messages).encode()) == r[phase + "_messages"],
                "changed visible input",
            )

            require(key not in output, "ambiguous prompt")
            output[key] = dict(ids=ids, messages=messages)
        print(k, r["before"], r["tokens"], r["retire_tokens"], flush=True)
    (ROOT / "inputs.json").write_text(compact(validate(output)))


if __name__ == "__main__":
    prepare()
