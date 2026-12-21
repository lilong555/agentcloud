"""Verify an authenticated Qwen4 stream without exporting endpoint, prompt or output."""

import json
import os
from pathlib import Path
import time
import urllib.parse
import urllib.request

MODEL = "Qwen4-35B-A3B"


def credentials():
    base, key = json.loads(os.environ["AGENTCLOUD_ONLINE_QWEN4"])
    addr = urllib.parse.urlsplit(base)
    if (
        addr.scheme != "https"
        or not addr.hostname
        or addr.username
        or addr.query
        or not key
    ):
        raise ValueError("invalid inference credentials")
    return base.rstrip("/"), key


def probe():
    base, key = credentials()
    opener = urllib.request.build_opener(NoRedirect)

    def call(path, data=None):
        req = urllib.request.Request(
            base + path,
            data,
            headers={
                "Authorization": "Bearer " + key,
                "Content-Type": "application/json",
            },
        )
        return opener.open(req, timeout=90)

    with call("/models") as stream:
        model = next(d for d in json.load(stream)["data"] if d["id"] == MODEL)
    payload = dict(
        model=MODEL,
        stream=True,
        stream_options={"include_usage": True},
        temperature=0,
        reasoning_effort="none",
        max_tokens=24,
        messages=[
            dict(
                role="user",
                content="修复折扣计算与购物车汇总错误，覆盖小数舍入与多件商品，保留现有4项测试。",
            )
        ],
    )
    t = time.monotonic()
    first = usage = finish = None
    done = False
    with call("/chat/completions", json.dumps(payload).encode()) as stream:
        for line in stream:
            if not line.startswith(b"data:"):
                continue
            data = line[5:].strip()
            if data == b"[DONE]":
                done = True
                break
            event = json.loads(data)
            if event.get("model") != MODEL:
                raise ValueError("model identity mismatch")
            usage = event.get("usage") or usage
            for choice in event["choices"]:
                if choice["delta"].get("content") and first is None:
                    first = time.monotonic() - t
                finish = choice.get("finish_reason") or finish
    if not (done and first and usage and usage["completion_tokens"] and finish):
        raise ValueError("incomplete model stream")
    return dict(
        model=MODEL,
        context=model.get("max_model_len"),
        first_text_s=first,
        elapsed_s=time.monotonic() - t,
        finish=finish,
        input_tokens=usage["prompt_tokens"],
        output_tokens=usage["completion_tokens"],
        done=True,
    )


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


if __name__ == "__main__":
    root = Path("artifacts/online")
    root.mkdir(parents=True, exist_ok=True)
    try:
        data = probe()
    except Exception as exc:
        data = dict(failed=type(exc).__name__, status=getattr(exc, "code", None))
    print(json.dumps(data))
    (root / "preflight.json").write_text(json.dumps(data, indent=2) + "\n")
    raise SystemExit(int("failed" in data))
