"""Streaming tokenizer check. Only SHA-256, length and agreement leave the model host."""

import gzip
import hashlib
import json
import struct
import sys
import urllib.request


def export():
    from bench.online import flow_inputs as src

    index = src.load()
    workspaces = [src.workspace(0, i) for i in range(len(src.PANEL["sessions"]))]
    with gzip.GzipFile(fileobj=sys.stdout.buffer, mode="wb", compresslevel=1) as stream:
        for sid in workspaces + [src.PROBE]:
            for row in index[sid]:
                stream.write(
                    (src.compact([row["key"], src.body_for(row)]) + "\n").encode()
                )


def verify():
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with gzip.GzipFile(fileobj=sys.stdin.buffer) as stream:
        for line in stream:
            key, prompt = json.loads(line)
            data = dict(
                **prompt,
                model="Qwen4-35B-A3B",
                chat_template_kwargs=dict(reasoning_effort="off"),
            )
            req = urllib.request.Request(
                "http://127.0.0.1:18440/tokenize",
                data=json.dumps(data).encode(),
                headers={"Content-Type": "application/json"},
            )
            with opener.open(req, timeout=35) as response:
                ids = json.load(response)["tokens"]
            digest = hashlib.sha256(struct.pack(f"<{len(ids)}I", *ids)).hexdigest()
            print(key, len(ids), digest == key, flush=True)
            if digest != key:
                raise ValueError("inconsistent prompt token IDs")


if __name__ == "__main__":
    if sys.argv[1:] == ["export"]:
        export()
    elif sys.argv[1:] == ["verify"]:
        verify()
    else:
        sys.exit("use export or verify")
