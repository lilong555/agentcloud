"""Read public requests on stdin and emit only their Qwen chat-template token counts."""

import json
import sys
import urllib.request


def main():
    counts = {}
    for digest, msgs in json.load(sys.stdin).items():
        data = json.dumps(
            dict(
                model="Qwen4-35B-A3B",
                messages=msgs,
                chat_template_kwargs={"reasoning_effort": "off"},
            )
        ).encode()
        req = urllib.request.Request(
            "http://127.0.0.1:18440/tokenize",
            data,
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(
            req, timeout=15
        ) as r:
            counts[digest] = json.load(r)["count"]
    print(json.dumps(counts, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
