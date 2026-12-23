"""Run on the model host. Compare each sized request with the deployed tokenizer."""

import json
from pathlib import Path
import urllib.request
from bench.online.triad.prompt import render, token_hash, BASE


def verify(sessions, namespace="independent-tokenizer"):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for case in sessions:
        for j, call in enumerate(case["calls"] + [[BASE]]):
            tokens, content = render(namespace, case["sid"], j, call[0])
            post = dict(
                model="Qwen4-35B-A3B",
                messages=[dict(role="user", content=content)],
                chat_template_kwargs=dict(reasoning_effort="off"),
            )
            request = urllib.request.Request(
                "http://127.0.0.1:18440/tokenize",
                json.dumps(post).encode(),
                {"Content-Type": "application/json"},
            )
            with opener.open(request, timeout=45) as response:
                deployed = json.load(response)["tokens"]
            if tokens != deployed or len(tokens) != call[0]:
                raise ValueError("host tokenizer differs")
            print(case["sid"], j, len(tokens), token_hash(tokens), flush=True)


if __name__ == "__main__":
    cohorts = json.loads(Path(__file__).with_name("workload.json").read_bytes())
    verify([case for name in sorted(cohorts) for case in cohorts[name]])
