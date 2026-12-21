"""Fixed branches from two published AgentCloud task recordings.

Original user messages and tool results are retained. The released archives
omit full assistant messages; their tool calls are reconstructed as JSON.
"""

import hashlib
import json
from pathlib import Path

from runtime.coding.repository import MODEL_FILES
from runtime.coding.model_agent import TOOLS as CODING_TOOLS


# A declared tool catalogue is also needed for the model server to stream
# tool arguments when a historical function call is part of the prompt.
def schema(name, description, fields):
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {k: {"type": "string"} for k in fields},
                "required": fields,
                "additionalProperties": False,
            },
        },
    }


TOOLS = [
    schema(
        "upload_research_file",
        "上传UTF-8研究资料并由Actor核验文件哈希。",
        ["name", "content"],
    ),
    schema(
        "fetch_research_source",
        "Fetch an explicitly supplied research source and persist its citation in the workspace.",
        ["source"],
    ),
    schema(
        "write_research_report",
        "Write the final report after all supplied sources have been read.",
        ["content"],
    ),
    *CODING_TOOLS,
]


SOURCES = Path("docs/evidence/real-model")
# TraceLab development only. First three distinct session rows with a gap
# in [35,40] seconds before one of their first three user re-entries.
PANEL = (
    ("5b80fdc027c8", 0, 12, 35611000000),
    ("406e455fc4dd", 2, 5, 35268000000),
    ("f1c226e84ad1", 13, 8, 37679000000),
)
RESEARCH = "74bd7470d2c7"
TASK = "修复折扣计算与购物车汇总错误，覆盖小数舍入与多件商品，保留现有4项测试。"
SUITES = {
    "pytest -q",
    "python -m unittest discover -v",
    "python -m unittest -v tests/test_shop.py",
    "python -m unittest discover -s tests -v",
}


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def text(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def research():
    doc = json.loads((SOURCES / f"realmodel-{RESEARCH}/deerflow.json").read_text())
    outputs = [
        (x["tool_name"], json.loads(x["output"]))
        for x in doc["events"]
        if x["event"] == "tool_completed" and x.get("output")
    ]
    upload = outputs[0][1]
    assert sha(upload["content"].encode()) == upload["upload_sha256"]
    report = doc["actor_verification"]["report"]
    prompt = (
        "请自主规划研究任务。先用upload_research_file将以下上传资料原样保存为uploaded-notes.txt："
        + upload["content"]
        + "。并发委托source-a与source-b两个task子Agent抓取各自来源，返回完整原始JSON引用。两个子任务与上传完成后等待全局安全点审核。审核通过后使用write_research_report写中文研究报告，综合两份来源与上传资料，报告引用真实文件路径与来源哈希。最终给出研究结论。"
    )
    stages = []
    for block in (outputs[:1], outputs[1:3], outputs[3:]):
        stages.append([dict(name=name, result=obj) for name, obj in block])
    assert len(outputs) == 4 and stages[-1][0]["result"]["report"] == report
    return prompt, stages + [[]], report


def coding(run):
    doc = json.loads((SOURCES / f"realmodel-{run}/coding.json").read_text())
    steps = [[] for _ in doc["model_requests"]]
    for cmd in doc["after"]["tool_trace"]:
        args = cmd["arguments"]
        if cmd["name"] == "shell":
            if args["command"] not in SUITES:
                raise ValueError("unreviewed command")
        elif (
            cmd["name"] not in ("read_file", "write_file")
            or args["path"] not in MODEL_FILES
        ):
            raise ValueError("unreviewed file operation")
        steps[cmd["turn"]].append(cmd)
    assert not steps[-1] and all(steps[:-1])
    return steps


def timeline(run):
    prompt, src, report = research()
    msgs = [dict(role="user", content=prompt)]
    for turn, steps in enumerate((src, coding(run))):
        if turn:
            msgs.extend(
                [
                    dict(role="assistant", content=report),
                    dict(
                        role="user",
                        content=TASK
                        + "\n仓库文件："
                        + json.dumps(sorted(MODEL_FILES), ensure_ascii=False),
                    ),
                ]
            )
        for i, tools in enumerate(steps):
            yield turn, i, list(msgs), tools
            if tools:
                calls = []
                for j, tool in enumerate(tools):
                    name = tool["name"]
                    args = tool.get("arguments")
                    if args is None:
                        result = tool["result"]
                        if name == "upload_research_file":
                            args = dict(
                                name="uploaded-notes.txt", content=result["content"]
                            )
                        elif name == "fetch_research_source":
                            args = dict(source=result["citation_path"][-6])
                        else:
                            args = dict(content=result["report"])
                    calls.append(
                        dict(
                            id=f"op_{turn}_{i}_{j}",
                            type="function",
                            function=dict(name=name, arguments=text(args)),
                        )
                    )
                msgs.append(dict(role="assistant", content="", tool_calls=calls))
                for call, tool in zip(calls, tools, strict=True):
                    msgs.append(
                        dict(
                            role="tool",
                            tool_call_id=call["id"],
                            content=text(tool["result"]),
                        )
                    )


def request_id(messages):
    return sha(text(dict(messages=messages, tools=TOOLS)).encode())


def token_inputs():
    return {
        request_id(msg): dict(messages=msg, tools=TOOLS)
        for run, *_ in PANEL
        for _, _, msg, _ in timeline(run)
    }


if __name__ == "__main__":
    # Pipe only these public, reviewed requests to the serving tokenizer.
    print(text(token_inputs()))
