"""Run only inside the isolated Actor. Read the model answer as data, never as shell."""

import ast
import builtins
import json
from pathlib import Path
import re
import resource
import signal


def function_tree(answer):
    block = re.search(r"```(?:python|py)?\s*\n(.*?)```", answer, re.S | re.I)
    tree = ast.parse((block[1] if block else answer).strip())
    body = []
    for unit in tree.body:
        if isinstance(unit, ast.ImportFrom) and unit.module in ("typing", "__future__"):
            continue
        if not isinstance(unit, ast.FunctionDef) or unit.decorator_list:
            raise ValueError("unsupported top level statement")
        for node in ast.walk(unit):
            if isinstance(
                node,
                (ast.Import, ast.ImportFrom, ast.ClassDef, ast.Global, ast.Nonlocal),
            ):
                raise ValueError("unsupported node")
            if (
                isinstance(node, ast.Name)
                and node.id.startswith("_")
                and node.id != "_"
            ):
                raise ValueError("private name")
            if isinstance(node, ast.Attribute) and node.attr not in {
                "split",
                "join",
                "append",
                "clear",
                "extend",
                "count",
                "index",
                "strip",
                "replace",
                "startswith",
                "endswith",
                "lower",
                "upper",
                "reverse",
                "pop",
                "sort",
                "remove",
                "add",
            }:
                raise ValueError("unsupported method")
        body.append(unit)
    tree.body = body
    return tree


def main():
    # No service credentials, subprocesses or untrusted test definitions.
    import __future__

    data = json.loads(Path("question.json").read_text())
    answer = Path("answer.py.txt").read_text()
    resource.setrlimit(resource.RLIMIT_AS, (192 * 2**20, 192 * 2**20))
    signal.alarm(4)
    names = "len range abs min max sum list int float str bool set tuple dict enumerate zip map filter reversed sorted any all round ord chr pow divmod isinstance".split()
    ns = {"__builtins__": {n: getattr(builtins, n) for n in names}}
    try:
        code = compile(
            function_tree(answer),
            "<answer>",
            "exec",
            flags=__future__.annotations.compiler_flag,
        )
        exec(code, ns)
        candidate = ns[data["entry_point"]]
    except Exception:
        return "invalid"
    checks = {}
    exec(data["test"], checks)
    try:
        checks["check"](candidate)
    except Exception:
        return "wrong"
    return "passed"


if __name__ == "__main__":
    print(main())
