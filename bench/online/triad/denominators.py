"""Inventory every submitted opportunity, even if a dependency or a later arm fails."""

import argparse
import json
from pathlib import Path
import zipfile
from bench.online.live import require, save
from bench.online.triad import plan, history


def expected(spec, basis=None):
    if spec["cohort"] == "swe":
        if basis is None:
            return dict(windows=20, turns=35, calls=125, retire=20)
        sessions = history.describe(basis)
    else:
        sessions = plan.load()[spec["cohort"]][: spec["count"]]
    return dict(
        windows=len(sessions),
        turns=sum(r[2] is not None for x in sessions for r in x["calls"]),
        calls=sum(len(x["calls"]) for x in sessions),
        retire=len(sessions),
    )


def arm(z, spec):
    root = "triad/" + spec["folder"] + "/"
    files = {f[len(root) :] for f in z.namelist() if f.startswith(root)}

    def read(name):
        return json.loads(z.read(root + name))

    started = "start.json" in files
    tasks = [
        read(f) for f in sorted(files) if f.startswith("tt") and f.endswith(".json")
    ]
    basis = read("history.json")["basis"] if "history.json" in files else None
    total = expected(spec, basis)
    rows = [r for task in tasks for r in task["requests"]]
    complete = dict(
        windows=sum(
            "completed" in t
            and len(t["requests"]) > 0
            and t["requests"][-1]["terminal"]
            for t in tasks
        ),
        turns=sum("end" in u for t in tasks for u in t["turns"]),
        calls=sum(not r["terminal"] for r in rows),
        retire=sum(r["terminal"] for r in rows),
    )
    failed = [
        dict(index=t["index"], failure=t["failed"], pending=t.get("pending"))
        for t in tasks
        if "failed" in t
    ]
    missing = {k: v - complete[k] for k, v in total.items()}
    require(min(missing.values()) >= 0, "denominator exceeded")
    # Completed window here requires all ordinary calls and the ordered retirement receipt.
    return dict(
        folder=spec["folder"],
        cohort=spec["cohort"],
        arm=spec["arm"],
        planned=total,
        started=started,
        created=sum("created" in t for t in tasks),
        observed=complete,
        unresolved=missing,
        failures=failed,
        fully_auditable="result.json" in files,
        pending=sum("pending" in t for t in tasks),
        direct_observed=sum(r["direct"] for r in rows),
        direct_over300s=sum(r["direct"] and r["ttft"] > 300 for r in rows),
    )


def inventory(folder):
    meta = json.loads((folder / "action.json").read_bytes())
    report = dict(
        run=meta["id"], commit=meta["head_sha"], conclusion=meta["conclusion"]
    )
    path = folder / "receipts.zip"
    if not path.is_file():
        return dict(**report, stage="no_artifact")
    with zipfile.ZipFile(path) as z:
        if "runner-cleanup.json" in z.namelist():
            report["cleanup"] = json.loads(z.read("runner-cleanup.json"))["status"]
        if "triad/manifest.json" not in z.namelist():
            return dict(**report, stage="before_replay")
        manifest = json.loads(z.read("triad/manifest.json"))
        require(
            manifest["commit"] == meta["head_sha"]
            and manifest["run"] == str(meta["id"]),
            "run ID",
        )
        specs = plan.schedule(manifest["case"])
        require(specs == manifest["specs"], "plan changed")
        return dict(
            **report,
            stage="replay",
            case=manifest["case"],
            arms=[arm(z, s) for s in specs],
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("dirs", type=Path, nargs="+")
    p.add_argument("--out", type=Path, required=True)
    opts = p.parse_args()
    save(opts.out, [inventory(f) for f in opts.dirs])
