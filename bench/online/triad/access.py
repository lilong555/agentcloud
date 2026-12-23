"""Bound Runner credentials to the isolated cluster and the timed replay."""

import os
from pathlib import Path
import platform
import shutil
import subprocess
import time
from bench.online.live import OUT, CLIENT, save
from scripts.ci_substrate_access import lifetime, AUDIENCE


def main():
    if (
        os.getenv("GITHUB_ACTIONS") != "true"
        or os.getenv("RUNNER_ENVIRONMENT") != "github-hosted"
    ):
        raise RuntimeError("requires a GitHub-hosted Runner")
    tool = Path.home() / ".local/bin/kubectl"
    token = subprocess.check_output(
        [
            str(tool),
            "--kubeconfig",
            "artifacts/substrate/kubeconfig",
            "--context=kind-agentcloud",
            "-n",
            "ate-system",
            "create",
            "token",
            "ate-client",
            "--audience=" + AUDIENCE,
            "--duration=4h",
        ],
        text=True,
    ).strip()
    proof = lifetime(token, 220 * 60, int(time.time()))
    # No model key or kube credential is copied into the archive.
    (CLIENT / "token").write_text(token + "\n")
    save(
        OUT / "runner.json",
        dict(
            access=proof,
            kernel=platform.release(),
            image=os.getenv("ImageVersion"),
            cpus=os.cpu_count(),
            free=shutil.disk_usage(".").free,
            memory_kib=int(Path("/proc/meminfo").read_text().split()[1]),
        ),
    )


if __name__ == "__main__":
    main()
