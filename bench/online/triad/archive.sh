#!/usr/bin/env bash
# Archive only the run matching this ID. Preserve failed trials as well.
set -euo pipefail
umask 077
cd "$(dirname "$0")"/../../..
id="${1:?Actions run ID}"
[[ "$id" =~ ^[0-9]+$ ]]
dest="artifacts/triad/$id"
remote="/mnt/workspace/agentcloud-triad-$id"
mkdir -p "$dest"
api="repos/lilong555/agentcloud/actions/runs/$id"
gh api "$api" --jq '{id,head_sha,head_branch,path,run_attempt,status,conclusion,html_url,created_at,updated_at}' >"$dest/action.json"
jq -e '.path==".github/workflows/online-turn.yml" and .head_branch=="experiment/online-turn" and .status=="completed"' "$dest/action.json" >/dev/null
ssh -T cannlab "set -e; cd '$remote'; if [[ -f service.jsonl.gz ]]; then exit 0; fi; touch STOP; for i in {1..20}; do
    if ! grep -aqF 'bench.online.triad.sample' /proc/\$(cat sample.pid)/cmdline 2>/dev/null; then
        gzip -n service.jsonl
        rm -f -- STOP sample.pid
        exit 0
    fi
    sleep 0.25
done; exit 1"
rsync -a "cannlab:$remote/service.jsonl.gz" "$dest/"
gh api "$api/jobs" --jq '.jobs[]|{id,name,status,conclusion,steps:[.steps[]|{name,status,started_at,completed_at,conclusion}]}' >"$dest/job.json"
gh api "$api/artifacts" --jq '[.artifacts[]|select(.name=="online-turn-triad")|{id,digest,expired,size_in_bytes}]' >"$dest/artifact.json"
if jq -e 'length==1 and .[0].expired==false' "$dest/artifact.json" >/dev/null; then
    aid="$(jq -r '.[0].id' "$dest/artifact.json")"
    gh api "repos/lilong555/agentcloud/actions/artifacts/$aid/zip" >"$dest/receipts.zip"
    digest="$(jq -r '.[0].digest' "$dest/artifact.json")"
    [[ "sha256:$(sha256sum "$dest/receipts.zip" | cut -d' ' -f1)" == "$digest" ]]
    unzip -tq "$dest/receipts.zip"
else
    jq -e '.conclusion!="success"' "$dest/action.json" >/dev/null
fi
(cd "$dest"; find . -maxdepth 1 -type f \( -name 'action.json' -o -name 'job.json' -o -name 'artifact.json' -o -name 'runtime.json' -o -name 'parity.json' -o -name 'receipts.zip' -o -name 'service.jsonl.gz' \) -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
rsync -a "$dest/" "cannlab:$remote/"
ssh -T cannlab "cd '$remote' && sha256sum -c SHA256SUMS"
