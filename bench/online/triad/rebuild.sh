#!/usr/bin/env bash
# Rebuild anonymous metadata from the local TraceLab release on the data host.
set -euo pipefail
umask 077
cd "$(dirname "$0")"/../../..
source_file="$(realpath "${1:?path to syfi_coding_trace.jsonl.gz}")"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/triad-rebuild-XXXXXXXX")"
trap 'rm -rf -- "$tmp"' EXIT
export PYTHONDONTWRITEBYTECODE=1
for split in train val; do
    python3 -m bench.online.triad.scan "$source_file" "$split" >"$tmp/$split.json"
done
python3 -m bench.online.triad.panel <"$tmp/train.json" >"$tmp/core.json"
python3 -m bench.online.triad.windows "$tmp"/{train,val,core}.json >"$tmp/windows.json"
for part in pilot validation; do
    python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)[sys.argv[1]]))' "$part" \
        <"$tmp/windows.json" >"$tmp/$part.json"
done
for part in core pilot validation; do
    python3 -m bench.online.triad.shape "$source_file" <"$tmp/$part.json" >"$tmp/$part.jsonl"
done
python3 -m bench.online.triad.pack "$tmp" >"$tmp/workload.json"
cmp "$tmp/workload.json" bench/online/triad/workload.json
sha256sum "$tmp/workload.json"
if [[ $# == 3 ]]; then
    python3 -m bench.online.triad.population "$2" --selection "$tmp" --out "$3"
fi
