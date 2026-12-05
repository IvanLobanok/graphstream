#!/usr/bin/env bash
# Run from the repository root. Start Go directly from a small shell process so Linux
# getrusage does not count resident memory inherited from the Python evaluation process.
set -euo pipefail

for folder in results/stage7/E1/{stat,rules,hst} results/stage7/E2/* results/stage7/E6/*; do
    if [[ -s "$folder/run_meta_isolated.json" ]]; then
        continue
    fi
    tmp=$(mktemp -d)
    sed "s@^out: .*@out: $tmp@" "$folder/config.yaml" > "$tmp/config.yaml"
    results/stage3/graphstream run --config "$tmp/config.yaml" 2> "$tmp/engine.log"
    cmp "$tmp/predictions.csv" "$folder/predictions.csv"
    cp "$tmp/run_meta.json" "$folder/run_meta_isolated.json"
    cp "$tmp/engine.log" "$folder/engine_isolated.log"
    rm "$tmp"/{config.yaml,engine.log,predictions.csv,run_meta.json}
    rmdir "$tmp"
    printf '%s: identical scores\n' "$folder"
done
