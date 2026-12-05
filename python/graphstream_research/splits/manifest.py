"""Half-open time blocks and deterministic diagnostic window assignment."""

import hashlib
import json
from pathlib import Path

import pandas as pd

MODES = ("within_day_chrono", "by_day", "random_diagnostic")


def build(times: pd.DataFrame, mode: str, seed: int, dataset: str, dedup: dict) -> dict:
    if mode not in MODES:
        raise ValueError(f"Unknown split mode: {mode}")
    groups = times.groupby("day").ts_ms.agg(["min", "max"]).sort_values("min")
    if mode == "by_day" and len(groups) < 3:
        raise ValueError("At least three days required")
    blocks = []
    for i, (day, limits) in enumerate(groups.iterrows()):
        start, end = int(limits["min"]), int(limits["max"]) + 1
        length = end - start
        if mode == "within_day_chrono":
            bounds = [start, start + length * 3 // 5, start + length * 4 // 5, end]
            names = ["train", "val", "test"]
        elif mode == "by_day":
            bounds = [start, end]
            names = ["test" if i == len(groups) - 1 else "val" if i == len(groups) - 2 else "train"]
        else:
            continue
        blocks.extend(
            dict(day=str(day), split=name, start_ms=a, end_ms=b)
            for name, a, b in zip(names, bounds, bounds[1:])
        )
    return dict(
        dataset=dataset,
        mode=mode,
        seed=seed,
        t0=int(times.ts_ms.min()),
        ratios=[0.6, 0.2, 0.2],
        blocks=blocks,
        dedup=dedup,
    )


def assign(manifest: dict, start: int, end: int) -> str:
    if end <= start:
        raise ValueError("Empty window")
    if manifest["mode"] == "random_diagnostic":
        key = f"{manifest['seed']}:{int(start)}".encode("ascii")
        bucket = int.from_bytes(hashlib.sha256(key).digest()[:8], "big") % 100
        return "train" if bucket < 60 else "val" if bucket < 80 else "test"
    for b in manifest["blocks"]:
        if b["start_ms"] <= start and end <= b["end_ms"]:
            return b["split"]
    return "gap"


def save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
