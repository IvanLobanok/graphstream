"""Independent snapshot construction by grouping complete directed edges in pandas."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from graphstream_research.splits.manifest import assign
from graphstream_research.windows.reference import COLUMNS

FEATURES = COLUMNS[1:]


def snapshots(source: Path, manifest: dict, width: int, step: int) -> tuple:
    if width < step or width % step or step <= 0:
        raise ValueError("Invalid window or step")
    cols = [
        "ts_ms",
        "src",
        "dst",
        "fwd_bytes",
        "bwd_bytes",
        "failed",
        "label_bin",
        "dport",
        "attack_type",
    ]
    f = (
        pd.read_parquet(source, columns=cols)
        if source.suffix == ".parquet"
        else pd.read_csv(source, usecols=cols)
    )
    if not f.ts_ms.is_monotonic_increasing:
        raise ValueError("Unsorted input")
    t0 = manifest["t0"]
    f["window_id"] = (f.ts_ms - t0) // step
    if (f.window_id < 0).any():
        raise ValueError("Input before origin")
    f["first"] = f.groupby(["src", "dst"], sort=False).ts_ms.transform("min")
    keys = ["window_id", "src", "dst"]
    # Aggregate connections before duplicating across overlapping steps.
    pairs = (
        f.groupby(keys, sort=False)
        .agg(
            n=("failed", "size"),
            fail=("failed", "sum"),
            label=("label_bin", "max"),
            port=("dport", "sum"),
            fw=("fwd_bytes", "sum"),
            bw=("bwd_bytes", "sum"),
            first=("first", "min"),
        )
        .reset_index()
    )

    def overlap(df):
        return pd.concat(
            [df.assign(window_id=df.window_id - i) for i in range(width // step)], ignore_index=True
        ).query("window_id>=0")

    attacks = overlap(
        f.loc[f.label_bin.eq(1), ["window_id", "src", "attack_type"]].drop_duplicates()
    ).drop_duplicates()
    del f
    edges = (
        overlap(pairs)
        .groupby(keys, sort=False)
        .agg(
            {
                **dict.fromkeys(["n", "fail", "port", "fw", "bw"], "sum"),
                "first": "min",
                "label": "max",
            }
        )
        .reset_index()
    )
    edges["new"] = edges["first"] >= t0 + edges.window_id * step
    src = edges.groupby(["window_id", "src"], sort=False).agg(
        out_deg=("n", "sum"),
        uniq_out=("dst", "size"),
        new_out=("new", "sum"),
        fail=("fail", "sum"),
        fw_out=("fw", "sum"),
        bw_out=("bw", "sum"),
        label=("label", "max"),
        port=("port", "sum"),
    )
    dst = edges.groupby(["window_id", "dst"], sort=False).agg(
        in_deg=("n", "sum"),
        uniq_in=("src", "size"),
        new_in=("new", "sum"),
        fw_in=("fw", "sum"),
        bw_in=("bw", "sum"),
    )
    src.index.names = dst.index.names = ["window_id", "host"]
    data = src.join(dst, how="outer").fillna(0).reset_index()
    data["failed_ratio_out"] = data.fail.div(data.out_deg.replace(0, np.nan)).fillna(0)
    data["bytes_out"] = data.fw_out + data.bw_in
    data["bytes_in"] = data.bw_out + data.fw_in
    data["mean_dport"] = data.port.div(data.out_deg.replace(0, np.nan)).fillna(0)
    data["window_start_ms"] = t0 + data.window_id * step
    data["split"] = data.window_start_ms.map(
        {s: assign(manifest, s, s + width) for s in data.window_start_ms.unique()}
    )
    data = data.loc[data.split.ne("gap")].sort_values(["window_id", "host"]).reset_index(drop=True)
    windows = data.window_id.unique()
    return (
        data[["host", "window_id", "window_start_ms", "split", "label", *FEATURES, "mean_dport"]],
        edges.loc[edges.window_id.isin(windows), keys],
        attacks.loc[attacks.window_id.isin(windows)],
    )


def compare(data: pd.DataFrame, path: Path) -> None:
    raw = pd.read_csv(path, float_precision="round_trip")
    fields = ["host", "window_id", "window_start_ms", "split", "label", *FEATURES]
    exact = [c for c in fields if c != "failed_ratio_out"]
    pd.testing.assert_frame_equal(data[exact], raw[exact], check_dtype=False, check_exact=True)
    np.testing.assert_allclose(data.failed_ratio_out, raw.failed_ratio_out, rtol=0, atol=1e-12)
    print(f"{len(raw)} matching host-windows; {raw.window_id.nunique()} windows")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for arg in ("input", "manifest", "out"):
        p.add_argument(arg, type=Path)
    p.add_argument("--width", type=int, default=60000)
    p.add_argument("--step", type=int, default=30000)
    p.add_argument("--compare", type=Path)
    a = p.parse_args()
    data, edges, attacks = snapshots(a.input, json.loads(a.manifest.read_text()), a.width, a.step)
    a.out.mkdir(parents=True, exist_ok=True)
    if a.compare:
        compare(data, a.compare)
    for name, frame in [("nodes", data), ("edges", edges), ("attacks", attacks)]:
        frame.to_parquet(a.out / (name + ".parquet"), index=False)
