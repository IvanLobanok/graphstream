"""Independent pandas reference for cumulative, untransformed host features."""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

COLUMNS = [
    "host",
    "out_deg",
    "in_deg",
    "uniq_out",
    "uniq_in",
    "new_out",
    "new_in",
    "failed_ratio_out",
    "bytes_out",
    "bytes_in",
]


def cumulative(path: Path) -> pd.DataFrame:
    fields = ["src", "dst", "fwd_bytes", "bwd_bytes", "failed"]
    data = pd.read_csv(
        path,
        usecols=fields,
        dtype={
            "src": str,
            "dst": str,
            "fwd_bytes": "uint64",
            "bwd_bytes": "uint64",
            "failed": "uint8",
        },
    )
    hosts = pd.Index(sorted(set(data.src) | set(data.dst)), name="host")
    src = data.groupby("src")
    dst = data.groupby("dst")
    out = src.agg(
        out_deg=("dst", "size"),
        uniq_out=("dst", "nunique"),
        failures=("failed", "sum"),
        forward=("fwd_bytes", "sum"),
        reverse=("bwd_bytes", "sum"),
    ).reindex(hosts, fill_value=0)
    inc = dst.agg(
        in_deg=("src", "size"),
        uniq_in=("src", "nunique"),
        forward=("fwd_bytes", "sum"),
        reverse=("bwd_bytes", "sum"),
    ).reindex(hosts, fill_value=0)
    result = out[["out_deg", "uniq_out"]].join(inc[["in_deg", "uniq_in"]])
    result["new_out"] = out.uniq_out
    result["new_in"] = inc.uniq_in
    result["failed_ratio_out"] = out.failures.div(out.out_deg.where(out.out_deg > 0)).fillna(0)
    result["bytes_out"] = out.forward + inc.reverse
    result["bytes_in"] = out.reverse + inc.forward
    return result.reset_index()[COLUMNS]


def verify(path: Path, exported: Path) -> None:
    expected = cumulative(path)
    actual = pd.read_csv(exported, dtype={"host": str}, float_precision="round_trip")
    if actual.columns.tolist() != COLUMNS:
        raise ValueError(f"Unexpected output schema: {actual.columns.tolist()}")
    ratio = "failed_ratio_out"
    pd.testing.assert_frame_equal(
        actual.drop(columns=ratio),
        expected.drop(columns=ratio),
        check_dtype=False,
        check_exact=True,
    )
    np.testing.assert_allclose(actual[ratio], expected[ratio], rtol=0, atol=1e-12)
    print(
        f"{len(actual)} hosts, {actual.out_deg.sum()} flows, 9 matched features; ratio atol=1e-12"
    )


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("input", type=Path)
    cli.add_argument("go_output", type=Path)
    args = cli.parse_args()
    verify(args.input, args.go_output)
