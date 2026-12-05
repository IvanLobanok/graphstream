"""Cross-check exported flow scores and audit class coverage without refitting."""

import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, confusion_matrix, f1_score

from graphstream_research.data.clean import COLUMNS
from graphstream_research.splits.manifest import save


def check() -> None:
    root = Path("results/stage1")
    full = pd.read_parquet("data/processed/flows_clean_full.parquet", columns=COLUMNS)
    assert full.ts_ms.is_monotonic_increasing
    offset = 0
    for part in pd.read_csv("data/processed/flows_clean.csv", chunksize=100000):
        pd.testing.assert_frame_equal(
            full.iloc[offset : offset + len(part)].reset_index(drop=True),
            part.reset_index(drop=True),
            check_dtype=False,
        )
        offset += len(part)
    assert offset == len(full)
    for mode in ("within_day_chrono", "random_diagnostic"):
        folder = root / mode
        m = json.loads((folder / "metrics.json").read_text())
        threshold = json.loads((folder / "threshold.json").read_text())["threshold"]
        pred = pd.read_csv(folder / "predictions.csv", float_precision="round_trip")
        assert np.array_equal(pred.label, full.label_bin) and np.array_equal(pred.host, full.src)
        test = pred.split == "test"
        binary = pred.score >= threshold
        matrix = confusion_matrix(pred.label[test], binary[test])
        assert np.isclose(m["f1"], f1_score(pred.label[test], binary[test]))
        assert np.isclose(m["pr_auc"], average_precision_score(pred.label[test], pred.score[test]))
        tab = pd.crosstab(full.attack_type, pred.split).to_dict()
        coverage = pred[test].assign(attack_type=full.attack_type[test], positive=binary[test])
        summary = coverage.groupby("attack_type").agg(
            count=("positive", "size"),
            flagged=("positive", "sum"),
            median_score=("score", "median"),
        )
        save(
            folder / "audit.json",
            dict(
                confusion_matrix=matrix.tolist(),
                threshold=threshold,
                class_counts=tab,
                test_breakdown=summary.to_dict("index"),
                csv_parquet_rows_matched=offset,
            ),
        )
        print(mode, "threshold", threshold, "matrix", matrix.tolist())
        print(summary.to_string())


if __name__ == "__main__":
    check()
