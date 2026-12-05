"""Threshold selection and time-block bootstrap using score histograms."""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.sparse import coo_matrix
from sklearn.metrics import precision_recall_curve

from graphstream_research.splits.manifest import save


def choose_threshold(frame: pd.DataFrame) -> float:
    if not frame.label.eq(1).any():
        raise ValueError("No positive examples in validation")
    p, r, thresholds = precision_recall_curve(frame.label, frame.score)
    f1 = 2 * p[:-1] * r[:-1] / np.maximum(p[:-1] + r[:-1], 1e-30)
    return float(thresholds[np.argmax(f1)])


def metrics(positive: np.ndarray, negative: np.ndarray, cut: int) -> dict:
    tp, fp = positive[:cut].sum(), negative[:cut].sum()
    positives, negatives = positive.sum(), negative.sum()
    precision = tp / max(1, tp + fp)
    cumulative = positive.cumsum()
    ap = np.dot(positive, cumulative / np.maximum(1, cumulative + negative.cumsum()))
    return dict(
        precision=precision,
        recall=tp / positives if positives else None,
        f1=2 * tp / max(1, positives + tp + fp),
        pr_auc=ap / positives if positives else None,
        fpr=fp / negatives if negatives else None,
    )


def evaluate(
    frame: pd.DataFrame, out: Path, seed: int = 17, repeats: int = 1000, block_size: int = 50
) -> dict:
    if not frame.label.isin([0, 1]).all() or not np.isfinite(frame.score).all():
        raise ValueError("Expected finite scores and binary labels")
    if repeats < 1 or block_size < 1:
        raise ValueError("Positive bootstrap parameters required")
    threshold = choose_threshold(frame.loc[frame.split == "val"])
    test = frame.loc[frame.split == "test"].sort_values("window_start_ms")
    if test.empty:
        raise ValueError("Empty test set")
    # Block length is measured on the original grid, including empty windows.
    # Empty blocks have no observed predictions and contribute no sampling unit.
    _, block_rows = np.unique(test.window_id.to_numpy() // block_size, return_inverse=True)
    count = int(block_rows.max()) + 1
    scores, columns = np.unique(test.score, return_inverse=True)
    columns = len(scores) - 1 - columns
    cut = int((scores >= threshold).sum())
    matrices = []
    for label in (1, 0):
        mask = test.label.to_numpy() == label
        matrices.append(
            coo_matrix(
                (np.ones(mask.sum()), (block_rows[mask], columns[mask])), shape=(count, len(scores))
            ).tocsr()
        )
    result = metrics(*(np.asarray(m.sum(axis=0)).ravel() for m in matrices), cut)
    rng = np.random.default_rng(seed)
    samples = []
    for _ in range(repeats):
        weights = np.bincount(rng.integers(count, size=count), minlength=count)
        samples.append(metrics(*(m.T @ weights for m in matrices), cut))
    intervals = {}
    for key in result:
        values = [s[key] for s in samples if s[key] is not None]
        intervals[key] = dict(
            bounds=np.quantile(values, [0.025, 0.975]).tolist() if values else None,
            valid_repeats=len(values),
        )
    result.update(
        ci95=intervals,
        test_rows=len(test),
        positives=int(test.label.sum()),
        bootstrap=dict(repeats=repeats, blocks=int(count), block_size=block_size, seed=seed),
    )
    save(
        out / "threshold.json",
        dict(threshold=threshold, policy="max validation F1; smallest tied threshold"),
    )
    save(out / "metrics.json", result)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("predictions", type=Path)
    args = parser.parse_args()
    evaluate(pd.read_csv(args.predictions, float_precision="round_trip"), args.predictions.parent)
