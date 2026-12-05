"""Stage-one diagnostic. Each observation is one completed flow."""

import argparse
import importlib.metadata
import json
import platform
import subprocess
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from xgboost import XGBClassifier

from graphstream_research.evaluation.evaluate import evaluate
from graphstream_research.splits.manifest import MODES, assign, build, save

META = ["ts_ms", "src", "day", "label_bin"]
EXCLUDE = set(META + ["dst", "sport", "dport", "attack_type", "Flow ID", "Timestamp", "Label"])
SEED = 17
STEP = 30000


def load(path: Path) -> tuple:
    if path.suffix == ".csv":
        df = pd.read_csv(path)
        features = [c for c in df if c not in EXCLUDE]
        return df[META], features, df[features].to_numpy(dtype="float32")
    file = pq.ParquetFile(path)
    features = [c for c in file.schema_arrow.names if c not in EXCLUDE]
    data = np.empty((file.metadata.num_rows, len(features)), dtype="float32")
    offset = 0
    for batch in file.iter_batches(batch_size=32768, columns=features):
        for i, col in enumerate(batch.columns):
            data[offset : offset + len(batch), i] = col.to_numpy(zero_copy_only=False)
        offset += len(batch)
    return pd.read_parquet(path, columns=META), features, data


def run(path: Path, out: Path, manifests: Path, dataset: str) -> None:
    meta, features, data = load(path)
    dedup = {"rows_before": len(meta), "rows_after": len(meta)}
    if dataset == "cicids2017":
        report = json.loads(Path("results/data_report.json").read_text())
        dedup.update(
            {
                k: report[k]
                for k in (
                    "rows_before",
                    "rows_after",
                    "exact_duplicates",
                    "empty_records",
                    "negative_duration_or_volume",
                )
            }
        )
    t = meta.ts_ms.to_numpy()
    labels = meta.label_bin.to_numpy(dtype=np.uint8)
    ids = (t - t.min()) // STEP
    starts = t.min() + ids * STEP
    for mode in MODES:
        manifest = build(meta, mode, SEED, dataset, dedup)
        save(manifests / f"{mode}.json", manifest)
        if mode == "by_day":
            continue
        if mode == "random_diagnostic":
            unique, inverse = np.unique(starts, return_inverse=True)
            splits = np.array([assign(manifest, s, s + STEP) for s in unique])[inverse]
        else:
            splits = np.full(len(meta), "gap", dtype="U5")
            for b in manifest["blocks"]:
                splits[(t >= b["start_ms"]) & (t < b["end_ms"])] = b["split"]
        train, val = splits == "train", splits == "val"
        settings = dict(
            n_estimators=60,
            max_depth=4,
            learning_rate=0.15,
            tree_method="hist",
            max_bin=64,
            n_jobs=3,
            eval_metric="logloss",
            early_stopping_rounds=6,
            random_state=SEED,
        )
        model = XGBClassifier(**settings)
        model.fit(data[train], labels[train], eval_set=[(data[val], labels[val])], verbose=False)
        dest = out / mode
        dest.mkdir(parents=True, exist_ok=True)
        predictions = pd.DataFrame(
            dict(
                host=meta.src,
                window_id=ids,
                window_start_ms=starts,
                split=splits,
                score=model.predict_proba(data)[:, 1].astype(float),
                label=labels,
            )
        )
        predictions.to_csv(dest / "predictions.csv", index=False, chunksize=64000)
        result = evaluate(predictions, dest)
        model.save_model(dest / "model.ubj")
        commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
        save(
            dest / "run.json",
            dict(
                unit="flow",
                dataset=dataset,
                seed=SEED,
                settings=settings,
                best_iteration=model.best_iteration,
                features=features,
                step_ms=STEP,
                split_counts=predictions.groupby(["split", "label"])
                .size()
                .unstack(fill_value=0)
                .to_dict("index"),
                commit=commit.stdout.strip() or None,
                python=platform.python_version(),
                os=platform.platform(),
                cpu=Path("/proc/cpuinfo")
                .read_text()
                .split("model name")[1]
                .splitlines()[0]
                .strip(": \t"),
                ram=Path("/proc/meminfo").read_text().splitlines()[0],
                go=subprocess.check_output(["go", "version"], text=True).strip(),
                versions={
                    n: importlib.metadata.version(n)
                    for n in ("xgboost-cpu", "numpy", "pandas", "pyarrow", "scikit-learn")
                },
            ),
        )
        print(mode, "F1", result["f1"], "AP", result["pr_auc"], flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("input", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("manifests", type=Path)
    p.add_argument("dataset", choices=["cicids2017", "synthetic"])
    args = p.parse_args()
    run(args.input, args.output, args.manifests, args.dataset)
