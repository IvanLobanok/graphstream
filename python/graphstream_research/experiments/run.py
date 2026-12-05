"""Run frozen experiment configurations from the repository root."""

import argparse
import json
import os
import platform
import subprocess
import sys
from pathlib import Path

import pandas as pd
import yaml

from graphstream_research.evaluation.evaluate import evaluate
from graphstream_research.splits.manifest import save
from graphstream_research.windows.dataset import snapshots

BASE = Path("data/processed")
DEFAULTS = dict(
    input=str(BASE / "flows_clean.csv"),
    manifest="configs/splits/within_day_chrono.json",
    window_ms=60000,
    step_ms=30000,
    detector="stat",
    measure=True,
)
OUT = Path("results/stage7")


def read(path):
    return json.loads(Path(path).read_text())


def provenance(path, config):
    commit = (
        os.environ.get("GRAPHSTREAM_COMMIT")
        or subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    )
    save(
        path / "provenance.json",
        dict(
            commit=commit,
            config=config,
            os=platform.platform(),
            cpu=Path("/proc/cpuinfo")
            .read_text()
            .split("model name")[1]
            .splitlines()[0]
            .strip(": \t"),
            python=platform.python_version(),
            go=subprocess.check_output(["go", "version"], text=True).strip(),
            gomaxprocs=os.environ.get("GOMAXPROCS", "runtime default"),
            ram=Path("/proc/meminfo").read_text().splitlines()[0],
        ),
    )


def go_run(out, eval_scores=True, align=False, **options):
    out.mkdir(parents=True, exist_ok=True)
    (out / "run_meta_isolated.json").unlink(missing_ok=True)
    cfg = dict(DEFAULTS, out=str(out))
    cfg.update(options)
    path = out / "config.yaml"
    path.write_text(yaml.safe_dump(cfg))
    subprocess.run(
        ["results/stage3/graphstream", "bench" if not eval_scores else "run", "--config", path],
        check=True,
        stderr=(out / "engine.log").open("w"),
    )
    if eval_scores:
        frame = pd.read_csv(out / "predictions.csv", float_precision="round_trip")
        if align:
            expected = pd.read_parquet(
                BASE / "windows/nodes.parquet",
                columns=["host", "window_id", "window_start_ms", "split", "label"],
            )
            frame = expected.merge(
                frame[["host", "window_id", "score"]],
                on=["host", "window_id"],
                how="left",
                validate="1:1",
            )
            # An absent host generates no alert, even at the smallest observed threshold.
            frame["score"] = frame.score.fillna(-1.0)
            # Fit the threshold on actual validation outputs. Represent omissions in test as misses.
            available = frame.score.ne(-1)
            evaluable = frame.loc[available | frame.split.ne("val")]
        else:
            evaluable = frame
        evaluate(evaluable, out)
    provenance(out, cfg)
    return read(out / "run_meta.json")


def offline(data, out, method, seed, forbidden=False):
    cmd = [
        sys.executable,
        "-m",
        "graphstream_research.models.window_models",
        str(data),
        str(out),
        method,
        "--seed",
        str(seed),
    ]
    if forbidden:
        cmd.append("--forbidden")
    subprocess.run(cmd, check=True)
    provenance(out, dict(method=method, data=str(data), seed=seed, forbidden=forbidden))


def diagnostics(c):
    for dup in c["duplicates_retained"]:
        source = (BASE / "diagnostic_duplicates" if dup else BASE) / "flows_clean_full.parquet"
        for split in c["splits"]:
            data = BASE / f"e5_{int(dup)}_{split}"
            if not dup and split == "within_day_chrono":
                data = BASE / "windows"
            else:
                data.mkdir(exist_ok=True)
                m = read(f"configs/splits/{split}.json")
                nodes, _, _ = snapshots(source, m, 60000, 30000)
                nodes.to_parquet(data / "nodes.parquet", index=False)
            for forbidden in c["forbidden_features"]:
                for seed in c["seeds"]:
                    out = (
                        OUT
                        / "E5"
                        / f"{split}_duplicates{int(dup)}_forbidden{int(forbidden)}"
                        / str(seed)
                    )
                    if not dup and split == "within_day_chrono" and not forbidden:
                        source_run = OUT / "E1" / "xgboost" / str(seed)
                        out.mkdir(parents=True, exist_ok=True)
                        save(out / "reuse.json", dict(source=str(source_run)))
                        continue
                    offline(data, out, c["model"], seed, forbidden)


def errors(c):
    nodes = pd.read_parquet(BASE / "windows/nodes.parquet")
    records = pd.read_parquet(
        BASE / "flows_clean_full.parquet", columns=["src", "attack_type", "ts_ms", "label_bin"]
    )
    # Disjoint episodes per host and class, separated by > one default window.
    attacks = records.loc[records.label_bin.eq(1)].copy()
    attacks["episode"] = attacks.groupby(["src", "attack_type"]).ts_ms.transform(
        lambda values: values.diff().gt(60000).cumsum()
    )
    episodes = (
        attacks.groupby(["src", "attack_type", "episode"], sort=False)
        .ts_ms.agg(["min", "max"])
        .reset_index()
    )
    labels = pd.read_parquet(BASE / "windows/attacks.parquet").rename(columns={"src": "host"})
    out = OUT / "E7"
    out.mkdir(parents=True, exist_ok=True)
    breakdown = []
    delays = []
    examples = []
    for method in c["methods"]:
        folder = OUT / "E1" / method
        if method in ("xgboost", "graphsage"):
            folder /= str(c["seed"])
        f = (
            pd.read_csv(folder / "predictions.csv", float_precision="round_trip")
            .query("split=='test'")
            .copy()
        )
        f["flag"] = f.score >= read(folder / "threshold.json")["threshold"]
        joined = f.merge(labels, on=["host", "window_id"], how="left")
        joined["attack_type"] = joined.attack_type.fillna("BENIGN")
        for typ, g in joined.groupby("attack_type"):
            breakdown.append(
                dict(
                    method=method,
                    attack_type=typ,
                    objects=len(g),
                    flagged=int(g.flag.sum()),
                    missed=int((~g.flag & g.label.eq(1)).sum()),
                    false_positive=int((g.flag & g.label.eq(0)).sum()),
                )
            )
        for kind, g in [
            ("false_positive", f.loc[f.flag & f.label.eq(0)]),
            ("false_negative", f.loc[~f.flag & f.label.eq(1)]),
        ]:
            for row in (
                g.merge(nodes, on=["host", "window_id"], suffixes=("", "_ref")).head(3).itertuples()
            ):
                examples.append(
                    dict(
                        method=method,
                        kind=kind,
                        window_id=row.window_id,
                        out_deg=row.out_deg,
                        new_out=row.new_out,
                        failed_ratio_out=row.failed_ratio_out,
                        score=row.score,
                    )
                )
        grouped = {
            key: g for key, g in joined.loc[joined.label.eq(1)].groupby(["host", "attack_type"])
        }
        for e in episodes.itertuples():
            g = grouped.get((e.src, e.attack_type))
            if g is None:
                continue
            hits = g.loc[(g.window_start_ms <= e.max) & (g.window_start_ms + 60000 > e.min)]
            if hits.empty:
                continue
            times = hits.loc[hits.flag, "window_start_ms"] + 60000
            delays.append(
                dict(
                    method=method,
                    attack_type=e.attack_type,
                    episode=e.episode,
                    start_ms=e.min,
                    detected=bool(len(times)),
                    delay_ms=int(times.min() - e.min) if len(times) else None,
                )
            )
    for name, rows in [("errors", breakdown), ("delay", delays), ("examples", examples)]:
        pd.DataFrame(rows).to_csv(out / f"{name}.csv", index=False)
    provenance(out, c)


def run(name):
    c = yaml.safe_load(Path(f"configs/experiments/{name}.yaml").read_text())
    out = OUT / name
    if name == "E1":
        for detector in c["detectors"]:
            go_run(
                out / detector, detector=detector, window_ms=c["window_ms"], step_ms=c["step_ms"]
            )
        for method in c["models"]:
            for seed in c["seeds"]:
                offline(BASE / "windows", out / method / str(seed), method, seed)
    elif name == "E2":
        for w in c["windows_s"]:
            for d in c["step_divisors"]:
                go_run(
                    out / f"w{w}_d{d}",
                    window_ms=w * 1000,
                    step_ms=w * 1000 // d,
                    detector=c["detector"],
                )
    elif name == "E3":
        for n in c["feature_counts"]:
            go_run(out / f"f{n}", feature_count=n, detector=c["detector"])
    elif name == "E4":
        for stride in c["keep_every"]:
            go_run(out / f"stride{stride}", keep_every=stride, align=True)
        excerpt = BASE / "intensity_excerpt.csv"
        import csv

        with (BASE / "flows_clean.csv").open() as src, excerpt.open("w") as dst:
            reader = csv.DictReader(src)
            writer = csv.DictWriter(dst, fieldnames=reader.fieldnames)
            writer.writeheader()
            first = None
            for row in reader:
                ts = int(row["ts_ms"])
                if first is None:
                    first = ts
                if ts - first > c["excerpt_seconds"] * 1000:
                    break
                writer.writerow(row)
        for speed in c["speeds"]:
            go_run(out / f"speed{speed}", False, input=str(excerpt), mode="scaled", speed=speed)
    elif name == "E5":
        diagnostics(c)
    elif name == "E6":
        for hosts, peers in c["limits"]:
            go_run(out / f"h{hosts}_p{peers}", max_nodes=hosts, max_neighbours=peers, align=True)
    elif name == "E7":
        errors(c)
    elif name == "bench":
        os.environ["GOMAXPROCS"] = str(c["gomaxprocs"])
        for n in c["shards"]:
            for rep in range(c["repeats"] + 1):
                go_run(Path("results/bench") / f"n{n}" / str(rep), False, shards=n)
    else:
        raise ValueError(name)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("experiment", nargs="+")
    for e in p.parse_args().experiment:
        run(e)
