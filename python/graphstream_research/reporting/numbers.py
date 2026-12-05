"""Regenerate manuscript numbers, figures and tables from frozen experiment outputs."""

import json
from pathlib import Path

import matplotlib
import numpy as np
import pandas as pd
from sklearn.metrics import precision_recall_curve

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULT = Path("results")
RUN = RESULT / "stage7"
TABLE = RESULT / "tables"
FIG = Path("docs/figures")
METHODS = {
    "stat": "Статистика",
    "rules": "Правило",
    "hst": "HST",
    "xgboost": "XGBoost",
    "graphsage": "GraphSAGE",
}
METRICS = ["precision", "recall", "f1", "pr_auc", "fpr"]
LINE_STYLES = ["-", "--", "-.", ":", (0, (5, 1, 1, 1, 1, 1))]


def read(path):
    return json.loads(path.read_text())


def ru(x, digits=3):
    return f"{x:,.{digits}f}".replace(",", " ").replace(".", ",")


def table(name, frame):
    frame.to_csv(TABLE / f"{name}.csv", index=False)
    lines = [list(frame.columns), ["---"] * len(frame.columns)]
    pretty = frame.round(5).fillna("—")
    lines.extend(pretty.itertuples(index=False, name=None))
    (TABLE / f"{name}.md").write_text(
        "\n".join("| " + " | ".join(map(str, row)) + " |" for row in lines) + "\n"
    )


def savefig(name, ax, xlabel, ylabel, legend=True):
    ax.set(xlabel=xlabel, ylabel=ylabel)
    ax.grid(axis="y", alpha=0.25)
    if legend:
        ax.legend(frameon=False, fontsize=10)
    ax.figure.tight_layout()
    ax.figure.savefig(FIG / f"{name}.png", dpi=300)
    plt.close(ax.figure)


def panel():
    return plt.subplots(figsize=(6.2, 2.85))[1]


def architecture():
    fig, ax = plt.subplots(figsize=(6.2, 1.65))
    ax.set(xlim=(0, 1), ylim=(0, 1))
    ax.axis("off")
    nodes = [
        ("Вход\nCSV / Parquet", 0.10, 0.50),
        ("Go\nПарсер и очереди", 0.35, 0.76),
        ("Python\nСнимки графа", 0.35, 0.24),
        ("Окна\nДетекторы", 0.62, 0.76),
        ("XGBoost\nGraphSAGE", 0.62, 0.24),
        ("Оценщик\nПорог и метрики", 0.89, 0.50),
    ]
    for src, dst in [(0, 1), (0, 2), (1, 3), (2, 4), (3, 5), (4, 5)]:
        _, x1, y1 = nodes[src]
        _, x2, y2 = nodes[dst]
        ax.annotate(
            "",
            (x2 - 0.105, y2),
            (x1 + 0.105, y1),
            arrowprops={"arrowstyle": "->", "color": "#444444"},
        )
    for label, x, y in nodes:
        ax.text(
            x,
            y,
            label,
            ha="center",
            va="center",
            fontsize=10,
            bbox={"boxstyle": "round,pad=.4", "fc": "white", "ec": "#333333"},
        )
    fig.tight_layout(pad=0.4)
    fig.savefig(FIG / "architecture.png", dpi=300)
    plt.close(fig)


def go_stats(folder):
    isolated = folder / "run_meta_isolated.json"
    run = read(isolated if isolated.exists() else folder / "run_meta.json")["stats"]
    m = run["Measurement"]
    return dict(
        events_s=run["EventsPerS"],
        event_p95_us=m["P95Us"],
        event_p99_us=m["P99Us"],
        close_p95_us=m["CloseP95Us"],
        close_p99_us=m["CloseP99Us"],
        rss_mib=m["PeakRSSKiB"] / 1024,
        heap_mib=m["PeakHeapBytes"] / 2**20,
        cpu_s=m["CPUSeconds"],
        init_s=m["InitSeconds"],
        hosts_evicted=run["HostsEvicted"],
        neighbours_evicted=run["NeighboursEvicted"],
        kept=run["Kept"],
    )


def scores(folder):
    return {k: read(folder / "metrics.json")[k] for k in METRICS}


def main():
    FIG.mkdir(parents=True, exist_ok=True)
    TABLE.mkdir(parents=True, exist_ok=True)
    architecture()
    data = read(RESULT / "data_report.json")
    audit = read(RESULT / "audit/audit_report.json")
    base = read(RUN / "E1/stat/metrics.json")
    nums = dict(
        flows=ru(data["rows_after"], 0),
        duplicates=ru(data["exact_duplicates"], 0),
        objects=ru(audit["window_duplicates"]["total"], 0),
        positives=ru(base["positives"], 0),
        test=ru(base["test_rows"], 0),
        prevalence=ru(100 * base["positives"] / base["test_rows"], 3),
        seen=ru(audit["seen_test_hosts"], 0),
        hosts_test=ru(audit["test_hosts"], 0),
        repeated=ru(100 * audit["window_duplicates"]["fraction"], 2),
        stat_lower=ru(base["ci95"]["f1"]["bounds"][0]),
        stat_upper=ru(base["ci95"]["f1"]["bounds"][1]),
    )
    rows, full, cis = [], [], []
    ax = panel()
    for index, (key, label) in enumerate(METHODS.items()):
        root = RUN / "E1" / key
        folders = (
            [root]
            if (root / "metrics.json").exists()
            else [root / str(seed) for seed in range(17, 22)]
        )
        for f in folders:
            m = read(f / "run_meta.json")
            perf = (
                go_stats(f)
                if "stats" in m
                else dict(
                    train_s=m["train_seconds"],
                    rss_mib=m["peak_rss_mib"],
                    infer_windows_s=m["test_windows"] / m["infer_seconds"],
                    infer_window_p95_ms=m["p95_window_ms"],
                )
            )
            full.append(dict(method=key, run=str(f), **scores(f), **perf))
            for metric, interval in read(f / "metrics.json")["ci95"].items():
                cis.append(
                    dict(
                        method=key,
                        run=str(f),
                        metric=metric,
                        low=interval["bounds"][0],
                        high=interval["bounds"][1],
                        valid=interval["valid_repeats"],
                    )
                )
        df = pd.DataFrame([r for r in full if r["method"] == key]).select_dtypes("number")
        row = dict(
            method=key,
            mode="offline" if len(folders) > 1 else "stream_replay",
            runs=len(folders),
            **df.mean().to_dict(),
            **{c + "_sd": v for c, v in df.std().dropna().items()},
        )
        rows.append(row)
        for metric in ("f1", "pr_auc", "rss_mib", "precision", "recall"):
            nums[key + "_" + metric] = ru(row[metric], 1 if metric == "rss_mib" else 3)
        f = pd.read_csv(folders[0] / "predictions.csv", usecols=["label", "score", "split"]).query(
            "split=='test'"
        )
        p, r, _ = precision_recall_curve(f.label, f.score, drop_intermediate=True)
        ax.step(r, p, where="post", label=label, linewidth=1.25, linestyle=LINE_STYLES[index])
    savefig("pr", ax, "Полнота", "Точность")
    comparison = pd.DataFrame(rows)
    comparison.to_csv(RESULT / "comparison.csv", index=False)
    table("E1", comparison)
    table("E1_runs", pd.DataFrame(full))
    table("E1_intervals", pd.DataFrame(cis))
    summary = []
    for row in rows:

        def fmt(k):
            return ru(row[k]) + (" ± " + ru(row[k + "_sd"]) if row["runs"] > 1 else "")

        summary.append(
            {
                "Метод": METHODS[row["method"]],
                "F1": fmt("f1"),
                "AP": fmt("pr_auc"),
                "Полнота": ru(row["recall"]),
            }
        )
    table("quality", pd.DataFrame(summary))
    go_tables = {}
    for name in ("E2", "E3", "E4", "E6"):
        records = []
        for f in sorted((RUN / name).iterdir()):
            cfg = read(f / "run_meta.json")["config"]
            records.append(
                dict(
                    setting=f.name,
                    w=cfg["Window"] / 1000,
                    s=cfg["Step"] / 1000,
                    features=cfg["Mask"],
                    stride=cfg["Every"],
                    speed=cfg["Speed"],
                    mode=cfg["Mode"],
                    hosts=cfg["Nodes"],
                    peers=cfg["Neighbours"],
                    **go_stats(f),
                    **(scores(f) if (f / "metrics.json").exists() else {}),
                )
            )
        df = pd.DataFrame(records)
        table(name, df)
        go_tables[name] = df
    e2 = go_tables["E2"]
    for field, name, lab in [("f1", "window", "F1"), ("rss_mib", "memory", "Пиковая RSS, МиБ")]:
        ax = panel()
        for divisor in (1, 2):
            line = e2.loc[e2.w / e2.s == divisor].sort_values("w")
            ax.plot(
                line.w,
                line[field],
                "o-" if divisor == 1 else "s--",
                label="Шаг равен окну" if divisor == 1 else "Шаг равен половине окна",
            )
        savefig(name, ax, "Длина окна, с", lab)
    best = e2.loc[e2.f1.idxmax()]
    nums.update(
        window_f1=ru(best.f1),
        window_w=ru(best.w, 0),
        window_s=ru(best.s, 0),
        window_low=ru(e2.f1.min()),
    )
    for _, r in go_tables["E3"].iterrows():
        nums["f" + str(int(r.features))] = ru(r.f1)
    for _, r in go_tables["E4"].iterrows():
        nums[r.setting] = ru(r.f1) if r["mode"] == "fast" else ru(r.events_s, 0)
    for _, r in go_tables["E6"].iterrows():
        for key in ("f1", "rss_mib", "heap_mib", "hosts_evicted"):
            nums[r.setting + "_" + key] = ru(
                r[key], 0 if key == "hosts_evicted" else 3 if key == "f1" else 1
            )
    group = []
    for d in sorted((RUN / "E5").iterdir()):
        sample = []
        for seed in range(17, 22):
            p = d / str(seed)
            if (p / "reuse.json").exists():
                p = Path(read(p / "reuse.json")["source"])
            sample.append(scores(p))
        a = pd.DataFrame(sample)
        group.append(
            dict(setting=d.name, **a.mean().to_dict(), **{k + "_sd": v for k, v in a.std().items()})
        )
    e5 = pd.DataFrame(group).set_index("setting")
    reference = e5.loc["within_day_chrono_duplicates0_forbidden0"]
    for k in ("f1", "pr_auc"):
        e5[k + "_delta"] = e5[k] - reference[k]
        e5[k + "_relative_pct"] = 100 * e5[k + "_delta"] / reference[k]
        extreme = e5.loc["random_diagnostic_duplicates1_forbidden1"]
        nums["diag_" + k] = ru(extreme[k])
        nums["delta_" + k] = ru(extreme[k + "_delta"])
        nums["relative_" + k] = ru(extreme[k + "_relative_pct"], 1)
    table("E5", e5.reset_index())
    nums["random_clean"] = ru(e5.loc["random_diagnostic_duplicates0_forbidden0", "f1"])
    nums["dup_clean"] = ru(e5.loc["within_day_chrono_duplicates1_forbidden0", "f1"])
    bench = []
    for n in (1, 2, 4, 8):
        for rep in range(1, 6):
            bench.append(dict(shards=n, rep=rep, **go_stats(RESULT / "bench" / f"n{n}" / str(rep))))
    b = pd.DataFrame(bench)
    table("bench_runs", b)
    g = b.drop(columns="rep").groupby("shards")
    med = g.median()
    spread = med.join(g.quantile(0.25).add_suffix("_q1")).join(g.quantile(0.75).add_suffix("_q3"))
    table("bench", spread.reset_index())
    provenance = read(RESULT / "bench/n1/1/provenance.json")
    (RESULT / "bench/summary.json").write_text(
        json.dumps(
            dict(
                environment=provenance,
                mode="fast",
                warmups=1,
                repetitions=5,
                rows=spread.reset_index().to_dict("records"),
            ),
            indent=2,
        )
    )
    peak = med.events_s.idxmax()
    nums.update(
        bench_n=str(peak),
        bench_rate=ru(med.at[peak, "events_s"], 0),
        bench_p95=ru(med.at[peak, "event_p95_us"], 0),
        bench_q1=ru(spread.at[peak, "events_s_q1"], 0),
        bench_q3=ru(spread.at[peak, "events_s_q3"], 0),
        bench_one=ru(med.at[1, "events_s"], 0),
        bench_eight=ru(med.at[8, "events_s"], 0),
    )
    ax = panel()
    ax.errorbar(
        med.index,
        med.events_s / 1000,
        yerr=[
            (med.events_s - g.quantile(0.25).events_s) / 1000,
            (g.quantile(0.75).events_s - med.events_s) / 1000,
        ],
        fmt="o-",
        capsize=4,
    )
    ax.set_xticks(med.index)
    savefig("scaling", ax, "Число шардов", "Тысяч событий/с", False)
    ax = panel()
    for index, n in enumerate((1, 2, 4, 8)):
        q = read(RESULT / "bench" / f"n{n}" / "1/run_meta.json")["stats"]["Measurement"][
            "LatencyCDF"
        ]
        ix = sorted(map(int, q))
        ax.step(
            [q[str(i)] for i in ix],
            np.array(ix) / 100,
            where="post",
            label=f"N = {n}",
            linestyle=LINE_STYLES[index],
        )
    ax.set_xscale("log")
    savefig("cdf", ax, "Задержка события, мкс (логарифмическая шкала)", "Накопленная доля")
    delay = pd.read_csv(RUN / "E7/delay.csv")
    d = delay.groupby("method").agg(
        episodes=("detected", "size"),
        detected=("detected", "sum"),
        median_delay_ms=("delay_ms", "median"),
    )
    table("E7_episodes", d.reset_index())
    for key in ("stat", "xgboost", "graphsage"):
        nums[key + "_detected"] = ru(d.at[key, "detected"], 0)
    nums["episodes"] = ru(d.at["stat", "episodes"], 0)
    errs = pd.read_csv(RUN / "E7/errors.csv")
    table("E7_errors", errs)
    table("E7_delay", delay)
    examples = pd.read_csv(RUN / "E7/examples.csv")
    table("E7_examples", examples)
    for kind, prefix in [("false_positive", "fp"), ("false_negative", "fn")]:
        example = examples.loc[(examples.method == "stat") & (examples.kind == kind)].iloc[0]
        nums[f"example_{prefix}_out"] = ru(example.out_deg, 0)
        nums[f"example_{prefix}_new"] = ru(example.new_out, 0)
    misses = errs.groupby("method").false_positive.sum()
    nums["stat_fp"] = ru(misses["stat"], 0)
    nums["classes"] = ", ".join(sorted(set(errs.attack_type) - {"BENIGN"}))
    nums["heartbleed_missed"] = ru(
        errs.query("method=='stat' and attack_type=='Heartbleed'").missed.iloc[0], 0
    )
    nums["median_delay_s"] = ru(d.at["stat", "median_delay_ms"] / 1000, 0)
    (RESULT / "numbers.json").write_text(json.dumps(nums, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
