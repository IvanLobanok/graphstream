"""Clean the original UNB labelled flow archive in bounded batches."""

import hashlib
import io
import json
from collections import Counter
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import duckdb
import numpy as np
import pandas as pd

RAW = Path("data/raw/GeneratedLabelledFlows.zip")
OUT = Path("data/processed")
FIELDS = {
    "Source IP": "src",
    "Destination IP": "dst",
    "Source Port": "sport",
    "Destination Port": "dport",
    "Protocol": "proto",
    "Flow Duration": "duration_us",
    "Total Fwd Packets": "fwd_pkts",
    "Total Backward Packets": "bwd_pkts",
    "Total Length of Fwd Packets": "fwd_bytes",
    "Total Length of Bwd Packets": "bwd_bytes",
    "SYN Flag Count": "syn_flag",
    "RST Flag Count": "rst_flag",
    "ACK Flag Count": "ack_flag",
    "Label": "attack_type",
}
COLUMNS = [
    "ts_ms",
    "src",
    "dst",
    "sport",
    "dport",
    "proto",
    "duration_us",
    "fwd_pkts",
    "bwd_pkts",
    "fwd_bytes",
    "bwd_bytes",
    "syn_flag",
    "rst_flag",
    "ack_flag",
    "failed",
    "label_bin",
    "attack_type",
    "day",
]
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday"]


def local_times(values: pd.Series, weekday: str) -> pd.Series:
    parsed = pd.to_datetime(values, format="mixed", dayfirst=True)
    hours = parsed.dt.hour
    if not hours.isin([1, 2, 3, 4, 5, 8, 9, 10, 11, 12]).all():
        raise ValueError("Unexpected capture hour; review source clock")
    if not parsed.dt.day_name().eq(weekday).all():
        raise ValueError("Source date disagrees with archive member")
    return (parsed + pd.to_timedelta(12 * (hours <= 5).astype(int), unit="h")).dt.tz_localize(
        "America/Moncton"
    )


def clean(keep_duplicates: bool = False) -> None:
    output = OUT / "diagnostic_duplicates" if keep_duplicates else OUT
    output.mkdir(parents=True, exist_ok=True)
    Path("results").mkdir(exist_ok=True)
    stats, nan, infinite = Counter(), Counter(), Counter()
    files, shard = {}, 0
    with TemporaryDirectory(dir=output) as tmp, ZipFile(RAW) as archive:
        for weekday in DAYS:
            seen = set()
            for name in sorted(
                n for n in archive.namelist() if weekday in n and n.endswith(".csv")
            ):
                hourly, reversals, last = Counter(), 0, None
                with archive.open(name) as stream:
                    header = next(stream)
                    while lines := list(islice(stream, 32000)):
                        stats["rows_before"] += len(lines)
                        rows, keep = [], []
                        for line in lines:
                            raw = line.rstrip(b"\r\n")
                            if not raw.strip(b", "):
                                stats["empty_records"] += 1
                                continue
                            rows.append(raw)
                            keep.append(raw not in seen)
                            seen.add(raw)
                        if not rows:
                            continue
                        frame = pd.read_csv(
                            io.BytesIO(header + b"\n".join(rows)),
                            encoding="cp1252",
                            low_memory=False,
                        )
                        frame.columns = frame.columns.str.strip()
                        frame = frame.rename(columns=FIELDS)
                        numeric = frame.drop(
                            columns=["Flow ID", "src", "dst", "Timestamp", "attack_type"]
                        )
                        for col in numeric:
                            vals = pd.to_numeric(numeric[col], errors="raise")
                            nan[col] += int(vals.isna().sum())
                            infinite[col] += int(np.isinf(vals).sum())
                            frame[col] = vals.replace([np.inf, -np.inf], np.nan)
                        ts = local_times(frame.pop("Timestamp"), weekday)
                        hourly.update(ts.dt.hour.value_counts().to_dict())
                        reversals += int((ts.diff() < pd.Timedelta(0)).sum())
                        reversals += int(last is not None and ts.iloc[0] < last)
                        last = ts.iloc[-1]
                        frame["ts_ms"] = ts.astype("int64") // 1_000_000
                        frame["day"] = ts.dt.strftime("%Y-%m-%d")
                        stats["exact_duplicates"] += len(keep) - sum(keep)
                        if not keep_duplicates:
                            frame = frame.loc[keep].copy()
                        frame["failed"] = ((frame.bwd_pkts == 0) | (frame.rst_flag > 0)).astype(int)
                        frame["label_bin"] = (frame.attack_type != "BENIGN").astype(int)
                        if frame[COLUMNS].isna().any().any():
                            raise ValueError("Missing canonical field")
                        ints = [c for c in COLUMNS if c not in ("src", "dst", "day", "attack_type")]
                        if (frame[ints] % 1 != 0).any().any():
                            raise ValueError("Non-integral canonical field")
                        frame[ints] = frame[ints].astype("int64")
                        invalid = (
                            frame[["duration_us", "fwd_pkts", "bwd_pkts", "fwd_bytes", "bwd_bytes"]]
                            < 0
                        ).any(axis=1)
                        stats["negative_duration_or_volume"] += int(invalid.sum())
                        frame = frame.loc[~invalid].drop(columns=["Flow ID", "Fwd Header Length.1"])
                        frame["_ordinal"] = np.arange(len(frame)) + stats["rows_after"]
                        stats["rows_after"] += len(frame)
                        frame.to_parquet(f"{tmp}/part{shard}.parquet", index=False)
                        shard += 1
                files[name] = dict(
                    hour_counts=dict(sorted(hourly.items())), source_time_reversals=reversals
                )
                print(name, stats["rows_after"], flush=True)
        db = duckdb.connect()
        db.execute("SET threads=2")
        db.execute("SET memory_limit='900MB'")
        db.execute(f"SET temp_directory='{tmp}/sort'")
        db.execute(f"CREATE VIEW flows AS SELECT * FROM read_parquet('{tmp}/part*.parquet')")
        full = Path(tmp) / "full.parquet"
        csv = Path(tmp) / "clean.csv"
        db.execute(
            f"COPY (SELECT * EXCLUDE (_ordinal) FROM flows ORDER BY ts_ms, _ordinal) TO '{full}' (FORMAT parquet)"
        )
        db.execute(
            f"COPY (SELECT {','.join(COLUMNS)} FROM read_parquet('{full}')) TO '{csv}' (HEADER)"
        )
        labels = db.execute(
            "SELECT day, attack_type, count(*) AS n FROM flows GROUP BY ALL ORDER BY ALL"
        ).df()
        report = dict(
            stats,
            files=files,
            nan_cells={k: v for k, v in nan.items() if v},
            infinite_cells={k: v for k, v in infinite.items() if v},
            labels_by_day=labels.to_dict("records"),
            archive_sha256=hashlib.file_digest(RAW.open("rb"), "sha256").hexdigest(),
            clock="America/Moncton; observed 01..05 mapped to 13..17; seconds as supplied",
            labels="As supplied by UNB; independent corrected labels not applied",
        )
        db.close()
        full.replace(output / "flows_clean_full.parquet")
        csv.replace(output / "flows_clean.csv")
        report_path = output / "data_report.json" if keep_duplicates else Path("results/data_report.json")
        report_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False)
        )


if __name__ == "__main__":
    import argparse
    cli = argparse.ArgumentParser()
    cli.add_argument("--keep-duplicates", action="store_true")
    clean(cli.parse_args().keep_duplicates)
