"""Audit duplicate observable vectors, calendar boundaries and host overlap."""

import argparse
import json
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow.parquet as pq

from graphstream_research.models.flow_baseline import EXCLUDE
from graphstream_research.windows.dataset import FEATURES
from graphstream_research.splits.manifest import assign, save


def boundaries(data: pd.DataFrame, manifest: dict, width: int) -> list:
    problems = []
    for row in data[["window_start_ms", "split"]].drop_duplicates().itertuples(index=False):
        if row.split != assign(manifest, row.window_start_ms, row.window_start_ms + width):
            problems.append(dict(start=int(row.window_start_ms), split=row.split))
    blocks = manifest["blocks"]
    for first, later in zip(blocks, blocks[1:]):
        if first["end_ms"] > later["start_ms"]:
            problems.append(dict(overlap=first["end_ms"] - later["start_ms"]))
    return problems


def duplicates(db, query, features):
    # Identical typed numeric tuples receive the same 64-bit engine hash.
    cols = ",".join('"' + c.replace('"', '""') + '"' for c in features)
    both, total, groups = db.execute(f"""WITH by_hash AS
      (SELECT hash({cols}) h,count(*) n,count(distinct split) parts FROM ({query}) q GROUP BY h)
      SELECT coalesce(sum(n) FILTER (WHERE parts>1),0),sum(n),count(*) FILTER(WHERE parts>1) FROM by_hash""").fetchone()
    return dict(
        cross_split_rows=int(both),
        total=int(total),
        fraction=float(both / total),
        shared_hashes=int(groups),
    )


def audit(root: Path, manifest_path: Path, flows: Path, out: Path, width: int):
    m = json.loads(manifest_path.read_text())
    d = pd.read_parquet(root / "nodes.parquet")
    db = duckdb.connect()
    db.execute("SET threads=2")
    db.execute("SET memory_limit='850MB'")
    blocks = pd.DataFrame(m["blocks"])
    db.register("blocks", blocks)
    db.register("nodes", d)
    extras = [c for c in pq.ParquetFile(flows).schema_arrow.names if c not in EXCLUDE]
    path = str(flows).replace("'", "''")
    q = f"SELECT f.*,b.split FROM read_parquet('{path}') f JOIN blocks b ON f.ts_ms>=b.start_ms AND f.ts_ms<b.end_ms"
    train = set(d.loc[d.split == "train", "host"])
    test = set(d.loc[d.split == "test", "host"])
    violations = boundaries(d, m, width)
    report = dict(
        window_duplicates=duplicates(db, "SELECT * FROM nodes", FEATURES),
        flow_duplicates=duplicates(db, q, extras),
        boundary_violations=violations,
        test_hosts=len(test),
        seen_test_hosts=len(test & train),
        seen_fraction=len(test & train) / len(test),
    )
    gaps = []
    for day, bs in blocks.groupby("day"):
        ranges = []
        for b in bs.itertuples():
            starts = d.loc[
                (d.window_start_ms >= b.start_ms) & (d.window_start_ms < b.end_ms),
                "window_start_ms",
            ]
            if len(starts):
                ranges.append((b.split, int(starts.min()), int(starts.max())))
        for (a, _, last), (b, first, _) in zip(ranges, ranges[1:]):
            gaps.append(
                dict(
                    day=day,
                    parts=[a, b],
                    between_starts_ms=first - last,
                    event_overlap_ms=max(0, last + width - first),
                )
            )
    report["gaps"] = gaps
    save(out / "audit_report.json", report)
    (out / "audit_report.md").write_text(f"""# Аудит общего разбиения

Проверено {len(d):,} пар «хост, окно». Обнаружено нарушений границ: {len(violations)}. Минимальное расстояние между началами крайних окон соседних частей дня — {min(g["between_starts_ms"] for g in gaps)} мс при ширине {width} мс.

Среди {len(test)} тестовых хостов {len(test & train)} встречались в train. Доля строк с числовым вектором, встречающимся в разных выборках, равна {report["window_duplicates"]["fraction"]:.4%} для окон и {report["flow_duplicates"]["fraction"]:.4%} для соединений. Сравнение использует 64-битный хеш числовых полей после канонизации, коллизии теоретически возможны. Одинаковые счётчики могут возникать при разных событиях. Совпадение значений само по себе не доказывает перенос целевой метки.
""")
    db.close()
    if violations:
        raise ValueError("Window boundaries failed")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--data", type=Path, default=Path("data/processed/windows"))
    p.add_argument("--manifest", type=Path, default=Path("configs/splits/within_day_chrono.json"))
    p.add_argument("--flows", type=Path, default=Path("data/processed/flows_clean_full.parquet"))
    p.add_argument("--out", type=Path, default=Path("results/audit"))
    p.add_argument("--width", type=int, default=60000)
    a = p.parse_args()
    audit(a.data, a.manifest, a.flows, a.out, a.width)
