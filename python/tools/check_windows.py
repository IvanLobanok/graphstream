"""Cross-language parity, determinism and invariance checks through the public CLI."""

import argparse
import json
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import yaml
from graphstream_research.windows.dataset import snapshots, compare
from graphstream_research.splits.manifest import build


def verify(binary: Path) -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        f = pd.read_csv("results/synthetic/flows_clean.csv").iloc[:2600].copy()
        source = root / "input.csv"
        f.to_csv(source, index=False)

        def run(tag, width, step, mode, shards=1, detector="stat"):
            m = build(f, mode, 17, "fixture", {})
            (root / "manifest.json").write_text(json.dumps(m))
            out = root / tag
            cfg = dict(
                input=str(source),
                manifest=str(root / "manifest.json"),
                out=str(out),
                window_ms=width,
                step_ms=step,
                shards=shards,
                detector=detector,
                export_features=True,
            )
            p = root / "config.yaml"
            p.write_text(yaml.safe_dump(cfg))
            subprocess.run(
                [binary.resolve(), "run", "--config", p], check=True, stderr=subprocess.DEVNULL
            )
            return m, out

        for w, s, mode in [
            (60000, 30000, "within_day_chrono"),
            (60000, 60000, "random_diagnostic"),
            (120000, 30000, "within_day_chrono"),
        ]:
            m, out = run("parity", w, s, mode)
            compare(snapshots(source, m, w, s)[0], out / "features.csv")
        for detector in ("stat", "hst", "rules"):
            f.to_csv(source, index=False)
            _, out = run("one", 60000, 30000, "within_day_chrono", detector=detector)
            original = (out / "predictions.csv").read_bytes()
            _, other = run("eight", 60000, 30000, "within_day_chrono", 8, detector)
            assert original == (other / "predictions.csv").read_bytes()
            full = pd.read_csv(out / "predictions.csv", float_precision="round_trip")
            f.assign(label_bin=np.arange(len(f)) % 2, attack_type="changed").to_csv(
                source, index=False
            )
            _, labels = run("labels", 60000, 30000, "within_day_chrono", detector=detector)
            changed = pd.read_csv(labels / "predictions.csv", float_precision="round_trip")
            pd.testing.assert_frame_equal(
                full.drop(columns="label"), changed.drop(columns="label"), check_exact=True
            )
            cut = f.ts_ms.iloc[1500]
            f.loc[f.ts_ms <= cut].to_csv(source, index=False)
            _, prefix = run("prefix", 60000, 30000, "within_day_chrono", detector=detector)
            short = pd.read_csv(prefix / "predictions.csv", float_precision="round_trip")

            def closed(df):
                return df.loc[df.window_start_ms + 60000 <= cut].reset_index(drop=True)

            assert len(closed(full))
            pd.testing.assert_frame_equal(closed(full), closed(short), check_exact=True)
            print(
                detector,
                "identical scores for label changes and closed prefixes; byte-identical across shard counts",
            )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("binary", type=Path)
    verify(p.parse_args().binary)
