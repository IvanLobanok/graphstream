"""Generate flow records for tests and CI; no network access."""

import argparse
import csv
import math
import random
from datetime import datetime, timezone
from pathlib import Path

from graphstream_research.data.clean import COLUMNS


def generate(path: Path, seed: int = 17) -> None:
    rng = random.Random(seed)
    hosts = [f"10.0.0.{i}" for i in range(1, 201)]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(COLUMNS)
        for day in range(5):
            for minute in range(1440):
                ts = 1499040000000 + (day * 1440 + minute) * 60000
                date = datetime.fromtimestamp(ts / 1000, timezone.utc).date().isoformat()
                background = 2 + round(2 * (1 - math.cos(minute * math.tau / 1440)))
                events = [
                    (rng.choice(hosts), rng.choice(hosts), "BENIGN") for _ in range(background)
                ]
                if minute % 30 == 0:
                    events.extend((hosts[0], h, "scan") for h in rng.sample(hosts[6:], 20))
                if minute % 60 == 2:
                    events.extend((h, hosts[1], "flood") for h in rng.sample(hosts[6:], 30))
                if minute % 45 == 4:
                    events.extend([(hosts[2], hosts[3], "brute")] * 18)
                if minute % 7 == 0:
                    events.append((hosts[4], hosts[5], "beacon"))
                for offset, (src, dst, label) in enumerate(events):
                    fwd = rng.randint(1, 15)
                    bwd = 0 if label in ("scan", "brute") else rng.randint(1, 8)
                    rst = int(label == "brute")
                    size = (
                        80000
                        if label == "flood"
                        else 16
                        if label == "beacon"
                        else rng.randint(20, 1600)
                    )
                    writer.writerow(
                        [
                            ts + offset * 100,
                            src,
                            dst,
                            rng.randrange(1024, 65536),
                            22 if label == "brute" else 443,
                            6,
                            rng.randint(10, 10000),
                            fwd,
                            bwd,
                            size,
                            bwd * 90,
                            1,
                            rst,
                            int(bwd > 0),
                            int(not bwd or rst),
                            int(label != "BENIGN"),
                            label,
                            date,
                        ]
                    )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("output", type=Path)
    p.add_argument("--seed", type=int, default=17)
    args = p.parse_args()
    generate(args.output, args.seed)
