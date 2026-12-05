"""Fit window-level offline models with train-only preprocessing and validation selection."""

import argparse
import copy
import resource
import time
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score
from xgboost import XGBClassifier

from graphstream_research.splits.manifest import save
from graphstream_research.evaluation.evaluate import evaluate
from graphstream_research.windows.dataset import FEATURES


def train(root: Path, out: Path, method: str, seed: int, forbidden: bool = False) -> None:
    df = pd.read_parquet(root / "nodes.parquet")
    x = df[FEATURES].to_numpy(dtype=np.float32, copy=True)
    for i, name in enumerate(FEATURES):
        if name != "failed_ratio_out":
            x[:, i] = np.log1p(x[:, i])
    if forbidden:
        import ipaddress

        mapping = {ip: int(ipaddress.ip_address(ip)) for ip in df.host.unique()}
        x = np.column_stack([x, df.host.map(mapping), df.window_start_ms, df.mean_dport]).astype(
            np.float32
        )
    y = df.label.to_numpy(dtype=np.float32)
    tr, va, te = (df.split.eq(part).to_numpy() for part in ("train", "val", "test"))
    if not all(y[m].any() for m in (tr, va, te)):
        raise ValueError("Missing positives")
    start = time.perf_counter()
    out.mkdir(parents=True, exist_ok=True)
    _, offsets = np.unique(df.window_id, return_index=True)
    ends = np.r_[offsets[1:], len(df)]
    times = []
    if method == "xgboost":
        best = -1
        for depth in (3, 5):
            candidate = XGBClassifier(
                max_depth=depth,
                n_estimators=90,
                learning_rate=0.13,
                subsample=0.85,
                colsample_bytree=0.9,
                early_stopping_rounds=8,
                random_state=seed,
                n_jobs=2,
                tree_method="hist",
                eval_metric="logloss",
            )
            candidate.fit(x[tr], y[tr], eval_set=[(x[va], y[va])], verbose=False)
            ap = average_precision_score(y[va], candidate.predict_proba(x[va])[:, 1])
            if ap > best:
                best, model = ap, candidate
        model.save_model(out / "model.ubj")
        train_time = time.perf_counter() - start
        scores = model.predict_proba(x)[:, 1].astype(float)
        for a, b in zip(offsets, ends):
            if te[a]:
                t = time.perf_counter()
                model.predict_proba(x[a:b])
                times.append(time.perf_counter() - t)
        details = dict(depth=model.max_depth, iteration=model.best_iteration, val_ap=float(best))
    else:
        import torch
        from torch_geometric.nn import SAGEConv

        torch.manual_seed(seed)
        torch.set_num_threads(2)

        class Network(torch.nn.Module):
            def __init__(self):
                super().__init__()
                self.first = SAGEConv(x.shape[1], 16)
                self.second = SAGEConv(16, 1)

            def forward(self, v, e):
                return self.second(self.first(v, e).relu(), e).flatten()

        mean = x[tr].mean(axis=0, dtype=np.float64)
        scale = x[tr].std(axis=0, dtype=np.float64)
        scale[scale < 1e-8] = 1
        z = torch.tensor((x - mean) / scale, dtype=torch.float32)
        truth = torch.from_numpy(y)
        ed = pd.read_parquet(root / "edges.parquet").sort_values("window_id")
        index = pd.MultiIndex.from_frame(df[["window_id", "host"]])
        src = index.get_indexer(pd.MultiIndex.from_arrays([ed.window_id, ed.src]))
        dst = index.get_indexer(pd.MultiIndex.from_arrays([ed.window_id, ed.dst]))
        if min(src.min(), dst.min()) < 0:
            raise ValueError("Unmatched edge")
        edge = torch.tensor(np.stack((src, dst)))
        epos = np.searchsorted(ed.window_id.to_numpy(), df.window_id.iloc[offsets])
        eend = np.r_[epos[1:], len(ed)]
        parts = df.split.iloc[offsets].to_numpy()

        def graphs(part, limit):
            j = 0
            while j < len(parts):
                if parts[j] != part:
                    j += 1
                    continue
                k = j + 1
                while k < len(parts) and parts[k] == part and k - j < limit:
                    k += 1
                a, b = offsets[j], ends[k - 1]
                directed = edge[:, epos[j] : eend[k - 1]] - int(a)
                yield a, b, torch.cat([directed, directed.flip(0)], dim=1)
                j = k

        model = Network()
        optim = torch.optim.Adam(model.parameters(), lr=0.004)
        lossfn = torch.nn.BCEWithLogitsLoss(
            pos_weight=torch.tensor((len(y[tr]) - sum(y[tr])) / sum(y[tr]), dtype=torch.float32)
        )
        history = []
        best = -1
        best_epoch = 0
        for epoch in range(1, 16):
            model.train()
            for a, b, e in graphs("train", 32):
                optim.zero_grad()
                loss = lossfn(model(z[a:b], e), truth[a:b])
                loss.backward()
                optim.step()
            model.eval()
            with torch.no_grad():
                pv = np.concatenate(
                    [model(z[a:b], e).sigmoid().numpy() for a, b, e in graphs("val", 32)]
                )
            ap = average_precision_score(y[va], pv)
            history.append(float(ap))
            if ap > best + 1e-6:
                best = ap
                best_epoch = epoch
                state = copy.deepcopy(model.state_dict())
            if epoch - best_epoch >= 4:
                break
        model.load_state_dict(state)
        model.eval()
        torch.save(dict(state=state, mean=mean.tolist(), scale=scale.tolist()), out / "model.pt")
        train_time = time.perf_counter() - start
        scores = np.empty(len(y))
        with torch.no_grad():
            for part in ("train", "val", "test"):
                for a, b, e in graphs(part, 1 if part == "test" else 32):
                    t = time.perf_counter()
                    scores[a:b] = model(z[a:b], e).sigmoid().numpy()
                    if part == "test":
                        times.append(time.perf_counter() - t)
        details = dict(
            val_ap=float(best),
            epochs=history,
            best_epoch=best_epoch,
            train_positives=int(y[tr].sum()),
        )
    preds = df[["host", "window_id", "window_start_ms", "split"]].assign(
        score=scores, label=y.astype(int)
    )
    preds.to_csv(out / "predictions.csv", index=False)
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    metrics = evaluate(preds, out)
    save(
        out / "run_meta.json",
        dict(
            method=method,
            seed=seed,
            train_seconds=train_time,
            peak_rss_mib=peak,
            test_windows=len(times),
            infer_seconds=sum(times),
            p95_window_ms=float(np.percentile(times, 95) * 1000),
            forbidden=forbidden,
            **details,
        ),
    )
    print(method, seed, metrics["f1"], metrics["pr_auc"], flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("data", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("method", choices=["graphsage", "xgboost"])
    p.add_argument("--seed", type=int, default=17)
    p.add_argument("--forbidden", action="store_true")
    args = p.parse_args()
    train(args.data, args.out, args.method, args.seed, args.forbidden)
