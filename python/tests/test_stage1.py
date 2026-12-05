import numpy as np
import pandas as pd
import pytest
from sklearn.metrics import average_precision_score

from graphstream_research.data.clean import COLUMNS, local_times
from graphstream_research.evaluation.evaluate import evaluate
from graphstream_research.splits.manifest import assign, build
from tools.make_synthetic import generate


@pytest.fixture
def days():
    return pd.DataFrame({"day": np.repeat(["a", "b", "c"], 100), "ts_ms": np.arange(300)})


def test_boundaries(days):
    m = build(days, "within_day_chrono", 17, "synthetic", {})
    assert [
        assign(m, a, b) for a, b in [(0, 60), (59, 61), (60, 80), (79, 81), (80, 100), (99, 101)]
    ] == ["train", "gap", "val", "gap", "test", "gap"]
    sets = {s: set() for s in ("train", "val", "test")}
    for start in range(0, 296, 3):
        part = assign(m, start, start + 5)
        if part in sets:
            sets[part].update(range(start, start + 5))
    assert not (
        sets["train"] & sets["val"] or sets["val"] & sets["test"] or sets["train"] & sets["test"]
    )


def test_modes(days):
    m = build(days, "by_day", 17, "synthetic", {})
    assert [assign(m, i, i + 1) for i in [0, 100, 200]] == ["train", "val", "test"]

    def assignments(seed):
        manifest = build(days, "random_diagnostic", seed, "synthetic", {})
        return [assign(manifest, i, i + 5) for i in range(200)]

    assert assignments(17) == assignments(17) and assignments(17) != assignments(42)


def test_local_clock():
    times = local_times(pd.Series(["4/7/2017 12:55", "4/7/2017 1:05"]), "Tuesday")
    assert times.dt.hour.tolist() == [12, 13]
    assert times.diff().iloc[1] == pd.Timedelta(minutes=10)


def predictions(scores, labels):
    n = len(scores)
    return pd.DataFrame(
        dict(
            score=list(scores) * 2,
            label=list(labels) * 2,
            split=["val"] * n + ["test"] * n,
            window_id=list(range(n)) * 2,
            window_start_ms=list(range(n)) * 2,
        )
    )


def test_perfect(tmp_path):
    result = evaluate(predictions([0, 1], [0, 1]), tmp_path, repeats=5)
    assert result["f1"] == result["pr_auc"] == 1


def test_hand_example(tmp_path):
    f = predictions([0.9, 0.8, 0.1], [1, 0, 1])
    m = evaluate(f, tmp_path, repeats=3)
    assert m["f1"] == pytest.approx(0.8)
    assert m["pr_auc"] == pytest.approx((1 + 2 / 3) / 2)
    assert m["fpr"] == 1


def test_random(tmp_path):
    rng = np.random.default_rng(42)
    f = predictions(rng.random(2000), rng.binomial(1, 0.2, 2000))
    m = evaluate(f, tmp_path, repeats=10)
    assert abs(m["pr_auc"] - f.label.mean()) < 0.04
    assert m["pr_auc"] == pytest.approx(average_precision_score(f.label, f.score))


def test_no_validation_positives(tmp_path):
    with pytest.raises(ValueError, match="validation"):
        evaluate(predictions([0.1, 0.2], [0, 0]), tmp_path)


def test_generator(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    for p in (a, b):
        generate(p, 9)
    assert a.read_bytes() == b.read_bytes()
    f = pd.read_csv(a)
    assert f.columns.tolist() == COLUMNS and f.ts_ms.is_monotonic_increasing
    assert set(f.attack_type) == {"BENIGN", "scan", "brute", "flood", "beacon"}
    assert (f.failed == ((f.bwd_pkts == 0) | (f.rst_flag > 0))).all()


def test_time_bootstrap_uses_grid_even_when_windows_are_empty(tmp_path):
    frame = predictions([0.1, 0.9, 0.5, 0.5], [0, 1, 1, 0])
    frame["window_id"] = [0, 0, 2, 4] * 2
    frame["window_start_ms"] = frame.window_id * 30000
    result = evaluate(frame, tmp_path, repeats=10, block_size=4)
    assert result["bootstrap"]["blocks"] == 2
    assert result["pr_auc"] == pytest.approx(average_precision_score(frame.label, frame.score))


def test_threshold_does_not_depend_on_test_labels(tmp_path):
    import json

    frame = predictions([0.1, 0.3, 0.7, 0.8], [0, 0, 1, 1])
    evaluate(frame, tmp_path, repeats=2)
    selected = json.loads((tmp_path / "threshold.json").read_text())["threshold"]
    frame.loc[frame.split == "test", "label"] = [1, 1, 0, 0]
    evaluate(frame, tmp_path, repeats=2)
    assert json.loads((tmp_path / "threshold.json").read_text())["threshold"] == selected == 0.7
