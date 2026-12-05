import duckdb
import pandas as pd
from graphstream_research.audit.report import duplicates, boundaries


def test_repeated_vector():
    db = duckdb.connect()
    result = duplicates(
        db, "SELECT * FROM (VALUES (1,'train'),(1,'test'),(2,'val')) t(x,split)", ["x"]
    )
    assert result["cross_split_rows"] == 2
    db.close()


def test_boundaries():
    m = {
        "mode": "within_day_chrono",
        "blocks": [
            {"start_ms": 0, "end_ms": 4, "split": "train"},
            {"start_ms": 4, "end_ms": 8, "split": "test"},
        ],
    }
    d = pd.DataFrame({"window_start_ms": [1, 4], "split": ["train", "test"]})
    assert not boundaries(d, m, 2)
    d.loc[0, "window_start_ms"] = 3
    assert len(boundaries(d, m, 2)) == 1
