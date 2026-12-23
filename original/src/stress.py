"""A single out-of-model challenge, kept out of the solver's search."""

import argparse
from pathlib import Path

from lab import connect, dump, execute


def challenge(engine):
    with connect(engine) as (w, r, version):
        # T is a previously unmodelled, distinct intent from Sam.
        a, b = [execute(w, r, engine, 2, "fresh", seq) for seq in ["LRQO", "LRQT"]]
        assert a["reply"] == b["reply"] == "booked"
        assert a["effects"] == 2 and b["effects"] == 1
        changes = [k for k in a["obs"] if a["obs"][k] != b["obs"][k]]
        assert changes == ["settledOriginal"]
        return {
            "engine": engine,
            "version": version,
            "rows": [a, b],
            "different": changes,
        }


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--out", type=Path, default=Path("challenge.json"))
    p.add_argument(
        "--engines", nargs="+", choices=["SQLite", "DuckDB"], default=["SQLite"]
    )
    args = p.parse_args()
    result = [challenge(e) for e in args.engines]
    assert all(x["rows"] == result[0]["rows"] for x in result)
    args.out.write_text(dump(result) + "\n")
