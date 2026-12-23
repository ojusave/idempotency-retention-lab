"""Bounded booking histories. All databases and records are disposable."""

import argparse
import hashlib
import json
import sqlite3
from collections import defaultdict
from contextlib import contextmanager
from itertools import combinations, permutations, product
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
POLICIES = ["fresh", "retain", "prune", "wait", "late"]
# F: one fresh intent lookup at L. Q: after the retry response.
# D: after every scheduled write has finished (a stronger assumption).
PROBES = [
    "F",
    "owner",
    "original",
    "key",
    "other",
    "settledOwner",
    "settledOther",
    "settledOriginal",
]


def schedules():
    for original, other in product(["", "O"], ["", "P", "S", "PS"]):
        for events in permutations("LRQ" + original + other):
            if events.index("L") < events.index("R") < events.index("Q"):
                yield "".join(events)


@contextmanager
def connect(engine):
    with TemporaryDirectory(prefix="replay-") as tmp:
        path = Path(tmp) / "test.db"
        if engine == "SQLite":

            def open_db():
                return sqlite3.connect(path, isolation_level=None)

            version = sqlite3.sqlite_version
        elif engine == "DuckDB":
            import duckdb

            def open_db():
                return duckdb.connect(str(path), config={"threads": 1})

            version = duckdb.__version__
        else:
            raise ValueError(engine)
        w = open_db()
        try:
            if engine == "SQLite":
                w.execute("pragma journal_mode=wal")
            w.execute(
                "create table seat(n integer primary key, who varchar, attempt varchar, intent varchar)"
            )
            w.execute("create table receipt(k varchar primary key, answer varchar)")
            reader = open_db()
            try:
                yield w, reader, version
            finally:
                reader.close()
        finally:
            w.close()


def execute(w, reader, engine, capacity, mode, schedule):
    w.execute("delete from receipt")
    w.execute("delete from seat")

    # Only constant internal identifiers are used by the replay.
    def query(db, sql):
        return db.execute(sql).fetchone()[0]

    def count(db, where):
        return query(db, "select count(*) from seat where " + where)

    def attempt(a):
        who = "Pat" if a == "P" else "Sam"
        intent = "K" if a in "OR" else a
        key = "J" if a == "R" and mode == "fresh" else intent
        w.execute("begin")
        prior = w.execute(f"select answer from receipt where k='{key}'").fetchone()
        if prior:
            result = prior[0]
        else:
            n = count(w, "1=1")
            result = "full" if n >= capacity else "booked"
            if result == "booked":
                w.execute(f"insert into seat values ({n + 1},'{who}','{a}','{intent}')")
            w.execute(f"insert into receipt values ('{key}','{result}')")
        w.execute("commit")
        return result

    def scan(prefix):
        obs[prefix + "Owner" if prefix else "owner"] = count(w, "who='Sam'")
        obs[prefix + "Other" if prefix else "other"] = count(w, "attempt='S'")
        obs[prefix + "Original" if prefix else "original"] = count(w, "attempt='O'")

    obs = {}
    reader.execute("begin")
    snapshot_size = count(reader, "1=1")
    assert snapshot_size == 0
    for ev in schedule:
        if ev == "L":
            old = count(reader, "attempt='O'")
            reader.execute("commit")
            obs["F"] = count(reader, "attempt='O'")
        elif ev == "R":
            if mode == "prune":
                w.execute("delete from receipt where k='K'")
            answer = "skipped" if mode == "wait" else attempt("R")
        elif ev == "Q":
            scan("")
            obs["key"] = query(
                w, "select coalesce(max(answer),'absent') from receipt where k='K'"
            )
            if mode == "late":
                w.execute("delete from receipt where k='K'")
        else:
            attempt(ev)
    scan("settled")
    rows = w.execute("select who,attempt,intent from seat order by n").fetchall()
    effects = sum(1 for row in rows if row[2] == "K")
    return {
        "cap": capacity,
        "mode": mode,
        "seq": schedule,
        "old": old,
        "reply": answer,
        "obs": obs,
        "effects": effects,
        "rows": [list(r) for r in rows],
    }


def model(cap, mode, seq):
    # Independent Python transition specification, with no database dependencies.
    seats = []
    cache = {}
    obs = {}
    for a in seq:
        if a == "L":
            obs["F"] = int("O" in seats)
        elif a == "Q":
            obs.update(
                owner=sum(x != "P" for x in seats),
                original=int("O" in seats),
                other=int("S" in seats),
                key=cache.get("K", "absent"),
            )
            if mode == "late":
                cache.pop("K", None)
        elif a == "R" and mode == "wait":
            answer = "skipped"
        else:
            k = {"O": "K", "R": "J" if mode == "fresh" else "K", "S": "S", "P": "P"}[a]
            if a == "R" and mode == "prune":
                cache.pop("K", None)
            if k not in cache:
                if len(seats) < cap:
                    seats.append(a)
                    cache[k] = "booked"
                else:
                    cache[k] = "full"
            if a == "R":
                answer = cache[k]
    obs.update(
        settledOwner=sum(x != "P" for x in seats),
        settledOriginal=int("O" in seats),
        settledOther=int("S" in seats),
    )
    return {
        "cap": cap,
        "mode": mode,
        "seq": seq,
        "old": 0,
        "reply": answer,
        "obs": obs,
        "effects": sum(x in "OR" for x in seats),
        "rows": [
            ["Pat" if x == "P" else "Sam", x, "K" if x in "OR" else x] for x in seats
        ],
    }


def split(rows, keys):
    out = defaultdict(list)
    for row in rows:
        out[tuple(row["obs"][k] for k in keys)].append(row)
    return list(out.values())


def separates(rows, keys):
    return all(len({r["effects"] for r in g}) == 1 for g in split(rows, keys))


def minimal(rows):
    good = []
    for size in range(len(PROBES) + 1):
        for keys in combinations(PROBES, size):
            if any(set(g) <= set(keys) for g in good):
                continue
            if separates(rows, keys):
                good.append(list(keys))
    return good


def analyze(rows):
    stats = []
    for cap, mode in product([1, 2], POLICIES):
        rr = [r for r in rows if r["cap"] == cap and r["mode"] == mode]
        for answer in sorted({r["reply"] for r in rr}):
            g = [r for r in rr if r["reply"] == answer]
            stats.append(
                {
                    "cap": cap,
                    "mode": mode,
                    "reply": answer,
                    "n": len(g),
                    "counts": [sum(r["effects"] == v for r in g) for v in range(3)],
                    "unresolved": sum(
                        len({r["effects"] for r in b}) > 1 for b in split(g, PROBES[:5])
                    ),
                    "minimal": minimal(g),
                }
            )
    return stats


def dump(x):
    return json.dumps(x, sort_keys=True, separators=(",", ":"))


def run(engines):
    reference = [model(c, m, s) for c, m, s in product([1, 2], POLICIES, schedules())]
    audit = []
    for e in engines:
        with connect(e) as (w, reader, version):
            actual = []
            for expected in reference:
                row = execute(
                    w, reader, e, expected["cap"], expected["mode"], expected["seq"]
                )
                if row != expected:
                    raise ValueError((e, row, expected))
                actual.append(row)
            audit.append(
                {
                    "engine": e,
                    "version": version,
                    "matched": len(actual),
                    "sha256": hashlib.sha256(dump(actual).encode()).hexdigest(),
                }
            )
            print(audit[-1], flush=True)
    return {"audit": audit, "rows": actual, "stats": analyze(actual)}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--engines", nargs="+", default=["SQLite"], choices=["SQLite", "DuckDB"]
    )
    ap.add_argument("--out", type=Path, default=Path("replay.json"))
    args = ap.parse_args()
    args.out.write_text(dump(run(args.engines)) + "\n")
