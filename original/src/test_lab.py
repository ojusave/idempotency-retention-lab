import hashlib
import json
import unittest
from itertools import combinations

from lab import PROBES, ROOT, dump, model, run, schedules, separates, split
from stress import challenge

raw = json.loads((ROOT / "results/replay.json").read_text())
rows = raw["rows"]


class TestReplay(unittest.TestCase):
    def test_total(self):
        self.assertEqual(len(set(schedules())), 193)
        self.assertEqual(len({(r["cap"], r["mode"], r["seq"]) for r in rows}), 1930)

    def test_order(self):
        self.assertTrue(
            all(s.index("L") < s.index("R") < s.index("Q") for s in schedules())
        )

    def test_snapshot(self):
        self.assertTrue(all(r["old"] == 0 for r in rows))
        self.assertTrue(any(r["obs"]["F"] == 1 for r in rows))

    def test_retain(self):
        for r in rows:
            if r["mode"] == "retain":
                self.assertEqual(r["effects"], int(r["reply"] == "booked"))

    def test_booked_counts(self):
        for k, n in [("fresh", 38), ("retain", 0), ("prune", 22), ("wait", 0), ("late", 5)]:
            self.assertEqual(sum(r["mode"] == k and r["effects"] == 2 for r in rows), n)

    def test_early(self):
        group = [
            r
            for r in rows
            if r["mode"] == "fresh" and r["cap"] == 2 and r["reply"] == "booked"
        ]
        bins = split(group, PROBES[:5])
        self.assertEqual(len(bins), 6)
        self.assertEqual([len(b) for b in bins if not separates(b, [])], [37])

    def test_sold_out(self):
        self.assertEqual(
            {model(1, "fresh", s)["effects"] for s in ["OLRQ", "LORQ", "LPRQ"]}, {0, 1}
        )
        self.assertTrue(
            all(
                model(1, "fresh", s)["reply"] == "full"
                for s in ["OLRQ", "LORQ", "LPRQ"]
            )
        )

    def test_all_subsets(self):
        for g in raw["stats"]:
            rr = [
                r for r in rows if all(r[k] == g[k] for k in ["cap", "mode", "reply"])
            ]
            for a, b in combinations(g["minimal"], 2):
                self.assertFalse(set(a) <= set(b) or set(b) <= set(a))
            for n in range(len(PROBES) + 1):
                for probes in combinations(PROBES, n):
                    self.assertEqual(
                        any(set(z) <= set(probes) for z in g["minimal"]),
                        separates(rr, probes),
                    )

    def test_digests(self):
        self.assertEqual(len(raw["audit"]), 2)
        for item in raw["audit"]:
            self.assertEqual(
                item["sha256"], hashlib.sha256(dump(rows).encode()).hexdigest()
            )

    def test_challenge(self):
        self.assertEqual(challenge("SQLite")["different"], ["settledOriginal"])

    def test_live_sqlite(self):
        self.assertEqual(run(["SQLite"])["rows"], rows)


if __name__ == "__main__":
    unittest.main()
