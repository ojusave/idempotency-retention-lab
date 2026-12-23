"""Check paired interventions using emitted SQL rows and an order-only oracle."""
import json
import unittest
from lab import ROOT,PROBES,split,separates

class Timing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rows=json.loads((ROOT / "results/replay.json").read_text())["rows"]
        cls.A={(x["cap"],x["seq"]):x for x in rows if x["mode"]=="retain"}
        cls.B={(x["cap"],x["seq"]):x for x in rows if x["mode"]=="late"}
        cls.ok=[x for x in cls.B.values() if x["cap"]==2 and x["reply"]=="booked"]

    def test_matched(self):
        self.assertEqual(self.A.keys(),self.B.keys())
        self.assertEqual(len(self.A),386)
        changes=set()
        for k,a in self.A.items():
            b=self.B[k]
            self.assertEqual((a["old"],a["reply"]),(b["old"],b["reply"]))
            self.assertEqual([a["obs"][i] for i in PROBES[:5]],[b["obs"][i] for i in PROBES[:5]])
            if a["effects"]!=b["effects"]:
                changes.add(k)
                self.assertEqual((a["effects"],b["effects"]),(1,2))
        self.assertEqual(changes,{(2,"LRQO"+tail) for tail in ["","P","S","PS","SP"]})

    def test_coverage(self):
        self.assertEqual(len(self.ok),167)
        mixed=[g for g in split(self.ok,PROBES[:5]) if not separates(g,[])]
        self.assertEqual([len(g) for g in mixed],[57])
        self.assertEqual(sum(x["effects"]==2 for x in mixed[0]),5)
        self.assertTrue(all(x["obs"]["key"]=="booked" for x in mixed[0]))

    def test_two_read_rule(self):
        for h in self.ok:
            at_q,final=[h["obs"][k] for k in ("original","settledOriginal")]
            self.assertEqual(h["effects"],1+final-at_q)
        self.assertFalse(separates(self.ok,["settledOriginal"]))
        self.assertFalse(separates(self.ok,["original"]))
        self.assertTrue(separates(self.ok,["original","settledOriginal"]))
        self.assertFalse(any(separates(self.ok,[k]) for k in PROBES))
