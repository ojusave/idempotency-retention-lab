"""Reconstruct the ordering described in @ojusave's issue #35 comment.

This is a separate, newly written fixture, not the byte-identical original
script. It reuses the selectable resource policies and HTTP client.
"""
import argparse
import json
from pathlib import Path
from retention import captured, check, status

def original_order(lab):
    r = lab.r
    check(status(lab.request()), 202, "original admitted")
    r.at(11)
    check(lab.request(method="GET")[1]["effects"], 0, "empty state query")
    response = lab.request()
    expired = r.policy == "admission"
    check(status(response), 202 if expired else 409, "retry")
    if expired:
        # The replacement commits before the original finishes.
        r.at(12)
        check(r.finish(2), True, "replacement commit")
        check(r.snapshot()["effect_operations"], [2], "replacement effect")
    r.at(15)
    check(r.finish(1), True, "delayed original commit")
    check(r.snapshot()["effects"], 2 if expired else 1, "total effects")
    if not expired:
        check(status(lab.request()), 201, "same terminal outcome")
    return {"retry": status(response), "lookup_effects": 0,
            "commit_order": [2, 1] if expired else [1]}

def run(n):
    records = []
    for policy in ("admission", "completion"):
        for i in range(n):
            row = captured("original-comment-order", policy, original_order)
            row["round"] = i + 1
            records.append(row)
    return records

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=20)
    parser.add_argument("--out", type=Path, default=Path("results/original-order.json"))
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    rows = run(args.rounds)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(rows, indent=2)+"\n")
    for p in ("admission", "completion"):
        r = [x for x in rows if x["policy"] == p]
        print(f"{p}: {sum(x['final']['effects']==2 for x in r)}/{len(r)} duplicate-effect rounds")
