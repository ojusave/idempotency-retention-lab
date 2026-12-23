<h1 align="center">Idempotency Retention Lab</h1>
<p align="center"><b>What happens when an idempotency key expires before the original request finishes?</b></p>

<p align="center">
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white" alt="Python 3.12" /></a>
  <a href="https://sqlite.org/"><img src="https://img.shields.io/badge/SQLite-3.55.0-003B57?style=flat-square&amp;logo=sqlite&amp;logoColor=white" alt="SQLite 3.55.0" /></a>
  <a href="results/"><img src="https://img.shields.io/badge/Recorded_runs-116-14665A?style=flat-square" alt="116 recorded scenario-policy runs" /></a>
</p>

<p align="center">
  <a href="#run-locally">Run locally</a> ·
  <a href="#what-the-tests-show">Results</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#read-the-code">Read the code</a> ·
  <a href="https://github.com/ietf-wg-httpapi/idempotency/issues/35">IETF discussion</a>
</p>

A service accepts a request to create an order and returns **202 Accepted**. The operation is still running when the request key expires. The caller checks for an order, sees nothing, and retries with the same key. Now both requests can create an order.

This lab compares three expiry policies and tests the completion-based retention proposal in [IETF HTTPAPI issue #35](https://github.com/ietf-wg-httpapi/idempotency/issues/35).

<p align="center">
  <img src="docs/retention.svg" alt="Two executions of the same request: admission-relative expiry allows two effects; completion-relative expiry returns 409 to the retry and preserves a single effect." width="960" />
</p>

## Run locally

Use Python 3.12 or later. No API keys, packages, database server or cloud accounts are required.

```sh
git clone https://github.com/ojusave/idempotency-retention-lab.git
cd idempotency-retention-lab

python3 reproduce_original.py --rounds 20 --out rerun-original-order.json
python3 retention.py --rounds 20 --out rerun.json
python3 verify_results.py rerun.json
```

The first command after setup reconstructs the ordering described in [the original issue comment](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7981235985). The next runs the full HTTP scenario matrix. The verifier checks the resulting lifecycle traces and effect counts.

## What the tests show

Twenty rounds per policy, eight concurrent same-key retries per round:

| When the retention period starts | Pending retry responses per round | Runs with two effects |
| --- | --- | ---: |
| First admission | 1 × 202, 7 × 409 | 20 / 20 |
| Early response (202) | 1 × 202, 7 × 409 | 20 / 20 |
| Operation completion | 8 × 409 | 0 / 20 |

The completion-based policy also returns the original result to all eight concurrent retries after completion, before expiration. These are counts from controlled experiments, not production failure rates.

| Additional scenario | Result |
| --- | --- |
| Lost final response | Retry recovers the existing result during retention. |
| Lost HTTP 202 | Retrying while the original is pending does not start new work. |
| Cancellation requested | An unresolved operation remains protected; cancellation alone is insufficient. |
| Cancellation confirmed | Late worker cannot commit; the cancelled outcome remains recorded until expiry. |
| Long-running operation | The full retention period starts at the terminal transition. |
| Retry arrives after expiration | A second effect is still possible. |

**An early retry deadline is not an arrival guarantee.** With a period of 10 ticks, an operation completing at tick 8 has its key retained until tick 18. A retry sent at tick 9 but delivered at tick 19 can still create a second effect.

The [raw results](results/retention.json), [recorded test output](results/retention-run.txt), and [reconstruction results](results/original-order.json) contain every tested ordering.

## How it works

The resource stores an operation claim for each key and payload. Pending work cannot expire under the completion-based policy. When the operation terminates, the resource starts the full retention period.

```mermaid
stateDiagram-v2
  [*] --> Pending: First request
  Pending --> Pending: Same key returns 409
  Pending --> Completed: Effect committed
  Pending --> Cancelled: No later effect possible
  Completed --> Completed: Replay outcome
  Cancelled --> Cancelled: Replay outcome
  Completed --> Expired: Retention elapsed
  Cancelled --> Expired: Retention elapsed
  Expired --> Pending: Key accepted as new
```

The fixture uses real local HTTP requests, a controlled logical clock, an in-process lock for claims, and SQLite for the effect ledger. The ledger allows multiple physical effects for the same key so the test detects duplicates rather than hiding them behind another uniqueness constraint.

**Scope:** The model does not prove exactly-once execution across distributed services. Atomic claims, durable terminal state, fencing, and reconciliation of external effects remain necessary. See [experimental methods](METHODS.md) for every scenario, policy, assumption and boundary.

## Read the code

| Start here | What to inspect |
| --- | --- |
| [reproduce_original.py](reproduce_original.py) | Reconstruct the earlier issue's event ordering, with 20 rounds per policy. |
| [retention.py](retention.py) | HTTP resource, expiry policies and scenario runner. |
| [verify_results.py](verify_results.py) | Check saved traces for lifecycle and effect-count invariants. |
| [results/](results/) | Raw outcomes and execution logs for 116 recorded runs. |
| [original/](original/) | Preserved related RetryLab SQL replay and tests. |
| [METHODS.md](METHODS.md) | Full protocol reasoning, evidence, and attribution. |

## References

- [IETF HTTPAPI #35: Idempotency Key Validity and Expiry](https://github.com/ietf-wg-httpapi/idempotency/issues/35), including the completion-based proposal by [Dmitrii Tishkin](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7984103297) and the cancellation/202 refinement by [Tomohiro Iida](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7987627931).
- [The Idempotency-Key HTTP Header Field, draft-09](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header-09), §§2.3, 2.6–2.7.
- [RFC 9110, §15.3.3: 202 Accepted](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.3).
- [RetryLab](https://github.com/ojusave/retrylab), related experiments on receipt retention and delayed delivery.
