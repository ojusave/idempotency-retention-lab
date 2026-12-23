# Experimental methods and evidence

[Back to README](README.md) · Reproducible HTTP experiments for [IETF HTTPAPI idempotency issue #35](https://github.com/ietf-wg-httpapi/idempotency/issues/35).

Does a key's expiry begin at admission, response, or operation completion? In this fixture, expiry measured from admission or early HTTP 202 permits duplicate effects when work outlives the timer. Starting the full retention window at the operation's terminal state protects pending operations and preserves a replay window. Delayed requests arriving after expiration remain a distinct boundary.

## Summary

| Policy | Duplicate-effect rounds | Pending retry status |
| --- | ---: | --- |
| Admission-relative expiry | 20/20 | 202 once, 409 seven times |
| Early response-relative expiry | 20/20 | 202 once, 409 seven times |
| Completion-relative expiry | 0/20 | 409 eight times |

Twenty fresh rounds per policy with eight simultaneous HTTP clients. These are controlled experimental counts, not real-world failure rates. The full matrix includes 76 scenario-policy executions.

## Background

A related December 22 RetryLab replay was recovered from an earlier artifact. Its unchanged code and output are in `original/`. That experiment showed that deleting a receipt after inspection can enable a physically late attempt to duplicate an effect. It tests ordered delivery/receipt deletion, not timed expiry of an admitted worker. In its 167 matched retry successes, retaining the key produced zero double effects; post-inspection deletion produced five. The new HTTP fixture is separate.

The December 23 discussion motivates this follow-up: [Dmitrii Tishkin's completion-relative proposal](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7984103297), [Tomohiro Iida's earlier reasoning](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7981640286) and [his cancellation and 202 refinement](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7987627931). See [draft-ietf-httpapi-idempotency-key-header-09 §§2.3 and 2.6–2.7](https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header-09) and [RFC 9110 §15.3.3](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.3.3). This is experimental evidence for the discussion, not a claim that the proposed wording has been adopted.

The [original issue comment](https://github.com/ietf-wg-httpapi/idempotency/issues/35#issuecomment-7981235985) reported duplicate orders in 20/20 runs with expiry during processing and one order in 20/20 runs when the key outlived the original. A separate `reproduce_original.py` reconstructs its exact described **event ordering**: initial admission, empty state query, retry admitted, retry commits, then delayed original commits. In 20 fresh rounds per policy, admission-relative expiry produced two effects in 20/20, and completion-relative expiry produced one in 20/20. This is a reconstruction of the described order, not the original unpublished script. Run it with `python3 reproduce_original.py --rounds 20 --out rerun-original-order.json`; see `results/original-order.json` and `results/original-order-run.txt`.

## Reproduce offline

Python 3.12+ recommended; standard library only. No dependencies, credentials, production data, external HTTP requests, or GitHub operations. The new fixture binds to loopback on an ephemeral port. Python must permit local sockets and threads. Do not run with -O. From the extracted folder:

```sh
python3 -m unittest discover -s original/src -p test_lab.py -v
python3 -m unittest discover -s original/src -p test_late.py -v
python3 retention.py --rounds 20 --out rerun.json
python3 verify_results.py rerun.json
```

Recorded results are in results/. The archived test output confirms 1,930 SQLite replay rows match the saved rows and their canonical digest. The original captured audit also contains DuckDB results, but DuckDB was not executed in this follow-up. The new run used Python 3.12.16 and SQLite 3.55.0 (machine-readable versions in the result). In concurrent tests the order of HTTP client scheduling may differ; the aggregate statuses and effect counts are invariant under the fixture assumptions. A separate trace auditor, not a second implementation or independent replication, checks all recorded state transitions and counts.

## Design

A ThreadingHTTPServer accepts POSTs with the same structured-string Idempotency-Key and payload. Atomic lookup/claim and terminal transitions run under a single in-process lock. The key registry and workers are in memory; SQLite records committed effects. The ledger's unique physical operation identity permits multiple rows for the same logical key, so duplicate effects are observable. In-flight work is explicitly released by the test controller. A manual monotonic logical clock (not wall time) removes sleeps and timing flakiness. The controller calls internal cancellation/terminal methods; the experiment does not specify an HTTP cancellation API. Each scenario uses a fresh isolated resource.

The policy period P=10 logical ticks; entries are eligible for deletion at t >= deadline. The tested policies are:
- admission: deadline = first server admission + P even when pending.
- response: deadline = first attempted server response + P, including an early 202 or one lost by the client.
- pending-only: keep the claim pending, but retain a completed record only to max(admission + P, completion), showing why simply deferring deletion until completion is insufficient.
- cancel-signal: normally completion-based, but a cancellation signal starts the timer even if execution remains authorized; negative control.
- completion: no expiry while pending or uncertain; on terminal/quiescent transition set deadline = terminal time + P. Cancellation is terminal only if an old worker cannot commit (modeled by the same lock and terminal state check).

For a same-payload retry: 409 while a known operation is pending, 201 consistent with a committed operation, illustrative 410 for cancelled outcome, 422 for a retained-key payload mismatch. 202 admits a new asynchronous operation. The 410 and response bodies are fixture choices, not proposed protocol requirements. A real service might return a documented stable operation/status reference; the key property is no second admission while the original operation is protected. Section 2.6 of draft -09 recommends conflict for concurrent requests; section 2.7 mentions 409. RFC 9110 §15.3.3 distinguishes acceptance from completion. If the operation whose semantics are protected is merely job creation, 202 may correspond to completion of that different operation; our fixture protects the eventual effect.

## Results

Actual run: **76 scenario-policy executions**, including 20 fresh rounds per selected concurrency policy, eight real HTTP clients per round synchronized at dispatch, not necessarily simultaneous at admission. Every assertion passed. Raw event traces are in results/retention.json. Each row includes operation identities, logical times, state, expiry, observed response and SQLite effect count. Two intentionally post-expiry tests are not violations of completion-based policy.

| Case (logical schedule) | Comparison | Observed result |
|---|---|---|
| Early 202 at 0; empty lookup and retry at 11; finish at 15 | admission / response / completion | 202 / 202 / 409; effect counts 2 / 2 / 1 |
| Finish at 15, retry at 16 | pending-only / completion | 202 / 201; 2 / 1 effects |
| Cancel requested at 2, retry 13, old worker still able to commit at 15 | cancel-signal / completion | 202 / 409; 2 / 1 |
| Confirmed cancellation at 4, retry 13, exact expiry 14 | completion | replay 410 at 13, late worker denied; new 202 at 14, exactly one effect from replacement |
| Final 201 lost at 8, retry 9 and 11 | admission / response / completion | all replay at 9; at 11: 202 / 201 / 201; 2 / 1 / 1 effects |
| Early 202 lost at 0, retry 11 | response / completion | 202 / 409; 2 / 1 effects |
| Unresolved cancellation, retry 1000 | completion | 409; no deadline; after confirmed cancellation at 1000, replay 410 at 1009; zero effects |
| 8 concurrent retries at 11, original finishes 15 | admission / response / completion | each bad-policy round: one new 202, seven 409s, two effects; each completion round: eight 409s, one effect; 20/20, 20/20, 0/20 duplicate rounds respectively |
| 8 concurrent retries at 24, completion at 15, expiry 25 | completion | all 201 for original identity in every completion round; one effect |
| Boundary at 25; original finished 15 | completion | at 24 replay 201, payload mismatch 422; at 25 one new 202, seven 409s, then second effect (permitted post-expiry) |
| First send 0, finish 8, first-send horizon 10; retry dispatched at 9, reaches server at 19, expiry 18 | completion | new 202, then two total effects; modeled network delay |

For the concurrency result the denominator is 20 *rounds per policy*, not 160 independent operations. The pre-expiry completion rounds actually served 160 pending 409s and 160 completed 201s total; all referred to one admitted operation per round. Concurrency runs do not estimate prevalence in deployed systems.

## Invariant and counterexample

Let a be the time of first admission, c be the time at which the protected logical operation has terminated and no subsequent effect from that admission is possible, and P be a finite published retention period. Until c (including uncertainty about c), retain enough identity/state to prevent another admission for that key and fingerprint. For a known c, don't forget this protection before c+P.

Consider admission 0, P=10, completion 15. At time 11 an arrival finds no record under admission-relative expiry and can be accepted as new even though the first worker remains authorized. Retaining pending identity prevents this. Keeping only pending identity, then deleting immediately at completion, would still leave no replay interval. The combined rule provides both protection while pending and a full replay interval.

This is a conditional safety argument, not a proof of exactly-once business execution. It needs atomic claim/lookup/expiry, durable terminal recording, protection against stale workers, an appropriate key scope and fingerprint, and downstream reconciliation when a side effect and local recording cannot be committed atomically. Timeout, process disappearance, cancellation intent, and empty status reads do not establish quiescence. An unresolved operation can require a durable tombstone, fencing or reconciliation, or rejection of ambiguous retries; a finite retention timer alone cannot resolve uncertainty. Actual crash recovery, remote side effects and distributed clocks are not exercised.

Client nuance: if first send s precedes c, then s+P <= c+P on a common elapsed-time basis. This is a conservative client budgeting rule, **not a guarantee about arrival**. A retry dispatched before s+P can arrive after c+P, and the server may accept it as new. The last trace models that schedule and yields two effects. Bound transport/queue delays or preserve server-side protection longer/reject ambiguous expired keys if a hard guarantee is required. Without such a bound there is no universal finite send-time margin. Do not reset the client horizon on an unsuccessful retry. A never-admitted delayed request is another different boundary; the server cannot protect an identity it has not seen. Using a fresh key after an unknown outcome is also unsafe absent reconciliation.

## Files

- `retention.py`: local HTTP fixture and scenario runner.
- `verify_results.py`: audit of the captured traces.
- `results/retention.json`: raw traces and outcomes; `results/retention-run.txt` and `results/trace-audit.txt`: stdout of the recorded execution and checks.
- `original/`: unchanged subset of the related December 22 baseline, with preserved replay results. The exact standalone version previously referenced in the issue was not identified; the prior replay and follow-up are clearly separated.
- `SHA256SUMS`: hashes of the included files.

The local implementation tests controlled scheduling, not actual distributed crash recovery, independently replicated implementation, or production conformance.
