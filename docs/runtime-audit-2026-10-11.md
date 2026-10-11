# Runtime audit: October 11, 2026

This audit reviews the local PeerQ checkout against origin/main at `54dce62`.
It corrects reproducible runtime and measurement defects. It is not a formal
verification, a production certification, or an exactly-once guarantee.
Historical benchmark output files remain unchanged.

## Findings and corrections

The changes address the following failure modes. Regression coverage is in
[`test_runtime_regressions.py`](../tests/unit/test_runtime_regressions.py),
alongside the existing security, property, integration, and simulation tests.

| Area | Defect | Correction |
| --- | --- | --- |
| Signed replication | Merging vector clocks changed a signed record without re-signing it. | Preserve the signed winner; aggregate causality in the node clock. |
| Fencing | A terminal record with an old token outranked a newer claim. | Compare the fencing token before terminal status. |
| Claim execution | A claim broadcast yielded to gossip, then overwrote a newer claim with RUNNING. | Recheck ownership and both deadlines before starting the handler. |
| Anti-entropy | Only the first 128 tasks were repeatedly sent; count-only batches exceeded byte bounds. | Rotate bounded batches separately for each destination. |
| Multi-hop relay | The envelope sender had to be the original task signer. | Independently authenticate the relay envelope and the original task record. |
| Leases | Machine-local monotonic timestamps were compared across hosts. | Protocol 3 uses Unix lease timestamps and an additional local monotonic deadline. |
| Admission | A full queue rejected a task after storing it in memory and WAL. | Check capacity first; perform durable admission and insertion without suspension. |
| Duplicate IDs | Resubmitting an existing ID reset task state. | Same payload is idempotent; different payload raises an error. |
| Recovery | Pending records beyond queue capacity and self-owned interrupted claims could remain stuck. | Refill pending work and allow expired self-owned claims to be reclaimed. |
| Torn WAL | Appending after an incomplete tail hid later valid records on restart. | Verify the existing frames and truncate only the incomplete tail before appending. |
| Cold-start failure detection | A peer that died before enough heartbeat samples never became suspected. | Bound the cold-start grace period. |
| Replay | Capacity eviction made recent nonces reusable; future-dated messages outlived cache retention. | Reject on saturation and retain nonces through their full freshness interval. |
| Input parsing | Deep JSON, invalid Unicode, and huge integer timestamps escaped the normal rejection path. | Return controlled decoding errors. |
| Task authorization | An ownerless non-pending record could pass authorization. | Require an owner for claimed, running, and terminal records. |
| TCP | Concurrent sends raced during connection establishment; failed handshakes leaked writers. | Serialize connection admission and close failed or cancelled connections. |
| Discovery | A known peer's changed address did not notify the bound node. | Notify on address changes and replace stale cached TCP connections. |
| HTTP | Open requests survived shutdown and connection admission was unbounded. | Track, bound, and close client connections. |
| CLI lifecycle | Partial startup failures left already-started services open. | Register cleanup before starting each service. |
| CLI persistence | A generated identity on restart made the previous secure WAL unverifiable. | Require an explicit stable key for secure CLI WAL startup. |
| CLI submit | A TCP send was reported as successful remote admission without an acknowledgment. | Report transmission only and require status verification. |
| Result bounds | Invalid handler output or combined payload/result encoding could break replication. | Validate output type, size, and combined wire size; record failure instead. |
| Dashboard | State names did not match the enum; CSP blocked embedded styling. | Use actual state values and a same-origin stylesheet. |
| Metrics | Unescaped labels could corrupt Prometheus output; histogram overflow violated its error bound. | Escape labels and reject non-finite/out-of-range samples. |
| Queue | Shared producer/consumer condition notifications could wake the wrong waiter class. | Wake all waiters to recheck their respective conditions. |
| Credit primitive | Negative acquisition could increase credits. | Reject negative balances and nonpositive acquisitions. |
| Benchmarks | Peers lacked mutual trust, duplicate completions could inflate counts, and batch time was labeled latency. | Provision keys, count distinct DONE tasks, bound runtime, and label amortized time correctly. |
| Crypto benchmark | Missing signer IDs caused immediate rejection without signature verification. | Preserve signer IDs in the tampered fixtures. |
| Validation loop | No handler was installed, so the loop did not validate task completion. | Execute a handler, check completion and convergence, and expose a reproducible seed. |
| Examples | A flag could be parsed as a port; the showcase printed success after timeouts. | Parse arguments explicitly, check outcomes, and unwind partial startup. |

## Corrected test contract

The old simulation compared each replica's result against every remote commit
even while communication was blocked. That is not an enforceable local
invariant in this protocol. It also asserted global exclusive ownership.

The revised monitor checks monotonic observed tokens on **each replica for
every task state**, consistent ownership, and monotonic node clocks.
After reconnection, the convergence check compares complete records, not just
their result bytes. A new test deliberately permits two isolated executions
and requires convergence after healing. The change does not prove globally
exclusive execution or linearizable commits.

## Upgrade requirements

Version 3 changes lease interpretation and rejects version-2 wire traffic.
Use this sequence when upgrading an existing installation:

1. Stop every peer; do not mix protocol versions.
2. Back up WAL files and retain the original private identities and trust ring.
3. Synchronize host clocks and deploy the same code revision on all peers.
4. Expect old active monotonic leases to be expired and eligible for retry.
5. Verify recovery and task states before submitting new workloads.

Previously invalid signatures are not repaired or trusted retroactively.
An incomplete final WAL frame is removed on the next append; a complete
corrupt frame remains an error. Repeated external effects remain possible,
so use idempotency keys and transactional checks in the destination system.

## Validation scope

The baseline had 182 passing tests. The final isolated run on Windows with
Python 3.11.15 and `cryptography==50.0.2` passes **223 tests**, including
41 new regressions, with **90.27% branch-inclusive coverage**. The existing
90% coverage floor is unchanged. The workstation's unrelated environment
has older libraries; it is not the dependency environment used for this result.

Ruff lint and formatting checks pass. Strict mypy passes across 55 source files
in the runtime, tests, benchmarks, examples, and scripts. Compilation, wheel
construction, and Docker Compose configuration validation pass. An isolated
dependency audit reports no known vulnerabilities, and the source secret scan
reports no candidates after excluding generated caches. Three additional
simulation seeds pass with completion and convergence checks.

Benchmark smoke tests verify completion and authenticated convergence, not
production throughput. Wheel construction verifies packaging, not deployment.
No real two-machine MacBook/PC soak test, power-loss experiment, or production
traffic test is claimed here.

## Remaining operational work

The following boundaries remain material before production use:

- There is no durable replicated admission acknowledgment or quorum protocol.
  A local admission can be lost if its only non-durable copy disappears.
- Authorized peers are trusted. A compromised authorized node can invent
  higher tokens or false results; signatures are not Byzantine consensus.
- Leases rely on synchronized wall clocks. No finite skew bound is enforced.
- Handlers have no automatic cancellation or renewal. A permanently blocked
  handler can occupy its worker, and external effects cannot be rolled back.
- Background-loop failure supervision and storage-failure recovery need
  hardening. WAL persistence defaults to buffered writes, not `fsync`.
- Task retention and compaction need an operational policy. Completed records
  remain in memory, and a large checkpoint can exceed its configured bound.
- Credit counters are a separate primitive, not a network-admission protocol.
- Runtime latency histograms are not automatically populated by the worker;
  absent samples are not evidence of zero latency.
- TCP and HTTP do not provide TLS. Use a trusted encrypted network boundary.

These limits matter for research orchestration as well as other workloads.
Passing infrastructure tests does not validate the data, backtests, or trading
signals of applications that submit work through PeerQ.
