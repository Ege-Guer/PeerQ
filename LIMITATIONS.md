# `peerq` Known Limitations & Boundaries

In accordance with our non-negotiable honesty rules, this document explicitly records what `peerq` does NOT provide.

---

## 1. Optional Durability via Write-Ahead Log (`peerq.wal`)
`peerq` provides crash-recovery durability through an append-only binary Write-Ahead Log (`peerq.wal.WriteAheadLog`, see [ADR 0005](docs/adr/0005-write-ahead-log-and-crash-recovery.md)).
- **With WAL enabled**: Nodes journal state transitions (task admissions, worker claims, result commits, and vector clocks) to disk framed by 32-bit CRC checksums. On reboot, nodes replay the journal to reconstruct state and re-enqueue pending tasks. Unclean crash boundaries with partial torn writes are gracefully isolated.
- **Without WAL (default)**: If initialized without a WAL (`wal=None`), nodes operate in pure in-memory mode for transient workloads (e.g. cache warming, ephemeral scrapers), where process termination resets local state.


## 2. Strictly At-Least-Once Delivery
- At-least-once execution requires a surviving or recoverable copy, an
  available worker, sufficient capacity, and eventual communication. Local
  submission is not a durable replicated quorum acknowledgment.
- If a peer's execution exceeds its lease duration or is falsely suspected by a partitioned network, another peer will reclaim and execute the task.
- Partitioned peers can accept competing results locally. Fencing orders
  observed records and yields one winner after convergence; it does not
  prevent concurrent external effects. All handlers **must** be idempotent.

## 3. Cooperative Cluster Scale (N <= 50)
- `peerq` uses full-mesh heartbeat monitoring and randomized gossip. Every peer maintains a failure detector history for all other known peers.
- This design operates efficiently for small-to-medium clusters (3 to 50 nodes). It is **not** designed for thousands of nodes. Scaling to massive node counts would require hierarchical gossip overlays (e.g. SWIM / Plumtree).

## 4. Authenticated Runtime with Explicit Trust Bootstrap
- Normal protocol-v3 runtime traffic is authenticated with Ed25519. Unknown,
  unsigned, stale, replayed, or tampered messages are rejected before state
  merge.
- This does not make the system fully Byzantine-safe: trust is anchored in the
  operator-provisioned public-key ring, and a compromised authorized private
  key or host remains in scope.
- The old unsigned mode is retained only as an explicit development/test escape
  hatch (`SecurityConfig(enabled=False)` or `--insecure-dev`). It is not a
  secure deployment mode.

## 5. Task Payload Limits
- Payloads and results each have a hard 64 KiB bound. Their encoded records
  must also fit the configured frame and WAL bounds.
- Large binary artifacts, video streams, or large datasets should be stored in object storage (S3/GCS/MinIO) with only the reference URI passed in the task payload.

## 6. Handler Execution vs. Lease Expiry
- There is no runtime lease-renewal API or automatic handler cancellation.
  If a task handler takes longer than `lease_duration`, its lease expires.
- When the lease expires, the task becomes reclaimable by other peers. When the original worker finally finishes, its result will be rejected by its own lease expiry check. Tasks must be sized to complete well within the configured lease window.

## 7. Clocks, retention, and operational supervision

Protocol-v3 leases require synchronized wall clocks. Local monotonic deadlines
prevent one class of late commit but do not eliminate inter-host clock skew.
Replay-cache saturation rejects new messages until entries expire rather than
evicting still-valid nonces. Sustained overload can therefore reduce liveness.

Completed records are not automatically garbage-collected. The task store
eventually fills; plan retention before long-running deployment. Credit
counters are not connected to gossip admission. A permanently blocked handler
can occupy its local worker indefinitely. Background-loop supervision and
storage-failure recovery still need operational hardening.
