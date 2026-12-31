"""Cross-module regressions found in the October 2026 runtime audit."""

import asyncio
import contextlib
import json
import random
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from peerq.cli import run_node_command
from peerq.clock import SimClock
from peerq.consensus import FenceToken, TaskRecord, TaskState, VectorClock, merge_records
from peerq.crypto import Ed25519KeyPair, PeerKeyRing, sign_task, verify_task_authorization
from peerq.discovery import DiscoveredPeer, PeerDiscovery
from peerq.exporter import StatusServer, format_prometheus_text
from peerq.failure import PhiAccrualDetector
from peerq.metrics import LogLinearHistogram
from peerq.node import PeerNode
from peerq.queue import BackpressurePriorityQueue, CreditFlowController, QueueFull, QueuePolicy
from peerq.security import PROTOCOL_VERSION, MessageDecodeError, ReplayCache, SecurityConfig
from peerq.transport import (
    HttpServer,
    InMemoryTransport,
    Message,
    SimBroadcastTransport,
    SimNetwork,
    TcpTransport,
)
from peerq.wal import WriteAheadLog
from tests.sim.engine import SimCluster


def test_signed_merge_preserves_valid_signature() -> None:
    keys = {p: Ed25519KeyPair.generate() for p in ("a", "b", "c")}
    ring = PeerKeyRing()
    records = []
    for epoch, (peer, key) in enumerate(keys.items(), start=1):
        ring.add_peer(peer, key.public_key)
        records.append(
            sign_task(
                key,
                TaskRecord(
                    "t",
                    TaskState.CLAIMED,
                    b"payload",
                    claimed_by=peer,
                    fence_token=FenceToken(epoch, peer),
                    vector_clock=VectorClock({peer: 1}),
                    updated_by=peer,
                    lease_expiry=50.0,
                ),
                peer,
            )
        )
    first = merge_records(records[0], records[1], keyring=ring)
    assert verify_task_authorization(first, ring)
    left = merge_records(first, records[2], keyring=ring)
    right = merge_records(records[0], merge_records(records[1], records[2], ring), ring)
    assert left == right == records[2]


def test_stale_terminal_cannot_override_newer_claim() -> None:
    stale = TaskRecord("t", TaskState.DONE, b"x", fence_token=FenceToken(1, "a"))
    current = replace(stale, state=TaskState.CLAIMED, fence_token=FenceToken(2, "b"))
    assert merge_records(stale, current).fence_token == current.fence_token


async def advance(clock: SimClock, rounds: int = 10) -> None:
    for _ in range(rounds):
        await clock.sleep(0)
        clock.advance(0.5)
        await clock.sleep(0)


class BoundedTransport(InMemoryTransport):
    """Apply the same byte limit as TCP to deterministic simulated delivery."""

    async def send(self, peer_id: str, msg: Message) -> None:
        msg.to_bytes(max_size=4096)
        await super().send(peer_id, msg)


@pytest.mark.asyncio
@pytest.mark.parametrize("payload_size,batch_size", [(1, 2), (1500, 128)])
async def test_gossip_relays_every_task_in_bounded_batches(
    payload_size: int, batch_size: int
) -> None:
    clock = SimClock()
    net = SimNetwork(clock)
    ring = PeerKeyRing()
    keys = {p: Ed25519KeyPair.generate() for p in ("a", "b", "c")}
    for p, key in keys.items():
        ring.add_peer(p, key.public_key)
    security = SecurityConfig(max_gossip_tasks=batch_size, max_frame_size=4096)
    nodes = [
        PeerNode(
            p,
            clock,
            BoundedTransport(p, net),
            random.Random(1),
            peers,
            identity=keys[p],
            keyring=ring,
            security=security,
        )
        for p, peers in [("a", ["b"]), ("b", ["c"]), ("c", [])]
    ]
    for node in nodes:
        await node.start()
    try:
        for i in range(5):
            await nodes[0].submit_task(f"task-{i}", b"x" * payload_size)
        await advance(clock, 30)
        assert set(nodes[2].all_tasks()) == {f"task-{i}" for i in range(5)}
        assert all(verify_task_authorization(t, ring) for t in nodes[2].all_tasks().values())
    finally:
        for node in nodes:
            await node.stop()


@pytest.mark.asyncio
async def test_rejected_submission_has_no_live_or_durable_side_effect(tmp_path: Path) -> None:
    clock = SimClock()
    wal = WriteAheadLog(tmp_path / "queue.wal")
    node = PeerNode(
        "n",
        clock,
        InMemoryTransport("n", SimNetwork(clock)),
        random.Random(1),
        [],
        max_queue_size=1,
        wal=wal,
    )
    try:
        await node.submit_task("first", b"1")
        before = wal.path.read_bytes()
        with pytest.raises(QueueFull):
            await node.submit_task("rejected", b"2")
        assert node.get_task("rejected") is None
        assert wal.path.read_bytes() == before
        assert node.metrics.get_counter("enqueued") == 1
    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_duplicate_submission_does_not_reset_completed_task() -> None:
    clock = SimClock()

    async def handler(payload: bytes) -> bytes:
        return payload.upper()

    node = PeerNode(
        "n", clock, InMemoryTransport("n", SimNetwork(clock)), random.Random(1), [], handler=handler
    )
    await node.start()
    try:
        await node.submit_task("t", b"work")
        await advance(clock, 1)
        original = node.get_task("t")
        assert original is not None and original.state == TaskState.DONE
        await node.submit_task("t", b"work")
        assert node.get_task("t") == original
        with pytest.raises(ValueError, match="payload"):
            await node.submit_task("t", b"different")
    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_recovery_refills_queue_and_reclaims_own_interrupted_task(tmp_path: Path) -> None:
    clock = SimClock(100)
    key = Ed25519KeyPair.generate()
    wal = WriteAheadLog(tmp_path / "recovery.wal")
    for i in range(3):
        record = TaskRecord(f"pending-{i}", TaskState.PENDING, b"work", updated_by="n")
        wal.append_task(sign_task(key, record, "n"))
    orphan = TaskRecord(
        "orphan",
        TaskState.RUNNING,
        b"work",
        claimed_by="n",
        fence_token=FenceToken(1, "n"),
        lease_expiry=101,
        updated_by="n",
    )
    wal.append_task(sign_task(key, orphan, "n"))

    async def handler(payload: bytes) -> bytes:
        return payload.upper()

    node = PeerNode(
        "n",
        clock,
        InMemoryTransport("n", SimNetwork(clock)),
        random.Random(1),
        [],
        handler=handler,
        wal=wal,
        identity=key,
        max_queue_size=1,
    )
    await node.start()
    try:
        await advance(clock)
        assert len(node.all_tasks()) == 4
        assert all(t.state == TaskState.DONE for t in node.all_tasks().values())
    finally:
        await node.stop()


class OffsetClock(SimClock):
    def wall_now(self) -> float:
        return 1_800_000_000.0 + self.now()


@pytest.mark.asyncio
async def test_wire_lease_uses_comparable_wall_time() -> None:
    clock = OffsetClock(100)

    async def handler(payload: bytes) -> bytes:
        await clock.sleep(2)
        return payload

    node = PeerNode(
        "n",
        clock,
        InMemoryTransport("n", SimNetwork(clock)),
        random.Random(1),
        [],
        handler=handler,
        lease_duration=10,
    )
    await node.start()
    try:
        await node.submit_task("t", b"work")
        await clock.sleep(0)
        task = node.get_task("t")
        assert task is not None
        assert task.lease_expiry == clock.wall_now() + 10
    finally:
        await node.stop()


def test_wal_append_after_torn_tail_survives_next_restart(tmp_path: Path) -> None:
    path = tmp_path / "torn.wal"
    with WriteAheadLog(path) as wal:
        wal.append_clock(VectorClock({"a": 1}))
    with path.open("ab") as stream:
        stream.write(b"\x00\x00")
    with WriteAheadLog(path) as wal:
        assert len(list(wal.replay())) == 1
        wal.append_clock(VectorClock({"a": 2}))
    with WriteAheadLog(path) as wal:
        assert [r.payload for r in wal.replay(strict=True)] == [{"a": 1}, {"a": 2}]


def test_cold_start_peer_eventually_becomes_suspected() -> None:
    clock = SimClock()
    detector = PhiAccrualDetector(clock)
    detector.heartbeat("crashed")
    clock.advance(100)
    assert detector.is_suspected("crashed")


def test_replay_cache_capacity_does_not_reenable_unexpired_nonce() -> None:
    cache = ReplayCache(max_entries=2)
    assert cache.check_and_remember("a", "first", 0, 30)
    assert cache.check_and_remember("a", "second", 1, 30)
    cache.check_and_remember("a", "third", 2, 30)
    assert not cache.check_and_remember("a", "first", 3, 30)


def test_future_dated_message_cannot_be_replayed_while_still_fresh() -> None:
    clock = SimClock(100)
    key = Ed25519KeyPair.generate()
    ring = PeerKeyRing()
    ring.add_peer("peer", key.public_key)
    transport = TcpTransport("self", "127.0.0.1", 0, {}, clock, keyring=ring)
    message = Message("heartbeat", "peer", {}).signed(key, timestamp=129, nonce="future")
    assert transport._verify_message(message)
    clock.advance(31)
    assert not transport._verify_message(message)


def test_old_wire_version_is_rejected_even_with_valid_signature() -> None:
    clock = SimClock(100)
    key = Ed25519KeyPair.generate()
    ring = PeerKeyRing()
    ring.add_peer("peer", key.public_key)
    transport = TcpTransport("self", "127.0.0.1", 0, {}, clock, keyring=ring)
    message = Message("heartbeat", "peer", {}, protocol_version=2).signed(key, timestamp=100)
    assert message.verify_signature(ring)
    assert not transport._verify_message(message)


@pytest.mark.parametrize(
    "raw",
    [
        b"[" * 2000 + b"0" + b"]" * 2000,
        json.dumps(
            {
                "msg_type": "gossip",
                "sender_id": "p",
                "payload": {"x": "\ud800"},
                "protocol_version": PROTOCOL_VERSION,
            }
        ).encode(),
        json.dumps(
            {
                "msg_type": "gossip",
                "sender_id": "p",
                "payload": {},
                "timestamp": 10**400,
                "protocol_version": PROTOCOL_VERSION,
            }
        ).encode(),
    ],
)
def test_hostile_json_is_a_controlled_decode_error(raw: bytes) -> None:
    with pytest.raises(MessageDecodeError):
        Message.from_bytes(raw)


def test_huge_lease_is_rejected_without_crashing_receiver() -> None:
    record = TaskRecord("t", TaskState.PENDING, b"x").to_dict()
    record["lease_expiry"] = 10**400
    with pytest.raises(ValueError):
        TaskRecord.from_dict(record)


@pytest.mark.asyncio
async def test_concurrent_tcp_sends_share_one_authenticated_connection() -> None:
    clock = SimClock(100)
    keys = {p: Ed25519KeyPair.generate() for p in ("a", "b")}
    ring = PeerKeyRing()
    for peer, key in keys.items():
        ring.add_peer(peer, key.public_key)
    security = SecurityConfig(max_connections=1)
    server = TcpTransport(
        "b", "127.0.0.1", 0, {}, clock, identity=keys["b"], keyring=ring, security=security
    )
    await server.start()
    client = TcpTransport(
        "a",
        "127.0.0.1",
        0,
        {"b": ("127.0.0.1", server.port)},
        clock,
        identity=keys["a"],
        keyring=ring,
        security=security,
    )
    try:
        await asyncio.gather(
            *[
                client.send(
                    "b", Message("heartbeat", "a", {"i": i}).signed(keys["a"], timestamp=100)
                )
                for i in range(10)
            ]
        )
        received = [await asyncio.wait_for(server.recv(), 2) for _ in range(10)]
        assert {message.payload["i"] for _, message in received} == set(range(10))
        assert len(server._incoming_writers) == len(client._connections) == 1
    finally:
        await client.close()
        await server.close()


@pytest.mark.asyncio
async def test_failed_outgoing_handshake_closes_socket() -> None:
    transport = TcpTransport("a", "127.0.0.1", 0, {"b": ("127.0.0.1", 1)}, SimClock(100))
    reader = asyncio.StreamReader()
    writer = AsyncMock(spec=asyncio.StreamWriter)
    writer.get_extra_info.return_value = None
    with (
        patch("peerq.transport.asyncio.open_connection", return_value=(reader, writer)),
        patch.object(transport, "_read_frame", side_effect=MessageDecodeError("bad ack")),
        pytest.raises(MessageDecodeError),
    ):
        await transport._get_or_connect("b")
    writer.close.assert_called_once()
    writer.wait_closed.assert_awaited_once()
    assert not transport._connections


@pytest.mark.asyncio
async def test_http_stop_closes_partial_requests() -> None:
    server = HttpServer("127.0.0.1", 0, lambda method, path: (200, "text/plain", b"ok"))
    await server.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
    try:
        writer.write(b"GET / HTTP/1.1\r\n")
        await writer.drain()
        await asyncio.sleep(0.05)
        assert server._clients
        await asyncio.wait_for(server.stop(), 2)
        # Linux may report the close as a reset when request bytes were still unread.
        with contextlib.suppress(ConnectionResetError):
            assert await asyncio.wait_for(reader.read(), 0.5) == b""
    finally:
        writer.close()
        with contextlib.suppress(ConnectionResetError):
            await writer.wait_closed()
        await server.stop()


@pytest.mark.asyncio
async def test_secure_cli_wal_requires_stable_identity(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="private-key"):
        await run_node_command("a", "127.0.0.1", 0, "", wal_path=str(tmp_path / "log.wal"))


@pytest.mark.asyncio
async def test_cli_startup_failure_cleans_up_started_services() -> None:
    transport, node, status = AsyncMock(), AsyncMock(), AsyncMock()
    status.start.side_effect = OSError("port unavailable")
    with (
        patch("peerq.cli.TcpTransport", return_value=transport),
        patch("peerq.cli.PeerNode", return_value=node),
        patch("peerq.cli.StatusServer", return_value=status),
        pytest.raises(OSError, match="port unavailable"),
    ):
        await run_node_command("a", "127.0.0.1", 0, "", status_port=0)
    node.stop.assert_awaited_once()
    transport.close.assert_awaited_once()
    status.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_partition_can_duplicate_execution_but_converges_after_healing() -> None:
    executions = 0

    async def handler(payload: bytes) -> bytes:
        nonlocal executions
        executions += 1
        # Keep both claims live simultaneously in isolated network segments.
        await cluster.clock.sleep(1)
        return payload + str(executions).encode()

    cluster = SimCluster(42, ["a", "b"], handler=handler)
    await cluster.start()
    try:
        cluster.partition({"a"}, {"b"})
        await cluster.submit_task("a", "same-task", b"work")
        await cluster.submit_task("b", "same-task", b"work")
        await cluster.run_for(5)
        assert executions == 2
        cluster.heal_partition({"a"}, {"b"})
        await cluster.run_for(5)
        cluster.assert_eventual_consistency()
    finally:
        await cluster.stop()


@pytest.mark.asyncio
async def test_dashboard_uses_real_states_and_csp_compatible_stylesheet() -> None:
    clock = SimClock()
    node = PeerNode("n", clock, InMemoryTransport("n", SimNetwork(clock)), random.Random(1), [])
    try:
        for index, state in enumerate(TaskState, start=1):
            for i in range(index):
                task_id = f"{state.value}-{i}"
                node._tasks[task_id] = TaskRecord(task_id, state, b"x")
        server = StatusServer(node)
        _, _, body = server._handle_request("GET", "/")
        page = body.decode()
        for index in range(1, len(TaskState) + 1):
            assert f'<div class="count">{index}</div>' in page
        assert 'href="/dashboard.css"' in page
        assert "<style>" not in page and "style=" not in page
        status, content_type, css = server._handle_request("GET", "/dashboard.css")
        assert status == 200 and content_type.startswith("text/css")
        assert b"background-color" in css
    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_prometheus_escapes_untrusted_node_labels() -> None:
    clock = SimClock()
    node = PeerNode("n", clock, InMemoryTransport("n", SimNetwork(clock)), random.Random(1), [])
    try:
        output = format_prometheus_text(node.metrics, 'node"\n\\injected')
        assert 'node="node\\"\\n\\\\injected"' in output
        assert "\ninjected" not in output
    finally:
        await node.stop()


@pytest.mark.parametrize(
    "state", [TaskState.CLAIMED, TaskState.RUNNING, TaskState.DONE, TaskState.FAILED]
)
def test_nonpending_signed_record_requires_owner(state: TaskState) -> None:
    key = Ed25519KeyPair.generate()
    ring = PeerKeyRing()
    ring.add_peer("signer", key.public_key)
    record = sign_task(key, TaskRecord("t", state, b"x", claimed_by=None), "signer")
    assert not verify_task_authorization(record, ring)


@pytest.mark.asyncio
async def test_superseded_claim_during_broadcast_never_runs_handler() -> None:
    clock = SimClock()
    handler = AsyncMock(return_value=b"done")
    transport = InMemoryTransport("a", SimNetwork(clock))
    node = PeerNode("a", clock, transport, random.Random(1), ["b"], handler=handler)
    intercepted = False

    async def intercept(peer: str, message: Message) -> None:
        nonlocal intercepted
        if message.msg_type == "gossip" and not intercepted:
            intercepted = True
            task = node.get_task("t")
            assert task is not None
            node._tasks["t"] = replace(task, claimed_by="b", fence_token=FenceToken(2, "b"))

    with patch.object(transport, "send", side_effect=intercept):
        await node.start()
        try:
            await node.submit_task("t", b"work")
            await clock.sleep(0)
            await clock.sleep(0)
            handler.assert_not_awaited()
            task = node.get_task("t")
            assert task is not None and task.fence_token == FenceToken(2, "b")
        finally:
            await node.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "result", [b"x" * (64 * 1024 + 1), "not bytes"], ids=["oversize", "wrong-type"]
)
async def test_invalid_handler_output_becomes_failed_task(result: object) -> None:
    clock = SimClock()
    node = PeerNode(
        "a",
        clock,
        InMemoryTransport("a", SimNetwork(clock)),
        random.Random(1),
        [],
        handler=AsyncMock(return_value=result),
    )
    await node.start()
    try:
        await node.submit_task("t", b"work")
        await clock.sleep(0)
        task = node.get_task("t")
        assert task is not None and task.state == TaskState.FAILED
        assert task.result is None
    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_benchmark_smoke_uses_authenticated_mesh(capsys: pytest.CaptureFixture[str]) -> None:
    from bench.gossip_convergence import measure_convergence_for_topology
    from bench.latency import run_latency_benchmark
    from bench.throughput import run_throughput_benchmark

    result = await measure_convergence_for_topology(3, 9)
    assert result["task_count"] == 9 and result["messages_sent"] > 0
    await run_throughput_benchmark(9, 3)
    await run_latency_benchmark(3)
    output = capsys.readouterr().out
    assert "not latency" in output
    assert "Avg Latency/Task" not in output


@pytest.mark.asyncio
async def test_queue_mixed_waiters_make_progress() -> None:
    queue: BackpressurePriorityQueue[int] = BackpressurePriorityQueue(1, QueuePolicy.BLOCK_ON_FULL)

    async def producer() -> None:
        for i in range(30):
            await queue.put(i)

    async def consumer() -> list[int]:
        return [(await queue.get())[1] for _ in range(30)]

    async with asyncio.timeout(2):
        results = await asyncio.gather(consumer(), consumer(), producer(), producer())
    assert sorted(results[0] + results[1]) == sorted(list(range(30)) * 2)


@pytest.mark.asyncio
async def test_negative_credit_operations_are_rejected() -> None:
    with pytest.raises(ValueError):
        CreditFlowController(-1)
    credits = CreditFlowController(1)
    with pytest.raises(ValueError):
        credits.init_peer("a", -1)
    with pytest.raises(ValueError):
        credits.try_acquire("a", -1)
    with pytest.raises(ValueError):
        await credits.acquire("a", -1)
    assert credits.get_credits("a") == 1


@pytest.mark.asyncio
async def test_discovery_notifies_when_trusted_peer_changes_port() -> None:
    clock = SimClock(100)
    net = SimNetwork(clock)
    keys = {p: Ed25519KeyPair.generate() for p in ("a", "b")}
    ring = PeerKeyRing()
    for pid, key in keys.items():
        ring.add_peer(pid, key.public_key)
    discovered: list[DiscoveredPeer] = []
    discovery = PeerDiscovery(
        "a",
        "127.0.0.1",
        9001,
        SimBroadcastTransport("a", net),
        clock,
        identity=keys["a"],
        keyring=ring,
        on_peer_discovered=discovered.append,
    )
    sender = PeerDiscovery(
        "b",
        "127.0.0.1",
        9002,
        SimBroadcastTransport("b", net),
        clock,
        identity=keys["b"],
        keyring=ring,
        beacon_interval=0.5,
    )
    await discovery.start()
    await sender.start()
    try:
        await advance(clock, 2)
        assert discovered[-1].port == 9002
        sender.tcp_port = 9003
        await advance(clock, 2)
        assert [peer.port for peer in discovered] == [9002, 9003]
    finally:
        await discovery.stop()
        await sender.stop()


@pytest.mark.parametrize("value", [float("nan"), float("inf"), 1001])
def test_histogram_rejects_values_outside_its_error_bound(value: float) -> None:
    histogram = LogLinearHistogram(max_value=1000)
    with pytest.raises(ValueError):
        histogram.record(value)
    assert histogram.count == 0


@pytest.mark.asyncio
async def test_combined_payload_and_result_must_fit_frame() -> None:
    clock = SimClock()
    node = PeerNode(
        "a",
        clock,
        InMemoryTransport("a", SimNetwork(clock)),
        random.Random(1),
        [],
        handler=AsyncMock(return_value=b"y" * 65536),
    )
    await node.start()
    try:
        await node.submit_task("t", b"x" * 65536)
        await clock.sleep(0)
        task = node.get_task("t")
        assert task is not None and task.state == TaskState.FAILED
        Message("gossip", "a", {"tasks": {"t": task.to_dict()}}).to_bytes()
    finally:
        await node.stop()


@pytest.mark.asyncio
async def test_local_admission_rejects_unrelayable_record() -> None:
    clock = SimClock()
    node = PeerNode(
        "a",
        clock,
        InMemoryTransport("a", SimNetwork(clock)),
        random.Random(1),
        [],
        security=SecurityConfig(max_frame_size=100),
    )
    try:
        with pytest.raises(MessageDecodeError):
            await node.submit_task("t", b"x")
        assert not node.all_tasks() and node._queue.empty()
    finally:
        await node.stop()
