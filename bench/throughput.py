"""
Benchmark: End-to-end task mesh throughput.

Measures unique completed tasks/sec with bounded local queue admission.
Outputs system hardware, Python version, and exact measurements.
"""

from __future__ import annotations

import asyncio
import platform
import random
import sys
import time
from contextlib import AsyncExitStack

from peerq.clock import RealClock
from peerq.consensus import TaskState
from peerq.crypto import Ed25519KeyPair, PeerKeyRing
from peerq.node import PeerNode
from peerq.transport import InMemoryTransport, SimNetwork


def print_environment_header(bench_name: str) -> None:
    print("=" * 80)
    print(f"PEERQ BENCHMARK: {bench_name}")
    print(f"Timestamp:   {time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime())}")
    print(f"Python:      {sys.version.split()[0]} ({platform.python_implementation()})")
    print(f"Platform:    {platform.system()} {platform.release()} ({platform.machine()})")
    print(f"Processor:   {platform.processor()}")
    print(f"Command:     {sys.executable} {' '.join(sys.argv)}")
    print("=" * 80)


async def run_throughput_benchmark(
    num_tasks: int = 5000,
    num_peers: int = 3,
) -> None:
    if not 1 <= num_tasks <= 10_000 or not 1 <= num_peers <= 128:
        raise ValueError("benchmark requires 1-10000 tasks and 1-128 peers")
    print_environment_header("Throughput Benchmark")

    clock = RealClock()
    net = SimNetwork(clock)
    peer_ids = [f"peer-{i}" for i in range(num_peers)]
    identities = {pid: Ed25519KeyPair.generate() for pid in peer_ids}
    keyring = PeerKeyRing()
    for pid, identity in identities.items():
        keyring.add_peer(pid, identity.public_key)

    async def fast_handler(payload: bytes) -> bytes:
        return payload.upper()

    async with AsyncExitStack() as cleanup, asyncio.timeout(60):
        nodes: list[PeerNode] = []
        for pid in peer_ids:
            transport = InMemoryTransport(pid, net)
            rng = random.Random(42)
            node = PeerNode(
                node_id=pid,
                clock=clock,
                transport=transport,
                rng=rng,
                peers=peer_ids,
                handler=fast_handler,
                max_queue_size=10000,
                initial_credits=500,
                identity=identities[pid],
                keyring=keyring,
            )
            nodes.append(node)
            cleanup.push_async_callback(node.stop)
            await node.start()

        print(f"Cluster initialized with {num_peers} peers.")
        print(f"Submitting and processing {num_tasks} tasks...")

        t_start = time.perf_counter()

        # Submit tasks distributed across peers
        for i in range(num_tasks):
            target = nodes[i % num_peers]
            await target.submit_task(f"task-{i}", f"payload-{i}".encode())

        # Wait until all tasks are completed
        while True:
            completed = {
                task_id
                for node in nodes
                for task_id, record in node.all_tasks().items()
                if record.state == TaskState.DONE
            }
            if len(completed) == num_tasks:
                break
            await asyncio.sleep(0.001)

        t_end = time.perf_counter()
        duration = t_end - t_start
        throughput = num_tasks / duration

    print("\nResults:")
    print(f"  Total Tasks:       {num_tasks:,}")
    print(f"  Elapsed Time:      {duration:.4f} s")
    print(f"  Throughput:        {throughput:,.2f} tasks/sec")
    print(f"  Amortized Time:   {(duration / num_tasks) * 1e6:.2f} µs/task (not latency)")
    print("=" * 80)


if __name__ == "__main__":
    asyncio.run(run_throughput_benchmark())
