"""Measure serial TCP requests against a real five-node Chord ring."""

import argparse
from contextlib import ExitStack, contextmanager
import json
import math
import os
from pathlib import Path
import platform
import socket
import subprocess
import tempfile
import time

from integration import ACK, HOST, port_for, ring_id


IDS = [2, 6, 10, 12, 14]
WARMUP = 20


def request(port, message):
    with socket.create_connection((HOST, port), timeout=5) as sock:
        sock.sendall(message.encode())
        with sock.makefile("r") as reply:
            return reply.read().strip()


def wait_until(check, processes, description):
    deadline = time.monotonic() + 50
    while time.monotonic() < deadline:
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("A benchmark node exited during setup")
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {description}")


def stable(ports):
    ids = sorted(ports)
    for i, node in enumerate(ids):
        pred = request(ports[node], "givepredecessor").split()
        successors = request(ports[node], "getsuccessorlist").split()[::3]
        expected = (ids[i + 1:] + ids[:i] or [node])[:3]
        if pred[:1] != [str(ids[i - 1])] or successors != list(map(str, expected)):
            return False
    return True


@contextmanager
def ring(binary):
    ports = {}
    processes = []
    with ExitStack() as stack:
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        for node in IDS:
            port = port_for(node)
            mode = ["join", HOST, str(ports[2])] if ports else ["create_ring"]
            proc = stack.enter_context(subprocess.Popen(
                [binary, HOST, str(port), *mode], stdout=subprocess.DEVNULL,
                env=dict(os.environ, CHORD_DATA_DIR=directory)))
            stack.callback(proc.kill)
            processes.append(proc)
            ports[node] = port
            wait_until(lambda: stable(ports), processes, f"node {node} to stabilize")
            print(f"Node {node} ready", flush=True)

        # Two visits allow 2 -> 10 but rule out 2 -> 6 -> 10.
        probe = next(keys("probe"))
        wait_until(lambda: request(ports[2], f"search_next {probe} benchmark 2") == "NOT_FOUND",
                   processes, "the finger from 2 to 10")
        yield ports, processes


def keys(prefix):
    i = 0
    while True:
        key = f"{prefix}{i:08d}"
        if ring_id(key) == 10:
            yield key
        i += 1


def measure(port, messages, expected):
    samples = []
    start = time.perf_counter_ns()
    for message in messages:
        before = time.perf_counter_ns()
        reply = request(port, message)
        samples.append(time.perf_counter_ns() - before)
        if reply != expected:
            raise RuntimeError(f"{message}: expected {expected!r}, received {reply!r}")
    elapsed = time.perf_counter_ns() - start
    samples.sort()

    def percentile(p):
        return round(samples[math.ceil(p * len(samples)) - 1] / 1e6, 3)

    return {"p50_ms": percentile(0.50), "p95_ms": percentile(0.95),
            "requests_per_second": round(len(samples) * 1e9 / elapsed, 1)}


def benchmark(ports, processes, count, trials):
    hit = keys("hit")
    data = [next(hit) for _ in range(count + WARMUP)]
    for key in data:
        if request(ports[10], f"upload {key}") != ACK:
            raise RuntimeError(f"Failed to seed {key}")

    address = {n: f"{HOST} {port}" for n, port in ports.items()}
    wait_until(lambda: all(request(ports[n], f"search {key}") == address[n]
                           for n in (12, 14) for key in data),
               processes, "both replicas")
    miss, write = keys("miss"), keys("write")
    cases = [
        ("owner hit", 10, "search", None, address[10]),
        ("replica hit", 12, "search", None, address[12]),
        ("routed hit", 2, "search", None, address[10]),
        ("routed miss", 2, "search", miss, "NOT_FOUND"),
        ("routed upload", 2, "upload", write, ACK),
    ]
    results = {}
    for name, node, command, source, expected in cases:
        results[name] = []
        for _ in range(trials):
            messages = [f"{command} {next(source) if source else key}" for key in data]
            measure(ports[node], messages[:WARMUP], expected)
            results[name].append(measure(ports[node], messages[WARMUP:], expected))
        print(name, results[name], flush=True)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", type=Path, default=Path(__file__).resolve().parents[1] / "ChordNode/node")
    parser.add_argument("--count", type=int, default=200)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if min(args.count, args.trials) < 1:
        parser.error("count and trials must be positive")
    with ring(args.node.resolve()) as (ports, processes):
        results = benchmark(ports, processes, args.count, args.trials)
    if args.output:
        report = {"platform": platform.platform(), "python": platform.python_version(),
                  "ring": IDS, "count": args.count, "warmup": WARMUP,
                  "trials": args.trials, "results": results}
        args.output.write_text(json.dumps(report, indent=2) + "\n")
