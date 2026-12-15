"""Exercise real node and client binaries on a temporary loopback ring."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import sqlite3
import socket
import subprocess
import sys
import tempfile
import time
import unittest


HOST = "127.0.0.1"
ACK = "File Uploaded to Server"


def ring_id(value):
    # gethash includes the terminating NUL and uses the first SHA-1 byte.
    return hashlib.sha1(value.encode() + b"\0").digest()[0] % 16


def port_for(node_id):
    for _ in range(1024):
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]
            if ring_id(f"{HOST}:{port}") == node_id:
                return port
    raise RuntimeError(f"No available port for ID {node_id}")


def key_for(target, prefix):
    return next(key for i in range(1024)
                if ring_id(key := f"{prefix}{i}") == target)


class RingTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.data_dir = Path(directory.name)
        self.env = dict(os.environ, CHORD_DATA_DIR=directory.name)
        self.nodes = {}
        self.ports = {}

    def stop(self, process, log):
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        process.stdin.close()
        log.close()

    def start(self, node_id):
        port = self.ports.get(node_id) or port_for(node_id)
        log = tempfile.TemporaryFile(mode="w+")
        process = subprocess.Popen([NODE], env=self.env, stdin=subprocess.PIPE, stdout=log,
                                   stderr=subprocess.STDOUT, text=True)
        self.addCleanup(self.stop, process, log)
        command = f"join {HOST} {self.ports[2]}" if self.nodes else "create_ring"
        self.ports[node_id] = port
        self.nodes[node_id] = (process, log)
        process.stdin.write(f"{HOST}\n{port}\n{command}\n")
        process.stdin.flush()
        self.wait_for_ring()

    def request(self, node_id, message):
        with socket.create_connection((HOST, self.ports[node_id]), timeout=5) as sock:
            sock.sendall(message.encode())
            with sock.makefile("r") as reply:
                return reply.read().strip()

    def eventually(self, description, check):
        deadline = time.monotonic() + 40
        last = ""
        while time.monotonic() < deadline:
            for node_id, (process, log) in self.nodes.items():
                if process.poll() is not None:
                    log.seek(0)
                    self.fail(f"Node {node_id} exited unexpectedly:\n{log.read()}")
            try:
                check()
                return
            except (OSError, AssertionError) as error:
                last = str(error)
            time.sleep(0.4)
        self.fail(f"Timed out waiting for {description}: {last}")

    def wait_for_ring(self):
        ids = sorted(self.nodes)

        def check():
            for i, node in enumerate(ids):
                pred = self.request(node, "givepredecessor").split()
                successors = self.request(node, "getsuccessorlist").split()
                self.assertEqual(pred[:1], [str(ids[i - 1])], f"predecessor of {node}")
                clockwise = ids[i + 1:] + ids[:i]
                expected = (clockwise or [node])[:3]
                self.assertEqual(successors[::3], list(map(str, expected)),
                                 f"successors of {node}")

        self.eventually(f"ring {ids}", check)

    def check_copies(self, key, owner, replicas):
        def check():
            for node in self.nodes:
                entries = self.request(node, "primary_snapshot").splitlines()[1:]
                self.assertEqual(f"{key} {ring_id(key)}" in entries, node == owner)
                result = self.request(node, f"search {key}")
                self.assertIn(result, [f"{HOST} {self.ports[n]}" for n in [owner, *replicas]])
                # Search always answers locally if this node has a copy.
                self.assertEqual(result == f"{HOST} {self.ports[node]}",
                                 node in [owner, *replicas], f"copy on {node}")

        self.eventually(f"{key} on {owner} with replicas {replicas}", check)

    def test_restart(self):
        self.start(2)
        key = "user's-key"
        self.assertEqual(self.request(2, f"upload {key}"), ACK)
        process, _ = self.nodes.pop(2)
        process.kill()
        process.wait(timeout=5)
        self.start(2)
        self.check_copies(key, 2, [])
        self.assertEqual(self.request(2, f"upload {key}"), ACK)
        self.assertEqual(len(self.request(2, "primary_snapshot").splitlines()), 2)

    def test_ring_restart(self):
        self.start(2)
        self.start(6)
        keys = [(2, 6, key_for(15, "wrap")), (6, 2, key_for(5, "other"))]
        for owner, replica, key in keys:
            self.assertEqual(self.request(2, f"upload {key}"), ACK)
            self.check_copies(key, owner, [replica])

        for process, _ in self.nodes.values():
            process.kill()
        for process, _ in self.nodes.values():
            process.wait(timeout=5)
        self.nodes.clear()

        self.start(2)
        # The first node must recover both its primary and its local backup.
        for _, _, key in keys:
            self.check_copies(key, 2, [])
        self.start(6)
        for owner, replica, key in keys:
            self.check_copies(key, owner, [replica])

        # Replay a delayed transfer from startup after node 6 has learned
        # that node 2 owns this key. The receiver must keep only a replica.
        owner, replica, key = keys[0]
        with socket.create_connection((HOST, self.ports[replica]), timeout=5) as sock:
            sock.sendall(b"startdownload")
            self.assertEqual(sock.recv(2, socket.MSG_WAITALL), b"ok")
            sock.sendall(f"{key} {ring_id(key)}".encode())
            self.assertEqual(sock.recv(4, socket.MSG_WAITALL), b"done")
            sock.sendall(b"done")
        self.assertNotIn(f"{key} {ring_id(key)}",
                         self.request(replica, "primary_snapshot").splitlines()[1:])
        self.check_copies(key, owner, [replica])

    def test_storage_errors(self):
        self.start(2)
        path = self.data_dir / f"{HOST}-{self.ports[2]}.sqlite3"
        db = sqlite3.connect(path)
        try:
            db.execute("BEGIN EXCLUSIVE")
            client = subprocess.run([CLIENT], input=f"{HOST}\n{self.ports[2]}\nupload blocked\nexit\n",
                                    capture_output=True, text=True, timeout=10, check=True)
            self.assertIn("UPLOAD_UNCONFIRMED", client.stdout)
            self.assertEqual(self.request(2, "search blocked"), "NOT_FOUND")
        finally:
            db.close()
        self.assertEqual(self.request(2, "upload blocked"), ACK)

        port = port_for(6)
        bad = self.data_dir / f"{HOST}-{port}.sqlite3"
        bad.write_bytes(b"invalid database")
        result = subprocess.run([NODE, HOST, str(port), "create_ring"], env=self.env,
                                capture_output=True, text=True, timeout=5)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("cannot open node storage", result.stdout)
        self.assertEqual(bad.read_bytes(), b"invalid database")

    def test_single_node(self):
        self.start(2)
        self.assertEqual(self.request(2, "upload"), "INVALID_UPLOAD")
        self.assertEqual(self.request(2, "search"), "INVALID_SEARCH")
        client = subprocess.run([CLIENT], timeout=10, capture_output=True, text=True,
                                input=f"{HOST}\n{self.ports[2]}\nsearch absent\nupload apple\nsearch apple\nexit\n",
                                check=True)
        self.assertIn("NOT_FOUND", client.stdout)
        self.assertIn(ACK, client.stdout)
        self.assertIn(f"{HOST} {self.ports[2]}", client.stdout)

        duplicate = subprocess.run([NODE, HOST, str(port_for(2)), "join", HOST,
                                    str(self.ports[2])], env=self.env, timeout=10, capture_output=True, text=True)
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertIn("already in use", duplicate.stdout)
        self.assertEqual(self.request(2, "ping"), "pong")

    def test_ring_lifecycle(self):
        self.start(2)
        key = key_for(5, "migrate")
        self.assertEqual(self.request(2, f"upload {key}"), ACK)
        self.start(6)
        self.check_copies(key, 6, [2])
        self.start(10)
        self.check_copies(key, 6, [10, 2])
        self.start(12)
        self.start(14)
        self.check_copies(key, 6, [10, 12])

        # Two remaining visits allow 2 -> 10 but rule out 2 -> 6 -> 10.
        shortcut = key_for(10, "shortcut")
        def check_shortcut():
            self.assertEqual(self.request(2, f"upload_next 2 {shortcut}"), ACK)
            self.assertEqual(self.request(2, f"search_next {shortcut} test 2"),
                             f"{HOST} {self.ports[10]}")
        self.eventually("finger from 2 to 10", check_shortcut)

        def exercise(target):
            item = key_for(target, "item")
            owner = next((n for n in sorted(self.nodes) if n >= target), 2)
            self.assertEqual(self.request(2, f"upload {item}"), ACK)
            self.assertIn(f"{item} {target}", self.request(owner, "primary_snapshot").splitlines())
            for node in self.nodes:
                self.assertTrue(self.request(node, f"search {item}").startswith(HOST + " "))
                self.assertEqual(self.request(node, f"search missing{target}"), "NOT_FOUND")

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(exercise, range(16)))

        # Losing the primary should promote its first replica and restore both backups.
        failed, _ = self.nodes.pop(6)
        failed.kill()
        failed.wait(timeout=5)
        self.wait_for_ring()
        self.check_copies(key, 10, [12, 14])

        leaving, _ = self.nodes.pop(10)
        leaving.stdin.write("leave\n")
        leaving.stdin.flush()
        self.assertEqual(leaving.wait(timeout=10), 0)
        self.wait_for_ring()
        self.check_copies(key, 12, [14, 2])


if __name__ == "__main__":
    NODE, CLIENT = sys.argv[1:3]
    unittest.main(argv=[sys.argv[0], *sys.argv[3:]], verbosity=2)
