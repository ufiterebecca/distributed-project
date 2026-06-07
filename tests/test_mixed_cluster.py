import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from kvstore.protocol import json_request, quote_key


ROOT = Path(__file__).resolve().parents[1]


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class MixedClusterTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.ports = {"A": free_port(), "B": free_port(), "C": free_port()}
        self.peers = ",".join(
            f"{node}=http://127.0.0.1:{port}" for node, port in self.ports.items()
        )
        self.java_build = self.tmp_path / "java-build"
        self.java_build.mkdir()
        subprocess.run(
            ["javac", "-d", str(self.java_build), str(ROOT / "java/src/kvstore/KvNode.java")],
            check=True,
            cwd=ROOT,
        )
        self.processes = []
        self.env = os.environ.copy()
        self.env["PYTHONPATH"] = str(ROOT / "python")
        self.env["PYTHONPYCACHEPREFIX"] = str(self.tmp_path / "pycache")
        self.start_python("A")
        self.start_python("B")
        self.start_java("C")
        for node in ["A", "B", "C"]:
            self.wait_for_status(node)
        time.sleep(2.0)

    def tearDown(self):
        for process in reversed(self.processes):
            process.terminate()
        for process in reversed(self.processes):
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
        self.tmp.cleanup()

    def start_python(self, node):
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "kvstore.node",
                "--node-id",
                node,
                "--bind",
                "127.0.0.1",
                "--port",
                str(self.ports[node]),
                "--peers",
                self.peers,
                "--data-dir",
                str(self.tmp_path / node),
            ],
            cwd=ROOT,
            env=self.env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.processes.append(process)
        return process

    def start_java(self, node):
        process = subprocess.Popen(
            [
                "java",
                "-cp",
                str(self.java_build),
                "kvstore.KvNode",
                "--node-id",
                node,
                "--bind",
                "127.0.0.1",
                "--port",
                str(self.ports[node]),
                "--peers",
                self.peers,
                "--data-dir",
                str(self.tmp_path / node),
            ],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.processes.append(process)
        return process

    def wait_for_status(self, node, timeout=15):
        deadline = time.time() + timeout
        url = f"http://127.0.0.1:{self.ports[node]}/status"
        while time.time() < deadline:
            try:
                status, body = json_request("GET", url, timeout=1)
                if status == 200 and body.get("ok"):
                    return body
            except Exception:
                pass
            time.sleep(0.2)
        self.fail(f"node {node} did not become ready")

    def request(self, node, method, path, body=None):
        return json_request(method, f"http://127.0.0.1:{self.ports[node]}{path}", body, timeout=3)

    def test_cross_language_put_get_delete_and_recovery(self):
        status, body = self.request("A", "PUT", f"/kv/{quote_key('alpha')}", {"value": "one"})
        self.assertEqual(status, 200, body)
        self.assertTrue(body["ok"], body)
        self.assertIn("C", body["replicas"])

        status, body = self.request("C", "GET", f"/kv/{quote_key('alpha')}")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["record"]["value"], "one")

        status, body = self.request("C", "PUT", f"/kv/{quote_key('beta')}", {"value": "two"})
        self.assertEqual(status, 200, body)
        self.assertTrue(body["ok"], body)

        status, body = self.request("B", "GET", f"/kv/{quote_key('beta')}")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["record"]["value"], "two")

        status, body = self.request("B", "DELETE", f"/kv/{quote_key('alpha')}")
        self.assertEqual(status, 200, body)
        self.assertTrue(body["record"]["deleted"])

        status, body = self.request("C", "GET", f"/kv/{quote_key('alpha')}")
        self.assertEqual(status, 404, body)

        java_process = self.processes.pop()
        java_process.terminate()
        java_process.wait(timeout=5)
        time.sleep(2.5)

        status, body = self.request("A", "PUT", f"/kv/{quote_key('gamma')}", {"value": "three"})
        self.assertEqual(status, 200, body)
        self.assertTrue(body["ok"], body)

        self.start_java("C")
        self.wait_for_status("C")
        deadline = time.time() + 12
        recovered = None
        while time.time() < deadline:
            status, recovered = self.request("C", "GET", f"/kv/{quote_key('gamma')}")
            if status == 200:
                break
            time.sleep(0.5)
        self.assertEqual(status, 200, recovered)
        self.assertEqual(recovered["record"]["value"], "three")

    def test_leader_failover_after_java_leader_stops(self):
        status, body = self.request("A", "GET", "/status")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["leader"], "C")

        java_process = self.processes.pop()
        java_process.terminate()
        java_process.wait(timeout=5)
        time.sleep(3.5)

        status, body = self.request("A", "GET", "/status")
        self.assertEqual(status, 200, body)
        self.assertEqual(body["leader"], "B")


if __name__ == "__main__":
    unittest.main()
