import argparse
import json
import os
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .protocol import (
    json_request,
    parse_peers,
    primary_for_key,
    quote_key,
    replica_set_for_key,
    sorted_node_ids,
    unquote_key,
)
from .store import LocalStore


class ClusterNode:
    def __init__(
        self,
        node_id,
        bind,
        port,
        peers,
        data_dir,
        replication_factor=None,
        required_acks=2,
        heartbeat_interval=1.0,
        failure_timeout=3.0,
        request_timeout=1.5,
    ):
        self.node_id = node_id
        self.bind = bind
        self.port = int(port)
        self.peers = dict(peers)
        self.node_ids = sorted_node_ids(self.peers)
        if node_id not in self.peers:
            self.peers[node_id] = f"http://127.0.0.1:{self.port}"
            self.node_ids = sorted_node_ids(self.peers)
        self.data_dir = data_dir
        self.replication_factor = replication_factor or len(self.node_ids)
        self.required_acks = max(1, int(required_acks))
        self.heartbeat_interval = float(heartbeat_interval)
        self.failure_timeout = float(failure_timeout)
        self.request_timeout = float(request_timeout)
        self.store = LocalStore(data_dir, node_id)
        self.peer_lock = threading.RLock()
        self.peer_state = {
            peer: {"alive": True, "lastSeen": 0.0, "url": url}
            for peer, url in self.peers.items()
            if peer != self.node_id
        }
        self.leader = self._highest_alive_id()
        self.running = False
        self.server = None

    @property
    def role(self):
        return "leader" if self.leader == self.node_id else "follower"

    def start(self):
        self.running = True
        self.server = ThreadingHTTPServer((self.bind, self.port), self._handler_class())
        threading.Thread(target=self._heartbeat_loop, daemon=True).start()
        threading.Thread(target=self._recovery_loop, daemon=True).start()
        print(
            f"{self.node_id} ({self.role}, python) listening on {self.bind}:{self.port}",
            flush=True,
        )
        self.server.serve_forever()

    def stop(self):
        self.running = False
        if self.server:
            self.server.shutdown()
        self.store.close()

    def _handler_class(self):
        node = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                sys.stderr.write(
                    f"[{node.node_id}] {self.address_string()} {self.command} {self.path} "
                    + fmt % args
                    + "\n"
                )

            def do_GET(self):
                node.handle(self)

            def do_PUT(self):
                node.handle(self)

            def do_POST(self):
                node.handle(self)

            def do_DELETE(self):
                node.handle(self)

        return Handler

    def handle(self, handler):
        parsed = urllib.parse.urlparse(handler.path)
        path = parsed.path
        query = urllib.parse.parse_qs(parsed.query)
        try:
            if path == "/status" and handler.command == "GET":
                self._json(handler, 200, self.status())
            elif path == "/keys" and handler.command == "GET":
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "keys": self.store.visible_keys()})
            elif path.startswith("/partition/") and handler.command == "GET":
                key = unquote_key(path[len("/partition/") :])
                self._json(handler, 200, self.partition_info(key))
            elif path.startswith("/kv/"):
                key = unquote_key(path[len("/kv/") :])
                self._handle_kv(handler, key, query)
            elif path == "/internal/heartbeat" and handler.command == "GET":
                self._json(
                    handler,
                    200,
                    {
                        "ok": True,
                        "nodeId": self.node_id,
                        "leader": self.leader,
                        "role": self.role,
                        "implementation": "python",
                    },
                )
            elif path == "/internal/replicate" and handler.command == "POST":
                body = self._read_json(handler)
                record = body["record"]
                applied = self.store.apply_record(record, append=True)
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "applied": applied})
            elif path == "/internal/election" and handler.command == "POST":
                self.leader = self._highest_alive_id()
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "leader": self.leader})
            elif path == "/internal/leader" and handler.command == "POST":
                body = self._read_json(handler)
                leader = body.get("leader")
                if leader in self.peers:
                    self.leader = leader
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "leader": self.leader})
            elif path == "/internal/ops" and handler.command == "GET":
                since = int(query.get("since", ["0"])[0])
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "ops": self.store.ops_since(since)})
            elif path == "/internal/sync" and handler.command == "POST":
                body = self._read_json(handler)
                applied = 0
                for record in body.get("ops", []):
                    if self.store.apply_record(record, append=True):
                        applied += 1
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "applied": applied})
            else:
                self._json(handler, 404, {"ok": False, "error": "unknown endpoint"})
        except Exception as exc:
            self._json(handler, 500, {"ok": False, "error": str(exc), "nodeId": self.node_id})

    def _handle_kv(self, handler, key, query):
        if handler.command == "GET":
            coordinator = self.coordinator_for_key(key)
            if coordinator != self.node_id and not query.get("forwarded"):
                forwarded = self._forward("GET", coordinator, f"/kv/{quote_key(key)}?forwarded=1")
                if forwarded:
                    self._json(handler, forwarded[0], forwarded[1])
                    return
            record = self.store.get(key)
            if not record or record["deleted"]:
                self._json(handler, 404, {"ok": False, "key": key, "error": "not found", "nodeId": self.node_id})
            else:
                self._json(handler, 200, {"ok": True, "nodeId": self.node_id, "record": record})
            return

        if handler.command not in ("PUT", "DELETE"):
            self._json(handler, 405, {"ok": False, "error": "method not allowed"})
            return

        coordinator = self.coordinator_for_key(key)
        if coordinator != self.node_id and not query.get("forwarded"):
            body = self._read_json(handler) if handler.command == "PUT" else None
            forwarded = self._forward(
                handler.command,
                coordinator,
                f"/kv/{quote_key(key)}?forwarded=1",
                body,
            )
            if forwarded:
                self._json(handler, forwarded[0], forwarded[1])
                return
            if self.node_id not in self.replica_set(key):
                self._json(handler, 503, {"ok": False, "error": "coordinator unavailable"})
                return
            if handler.command == "PUT":
                self._coordinate_put(handler, key, body)
            else:
                self._coordinate_delete(handler, key)
            return

        if handler.command == "PUT":
            self._coordinate_put(handler, key, self._read_json(handler))
        else:
            self._coordinate_delete(handler, key)

    def _coordinate_put(self, handler, key, body):
        if not isinstance(body, dict) or "value" not in body:
            self._json(handler, 400, {"ok": False, "error": "PUT body must contain value"})
            return
        record = self.store.local_put(key, str(body["value"]))
        self._json(handler, 200, self._replicate_response(record))

    def _coordinate_delete(self, handler, key):
        record = self.store.local_delete(key)
        self._json(handler, 200, self._replicate_response(record))

    def _replicate_response(self, record):
        targets = self.replica_set(record["key"])
        acks = []
        failures = {}
        for target in targets:
            if target == self.node_id:
                continue
            status_body = self._send_replicate(target, record)
            if status_body and status_body[0] < 300 and status_body[1].get("ok"):
                acks.append(target)
            else:
                failures[target] = status_body[1] if status_body else {"error": "unreachable"}
        total_acks = 1 + len(acks)
        required = min(self.required_acks, len(targets))
        ok = total_acks >= required
        return {
            "ok": ok,
            "nodeId": self.node_id,
            "primary": primary_for_key(record["key"], self.node_ids),
            "coordinator": self.node_id,
            "replicas": targets,
            "replicaAcks": acks,
            "replicaFailures": failures,
            "requiredAcks": required,
            "record": record,
            "leader": self.leader,
        }

    def _send_replicate(self, target, record):
        url = f"{self.peers[target]}/internal/replicate"
        try:
            status, body = json_request("POST", url, {"record": record}, timeout=self.request_timeout)
            if status < 300:
                self._mark_alive(target)
            return status, body
        except Exception:
            self._mark_dead(target)
            return None

    def _forward(self, method, target, path, body=None):
        if target not in self.peers:
            return None
        try:
            status, response = json_request(method, f"{self.peers[target]}{path}", body, timeout=self.request_timeout)
            if status < 500:
                self._mark_alive(target)
                return status, response
            return status, response
        except Exception:
            self._mark_dead(target)
            return None

    def replica_set(self, key):
        return replica_set_for_key(key, self.node_ids, self.replication_factor)

    def coordinator_for_key(self, key):
        targets = self.replica_set(key)
        for node_id in targets:
            if node_id == self.node_id:
                return node_id
            if self.peer_alive(node_id):
                return node_id
        return self.node_id if self.node_id in targets else targets[0]

    def peer_alive(self, node_id):
        if node_id == self.node_id:
            return True
        with self.peer_lock:
            state = self.peer_state.get(node_id)
            return bool(state and state.get("alive"))

    def partition_info(self, key):
        return {
            "ok": True,
            "key": key,
            "nodeId": self.node_id,
            "primary": primary_for_key(key, self.node_ids),
            "replicas": self.replica_set(key),
            "coordinator": self.coordinator_for_key(key),
            "nodeIds": self.node_ids,
            "rule": "sha256(key) % node_count",
        }

    def status(self):
        with self.peer_lock:
            peers = {
                peer: {
                    "url": state["url"],
                    "alive": bool(state["alive"]),
                    "lastSeenSecondsAgo": None
                    if not state["lastSeen"]
                    else round(time.time() - state["lastSeen"], 3),
                }
                for peer, state in self.peer_state.items()
            }
        alive_nodes = [self.node_id] + [peer for peer, state in peers.items() if state["alive"]]
        return {
            "ok": True,
            "nodeId": self.node_id,
            "implementation": "python",
            "role": self.role,
            "leader": self.leader,
            "aliveNodes": sorted(alive_nodes),
            "peers": peers,
            "nodeIds": self.node_ids,
            "replicationFactor": self.replication_factor,
            "requiredAcks": self.required_acks,
            "store": self.store.stats(),
            "dataDir": self.data_dir,
        }

    def _heartbeat_loop(self):
        while self.running:
            time.sleep(self.heartbeat_interval)
            for peer, url in list(self.peers.items()):
                if peer == self.node_id:
                    continue
                try:
                    status, body = json_request("GET", f"{url}/internal/heartbeat", timeout=self.request_timeout)
                    if status < 300 and body.get("ok"):
                        self._mark_alive(peer)
                        leader = body.get("leader")
                        if leader in self.peers and self.peer_alive(leader):
                            self.leader = self._highest_alive_id()
                    else:
                        self._mark_dead(peer)
                except Exception:
                    self._mark_dead(peer)
            new_leader = self._highest_alive_id()
            if new_leader != self.leader:
                self.leader = new_leader
                self._announce_leader()

    def _recovery_loop(self):
        while self.running:
            time.sleep(2.0)
            for peer, url in list(self.peers.items()):
                if peer == self.node_id or not self.peer_alive(peer):
                    continue
                try:
                    status, body = json_request("GET", f"{url}/internal/ops?since=0", timeout=self.request_timeout)
                    if status < 300 and body.get("ok"):
                        for record in body.get("ops", []):
                            self.store.apply_record(record, append=True)
                except Exception:
                    self._mark_dead(peer)

    def _highest_alive_id(self):
        alive = [self.node_id]
        with self.peer_lock:
            alive.extend(peer for peer, state in self.peer_state.items() if state.get("alive"))
        return sorted(alive)[-1]

    def _announce_leader(self):
        for peer, url in list(self.peers.items()):
            if peer == self.node_id or not self.peer_alive(peer):
                continue
            try:
                json_request("POST", f"{url}/internal/leader", {"leader": self.leader}, timeout=self.request_timeout)
            except Exception:
                self._mark_dead(peer)

    def _mark_alive(self, peer):
        with self.peer_lock:
            if peer in self.peer_state:
                self.peer_state[peer]["alive"] = True
                self.peer_state[peer]["lastSeen"] = time.time()

    def _mark_dead(self, peer):
        with self.peer_lock:
            if peer in self.peer_state:
                self.peer_state[peer]["alive"] = False

    def _read_json(self, handler):
        length = int(handler.headers.get("Content-Length", "0") or "0")
        if not length:
            return {}
        raw = handler.rfile.read(length).decode("utf-8")
        return json.loads(raw) if raw else {}

    def _json(self, handler, status, payload):
        encoded = json.dumps(payload, sort_keys=True).encode("utf-8")
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(encoded)))
        handler.end_headers()
        handler.wfile.write(encoded)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run a Python distributed key-value store node")
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--bind", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", required=True, help="Comma-separated NODE_ID=http://host:port list")
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--replication-factor", type=int, default=None)
    parser.add_argument("--required-acks", type=int, default=2)
    parser.add_argument("--heartbeat-interval", type=float, default=1.0)
    parser.add_argument("--failure-timeout", type=float, default=3.0)
    args = parser.parse_args(argv)

    peers = parse_peers(args.peers)
    node = ClusterNode(
        node_id=args.node_id,
        bind=args.bind,
        port=args.port,
        peers=peers,
        data_dir=args.data_dir,
        replication_factor=args.replication_factor,
        required_acks=args.required_acks,
        heartbeat_interval=args.heartbeat_interval,
        failure_timeout=args.failure_timeout,
    )
    try:
        node.start()
    except KeyboardInterrupt:
        print(f"\n{args.node_id} shutting down", flush=True)
    finally:
        node.stop()


if __name__ == "__main__":
    main()
