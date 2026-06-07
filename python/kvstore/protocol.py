import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request


DEFAULT_TIMEOUT = 2.0


def parse_peers(spec):
    peers = {}
    for item in spec.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError("peer entries must be NODE_ID=http://host:port")
        node_id, url = item.split("=", 1)
        peers[node_id.strip()] = url.strip().rstrip("/")
    if not peers:
        raise ValueError("at least one peer is required")
    return peers


def sorted_node_ids(peers_or_ids):
    if isinstance(peers_or_ids, dict):
        return sorted(peers_or_ids.keys())
    return sorted(peers_or_ids)


def key_hash(key):
    return int(hashlib.sha256(key.encode("utf-8")).hexdigest(), 16)


def primary_for_key(key, node_ids):
    ids = sorted_node_ids(node_ids)
    if not ids:
        raise ValueError("node_ids cannot be empty")
    return ids[key_hash(key) % len(ids)]


def replica_set_for_key(key, node_ids, replication_factor=None):
    ids = sorted_node_ids(node_ids)
    if not ids:
        raise ValueError("node_ids cannot be empty")
    rf = len(ids) if replication_factor is None else max(1, min(replication_factor, len(ids)))
    primary = primary_for_key(key, ids)
    start = ids.index(primary)
    return [ids[(start + offset) % len(ids)] for offset in range(rf)]


def compare_versions(left, right):
    if left is None and right is None:
        return 0
    if left is None:
        return -1
    if right is None:
        return 1
    left_tuple = (int(left.get("counter", 0)), str(left.get("node", "")))
    right_tuple = (int(right.get("counter", 0)), str(right.get("node", "")))
    if left_tuple < right_tuple:
        return -1
    if left_tuple > right_tuple:
        return 1
    return 0


def now_ms():
    return int(time.time() * 1000)


def json_request(method, url, payload=None, timeout=DEFAULT_TIMEOUT):
    data = None
    headers = {"Content-Type": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(url, data=data, method=method.upper(), headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read().decode("utf-8")
            if not body:
                return response.status, {}
            return response.status, json.loads(body)
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8")
        try:
            parsed = json.loads(body) if body else {}
        except json.JSONDecodeError:
            parsed = {"error": body}
        return exc.code, parsed


def quote_key(key):
    return urllib.parse.quote(key, safe="")


def unquote_key(key):
    return urllib.parse.unquote(key)
