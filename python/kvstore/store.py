import os
import sqlite3
import threading
import time

from .protocol import compare_versions


class LocalStore:
    def __init__(self, data_dir, node_id):
        self.data_dir = data_dir
        self.node_id = node_id
        self.lock = threading.RLock()
        os.makedirs(data_dir, exist_ok=True)
        self.db_path = os.path.join(data_dir, "store.db")
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        with self.lock, self.conn:
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS records (
                    key TEXT PRIMARY KEY,
                    value TEXT,
                    deleted INTEGER NOT NULL,
                    version_counter INTEGER NOT NULL,
                    version_node TEXT NOT NULL,
                    origin_node TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ops (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    key TEXT NOT NULL,
                    value TEXT,
                    deleted INTEGER NOT NULL,
                    version_counter INTEGER NOT NULL,
                    version_node TEXT NOT NULL,
                    origin_node TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            self.conn.execute(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    name TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                )
                """
            )

    def close(self):
        with self.lock:
            self.conn.close()

    def next_version(self):
        with self.lock, self.conn:
            row = self.conn.execute("SELECT value FROM meta WHERE name = 'counter'").fetchone()
            current = int(row["value"]) if row else 0
            max_record = self.conn.execute(
                "SELECT COALESCE(MAX(version_counter), 0) AS counter FROM records"
            ).fetchone()["counter"]
            max_ops = self.conn.execute(
                "SELECT COALESCE(MAX(version_counter), 0) AS counter FROM ops"
            ).fetchone()["counter"]
            next_counter = max(current, int(max_record), int(max_ops)) + 1
            self.conn.execute(
                "INSERT INTO meta(name, value) VALUES('counter', ?) "
                "ON CONFLICT(name) DO UPDATE SET value = excluded.value",
                (str(next_counter),),
            )
            return {"counter": next_counter, "node": self.node_id}

    def local_put(self, key, value):
        record = {
            "key": key,
            "value": value,
            "deleted": False,
            "version": self.next_version(),
            "origin": self.node_id,
            "timestamp": time.time(),
        }
        self.apply_record(record, append=True)
        return record

    def local_delete(self, key):
        record = {
            "key": key,
            "value": None,
            "deleted": True,
            "version": self.next_version(),
            "origin": self.node_id,
            "timestamp": time.time(),
        }
        self.apply_record(record, append=True)
        return record

    def apply_record(self, record, append=True):
        version = record["version"]
        with self.lock, self.conn:
            current = self.conn.execute(
                "SELECT version_counter, version_node FROM records WHERE key = ?",
                (record["key"],),
            ).fetchone()
            current_version = None
            if current:
                current_version = {"counter": current["version_counter"], "node": current["version_node"]}
            if compare_versions(version, current_version) < 0:
                return False
            if compare_versions(version, current_version) == 0:
                return False

            deleted = 1 if record.get("deleted") else 0
            updated_at = float(record.get("timestamp") or time.time())
            self.conn.execute(
                """
                INSERT INTO records(key, value, deleted, version_counter, version_node, origin_node, updated_at)
                VALUES(?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    deleted = excluded.deleted,
                    version_counter = excluded.version_counter,
                    version_node = excluded.version_node,
                    origin_node = excluded.origin_node,
                    updated_at = excluded.updated_at
                """,
                (
                    record["key"],
                    record.get("value"),
                    deleted,
                    int(version["counter"]),
                    str(version["node"]),
                    str(record.get("origin") or version["node"]),
                    updated_at,
                ),
            )
            if append:
                self.conn.execute(
                    """
                    INSERT INTO ops(key, value, deleted, version_counter, version_node, origin_node, updated_at)
                    VALUES(?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record["key"],
                        record.get("value"),
                        deleted,
                        int(version["counter"]),
                        str(version["node"]),
                        str(record.get("origin") or version["node"]),
                        updated_at,
                    ),
                )
            self._raise_counter_if_needed(int(version["counter"]))
            return True

    def _raise_counter_if_needed(self, counter):
        row = self.conn.execute("SELECT value FROM meta WHERE name = 'counter'").fetchone()
        current = int(row["value"]) if row else 0
        if counter > current:
            self.conn.execute(
                "INSERT INTO meta(name, value) VALUES('counter', ?) "
                "ON CONFLICT(name) DO UPDATE SET value = excluded.value",
                (str(counter),),
            )

    def get(self, key):
        with self.lock:
            row = self.conn.execute("SELECT * FROM records WHERE key = ?", (key,)).fetchone()
            return self._row_to_record(row) if row else None

    def visible_keys(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT key FROM records WHERE deleted = 0 ORDER BY key"
            ).fetchall()
            return [row["key"] for row in rows]

    def all_records(self):
        with self.lock:
            rows = self.conn.execute("SELECT * FROM records ORDER BY key").fetchall()
            return [self._row_to_record(row) for row in rows]

    def ops_since(self, since):
        with self.lock:
            rows = self.conn.execute(
                "SELECT * FROM ops WHERE seq > ? ORDER BY seq", (int(since),)
            ).fetchall()
            return [self._op_to_record(row) for row in rows]

    def stats(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT COUNT(*) AS total, SUM(CASE WHEN deleted = 0 THEN 1 ELSE 0 END) AS visible FROM records"
            ).fetchone()
            log_row = self.conn.execute(
                "SELECT COUNT(*) AS log_size, COALESCE(MAX(seq), 0) AS max_seq FROM ops"
            ).fetchone()
            return {
                "records": int(rows["total"] or 0),
                "visibleKeys": int(rows["visible"] or 0),
                "logSize": int(log_row["log_size"] or 0),
                "maxSeq": int(log_row["max_seq"] or 0),
                "dbPath": self.db_path,
            }

    def _row_to_record(self, row):
        return {
            "key": row["key"],
            "value": row["value"],
            "deleted": bool(row["deleted"]),
            "version": {"counter": int(row["version_counter"]), "node": row["version_node"]},
            "origin": row["origin_node"],
            "timestamp": float(row["updated_at"]),
        }

    def _op_to_record(self, row):
        record = self._row_to_record(row)
        record["seq"] = int(row["seq"])
        return record
