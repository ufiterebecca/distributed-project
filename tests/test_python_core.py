import tempfile
import unittest

from kvstore.protocol import compare_versions, primary_for_key, replica_set_for_key
from kvstore.store import LocalStore


class ProtocolTest(unittest.TestCase):
    def test_partitioning_is_deterministic(self):
        nodes = ["A", "B", "C"]
        self.assertEqual(primary_for_key("alpha", nodes), primary_for_key("alpha", list(reversed(nodes))))
        self.assertEqual(replica_set_for_key("alpha", nodes, 3), ["B", "C", "A"])

    def test_version_comparison(self):
        self.assertGreater(compare_versions({"counter": 2, "node": "A"}, {"counter": 1, "node": "C"}), 0)
        self.assertGreater(compare_versions({"counter": 2, "node": "C"}, {"counter": 2, "node": "A"}), 0)
        self.assertEqual(compare_versions({"counter": 2, "node": "A"}, {"counter": 2, "node": "A"}), 0)


class StoreTest(unittest.TestCase):
    def test_store_persists_put_and_delete(self):
        with tempfile.TemporaryDirectory() as directory:
            store = LocalStore(directory, "A")
            put_record = store.local_put("alpha", "one")
            self.assertEqual(store.get("alpha")["value"], "one")
            store.local_delete("alpha")
            self.assertTrue(store.get("alpha")["deleted"])
            store.close()

            reopened = LocalStore(directory, "A")
            self.assertTrue(reopened.get("alpha")["deleted"])
            self.assertGreaterEqual(reopened.stats()["logSize"], 2)
            self.assertGreater(compare_versions(reopened.get("alpha")["version"], put_record["version"]), 0)
            reopened.close()

    def test_newer_incoming_record_wins(self):
        with tempfile.TemporaryDirectory() as directory:
            store = LocalStore(directory, "A")
            store.apply_record(
                {
                    "key": "alpha",
                    "value": "old",
                    "deleted": False,
                    "version": {"counter": 1, "node": "A"},
                    "origin": "A",
                    "timestamp": 1,
                }
            )
            applied = store.apply_record(
                {
                    "key": "alpha",
                    "value": "new",
                    "deleted": False,
                    "version": {"counter": 2, "node": "B"},
                    "origin": "B",
                    "timestamp": 2,
                }
            )
            stale = store.apply_record(
                {
                    "key": "alpha",
                    "value": "stale",
                    "deleted": False,
                    "version": {"counter": 1, "node": "C"},
                    "origin": "C",
                    "timestamp": 3,
                }
            )
            self.assertTrue(applied)
            self.assertFalse(stale)
            self.assertEqual(store.get("alpha")["value"], "new")
            store.close()


if __name__ == "__main__":
    unittest.main()
