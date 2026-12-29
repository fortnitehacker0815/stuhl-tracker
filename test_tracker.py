import unittest
from unittest import mock
import json, tempfile, tracker
from pathlib import Path

CFG = {**tracker.DEFAULTS, "ntfy_topic": "test"}

def shop(qty): return {"store:1": {"kind": "store", "name": "Berlin", "address": "A", "km": 1, "qty": qty}}
def online(qty, kind="online", nxt="2027-01-11"):
    return {"online:X": {"kind": kind, "name": "Online", "qty": qty, "next_date": nxt}}

class T(unittest.TestCase):
    def setUp(self): self.t = tracker.Tracker(CFG, ":memory:")
    def pushes(self): return [json.loads(r[0]) for r in self.t.db.execute("SELECT payload FROM outbox")]
    def types(self): return [r[0] for r in self.t.db.execute("SELECT type FROM events ORDER BY id")]

    def test_restock_alerts_once(self):
        for q in (0, 3, 3, 2): self.t.apply("DE", shop(q))
        self.assertEqual(len(self.pushes()), 1)
        self.assertEqual(self.pushes()[0]["priority"], 5)
        self.assertTrue(self.pushes()[0]["title"].startswith("❗❗❗"))
        self.assertEqual(self.types(), ["info", "available", "change"])

    def test_single_dropout_is_ignored_but_real_soldout_rearms(self):
        for q in (2, 0, 2): self.t.apply("DE", shop(q))
        self.assertEqual((len(self.pushes()), self.types()), (1, ["info"]))
        for q in (0, 0, 1): self.t.apply("DE", shop(q))
        self.assertEqual((len(self.pushes()), self.types()), (2, ["info", "soldout", "available"]))

    def test_online_threshold_and_other_region(self):
        for q in (-70, 1): self.t.apply("online", online(q))
        self.assertEqual(self.pushes(), [])
        self.t.apply("online", online(2))
        self.assertEqual(len(self.pushes()), 1)
        t2 = self.t = tracker.Tracker(CFG, ":memory:")
        for q in (0, 785): t2.apply("online", online(q, "online_other"))
        self.assertEqual(self.pushes(), [])

    def test_delivery_date_logged(self):
        self.t.apply("online", online(-70)); self.t.apply("online", online(-70, nxt="2027-01-08"))
        self.assertEqual(self.types(), ["info", "change"])

    def test_failed_push_is_kept(self):
        self.t.apply("DE", shop(1))
        with mock.patch("urllib.request.urlopen", side_effect=OSError): self.assertFalse(self.t.flush())
        self.assertEqual(len(self.pushes()), 1)
        with mock.patch("urllib.request.urlopen"): self.assertTrue(self.t.flush())
        self.assertEqual(self.pushes(), [])

    def test_outage_alert_once_and_recovery(self):
        with mock.patch("time.time") as now:
            for i in range(8): now.return_value = 1000 + i * 600; self.t.result("DE", "HTTP 403")
            self.assertEqual(len(self.pushes()), 1)
            self.t.result("DE")
        self.assertEqual(len(self.pushes()), 2)

    def test_export_restore_roundtrip_without_topic(self):
        self.t.cfg = {**CFG, "ntfy_topic": "GEHEIM"}
        self.t.apply("DE", shop(2))
        with tempfile.TemporaryDirectory() as d:
            self.t.export(d)
            self.assertNotIn("GEHEIM", "".join(p.read_text() for p in Path(d).iterdir()))
            t2 = tracker.Tracker(CFG, ":memory:"); t2.restore(d)
        self.t = t2
        self.assertEqual((len(self.pushes()), self.types()), (1, ["info"]))
        t2.apply("DE", shop(2))
        self.assertEqual(len(self.pushes()), 1)
        with mock.patch("urllib.request.urlopen") as u: t2.flush()
        self.assertEqual(json.loads(u.call_args[0][0].data)["topic"], "test")

    def test_empty_response_is_error(self):
        with mock.patch("tracker.get_json", return_value={}), self.assertRaises(ValueError):
            tracker.fetch_stores(CFG, "DE", {"1": {}})

unittest.main()
