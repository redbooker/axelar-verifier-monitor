import unittest
from unittest.mock import patch
import monitor as m


def snapshot(height, epoch, events, credits):
    return {
        "end": height,
        "chains": {
            "test": {
                "active": ["a"],
                "signers": ["a"],
                "recentv": {str(epoch): [events, {"a": credits}]},
                "recents": {str(epoch): [0, {}]},
            }
        },
    }


class MonitorTests(unittest.TestCase):
    def test_partial_epoch(self):
        self.assertEqual(
            m.combine([[5, {"a": 3}], [2, {"a": 2}]], [2, {"a": 1}]), [5, {"a": 4}]
        )

    def test_invalid_data(self):
        with self.assertRaises(ValueError):
            m.combine([[5, {"a": 3}]], [4, {}])

    def test_null_epoch(self):
        self.assertEqual(m.parse(None, 0, 0, 10), [0, {}])

    def test_exact_timestamp(self):
        with patch.object(m, "blocktime", lambda h: h * 2):
            self.assertEqual(m.boundary(10000, 3000), 1499)
            self.assertEqual(m.boundary(10000, 3000.2), 1500)

    def test_alert_delta(self):
        a, b = snapshot(1, 1, 3, 2), snapshot(2, 1, 5, 3)
        self.assertFalse(m.changes(None, a, "a"))
        self.assertEqual(len(m.changes(a, b, "a")), 1)
        self.assertFalse(m.changes(b, b, "a"))
        self.assertFalse(m.changes(a, b, "other"))

    def test_rollover(self):
        a, b = snapshot(1, 1, 3, 2), snapshot(2, 2, 1, 1)
        b["chains"]["test"]["recentv"]["1"] = [5, {"a": 3}]
        b["chains"]["test"]["recents"]["1"] = [0, {}]
        self.assertEqual(
            m.changes(a, b, "a"), ["test: 1 additional uncredited vote event(s)"]
        )

    def test_gap(self):
        self.assertIn(
            "gap", m.changes(snapshot(1, 1, 5, 1), snapshot(6, 7, 10, 0), "a")[0]
        )

    def test_pruned_window(self):
        def fake(h, contract, msg):
            if "rewards_pool" in msg:
                return {"current_epoch_num": "2", "epoch_duration": "10"}
            if h != 129:
                raise m.Pruned()
            e = msg["verifier_participation"]["epoch_num"]
            return dict(
                epoch={"epoch_num": e, "block_height_started": 100 + e * 10},
                params={"epoch_duration": 10},
                event_count=2,
                participation={"a": 1},
            )

        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as temp, patch.object(
            m, "CACHE", m.Path(temp)
        ), patch.object(m, "smart", fake):
            result = m.pool(("sui", "v", 129, {90: 105}))[2]
            self.assertEqual(result[90], [4, {"a": 2}, 110])

    def test_telegram_failure_redacts_token(self):
        with patch.dict(
            m.os.environ, TELEGRAM_BOT_TOKEN="dummy", TELEGRAM_CHAT_ID="test"
        ), patch.object(m.requests, "post", side_effect=RuntimeError("dummy")):
            with self.assertRaises(RuntimeError) as err:
                m.notify("test")
            self.assertNotIn("dummy", str(err.exception))


if __name__ == "__main__":
    unittest.main()
