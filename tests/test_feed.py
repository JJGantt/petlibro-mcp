"""feeder_core.feed: what counts as fed, and that one request is one feed command.

The feeder is a stand-in with its own clock; the rules are the real code."""
import json
import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

for k, v in {"FEEDER_DEVICE_ID": "d", "FEEDER_LOCAL_KEY": "k", "FEEDER_IP": "0.0.0.0",
             "SUPABASE_URL": "http://sb.invalid"}.items():
    os.environ.setdefault(k, v)
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import feeder_core as fc  # noqa: E402

OLD = 1_794_000_000


class Feeder:
    """`logs_at`: seconds after the command when the log shows it (None: never). `motor`: whether the
    motor is seen running. `reads`: False to answer no status at all."""

    def __init__(self, logs_at=25, motor=True, given=1, reads=True, before=True, other_ends=None):
        self.other_ends = other_ends      # another feed is running until then, logged a second after it
        self.t, self.logs_at, self.motor, self.given = 0.0, logs_at, motor, given
        self.reads, self.before = reads, before
        self.sent, self.sent_at, self.limit, self.limit_at_send = [], None, 1, None

    def set_socketPersistent(self, _v): pass
    def close(self): pass

    def set_socketRetryLimit(self, n):
        self.limit = n

    def status(self):
        if not self.reads:
            return {"Error": "Network Error: Device Unreachable", "Err": "905"}
        dps = {"241": "full"}
        if self.before:
            dps[fc.DP_LAST_FEED] = json.dumps({"value": 1, "time": OLD})
        if self.other_ends is not None:
            if self.t < self.other_ends:
                dps[fc.DP_MOTOR] = "feeding"
            elif self.t >= self.other_ends + 1:
                dps[fc.DP_LAST_FEED] = json.dumps({"value": 1, "time": OLD + 100})
        if self.sent_at is not None:
            if self.motor:
                dps[fc.DP_MOTOR] = "feeding"
            if self.logs_at is not None and self.t - self.sent_at >= self.logs_at:
                dps[fc.DP_LAST_FEED] = json.dumps({"value": self.given, "time": OLD + 500})
        return {"dps": dps}

    def set_value(self, dp, n):
        self.sent.append((dp, n))
        self.sent_at, self.limit_at_send = self.t, self.limit
        return None


class Feed(unittest.TestCase):
    def feed(self, f, portions=1):
        def sleep(s):
            f.t += s
        with mock.patch.object(fc, "device", lambda: f), mock.patch.object(fc, "rediscover", lambda: None), \
             mock.patch.object(fc.time, "sleep", sleep), mock.patch.object(fc.time, "monotonic", lambda: f.t):
            return fc.feed(portions)

    def test_confirmed_by_the_feeders_own_log(self):
        res = self.feed(Feeder())
        self.assertTrue(res["confirmed"])
        self.assertEqual(res["fed_at"], OLD + 500)

    def test_sent_once_with_no_resend_allowed(self):
        f = Feeder()
        self.feed(f)
        self.assertEqual(f.sent, [(fc.DP_FEED, 1)])
        self.assertEqual(f.limit_at_send, 0)

    def test_no_baseline_means_no_feed_is_sent(self):
        for f in (Feeder(reads=False), Feeder(before=False)):
            with self.assertRaises(fc.NotSent):
                self.feed(f)
            self.assertEqual(f.sent, [])

    def test_motor_running_without_a_log_entry_is_not_fed(self):
        f = Feeder(logs_at=None)
        res = self.feed(f)
        self.assertFalse(res["confirmed"])
        self.assertTrue(res["started"])
        self.assertLess(f.t, 60)      # inside the 75 s the callers wait

    def test_a_feed_already_running_is_waited_out_and_never_passes_for_this_one(self):
        f = Feeder(other_ends=20)
        self.assertEqual(self.feed(f)["fed_at"], OLD + 500)
        self.assertGreater(f.sent_at, 21)
        f = Feeder(other_ends=20, logs_at=None, motor=False)
        self.assertFalse(self.feed(f)["confirmed"])

    def test_a_motor_that_never_rests_gets_no_feed(self):
        f = Feeder(other_ends=10_000)
        with self.assertRaises(fc.NotSent):
            self.feed(f)
        self.assertEqual(f.sent, [])

    def test_waiting_for_another_feed_still_answers_inside_the_callers_wait(self):
        f = Feeder(other_ends=29, logs_at=None)
        self.assertFalse(self.feed(f)["confirmed"])
        self.assertLess(f.t, 75)

    def test_a_slow_cycle_seen_running_is_waited_for(self):
        self.assertTrue(self.feed(Feeder(logs_at=45))["confirmed"])

    def test_no_sign_of_it_is_not_fed(self):
        res = self.feed(Feeder(logs_at=None, motor=False))
        self.assertEqual((res["confirmed"], res["started"]), (False, False))

    def test_a_logged_feed_of_nothing_is_not_fed(self):
        self.assertFalse(self.feed(Feeder(given=0))["confirmed"])

    def test_reports_the_portions_the_feeder_logged(self):
        self.assertEqual(self.feed(Feeder(given=2), portions=3)["portions"], 2)


class SocketResend(unittest.TestCase):
    """The library half of "sent once": with the limit feed() sets, a send whose answer never comes is
    written to the socket one time."""

    def sends(self, limit):
        import socket
        import tinytuya
        d = tinytuya.Device("d" * 20, "127.0.0.1", "k" * 16, version=3.3)
        d.set_socketPersistent(True)
        d.set_socketRetryLimit(limit)
        sock = mock.Mock()

        def connect(_renew=False):
            d.socket = sock
            return True
        with mock.patch.object(d, "_get_socket", connect), \
             mock.patch.object(d, "_receive", side_effect=socket.timeout()):
            d.set_value(int(fc.DP_FEED), 1)
        return sock.sendall.call_count

    def test_limit_zero_writes_the_command_once(self):
        self.assertEqual(self.sends(0), 1)
        self.assertGreater(self.sends(1), 1)   # what the default would do


class PersistIp(unittest.TestCase):
    def test_only_the_address_line_changes_and_the_file_stays_private(self):
        with tempfile.TemporaryDirectory() as d:
            env = Path(d) / ".env-petlibro"
            env.write_text("FEEDER_LOCAL_KEY=abc\nFEEDER_IP=10.0.0.1\nX=1\n")
            env.chmod(0o600)
            with mock.patch.object(fc, "_ENV_PATH", env):
                fc._persist_ip("10.0.0.2")
            self.assertEqual(env.read_text(), "FEEDER_LOCAL_KEY=abc\nFEEDER_IP=10.0.0.2\nX=1\n")
            self.assertEqual(stat.S_IMODE(env.stat().st_mode), 0o600)
            self.assertEqual(os.listdir(d), [".env-petlibro"])

    def test_a_failure_to_save_is_reported(self):
        with mock.patch.object(fc, "_ENV_PATH", Path("/nonexistent/.env-petlibro")), \
             self.assertLogs("petlibro", "ERROR"):
            fc._persist_ip("10.0.0.2")


if __name__ == "__main__":
    unittest.main()
