"""collector.process_commands: who dispenses a feed command, and when it must not be dispensed.

The feeder and Supabase are stubbed; the claim/defer/expiry rules are the real code."""
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

for k, v in {"FEEDER_DEVICE_ID": "d", "FEEDER_LOCAL_KEY": "k", "FEEDER_IP": "0.0.0.0",
             "SUPABASE_URL": "http://sb.invalid"}.items():
    os.environ.setdefault(k, v)
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import ops_report  # noqa: E402

ops_report._off = True  # a test's failures are not the service's: nothing here goes to the live responder
import collector  # noqa: E402


def row(age_s, id="c1", portions=1):
    created = datetime.now(timezone.utc) - timedelta(seconds=age_s)
    return {"id": id, "action": "feed", "portions": portions, "created_at": created.isoformat()}


class ProcessCommands(unittest.TestCase):
    def setUp(self):
        self.mark_fails = 0
        self.mono = 10_000.0
        for name, value in (("_claims_seen", {}), ("_last_busy", float("-inf")), ("_free_since", float("-inf")),
                            ("_left_waiting", False)):
            p = mock.patch.object(collector, name, value)
            p.start()
            self.addCleanup(p.stop)
        p = mock.patch.object(collector.time, "monotonic", lambda: self.mono)
        p.start()
        self.addCleanup(p.stop)
        collector._unmarked.clear()
        self.addCleanup(collector._unmarked.clear)

    def mark(self, i, s, r=""):
        if self.mark_fails:
            self.mark_fails -= 1
            raise OSError("no route")
        self.marks.append((i, s))
        return True

    def run_with(self, rows, *, defer=0, claim=True, confirmed=True, raises=None):
        self.marks, self.reports = [], []
        self.feed = mock.Mock(return_value={"confirmed": confirmed, "portions": 1}, side_effect=raises)
        with mock.patch.object(collector, "FEED_DEFER_S", defer), \
             mock.patch.object(collector.fc, "fetch_pending_commands", return_value=rows), \
             mock.patch.object(collector.fc, "claim_command", return_value=claim), \
             mock.patch.object(collector.fc, "feed", self.feed), \
             mock.patch.object(collector.fc, "mark_command", self.mark), \
             mock.patch.object(collector.ops, "report", lambda m, **k: self.reports.append(str(m))):
            return collector.process_commands()

    def test_primary_feeds_at_once_and_reports_nothing(self):
        self.assertTrue(self.run_with([row(1)]))
        self.feed.assert_called_once_with(1)
        self.assertEqual(self.marks, [("c1", "done")])
        self.assertEqual(self.reports, [])

    def test_primary_reports_a_command_realtime_missed(self):
        self.assertTrue(self.run_with([row(collector.LATE_S + 10)]))
        self.feed.assert_called_once()
        self.assertTrue(any("realtime missed it" in r for r in self.reports))

    def test_fallback_leaves_a_young_command_for_the_pi(self):
        self.assertFalse(self.run_with([row(2)], defer=8))
        self.feed.assert_not_called()
        self.assertEqual(self.marks, [])

    def test_fallback_feeds_an_unclaimed_old_command_and_reports_the_pi_down(self):
        self.assertTrue(self.run_with([row(9)], defer=8))
        self.feed.assert_called_once()
        self.assertTrue(any("the Pi is not" in r for r in self.reports))

    def test_the_fallback_leaves_a_second_command_while_the_pi_is_still_feeding_the_first(self):
        for at in (0, 5, 40):                    # the Pi's feed of c1 takes 45 s; c2 was asked for during it
            self.mono = 10_000.0 + at
            self.assertFalse(self.run_with([{**row(10 + at), "claimed_by": "pi"}, row(6 + at, id="c2")], defer=5))
            self.assertEqual((self.feed.call_count, self.reports), (0, []))
            self.assertTrue(collector._left_waiting)
        self.mono += 6                           # c1 has ended; the Pi is coming round to c2
        self.assertFalse(self.run_with([row(52, id="c2")], defer=5))
        self.assertEqual(self.reports, [])
        self.mono += collector.BUSY_GRACE_S      # and never did
        self.assertTrue(self.run_with([row(67, id="c2")], defer=5))
        self.assertEqual(self.marks, [("c2", "done")])

    def test_a_pi_that_dies_mid_feed_still_has_its_next_command_taken(self):
        fed_at = None
        for at in range(0, 200, 5):
            self.mono = 10_000.0 + at
            if self.run_with([{**row(10 + at), "claimed_by": "pi"}, row(6 + at, id="c2")], defer=5):
                fed_at = at
                break
        self.assertEqual(self.marks, [("c2", "done")])
        self.assertLessEqual(fed_at, collector.BUSY_S + collector.BUSY_GRACE_S)
        self.assertTrue(any("the Pi is not" in r for r in self.reports))

    def test_a_command_the_primary_found_after_its_own_feed_is_not_late(self):
        collector._free_since = self.mono        # it went idle a moment ago: a feed just ended
        self.assertTrue(self.run_with([row(45)]))
        self.assertEqual(self.reports, [])

    def test_a_command_that_waited_behind_another_in_one_pass_is_not_late(self):
        def slow(_n):
            self.mono += 45
            return {"confirmed": True, "portions": 1}
        with mock.patch.object(collector, "_age_s", lambda c: 1 + self.mono - 10_000.0):
            self.run_with([row(1), row(1, id="c2")], raises=slow)
        self.assertEqual((self.marks, self.reports), ([("c1", "done"), ("c2", "done")], []))

    def test_lost_claim_never_feeds(self):
        self.assertFalse(self.run_with([row(9)], claim=False))
        self.feed.assert_not_called()
        self.assertEqual(self.marks, [])

    def test_expired_command_is_failed_not_dispensed(self):
        self.assertFalse(self.run_with([row(collector.MAX_AGE_S + 5)]))
        self.feed.assert_not_called()
        self.assertEqual(self.marks, [("c1", "failed")])
        self.assertEqual(len(self.reports), 1)

    def test_unconfirmed_feed_is_failed_and_reported(self):
        self.run_with([row(1)], confirmed=False)
        self.assertEqual(self.marks, [("c1", "failed")])
        self.assertEqual(len(self.reports), 1)

    def test_portions_are_clamped(self):
        self.run_with([row(1, portions=50)])
        self.feed.assert_called_once_with(12)


    def test_a_feed_whose_answer_could_not_be_written_is_never_called_failed_or_fed_again(self):
        self.mark_fails = 1
        self.assertTrue(self.run_with([row(1)]))
        self.assertEqual(self.marks, [])
        self.assertEqual(len(self.reports), 1)
        self.assertFalse(self.run_with([{**row(2), "claimed_by": "pi"}]))
        self.feed.assert_not_called()
        self.assertEqual(self.marks, [("c1", "done")])

    def test_a_claim_nobody_finished_is_closed_and_reported_never_dispensed(self):
        self.assertFalse(self.run_with([{**row(collector.ABANDONED_S + 5), "claimed_by": "pi"}], defer=5))
        self.feed.assert_not_called()
        self.assertEqual(self.marks, [("c1", "failed")])
        self.assertTrue(any("never finished" in r for r in self.reports))

    def test_a_claim_still_in_progress_is_left_alone(self):
        self.assertFalse(self.run_with([{**row(60), "claimed_by": "pi"}], defer=5))
        self.feed.assert_not_called()
        self.assertEqual((self.marks, self.reports), ([], []))

    def test_an_unreachable_feeder_fails_the_command_as_not_dispensed(self):
        self.assertFalse(self.run_with([row(1)], raises=collector.fc.NotSent("no answer")))
        self.assertEqual(self.marks, [("c1", "failed")])
        self.assertTrue(any("not dispensed" in r for r in self.reports))


T0 = datetime(2026, 11, 3, 8, 0, tzinfo=timezone.utc)
SCHEDULE = [{"hour": h, "minute": 0, "mask": 0x7F, "enabled": True} for h in (0, 4, 8, 12, 16, 20)]


class UpkeepRules(unittest.TestCase):
    """Who mirrors, records feeds and judges slots: the primary always, the fallback only while the
    primary's mirror stands still."""

    def setUp(self):
        self.now, self.mono = [T0], [10_000.0]
        self.reports, self.recorded, self.mirrored = [], [], []
        self.stamp = T0.isoformat()        # device_status.updated_at
        self.snap = {"online": True, "schedule": SCHEDULE, "feeds": [{"kind": "scheduled", "portions": 1, "fed_at": 1}]}

        now = self.now

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now[0] if tz else now[0].replace(tzinfo=None)

        def mirror(_snap):
            self.stamp = self.now[0].isoformat()
            self.mirrored.append(self.stamp)
            return self.stamp

        for p in (mock.patch.object(collector, "datetime", Clock),
                  mock.patch.object(collector.time, "monotonic", lambda: self.mono[0]),
                  mock.patch.object(collector.fc, "mirrored_at", lambda: self.stamp),
                  mock.patch.object(collector.fc, "snapshot", lambda: self.snap),
                  mock.patch.object(collector.fc, "mirror_to_supabase", mirror),
                  mock.patch.object(collector, "record", self.recorded.append),
                  mock.patch.object(collector, "_last_scheduled", 0),
                  mock.patch.object(collector.ops, "report", lambda m, **k: self.reports.append(str(m)))):
            p.start()
            self.addCleanup(p.stop)

    def later(self, seconds):
        self.now[0] += timedelta(seconds=seconds)
        self.mono[0] += seconds

    def fallback(self):
        p = mock.patch.object(collector, "FEED_DEFER_S", 5)
        p.start()
        self.addCleanup(p.stop)
        return collector.Upkeep()

    def fed_through(self, hour):
        collector._last_scheduled = datetime(2026, 11, 3, hour, 0, 30).timestamp()

    def test_fallback_does_nothing_while_the_primary_mirrors(self):
        up = self.fallback()
        for _ in range(5):
            self.stamp = self.now[0].isoformat()
            up.run(False)
            self.later(130)
        self.assertEqual((self.mirrored, self.recorded, self.reports), ([], [], []))

    def test_fallback_stands_in_when_the_mirror_stops_and_reports_it_once(self):
        up = self.fallback()
        self.fed_through(8)
        self.later(collector.TAKEOVER_S + 1)
        for _ in range(6):
            up.run(False)
            self.later(130)
        self.assertEqual((len(self.mirrored), len(self.recorded)), (6, 6))
        self.assertEqual(len(self.reports), 1)

    def test_fallback_judges_missed_slots_while_standing_in(self):
        up = self.fallback()
        self.fed_through(8)
        self.later(4 * 3600 + collector.MISSED_GRACE_S + 60)   # past 12:00, nothing logged since 08:00
        up.run(False)
        self.assertTrue(any("12:00 not logged" in r for r in self.reports))

    def test_fallback_stands_down_when_the_primary_writes_again(self):
        up = self.fallback()
        self.fed_through(8)
        self.later(collector.TAKEOVER_S + 1)
        up.run(False)
        self.later(130)
        self.stamp = (self.now[0] - timedelta(seconds=3)).isoformat()
        up.run(False)
        self.later(130)
        self.stamp = self.now[0].isoformat()
        up.run(False)
        self.assertEqual(len(self.mirrored), 1)

    def test_one_feed_by_the_fallback_is_not_a_takeover(self):
        up = self.fallback()
        up.run(True)
        self.assertEqual(len(self.recorded), 1)
        self.later(130)
        up.run(False)
        self.assertEqual((len(self.mirrored), self.reports), (1, []))

    def test_fallback_away_from_home_never_writes_the_feeder_offline(self):
        up = self.fallback()
        self.snap = {"online": False}
        self.later(collector.TAKEOVER_S + 1)
        up.run(False)
        self.assertEqual((self.mirrored, self.recorded), ([], []))
        self.assertEqual(len(self.reports), 1)

    def test_primary_mirrors_an_offline_feeder(self):
        self.snap = {"online": False}
        collector.Upkeep().run(False)
        self.assertEqual(len(self.mirrored), 1)

    def test_a_restart_inside_a_slots_grace_still_judges_it(self):
        self.later(300)                       # 08:05, and the 08:00 feed never happened
        self.fed_through(4)
        up = collector.Upkeep()
        up.run(False)
        self.assertEqual(self.reports, [])
        self.later(collector.MISSED_GRACE_S)
        up.run(False)
        self.assertTrue(any("08:00 not logged" in r for r in self.reports))

    def started_after_an_outage(self, last_fed_hour):
        """A collector starting at 14:00 when nothing has mirrored since 08:00."""
        self.now[0] = datetime(2026, 11, 3, 8, 0).astimezone()
        self.stamp = self.now[0].isoformat()
        self.fed_through(last_fed_hour)
        self.later(6 * 3600)
        up = collector.Upkeep()
        up.run(False)
        return up

    def test_a_slot_missed_while_no_collector_ran_is_reported_at_the_next_start(self):
        self.started_after_an_outage(8)
        self.assertTrue(any("12:00 not logged" in r for r in self.reports))

    def test_a_slot_fed_while_no_collector_ran_reports_nothing(self):
        self.started_after_an_outage(12)
        self.assertEqual(self.reports, [])

    def test_a_start_that_cannot_read_the_last_mirror_still_mirrors(self):
        with mock.patch.object(collector.fc, "mirrored_at", mock.Mock(side_effect=OSError("no route"))), \
             mock.patch.object(collector.ops, "occurrence", mock.Mock()):
            up = self.started_after_an_outage(12)
        self.assertEqual(len(self.mirrored), 1)
        self.assertFalse(up.looked_back)

    def test_a_read_without_the_schedule_keeps_the_last_one(self):
        self.fed_through(8)
        up = collector.Upkeep()
        up.run(False)
        self.snap = {**self.snap, "schedule": None}
        self.later(4 * 3600 + collector.MISSED_GRACE_S + 60)
        up.run(False)
        self.assertTrue(any("12:00 not logged" in r for r in self.reports))

    def test_a_hopper_that_is_not_full_is_reported_once_until_it_is_refilled(self):
        self.fed_through(8)
        up = collector.Upkeep()
        counts = []
        for level in ("full", "low", "low", "unknown", None, "low", "full", "low"):
            self.snap = {**self.snap, "food_level": level}
            up.run(False)
            self.later(collector.MIRROR_EVERY_S + 1)
            counts.append(len(self.reports))
        self.assertEqual(counts, [0, 1, 1, 1, 1, 1, 1, 2])

    def test_a_schedule_with_nothing_enabled_is_reported_once(self):
        self.snap["schedule"] = [{**SCHEDULE[0], "enabled": False}]
        up = collector.Upkeep()
        for _ in range(3):
            up.run(False)
            self.later(130)
        self.assertEqual(len(self.reports), 1)
        self.assertIn("no enabled feeding schedule", self.reports[0])


class LinkFailures(unittest.TestCase):
    """A link failure (DNS, refused, reset, 5xx: every Mac wake starts with some) is reported only once it
    has lasted LINK_RAISE_S, once per streak; anything else is reported at once; ok() ends a streak."""

    def setUp(self):
        self.reports, self.now = [], [1000.0]
        for p in (mock.patch.object(collector.ops, "report", lambda m, **k: self.reports.append(str(m))),
                  mock.patch.object(collector.time, "monotonic", lambda: self.now[0])):
            p.start()
            self.addCleanup(p.stop)

    def gai(self):
        import socket, urllib.error
        return urllib.error.URLError(socket.gaierror(8, "nodename nor servname provided"))

    def test_link_failure_reports_once_after_the_streak_is_long(self):
        s = collector.LinkStreak("loop")
        s.fail(self.gai())
        self.now[0] += 299
        s.fail(self.gai())
        self.assertEqual(self.reports, [])
        self.now[0] += 2
        s.fail(self.gai())
        self.now[0] += 60
        s.fail(self.gai())
        self.assertEqual(len(self.reports), 1)

    def test_ok_ends_the_streak(self):
        s = collector.LinkStreak("loop")
        s.fail(self.gai())
        self.now[0] += 200
        s.ok()
        self.now[0] += 200
        s.fail(self.gai())
        self.assertEqual(self.reports, [])

    def test_other_failures_report_at_once(self):
        import io, urllib.error
        s = collector.LinkStreak("loop")
        s.fail(ValueError("bad row"))
        s.fail(urllib.error.HTTPError("u", 401, "Unauthorized", {}, io.BytesIO()))
        self.assertEqual(len(self.reports), 2)
        s.fail(urllib.error.HTTPError("u", 502, "Bad Gateway", {}, io.BytesIO()))
        self.assertEqual(len(self.reports), 2)

    def test_realtime_retry_and_give_up_records_are_warnings(self):
        import logging
        for msg, level in [("Connection attempt failed: x", logging.WARNING),
                           ("Connection failed permanently after 5 attempts. Error: x", logging.WARNING),
                           ("something else", logging.ERROR)]:
            r = logging.LogRecord("realtime._async.client", logging.ERROR, "", 0, msg, None, None)
            collector._demote_connect_retry(r)
            self.assertEqual(r.levelno, level, msg)


class SocketDead(unittest.TestCase):
    """The realtime watchdog's view of a client that may have lost its websocket silently."""

    def client(self, ws=True, close_code=None, listen_done=False):
        conn = mock.Mock(close_code=close_code) if ws else None
        return mock.Mock(_ws_connection=conn, _listen_task=mock.Mock(done=lambda: listen_done))

    def test_open_socket_is_alive(self):
        self.assertFalse(collector.socket_dead(self.client()))

    def test_closed_socket_still_set_is_dead(self):
        self.assertTrue(collector.socket_dead(self.client(close_code=1000)))

    def test_listen_task_ended_is_dead(self):
        self.assertTrue(collector.socket_dead(self.client(listen_done=True)))

    def test_no_socket_is_dead(self):
        self.assertTrue(collector.socket_dead(self.client(ws=False)))


class RefreshToken(unittest.TestCase):
    """A rejoin after the first token expires must carry the current token, not the one subscribed with."""

    def test_rejoin_payload_carries_the_new_token(self):
        import asyncio
        from realtime import AsyncRealtimeClient

        async def go():
            sock = AsyncRealtimeClient("ws://sb.invalid/realtime/v1", "pk", auto_reconnect=False)
            sock.access_token = "old"
            ch = sock.channel("feeder-collector")
            ch.on_postgres_changes("INSERT", callback=lambda _p: None, schema="public", table="feeder_commands")
            sent = []

            async def send(msg):
                sent.append(msg)
            sock.send = send
            sock._ws_connection = object()
            await ch.subscribe()
            self.assertEqual(ch.join_push.payload["access_token"], "old")
            await collector.refresh_token(sock, ch, "new")
            self.assertEqual(sock.access_token, "new")
            sent.clear()
            await ch._rejoin()
            joins = [m for m in sent if str(getattr(m, "event", "")).endswith("join")]
            self.assertTrue(joins)
            self.assertEqual(joins[-1].payload["access_token"], "new")

        asyncio.run(go())


if __name__ == "__main__":
    unittest.main()
