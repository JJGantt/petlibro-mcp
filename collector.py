#!/usr/bin/env python3
"""PetLibro feeder collector — runs always-on on the Pi, and on the Mac as its fallback.

Two jobs in one loop:
  1. Execute pending feed commands from Supabase `feeder_commands` (the web "Feed Now" relay — the
     Fly hub can't reach the LAN-only feeder, so it enqueues a row and we dispense here). A realtime
     INSERT subscription wakes the loop the moment a command lands, so a tap feeds instantly; the
     poll is only a missed-event backstop. (The old 5s poll was ~17k Supabase reads/day of empty
     [] — a real chunk of the free-plan egress quota — for worse latency than realtime gives.)
  2. Mirror feeder state into `device_status` (device='cat-feeder') so the hub tile stays current.
     Done on startup, after any feed, and every MIRROR_EVERY_S.
  3. Record every feed, scheduled and manual, into `feeder_feeds`. The feeder keeps only its latest
     feed of each kind, so a listener thread holds a LAN connection open and the feeder pushes each
     new log value as it is written; the mirror's read offers the same values again as the backstop
     (the table dedupes on kind+fed_at). A scheduled slot that passes with no scheduled feed logged
     within MISSED_GRACE_S is reported.

The Pi is the primary. The Mac runs the same script with FEED_DEFER_S set: it leaves a command alone
until it is that old, so while the Pi is up the Pi has always claimed it first. A command the Mac does
claim means the Pi is not answering, which it reports as an error. The Pi is also the one writer of the
routine mirror; when that mirror has not moved for TAKEOVER_S the fallback stands in for jobs 2 and 3
until the Pi writes it again (Upkeep), since a feed nobody records is gone at the next one.
"""

import asyncio
import json
import logging
import os
import socket
import threading
import time
import urllib.error
from datetime import datetime, timedelta, timezone

import feeder_core as fc
import sbauth
import ops_report as ops

POLL_BACKSTOP_S = 60   # realtime subscribed — poll is just a missed-event safety net
POLL_DEGRADED_S = 5    # realtime down — polling is the pickup path, keep the old prompt cadence
RT_UNJOINED_GRACE_S = 30  # a rejoin takes about a second; longer than this, the channel is dead
MIRROR_EVERY_S = 120   # routine state mirror period
# A command this old is not dispensed: a feed asked for while every collector was down must not land
# hours later on top of the next one.
MAX_AGE_S = 600
# The primary hears a command over realtime within a second or two. One it first sees this late was
# found by the backstop poll, which means the subscription missed it: reported, since a deaf channel
# looks healthy otherwise.
LATE_S = 20
# A feed holds the primary for up to a minute, and a command asked for meanwhile is the primary's next. So the
# fallback leaves every command alone while another collector's claim is open, for BUSY_S from first seeing
# that claim (longer, and whoever holds it has died), and for BUSY_GRACE_S after, while the primary comes round.
BUSY_S = 60
BUSY_GRACE_S = 15
# Every Mac wake starts with a few seconds of failed lookups and connects, and the loop retries on its
# own, so a link failure (DNS, refused, reset, timeout, 5xx) is a warning until it has lasted this long
# straight; then it is reported once for the streak. Anything else is reported at once.
LINK_RAISE_S = 300

# The feed listener's connection: the feeder drops an idle local socket, so it is kept open with a
# heartbeat; a dropped one is reopened with backoff up to LISTEN_BACKOFF_MAX_S.
LISTEN_HEARTBEAT_S = 20
LISTEN_BACKOFF_MAX_S = 300
# A scheduled slot with no scheduled feed logged this long after it is reported as missed. A cycle
# takes ~25s and dp 237 is stamped about 10s after the slot.
MISSED_GRACE_S = 600

# The fallback stands in for the primary's upkeep once the mirror is this old (five missed writes).
TAKEOVER_S = 600
# A row claimed this long after it was written and still pending was dropped by a collector that died: no
# claim is taken past MAX_AGE_S, and a feed takes about a minute.
ABANDONED_S = MAX_AGE_S + 180

MACHINE = os.environ.get("COLLECTOR_MACHINE", "pi")
FEED_DEFER_S = float(os.environ.get("FEED_DEFER_S", "0"))   # >0 makes this the fallback
CLAIMANT = f"{MACHINE}:{socket.gethostname()}"

_wake = threading.Event()
_rt_healthy = False
_last_scheduled = 0       # epoch of the latest scheduled feed seen, from the listener or the mirror read
_record_streak = None     # LinkStreak for feeder_feeds writes, made in main()


def is_link_failure(e: BaseException) -> bool:
    if isinstance(e, urllib.error.HTTPError):
        return e.code >= 500
    return isinstance(e, OSError)   # URLError, socket.gaierror, ConnectionError, TimeoutError


class LinkStreak:
    """Each link failure is an occurrence; a run of them is reported once as an error, after
    LINK_RAISE_S; other failures at once. ok() ends a run."""

    def __init__(self, label: str):
        self.label, self.since, self.raised = label, 0.0, False

    def ok(self) -> None:
        self.since, self.raised = 0.0, False

    def fail(self, e: BaseException) -> None:
        if not is_link_failure(e):
            print(f"[collector] {self.label} error: {e}", flush=True)
            ops.report(e)
            return
        now = time.monotonic()
        self.since = self.since or now
        if not self.raised and now - self.since >= LINK_RAISE_S:
            self.raised = True
            ops.report(f"{self.label} failing for {int(now - self.since)}s: {e}")
        else:
            print(f"[collector] {self.label} failed (will retry): {e}", flush=True)
            ops.occurrence(f"{self.label} failed (will retry): {e}")


def socket_dead(sock) -> bool:
    """True when the client's websocket is gone though `is_connected` still says yes. realtime-py 2.31
    ends `_listen` without a word on a clean close (ConnectionClosedOK) and its heartbeat swallows the
    same exception, leaving `_ws_connection` set and the channel `joined` on a socket that is closed."""
    ws = getattr(sock, "_ws_connection", None)
    listen = getattr(sock, "_listen_task", None)
    return (ws is None or getattr(ws, "close_code", None) is not None
            or (listen is not None and listen.done()))


async def refresh_token(sock, ch, tok: str) -> None:
    """Hand the realtime client a new access token. realtime-py 2.31's set_auth sends it to joined
    channels, but the channel's join payload keeps the token it subscribed with, and every rejoin
    (after any socket drop) resends that payload: once the first token has expired the rejoin is
    refused (InvalidJWTToken) and the channel sits in JOINING until the unjoined watch rebuilds it."""
    await sock.set_auth(tok)
    payload = getattr(getattr(ch, "join_push", None), "payload", None)
    if isinstance(payload, dict) and "access_token" in payload:
        payload["access_token"] = tok


def _rt_thread() -> None:
    """Realtime waker: set _wake on any feeder_commands INSERT. Reconnects forever; never raises out.
    While unhealthy (lib missing, disconnected, not yet subscribed) the main loop polls at the old
    prompt cadence, so realtime being down never delays a feed beyond the pre-realtime behavior."""
    global _rt_healthy
    try:
        from realtime import AsyncRealtimeClient
    except Exception as e:  # noqa: BLE001 — missing lib must not break feeding; just poll
        print(f"[collector] realtime unavailable ({e}); polling every {POLL_DEGRADED_S}s", flush=True)
        ops.report(f"realtime library unavailable, polling every {POLL_DEGRADED_S}s instead: {e}")
        return

    streak = LinkStreak("realtime connect")

    def _on_sub(state, err=None) -> None:
        global _rt_healthy
        _rt_healthy = "SUBSCRIBED" in str(state).upper()
        if _rt_healthy:
            streak.ok()
        print(f"[collector] realtime subscription: {state}{(' err=' + str(err)) if err else ''}", flush=True)

    async def _serve() -> None:
        global _rt_healthy
        while True:
            sock = None
            try:
                # The service login's token rides on the socket and is replaced before it expires
                # (sbauth.token() signs in again near the end), or Realtime closes the channel.
                sock = AsyncRealtimeClient(f"{fc.SUPABASE_URL}/realtime/v1", sbauth.publishable(),
                                           auto_reconnect=True)
                tok = await asyncio.to_thread(sbauth.token)
                await sock.set_auth(tok)
                await sock.connect()
                ch = sock.channel("feeder-collector")
                ch.on_postgres_changes("INSERT", callback=lambda _p: _wake.set(),
                                       schema="public", table="feeder_commands")
                await ch.subscribe(_on_sub)
                # A connected socket is not a subscribed one. realtime-py's auto-reconnect rejoins only
                # channels that were JOINED when the socket dropped, and with none it crashes in
                # asyncio.wait([]), leaving a live socket carrying no subscription. So the channel's own
                # state is watched too, and a channel left unjoined past the grace gets a fresh client.
                unjoined_since = None
                while sock.is_connected:
                    if socket_dead(sock):
                        msg = "realtime socket closed under a joined channel; rebuilding the client"
                        print(f"[collector] {msg}", flush=True)
                        ops.occurrence(msg)
                        break
                    fresh = await asyncio.to_thread(sbauth.token)
                    if fresh != tok:
                        tok = fresh
                        await refresh_token(sock, ch, tok)
                    if ch.is_joined:
                        unjoined_since = None
                    elif unjoined_since is None:
                        unjoined_since = time.monotonic()
                    elif time.monotonic() - unjoined_since > RT_UNJOINED_GRACE_S:
                        ops.report(f"realtime channel unjoined for {RT_UNJOINED_GRACE_S}s on a connected "
                                   f"socket (state {ch.state}); rebuilding the client")
                        break
                    await asyncio.sleep(1.0)
            except Exception as e:  # noqa: BLE001 — poll fallback is active meanwhile; retried in 5s
                streak.fail(e)
            _rt_healthy = False
            try:
                if sock:
                    await sock.close()
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(5.0)

    asyncio.run(_serve())


def record(feeds: list) -> None:
    """Offer feed log values to feeder_feeds. Duplicates are skipped by the table, and a failed write is
    retried for free by the next offer of the same value (the feeder keeps it until the next feed)."""
    global _last_scheduled
    for f in feeds:
        if f["kind"] == "scheduled":
            _last_scheduled = max(_last_scheduled, f["fed_at"])
    try:
        for r in fc.record_feeds(feeds, CLAIMANT):
            print(f"[collector] recorded {r['kind']} feed of {r['portions']} at {r['fed_at']}", flush=True)
        if _record_streak:
            _record_streak.ok()
    except Exception as e:  # noqa: BLE001 — the next offer retries it
        if _record_streak:
            _record_streak.fail(e)


def _feed_listener() -> None:
    """Hold a LAN connection to the feeder and record each feed log value it pushes. Never raises out."""
    streak = LinkStreak("feeder listener")
    backoff = 5
    while True:
        d = None
        try:
            d = fc.device()
            d.set_socketPersistent(True)
            d.set_socketTimeout(LISTEN_HEARTBEAT_S)
            first = d.status() or {}
            if not first.get("dps"):
                raise ConnectionError(f"feeder status failed: {str(first)[:200]}")
            streak.ok()
            backoff = 5
            record(fc.feeds_in(first["dps"]))
            last_hb = time.monotonic()
            while True:
                msg = d.receive()
                if isinstance(msg, dict) and msg.get("Err"):
                    raise ConnectionError(f"feeder connection dropped: {str(msg)[:200]}")
                if isinstance(msg, dict) and msg.get("dps"):
                    record(fc.feeds_in(msg["dps"]))
                if time.monotonic() - last_hb >= LISTEN_HEARTBEAT_S:
                    d.heartbeat(nowait=True)
                    last_hb = time.monotonic()
        except Exception as e:  # noqa: BLE001 — reconnect below; the mirror read backstops meanwhile
            streak.fail(e)
        finally:
            try:
                if d:
                    d.close()
            except Exception:  # noqa: BLE001
                pass
        time.sleep(backoff)
        backoff = min(backoff * 2, LISTEN_BACKOFF_MAX_S)


def missed_slot(schedule: list, last_scheduled: float, since: datetime, now: datetime) -> datetime | None:
    """The latest enabled schedule slot that is more than MISSED_GRACE_S past, no earlier than `since`,
    with no scheduled feed logged at or after it — or None. Times are local wall clock, as the feeder
    keeps them; `since` and `now` are naive local datetimes."""
    latest = None
    for e in schedule:
        if not e.get("enabled"):
            continue
        for back in range(2):   # today's slot, or yesterday's for a slot later in the day than now
            slot = (now - timedelta(days=back)).replace(hour=e["hour"], minute=e["minute"], second=0,
                                                        microsecond=0)
            if not (e.get("mask", 0x7F) >> slot.weekday() & 1):
                continue
            if (now - slot).total_seconds() > MISSED_GRACE_S and slot >= since:
                latest = max(latest, slot) if latest else slot
                break
    if latest is None:
        return None
    return None if last_scheduled >= latest.timestamp() - 60 else latest


def _age_s(c: dict) -> float:
    created = datetime.fromisoformat(str(c["created_at"]).replace("Z", "+00:00"))
    return (datetime.now(timezone.utc) - created).total_seconds()


_claims_seen: dict = {}            # the fallback: other collectors' open claims -> monotonic time first seen
_last_busy = float("-inf")         # the fallback: monotonic time another collector was last seen feeding
_free_since = float("-inf")        # monotonic time the loop last went idle
_left_waiting = False              # a command was left for the primary: look again soon


def primary_busy(rows: list) -> bool:
    """Whether another collector is feeding, or was until a moment ago."""
    global _last_busy
    now = time.monotonic()
    held = {r["id"] for r in rows if r.get("claimed_by") and r["claimed_by"] != CLAIMANT}
    for gone in set(_claims_seen) - held:
        del _claims_seen[gone]
    if any(now - _claims_seen.setdefault(i, now) < BUSY_S for i in held):
        _last_busy = now
    return now - _last_busy < BUSY_GRACE_S


_unmarked: dict = {}   # command id -> (status, result) whose row could not be written yet


def finish(cmd_id: str, status: str, result: str) -> None:
    """Record how a command ended. The feed has already happened or not, so a failed write never changes
    the answer: it is kept and written on a later pass, never replaced by `failed`."""
    try:
        fc.mark_command(cmd_id, status, result)
        _unmarked.pop(cmd_id, None)
    except Exception as e:  # noqa: BLE001 — retried by the next pass
        if cmd_id not in _unmarked:
            ops.report(f"feed command {cmd_id} ended {status} but its row could not be written, retrying: {e}")
        _unmarked[cmd_id] = (status, result)


def process_commands() -> bool:
    """Claim and execute pending feed commands. Returns True if this collector fed at least once."""
    global _left_waiting
    fed = _left_waiting = False
    began = time.monotonic()
    idle = began - _free_since
    for cmd_id, (status, result) in list(_unmarked.items()):
        finish(cmd_id, status, result)
    rows = fc.fetch_pending_commands()
    busy = bool(FEED_DEFER_S) and primary_busy(rows)
    for c in rows:
        age = _age_s(c)
        if c.get("claimed_by"):
            # Someone's already: never dispensed again, only closed once whoever took it is plainly gone.
            if age > ABANDONED_S and c["id"] not in _unmarked and fc.mark_command(
                    c["id"], "failed", f"claimed by {c['claimed_by']}, which never finished it: it may have been dispensed"):
                ops.report(f"feed command {c['id']} was claimed by {c['claimed_by']} and never finished; "
                           "it may or may not have been dispensed")
            continue
        if age < FEED_DEFER_S or busy:
            _left_waiting = True
            continue   # the Pi's to take; the next pass looks again
        if not fc.claim_command(c["id"], CLAIMANT):
            continue   # another collector has it
        if age > MAX_AGE_S:
            finish(c["id"], "failed", f"expired: {int(age)}s old when claimed")
            ops.report(f"feed command {c['id']} expired unanswered after {int(age)}s; not dispensed")
            continue
        # Only the time this loop sat idle counts: a command asked for during a feed waits for it to end.
        late = min(age - (time.monotonic() - began), idle)
        if not FEED_DEFER_S and late > LATE_S:
            ops.report(f"feed command {c['id']} reached the collector {int(late)}s late: realtime missed it, the backstop poll found it")
        if FEED_DEFER_S:
            ops.report(f"feed command {c['id']} unclaimed after {int(age)}s: dispensing from the {MACHINE}, the Pi is not")
        if c.get("action") != "feed":
            finish(c["id"], "failed", f"unknown action {c.get('action')!r}")
            ops.report(f"feed command {c['id']} has an unknown action {c.get('action')!r}")
            continue
        try:
            portions = max(1, min(12, int(c.get("portions") or 1)))
            res = fc.feed(portions)
        except fc.NotSent as e:
            finish(c["id"], "failed", f"nothing was dispensed: {e}")
            ops.report(f"feed command {c['id']} not dispensed from the {MACHINE}: {e}")
            continue
        except Exception as e:  # noqa: BLE001
            finish(c["id"], "failed", f"{type(e).__name__}: {e}; it may have been dispensed")
            print(f"[collector] feed command {c['id']} error: {e}", flush=True)
            ops.report(e)
            fed = True   # it may have fed: read the feeder's log now rather than at the next mirror
            continue
        fed = True
        if res.get("confirmed"):
            finish(c["id"], "done", json.dumps(res))
            if res.get("portions") != portions:
                ops.report(f"feed command {c['id']} asked for {portions} portions, the feeder logged {res.get('portions')}")
        else:
            why = ("the motor ran but the feeder logged no feed: it may have been dispensed" if res.get("started")
                   else "sent, but the feeder showed no sign of it")
            finish(c["id"], "failed", f"unconfirmed: {why}")
            ops.report(f"feed not confirmed by the feeder: {json.dumps(res)[:300]}")
        print(f"[collector] fed {portions} via command {c['id']} -> {res}", flush=True)
    return fed


class Upkeep:
    """Jobs 2 and 3 on each pass of the loop: the routine mirror, the feed record and the missed-slot
    check. The primary always does them; the fallback only while the primary's mirror stands still."""

    def __init__(self):
        # A slot whose grace had not run out at the start is still judged: the feeder's own log, read
        # first, says whether it was fed, so a restart just after a slot does not skip its check.
        self.since = datetime.now() - timedelta(seconds=MISSED_GRACE_S)
        self.looked_back = False  # `since` reaches back to the last mirror anyone wrote before this start
        self.schedule: list = []
        self.reported_missed = None
        self.reported_no_schedule = False
        self.reported_food = None  # the hopper level last reported, None once it reads full again
        self.last = None          # monotonic time of the last routine pass; None forces the first
        self.standing_in = False
        self.own_stamp = None     # updated_at this fallback itself wrote, which is not the primary's
        self.mirror = LinkStreak("device_status mirror")

    def primary_silent(self) -> bool:
        stamp = fc.mirrored_at()
        if stamp is None:
            return True
        at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
        # Our own write is no sign of the primary, but only once standing in: a mirror after a single feed
        # of ours lands between two of the primary's.
        if self.standing_in and at == self.own_stamp:
            return True
        return (datetime.now(timezone.utc) - at).total_seconds() > TAKEOVER_S

    def look_back(self) -> None:
        """Judge slots from the last mirror before this start, not just from the start: a slot that passed
        while no collector was running was judged by nobody. Must run before this process mirrors."""
        try:
            stamp = fc.mirrored_at()
        except Exception as e:  # noqa: BLE001 — slots since the start are still judged
            self.mirror.fail(e)
            return
        self.looked_back = True
        if stamp:
            at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            self.since = min(self.since, datetime.fromtimestamp(at.timestamp()))

    def run(self, fed: bool) -> None:
        if not self.looked_back:
            self.look_back()
        due = self.last is None or time.monotonic() - self.last >= MIRROR_EVERY_S
        fresh = True   # the primary judges slots on every pass; the fallback only on a read it just made
        if not (fed or due):
            if FEED_DEFER_S:
                return
        else:
            self.last = time.monotonic()
            started_standing = False
            if FEED_DEFER_S and not fed:
                silent = self.primary_silent()
                started_standing = silent and not self.standing_in
                if self.standing_in and not silent:
                    print("[collector] the primary is mirroring again; standing down", flush=True)
                self.standing_in = silent
                if not silent:
                    return
            snap = fc.snapshot()
            fresh = bool(snap.get("online"))
            if started_standing:
                ops.report(f"the feeder's mirror has not moved for {TAKEOVER_S // 60} min, so the Pi's collector is "
                           f"not running: the {MACHINE} is recording feeds and checking slots"
                           + ("" if fresh else ", but it cannot reach the feeder either"))
            # The fallback leaves home; a feeder it cannot see is not an offline feeder.
            if fresh or not FEED_DEFER_S:
                try:
                    stamp = fc.mirror_to_supabase(snap)
                    if FEED_DEFER_S and stamp:
                        self.own_stamp = datetime.fromisoformat(stamp)
                    self.mirror.ok()
                except Exception as e:  # noqa: BLE001 — a missed mirror must not skip the feed record
                    self.mirror.fail(e)
            if fresh:
                if snap.get("schedule") is not None:
                    self.schedule = snap["schedule"]
                    self.check_schedule()
                self.check_food(snap.get("food_level"))
                record(snap.get("feeds", []))
        if not FEED_DEFER_S or (self.standing_in and fresh):
            self.check_slots()

    def check_schedule(self) -> None:
        """An empty or fully disabled schedule has no slot to miss, so it is reported itself, once."""
        if any(e.get("enabled") for e in self.schedule):
            self.reported_no_schedule = False
        elif not self.reported_no_schedule:
            self.reported_no_schedule = True
            ops.report("the feeder has no enabled feeding schedule: nothing will be dispensed on its own")

    def check_food(self, level) -> None:
        """Anything but `full` is reported, once per level: the names of the lower levels are not known, so
        none is waited for. A read without the level says nothing about the hopper."""
        if level in (None, "", "unknown"):
            return
        if level == "full":
            self.reported_food = None
        elif level != self.reported_food:
            self.reported_food = level
            ops.report(f"the feeder's hopper reads {level!r}, not full: it needs food")

    def check_slots(self) -> None:
        slot = missed_slot(self.schedule, _last_scheduled, self.since, datetime.now())
        if slot and slot != self.reported_missed:
            self.reported_missed = slot
            ops.report(f"scheduled feed at {slot:%Y-%m-%d %H:%M} not logged by the feeder "
                       f"{MISSED_GRACE_S // 60} min later")


def _demote_connect_retry(record: logging.LogRecord) -> bool:
    if record.levelno >= logging.ERROR and record.getMessage().startswith(
            ("Connection attempt failed:", "Connection failed permanently after",
             "WebSocket connection closed with code")):
        record.levelno, record.levelname = logging.WARNING, "WARNING"
    return True


def _demote_empty_wait(record: logging.LogRecord) -> bool:
    if record.levelno >= logging.ERROR and "Set of Tasks/Futures is empty" in record.getMessage():
        record.levelno, record.levelname = logging.WARNING, "WARNING"
    return True


def main():
    # Errors and the heartbeat go to the ops responder (health/responder); the beat is from this loop,
    # which comes round at least every POLL_BACKSTOP_S, so a wedged loop goes quiet.
    ops.install(machine=MACHINE, service="petlibro-collector")
    # The realtime lib logs every socket drop (e.g. 1006 from Supabase), each failed connect attempt and
    # "Connection failed permanently" at ERROR, then reconnects on its own (auto_reconnect=True). They are
    # re-levelled to WARNING, which the reporter sends as occurrences: counted against their watch, never
    # an incident one at a time. connect() re-raises a lasting failure to _serve, whose LinkStreak
    # reports it as an error.
    logging.getLogger("realtime._async.client").addFilter(_demote_connect_retry)
    # That reconnect's asyncio.wait([]) crash surfaces only as asyncio's GC-time "Task exception was
    # never retrieved". The unjoined-channel watch in _rt_thread reports the outage it causes as an
    # error, so this record is an occurrence of it.
    logging.getLogger("asyncio").addFilter(_demote_empty_wait)
    global _record_streak
    _record_streak = LinkStreak("feed record")
    threading.Thread(target=_rt_thread, daemon=True).start()
    if not FEED_DEFER_S:   # the fallback records from its mirror read instead, only while it stands in
        threading.Thread(target=_feed_listener, daemon=True).start()
    upkeep = Upkeep()
    loop = LinkStreak("loop")
    global _free_since
    while True:
        try:
            upkeep.run(process_commands())
            loop.ok()
        except Exception as e:  # noqa: BLE001 — never let the loop die
            loop.fail(e)
        ops.beat(POLL_BACKSTOP_S)
        _free_since = time.monotonic()
        if _wake.wait(POLL_BACKSTOP_S if _rt_healthy and not _left_waiting else POLL_DEGRADED_S) and FEED_DEFER_S:
            time.sleep(FEED_DEFER_S)   # give the Pi its head start on the command that woke us
        _wake.clear()


if __name__ == "__main__":
    main()
