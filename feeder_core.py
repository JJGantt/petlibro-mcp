#!/usr/bin/env python3
"""Shared core for the PetLibro PLAF203 feeder — used by both the MCP server and the collector.

Control is LOCAL over the LAN via the Tuya protocol (tinytuya). The device's *cloud* datapoint
schema only exposes the camera; the cloud rejects the feed command it schema-validates. The feed
command (dp 3 = portions) and all feeder state live on the local channel only.

Confirmed datapoint map (tinytuya.Device(..., version=3.4)):
  * dp 232 (write) — manual feed, integer = portions. The device ACKs it (echoes 233='feeding')
                     and resets it to 0 between feeds, so repeat same-count feeds work (no dedupe).
                     Cycle takes ~25s; the feed log (247) updates when it completes.
  * dp 247 (read)  — last MANUAL feed JSON {"value": portions, "time": epoch}
  * dp 237 (read)  — last SCHEDULED feed, same JSON. Each holds only the latest of its kind, so the
                     history lives in Supabase `feeder_feeds`, written by the collector.
  * dp 233 (read)  — motor state: "standby" / "feeding"
  * dp 241 (read)  — food bin level (e.g. "full")
  * dp 231 (read)  — feeding schedule, raw hex; 5 bytes/entry: [day_mask, hour, min, portions, enabled]
"""

import json
import logging
import os
import tempfile
import time
from pathlib import Path

import tinytuya
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent / ".env-petlibro")

log = logging.getLogger("petlibro")   # ERROR reaches the ops responder in every process that imports this

DEVICE_ID = os.environ["FEEDER_DEVICE_ID"]
LOCAL_KEY = os.environ["FEEDER_LOCAL_KEY"]
FEEDER_IP = os.environ["FEEDER_IP"]
VERSION = float(os.environ.get("FEEDER_VERSION", "3.4"))

import sbauth  # noqa: E402 — the Supabase login (sbauth.py), read from the env loaded above
SUPABASE_URL = sbauth.url()

DP_FEED = "232"
DP_LAST_FEED = "247"
DP_LAST_SCHEDULED = "237"
DP_MOTOR = "233"
DP_FOOD = "241"
DP_SCHEDULE = "231"

DEVICE_KEY = "cat-feeder"  # device_status primary key for the hub
_DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]


def device() -> tinytuya.Device:
    d = tinytuya.Device(DEVICE_ID, FEEDER_IP, LOCAL_KEY, version=VERSION)
    d.set_socketTimeout(6)
    # tinytuya defaults to 5 internal retries at 5s apart, so a dead address costs ~55s per status()
    # call — that is what made a stale IP hang a voice command for ~52s instead of failing and
    # rediscovering. read_dps() already retries at the application level, so one attempt here is
    # enough: fail fast, then rediscover.
    d.set_socketRetryLimit(1)
    d.set_socketRetryDelay(1)
    return d


_ENV_PATH = Path(__file__).parent / ".env-petlibro"
SCAN_TIMEOUT_S = 8       # UDP discovery window — the feeder re-broadcasts every few seconds
SCAN_COOLDOWN_S = 120    # don't rescan on every call while the feeder is genuinely offline/unplugged
_last_scan = 0.0


def _persist_ip(ip: str) -> None:
    """Write the new address back to .env-petlibro so the NEXT process starts correct instead of
    rediscovering all over again. Rewrites just the FEEDER_IP line, leaving the rest byte-identical, and
    swaps the file in whole: it also holds the device key, so a crash mid-write must not truncate it."""
    tmp = None
    try:
        lines = _ENV_PATH.read_text().splitlines(keepends=True)
        out = [(f"FEEDER_IP={ip}\n" if ln.startswith("FEEDER_IP=") else ln) for ln in lines]
        fd, tmp = tempfile.mkstemp(dir=_ENV_PATH.parent, prefix=".env-petlibro.")
        with os.fdopen(fd, "w") as f:
            f.write("".join(out))
        os.chmod(tmp, _ENV_PATH.stat().st_mode & 0o777)
        os.replace(tmp, _ENV_PATH)
    except OSError as e:   # the in-process value still works; the next process starts on the old address
        log.error("the feeder moved to a new address, which could not be saved to %s: %s", _ENV_PATH.name, e)
        if tmp and os.path.exists(tmp):
            os.unlink(tmp)


def rediscover() -> str | None:
    """Find the feeder again after DHCP moves it, and adopt the new address.

    Observed live: the lease shifted .116 -> .117 and every LAN call failed silently for days, while
    the PetLibro app kept working — the app goes via Tuya's cloud, we deliberately don't (the cloud
    schema-validates and won't feed). The device broadcasts itself over UDP, so match on the device id
    we already hold. Rate-limited: a genuinely offline feeder must not add a scan to every call."""
    global FEEDER_IP, _last_scan
    now = time.monotonic()
    if now - _last_scan < SCAN_COOLDOWN_S:
        return None
    _last_scan = now
    try:
        found = tinytuya.deviceScan(False, SCAN_TIMEOUT_S) or {}
    except Exception as e:  # noqa: BLE001 — discovery is best-effort; never raise into a tool call
        log.warning("scanning the network for the feeder failed: %s: %s", type(e).__name__, e)
        return None
    for ip, info in found.items():
        if (info.get("gwId") or info.get("id")) == DEVICE_ID and ip != FEEDER_IP:
            FEEDER_IP = ip
            _persist_ip(ip)
            return ip
    return None


def read_dps() -> dict:
    """Current datapoints, retrying once on a flaky connect. Empty dict if unreachable."""
    for _ in range(2):
        data = device().status()
        if isinstance(data, dict) and data.get("dps"):
            return data["dps"]
        time.sleep(1)
    if rediscover():          # both attempts failed — the address may have moved
        data = device().status()
        if isinstance(data, dict) and data.get("dps"):
            return data["dps"]
    return {}


def parse_last_feed(dps: dict, dp: str = DP_LAST_FEED) -> dict:
    raw = dps.get(dp)
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except (ValueError, TypeError):
        return {}


def feeds_in(dps: dict) -> list:
    """The feed records carried in a dps dict (a full status or a pushed update):
    [{kind, portions, fed_at}], fed_at in epoch seconds. Empty when neither log is present."""
    out = []
    for kind, dp in (("scheduled", DP_LAST_SCHEDULED), ("manual", DP_LAST_FEED)):
        log = parse_last_feed(dps, dp)
        if log.get("time"):
            out.append({"kind": kind, "portions": int(log.get("value") or 0), "fed_at": int(log["time"])})
    return out


def record_feeds(feeds: list, by: str) -> list:
    """Insert feed records into `feeder_feeds`, skipping ones already there (unique kind+fed_at), so
    the same log value can be offered any number of times. Returns the rows newly inserted. Raises on
    a transport error."""
    if not feeds or not sbauth.configured():
        return []
    rows = [{"kind": f["kind"], "portions": f["portions"], "recorded_by": by,
             "fed_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(f["fed_at"]))} for f in feeds]
    return _sb("POST", "feeder_feeds?on_conflict=kind,fed_at", rows,
               {"Prefer": "resolution=ignore-duplicates,return=representation"}) or []


def decode_schedule(dps: dict) -> list:
    """Decode dp 231 into a list of {time, hour, minute, portions, days, enabled}, sorted by time."""
    raw = dps.get(DP_SCHEDULE)
    if not raw:
        return []
    try:
        b = bytes.fromhex(raw)
    except ValueError:
        return []
    out = []
    for i in range(0, len(b) - 4, 5):
        mask, hour, minute, portions, enabled = b[i], b[i + 1], b[i + 2], b[i + 3], b[i + 4]
        days = "every day" if mask == 0x7F else ",".join(d for j, d in enumerate(_DAYS) if mask >> j & 1)
        out.append({"time": f"{hour:02d}:{minute:02d}", "hour": hour, "minute": minute, "mask": mask,
                    "portions": portions, "days": days, "enabled": bool(enabled)})
    return sorted(out, key=lambda e: (e["hour"], e["minute"]))


class NotSent(ConnectionError):
    """The feed command never left this machine, so nothing was dispensed."""


# How long to wait for the feeder's own log to show the feed: a cycle takes about 25s, and one whose
# motor was seen running gets longer. Both fit inside the 75s the data MCP and the hub wait for an answer.
CONFIRM_S = 36
CONFIRM_RUNNING_S = 50
# A feed already running is waited out before the baseline is read, this long at most, and its log entry is
# given SETTLE_S to be written. The whole call stays inside FEED_BUDGET_S whatever it waited for.
STANDBY_WAIT_S = 30
SETTLE_S = 3
FEED_BUDGET_S = 70


def _baseline(d) -> dict:
    """A status that carries the last-feed log, or {}. On an open connection the feeder can answer with a
    pushed fragment of its state; a fragment without the log is no baseline to compare a new feed with."""
    for _ in range(3):
        dps = (d.status() or {}).get("dps") or {}
        if DP_LAST_FEED in dps:
            return dps
    return {}


def _idle_baseline(d) -> dict:
    """_baseline, read with the motor at rest. Read during another feed, that feed's log entry would arrive
    after it and pass for the new one's."""
    began, ran = time.monotonic(), False
    while True:
        dps = _baseline(d)
        if dps.get(DP_MOTOR) == "feeding":
            if time.monotonic() - began > STANDBY_WAIT_S:
                raise NotSent("the feeder was still dispensing another feed, so no feed was sent")
            ran = True
            time.sleep(1.5)
        elif ran and dps:
            ran = False
            time.sleep(SETTLE_S)
        else:
            return dps


def _connected() -> tinytuya.Device:
    d = device()
    d.set_socketPersistent(True)
    return d


def feed(portions: int = 1) -> dict:
    """Dispense `portions` now. Returns {ok, portions, confirmed, started, fed_at}.

    `confirmed` means one thing: the feeder's own log (247) shows a new feed of at least one portion.
    `started` says the motor was seen running, which is not a feed: a jam starts it too. Raises NotSent
    when the feeder could not be read first, since without its last feed to compare with, an old log
    entry would pass for this one.

    The command is sent once. tinytuya re-sends a payload whose answer times out, up to
    socketRetryLimit times, and the feeder does not dedupe, so a slow answer would dispense twice; the
    limit is 0 for the send, and the log says whether it arrived."""
    began = time.monotonic()
    d = _connected()
    try:
        dps = _idle_baseline(d)
        if not dps and rediscover():   # address moved: reconnect before writing the feed datapoint
            d.close()
            d = _connected()
            dps = _idle_baseline(d)
        if not dps:
            raise NotSent("the feeder did not answer with its last feed, so no feed was sent")
        before = parse_last_feed(dps).get("time", 0)
        d.set_socketRetryLimit(0)
        resp = d.set_value(DP_FEED, portions)
        d.set_socketRetryLimit(1)
        started = isinstance(resp, dict) and (resp.get("dps") or {}).get(DP_MOTOR) == "feeding"
        sent = time.monotonic()
        while (time.monotonic() - sent < (CONFIRM_RUNNING_S if started else CONFIRM_S)
               and time.monotonic() - began < FEED_BUDGET_S):
            time.sleep(1.5)
            dps = (d.status() or {}).get("dps") or {}
            if dps.get(DP_MOTOR) == "feeding":
                started = True
            last = parse_last_feed(dps)
            if last.get("time", 0) > before:
                given = int(last.get("value") or 0)
                return {"ok": given > 0, "confirmed": given > 0, "started": True, "portions": given,
                        "fed_at": last["time"]}
        return {"ok": False, "confirmed": False, "started": started, "portions": portions, "fed_at": None}
    finally:
        try:
            d.close()
        except Exception:  # noqa: BLE001 — the feed is decided; a socket that will not close changes nothing
            pass


def snapshot() -> dict:
    """Full feeder state for the hub / status mirror. online=False if unreachable."""
    dps = read_dps()
    if not dps:
        return {"online": False}
    last = parse_last_feed(dps)
    return {
        "online": True,
        "motor": dps.get(DP_MOTOR, "unknown"),
        "food_level": dps.get(DP_FOOD, "unknown"),
        "last_fed_at": last.get("time"),
        "last_fed_portions": last.get("value"),
        # None when this read did not carry the schedule, which is not the same as an empty one.
        "schedule": decode_schedule(dps) if DP_SCHEDULE in dps else None,
        "feeds": feeds_in(dps),
    }


def mirror_to_supabase(snap: dict | None = None) -> str | None:
    """Upsert the feeder's state into device_status so the hub tile updates. Returns the row's
    updated_at. No-op (None) without a login; raises when the write fails, so each caller reports it under its own rules."""
    if not sbauth.configured():
        return None
    import urllib.request
    snap = snap or snapshot()
    last_iso = None
    if snap.get("last_fed_at"):
        last_iso = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(snap["last_fed_at"]))
    row = {
        "device": DEVICE_KEY,
        "name": "Cat Feeder",
        "status": snap.get("motor") if snap.get("online") else "OFFLINE",
        "online": bool(snap.get("online")),
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "data": {
            "food_level": snap.get("food_level"),
            "last_fed_at": last_iso,
            "last_fed_portions": snap.get("last_fed_portions"),
            "schedule": snap.get("schedule") or [],
        },
    }
    req = urllib.request.Request(
        f"{SUPABASE_URL}/rest/v1/device_status?on_conflict=device",
        data=json.dumps(row).encode(), method="POST",
        headers=sbauth.headers({"Content-Type": "application/json", "Prefer": "resolution=merge-duplicates"}))
    with urllib.request.urlopen(req, timeout=10):
        return row["updated_at"]


def mirrored_at() -> str | None:
    """When any collector last mirrored the feeder (device_status.updated_at), which is how the fallback
    tells whether the primary is alive. Raises on a transport error."""
    rows = _sb("GET", f"device_status?device=eq.{DEVICE_KEY}&select=updated_at") or []
    return rows[0]["updated_at"] if rows else None


def _sb(method: str, path: str, body=None, extra_headers=None):
    """Minimal Supabase REST call returning parsed JSON (or None). Raises on transport error."""
    import urllib.request
    headers = sbauth.headers({"Content-Type": "application/json", **(extra_headers or {})})
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{SUPABASE_URL}/rest/v1/{path}", data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=10) as r:
        raw = r.read()
        return json.loads(raw) if raw else None


def fetch_pending_commands() -> list:
    """Every feeder_commands row still pending, oldest first, claimed ones included: a claimed row that
    never ends is a collector that died holding it. Empty list without a login; raises on a transport
    error so the collector's loop reports it."""
    if not sbauth.configured():
        return []
    return _sb("GET", "feeder_commands?status=eq.pending&order=created_at.asc&select=*") or []


def claim_command(cmd_id: str, by: str) -> bool:
    """Take a pending row before dispensing it. Only one caller's PATCH matches `claimed_by=is.null`, so
    the Pi's collector and the Mac's fallback never both feed the same command."""
    rows = _sb("PATCH", f"feeder_commands?id=eq.{cmd_id}&status=eq.pending&claimed_by=is.null",
               {"claimed_by": by}, {"Prefer": "return=representation"})
    return bool(rows)


def mark_command(cmd_id: str, status: str, result: str = "") -> bool:
    """Mark a command row done/failed with the result + execution time. Only a pending row changes, so an
    answer once given is never overwritten; False when the row had already ended."""
    if not sbauth.configured():
        return False
    body = {"status": status, "result": result[:500],
            "executed_at": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())}
    return bool(_sb("PATCH", f"feeder_commands?id=eq.{cmd_id}&status=eq.pending", body,
                    {"Prefer": "return=representation"}))
