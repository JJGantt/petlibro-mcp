# Working in petlibro-mcp

## The cloud cannot feed — everything is LAN-only, on purpose

Tuya's cloud schema for this device exposes the camera and **rejects the feed command**; the feed
datapoint and all feeder state exist only on the local channel. So control is tinytuya straight to
the feeder over the LAN, with the device id + local key.

The consequence to keep in mind: whatever runs this has to be on the feeder's network. The Fly hub
cannot be, which is why "Feed Now" on the phone and the data MCP's `feed_cats` write a
`feeder_commands` row and `collector.py` on the Pi (or the Mac, its fallback) dispenses. Nothing here should try to reach the feeder from off-LAN.

It also means the PetLibro app working is not evidence that this does — the app goes via the cloud.

## `dp 232` is the feed write, not `dp 3`

The confirmed map is in `feeder_core.py`'s header and that file is the authority: 232 write =
portions, 247 = last manual feed, 237 = last scheduled feed, 233 = motor state, 241 = food level, 231 = schedule (5 bytes per
entry: day mask, hour, minute, portions, enabled). A feed cycle takes ~25s; 247 only updates when it
completes, so an immediate re-read looks like nothing happened.

## Feed history is ours to keep

The feeder holds only its latest feed of each kind (237 scheduled, 247 manual) and overwrites it at the
next one, so `feeder_feeds` is the only record of what was dispensed. The collector's listener thread
keeps a second LAN connection open (heartbeat every `LISTEN_HEARTBEAT_S`; the feeder accepts it
alongside the one `feed()` opens) and the feeder pushes each new log value on it; the routine mirror read
offers the same values again as the backstop, and the table's unique (kind, fed_at) makes every repeat a
no-op. So a dropped socket loses nothing unless two feeds of one kind land inside a single gap. A
scheduled slot with no scheduled feed logged `MISSED_GRACE_S` after it is reported to the ops responder.
The primary records and judges slots; the fallback does both only while standing in (§ Two collectors).
A collector's start judges from the last mirror anyone wrote (`Upkeep.look_back`), so a slot that passed while
none was running is judged then. Only the latest passed slot can be: the feeder keeps no older feed.

The same read carries the hopper level (241). Any value but `full` is reported once until it reads `full`
again (`Upkeep.check_food`). `full` is the only value seen so far, so the lower ones' names are not known.

## Fed means the feeder logged it

`feed()` answers `confirmed` only when 247 shows a new feed of at least one portion. The motor seen
running is not a feed (a jam starts it too), so that ends as `failed`, worded as possibly dispensed. It
reads the last feed first and sends nothing (`NotSent`) when it cannot: without that baseline an old log
entry would pass for the new feed. The command goes out once: tinytuya re-sends a payload whose answer
times out, up to `socketRetryLimit` times, and the feeder does not dedupe, so `feed()` sets the limit to 0
around the send. All of it ends inside the 75s the data MCP and the hub wait for an answer; keep it so.

Once `feed()` has returned, a row that cannot be written is retried with the same answer (`_unmarked`),
never turned into `failed`, which would invite a second feed.

## DHCP moves the feeder, and it fails silently

A lease shift breaks every LAN call with no error anywhere. `rediscover()` UDP-scans for
the device id and writes the new address back into `.env-petlibro` so the next process starts
correct. It is rate-limited by `SCAN_COOLDOWN_S` deliberately — an unplugged feeder must not add a
scan to every call. Keep both properties if you touch it.

Because of that write-back, `.env-petlibro` is state, not just config. It is gitignored and holds the
device id, local key and the `feeder` Supabase service login (`sbauth.py`).

## The collector is realtime-driven

`collector.py` wakes on a Supabase realtime INSERT on `feeder_commands`; its poll is only a
missed-event backstop. A 5s poll would cost ~17k empty reads a day against the free-plan egress
quota, for worse latency. If a tap feels slow, fix the subscription rather than shortening the poll.

A connected socket does not mean a subscribed channel: realtime-py's auto-reconnect rejoins only channels
that were JOINED at the drop, and with none it crashes (`asyncio.wait([])`, `Set of Tasks/Futures is
empty`) and leaves a live socket with no subscription. `_rt_thread` therefore also watches `ch.is_joined`
and rebuilds the client, with a report, once the channel has been unjoined `RT_UNJOINED_GRACE_S`. Watching
`is_connected` alone is what lets it go deaf.

A joined channel does not mean a live socket either: on a clean close (`ConnectionClosedOK`) realtime-py
ends its listen task silently and its heartbeat swallows the same exception, so `is_connected` and
`is_joined` both stay true on a closed websocket and nothing is logged. `socket_dead()` reads the
websocket's `close_code` and the listen task, and the watchdog rebuilds the client when either says it is
gone (an occurrence, `realtime socket closed under a joined channel`). Without it the Pi sits on the 60s
backstop and the Mac, 5s behind, takes every command.

## Two collectors, one dispense

The Pi's collector is the primary; the Mac runs the same script as its fallback (`FEED_DEFER_S` set in
its launchd plist, `COLLECTOR_MACHINE=mac`). Every command is **claimed** (`claimed_by`, a PATCH that
only one caller can win) before it is dispensed, and the fallback leaves a command alone until it is
`FEED_DEFER_S` old, so while the Pi is up the Mac finds every row taken. A row the Mac wins is reported
as an error, because it means the Pi is not answering. Dispensing without the claim, or a second
collector without the defer, is a double feed. A row claimed and still pending `ABANDONED_S` later belonged
to a collector that died holding it: either collector closes it as failed and reports it, and neither
dispenses it, since it may already have been. A command older than `MAX_AGE_S` is failed instead of
dispensed, so a feed queued while both are down never lands hours later on top of the next one. A command
the Pi first sees more than `LATE_S` after it was written came by the backstop poll, not realtime, and
is reported, since a deaf subscription otherwise looks healthy; only the time the loop sat idle counts.

One feed holds a collector for up to a minute, so a second command asked for meanwhile is older than
`FEED_DEFER_S` with the Pi perfectly well. The fallback therefore leaves every command alone while another
collector's claim is open (`primary_busy`): for `BUSY_S` from first seeing it, after which its holder has died,
plus `BUSY_GRACE_S`. `feed()` also waits for the motor to rest before reading its baseline, since the entry of a
feed still running would otherwise confirm the new one. A
restart of the Pi's unit is needed after pulling a collector change (`sudo systemctl restart
petlibro-collector`); launchd `kickstart -k` for the Mac's.

The routine mirror is the Pi's sign of life for the other jobs. When `device_status.updated_at` has not
moved for `TAKEOVER_S`, the fallback mirrors, records feeds and judges slots until the Pi writes it again
(`Upkeep`), and reports that it took over. It writes nothing when it cannot reach the feeder: the Mac
leaves home, and its view is not evidence that the feeder is offline.

It runs as `petlibro-collector.service` on the Pi, and `pi-ops` watches that unit. A failed or
unconfirmed feed and any loop error go to the ops responder (health/responder) through
the `ops-report` package (github.com/JJGantt/ops-report, pinned to a tag in `requirements.txt`, which
the Pi's `.venv` is installed from), and the loop beats there each pass. A link failure (DNS,
refused, reset, timeout, 5xx), in the loop or the realtime connect, is only reported once it has lasted
`LINK_RAISE_S` (5 min) straight (`LinkStreak`), because every Mac wake starts with a few and the loop
retries by itself; realtime-py's own connect-retry and give-up records are re-levelled to WARNING for the
same reason. Any other failure is reported at once.

## A rejected local key: fetch the new one from the Tuya cloud

When status() returns `914 Check device key or version` (or `904 Unexpected Payload` under 3.3), the
feeder has re-provisioned and rotated its local key. Re-pairing it onto new Wi-Fi in the PetLibro app
does this, and it keeps its IP and answers on TCP 6668, so a reachable feeder that rejects the key is
this case, not a missing feeder. The `TUYA_API_*` credentials in `.env-petlibro` fetch the new key
from `/v1.0/devices/<id>` (`result.local_key`) into `FEEDER_LOCAL_KEY`, after which both collectors
need a restart.

That call needs the project's IoT Core service to be active. When it answers `28841002 IoT Core
service subscription has expired`, the session renews it itself in the Mac's Chrome: platform.tuya.com
(project `pet-feeder`) > Cloud > IoT Core > View Details > Extend Trial Period. The form asks for an
extension period (6 months is the longest), developer identity, device count, a project overview and
a contact name and email. Its Submit needs a click on the button element itself, and a submit that
went through shows "Your application for extension is being reviewed" on the IoT Core row. Tuya
reviews it by hand, so the key stays unavailable until it is approved. The $0 "Trial Edition" under
Subscribe to Resource Pack cannot be bought again once the first trial is used: Buy Now just bounces
back. The API Explorer uses the same project credentials, so it fails the same way. Signing in hits
a slider CAPTCHA, which is Jared's to solve through a handoff.
