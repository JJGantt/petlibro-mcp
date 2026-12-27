# petlibro-mcp

Local LAN control + MCP server for a PetLibro PLAF203 camera-feeder (Tuya under the hood).

The cloud cannot feed or read feeder state (it schema-validates and only exposes the camera), so
everything talks directly to the feeder on the LAN via tinytuya using its device id + local key.

- `feeder_core.py` — shared: connect / read / decode schedule / feed / snapshot / mirror-to-Supabase.
- `petlibro_mcp.py` — FastMCP server `petlibro-feeder`: tools `feed`, `feeder_status`, `food_level`, `get_schedule`.
  It reports to the ops responder (health/responder) as `<machine>/petlibro-mcp` (machine from
  `OPS_MACHINE`, else `fly` / `mac` / `pi`): every failed tool call is logged at ERROR by
  `ReportingFastMCP.call_tool`, since the SDK turns one into an isError result without logging it, and
  a refusal (feeder unreachable, portions out of range) raises rather than returning text. A feed the
  log does not confirm, and a failed `device_status` mirror after a feed, are errors too. Nothing may
  print to stdout: it is the MCP transport.
- `serve_http.py` — the shared server: the same tools over streamable HTTP on `127.0.0.1:27193`, one
  long-running process per machine that every session uses (sessions do not start their own copy),
  behind the bearer token `PETLIBRO_MCP_TOKEN` in `.env-petlibro`. It reports as `<machine>/petlibro-mcp`
  and beats every 60s while its own `/healthz` answers. Mac: launchd `com.jaredgantt.petlibro-mcp` from
  `launchd/`, log `~/Library/Logs/petlibro-mcp.log`. Registered at user scope as
  `{"type":"http","url":"http://127.0.0.1:27193/mcp","headers":{"Authorization":"Bearer <token>"}}`.
  A code change reaches sessions when the job restarts (`launchctl kickstart -k`); open sessions answer
  the restarted server's 404 by initializing again, so a restart breaks none of them. The voice worker
  still starts its own stdio copy.
- `collector.py` — always-on loop on the Pi (`petlibro-collector.service`), the LAN host. Its jobs:
  execute pending `feeder_commands` rows (the relay behind the hub's "Feed Now" and the data MCP's
  `feed_cats` — Fly can't reach the LAN, so it enqueues and a machine at home dispenses), mirror
  feeder state into Supabase `device_status` (device='cat-feeder') for the hub tile, and record every
  feed, scheduled and manual, into Supabase `feeder_feeds` (data-layer migration 00179).
- The Mac runs the same collector as the Pi's fallback: launchd `com.jaredgantt.petlibro-collector`,
  from `launchd/` (copy it to `~/Library/LaunchAgents`, then `launchctl bootstrap gui/$(id -u)` it),
  log `~/Library/Logs/petlibro-collector.log`, reporting as `mac/petlibro-collector`.
  `mirror_to_supabase` raises on a failed write; the collector passes that through its own
  `LinkStreak`, so a link failure is an occurrence until it has lasted `LINK_RAISE_S`. It answers only
  while the Mac is awake and at home. While the Pi's mirror stands still it also mirrors, records feeds and
  checks scheduled slots (CLAUDE.md § Two collectors, one dispense).

Tests: `.venv/bin/python -m unittest discover -s tests` (what counts as fed, and that one request is one
feed command; who dispenses a command, and when it must not; who records feeds and judges missed slots;
the shared server's token gate, `/healthz` and Host check).

Config (device id/key/ip, Supabase URL, publishable key and the `feeder` service login) lives in
`.env-petlibro` (gitignored). The login (data-layer README § Service logins) reaches only
`feeder_commands` (read and claim, never insert), `feeder_feeds` and the `cat-feeder` row of
`device_status`; `sbauth.py` signs in and renews it, the realtime socket included (`collector.refresh_token` also rewrites the channel's join payload,
which realtime-py resends unchanged on every rejoin). The IP line
is rewritten in place when the feeder moves, so that file is state as well as config.

Confirmed datapoints: dp232=manual feed (portions, write), dp247=last manual feed, dp237=last scheduled feed, dp233=motor,
dp241=food level, dp231=schedule (5 bytes/entry: day_mask, hour, min, portions, enabled).

[CLAUDE.md](CLAUDE.md) has what to know before changing any of it.
