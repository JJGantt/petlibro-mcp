#!/usr/bin/env python3
"""MCP server for a PetLibro PLAF203 camera-feeder.

Local LAN control via the Tuya protocol (see feeder_core for the why and the datapoint map).
Tools: feed, feeder_status, food_level, get_schedule. After a feed, the device_status mirror is
refreshed so the hub tile updates immediately.
"""

import json
import logging
import os
import sys
import time

import ops_report


def _ops_machine() -> str:
    if os.environ.get("OPS_MACHINE"):
        return os.environ["OPS_MACHINE"]
    if os.environ.get("FLY_APP_NAME"):
        return "fly"
    return "mac" if sys.platform == "darwin" else "pi"


# Failures go to the ops responder (health/responder), installed before anything else can fail. It
# writes only to stderr: stdout is this server's MCP transport.
ops_report.install(machine=_ops_machine(), service="petlibro-mcp")

from mcp.server.fastmcp import FastMCP  # noqa: E402

import feeder_core as fc  # noqa: E402

log = logging.getLogger("petlibro-mcp")

UNREACHABLE = "Feeder is not reachable on the local network right now."


class ReportingFastMCP(FastMCP):
    """FastMCP whose every failed tool call is logged at ERROR, so it reaches the ops responder.

    The SDK turns an exception from a tool, an unknown tool name or arguments that fail validation into
    an isError result without logging anything. Every one of those paths passes through call_tool."""

    async def call_tool(self, name, arguments):
        try:
            return await super().call_tool(name, arguments)
        except Exception as e:
            log.error("tool %s failed (arguments %s): %s", name, json.dumps(arguments, default=str), e,
                      exc_info=True)
            raise


def _online_snapshot() -> dict:
    s = fc.snapshot()
    if not s.get("online"):
        raise RuntimeError(UNREACHABLE)
    return s


mcp = ReportingFastMCP("petlibro-feeder")


@mcp.tool()
def feed(portions: int = 1) -> str:
    """Dispense food now from the cat feeder.

    Args:
        portions: Number of portions to dispense (1 portion ≈ one app "Feed Now"). Default 1.
    """
    if portions < 1 or portions > 12:
        raise ValueError("portions must be between 1 and 12.")
    res = fc.feed(portions)
    try:
        fc.mirror_to_supabase()  # keep the hub tile current
    except Exception as e:  # the feed itself happened; the tile is only behind
        log.error("device_status mirror after a feed failed: %s: %s", type(e).__name__, e, exc_info=True)
    if res["confirmed"]:
        return f"Fed {res['portions']} portion(s). ✅"
    log.error("feed of %d portion(s) sent but not confirmed by the feed log (%s)", portions, json.dumps(res))
    return ("Sent the feed command but couldn't confirm it from the feed log — "
            "check the bowl; the feeder may have been mid-cycle or briefly offline.")


@mcp.tool()
def feeder_status() -> str:
    """Get the cat feeder's current status: motor state, food level, and last feed."""
    s = _online_snapshot()
    last = "no record"
    if s.get("last_fed_at"):
        ago = max(0, int(time.time()) - int(s["last_fed_at"]))
        last = f"{s.get('last_fed_portions', '?')} portion(s) {ago // 60}m ago"
    return (f"Feeder status:\n"
            f"  Motor: {s['motor']}\n"
            f"  Food bin: {s['food_level']}\n"
            f"  Last feed: {last}")


@mcp.tool()
def food_level() -> str:
    """Check how much food is left in the feeder's hopper."""
    s = _online_snapshot()
    return f"Food bin level: {s['food_level']}"


@mcp.tool()
def get_schedule() -> str:
    """View the feeder's automatic feeding schedule (set in the PetLibro app; read-only here)."""
    s = _online_snapshot()
    sched = s.get("schedule", [])
    if not sched:
        return "No feeding schedule is set on the feeder."
    lines = [f"  {e['time']}  {e['portions']} portion(s)  [{e['days']}]"
             + ("" if e["enabled"] else "  (disabled)") for e in sched]
    return "Feeding schedule (device local time):\n" + "\n".join(lines)


if __name__ == "__main__":
    mcp.run()
