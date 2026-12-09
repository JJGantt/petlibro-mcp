"""Supabase credentials for the feeder.

The collector and the MCP sign in as the `feeder` service user (data-layer README § Service logins),
which reaches only device_status, feeder_commands and feeder_feeds, rather than holding the service
key. .env-petlibro holds SUPABASE_URL, SUPABASE_PUBLISHABLE_KEY, SUPABASE_SVC_EMAIL and
SUPABASE_SVC_PASSWORD. An access token lasts an hour; token() signs in again five minutes before it
ends, so a process that runs for days keeps working (the realtime socket is handed each new token).
"""
import json
import os
import time
import urllib.request

_token = {"value": None, "until": 0.0}


def url() -> str:
    return os.environ["SUPABASE_URL"].rstrip("/")


def configured() -> bool:
    return bool(os.environ.get("SUPABASE_SVC_EMAIL") and os.environ.get("SUPABASE_SVC_PASSWORD"))


def publishable() -> str:
    return os.environ["SUPABASE_PUBLISHABLE_KEY"]


def token() -> str:
    """The current access token, signing in when there is none or it is near its end. Raises on failure."""
    if time.time() > _token["until"]:
        body = json.dumps({"email": os.environ["SUPABASE_SVC_EMAIL"],
                           "password": os.environ["SUPABASE_SVC_PASSWORD"]}).encode()
        req = urllib.request.Request(f"{url()}/auth/v1/token?grant_type=password", data=body, method="POST",
                                     headers={"apikey": publishable(), "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=15) as r:
            got = json.loads(r.read())
        _token["value"] = got["access_token"]
        _token["until"] = time.time() + int(got.get("expires_in", 3600)) - 300
    return _token["value"]


def headers(extra: dict | None = None) -> dict:
    return {"apikey": publishable(), "Authorization": f"Bearer {token()}", **(extra or {})}
