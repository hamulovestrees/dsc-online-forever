#!/usr/bin/env python3
"""
Holds one Discord gateway session open so the account's presence stays online.

Automating a user account is against Discord's Terms of Service. Use at your own
risk, and never commit or share the token: it is full access to the account.

Configuration (environment variables):
  DISCORD_TOKEN          required, the account token
  DISCORD_STATUS         online | idle | dnd | invisible   (default: online)
  DISCORD_CUSTOM_STATUS  optional custom status text
  PORT                   optional: serve a plain-text health page on this port
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import threading
import urllib.error
import urllib.request
from contextlib import suppress

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json"
API_BASE = "https://discord.com/api/v10"

TOKEN = os.environ.get("DISCORD_TOKEN", "").strip()
STATUS = os.environ.get("DISCORD_STATUS", "online").strip().lower()
CUSTOM_STATUS = os.environ.get("DISCORD_CUSTOM_STATUS", "").strip()

VALID_STATUS = ("online", "idle", "dnd", "invisible")

# These close codes will never fix themselves, so retrying just burns the token.
FATAL_CLOSE_CODES = {
    4004: "authentication failed: the token is wrong, reset, or from a logged-out session",
    4010: "invalid shard",
    4011: "sharding required",
    4012: "invalid API version",
    4013: "invalid intent(s)",
    4014: "disallowed intent(s)",
}

log = logging.getLogger("presence")
connected = threading.Event()
settings_applied = False


class FatalGatewayError(RuntimeError):
    pass


def presence_payload() -> dict:
    activities = []
    if CUSTOM_STATUS:
        activities.append({"name": "Custom Status", "type": 4, "state": CUSTOM_STATUS})
    return {"status": STATUS, "afk": False, "since": 0, "activities": activities}


def identify_payload() -> dict:
    return {
        "op": 2,
        "d": {
            "token": TOKEN,
            "properties": {"os": "Windows", "browser": "Chrome", "device": ""},
            "presence": presence_payload(),
            "compress": False,
        },
    }


class Presence:
    def __init__(self) -> None:
        self.session_id: str | None = None
        self.resume_url = GATEWAY_URL
        self.seq: int | None = None
        self.ws = None
        self.acked = True
        self._heartbeat_task: asyncio.Task | None = None

    async def run_forever(self) -> None:
        backoff = 1.0
        while True:
            started = asyncio.get_running_loop().time()
            try:
                await self._session()
            except FatalGatewayError as exc:
                log.error("%s", exc)
                raise SystemExit(1) from exc
            except (ConnectionClosed, InvalidStatus, OSError, asyncio.TimeoutError) as exc:
                log.warning("gateway connection ended: %s", exc or type(exc).__name__)
            except Exception:
                log.exception("unexpected error")

            # A session that stayed up a while is not a sign of trouble.
            if asyncio.get_running_loop().time() - started > 60:
                backoff = 1.0
            delay = min(backoff, 60.0) * (0.8 + random.random() * 0.4)
            log.info("reconnecting in %.1fs", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, 60.0)

    async def _session(self) -> None:
        url = self.resume_url if self.session_id else GATEWAY_URL
        if "v=10" not in url:
            url = f"{url}{'&' if '?' in url else '?'}v=10&encoding=json"

        async with websockets.connect(
            url, ping_interval=None, max_size=None, close_timeout=5
        ) as ws:
            self.ws = ws
            hello = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
            if hello.get("op") != 10:
                raise RuntimeError(f"expected HELLO, got op {hello.get('op')}")

            interval = hello["d"]["heartbeat_interval"] / 1000
            self.acked = True
            self._heartbeat_task = asyncio.create_task(self._heartbeat(interval))

            try:
                if self.session_id:
                    log.info("resuming session")
                    await ws.send(
                        json.dumps(
                            {
                                "op": 6,
                                "d": {
                                    "token": TOKEN,
                                    "session_id": self.session_id,
                                    "seq": self.seq,
                                },
                            }
                        )
                    )
                else:
                    log.info("identifying")
                    await ws.send(json.dumps(identify_payload()))

                try:
                    await self._read(ws)
                except ConnectionClosed as exc:
                    code = exc.rcvd.code if exc.rcvd is not None else None
                    if code in FATAL_CLOSE_CODES:
                        raise FatalGatewayError(
                            f"{FATAL_CLOSE_CODES[code]} (close code {code})"
                        ) from exc
                    if code in (4007, 4009):
                        self._forget_session()
                    raise
            finally:
                task, self._heartbeat_task = self._heartbeat_task, None
                if task is not None:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                self.ws = None

    async def _heartbeat(self, interval: float) -> None:
        # Discord asks for the first beat at a random point inside the interval.
        wait = interval * random.random()
        while True:
            await asyncio.sleep(wait)
            wait = interval
            if self.ws is None:
                return
            if not self.acked:
                log.warning("heartbeat was not acknowledged, reconnecting")
                with suppress(Exception):
                    await self.ws.close(code=4000)
                return
            self.acked = False
            await self.ws.send(json.dumps({"op": 1, "d": self.seq}))

    async def _read(self, ws) -> None:
        async for raw in ws:
            payload = json.loads(raw)
            op = payload.get("op")
            if payload.get("s") is not None:
                self.seq = payload["s"]

            if op == 11:  # heartbeat acknowledged
                self.acked = True
            elif op == 1:  # server wants a heartbeat now
                self.acked = False
                await ws.send(json.dumps({"op": 1, "d": self.seq}))
            elif op == 7:  # reconnect
                log.info("server asked for a reconnect")
                return
            elif op == 9:  # invalid session
                resumable = bool(payload.get("d"))
                log.warning("invalid session (resumable=%s)", resumable)
                if not resumable:
                    self._forget_session()
                    await asyncio.sleep(random.uniform(1, 5))
                return
            elif op == 0:
                event = payload.get("t")
                if event == "READY":
                    data = payload["d"]
                    self.session_id = data["session_id"]
                    self.resume_url = data.get("resume_gateway_url", GATEWAY_URL)
                    user = data.get("user", {})
                    log.info(
                        "connected as %s (%s) with presence %s",
                        user.get("username"),
                        user.get("id"),
                        STATUS,
                    )
                    connected.set()
                    await self._push_presence(ws)
                    asyncio.create_task(self._apply_account_status())
                elif event == "RESUMED":
                    log.info("session resumed")
                    connected.set()
                    await self._push_presence(ws)

    async def _push_presence(self, ws) -> None:
        """Set status and custom status again after the session is up.

        Discord applies presence from IDENTIFY, but a custom status can be
        dropped when the session is resumed or re-identified. Clients send a
        PRESENCE_UPDATE; doing the same keeps the note attached to the session.
        """
        await ws.send(json.dumps({"op": 3, "d": presence_payload()}))
        log.info(
            "presence set: status=%s custom_status=%s",
            STATUS,
            CUSTOM_STATUS if CUSTOM_STATUS else "(none)",
        )

    async def _apply_account_status(self) -> None:
        """Write the status to the account settings, not only to this session.

        A logged-in client keeps its own choice (for example Do Not Disturb) and
        can win over a gateway presence. PATCH /users/@me/settings stores the
        status on the account, so the client picks it up. Only the status is
        sent: the custom status and every other setting stay untouched.
        """
        global settings_applied
        if settings_applied:
            return
        settings_applied = True

        def call(method: str, body: dict | None = None):
            data = json.dumps(body).encode() if body is not None else None
            request = urllib.request.Request(
                f"{API_BASE}/users/@me/settings",
                data=data,
                method=method,
                headers={
                    "Authorization": TOKEN,
                    "Content-Type": "application/json",
                    "User-Agent": "Mozilla/5.0",
                },
            )
            with urllib.request.urlopen(request, timeout=15) as response:
                raw = response.read()
            return json.loads(raw) if raw else {}

        try:
            await asyncio.to_thread(call, "PATCH", {"status": STATUS})
            log.info("account settings PATCH sent: status=%s", STATUS)
        except urllib.error.HTTPError as exc:
            detail = exc.read()[:300].decode("utf-8", "replace")
            log.error("account settings PATCH refused: HTTP %s %s", exc.code, detail)
            return
        except Exception:
            log.exception("account settings PATCH failed")
            return

        try:
            settings = await asyncio.to_thread(call, "GET")
            log.info(
                "account settings read back: status=%r custom_status=%r",
                settings.get("status"),
                settings.get("custom_status"),
            )
        except Exception:
            log.exception("account settings read back failed")

    def _forget_session(self) -> None:
        self.session_id = None
        self.resume_url = GATEWAY_URL
        self.seq = None


def start_healthcheck() -> None:
    """Optional plain-text endpoint so a free host with idle timeouts stays awake."""
    port = os.environ.get("PORT", "").strip()
    if not port:
        return

    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - stdlib API
            body = b"online\n" if connected.is_set() else b"starting\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args) -> None:
            pass

    server = ThreadingHTTPServer(("0.0.0.0", int(port)), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("health endpoint listening on 0.0.0.0:%s", port)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    if not TOKEN:
        log.error(
            "DISCORD_TOKEN is not set. Set it as an environment variable; "
            "never hard-code it in this file."
        )
        raise SystemExit(1)
    if STATUS not in VALID_STATUS:
        log.error("DISCORD_STATUS must be one of: %s", ", ".join(VALID_STATUS))
        raise SystemExit(1)

    start_healthcheck()
    try:
        asyncio.run(Presence().run_forever())
    except KeyboardInterrupt:
        log.info("stopped")


if __name__ == "__main__":
    main()
