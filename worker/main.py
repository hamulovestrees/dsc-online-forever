#!/usr/bin/env python3
"""
Holds one Discord gateway session open so the account keeps its status.

The account shows Invisible (offline to other people) with no custom status.
The daemon sends that status on connect, on every resume, and again every 6
hours so it never expires.

Automating a user account is against Discord's Terms of Service. Use at your own
risk, and never commit or share the token: it is full access to the account.

Configuration (environment variables):
  DISCORD_TOKEN                   required, the account token
  DISCORD_STATUS                  online | idle | dnd | invisible (default: invisible)
  DISCORD_CUSTOM_STATUS_EMOJI     custom status emoji: a unicode emoji, a custom
                                  emoji name, or name:id for a custom emoji
                                  (default: empty)
  DISCORD_CUSTOM_STATUS_TEXT      custom status text, may be empty (default: empty)
  DISCORD_SPOTIFY                 on | off: show "Listening to Spotify" (default: off)
  DISCORD_PLAYING                 text: show "Playing <text>"  (default: empty)
  DISCORD_STREAMING_URL           url: show "Streaming" activity with this link
                                  (default: empty; needs http:// or https://)
  DISCORD_STREAMING_NAME          text: name shown on the Streaming activity
                                  (default: watching)
  PORT                            optional: health page on this port
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import threading
import time
import urllib.error
import urllib.request
from contextlib import suppress

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json"
API_BASE = "https://discord.com/api/v10"

TOKEN = os.environ.get("DISCORD_TOKEN", "").strip()
STATUS = (
    os.environ.get("DISCORD_STATUS", "invisible").strip().lower() or "invisible"
)
CUSTOM_EMOJI_RAW = os.environ.get("DISCORD_CUSTOM_STATUS_EMOJI", "").strip()


def parse_custom_emoji(raw: str) -> tuple[str, str | None]:
    """Split a custom status emoji setting into (name, emoji_id).

    Accepts a unicode emoji (id None), "name", "name:id", "<:name:id>" or
    "<a:name:id>" for a custom server emoji.
    """
    value = raw.strip()
    if value.startswith("<") and value.endswith(">"):
        inner = value[1:-1]
        if inner.startswith(("a:", ":")):
            value = inner.split(":", 1)[1]
    if ":" in value:
        name, _, emoji_id = value.partition(":")
        if name and emoji_id.isdigit():
            return name, emoji_id
    return raw, None


CUSTOM_EMOJI, CUSTOM_EMOJI_ID = parse_custom_emoji(CUSTOM_EMOJI_RAW)
# An empty text is valid: the custom status is then the emoji alone.
CUSTOM_TEXT = os.environ.get("DISCORD_CUSTOM_STATUS_TEXT", "").strip()
# With no emoji and no text, there is no custom status and it is cleared.
HAS_CUSTOM = bool(CUSTOM_EMOJI or CUSTOM_TEXT)
# Fixed at start so the idle timer does not reset on every renewal.
IDLE_SINCE = int(time.time() * 1000)

# Optional "Playing ..." activity card. Text is the whole name shown after
# "Playing", for example "Roblox: 2 Player Obby".
PLAYING_NAME = os.environ.get("DISCORD_PLAYING", "").strip()

# Optional "Streaming" activity card (type 1) with a clickable link. Discord only
# shows the watch link when the url is a supported stream url; the daemon still
# sends it and logs what Discord answers.
STREAMING_URL = os.environ.get("DISCORD_STREAMING_URL", "").strip()
if STREAMING_URL and not STREAMING_URL.lower().startswith(("http://", "https://")):
    # Discord drops the activity when the url has no scheme.
    STREAMING_URL = ""
STREAMING_NAME = (
    os.environ.get("DISCORD_STREAMING_NAME", "").strip() or "watching"
)

# Optional "Listening to Spotify" activity. Real track data makes the card show
# the cover, the song, the artist and a moving progress bar. The daemon plays
# these tracks in a loop, in this order, and switches when a song ends.
SPOTIFY_ON = os.environ.get("DISCORD_SPOTIFY", "").strip().lower() in (
    "1",
    "on",
    "true",
    "yes",
)
SPOTIFY_TRACKS = [
    {
        "track_id": "7jtS87sNxeaMfONiQMhDOT",
        "title": "US",
        "artists": "Sidhu Moose Wala",
        "album": "Moosetape",
        "album_id": "3mL4404mOYuYg92wACePvX",
        "artist_ids": ["4PULA4EFzYTrxYvOVlwpiQ", "5cBFMoMgcAt03YL2r0tS25"],
        "image_id": "ab67616d0000b27391beeebe0b857ca08674b41f",
        "duration_ms": 230000,
    },
    {
        "track_id": "7Hl8OIUbxDOYlR2pUMGXfL",
        "title": "Chosen",
        "artists": "Sidhu Moose Wala, Sunny Malton",
        "album": "Sanu Aj Kal Shisha Bada Chhed Da",
        "album_id": "6NEY0TWgUtTrE2bjwLbzfY",
        "artist_ids": ["4PULA4EFzYTrxYvOVlwpiQ", "2ScEhgArBEdKyU4vNHSyiY"],
        "image_id": "ab67616d0000b273272f32a2e1ead91f7bfa7c43",
        "duration_ms": 264019,
    },
    {
        "track_id": "5dOOepMv3psX67DJAP5D6I",
        "title": "Attach",
        "artists": "Sidhu Moose Wala, Steel Banglez, Fredo",
        "album": "Attach",
        "album_id": "6DB7R2re4tUi2oak4SoLwV",
        "artist_ids": [
            "4PULA4EFzYTrxYvOVlwpiQ",
            "6k970rXaWAWVfWMjqWtFNI",
            "3rbtPd0NcvhO2AzMfzx90z",
        ],
        "image_id": "ab67616d0000b27363e5100d76fae3563d627f11",
        "duration_ms": 212720,
    },
]

# Public write-only report channel, so the settings answer can be read back
# without runtime logs. It carries only the status strings, never the token.
REPORT_URL = "https://ntfy.sh/dsc-presence-status-4b8e21d7"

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
last_settings_apply: float | None = None
SETTINGS_REAPPLY_SECONDS = 300.0
# Re-assert the status and custom status now and then, so they cannot drift.
REFRESH_SECONDS = 6 * 60 * 60


class FatalGatewayError(RuntimeError):
    pass


def activity_label(activities: list) -> str:
    if not activities:
        return "[]"
    parts = []
    for item in activities:
        times = item.get("timestamps") or {}
        pos = ""
        if times.get("start") and times.get("end"):
            elapsed = int(time.time()) - int(times["start"]) // 1000
            length = int(times["end"] - times["start"]) // 1000
            pos = f" at {max(0, elapsed)}s/{length}s"
        parts.append(
            f"[{item.get('type')}:{item.get('name')} - {item.get('details')} by "
            f"{item.get('state')}{pos}]"
        )
        if item.get("url"):
            parts[-1] = f"{parts[-1]} url={item['url']}"
    return ", ".join(parts)


def custom_status_label() -> str:
    emoji = (
        f"{CUSTOM_EMOJI}:{CUSTOM_EMOJI_ID}"
        if CUSTOM_EMOJI_ID
        else CUSTOM_EMOJI
    )
    if emoji and CUSTOM_TEXT:
        return f"{emoji} ({CUSTOM_TEXT})"
    return emoji or CUSTOM_TEXT or "(none)"


def make_spotify_activity(user_id: str | None, track: dict) -> dict:
    """Build the same Listening activity a real Spotify session sends.

    The song starts now and runs for its real length, so the time bar fills up
    and the next track is sent when the song ends.
    """
    duration = track["duration_ms"]
    start = int(time.time() * 1000)
    activity = {
        "type": 2,
        "name": "Spotify",
        "details": track["title"],
        "state": track["artists"],
        "timestamps": {"start": start, "end": start + duration},
        "sync_id": track["track_id"],
        "assets": {
            "large_image": f"spotify:{track['image_id']}",
            "large_text": track["album"],
        },
        "metadata": {
            "album_id": track["album_id"],
            "artist_ids": track["artist_ids"],
        },
        "flags": 48,
    }
    if user_id:
        activity["party"] = {"id": f"spotify:{user_id}"}
    return activity


def make_playing_activity() -> dict:
    """Build a game activity card that reads "Playing <name>"."""
    return {
        "type": 0,
        "name": PLAYING_NAME,
        "created_at": int(time.time() * 1000),
        "flags": 0,
    }


def make_streaming_activity() -> dict:
    """Build a Streaming activity card (type 1) that carries a url."""
    return {
        "type": 1,
        "name": STREAMING_NAME,
        "url": STREAMING_URL,
        "flags": 0,
    }


def presence_payload(activities: list | None = None) -> dict:
    """Status plus optional activity cards. The custom status is set by PATCH."""
    return {
        "status": STATUS,
        "afk": False,
        "since": IDLE_SINCE if STATUS == "idle" else 0,
        "activities": activities or [],
    }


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


def report(summary: str) -> None:
    """Publish the settings answer so it can be read without runtime logs."""
    request = urllib.request.Request(
        REPORT_URL,
        data=summary.encode("utf-8"),
        method="POST",
        headers={"Title": "dsc-presence settings", "User-Agent": "presence-daemon"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        response.read()


def safe_report(summary: str) -> None:
    """Report the answer, but never let the relay failure stop the daemon."""
    try:
        report(summary)
    except Exception:
        log.warning("report failed", exc_info=True)


def read_custom(
    settings: dict,
) -> tuple[str | None, str | None, str | None, str | None]:
    custom = settings.get("custom_status") or {}
    if not isinstance(custom, dict):
        return None, None, None, None
    text = custom.get("text") or None
    emoji = custom.get("emoji_name") or None
    emoji_id = str(custom.get("emoji_id") or "") or None
    expires = custom.get("expires_at") or None
    return text, emoji, emoji_id, expires


class Presence:
    def __init__(self) -> None:
        self.session_id: str | None = None
        self.resume_url = GATEWAY_URL
        self.seq: int | None = None
        self.ws = None
        self.acked = True
        self._heartbeat_task: asyncio.Task | None = None
        self.user_id: str | None = None
        self.last_presence_sent_at: float | None = None
        self.spotify_activity: dict | None = None
        self.track_index = 0

    def _spotify_seconds_left(self) -> float:
        """Seconds until the current song ends (at least 5, to stay polite)."""
        times = (self.spotify_activity or {}).get("timestamps") or {}
        end = times.get("end")
        if not end:
            return 5.0
        return max(5.0, end / 1000.0 - time.time())

    def _new_spotify_activity(self) -> dict:
        track = SPOTIFY_TRACKS[self.track_index % len(SPOTIFY_TRACKS)]
        return make_spotify_activity(self.user_id, track)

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
            refresh = asyncio.create_task(self._refresh(ws))
            rotate = (
                asyncio.create_task(self._rotate(ws)) if SPOTIFY_ON else None
            )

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
                    reason = (exc.rcvd.reason if exc.rcvd is not None else "") or ""
                    if code in FATAL_CLOSE_CODES:
                        raise FatalGatewayError(
                            f"{FATAL_CLOSE_CODES[code]} (close code {code})"
                        ) from exc
                    if (
                        self.last_presence_sent_at is not None
                        and time.monotonic() - self.last_presence_sent_at < 30
                    ):
                        detail = (
                            "gateway closed soon after presence send: "
                            f"code={code} reason={reason!r}"
                        )
                        log.error("%s", detail)
                        await asyncio.to_thread(safe_report, detail)
                    if code in (4007, 4009):
                        self._forget_session()
                    raise
            finally:
                task, self._heartbeat_task = self._heartbeat_task, None
                if task is not None:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                refresh.cancel()
                with suppress(asyncio.CancelledError):
                    await refresh
                if rotate is not None:
                    rotate.cancel()
                    with suppress(asyncio.CancelledError):
                        await rotate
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
            try:
                keep_going = await self._handle(ws, raw)
            except ConnectionClosed:
                raise
            except Exception:
                # One bad event must not end a session that still works.
                log.exception("one gateway event failed; keeping the session")
                continue
            if not keep_going:
                return

    async def _handle(self, ws, raw) -> bool:
        """Handle one gateway payload. Return False to end this session."""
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
            return False
        elif op == 9:  # invalid session
            resumable = bool(payload.get("d"))
            log.warning("invalid session (resumable=%s)", resumable)
            if not resumable:
                self._forget_session()
                await asyncio.sleep(random.uniform(1, 5))
            return False
        elif op == 0:
            event = payload.get("t")
            if event == "READY":
                data = payload["d"]
                self.session_id = data["session_id"]
                self.resume_url = data.get("resume_gateway_url", GATEWAY_URL)
                user = data.get("user", {})
                self.user_id = user.get("id")
                log.info(
                    "connected as %s (%s) with status %s, custom status %s",
                    user.get("username"),
                    user.get("id"),
                    STATUS,
                    custom_status_label(),
                )
                connected.set()
                if SPOTIFY_ON and not self.spotify_activity:
                    self.spotify_activity = self._new_spotify_activity()
                await self._push_presence(ws)
                self._schedule_settings()
            elif event == "RESUMED":
                log.info("session resumed")
                connected.set()
                await self._push_presence(ws)
                self._schedule_settings()
            elif event == "PRESENCE_UPDATE":
                await self._read_back_presence(payload.get("d") or {})
        return True

    async def _read_back_presence(self, data: dict) -> None:
        """Log Discord's own view of this account's presence when it arrives."""
        user = data.get("user") or {}
        if not self.user_id or user.get("id") != self.user_id:
            return
        activities = data.get("activities") or []
        names = []
        for item in activities:
            if isinstance(item, dict):
                names.append(f"{item.get('type')}:{item.get('name')}")
        summary = (
            f"own presence read back: status={data.get('status')}; "
            f"activities=[{', '.join(names)}]"
        )
        log.info("%s", summary)
        await asyncio.to_thread(safe_report, summary)

    async def _refresh(self, ws) -> None:
        """Renew the status and the custom status while the session stays up.

        The renewal repeats the same status and the same custom status with no
        expiry, so it cannot drop and no old text can come back. A long session
        never asks for the settings again by itself.
        """
        while True:
            await asyncio.sleep(REFRESH_SECONDS)
            if self.ws is not ws:
                return
            if SPOTIFY_ON and (
                not self.spotify_activity or self._spotify_seconds_left() <= 5.0
            ):
                self.spotify_activity = self._new_spotify_activity()
            try:
                await self._push_presence(ws)
            except ConnectionClosed:
                return
            except Exception:
                log.exception("presence renewal failed")
            try:
                await self._apply_settings()
            except Exception:
                log.exception("settings renewal failed")

    async def _rotate(self, ws) -> None:
        """Play the Spotify list in a loop: switch track when the song ends."""
        while True:
            # Wait until the first song has been sent (READY sets it).
            while not self.spotify_activity:
                await asyncio.sleep(0.5)
                if self.ws is not ws:
                    return
            await asyncio.sleep(self._spotify_seconds_left())
            if self.ws is not ws:
                return
            self.track_index = (self.track_index + 1) % len(SPOTIFY_TRACKS)
            self.spotify_activity = self._new_spotify_activity()
            try:
                await self._push_presence(ws)
            except ConnectionClosed:
                return
            except Exception:
                log.exception("spotify track switch failed")

    def _schedule_settings(self) -> None:
        """Set the account status now, and again after a long gap.

        A resume can drop the note attached to the session, so re-apply. A short
        guard keeps the settings endpoint from being called too often.
        """
        global last_settings_apply
        now = time.monotonic()
        if (
            last_settings_apply is not None
            and now - last_settings_apply < SETTINGS_REAPPLY_SECONDS
        ):
            return
        last_settings_apply = now
        asyncio.create_task(self._apply_settings())

    def _activities(self) -> list:
        items = []
        if STREAMING_URL:
            items.append(make_streaming_activity())
        if PLAYING_NAME:
            items.append(make_playing_activity())
        if self.spotify_activity:
            items.append(self.spotify_activity)
        return items

    async def _push_presence(self, ws) -> None:
        """Send the status with no activity card.

        Discord applies presence from IDENTIFY. Sending a PRESENCE_UPDATE after
        READY, RESUMED and on renewal keeps the status attached to the session.
        The custom status is set by the settings PATCH.
        """
        activities = list(self._activities())
        label = activity_label(activities)
        await ws.send(json.dumps({"op": 3, "d": presence_payload(activities)}))
        self.last_presence_sent_at = time.monotonic()
        log.info(
            "gateway presence sent: status=%s; activities=%s; "
            "custom status=%s",
            STATUS,
            label,
            custom_status_label(),
        )
        asyncio.create_task(self._confirm_presence(ws, label))

    async def _confirm_presence(self, ws, label: str) -> None:
        """Report that the gateway stayed open after the presence update."""
        await asyncio.sleep(2)
        if self.ws is not ws:
            return
        summary = (
            f"gateway presence sent: status={STATUS}; activities={label}; "
            f"custom status={custom_status_label()}; "
            f"gateway open 2s after send=yes"
        )
        log.info("%s", summary)
        await asyncio.to_thread(safe_report, summary)

    async def _apply_settings(self) -> None:
        """Set the status and the custom status on the account.

        A logged-in client keeps its own choice (for example Online) and can win
        over a gateway presence. PATCH /users/@me/settings stores the choice on
        the account. Only these two fields are sent: name, avatar, bio and
        connections are untouched. With no custom status configured, the
        existing custom status is cleared.
        """
        if HAS_CUSTOM and CUSTOM_EMOJI_ID:
            # A custom server emoji goes in emoji_id; the name travels with it.
            bodies = (
                (
                    "custom-emoji-and-text",
                    {
                        "status": STATUS,
                        "custom_status": {
                            "text": CUSTOM_TEXT,
                            "emoji_id": CUSTOM_EMOJI_ID,
                            "emoji_name": CUSTOM_EMOJI,
                            "expires_at": None,
                        },
                    },
                ),
            )
        elif HAS_CUSTOM:
            bodies = (
                (
                    "emoji-and-text",
                    {
                        "status": STATUS,
                        "custom_status": {
                            "text": CUSTOM_TEXT,
                            "emoji_name": CUSTOM_EMOJI,
                            "expires_at": None,
                        },
                    },
                ),
                (
                    "emoji-in-text",
                    {
                        "status": STATUS,
                        "custom_status": {
                            "text": f"{CUSTOM_EMOJI}{CUSTOM_TEXT}",
                            "emoji_name": None,
                            "expires_at": None,
                        },
                    },
                ),
            )
        else:
            bodies = (
                (
                    "clear-custom",
                    {"status": STATUS, "custom_status": None},
                ),
            )

        def call(method: str, payload: dict | None = None):
            data = json.dumps(payload).encode() if payload is not None else None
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
                return response.status, json.loads(response.read() or b"{}")

        code = None
        used = None
        refusal = ""
        for name, body in bodies:
            log.info("account settings PATCH (%s): status=%s", name, STATUS)
            try:
                code, _ = await asyncio.to_thread(call, "PATCH", body)
                used = name
                break
            except urllib.error.HTTPError as exc:
                detail = exc.read()[:300].decode("utf-8", "replace")
                log.error(
                    "account settings PATCH (%s) refused: HTTP %s %s",
                    name,
                    exc.code,
                    detail,
                )
                refusal = f"PATCH {name} HTTP {exc.code}: {detail}"
            except Exception as exc:
                log.exception("account settings PATCH (%s) failed", name)
                refusal = f"PATCH {name} failed: {type(exc).__name__}"

        if used is None:
            await asyncio.to_thread(
                safe_report,
                f"status not set; {refusal}".strip(),
            )
            return

        log.info("account settings PATCH answered HTTP %s", code)

        try:
            _, settings = await asyncio.to_thread(call, "GET")
        except Exception:
            log.exception("account settings read back failed")
            await asyncio.to_thread(
                safe_report, f"PATCH HTTP {code} ({used}); read back failed"
            )
            return

        read_status = settings.get("status")
        text, emoji, emoji_id, expires = read_custom(settings)
        log.info(
            "account settings read back: status=%r text=%r emoji=%r "
            "emoji_id=%r expires_at=%r",
            read_status,
            text,
            emoji,
            emoji_id,
            expires,
        )
        if HAS_CUSTOM and CUSTOM_EMOJI_ID:
            same_text = text in (CUSTOM_TEXT or None, None)
            emoji_ok = emoji_id == CUSTOM_EMOJI_ID and emoji in (
                CUSTOM_EMOJI,
                None,
            )
            custom_ok = same_text and expires is None and emoji_ok
        elif HAS_CUSTOM:
            emoji_only = f"{CUSTOM_EMOJI}{CUSTOM_TEXT}"
            same_text = text in (CUSTOM_TEXT or None, emoji_only)
            emoji_ok = emoji == CUSTOM_EMOJI or (
                emoji is None and text == emoji_only
            )
            custom_ok = same_text and expires is None and emoji_ok
        else:
            custom_ok = (
                text is None
                and emoji is None
                and emoji_id is None
                and expires is None
            )
        ok = read_status == STATUS and custom_ok
        summary = (
            f"PATCH HTTP {code} ({used}); status={read_status}; "
            f"text={text if text else '(none)'}; emoji={emoji}; "
            f"emoji_id={emoji_id}; expires_at={expires}; "
            f"custom_match={'yes' if custom_ok else 'no'}; "
            f"match={'yes' if ok else 'no'}"
        )
        if refusal:
            summary = f"{summary}; also {refusal}"
        await asyncio.to_thread(safe_report, summary)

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
        report("daemon started")
    except Exception:
        log.warning("startup report failed", exc_info=True)
    try:
        asyncio.run(Presence().run_forever())
    except KeyboardInterrupt:
        log.info("stopped")


if __name__ == "__main__":
    main()
