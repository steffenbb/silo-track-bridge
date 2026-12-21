"""Silo's realtime events socket, authenticated with a user's API key."""

import asyncio
import json
import logging
import re
from urllib.parse import urlsplit, urlunsplit

import aiohttp

logger = logging.getLogger(__name__)

TIMEOUT = aiohttp.ClientTimeout(total=20)
WS_HANDSHAKE_TIMEOUT = 20
MAX_ERROR_BODY_BYTES = 1024
MAX_WS_MSG_SIZE = 262_144
_TICKET_RE = re.compile(r"^[A-Za-z0-9._~+-]+$")

# Close codes from Silo's realtime API (docs/realtime-api.md)
ACCESS_CHANGED = 4001
CREDENTIAL_INVALID = 4002
LIFETIME_ENDED = 4003
AUTHORITY_UNAVAILABLE = 4004


class RealtimeRefusedError(Exception):
    """Silo will not open a realtime connection for this key right now."""


class KeyRejectedError(Exception):
    """Silo no longer accepts the key; only a new key from the user helps."""


def _validate_http_url(raw_url):
    parsed = urlsplit((raw_url or "").strip())
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.query
        or parsed.fragment
    ):
        msg = f"Invalid Silo URL: {raw_url!r}"
        raise aiohttp.ClientError(msg)
    return parsed


def _ws_endpoint(raw_url):
    parsed = _validate_http_url(raw_url)
    ws_scheme = "wss" if parsed.scheme == "https" else "ws"
    base_path = parsed.path.rstrip("/")
    return urlunsplit(
        (
            ws_scheme,
            parsed.netloc,
            f"{base_path}/api/v2/events/ws",
            "channels=user_state",
            "",
        )
    )


async def mint_ticket(session, user):
    """Return a single-use ticket for one events-socket handshake."""
    _validate_http_url(user.silo_url)
    async with session.post(
        f"{user.silo_url}/api/v2/events/ws-ticket",
        headers={
            "Authorization": f"Bearer {user.api_key}",
            "X-Profile-Id": user.profile_id,
        },
        timeout=TIMEOUT,
        allow_redirects=False,
    ) as response:
        if response.status == 401:  # noqa: PLR2004
            raise KeyRejectedError
        if response.status == 403:  # noqa: PLR2004
            raw = await response.content.read(MAX_ERROR_BODY_BYTES)
            body = raw.decode("utf-8", errors="replace")[:300]
            raise RealtimeRefusedError(body)
        if 300 <= response.status < 400:  # noqa: PLR2004
            msg = f"Unexpected redirect from Silo ws-ticket (HTTP {response.status})"
            raise aiohttp.ClientError(msg)
        response.raise_for_status()
        try:
            payload = await response.json()
        except ValueError as exc:
            msg = f"Malformed JSON from ws-ticket: {exc}"
            raise aiohttp.ClientError(msg) from exc
        ticket = payload.get("ticket") if isinstance(payload, dict) else None
        if not isinstance(ticket, str) or not _TICKET_RE.match(ticket):
            msg = "Invalid WebSocket ticket returned by Silo"
            raise aiohttp.ClientError(msg)
        return ticket


async def listen(session, user, ticket, on_events, on_connected=None):
    """Hold the events socket open, passing user_state events to on_events.

    Calls on_connected (if provided) after the handshake and subscribe succeed.
    Returns the close code when the connection ends.
    """
    if not isinstance(ticket, str) or not _TICKET_RE.match(ticket):
        msg = "Invalid WebSocket ticket"
        raise aiohttp.ClientError(msg)
    ws_url = _ws_endpoint(user.silo_url)
    async with asyncio.timeout(WS_HANDSHAKE_TIMEOUT):
        ws = await session.ws_connect(
            ws_url,
            protocols=("silo.events.v2", f"silo.ticket.{ticket}"),
            heartbeat=30,
            timeout=aiohttp.ClientWSTimeout(ws_close=10),
            max_msg_size=MAX_WS_MSG_SIZE,
        )
    async with ws:
        await ws.send_json({"type": "subscribe", "channels": ["user_state"]})
        if on_connected is not None:
            await on_connected()
        async for message in ws:
            if message.type == aiohttp.WSMsgType.ERROR:
                raise ws.exception() or aiohttp.ClientError("WebSocket error")
            if message.type != aiohttp.WSMsgType.TEXT:
                break
            try:
                frame = json.loads(message.data)
            except ValueError:
                logger.warning("Ignoring non-JSON Silo frame")
                continue
            if not isinstance(frame, dict):
                logger.warning("Ignoring non-object Silo frame")
                continue
            kind = frame.get("type")
            if kind == "event" and frame.get("channel") == "user_state":
                await on_events([frame])
            elif kind == "subscribed" and frame.get("rejected"):
                logger.warning(
                    "Silo rejected channels: %s", repr(frame["rejected"])[:300]
                )
            elif kind == "error":
                logger.warning("Silo socket error frame: %s", repr(frame)[:500])
        return ws.close_code
