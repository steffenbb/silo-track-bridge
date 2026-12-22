"""Silo's realtime events socket, authenticated with a user's API key."""

import asyncio
import contextlib
import json
import logging
import re
import time
import weakref
from urllib.parse import urlsplit, urlunsplit

import aiohttp

logger = logging.getLogger(__name__)

_monotonic = time.monotonic
_sleep = asyncio.sleep

TIMEOUT = aiohttp.ClientTimeout(total=20)
WS_HANDSHAKE_TIMEOUT = 20
MAX_ERROR_BODY_BYTES = 1024
MAX_WS_MSG_SIZE = 262_144
MIN_RETRY_AFTER_SECONDS = 1.0
MAX_RETRY_AFTER_SECONDS = 600.0
DEFAULT_429_COOLDOWN_SECONDS = 30.0
HTTP_REDIRECT_MIN = 300
HTTP_REDIRECT_MAX = 400
HTTP_UNAUTHORIZED = 401
HTTP_FORBIDDEN = 403
HTTP_TOO_MANY_REQUESTS = 429
HTTP_SERVICE_UNAVAILABLE = 503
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


class RateLimitedError(aiohttp.ClientError):
    """HTTP 429 or 503 response carrying an optional parsed Retry-After delay."""

    def __init__(self, message, *, status, retry_after=None):
        """Record the HTTP status and clamped Retry-After seconds (if provided)."""
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


def parse_retry_after(header_value):
    """Parse an integer Retry-After header (seconds), clamped to 1..600."""
    if header_value is None:
        return None
    raw = str(header_value).strip()
    if not raw:
        return None
    try:
        seconds = int(raw)
    except ValueError:
        return None
    if seconds < 0:
        return None
    return float(max(MIN_RETRY_AFTER_SECONDS, min(MAX_RETRY_AFTER_SECONDS, seconds)))


class SiloRateLimitState:
    """Shared Silo HTTP 429 cooldown timestamp across workers on a session."""

    def __init__(self):
        """Start with no active cooldown."""
        self.cooldown_until = 0.0

    def record_cooldown(self, seconds):
        """Extend the shared cooldown window by at least `seconds` from now."""
        until = _monotonic() + max(0.0, float(seconds))
        self.cooldown_until = max(self.cooldown_until, until)
        return self.cooldown_until

    def remaining(self):
        """Return seconds remaining in the shared cooldown window."""
        return max(0.0, self.cooldown_until - _monotonic())


_SESSION_RATE_LIMITS: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()


def get_rate_limit_state(session):
    """Return the shared SiloRateLimitState associated with `session`."""
    try:
        state = _SESSION_RATE_LIMITS.get(session)
    except TypeError:
        return SiloRateLimitState()
    if state is None:
        state = SiloRateLimitState()
        _SESSION_RATE_LIMITS[session] = state
    return state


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


def _raise_rate_limit(session, status, headers, label, *, cause=None):
    retry_after = parse_retry_after(headers.get("Retry-After"))
    if status == HTTP_TOO_MANY_REQUESTS:
        get_rate_limit_state(session).record_cooldown(
            retry_after if retry_after is not None else DEFAULT_429_COOLDOWN_SECONDS
        )
    msg = f"Silo {label} returned HTTP {status}"
    err = RateLimitedError(msg, status=status, retry_after=retry_after)
    if cause is not None:
        raise err from cause
    raise err


async def mint_ticket(session, user, *, http_semaphore=None):
    """Return a single-use ticket for one events-socket handshake."""
    _validate_http_url(user.silo_url)
    state = get_rate_limit_state(session)
    while True:
        remaining = state.remaining()
        if remaining <= 0:
            break
        logger.info("Waiting %.1fs for shared Silo 429 cooldown", remaining)
        await _sleep(remaining)

    slot = http_semaphore if http_semaphore is not None else contextlib.nullcontext()
    async with (
        slot,
        session.post(
            f"{user.silo_url}/api/v2/events/ws-ticket",
            headers={
                "Authorization": f"Bearer {user.api_key}",
                "X-Profile-Id": user.profile_id,
            },
            timeout=TIMEOUT,
            allow_redirects=False,
        ) as response,
    ):
        if response.status == HTTP_UNAUTHORIZED:
            raise KeyRejectedError
        if response.status == HTTP_FORBIDDEN:
            raw = await response.content.read(MAX_ERROR_BODY_BYTES)
            body = raw.decode("utf-8", errors="replace")[:300]
            raise RealtimeRefusedError(body)
        if response.status in (HTTP_TOO_MANY_REQUESTS, HTTP_SERVICE_UNAVAILABLE):
            _raise_rate_limit(session, response.status, response.headers, "ws-ticket")
        if HTTP_REDIRECT_MIN <= response.status < HTTP_REDIRECT_MAX:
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
    try:
        async with asyncio.timeout(WS_HANDSHAKE_TIMEOUT):
            ws = await session.ws_connect(
                ws_url,
                protocols=("silo.events.v2", f"silo.ticket.{ticket}"),
                heartbeat=30,
                timeout=aiohttp.ClientWSTimeout(ws_close=10),
                max_msg_size=MAX_WS_MSG_SIZE,
            )
    except aiohttp.WSServerHandshakeError as exc:
        if exc.status in (HTTP_TOO_MANY_REQUESTS, HTTP_SERVICE_UNAVAILABLE):
            _raise_rate_limit(
                session,
                exc.status,
                exc.headers or {},
                "WebSocket handshake",
                cause=exc,
            )
        raise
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
