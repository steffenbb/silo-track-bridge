"""Silo's realtime events socket, authenticated with a user's API key."""

import json
import logging

import aiohttp

logger = logging.getLogger(__name__)

TIMEOUT = aiohttp.ClientTimeout(total=20)

# Close codes from Silo's realtime API (docs/realtime-api.md)
ACCESS_CHANGED = 4001
CREDENTIAL_INVALID = 4002
LIFETIME_ENDED = 4003
AUTHORITY_UNAVAILABLE = 4004


class RealtimeRefusedError(Exception):
    """Silo will not open a realtime connection for this key right now."""


class KeyRejectedError(Exception):
    """Silo no longer accepts the key; only a new key from the user helps."""


async def mint_ticket(session, user):
    """Return a single-use ticket for one events-socket handshake."""
    async with session.post(
        f"{user.silo_url}/api/v2/events/ws-ticket",
        headers={
            "Authorization": f"Bearer {user.api_key}",
            "X-Profile-Id": user.profile_id,
        },
        timeout=TIMEOUT,
    ) as response:
        if response.status == 401:  # noqa: PLR2004
            raise KeyRejectedError
        if response.status == 403:  # noqa: PLR2004
            body = await response.text()
            raise RealtimeRefusedError(body[:300])
        response.raise_for_status()
        return (await response.json())["ticket"]


async def listen(session, user, ticket, on_events):
    """Hold the events socket open, passing user_state events to on_events.

    Returns the close code when the connection ends.
    """
    ws_url = user.silo_url.replace("https://", "wss://", 1).replace(
        "http://",
        "ws://",
        1,
    )
    async with session.ws_connect(
        f"{ws_url}/api/v2/events/ws?channels=user_state",
        protocols=("silo.events.v2", f"silo.ticket.{ticket}"),
        heartbeat=30,
        timeout=aiohttp.ClientWSTimeout(ws_close=10),
    ) as ws:
        await ws.send_json({"type": "subscribe", "channels": ["user_state"]})
        async for message in ws:
            if message.type != aiohttp.WSMsgType.TEXT:
                break
            frame = json.loads(message.data)
            kind = frame.get("type")
            if kind == "event" and frame.get("channel") == "user_state":
                await on_events([frame])
            elif kind == "subscribed" and frame.get("rejected"):
                logger.warning("Silo rejected channels: %s", frame["rejected"])
            elif kind == "error":
                logger.warning("Silo socket error frame: %s", frame)
        return ws.close_code
