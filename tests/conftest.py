"""A fake server that plays both Silo and SiloTrack."""

import asyncio

import aiohttp
import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestServer

from bridge.config import Config
from bridge.silotrack import SiloTrack, SiloUser

SECRET = "bridge-secret"  # noqa: S105


class FakeWorld:
    """Records what the bridge sent and decides how the fake Silo answers."""

    def __init__(self):
        """Start with one user and a Silo that allows realtime."""
        self.users = [
            {
                "user_id": 1,
                "username": "alex",
                "silo_api_key": "sa_one",
                "silo_profile_id": "p1",
            },
        ]
        self.ticket_status = 200
        self.ticket_headers = {}
        self.close_code = 4003
        self.events_to_send = [
            {
                "type": "event",
                "channel": "user_state",
                "event": "user_state.changed",
                "timestamp": "2026-11-30T20:00:00Z",
                "data": {
                    "profile_id": "p1",
                    "content_id": "movie-tmdb-603",
                    "change": "progress",
                    "playback_stopped": True,
                },
            },
        ]
        self.tickets_minted = 0
        self.subscribes = []
        self.relayed = []
        self.relay_batches = []
        self.syncs = []
        self.statuses = []
        self.relayed_event = asyncio.Event()

    def app(self):
        """Build the aiohttp app with every route the bridge uses."""
        app = web.Application()
        app.router.add_get("/bridge/silo/users", self.list_users)
        app.router.add_post("/bridge/silo/users/{id}/events", self.relay)
        app.router.add_post("/bridge/silo/users/{id}/sync", self.sync)
        app.router.add_post("/bridge/silo/users/{id}/status", self.status)
        app.router.add_post("/api/v2/events/ws-ticket", self.ticket)
        app.router.add_get("/api/v2/events/ws", self.socket)
        return app

    def _authorized(self, request):
        return request.headers.get("Authorization") == f"Bearer {SECRET}"

    async def list_users(self, request):
        if not self._authorized(request):
            return web.Response(status=401)
        silo_url = str(request.url.origin())
        return web.json_response({"silo_url": silo_url, "users": self.users})

    async def relay(self, request):
        assert self._authorized(request)
        batch = (await request.json())["events"]
        self.relay_batches.append(batch)
        self.relayed.extend(batch)
        self.relayed_event.set()
        return web.json_response({"queued": len(batch)}, status=202)

    async def sync(self, request):
        assert self._authorized(request)
        self.syncs.append(int(request.match_info["id"]))
        return web.Response(status=202)

    async def status(self, request):
        assert self._authorized(request)
        self.statuses.append((await request.json())["error"])
        return web.Response(status=204)

    async def ticket(self, request):
        assert request.headers["Authorization"].startswith("Bearer ")
        assert request.headers["X-Profile-Id"]
        if self.ticket_status != 200:
            return web.Response(
                status=self.ticket_status,
                text="refused",
                headers=self.ticket_headers,
            )
        self.tickets_minted += 1
        return web.json_response(
            {
                "ticket": f"t{self.tickets_minted}",
                "expires_in": 30,
                "max_connection_seconds": 14400,
                "protocol": "silo.events.v2",
            }
        )

    async def socket(self, request):
        ws = web.WebSocketResponse(protocols=("silo.events.v2",))
        offered = [
            p.strip() for p in request.headers["Sec-WebSocket-Protocol"].split(",")
        ]
        assert offered[0] == "silo.events.v2"
        assert offered[1].startswith("silo.ticket.t")
        await ws.prepare(request)
        await ws.send_json(
            {"type": "hello", "schema_version": 1, "available_channels": ["user_state"]}
        )
        self.subscribes.append(await ws.receive_json(timeout=5))
        await ws.send_json({"type": "subscribed", "channels": ["user_state"]})
        for event in self.events_to_send:
            await ws.send_json(event)
        await asyncio.sleep(0.05)
        await ws.close(code=self.close_code, message=b"closing")
        return ws


@pytest.fixture
def world():
    return FakeWorld()


@pytest_asyncio.fixture
async def server(world):
    test_server = TestServer(world.app())
    await test_server.start_server()
    yield test_server
    await test_server.close()


@pytest_asyncio.fixture
async def session():
    async with aiohttp.ClientSession() as client_session:
        yield client_session


@pytest.fixture
def config(server):
    return Config(
        silotrack_url=str(server.make_url("")).rstrip("/"),
        bridge_secret=SECRET,
        users_refresh_seconds=0.05,
        fallback_sync_seconds=0.02,
        realtime_retry_seconds=0.1,
        max_backoff_seconds=0.05,
        min_sync_cooldown_seconds=0,
        startup_stagger_seconds=0,
    )


@pytest.fixture
def silotrack(session, config):
    return SiloTrack(session, config.silotrack_url, config.bridge_secret)


@pytest.fixture
def user(server):
    return SiloUser(
        user_id=1,
        username="alex",
        silo_url=str(server.make_url("")).rstrip("/"),
        api_key="sa_one",
        profile_id="p1",
    )
