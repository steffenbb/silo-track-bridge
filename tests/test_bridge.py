import asyncio
import contextlib

import pytest

from bridge.main import Supervisor
from bridge.worker import KEY_REJECTED_MESSAGE, UserWorker

pytestmark = pytest.mark.asyncio


async def run_for(coroutine, seconds):
    """Run a never-ending coroutine for a while, then cancel it."""
    task = asyncio.create_task(coroutine)
    await asyncio.sleep(seconds)
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_realtime_relays_events_and_reconnects(
    world, session, silotrack, config, user
):
    """Events reach SiloTrack, and a lifetime close leads to a new ticket."""
    worker = UserWorker(user, session, silotrack, config)

    await run_for(worker.run(), 0.5)

    assert world.subscribes[0] == {"type": "subscribe", "channels": ["user_state"]}
    assert world.relayed[0]["data"]["content_id"] == "movie-tmdb-603"
    assert world.tickets_minted >= 2  # closed with 4003, then reconnected
    assert world.syncs  # caught up after connecting
    assert world.statuses == [""]  # cleared any old error once


async def test_refused_realtime_falls_back_to_polling(
    world, session, silotrack, config, user
):
    """When Silo refuses tickets, SiloTrack is asked to sync regularly."""
    world.ticket_status = 403
    worker = UserWorker(user, session, silotrack, config)

    await run_for(worker.run(), 0.3)

    assert worker.mode == "polling"
    assert len(world.syncs) >= 3
    assert world.relayed == []


async def test_rejected_key_is_reported(world, session, silotrack, config, user):
    """A key Silo refuses outright shows up as an error for the user."""
    world.ticket_status = 401
    worker = UserWorker(user, session, silotrack, config)

    await run_for(worker.run(), 0.2)

    assert worker.mode == "key rejected"
    assert world.statuses == [KEY_REJECTED_MESSAGE]


async def test_deleted_key_closes_for_good(world, session, silotrack, config, user):
    """A 4002 close means the key is gone; the user is told."""
    world.close_code = 4002
    worker = UserWorker(user, session, silotrack, config)

    await run_for(worker.run(), 0.3)

    assert KEY_REJECTED_MESSAGE in world.statuses
    # It waits the long retry interval (0.1s here) before trying the key again.
    assert world.tickets_minted <= 3


async def test_supervisor_follows_the_user_list(world, session, silotrack, config):
    """Workers start for new users, restart on a new key and stop on removal."""
    world.ticket_status = 403  # keep workers in the cheap polling mode
    supervisor = Supervisor(config, session, silotrack)

    await supervisor.refresh()
    first_worker, _ = supervisor.workers[1]
    assert "users" not in supervisor.status()
    assert supervisor.status(detailed=True)["users"]["alex"]["mode"] in {
        "starting",
        "polling",
    }

    world.users[0] = world.users[0] | {"silo_api_key": "sa_two"}
    await supervisor.refresh()
    assert supervisor.workers[1][0] is not first_worker

    world.users = []
    await supervisor.refresh()
    assert supervisor.workers == {}


async def test_worker_survives_a_timeout_while_polling(
    world, session, silotrack, config, user
):
    """A timed-out sync request (SiloTrack restarting) must not end the worker."""
    world.ticket_status = 403
    worker = UserWorker(user, session, silotrack, config)
    calls = 0
    real_request_sync = silotrack.request_sync

    async def flaky_request_sync(user_id):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError
        await real_request_sync(user_id)

    silotrack.request_sync = flaky_request_sync
    task = asyncio.create_task(worker.run())
    await asyncio.sleep(0.3)

    assert not task.done()
    assert len(world.syncs) >= 2  # kept polling after the timeout
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_supervisor_restarts_a_dead_worker(world, session, silotrack, config):
    """A worker task that ended is replaced on the next refresh."""
    world.ticket_status = 403
    supervisor = Supervisor(config, session, silotrack)
    await supervisor.refresh()
    dead_worker, dead_task = supervisor.workers[1]
    dead_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await dead_task

    await supervisor.refresh()

    new_worker, new_task = supervisor.workers[1]
    assert new_worker is not dead_worker
    assert not new_task.done()
    new_task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await new_task


async def test_secrets_omitted_from_repr(config, user):
    """Secrets must not appear in Config or SiloUser repr()."""
    assert config.bridge_secret not in repr(config)
    assert user.api_key not in repr(user)


async def test_invalid_user_id_and_silo_url_rejected(session, silotrack, user):
    """Non-int user_id and non-http(s) Silo URLs raise ClientError."""
    import aiohttp

    from bridge import silo

    with pytest.raises(aiohttp.ClientError):
        await silotrack.relay("../admin", [])
    with pytest.raises(aiohttp.ClientError):
        await silotrack.request_sync(True)

    bad_user = type(user)(
        user_id=1,
        username="alex",
        silo_url="ftp://example.com",
        api_key="sa_x",
        profile_id="p1",
    )
    with pytest.raises(aiohttp.ClientError):
        await silo.mint_ticket(session, bad_user)
    with pytest.raises(aiohttp.ClientError):
        await silo.listen(session, user, "bad ticket\r\n", lambda _e: None)


async def test_report_retries_after_transient_failure(session, silotrack, config, user):
    """A failed status report must not suppress future attempts to report the same error."""
    worker = UserWorker(user, session, silotrack, config)
    calls = []

    async def flaky_report(user_id, *, error):
        calls.append(error)
        return len(calls) > 1

    silotrack.report = flaky_report
    await worker._report("oops")
    assert worker._reported_error is None
    await worker._report("oops")
    assert worker._reported_error == "oops"
    assert calls == ["oops", "oops"]


async def test_relay_does_not_retry_client_400(session, silotrack, config, user):
    """Non-retryable 4xx responses abort relay immediately without sleeping."""
    import aiohttp
    from yarl import URL

    worker = UserWorker(user, session, silotrack, config)
    attempts = 0
    req_info = aiohttp.RequestInfo(
        url=URL("http://example.invalid/events"), method="POST", headers={}
    )

    async def bad_request(_user_id, _events):
        nonlocal attempts
        attempts += 1
        raise aiohttp.ClientResponseError(
            request_info=req_info, history=(), status=400, message="Bad Request"
        )

    silotrack.relay = bad_request
    await worker._relay([{"type": "event"}])
    assert attempts == 1


async def test_health_endpoint_gates_per_user_details(
    world, session, silotrack, config
):
    """GET / omits usernames without Bearer auth and includes them with Bearer auth."""
    import json

    from aiohttp.test_utils import TestServer

    from bridge.main import build_health_app

    world.ticket_status = 403
    supervisor = Supervisor(config, session, silotrack)
    await supervisor.refresh()
    health_server = TestServer(build_health_app(supervisor))
    await health_server.start_server()
    try:
        url = str(health_server.make_url("/"))

        async with session.get(url) as resp:
            assert resp.status == 200
            body = await resp.json()
        assert body["ok"] is True
        assert body["silotrack_reachable"] is True
        assert body["users_total"] == 1
        assert "users_connected" in body
        assert "users_polling" in body
        assert "users" not in body
        assert "alex" not in json.dumps(body)

        async with session.get(
            url, headers={"Authorization": "Bearer wrong-secret"}
        ) as resp:
            assert resp.status == 200
            wrong_body = await resp.json()
        assert "users" not in wrong_body

        async with session.get(url, headers={"Authorization": "Bearer nøgle"}) as resp:
            assert resp.status == 200
            non_ascii_body = await resp.json()
        assert "users" not in non_ascii_body

        async with session.get(
            url, headers={"Authorization": f"Bearer {config.bridge_secret}"}
        ) as resp:
            assert resp.status == 200
            authed_body = await resp.json()
        assert authed_body["ok"] is True
        assert "alex" in authed_body["users"]
        assert authed_body["users"]["alex"]["mode"] in {"starting", "polling"}
    finally:
        await supervisor.stop_all()
        await health_server.close()


async def test_rapid_and_unexpected_ws_disconnects_backoff(
    monkeypatch, session, silotrack, config, user
):
    """Rapid 4003 and unexpected close codes trigger exponential jittered backoff."""
    from dataclasses import replace

    from bridge import silo
    from bridge import worker as worker_mod

    fast_config = replace(config, max_backoff_seconds=1.0)
    monkeypatch.setattr(worker_mod, "RECONNECT_BASE_SECONDS", 0.05)
    monkeypatch.setattr(worker_mod, "STABLE_SESSION_SECONDS", 60.0)

    close_codes = iter([1006, 4003, None, 1000])
    sleeps = []

    async def fake_mint_ticket(_session, _user, **_kwargs):
        return "t1"

    async def fake_listen(_session, _user, _ticket, _on_events, on_connected=None):
        if on_connected is not None:
            await on_connected()
        try:
            return next(close_codes)
        except StopIteration:
            raise asyncio.CancelledError from None

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(silo, "mint_ticket", fake_mint_ticket)
    monkeypatch.setattr(silo, "listen", fake_listen)
    monkeypatch.setattr(worker_mod, "_sleep", fake_sleep)

    worker = UserWorker(user, session, silotrack, fast_config)
    with contextlib.suppress(asyncio.CancelledError):
        await worker.run()

    assert len(sleeps) == 4
    expected_bases = [0.05, 0.10, 0.20, 0.40]
    for actual, base in zip(sleeps, expected_bases, strict=True):
        assert base * 0.85 <= actual <= base * 1.15


async def test_stable_planned_close_uses_short_jittered_delay(
    monkeypatch, session, silotrack, config, user
):
    """A planned 4003 close after >= STABLE_SESSION_SECONDS resets backoff and jitters 1-5s."""
    from dataclasses import replace

    from bridge import silo
    from bridge import worker as worker_mod

    prod_backoff_config = replace(config, max_backoff_seconds=300.0)
    monkeypatch.setattr(worker_mod, "RECONNECT_BASE_SECONDS", 1.0)
    monkeypatch.setattr(worker_mod, "STABLE_SESSION_SECONDS", 0.0)

    calls = 0
    sleeps = []

    async def fake_mint_ticket(_session, _user, **_kwargs):
        return "t1"

    async def fake_listen(_session, _user, _ticket, _on_events, on_connected=None):
        nonlocal calls
        calls += 1
        if on_connected is not None:
            await on_connected()
        if calls <= 2:
            return 4003
        raise asyncio.CancelledError

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(silo, "mint_ticket", fake_mint_ticket)
    monkeypatch.setattr(silo, "listen", fake_listen)
    monkeypatch.setattr(worker_mod, "_sleep", fake_sleep)

    worker = UserWorker(user, session, silotrack, prod_backoff_config)
    with contextlib.suppress(asyncio.CancelledError):
        await worker.run()

    assert calls == 3
    assert len(sleeps) == 2
    assert all(1.0 <= delay <= 5.0 for delay in sleeps)


async def test_relay_queue_does_not_block_ws_reading(
    world, session, silotrack, config, user
):
    """Slow SiloTrack relays run in the background queue without blocking WS reads."""
    event_one = world.events_to_send[0]
    event_two = {
        **event_one,
        "data": {**event_one["data"], "content_id": "movie-tmdb-604"},
    }
    world.events_to_send = [event_one, event_two]

    first_started = asyncio.Event()
    release_relay = asyncio.Event()
    both_queued_while_blocked = False
    delivered = []

    worker = UserWorker(user, session, silotrack, config)

    async def slow_relay(_user_id, events):
        nonlocal both_queued_while_blocked
        if not first_started.is_set():
            first_started.set()
            await release_relay.wait()
        delivered.extend(events)

    silotrack.relay = slow_relay
    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(first_started.wait(), timeout=2.0)
        # While the first HTTP relay is blocked, the WS read loop must still read
        # and enqueue the second event into the worker's bounded queue.
        for _ in range(40):
            if worker._relay_queue.qsize() >= 1:
                both_queued_while_blocked = True
                break
            await asyncio.sleep(0.01)
        assert both_queued_while_blocked
        release_relay.set()
        for _ in range(40):
            if len(delivered) >= 2:
                break
            await asyncio.sleep(0.01)
        assert [e["data"]["content_id"] for e in delivered[:2]] == [
            "movie-tmdb-603",
            "movie-tmdb-604",
        ]
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    assert worker._relay_task is None
    assert worker._sync_task is None


async def test_realtime_connects_before_requesting_sync(
    monkeypatch, session, silotrack, config, user
):
    """request_sync runs only after ws_connect succeeds, and not if ws_connect fails."""
    import aiohttp

    from bridge import silo

    order = []

    async def fake_mint_ticket(_session, _user, **_kwargs):
        order.append("mint_ticket")
        return "t1"

    async def fake_request_sync(_user_id):
        order.append("request_sync")

    async def fake_report(_user_id, *, error):
        return True

    async def failing_listen(_session, _user, _ticket, _on_events, on_connected=None):
        order.append("ws_connect_fail")
        raise aiohttp.ClientError("handshake failed")

    monkeypatch.setattr(silo, "mint_ticket", fake_mint_ticket)
    monkeypatch.setattr(silo, "listen", failing_listen)
    silotrack.request_sync = fake_request_sync
    silotrack.report = fake_report

    worker = UserWorker(user, session, silotrack, config)
    with pytest.raises(aiohttp.ClientError):
        await worker._realtime()
    assert order == ["mint_ticket", "ws_connect_fail"]
    assert "request_sync" not in order

    order.clear()

    async def ok_listen(_session, _user, _ticket, _on_events, on_connected=None):
        order.append("ws_connect_ok")
        if on_connected is not None:
            await on_connected()
        await asyncio.sleep(0.01)
        return 4003

    monkeypatch.setattr(silo, "listen", ok_listen)
    await worker._realtime()
    await worker.stop()
    assert order == ["mint_ticket", "ws_connect_ok", "request_sync"]


async def test_allow_redirects_false_and_ws_max_msg_size(
    world, session, silotrack, config, user
):
    """API calls pass allow_redirects=False (rejecting 3xx) and WS uses 256 KiB cap."""
    import aiohttp
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    from bridge import silo
    from bridge.silotrack import SiloTrack

    recorded = []
    real_get = session.get
    real_post = session.post
    real_ws_connect = session.ws_connect

    def spy_get(url, **kwargs):
        recorded.append(("GET", str(url), kwargs.get("allow_redirects")))
        return real_get(url, **kwargs)

    def spy_post(url, **kwargs):
        recorded.append(("POST", str(url), kwargs.get("allow_redirects")))
        return real_post(url, **kwargs)

    async def spy_ws_connect(url, **kwargs):
        recorded.append(("WS", str(url), kwargs.get("max_msg_size")))
        return await real_ws_connect(url, **kwargs)

    session.get = spy_get
    session.post = spy_post
    session.ws_connect = spy_ws_connect

    await silotrack.connected_users()
    await silotrack.relay(1, [])
    await silotrack.request_sync(1)
    await silotrack.report(1, error="")
    ticket = await silo.mint_ticket(session, user)
    await silo.listen(session, user, ticket, lambda _events: asyncio.sleep(0))

    http_calls = [item for item in recorded if item[0] in {"GET", "POST"}]
    ws_calls = [item for item in recorded if item[0] == "WS"]
    assert len(http_calls) == 5
    assert all(allow_redirects is False for _, _, allow_redirects in http_calls)
    assert len(ws_calls) == 1
    assert ws_calls[0][2] == 262_144

    # Verify a 302 redirect is rejected rather than followed or silently accepted.
    async def redirect_handler(_request):
        raise web.HTTPFound("http://evil.invalid/steal")

    redirect_app = web.Application()
    redirect_app.router.add_get("/bridge/silo/users", redirect_handler)
    redirect_app.router.add_post("/api/v2/events/ws-ticket", redirect_handler)
    redirect_server = TestServer(redirect_app)
    await redirect_server.start_server()
    try:
        base = str(redirect_server.make_url("")).rstrip("/")
        redirect_client = SiloTrack(session, base, config.bridge_secret)
        with pytest.raises(aiohttp.ClientError):
            await redirect_client.connected_users()
        redirect_user = type(user)(
            user_id=1,
            username="alex",
            silo_url=base,
            api_key="sa_one",
            profile_id="p1",
        )
        with pytest.raises(aiohttp.ClientError):
            await silo.mint_ticket(session, redirect_user)
    finally:
        await redirect_server.close()


async def test_config_defaults_and_fallback_zero(monkeypatch):
    """Config.from_env uses reduced defaults and accepts FALLBACK_SYNC_SECONDS=0."""
    from bridge.config import Config

    for var in (
        "USERS_REFRESH_SECONDS",
        "FALLBACK_SYNC_SECONDS",
        "REALTIME_RETRY_SECONDS",
        "MAX_BACKOFF_SECONDS",
        "MIN_SYNC_COOLDOWN_SECONDS",
        "STARTUP_STAGGER_SECONDS",
    ):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("SILOTRACK_URL", "http://silotrack:8000")
    monkeypatch.setenv("SILO_BRIDGE_SECRET", "s3cr3t")

    cfg = Config.from_env()
    assert cfg.users_refresh_seconds == 300
    assert cfg.fallback_sync_seconds == 900
    assert cfg.min_sync_cooldown_seconds == 300
    assert cfg.startup_stagger_seconds == 30

    monkeypatch.setenv("FALLBACK_SYNC_SECONDS", "0")
    monkeypatch.setenv("MIN_SYNC_COOLDOWN_SECONDS", "0")
    monkeypatch.setenv("STARTUP_STAGGER_SECONDS", "0")
    cfg_zero = Config.from_env()
    assert cfg_zero.fallback_sync_seconds == 0
    assert cfg_zero.min_sync_cooldown_seconds == 0
    assert cfg_zero.startup_stagger_seconds == 0


async def test_fallback_sync_zero_disables_bridge_polling_syncs(
    monkeypatch, world, session, config, user
):
    """FALLBACK_SYNC_SECONDS=0 sleeps realtime_retry_seconds without firing /sync."""
    from dataclasses import replace

    from bridge import worker as worker_mod
    from bridge.silotrack import SiloTrack

    world.ticket_status = 403
    no_poll_config = replace(
        config, fallback_sync_seconds=0, realtime_retry_seconds=100.0
    )
    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)
        raise asyncio.CancelledError

    monkeypatch.setattr(worker_mod, "_sleep", fake_sleep)

    client = SiloTrack(
        session, no_poll_config.silotrack_url, no_poll_config.bridge_secret
    )
    worker = UserWorker(user, session, client, no_poll_config)
    with contextlib.suppress(asyncio.CancelledError):
        await worker.run()

    assert worker.mode == "polling"
    assert world.syncs == []
    assert len(sleeps) == 1
    assert 85.0 <= sleeps[0] <= 115.0


async def test_clean_4003_reconnect_skips_sync_when_downtime_short(
    monkeypatch, session, silotrack, config, user
):
    """Clean <10s 4003 rotations skip _schedule_sync even when cooldown is 0."""
    from dataclasses import replace

    from bridge import silo
    from bridge import worker as worker_mod

    now = [1000.0]
    monkeypatch.setattr(worker_mod, "_monotonic", lambda: now[0])
    sync_calls = []

    async def fake_mint_ticket(_session, _user, **_kwargs):
        return "t1"

    async def fake_report(_user_id, *, error):
        return True

    async def fake_request_sync(user_id):
        sync_calls.append((user_id, now[0]))

    async def fake_listen(_session, _user, _ticket, _on_events, on_connected=None):
        if on_connected is not None:
            await on_connected()
        await asyncio.sleep(0)
        return 4003

    monkeypatch.setattr(silo, "mint_ticket", fake_mint_ticket)
    monkeypatch.setattr(silo, "listen", fake_listen)
    silotrack.report = fake_report
    silotrack.request_sync = fake_request_sync

    worker = UserWorker(
        user, session, silotrack, replace(config, min_sync_cooldown_seconds=0)
    )
    # First connect -> syncs.
    await worker._realtime()
    await worker.stop()
    assert len(sync_calls) == 1

    # Immediate reconnect 2s after 4003 -> skipped.
    now[0] += 2.0
    await worker._realtime()
    await worker.stop()
    assert len(sync_calls) == 1

    # Reconnect 15s after 4003 -> downtime >= 10s, so it syncs.
    now[0] += 15.0
    await worker._realtime()
    await worker.stop()
    assert len(sync_calls) == 2


async def test_sync_cooldown_skips_reconnect_sync_until_elapsed(
    monkeypatch, session, silotrack, config, user
):
    """Non-4003 disconnects skip _schedule_sync while within MIN_SYNC_COOLDOWN_SECONDS."""
    from dataclasses import replace

    from bridge import silo
    from bridge import worker as worker_mod

    now = [1000.0]
    monkeypatch.setattr(worker_mod, "_monotonic", lambda: now[0])
    sync_calls = []

    async def fake_mint_ticket(_session, _user, **_kwargs):
        return "t1"

    async def fake_report(_user_id, *, error):
        return True

    async def fake_request_sync(user_id):
        sync_calls.append((user_id, now[0]))

    async def fake_listen(_session, _user, _ticket, _on_events, on_connected=None):
        if on_connected is not None:
            await on_connected()
        await asyncio.sleep(0)
        return 1006

    monkeypatch.setattr(silo, "mint_ticket", fake_mint_ticket)
    monkeypatch.setattr(silo, "listen", fake_listen)
    silotrack.report = fake_report
    silotrack.request_sync = fake_request_sync

    worker = UserWorker(
        user, session, silotrack, replace(config, min_sync_cooldown_seconds=300)
    )
    await worker._realtime()
    await worker.stop()
    assert len(sync_calls) == 1

    # 60s later (< 300s cooldown) -> skipped even though close code was 1006.
    now[0] += 60.0
    await worker._realtime()
    await worker.stop()
    assert len(sync_calls) == 1

    # 301s after first sync -> cooldown expired, sync runs again.
    now[0] += 241.0
    await worker._realtime()
    await worker.stop()
    assert len(sync_calls) == 2


async def test_60s_session_does_not_reset_backoff(
    monkeypatch, session, silotrack, config, user
):
    """STABLE_SESSION_SECONDS=300 prevents 60-90s proxy drops from resetting backoff."""
    from dataclasses import replace

    from bridge import silo
    from bridge import worker as worker_mod

    assert worker_mod.STABLE_SESSION_SECONDS == 300.0
    now = [100.0]
    monkeypatch.setattr(worker_mod, "_monotonic", lambda: now[0])
    monkeypatch.setattr(worker_mod, "RECONNECT_BASE_SECONDS", 1.0)

    sleeps = []
    calls = 0

    async def fake_mint_ticket(_session, _user, **_kwargs):
        return "t1"

    async def fake_listen(_session, _user, _ticket, _on_events, on_connected=None):
        nonlocal calls
        calls += 1
        if calls > 3:
            raise asyncio.CancelledError
        if on_connected is not None:
            await on_connected()
        now[0] += 75.0  # 75s session: below 300s stability threshold
        return 1006

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr(silo, "mint_ticket", fake_mint_ticket)
    monkeypatch.setattr(silo, "listen", fake_listen)
    monkeypatch.setattr(worker_mod, "_sleep", fake_sleep)

    worker = UserWorker(
        user, session, silotrack, replace(config, max_backoff_seconds=300.0)
    )
    with contextlib.suppress(asyncio.CancelledError):
        await worker.run()

    assert len(sleeps) == 3
    for actual, base in zip(sleeps, [1.0, 2.0, 4.0], strict=True):
        assert base * 0.85 <= actual <= base * 1.15


async def test_startup_stagger_spreads_workers(
    monkeypatch, world, session, silotrack, config
):
    """Supervisor spreads startup delays across STARTUP_STAGGER_SECONDS."""
    from dataclasses import replace

    world.users = [
        {
            "user_id": idx,
            "username": f"user{idx}",
            "silo_api_key": f"sa_{idx}",
            "silo_profile_id": f"p{idx}",
        }
        for idx in range(1, 6)
    ]

    recorded_delays = []

    async def fake_run(self, *, startup_delay=None):
        recorded_delays.append(startup_delay)
        await asyncio.sleep(60)

    monkeypatch.setattr(UserWorker, "run", fake_run)

    staggered_config = replace(config, startup_stagger_seconds=30.0)
    supervisor = Supervisor(staggered_config, session, silotrack)
    await supervisor.refresh()
    await asyncio.sleep(0)
    await supervisor.stop_all()

    assert len(recorded_delays) == 5
    assert all(0.0 <= d <= 30.0 for d in recorded_delays)
    # Stratified jitter spreads users into distinct 6s buckets across [0, 30].
    assert recorded_delays == sorted(recorded_delays)
    assert max(recorded_delays) - min(recorded_delays) > 12.0


async def test_event_batching_and_progress_coalescing(session, silotrack, config, user):
    """_relay_loop drains up to 50 events and coalesces consecutive progress frames."""

    def _progress(content_id, pos, *, stopped=False, profile_id="p1"):
        return {
            "type": "event",
            "channel": "user_state",
            "event": "user_state.changed",
            "data": {
                "profile_id": profile_id,
                "content_id": content_id,
                "change": "progress",
                "playback_stopped": stopped,
                "position": pos,
            },
        }

    def _watched(content_id, profile_id="p1"):
        return {
            "type": "event",
            "channel": "user_state",
            "event": "user_state.changed",
            "data": {
                "profile_id": profile_id,
                "content_id": content_id,
                "change": "watched",
            },
        }

    batches = []
    batch_received = asyncio.Event()

    async def capture_relay(_user_id, events):
        batches.append(events)
        if len(batches) >= 2:
            batch_received.set()

    silotrack.relay = capture_relay
    worker = UserWorker(user, session, silotrack, config)

    # Queue 55 items BEFORE starting _relay_loop: first batch drains 50, second drains 5.
    # First 50 items:
    # - 10 consecutive progress(stopped=False) for movie-1 -> collapses to pos=9
    # - 1 progress(stopped=True) for movie-1 -> kept
    # - 1 watched for movie-1 -> kept
    # - 5 consecutive progress(stopped=False) for movie-2 -> collapses to pos=4
    # - 33 distinct content progress(stopped=False) -> all 33 kept
    # Total in first batch: 1 + 1 + 1 + 1 + 33 = 37 frames in ONE relay call.
    for i in range(10):
        await worker._enqueue_events([_progress("movie-1", i, stopped=False)])
    await worker._enqueue_events([_progress("movie-1", 10, stopped=True)])
    await worker._enqueue_events([_watched("movie-1")])
    for i in range(5):
        await worker._enqueue_events([_progress("movie-2", i, stopped=False)])
    for i in range(33):
        await worker._enqueue_events([_progress(f"movie-extra-{i}", i, stopped=False)])
    # Remaining 5 items in second batch: consecutive progress(stopped=False) -> 1 frame.
    for i in range(5):
        await worker._enqueue_events([_progress("movie-tail", i, stopped=False)])

    relay_task = asyncio.create_task(worker._relay_loop())
    try:
        await asyncio.wait_for(batch_received.wait(), timeout=2.0)
    finally:
        relay_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await relay_task

    assert len(batches) == 2
    first_batch = batches[0]
    assert len(first_batch) == 37
    assert first_batch[0]["data"]["content_id"] == "movie-1"
    assert first_batch[0]["data"]["position"] == 9
    assert first_batch[0]["data"]["playback_stopped"] is False
    assert first_batch[1]["data"]["content_id"] == "movie-1"
    assert first_batch[1]["data"]["position"] == 10
    assert first_batch[1]["data"]["playback_stopped"] is True
    assert first_batch[2]["data"]["change"] == "watched"
    assert first_batch[3]["data"]["content_id"] == "movie-2"
    assert first_batch[3]["data"]["position"] == 4

    second_batch = batches[1]
    assert len(second_batch) == 1
    assert second_batch[0]["data"]["content_id"] == "movie-tail"
    assert second_batch[0]["data"]["position"] == 4


async def test_silo_429_retry_after_and_shared_cooldown(
    monkeypatch, world, session, config, user
):
    """Silo 429 Retry-After is clamped 1..600, honored in backoff, and shared across workers."""
    from bridge import silo
    from bridge import worker as worker_mod
    from bridge.silotrack import SiloTrack, SiloUser

    assert silo.parse_retry_after(None) is None
    assert silo.parse_retry_after("") is None
    assert silo.parse_retry_after("not-a-number") is None
    assert silo.parse_retry_after("-5") is None
    assert silo.parse_retry_after("0") == 1.0
    assert silo.parse_retry_after("42") == 42.0
    assert silo.parse_retry_after("9999") == 600.0

    now = [500.0]
    monkeypatch.setattr(silo, "_monotonic", lambda: now[0])
    monkeypatch.setattr(worker_mod, "_monotonic", lambda: now[0])

    world.ticket_status = 429
    world.ticket_headers = {"Retry-After": "45"}
    worker_sleeps = []

    async def fake_worker_sleep(delay):
        worker_sleeps.append(delay)
        raise asyncio.CancelledError

    monkeypatch.setattr(worker_mod, "_sleep", fake_worker_sleep)

    client = SiloTrack(session, config.silotrack_url, config.bridge_secret)
    worker_a = UserWorker(user, session, client, config)
    with contextlib.suppress(asyncio.CancelledError):
        await worker_a.run()

    assert worker_sleeps == [45.0]
    assert silo.get_rate_limit_state(session).remaining() == 45.0

    # Worker B sharing the same session waits out remaining cooldown before mint_ticket.
    now[0] += 10.0  # 35s remaining
    mint_called_at = []
    b_sleeps = []

    async def fake_b_sleep(delay):
        b_sleeps.append(delay)
        now[0] += delay

    async def spy_mint_ticket(_session, _user, **_kwargs):
        mint_called_at.append(now[0])
        raise asyncio.CancelledError

    monkeypatch.setattr(worker_mod, "_sleep", fake_b_sleep)
    monkeypatch.setattr(silo, "mint_ticket", spy_mint_ticket)

    user_b = SiloUser(
        user_id=2,
        username="sam",
        silo_url=user.silo_url,
        api_key="sa_two",
        profile_id="p2",
    )
    worker_b = UserWorker(user_b, session, client, config)
    with contextlib.suppress(asyncio.CancelledError):
        await worker_b.run()

    assert b_sleeps == [35.0]
    assert mint_called_at == [545.0]


async def test_silotrack_503_retry_after_honored_in_relay(
    monkeypatch, session, config, user
):
    """SiloTrack 503 with Retry-After is honored by UserWorker._relay()."""
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    from bridge import worker as worker_mod
    from bridge.silotrack import SiloTrack

    relay_attempts = 0
    relay_sleeps = []

    async def flaky_events_handler(_request):
        nonlocal relay_attempts
        relay_attempts += 1
        if relay_attempts == 1:
            return web.Response(status=503, headers={"Retry-After": "7"})
        return web.json_response({"queued": 1}, status=202)

    async def fake_relay_sleep(delay):
        relay_sleeps.append(delay)

    monkeypatch.setattr(worker_mod, "_sleep", fake_relay_sleep)

    retry_app = web.Application()
    retry_app.router.add_post("/bridge/silo/users/1/events", flaky_events_handler)
    retry_server = TestServer(retry_app)
    await retry_server.start_server()
    try:
        base = str(retry_server.make_url("")).rstrip("/")
        retry_client = SiloTrack(session, base, config.bridge_secret)
        relay_worker = UserWorker(user, session, retry_client, config)
        await relay_worker._relay([{"type": "event"}])
    finally:
        await retry_server.close()

    assert relay_attempts == 2
    assert relay_sleeps == [7.0]


async def test_http_semaphore_gates_http_calls(session, config, user):
    """Short-lived HTTP calls respect http_semaphore concurrency cap."""
    from aiohttp import web
    from aiohttp.test_utils import TestServer

    from bridge import silo
    from bridge.silotrack import SiloTrack, SiloUser

    in_flight = 0
    max_in_flight = 0

    async def slow_ok(_request):
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(0.03)
        in_flight -= 1
        return web.json_response({"ticket": "t1"}, status=200)

    app = web.Application()
    app.router.add_post("/api/v2/events/ws-ticket", slow_ok)
    app.router.add_post("/bridge/silo/users/1/sync", slow_ok)
    app.router.add_post("/bridge/silo/users/1/events", slow_ok)
    app.router.add_post("/bridge/silo/users/1/status", slow_ok)
    test_server = TestServer(app)
    await test_server.start_server()
    try:
        base = str(test_server.make_url("")).rstrip("/")
        sem = asyncio.Semaphore(2)
        client = SiloTrack(session, base, config.bridge_secret, http_semaphore=sem)
        local_user = SiloUser(
            user_id=1,
            username="alex",
            silo_url=base,
            api_key="sa_one",
            profile_id="p1",
        )
        await asyncio.gather(
            silo.mint_ticket(session, local_user, http_semaphore=sem),
            client.request_sync(1),
            client.relay(1, []),
            client.report(1, error=""),
            client.request_sync(1),
            silo.mint_ticket(session, local_user, http_semaphore=sem),
        )
    finally:
        await test_server.close()

    assert max_in_flight == 2
