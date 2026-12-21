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
    world, session, trackhyggeren, config, user
):
    """Events reach TrackHyggeren, and a lifetime close leads to a new ticket."""
    worker = UserWorker(user, session, trackhyggeren, config)

    await run_for(worker.run(), 0.5)

    assert world.subscribes[0] == {"type": "subscribe", "channels": ["user_state"]}
    assert world.relayed[0]["data"]["content_id"] == "movie-tmdb-603"
    assert world.tickets_minted >= 2  # closed with 4003, then reconnected
    assert world.syncs  # caught up after connecting
    assert world.statuses == [""]  # cleared any old error once


async def test_refused_realtime_falls_back_to_polling(
    world, session, trackhyggeren, config, user
):
    """When Silo refuses tickets, TrackHyggeren is asked to sync regularly."""
    world.ticket_status = 403
    worker = UserWorker(user, session, trackhyggeren, config)

    await run_for(worker.run(), 0.3)

    assert worker.mode == "polling"
    assert len(world.syncs) >= 3
    assert world.relayed == []


async def test_rejected_key_is_reported(world, session, trackhyggeren, config, user):
    """A key Silo refuses outright shows up as an error for the user."""
    world.ticket_status = 401
    worker = UserWorker(user, session, trackhyggeren, config)

    await run_for(worker.run(), 0.2)

    assert worker.mode == "key rejected"
    assert world.statuses == [KEY_REJECTED_MESSAGE]


async def test_deleted_key_closes_for_good(world, session, trackhyggeren, config, user):
    """A 4002 close means the key is gone; the user is told."""
    world.close_code = 4002
    worker = UserWorker(user, session, trackhyggeren, config)

    await run_for(worker.run(), 0.3)

    assert KEY_REJECTED_MESSAGE in world.statuses
    # It waits the long retry interval (0.1s here) before trying the key again.
    assert world.tickets_minted <= 3


async def test_supervisor_follows_the_user_list(world, session, trackhyggeren, config):
    """Workers start for new users, restart on a new key and stop on removal."""
    world.ticket_status = 403  # keep workers in the cheap polling mode
    supervisor = Supervisor(config, session, trackhyggeren)

    await supervisor.refresh()
    first_worker, _ = supervisor.workers[1]
    assert supervisor.status()["users"]["alex"]["mode"] in {"starting", "polling"}

    world.users[0] = world.users[0] | {"silo_api_key": "sa_two"}
    await supervisor.refresh()
    assert supervisor.workers[1][0] is not first_worker

    world.users = []
    await supervisor.refresh()
    assert supervisor.workers == {}


async def test_worker_survives_a_timeout_while_polling(
    world, session, trackhyggeren, config, user
):
    """A timed-out sync request (TrackHyggeren restarting) must not end the worker."""
    world.ticket_status = 403
    worker = UserWorker(user, session, trackhyggeren, config)
    calls = 0
    real_request_sync = trackhyggeren.request_sync

    async def flaky_request_sync(user_id):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError
        await real_request_sync(user_id)

    trackhyggeren.request_sync = flaky_request_sync
    task = asyncio.create_task(worker.run())
    await asyncio.sleep(0.3)

    assert not task.done()
    assert len(world.syncs) >= 2  # kept polling after the timeout
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def test_supervisor_restarts_a_dead_worker(world, session, trackhyggeren, config):
    """A worker task that ended is replaced on the next refresh."""
    world.ticket_status = 403
    supervisor = Supervisor(config, session, trackhyggeren)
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


async def test_invalid_user_id_and_silo_url_rejected(session, trackhyggeren, user):
    """Non-int user_id and non-http(s) Silo URLs raise ClientError."""
    import aiohttp

    from bridge import silo

    with pytest.raises(aiohttp.ClientError):
        await trackhyggeren.relay("../admin", [])
    with pytest.raises(aiohttp.ClientError):
        await trackhyggeren.request_sync(True)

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


async def test_report_retries_after_transient_failure(
    session, trackhyggeren, config, user
):
    """A failed status report must not suppress future attempts to report the same error."""
    worker = UserWorker(user, session, trackhyggeren, config)
    calls = []

    async def flaky_report(user_id, *, error):
        calls.append(error)
        return len(calls) > 1

    trackhyggeren.report = flaky_report
    await worker._report("oops")
    assert worker._reported_error is None
    await worker._report("oops")
    assert worker._reported_error == "oops"
    assert calls == ["oops", "oops"]


async def test_relay_does_not_retry_client_400(session, trackhyggeren, config, user):
    """Non-retryable 4xx responses abort relay immediately without sleeping."""
    import aiohttp
    from yarl import URL

    worker = UserWorker(user, session, trackhyggeren, config)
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

    trackhyggeren.relay = bad_request
    await worker._relay([{"type": "event"}])
    assert attempts == 1

