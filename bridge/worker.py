"""One worker per connected user: realtime when Silo allows it, polling if not."""

import asyncio
import logging
import random
import time

import aiohttp

from bridge import silo

logger = logging.getLogger(__name__)

RECONNECT_BASE_SECONDS = 1.0
STABLE_SESSION_SECONDS = 60.0
JITTER_MIN = 0.85
JITTER_MAX = 1.15
RELAY_QUEUE_MAXSIZE = 256

# Shown on the user's SiloTrack Integrations page (the UI is Danish).
KEY_REJECTED_MESSAGE = (
    "Silo afviste API-nøglen. "
    "Afbryd forbindelsen, og forbind Silo igen med en ny nøgle."
)


class UserWorker:
    """Keeps one user's Silo watches flowing into SiloTrack."""

    def __init__(self, user, session, silotrack, config):
        """Prepare the worker; run() does the work."""
        self.user = user
        self.session = session
        self.silotrack = silotrack
        self.config = config
        self.mode = "starting"
        self.last_event_at = None
        self._reported_error = None
        self._relay_queue = asyncio.Queue(maxsize=RELAY_QUEUE_MAXSIZE)
        self._relay_task = None
        self._sync_task = None
        self._last_session_stable = False

    def _initial_backoff(self):
        return min(RECONNECT_BASE_SECONDS, self.config.max_backoff_seconds)

    def _jittered(self, seconds):
        return seconds * random.uniform(JITTER_MIN, JITTER_MAX)  # noqa: S311

    async def stop(self):
        """Cancel and await background relay and sync tasks."""
        tasks = []
        for attr in ("_relay_task", "_sync_task"):
            task = getattr(self, attr)
            if task is not None:
                task.cancel()
                tasks.append(task)
                setattr(self, attr, None)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def run(self):
        """Loop until cancelled: connect, listen, recover, repeat.

        Nothing but cancellation may end this loop: a worker that dies stops
        syncing its user without anyone noticing.
        """
        self._relay_task = asyncio.create_task(
            self._relay_loop(), name=f"relay-{self.user.user_id}"
        )
        backoff = self._initial_backoff()
        try:
            while True:
                self._last_session_stable = False
                try:
                    should_backoff, reset_backoff = await self._cycle()
                except asyncio.CancelledError:
                    raise
                except (aiohttp.ClientError, TimeoutError, OSError) as exc:
                    if self._last_session_stable:
                        backoff = self._initial_backoff()
                    delay = self._jittered(backoff)
                    logger.warning(
                        "Silo connection for %s failed: %s; retrying in %.1fs",
                        self.user.username,
                        exc,
                        delay,
                    )
                    self.mode = "reconnecting"
                except Exception:
                    if self._last_session_stable:
                        backoff = self._initial_backoff()
                    delay = self._jittered(backoff)
                    logger.exception("Worker for %s hit an error", self.user.username)
                    self.mode = "reconnecting"
                else:
                    if reset_backoff:
                        backoff = self._initial_backoff()
                    if not should_backoff:
                        continue
                    delay = self._jittered(backoff)
                    logger.info(
                        "Realtime for %s disconnected; reconnecting in %.1fs",
                        self.user.username,
                        delay,
                    )
                    self.mode = "reconnecting"
                await asyncio.sleep(delay)
                backoff = min(backoff * 2, self.config.max_backoff_seconds)
        finally:
            await self.stop()

    async def _cycle(self):
        """One round: realtime if Silo allows it, otherwise a stretch of polling.

        Returns (should_backoff, reset_backoff).
        """
        try:
            should_backoff, was_stable = await self._realtime()
        except silo.RealtimeRefusedError as refused:
            logger.info(
                "Realtime refused for %s (%r); polling instead",
                self.user.username,
                str(refused),
            )
            refused_realtime = True
        except silo.KeyRejectedError:
            logger.warning("Silo rejected the key of %s", self.user.username)
            refused_realtime = False
            self.mode = "key rejected"
            await self._report(KEY_REJECTED_MESSAGE)
            # Nothing to do until the user connects a new key, which restarts
            # this worker; check now and then in case it recovers.
            await asyncio.sleep(self.config.realtime_retry_seconds)
        else:
            return should_backoff, was_stable
        # Outside the except blocks, so a failure while polling is handled by
        # run() like any other instead of escaping it.
        if refused_realtime:
            await self._poll(self.config.realtime_retry_seconds)
        return False, True

    async def _realtime(self):
        ticket = await silo.mint_ticket(self.session, self.user)
        connected_at = None

        async def _on_connected():
            nonlocal connected_at
            connected_at = time.monotonic()
            self.mode = "realtime"
            await self._report("")
            logger.info("Realtime connected for %s", self.user.username)
            # Catch up on anything that happened while disconnected once live.
            self._schedule_sync()

        try:
            code = await silo.listen(
                self.session,
                self.user,
                ticket,
                self._enqueue_events,
                on_connected=_on_connected,
            )
        except Exception:
            if (
                connected_at is not None
                and time.monotonic() - connected_at >= STABLE_SESSION_SECONDS
            ):
                self._last_session_stable = True
            raise

        uptime = (time.monotonic() - connected_at) if connected_at is not None else 0.0
        was_stable = uptime >= STABLE_SESSION_SECONDS
        logger.info(
            "Realtime for %s closed with %s after %.1fs",
            self.user.username,
            code,
            uptime,
        )
        if code == silo.CREDENTIAL_INVALID:
            raise silo.KeyRejectedError
        if code == silo.AUTHORITY_UNAVAILABLE:
            msg = "Silo could not check the key"
            raise aiohttp.ClientError(msg)
        planned_close = code in (silo.ACCESS_CHANGED, silo.LIFETIME_ENDED)
        should_backoff = not (planned_close and was_stable)
        return should_backoff, was_stable

    def _schedule_sync(self):
        if self._sync_task is None or self._sync_task.done():
            self._sync_task = asyncio.create_task(
                self._request_sync(), name=f"sync-{self.user.user_id}"
            )

    async def _poll(self, duration):
        """Ask SiloTrack to catch up regularly for a while."""
        self.mode = "polling"
        await self._report("")
        deadline = time.monotonic() + duration
        while time.monotonic() < deadline:
            await self._request_sync()
            await asyncio.sleep(self.config.fallback_sync_seconds)

    async def _request_sync(self):
        try:
            await self.silotrack.request_sync(self.user.user_id)
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("Sync request for %s failed: %s", self.user.username, exc)

    async def _enqueue_events(self, events):
        self.last_event_at = time.time()
        try:
            self._relay_queue.put_nowait(events)
        except asyncio.QueueFull:
            # SiloTrack's periodic sync picks the watch up later.
            logger.warning(
                "Relay queue full for %s; dropping %d event(s)",
                self.user.username,
                len(events),
            )

    async def _relay_loop(self):
        while True:
            events = await self._relay_queue.get()
            try:
                await self._relay(events)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Relay loop for %s hit an error", self.user.username)
            finally:
                self._relay_queue.task_done()

    async def _relay(self, events):
        self.last_event_at = time.time()
        for attempt in range(3):
            try:
                await self.silotrack.relay(self.user.user_id, events)
            except (aiohttp.ClientError, TimeoutError) as exc:
                logger.warning("Relay for %s failed: %s", self.user.username, exc)
                if (
                    isinstance(exc, aiohttp.ClientResponseError)
                    and 400 <= exc.status < 500  # noqa: PLR2004
                    and exc.status not in (408, 429)
                ):
                    break
                if attempt < 2:  # noqa: PLR2004
                    await asyncio.sleep(2**attempt)
            else:
                return
        # SiloTrack's periodic sync picks the watch up later.
        logger.error("Dropped %d event(s) for %s", len(events), self.user.username)

    async def _report(self, error):
        if error != self._reported_error and await self.silotrack.report(
            self.user.user_id, error=error
        ):
            self._reported_error = error
