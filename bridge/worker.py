"""One worker per connected user: realtime when Silo allows it, polling if not."""

import asyncio
import logging
import random
import time

import aiohttp

from bridge import silo

logger = logging.getLogger(__name__)

_monotonic = time.monotonic
_sleep = asyncio.sleep

RECONNECT_BASE_SECONDS = 1.0
STABLE_SESSION_SECONDS = 300.0
PLANNED_RECONNECT_MIN_SECONDS = 1.0
PLANNED_RECONNECT_MAX_SECONDS = 5.0
CLEAN_RECONNECT_DOWNTIME_SECONDS = 10.0
JITTER_MIN = 0.85
JITTER_MAX = 1.15
RELAY_QUEUE_MAXSIZE = 256
RELAY_BATCH_MAX_SIZE = 50
RELAY_MAX_ATTEMPTS = 3
HTTP_CLIENT_ERROR_MIN = 400
HTTP_CLIENT_ERROR_MAX = 500
RETRYABLE_CLIENT_STATUSES = (408, 429)

# Shown on the user's SiloTrack Integrations page (the UI is Danish).
KEY_REJECTED_MESSAGE = (
    "Silo afviste API-nøglen. "
    "Afbryd forbindelsen, og forbind Silo igen med en ny nøgle."
)


def _progress_coalesce_key(frame):
    if not isinstance(frame, dict):
        return None
    data = frame.get("data")
    if not isinstance(data, dict):
        return None
    if data.get("change") != "progress" or data.get("playback_stopped") is not False:
        return None
    profile_id = data.get("profile_id")
    content_id = data.get("content_id")
    if profile_id is None or content_id is None:
        return None
    return (profile_id, content_id)


def _coalesce_events(events):
    """Collapse consecutive in-progress frames for the same (profile_id, content_id)."""
    coalesced = []
    prev_key = None
    for frame in events:
        key = _progress_coalesce_key(frame)
        if key is not None and key == prev_key:
            coalesced[-1] = frame
        else:
            coalesced.append(frame)
            prev_key = key
    return coalesced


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
        self.last_sync_at = None
        self.last_close_code = None
        self.last_disconnected_at = None
        self._reported_error = None
        self._relay_queue = asyncio.Queue(maxsize=RELAY_QUEUE_MAXSIZE)
        self._relay_task = None
        self._sync_task = None
        self._last_session_stable = False
        self._http_semaphore = getattr(silotrack, "http_semaphore", None)
        self._rate_limit_state = silo.get_rate_limit_state(session)

    def _initial_backoff(self):
        return min(RECONNECT_BASE_SECONDS, self.config.max_backoff_seconds)

    def _jittered(self, seconds):
        return seconds * random.uniform(JITTER_MIN, JITTER_MAX)  # noqa: S311

    def _planned_reconnect_delay(self):
        high = min(PLANNED_RECONNECT_MAX_SECONDS, self.config.max_backoff_seconds)
        if high <= 0:
            return 0.0
        low = min(PLANNED_RECONNECT_MIN_SECONDS, high * 0.2)
        return random.uniform(low, high)  # noqa: S311

    def _should_sync_on_connect(self, now):
        if (
            self.last_close_code == silo.LIFETIME_ENDED
            and self.last_disconnected_at is not None
            and now - self.last_disconnected_at < CLEAN_RECONNECT_DOWNTIME_SECONDS
        ):
            return False
        cooldown = self.config.min_sync_cooldown_seconds
        return not (
            cooldown > 0
            and self.last_sync_at is not None
            and now - self.last_sync_at < cooldown
        )

    async def _wait_for_silo_cooldown(self):
        while True:
            remaining = self._rate_limit_state.remaining()
            if remaining <= 0:
                return
            self.mode = "reconnecting"
            logger.info(
                "Waiting %.1fs for shared Silo 429 cooldown before reconnecting %s",
                remaining,
                self.user.username,
            )
            await _sleep(remaining)

    def _error_retry_delay(self, exc, backoff):
        if isinstance(exc, silo.RateLimitedError):
            delay = (
                exc.retry_after
                if exc.retry_after is not None
                else max(self._jittered(backoff), self._rate_limit_state.remaining())
            )
            logger.warning(
                "Silo rate-limited %s (HTTP %s); retrying in %.1fs",
                self.user.username,
                exc.status,
                delay,
            )
            return delay
        delay = self._jittered(backoff)
        if isinstance(exc, aiohttp.ClientError | TimeoutError | OSError):
            logger.warning(
                "Silo connection for %s failed: %s; retrying in %.1fs",
                self.user.username,
                exc,
                delay,
            )
        else:
            logger.exception("Worker for %s hit an error", self.user.username)
        return delay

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

    async def run(self, *, startup_delay=None):
        """Loop until cancelled: connect, listen, recover, repeat.

        Nothing but cancellation may end this loop: a worker that dies stops
        syncing its user without anyone noticing.
        """
        if startup_delay is None:
            stagger = self.config.startup_stagger_seconds
            startup_delay = random.uniform(0.0, stagger) if stagger > 0 else 0.0  # noqa: S311
        self._relay_task = asyncio.create_task(
            self._relay_loop(), name=f"relay-{self.user.user_id}"
        )
        backoff = self._initial_backoff()
        try:
            if startup_delay > 0:
                await _sleep(startup_delay)
            while True:
                self._last_session_stable = False
                try:
                    outcome, reset_backoff = await self._cycle()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self._last_session_stable:
                        backoff = self._initial_backoff()
                    delay = self._error_retry_delay(exc, backoff)
                    self.mode = "reconnecting"
                else:
                    if reset_backoff:
                        backoff = self._initial_backoff()
                    if outcome == "continue":
                        continue
                    if outcome == "planned":
                        delay = self._planned_reconnect_delay()
                        if delay > 0:
                            logger.info(
                                "Realtime for %s closed cleanly; reconnecting in %.1fs",
                                self.user.username,
                                delay,
                            )
                            self.mode = "reconnecting"
                            await _sleep(delay)
                        continue
                    delay = self._jittered(backoff)
                    logger.info(
                        "Realtime for %s disconnected; reconnecting in %.1fs",
                        self.user.username,
                        delay,
                    )
                    self.mode = "reconnecting"
                await _sleep(delay)
                backoff = min(backoff * 2, self.config.max_backoff_seconds)
        finally:
            await self.stop()

    async def _cycle(self):
        """One round: realtime if Silo allows it, otherwise a stretch of polling.

        Returns (outcome, reset_backoff).
        """
        try:
            outcome, was_stable = await self._realtime()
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
            await _sleep(self._jittered(self.config.realtime_retry_seconds))
        else:
            return outcome, was_stable
        # Outside the except blocks, so a failure while polling is handled by
        # run() like any other instead of escaping it.
        if refused_realtime:
            await self._poll(self._jittered(self.config.realtime_retry_seconds))
        return "continue", True

    async def _realtime(self):
        await self._wait_for_silo_cooldown()
        ticket = await silo.mint_ticket(
            self.session,
            self.user,
            http_semaphore=self._http_semaphore,
        )
        connected_at = None

        async def _on_connected():
            nonlocal connected_at
            now = _monotonic()
            connected_at = now
            self.mode = "realtime"
            await self._report("")
            logger.info("Realtime connected for %s", self.user.username)
            # Catch up on anything that happened while disconnected once live,
            # skipping clean short 4003 rotations and respecting sync cooldown.
            if self._should_sync_on_connect(now):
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
            if connected_at is not None:
                now = _monotonic()
                self.last_close_code = None
                self.last_disconnected_at = now
                if now - connected_at >= STABLE_SESSION_SECONDS:
                    self._last_session_stable = True
            raise

        now = _monotonic()
        uptime = (now - connected_at) if connected_at is not None else 0.0
        self.last_close_code = code
        if connected_at is not None:
            self.last_disconnected_at = now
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
        outcome = "planned" if (planned_close and was_stable) else "backoff"
        return outcome, was_stable

    def _schedule_sync(self):
        if self._sync_task is None or self._sync_task.done():
            self._sync_task = asyncio.create_task(
                self._request_sync(), name=f"sync-{self.user.user_id}"
            )

    async def _poll(self, duration):
        """Ask SiloTrack to catch up regularly for a while."""
        self.mode = "polling"
        await self._report("")
        if self.config.fallback_sync_seconds <= 0:
            await _sleep(duration)
            return
        deadline = _monotonic() + duration
        while _monotonic() < deadline:
            retry_after = await self._request_sync()
            remaining = deadline - _monotonic()
            if remaining <= 0:
                break
            sleep_for = self._jittered(self.config.fallback_sync_seconds)
            if retry_after is not None:
                sleep_for = max(sleep_for, retry_after)
            await _sleep(min(sleep_for, remaining))

    async def _request_sync(self):
        try:
            await self.silotrack.request_sync(self.user.user_id)
        except silo.RateLimitedError as exc:
            logger.warning(
                "Sync request for %s rate-limited (HTTP %s): %s",
                self.user.username,
                exc.status,
                exc,
            )
            return exc.retry_after
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("Sync request for %s failed: %s", self.user.username, exc)
            return None
        else:
            self.last_sync_at = _monotonic()
            return None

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
            first = await self._relay_queue.get()
            items_popped = 1
            batch = list(first)
            while (
                items_popped < RELAY_BATCH_MAX_SIZE
                and len(batch) < RELAY_BATCH_MAX_SIZE
            ):
                try:
                    more = self._relay_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                items_popped += 1
                batch.extend(more)
            try:
                coalesced = _coalesce_events(batch)
                if coalesced:
                    await self._relay(coalesced)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Relay loop for %s hit an error", self.user.username)
            finally:
                for _ in range(items_popped):
                    self._relay_queue.task_done()

    async def _relay(self, events):
        self.last_event_at = time.time()
        for attempt in range(RELAY_MAX_ATTEMPTS):
            try:
                await self.silotrack.relay(self.user.user_id, events)
            except (aiohttp.ClientError, TimeoutError) as exc:
                logger.warning("Relay for %s failed: %s", self.user.username, exc)
                if (
                    isinstance(exc, aiohttp.ClientResponseError)
                    and HTTP_CLIENT_ERROR_MIN <= exc.status < HTTP_CLIENT_ERROR_MAX
                    and exc.status not in RETRYABLE_CLIENT_STATUSES
                ):
                    break
                if attempt < RELAY_MAX_ATTEMPTS - 1:
                    delay = (
                        exc.retry_after
                        if isinstance(exc, silo.RateLimitedError)
                        and exc.retry_after is not None
                        else 2**attempt
                    )
                    await _sleep(delay)
            else:
                return
        # SiloTrack's periodic sync picks the watch up later.
        logger.error("Dropped %d event(s) for %s", len(events), self.user.username)

    async def _report(self, error):
        if error != self._reported_error and await self.silotrack.report(
            self.user.user_id, error=error
        ):
            self._reported_error = error
