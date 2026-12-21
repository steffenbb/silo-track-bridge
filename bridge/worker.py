"""One worker per connected user: realtime when Silo allows it, polling if not."""

import asyncio
import logging
import time

import aiohttp

from bridge import silo

logger = logging.getLogger(__name__)

# Shown on the user's TrackHyggeren Integrations page (the UI is Danish).
KEY_REJECTED_MESSAGE = (
    "Silo afviste API-nøglen. "
    "Afbryd forbindelsen, og forbind Silo igen med en ny nøgle."
)


class UserWorker:
    """Keeps one user's Silo watches flowing into TrackHyggeren."""

    def __init__(self, user, session, trackhyggeren, config):
        """Prepare the worker; run() does the work."""
        self.user = user
        self.session = session
        self.trackhyggeren = trackhyggeren
        self.config = config
        self.mode = "starting"
        self.last_event_at = None
        self._reported_error = None

    async def run(self):
        """Loop until cancelled: connect, listen, recover, repeat.

        Nothing but cancellation may end this loop: a worker that dies stops
        syncing its user without anyone noticing.
        """
        backoff = 1.0
        while True:
            try:
                await self._cycle()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, TimeoutError, OSError) as exc:
                logger.warning(
                    "Silo connection for %s failed: %s; retrying in %.0fs",
                    self.user.username,
                    exc,
                    backoff,
                )
                self.mode = "reconnecting"
            except Exception:
                logger.exception("Worker for %s hit an error", self.user.username)
                self.mode = "reconnecting"
            else:
                continue
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, self.config.max_backoff_seconds)

    async def _cycle(self):
        """One round: realtime if Silo allows it, otherwise a stretch of polling."""
        try:
            await self._realtime()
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
            return
        # Outside the except blocks, so a failure while polling is handled by
        # run() like any other instead of escaping it.
        if refused_realtime:
            await self._poll(self.config.realtime_retry_seconds)

    async def _realtime(self):
        ticket = await silo.mint_ticket(self.session, self.user)
        self.mode = "realtime"
        await self._report("")
        logger.info("Realtime connected for %s", self.user.username)
        # Catch up on anything that happened while disconnected.
        await self._request_sync()
        code = await silo.listen(self.session, self.user, ticket, self._relay)
        logger.info("Realtime for %s closed with %s", self.user.username, code)
        if code == silo.CREDENTIAL_INVALID:
            raise silo.KeyRejectedError
        if code == silo.AUTHORITY_UNAVAILABLE:
            msg = "Silo could not check the key"
            raise aiohttp.ClientError(msg)
        # 4001 access changed, 4003 lifetime ended, or a dropped connection:
        # loop around and mint a new ticket straight away.

    async def _poll(self, duration):
        """Ask TrackHyggeren to catch up regularly for a while."""
        self.mode = "polling"
        await self._report("")
        deadline = time.monotonic() + duration
        while time.monotonic() < deadline:
            await self._request_sync()
            await asyncio.sleep(self.config.fallback_sync_seconds)

    async def _request_sync(self):
        try:
            await self.trackhyggeren.request_sync(self.user.user_id)
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("Sync request for %s failed: %s", self.user.username, exc)

    async def _relay(self, events):
        self.last_event_at = time.time()
        for attempt in range(3):
            try:
                await self.trackhyggeren.relay(self.user.user_id, events)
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
        # TrackHyggeren's periodic sync picks the watch up later.
        logger.error("Dropped %d event(s) for %s", len(events), self.user.username)

    async def _report(self, error):
        if error != self._reported_error:
            if await self.trackhyggeren.report(self.user.user_id, error=error):
                self._reported_error = error
