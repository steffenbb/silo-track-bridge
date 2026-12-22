"""Entry point: keep one worker per connected user, and answer health checks."""

import asyncio
import contextlib
import hmac
import logging
import os
import random
import signal

import aiohttp
from aiohttp import web

from bridge import silo
from bridge.config import Config
from bridge.silotrack import HTTP_CONCURRENCY_LIMIT, SiloTrack
from bridge.worker import UserWorker

logger = logging.getLogger(__name__)


def _is_authorized(request, secret):
    auth = request.headers.get("Authorization", "")
    expected = f"Bearer {secret}"
    return bool(secret) and hmac.compare_digest(
        auth.encode("utf-8"), expected.encode("utf-8")
    )


class Supervisor:
    """Starts, restarts and stops user workers as SiloTrack's list changes."""

    def __init__(self, config, session, silotrack, *, http_semaphore=None):
        """Start with no workers."""
        self.config = config
        self.session = session
        self.silotrack = silotrack
        self.http_semaphore = (
            http_semaphore
            if http_semaphore is not None
            else getattr(silotrack, "http_semaphore", None)
            or asyncio.Semaphore(HTTP_CONCURRENCY_LIMIT)
        )
        self.workers = {}  # user_id -> (worker, task)
        self.last_refresh_ok = False
        self._has_started_workers = False

    async def refresh(self):
        """Bring the set of workers in line with the connected users."""
        try:
            users = await self.silotrack.connected_users()
        except (
            aiohttp.ClientError,
            TimeoutError,
            ValueError,
            KeyError,
            TypeError,
        ) as exc:
            logger.warning("Could not list connected users: %s", exc)
            self.last_refresh_ok = False
            if isinstance(exc, silo.RateLimitedError):
                return exc.retry_after
            return None
        self.last_refresh_ok = True

        wanted = {user.user_id: user for user in users}
        stopped_tasks = []
        for user_id in list(self.workers):
            worker, task = self.workers[user_id]
            user = wanted.get(user_id)
            if task.done():
                # A worker should never end; log any uncaught error and restart it.
                if not task.cancelled():
                    exc = task.exception()
                    if exc is not None:
                        logger.error(
                            "Worker for %s crashed: %s; restarting it",
                            worker.user.username,
                            exc,
                        )
                    else:
                        logger.error(
                            "Worker for %s had stopped; restarting it",
                            worker.user.username,
                        )
                else:
                    logger.error(
                        "Worker for %s had stopped; restarting it", worker.user.username
                    )
                stopped_tasks.append(self._stop(user_id))
            elif user is None or user.connection != worker.user.connection:
                stopped_tasks.append(self._stop(user_id))
        if stopped_tasks:
            await asyncio.gather(*stopped_tasks, return_exceptions=True)

        new_users = [
            (user_id, user)
            for user_id, user in wanted.items()
            if user_id not in self.workers
        ]
        stagger = self.config.startup_stagger_seconds
        apply_stagger = stagger > 0 and (
            not self._has_started_workers or len(new_users) > 1
        )
        slot_size = (stagger / len(new_users)) if (apply_stagger and new_users) else 0.0
        for idx, (user_id, user) in enumerate(new_users):
            delay = (
                (idx + random.random()) * slot_size if apply_stagger else 0.0  # noqa: S311
            )
            worker = UserWorker(user, self.session, self.silotrack, self.config)
            worker._http_semaphore = self.http_semaphore
            task = asyncio.create_task(
                worker.run(startup_delay=delay), name=f"user-{user_id}"
            )
            self.workers[user_id] = (worker, task)
            logger.info("Started worker for %s", user.username)
        if new_users:
            self._has_started_workers = True
        return None

    def _stop(self, user_id):
        worker, task = self.workers.pop(user_id)
        task.cancel()
        logger.info("Stopped worker for %s", worker.user.username)
        return task

    async def stop_all(self):
        """Cancel and await all active user workers."""
        tasks = [self._stop(uid) for uid in list(self.workers)]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def run(self):
        """Refresh the user list forever."""
        while True:
            retry_after = await self.refresh()
            delay = self.config.users_refresh_seconds
            if retry_after is not None:
                delay = max(delay, retry_after)
            await asyncio.sleep(delay)

    def status(self, *, detailed=False):
        """Summarise the workers for the health endpoint, without secrets."""
        modes = [worker.mode for worker, _ in self.workers.values()]
        payload = {
            "ok": self.last_refresh_ok,
            "silotrack_reachable": self.last_refresh_ok,
            "users_total": len(modes),
            "users_connected": sum(1 for mode in modes if mode == "realtime"),
            "users_polling": sum(1 for mode in modes if mode == "polling"),
        }
        if detailed:
            payload["users"] = {
                worker.user.username: {
                    "mode": worker.mode,
                    "last_event_at": worker.last_event_at,
                }
                for worker, _ in self.workers.values()
            }
        return payload


def build_health_app(supervisor):
    """Build the aiohttp app serving GET / health and optional detailed status."""

    async def health(request):
        detailed = _is_authorized(request, supervisor.config.bridge_secret)
        return web.json_response(supervisor.status(detailed=detailed))

    app = web.Application()
    app.router.add_get("/", health)
    return app


async def main():
    """Run the supervisor and the health endpoint until stopped."""
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = Config.from_env()
    session_kwargs = {
        "trust_env": True,
        "cookie_jar": aiohttp.DummyCookieJar(),
        "connector": aiohttp.TCPConnector(limit=0),
        "timeout": aiohttp.ClientTimeout(sock_connect=10),
    }
    http_semaphore = asyncio.Semaphore(HTTP_CONCURRENCY_LIMIT)
    async with aiohttp.ClientSession(**session_kwargs) as session:
        supervisor = Supervisor(
            config,
            session,
            SiloTrack(
                session,
                config.silotrack_url,
                config.bridge_secret,
                http_semaphore=http_semaphore,
            ),
            http_semaphore=http_semaphore,
        )

        app = build_health_app(supervisor)
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", config.port).start()  # noqa: S104
        logger.info("Bridge started; health on port %s", config.port)

        sup_task = asyncio.create_task(supervisor.run(), name="supervisor")
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, sup_task.cancel)
        try:
            await sup_task
        except asyncio.CancelledError:
            logger.info("Shutting down bridge")
        finally:
            await supervisor.stop_all()
            await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
