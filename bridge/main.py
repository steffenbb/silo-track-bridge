"""Entry point: keep one worker per connected user, and answer health checks."""

import asyncio
import logging
import os

import aiohttp
from aiohttp import web

from bridge.config import Config
from bridge.trackhyggeren import TrackHyggeren
from bridge.worker import UserWorker

logger = logging.getLogger(__name__)


class Supervisor:
    """Starts, restarts and stops user workers as TrackHyggeren's list changes."""

    def __init__(self, config, session, trackhyggeren):
        """Start with no workers."""
        self.config = config
        self.session = session
        self.trackhyggeren = trackhyggeren
        self.workers = {}  # user_id -> (worker, task)
        self.last_refresh_ok = False

    async def refresh(self):
        """Bring the set of workers in line with the connected users."""
        try:
            users = await self.trackhyggeren.connected_users()
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("Could not list connected users: %s", exc)
            self.last_refresh_ok = False
            return
        self.last_refresh_ok = True

        wanted = {user.user_id: user for user in users}
        for user_id in list(self.workers):
            worker, task = self.workers[user_id]
            user = wanted.get(user_id)
            if task.done():
                # A worker should never end; if one did, start it again.
                logger.error(
                    "Worker for %s had stopped; restarting it", worker.user.username
                )
                self._stop(user_id)
            elif user is None or user.connection != worker.user.connection:
                self._stop(user_id)
        for user_id, user in wanted.items():
            if user_id not in self.workers:
                worker = UserWorker(user, self.session, self.trackhyggeren, self.config)
                task = asyncio.create_task(worker.run(), name=f"user-{user_id}")
                self.workers[user_id] = (worker, task)
                logger.info("Started worker for %s", user.username)

    def _stop(self, user_id):
        worker, task = self.workers.pop(user_id)
        task.cancel()
        logger.info("Stopped worker for %s", worker.user.username)

    async def run(self):
        """Refresh the user list forever."""
        while True:
            await self.refresh()
            await asyncio.sleep(self.config.users_refresh_seconds)

    def status(self):
        """Summarise the workers for the health endpoint, without secrets."""
        return {
            "trackhyggeren_reachable": self.last_refresh_ok,
            "users": {
                worker.user.username: {
                    "mode": worker.mode,
                    "last_event_at": worker.last_event_at,
                }
                for worker, _ in self.workers.values()
            },
        }


async def main():
    """Run the supervisor and the health endpoint until stopped."""
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = Config.from_env()
    async with aiohttp.ClientSession(trust_env=True) as session:
        supervisor = Supervisor(
            config,
            session,
            TrackHyggeren(session, config.trackhyggeren_url, config.bridge_secret),
        )

        async def health(_request):
            return web.json_response(supervisor.status())

        app = web.Application()
        app.router.add_get("/", health)
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", config.port).start()  # noqa: S104
        logger.info("Bridge started; health on port %s", config.port)
        await supervisor.run()


if __name__ == "__main__":
    asyncio.run(main())
