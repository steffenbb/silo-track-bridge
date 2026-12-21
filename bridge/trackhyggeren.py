"""The TrackHyggeren endpoints the bridge calls, guarded by the shared secret."""

import logging
from dataclasses import dataclass

import aiohttp

logger = logging.getLogger(__name__)

TIMEOUT = aiohttp.ClientTimeout(total=20)


@dataclass(frozen=True)
class SiloUser:
    """A TrackHyggeren user with a Silo connection."""

    user_id: int
    username: str
    silo_url: str
    api_key: str
    profile_id: str

    @property
    def connection(self):
        """What a running worker depends on; a change means restart it."""
        return (self.silo_url, self.api_key, self.profile_id)


class TrackHyggeren:
    """Client for TrackHyggeren's /bridge/silo endpoints."""

    def __init__(self, session, base_url, secret):
        """Remember where TrackHyggeren is and how to authenticate."""
        self.session = session
        self.base_url = base_url
        self.headers = {"Authorization": f"Bearer {secret}"}

    def _url(self, path):
        return f"{self.base_url}/bridge/silo{path}"

    async def connected_users(self):
        """Return the users with a Silo connection."""
        async with self.session.get(
            self._url("/users"),
            headers=self.headers,
            timeout=TIMEOUT,
        ) as response:
            response.raise_for_status()
            body = await response.json()
        return [
            SiloUser(
                user_id=user["user_id"],
                username=user["username"],
                silo_url=body["silo_url"].rstrip("/"),
                api_key=user["silo_api_key"],
                profile_id=user["silo_profile_id"],
            )
            for user in body["users"]
        ]

    async def relay(self, user_id, events):
        """Hand realtime events to TrackHyggeren, which records them."""
        async with self.session.post(
            self._url(f"/users/{user_id}/events"),
            headers=self.headers,
            json={"events": events},
            timeout=TIMEOUT,
        ) as response:
            response.raise_for_status()

    async def request_sync(self, user_id):
        """Ask TrackHyggeren to catch the user up from Silo's history."""
        async with self.session.post(
            self._url(f"/users/{user_id}/sync"),
            headers=self.headers,
            timeout=TIMEOUT,
        ) as response:
            response.raise_for_status()

    async def report(self, user_id, *, error):
        """Show a connection problem (or none, with "") on the user's page."""
        try:
            async with self.session.post(
                self._url(f"/users/{user_id}/status"),
                headers=self.headers,
                json={"error": error},
                timeout=TIMEOUT,
            ) as response:
                response.raise_for_status()
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("Could not report status for user %s: %s", user_id, exc)
