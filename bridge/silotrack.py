"""The SiloTrack endpoints the bridge calls, guarded by the shared secret."""

import logging
from dataclasses import dataclass, field

import aiohttp

logger = logging.getLogger(__name__)

TIMEOUT = aiohttp.ClientTimeout(total=20)


def _require_int_id(user_id):
    if isinstance(user_id, bool) or not isinstance(user_id, int) or user_id < 0:
        msg = f"Invalid user_id: {user_id!r}"
        raise aiohttp.ClientError(msg)
    return user_id


@dataclass(frozen=True)
class SiloUser:
    """A SiloTrack user with a Silo connection."""

    user_id: int
    username: str
    silo_url: str
    api_key: str = field(repr=False)
    profile_id: str

    @property
    def connection(self):
        """What a running worker depends on; a change means restart it."""
        return (self.silo_url, self.api_key, self.profile_id)


class SiloTrack:
    """Client for SiloTrack's /bridge/silo endpoints."""

    def __init__(self, session, base_url, secret):
        """Remember where SiloTrack is and how to authenticate."""
        self.session = session
        self.base_url = base_url
        self.headers = {"Authorization": f"Bearer {secret}"}

    def _url(self, path):
        return f"{self.base_url}/bridge/silo{path}"

    def _check_status(self, response, label):
        if 300 <= response.status < 400:  # noqa: PLR2004
            msg = f"Unexpected redirect from SiloTrack {label} (HTTP {response.status})"
            raise aiohttp.ClientError(msg)
        response.raise_for_status()

    async def connected_users(self):
        """Return the users with a Silo connection."""
        async with self.session.get(
            self._url("/users"),
            headers=self.headers,
            timeout=TIMEOUT,
            allow_redirects=False,
        ) as response:
            self._check_status(response, "/users")
            try:
                body = await response.json()
            except ValueError as exc:
                msg = f"Malformed JSON from SiloTrack /users: {exc}"
                raise aiohttp.ClientError(msg) from exc
        if (
            not isinstance(body, dict)
            or not isinstance(body.get("silo_url"), str)
            or not isinstance(body.get("users"), list)
        ):
            msg = "Unexpected payload shape from SiloTrack /users"
            raise aiohttp.ClientError(msg)
        silo_url = body["silo_url"].rstrip("/")
        users = []
        for user in body["users"]:
            if not isinstance(user, dict):
                continue
            try:
                uid = _require_int_id(user["user_id"])
                users.append(
                    SiloUser(
                        user_id=uid,
                        username=str(user["username"]),
                        silo_url=silo_url,
                        api_key=str(user["silo_api_key"]),
                        profile_id=str(user["silo_profile_id"]),
                    )
                )
            except (KeyError, TypeError, aiohttp.ClientError) as exc:
                logger.warning("Skipping malformed user entry from SiloTrack: %s", exc)
        return users

    async def relay(self, user_id, events):
        """Hand realtime events to SiloTrack, which records them."""
        uid = _require_int_id(user_id)
        async with self.session.post(
            self._url(f"/users/{uid}/events"),
            headers=self.headers,
            json={"events": events},
            timeout=TIMEOUT,
            allow_redirects=False,
        ) as response:
            self._check_status(response, "/events")

    async def request_sync(self, user_id):
        """Ask SiloTrack to catch the user up from Silo's history."""
        uid = _require_int_id(user_id)
        async with self.session.post(
            self._url(f"/users/{uid}/sync"),
            headers=self.headers,
            timeout=TIMEOUT,
            allow_redirects=False,
        ) as response:
            self._check_status(response, "/sync")

    async def report(self, user_id, *, error):
        """Report a connection problem (or "" to clear it). Returns True on success."""
        try:
            uid = _require_int_id(user_id)
            async with self.session.post(
                self._url(f"/users/{uid}/status"),
                headers=self.headers,
                json={"error": error},
                timeout=TIMEOUT,
                allow_redirects=False,
            ) as response:
                self._check_status(response, "/status")
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("Could not report status for user %s: %s", user_id, exc)
            return False
        return True
