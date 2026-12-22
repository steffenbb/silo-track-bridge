"""Settings, read from environment variables."""

import os
from dataclasses import dataclass, field
from urllib.parse import urlsplit


def _seconds(name, default):
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Config:
    """How the bridge reaches SiloTrack and how often it does things."""

    silotrack_url: str
    bridge_secret: str = field(repr=False)
    port: int = 8080
    users_refresh_seconds: float = 300
    fallback_sync_seconds: float = 900
    realtime_retry_seconds: float = 6 * 60 * 60
    max_backoff_seconds: float = 5 * 60
    min_sync_cooldown_seconds: float = 300
    startup_stagger_seconds: float = 30

    @classmethod
    def from_env(cls):
        """Build the config, failing fast when a required value is missing."""
        url = os.environ.get("SILOTRACK_URL", "").rstrip("/")
        secret = os.environ.get("SILO_BRIDGE_SECRET", "")
        if not url or not secret:
            msg = "SILOTRACK_URL and SILO_BRIDGE_SECRET must be set"
            raise SystemExit(msg)
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            msg = "SILOTRACK_URL must be an http(s) URL with a hostname"
            raise SystemExit(msg)
        return cls(
            silotrack_url=url,
            bridge_secret=secret,
            port=int(os.environ.get("PORT", "8080")),
            users_refresh_seconds=_seconds("USERS_REFRESH_SECONDS", 300),
            fallback_sync_seconds=_seconds("FALLBACK_SYNC_SECONDS", 900),
            realtime_retry_seconds=_seconds("REALTIME_RETRY_SECONDS", 6 * 60 * 60),
            max_backoff_seconds=_seconds("MAX_BACKOFF_SECONDS", 5 * 60),
            min_sync_cooldown_seconds=_seconds("MIN_SYNC_COOLDOWN_SECONDS", 300),
            startup_stagger_seconds=_seconds("STARTUP_STAGGER_SECONDS", 30),
        )
