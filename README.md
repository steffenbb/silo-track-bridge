# silo-track-bridge

[![CI](https://github.com/steffenbb/silo-track-bridge/actions/workflows/ci.yml/badge.svg)](https://github.com/steffenbb/silo-track-bridge/actions/workflows/ci.yml)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-blue.svg)](LICENSE)

A companion service for [SiloTrack](https://github.com/steffenbb/silotrack).
It relays watch activity from [Silo](https://github.com/Silo-Server/silo-server)
to SiloTrack, so what people watch in Silo shows up in their tracker history.

SiloTrack is a fork of [FuzzyGrim/Yamtrack](https://github.com/FuzzyGrim/Yamtrack).
The bridge is useful only together with SiloTrack, and it is not
part of or endorsed by Yamtrack or Silo.

## How it works

SiloTrack holds each user's Silo connection (an API key and profile),
which users set up themselves on its Integrations page. The bridge:

1. Every 5 minutes, reads the list of connected users from SiloTrack
   (`GET /bridge/silo/users`, authenticated with `SILO_BRIDGE_SECRET`), and
   starts, restarts or stops one worker per user to match.
2. **Realtime mode.** Each worker mints a ticket with the user's API key
   (`POST /api/v2/events/ws-ticket`), opens Silo's events socket, subscribes
   to the `user_state` channel and passes `user_state.changed` events in
   coalesced batches to SiloTrack (`POST /bridge/silo/users/{id}/events`).
   SiloTrack works out what was watched and records it.
3. **Polling mode.** If Silo refuses realtime tickets for the key (HTTP 403),
   the worker asks SiloTrack to catch the user up from Silo's history
   every 15 minutes (`POST /bridge/silo/users/{id}/sync`, or set
   `FALLBACK_SYNC_SECONDS=0` to let SiloTrack's own scheduler handle syncs),
   and tries realtime again every 6 hours (Silo refuses realtime for now).
4. If Silo rejects the key outright (401, or close code `4002`), the worker
   shows a message on the user's Integrations page and waits for a new key.

All matching, deduplication and storage happen in SiloTrack, which also
runs a catch-up sync every 15 minutes on its own, so nothing is lost while
the bridge is down.

## Configuration

Copy [`.env.example`](.env.example) to `.env` and replace the placeholder values before running.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `SILOTRACK_URL` | yes | | SiloTrack's address, e.g. `http://silotrack:8000` |
| `SILO_BRIDGE_SECRET` | yes | | Same value as SiloTrack's `SILO_BRIDGE_SECRET` (e.g. `openssl rand -hex 32`) |
| `PORT` | no | `8080` | Port of the status endpoint |
| `USERS_REFRESH_SECONDS` | no | `300` | How often the user list is re-read |
| `FALLBACK_SYNC_SECONDS` | no | `900` | Catch-up interval in polling mode (`0` disables bridge polling syncs) |
| `REALTIME_RETRY_SECONDS` | no | `21600` | How long polling lasts before realtime is retried |
| `MAX_BACKOFF_SECONDS` | no | `300` | Maximum reconnect backoff in seconds |
| `MIN_SYNC_COOLDOWN_SECONDS` | no | `300` | Minimum seconds between reconnect catch-up syncs per user (`0` disables) |
| `STARTUP_STAGGER_SECONDS` | no | `30` | Maximum startup stagger window across workers (`0` disables) |
| `LOG_LEVEL` | no | `INFO` | Python log level |

`GET /` on `PORT` returns aggregate health (`ok`, `silotrack_reachable`,
`users_total`, `users_connected`, `users_polling`) without exposing usernames
or per-user activity. Pass `Authorization: Bearer <SILO_BRIDGE_SECRET>` to
include per-user `users` details (each user's mode: `realtime`, `polling`,
`reconnecting`, `key rejected`, and `last_event_at`). It never returns keys.

## Development

```sh
uv venv --python 3.12 && uv pip install -r requirements.txt --group dev
.venv/bin/pytest
.venv/bin/ruff check . && .venv/bin/ruff format --check .
```

The tests run the bridge against a fake server that plays both Silo and
SiloTrack.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full workflow. Report security
issues privately as described in [SECURITY.md](SECURITY.md).

## License

AGPL-3.0, same as SiloTrack and Yamtrack. See [LICENSE](LICENSE) for the
full text of the GNU Affero General Public License v3.0.
