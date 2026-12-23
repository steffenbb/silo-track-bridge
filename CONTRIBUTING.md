# Contributing to silo-track-bridge

Thanks for helping out. silo-track-bridge is a small companion service to
[SiloTrack](https://github.com/steffenbb/silotrack), so changes here should
keep it small, predictable and easy to run next to SiloTrack.

## Where to start

- **Bugs and feature requests:** open an issue using one of the templates.
- **Questions and ideas:** use
  [SiloTrack Discussions](https://github.com/steffenbb/silotrack/discussions).
- **Security issues:** do not open a public issue. Follow [SECURITY.md](SECURITY.md).
- **Bigger changes:** open an issue first so the approach can be agreed on
  before you spend time on it.

## Development setup

You need Python 3.12 and [uv](https://docs.astral.sh/uv/).

```sh
uv venv --python 3.12
uv pip install -r requirements.txt --group dev
```

## Lint and tests

CI runs these on every pull request, and they must pass before a merge:

```sh
.venv/bin/ruff check .
.venv/bin/ruff format --check .   # run `.venv/bin/ruff format .` to fix
.venv/bin/pytest
```

The tests run the bridge against a fake server that plays both Silo and
SiloTrack (see `tests/conftest.py`), so they need no network access or
real accounts. CI also checks that the Docker image builds:

```sh
docker build -t silo-track-bridge .
```

## Pull requests

- Keep each pull request focused on one change, and explain what it changes and why.
- Add or update tests for any behaviour you change. Don't skip or disable
  existing tests.
- Keep `requirements.txt` and `pyproject.toml` in sync when you change
  dependencies.
- Update the README when you add or change configuration variables or
  endpoints.
- Never commit secrets, API keys or real `.env` files.
- By contributing, you agree that your contributions are licensed under the
  [GNU AGPL-3.0](LICENSE), the same licence as the project.

Please follow the [Code of Conduct](CODE_OF_CONDUCT.md).
