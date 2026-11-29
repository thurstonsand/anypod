# Development Guide

Development workflows, scripts, and tooling for Anypod.

## Requirements

- Python 3.14+
- [`uv`](https://docs.astral.sh/uv/) package manager (not pip/poetry)
- ffmpeg and ffprobe

## Running the Application (Dev)

### Full Service

```bash
./scripts/run_dev.sh [--keep]
```

Runs the full Anypod service (scheduler + HTTP server).

- **Default**: Creates fresh database and cleans all downloaded files
- **`--keep`**: Preserves existing database and downloaded files
- Prefer the default behavior of creating a fresh db each time; only use `--keep` if you need to preserve state between runs
- Uses `local_feeds.yaml` config, `tmpdata/` directory, `cookies.txt` file, `US/Eastern` timezone
- Create `local_feeds.yaml` and `cookies.txt` in the repo root first; neither is checked in, and startup fails when `cookies.txt` is missing
- This is a long-running process that will not end automatically

### Debug Modes

```bash
./scripts/run_debug.sh <debug_mode> [--keep]
```

Same `--keep` and config/directory behavior as `run_dev.sh`. Runs a single component in isolation instead of the full service.

| Mode         | Description            | Implementation                       |
| ------------ | ---------------------- | ------------------------------------ |
| `ytdlp`      | Test yt-dlp directly   | `src/anypod/cli/debug_ytdlp.py`      |
| `enqueuer`   | Test metadata fetching | `src/anypod/cli/debug_enqueuer.py`   |
| `downloader` | Test download logic    | `src/anypod/cli/debug_downloader.py` |

## Linting, Formatting, and Type Checking

```bash
# All checks (preferred)
uv run pre-commit run --all-files

# Individual tools
uv run ruff check      # Lint
uv run ruff format     # Format
uv run basedpyright    # Type checking
```

All tools are configured in `pyproject.toml`.

GitHub Actions workflows are linted separately, with `jactionlint` through `hk`:

```bash
mise run lint:actions   # Check
mise run fix:actions    # Apply safe fixes
```

## Generated Files

Two files are generated from the code, and a test fails when either is stale:

```bash
# README's admin API and MCP tool lists (tests/anypod/server/test_readme.py)
uv run python scripts/generate_readme_reference.py
uv run python scripts/generate_readme_reference.py --check   # Exit 1 when stale

# MCP tools/list snapshot (tests/anypod/server/mcp/snapshots/tools_list.json)
ANYPOD_UPDATE_SNAPSHOTS=1 uv run pytest tests/anypod/server/mcp/test_server.py -k snapshot
```

Regenerate both after changing a route's docstring or parameters, or a tool in `src/anypod/server/mcp/surface.py`.

## Database Migrations

```bash
./scripts/new_migration.sh "describe your changes"   # Generate a migration and run the checks below
./scripts/check_migrations.sh                        # Check for schema drift between models and migrations
```

Validates that SQLAlchemy models and Alembic migrations are in sync.

## Testing

```bash
# Fast tests (no coverage)
uv run pytest

# Integration tests (hits real YouTube endpoints - use sparingly)
uv run pytest --integration

# Full coverage report (use sparingly, runs all tests including integration)
uv run pytest --integration --cov=src --cov-report=html --cov-report=term-missing
```

Coverage reports are generated in `coverage_html_report/`.

### yt-dlp Snapshots

Tests replay sanitized `yt-dlp --dump-json` captures from `tests/anypod/ytdlp_wrapper/snapshots/`. The repository is public, so a new capture goes through `scripts/sanitize_ytdlp_snapshot.py`, which strips media URLs, signed queries, headers and other account-identifying data; its docstring has the capture and sanitize commands.

## Docker

### Build Locally

```bash
docker build -t anypod:local .
```

### Run with Docker Compose (recommended)

```bash
docker compose up -d
```

### Run Standalone Container

```bash
docker run -d \
  -p 8024:8024 \
  -v ./config:/config \
  -v ./data:/data \
  -v ./cookies:/cookies \
  -e COOKIES_PATH=/cookies/cookies.txt \
  ghcr.io/thurstonsand/anypod:nightly
```

## Tool Usage

### yt-dlp Research

```bash
# View real data from YouTube videos for research
uvx yt-dlp <url>
```

See `example_feeds.yaml` for real links to test with.
