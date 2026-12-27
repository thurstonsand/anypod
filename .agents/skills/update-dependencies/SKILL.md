---
name: update-dependencies
description: Update anypod's Python packages, GitHub Actions, and mise tools with mise, validate locally, and push one commit to `main`. Use for the weekly dependency maintenance.
---

# Update Dependencies

Nothing else updates these dependencies on a schedule, except yt-dlp and the Dockerfile, which the `update-ytdlp-commit` and `update-dockerfile-deps` workflows handle. Releases wait 3 days, except yt-dlp.

## Workflow

### 1. Update

From an up-to-date `main` with a clean worktree:

```bash
git pull --rebase origin main
mise install
mise upgrade --bump --deps
mise deps upgrade github-actions --bump
```

The first upgrade moves the tools in `mise.toml` and `uv.lock`; the second moves the action SHAs in `.github/workflows/`. If mise is older than `min_version` in `mise.toml`, run `mise self-update` first.

### 2. Update what mise leaves behind

- **Exact Python pins.** `uv tree --outdated --depth 1 --all-groups` lists direct dependencies that are still behind. Raise their `==` pins in `pyproject.toml` and run `uv lock`.
- **`uv_build`.** Raise its upper bound in `[build-system]` when a new uv minor passes it.
- **`hk.pkl`.** When hk moved in `mise.toml`, set both package URLs in `hk.pkl` to the same version.

### 3. Validate

Read the diff, and the release notes of any major update. Then run:

```bash
uv sync --locked --all-extras --dev
uv run pre-commit run --all-files
uv run pytest
mise run lint:actions
```

Fix failures before committing. When a package needs more than a small fix, leave it at its old version and report it.

### 4. Push and watch the pipeline

```bash
git commit -am "chore(deps): update dependencies"
git push origin main
gh run list --branch main --commit "$(git rev-parse HEAD)" --workflow main-pipeline.yml
gh run watch <run-id> --exit-status
```

If the pipeline fails, fix it on `main` and watch the new run.

### 5. Report

Report the commit, the pipeline result, anything held back and why, and any place where mise failed or needed a manual step.
