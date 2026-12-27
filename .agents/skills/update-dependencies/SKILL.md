---
name: update-dependencies
description: Update anypod's Python packages, GitHub Actions, and mise tools with `mise upgrade --pr`, then merge the pull requests once CI passes. Use for the weekly dependency maintenance.
---

# Update Dependencies

`mise upgrade --pr` opens or refreshes one pull request for each group under `[upgrade_prs]` in `mise.toml`. Nothing runs it on a schedule, so updates arrive only when this skill runs.

| Pull request branch           | Updates                                          |
| ----------------------------- | ------------------------------------------------ |
| `mise/upgrade-uv`             | `uv.lock`, within the ranges in `pyproject.toml` |
| `mise/upgrade-github-actions` | Action SHAs in `.github/workflows/`              |
| `mise/upgrade-tools`          | Tool versions in `mise.toml`                     |

Releases wait 3 days, except yt-dlp. The `update-ytdlp-commit` and `update-dockerfile-deps` workflows update yt-dlp and the Dockerfile on their own.

## Workflow

### 1. Open the pull requests

From an up-to-date `main` with a clean worktree:

```bash
git pull --rebase origin main
mise install
mise upgrade --pr --dry-run
mise upgrade --pr
gh pr list --state open --json number,title,headRefName,url
```

If mise is older than `min_version` in `mise.toml`, run `mise self-update` first. A group with nothing to update opens no pull request. If one group fails, the others still run and the command exits non-zero; report the failure.

### 2. Add what mise does not update

Commit these to the pull request's branch, ending the commit message with a `Mise-Upgrade-Fixup: <branch>` trailer so mise can still refresh the branch later.

- **Exact Python pins**, on `mise/upgrade-uv`. uv keeps `==` pins where they are. On that branch, `uv tree --outdated --depth 1 --all-groups` lists what is still behind. Raise the pin in `pyproject.toml` and run `uv lock`.
- **`uv_build`**, on `mise/upgrade-uv`. Raise its upper bound in `[build-system]` when a new uv minor passes it.
- **`hk.pkl`**, on `mise/upgrade-tools`. When the pull request moves hk, set both package URLs in `hk.pkl` to the same version and run `mise run lint:actions`.

When there is no pull request for the group, make the change on a branch of your own and open one.

### 3. Wait for CI and merge

For each pull request, read the diff and the release notes of any major update, then:

```bash
gh pr checks <number> --watch &&
  gh pr merge <number> --squash --admin --delete-branch
```

`--admin` skips the required review, and would skip failing checks too, so the merge runs only after every check passes. When one fails, fix it on the branch, or leave the pull request open and report why.

After the last merge, watch the main pipeline to the end:

```bash
gh run list --branch main --limit 5
gh run watch <run-id> --exit-status
```

### 4. Report

Report the merged pull requests, the main pipeline result, anything left open and why, and any place where `mise upgrade --pr` failed or needed a manual step.
