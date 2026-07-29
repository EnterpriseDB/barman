# CLAUDE.md

## Project Overview

Barman (Backup and Recovery Manager) - an enterprise/internal fork for PostgreSQL backup management. Supports local and cloud storage (S3, Azure Blob, GCS) for both backups and WAL files.

## Development Environment

- **Testing**: `uv run pytest tests/test_file.py -v` (use `-k pattern` to filter tests)
- **Formatting**: `uv run ruff format .` (auto-formats with ruff)
- **Linting**: `uv run ruff check .` (lint with ruff)
- **Local testing note**: `psycopg2` requires libpq development headers to build from source, which may not be available locally — temporarily swap to `psycopg2-binary` in `pyproject.toml` under `[project] dependencies`, as it embeds the required libraries in the wheel. Don't commit the change

## Branch & PR Targeting

- **3.x work targets `REL_3_X_internal`**, not `internal`. `internal` is the Barman 4 line and tracks no `src/` tree. Barman 4 work targets `internal`. Each line has a mirror branch that stages changes for the public repo: `REL_3_X_internal` → `REL_3_X_master`, `internal` → `master`
- **Get the Jira ticket before the first push.** A PR's base branch can be changed afterwards, but its head branch cannot — a branch name that doesn't match `dev/bar-XXXX` can only be fixed by opening a new PR. While still local it's two commands:

  ```bash
  git branch -m <old-name> dev/bar-XXXX
  git rebase origin/REL_3_X_internal \
    --exec 'git commit --amend --no-edit --trailer "References: BAR-XXXX."'
  ```

- **`port-to-master` label**: add it for user-facing changes — it drives the auto-port PR to the mirror branch, which is how a change reaches the public repo. Never add it when the PR touches `.github/internal`, `internal/`, `.claude/`, `.github/foundation`, or `.github/workflows/*-internal.yml`; the conventions check fails on that combination. Editing this file therefore needs its own PR
- Set yourself as assignee; open as draft while work is in progress; rebase only (rebase-and-merge is the only allowed merge strategy)

## What CI Enforces

The `check-conventions` job in `.github/workflows/linter-internal.yml` **fails the build** on:

1. Branch name not matching `^dev/bar-(\d+)` — the ticket number is parsed out of the branch name, so a bad name also skips checks 2 and 3 rather than merely failing one. Renaming a branch therefore *activates* them; fix all three together
2. PR description missing `References: BAR-XXXX` at the start of a line
3. **Any** commit whose body lacks `References: BAR-XXXX` — checked per commit, not once per PR
4. `port-to-master` present while an internal path is touched

Comment-only, does **not** fail the build — don't misread the bot:

- Missing release note. `validate-relnotes-internal.yml` states it "is not supposed to block the merging of a PR"; it fails only on a malformed relnote or a non-YAML file in the folder. So the check can show *pass* while its comment shows ❌
- Missing `port-to-master` label

## Branch & Commit Conventions

- Branch naming: `dev/bar-XXXX` (matching Jira ticket)
- Commit messages: imperative mood, with body explaining the "why"
- Include `References: BAR-XXXX.` in commit body
- Include `Signed-off-by` trailer (use `git commit -s`)
- Separate commits for: code changes, test changes, release notes, documentation
- Don't bundle unrelated changes together
- When squashing commits, the final message should describe the end state — don't reference intermediate steps that only existed within the branch
- **AI-assisted commits**: Include an "AI-assisted development notes" section in the commit body that accurately describes the collaboration dynamics. If the user designed the approach, directed the implementation, and/or reviewed and refined the output, say so. If you did something autonomously, reflect that too. The goal is transparency about how the code was produced — who decided what, and what role Claude played. Example:

  ```text
  AI-assisted development notes:

    The refactoring approach was designed and directed by Israel Barth
    Rubio, who also reviewed and refined the output. Code was written
    by Claude (AI). Refinements during review included: ...
  ```

## Release Notes

- Location: `release_notes/bar-XXXX.yaml` (lowercase)
- Valid `type` values are `notable_change`, `minor_change`, `bugfix`, `breaking_change` — per `release_notes/relnote.yml.template`. Note `CONTRIBUTING.md` history listed `bug_fix` and `feature`; neither exists
- Not required for internal-only or doc-only changes
- Where a change affects a command-line option, verify the option's spelling against the argument parser — internal keyword arguments are not always spelled the same as the option they back (e.g. `copy_partial` backs `--partial-wal`)
- Format:

  ```yaml
  ---
  - summary: Short description of the change
    description: |
      Detailed description with markdown support.
    type: minor_change
    jira_tickets:
      - BAR-XXXX
  ```

## Testing Patterns

- Tests use **Given-When-Then** BDD style with inline comments (`# GIVEN`, `# WHEN`, `# THEN`, `# AND`)
- Heavy use of `@pytest.mark.parametrize` for covering multiple scenarios
- Mocking: `@patch` decorators, `MagicMock`, `build_backup_manager()` from `tests/testing_helpers.py`
- Note: `MagicMock(name=...)` does NOT set the `.name` attribute — set it after creation with `mock.name = "value"`
- Key test helpers: `build_backup_manager()`, `build_mocked_server()`, `build_config_from_dicts()`

## Code Style Preferences

- Prefix internal/private class attributes and methods with `_` (e.g., `_compression`, `_COMPRESSION_EXTENSIONS`)
- Avoid code duplication — extract helper methods when the same logic appears in multiple places
- Keep interfaces clean: helpers should accept simple inputs (e.g., a name) and handle internal details themselves
- Document known limitations in docstrings using `.. note::` blocks
- Document class variables in docstrings using `:cvar:` (not `.. attribute::`)
- When addressing one concern (e.g., compression) but not another (e.g., encryption), add a note about what's not yet supported
- Don't over-engineer — keep solutions focused on what's needed now
- Release notes are public/user-facing — don't reference internal class names or implementation details
- Avoid imports in the middle of functions or test methods — place all imports at the top of the file. Only use inline imports if truly necessary (e.g. circular import avoidance)
