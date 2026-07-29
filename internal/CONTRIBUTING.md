# Contributing to Barman (Internal)

This document provides guidelines for internal EDB contributors working on the Barman project.

---

## Table of Contents

- [Repository Overview](#repository-overview)
- [Repository Branches](#repository-branches)
- [Setting Up a Development Environment](#setting-up-a-development-environment)
- [Repository Structure](#repository-structure)
- [Creating a Development Branch](#creating-a-development-branch)
- [Keeping Your Branch Up to Date](#keeping-your-branch-up-to-date)
- [Code Style](#code-style)
- [Commits](#commits)
- [Creating a Pull Request](#creating-a-pull-request)
- [After Your PR is Merged](#after-your-pr-is-merged)
- [Jira Ticket Automation](#jira-ticket-automation)
- [Running Unit Tests](#running-unit-tests)
- [Running Linters](#running-linters)
- [Building Documentation](#building-documentation)
- [Triggering Packaging in PRs](#triggering-packaging-in-prs)
- [Triggering Integration Tests in PRs](#triggering-integration-tests-in-prs)
- [Release Notes](#release-notes)

---

## Repository Overview

`EnterpriseDB/barman-internal` works like an "internal fork" of the public
[`EnterpriseDB/barman`](https://github.com/EnterpriseDB/barman) repository. It contains
all active development, internal tooling, CI/CD workflows, and release automation.
Changes are selectively ported to the public repository during the release process.

---

## Repository Branches

The repository has two parallel development lines. Each line has a **development
branch**, which PRs target, and a **mirror branch**, which stages changes for the
public [`EnterpriseDB/barman`](https://github.com/EnterpriseDB/barman) repository.

| Line | Development branch | Mirror branch |
| --- | --- | --- |
| Barman 3.x (current maintenance) | `REL_3_X_internal` | `REL_3_X_master` |
| Barman 4 | `internal` | `master` |

Branch off the development branch for the line you are changing, and target that same
branch with your PR. Note that `internal` tracks no `src/` tree, so changes to the 3.x
source code belong on `REL_3_X_internal`.

When a PR carrying the `port-to-master` label is merged, an automation creates an
equivalent PR against that line's mirror branch — `REL_3_X_internal` → `REL_3_X_master`,
and `internal` → `master`. During a release, commits from the mirror branch are pushed
to the public repository. **Never branch off a mirror branch for development work.**

Throughout this document, examples use `REL_3_X_internal`, the current maintenance line.
Substitute `internal` when working on Barman 4.

The only allowed merge strategy is **rebase and merge** — the repository settings
do not allow squash and merge or merge commits. In your local development branch,
always use `git rebase` instead of `git merge` to incorporate upstream changes.

---

## Setting Up a Development Environment

### Prerequisites

- Python 3.12+
- `git` with SSH access to `EnterpriseDB/barman-internal`
- [`uv`](https://docs.astral.sh/uv/getting-started/installation/) for managing
  dependencies, running tests, and documentation builds

Install `uv` following the official instructions. uv manages the Python version
automatically based on the project's `requires-python` constraint.

### Cloning the Repository

> **Prerequisites:** Being part of the EDB GitHub organization is enough for
> cloning and reading the repository. However, to push branches, you must have
> write access. Request it via Okta: go to `edb.okta.com` →
> **Okta Access Requests** → **GitHub - Team Request** → select
> `barman-write-access` and submit.

Clone the internal repository and add the public repository as a second remote:

```bash
git clone git@github.com:EnterpriseDB/barman-internal.git barman
cd barman
git remote add public git@github.com:EnterpriseDB/barman.git
```

Verify your remotes are configured correctly before proceeding:

```text
git remote -v
# origin    git@github.com:EnterpriseDB/barman-internal.git (fetch)
# origin    git@github.com:EnterpriseDB/barman-internal.git (push)
# public    git@github.com:EnterpriseDB/barman.git (fetch)
# public    git@github.com:EnterpriseDB/barman.git (push)
```

---

### Configuring Commit Signing

EDB contributors are required to sign commits cryptographically. The recommended
approach is SSH signing, using the same key already registered in your GitHub account.

Configure git to use your SSH key for signing:

```bash
git config --global gpg.format ssh
git config --global user.signingkey ~/.ssh/id_ed25519.pub
git config --global commit.gpgsign true
```

> **Note:** If your key is not `id_ed25519`, replace the filename with your actual
> key. To list your available keys: `ls ~/.ssh/*.pub`

Verify the configuration:

```text
git config --global --list | grep -i "sign\|gpg"
# commit.gpgsign=true
# gpg.format=ssh
# user.signingkey=/Users/yourname/.ssh/id_ed25519.pub
```

With `commit.gpgsign=true` set, all commits are signed automatically. Additionally,
always use `git commit -s` to include a `Signed-off-by` trailer in the commit message.

Signed commits appear as **Verified** on GitHub.

### Installing Dependencies

Install all production and development dependencies using `uv`:

```bash
uv sync --locked --all-extras
```

This creates a virtual environment at `.venv/` and installs all production
and development dependencies (test, docs, and tooling) from the locked
`uv.lock` file. `--all-extras` ensures all optional dependencies (cloud
providers, compression, etc.) are available when running the full test
suite. `--locked` prevents unintended changes to `uv.lock`.

---

## Repository Structure

```text
barman/
├── .github/
│   ├── workflows/          # CI/CD workflows (linting, tests, packaging, docs)
│   └── internal/           # Internal automation scripts and actions
├── src/
│   └── barman/             # Main source code
│       ├── clients/        # CLI tools (cloud backup, WAL archive/restore, etc.)
│       ├── cloud_providers/ # Cloud provider integrations (AWS, Azure, GCS)
│       └── storage/        # Storage abstraction layer
├── docs/                   # Sphinx documentation source
│   ├── contributor_guide/  # Contributor documentation
│   ├── user_guide/         # User-facing documentation
│   └── _build/             # Built documentation output (not committed)
├── internal/               # Internal tooling and release process documentation
│   ├── CONTRIBUTING.md     # This file
│   ├── RELEASE.md          # Release process for major/minor releases
│   └── RELEASE-patch.md    # Release process for patch releases
├── release_notes/          # Per-ticket YAML release notes
├── tests/                  # Unit tests
│   ├── conftest.py         # Shared pytest fixtures
│   ├── testing_helpers.py  # Shared test helpers (build_backup_manager, etc.)
│   └── test_*.py           # Test modules mirroring src/barman/ structure
├── pyproject.toml          # Package metadata, dependencies, and tool configuration
└── uv.lock                 # Locked dependency graph (committed, do not edit manually)
```

---

## Creating a Development Branch

Always fetch the latest state of your line's development branch before creating a new
branch:

```bash
git fetch origin
git checkout -b dev/bar-XXXX origin/REL_3_X_internal
```

Branch names **must** follow the pattern `dev/bar-XXXX` (lowercase), where `XXXX` is
the Jira ticket number. This naming convention allows all automation between GitHub
and Jira to work, including moving the ticket to `Implementing` when the branch is
pushed to the remote. The conventions check in CI also parses the ticket number out of
the branch name, so a name that does not match causes it to skip — rather than fail —
the checks on the PR description and the commit messages.

> **Warning:** Have the ticket before your **first push**. The base branch of a PR can be
> changed after the fact, but its head branch cannot, so a non-conforming branch name can
> only be corrected by opening a new PR. While the branch is still local, renaming it and
> adding the `References:` trailers costs two commands:
>
> ```bash
> git branch -m <old-name> dev/bar-XXXX
> git rebase origin/REL_3_X_internal \
>   --exec 'git commit --amend --no-edit --trailer "References: BAR-XXXX."'
> ```

---

## Keeping Your Branch Up to Date

To incorporate new commits from your line's development branch into your development
branch, use rebase against the remote tracking branch:

```bash
git fetch origin
git rebase origin/REL_3_X_internal
```

Resolve any conflicts, stage the resolved files, then continue:

```bash
git add <resolved files>
git rebase --continue
```

**Avoid merge commits.** If you accidentally created one, clean it up with an
interactive rebase before opening a PR.

---

## Code Style

The **rule 0** is to keep things **simple**. Avoid over-engineering. If you find
yourself writing overly complex code or tests, stop and think if there is a simpler
approach. When in doubt: `python -c "import this"`.

Specific rules:

- Line length is **88 characters**, enforced by `ruff format`.
- Prefix internal/private class attributes and methods with `_`.
- Avoid code duplication — extract helper methods when the same logic appears in
  multiple places.
- Place all imports at the top of the file. Only use inline imports if truly necessary
  (e.g. to avoid circular imports).
- Document known limitations in docstrings using `.. note::` blocks.
- Document class variables in docstrings using `:cvar:` (not `.. attribute::`).
- Release notes are public and user-facing — do not reference internal class names or
  implementation details in them.

---

## Commits

- Write commit messages in the **imperative mood** (e.g. "Fix missing mock in test",
  not "Fixed" or "Fixes")
- Include a body explaining the **why** behind the change, not just the what
- End the commit body with `References: BAR-XXXX.`
- **Always sign your commits** with the `-s` flag to add a `Signed-off-by` trailer:

  ```bash
  git commit -s
  ```

- Keep commits **logically separated**, meaning to avoid bundling different things
  like code and unit tests in a single commit
- Do not bundle unrelated changes in a single commit
- **Avoid squashing commits while reviews are ongoing** — it is easier for
  reviewers to check the diff between different states of the PR. Squashing
  should only be performed once agreed upon between reviewers and the developer.
- When squashing commits for the final merge, the message should describe the
  **end state** — do not reference intermediate steps that only existed within
  the branch.

### Example Commit Message

```text
Fix missing keepalive mock in test_keyboard_interrupt

The keepalive thread calls send_heartbeat_query() on a MagicMock without
a configured return_value, causing a ValueError at runtime. All similar
tests in this file already mock this call with return_value = True, None.

References: BAR-1158.

Signed-off-by: Your Name <your.email@enterprisedb.com>
```

---

## Creating a Pull Request

You should push your branch and open a **Draft PR** almost immediately after
starting work. Before moving the PR to **Ready for Review**, make sure that:

- All unit tests pass locally
- The code is formatted and linted (`uv run ruff format . && uv run ruff check .`)
- The PR has a meaningful title and description
- The description includes `References: BAR-XXXX`
- A release note exists at `release_notes/bar-XXXX.yaml` (except for internal or
  doc-only changes)
- Commits are signed and logically organized

> **Warning:** Always verify that the PR targets your line's **development** branch
> before submitting — `REL_3_X_internal` for Barman 3.x, `internal` for Barman 4. If you
> accidentally opened a PR targeting a mirror branch (`REL_3_X_master` or `master`), you
> can fix it by rebasing onto the correct development branch and changing the base branch
> of the PR directly in the GitHub UI.

### Steps

1. Push your branch:

   ```bash
   git push origin dev/bar-XXXX
   ```

2. Open a PR on `EnterpriseDB/barman-internal` targeting your line's **development**
   branch (`REL_3_X_internal` for Barman 3.x, `internal` for Barman 4).
3. Set yourself as the **assignee**.
4. Add `References: BAR-XXXX` in the PR description.
5. Add the **`port-to-master`** label if the change should be included in the next
   public release. Do not use this label for internal-only changes (CI configuration,
   internal tooling, internal documentation).
6. The `barman-team` code owner group is automatically requested for review. At least
   **one approving review** is required to merge.

### Draft PRs

It is encouraged to open a **draft PR** early to get feedback from the team or to take
advantage of GitHub Actions before the code is ready for review. Draft PRs are less
subject to the commit organization and release notes rules, but should still contain
understandable, well-commented code when review is requested.

### Interaction with the mirror branches

Mirror branches are not a target for development PRs. The `port-to-master` label signals
that a PR's changes are intended for the public repository. When a labelled PR is merged
into a development branch, an automated PR is created against that line's mirror branch
— `REL_3_X_internal` → `REL_3_X_master`, and `internal` → `master`. We immediately merge
this automated PR (assuming the changes look equivalent). During the release process, we
push from the internal mirror branch to the public repository.

Do **not** apply the label to a PR that touches internal-only paths: the conventions
check fails when `port-to-master` is combined with changes under `.github/internal`,
`internal/`, `.claude/`, `.github/foundation`, or `.github/workflows/*-internal.yml`.

---

## After Your PR is Merged

Once your PR is merged, do the following cleanup steps:

1. **Delete your remote branch** — click "Delete branch" on the merged PR page on
   GitHub, or via the terminal:

   ```bash
   git push origin --delete dev/bar-XXXX
   ```

2. **Delete your local branch:**

   ```bash
   git checkout REL_3_X_internal
   git branch -d dev/bar-XXXX
   ```

3. **Update Jira** — open the ticket and fill in `Actual Developer Days` with the
   time spent. The ticket status is updated automatically by the GitHub integration,
   but this field requires manual input.

---

## Jira Ticket Automation

PR and branch actions automatically update Jira ticket statuses. You should rarely need
to update them manually.

| GitHub Action | Jira Status |
| --- | --- |
| Push a branch named `dev/bar-XXXX` | `Implementing` |
| Mark PR as ready for review / Re-request review | `Ready for Review` |
| Reviewer requests changes | `Require Changes` |
| PR merged with `port-to-master` label | `Ready for Release` |
| PR merged without `port-to-master` label | `Done` |

**Required Jira fields** when assigning tickets to the sprint:

- [`Capitalizable`]([https://enterprisedb.atlassian.net/wiki/spaces/PD/pages/5289934893/How-To+Guide+--+2025+Internally+Developed+Software+Capitalization](https://enterprisedb.atlassian.net/wiki/spaces/PD/pages/5289934893/How-To+Guide+--+2025+Internally+Developed+Software+Capitalization))
  and [`Dev Categorization`]([https://enterprisedb.atlassian.net/wiki/spaces/PD/pages/5757861891/Jira+Categorization+Field](https://enterprisedb.atlassian.net/wiki/spaces/PD/pages/5757861891/Jira+Categorization+Field)):
  Please refer to the official team Confluence documentation for accurate
  guidelines on how to set these.
- `Estimated Developer Days`: fill in your estimate.

Fill in `Actual Developer Days` when the work is complete.

---

## Running Unit Tests

Tests use `pytest` via `uv`. The test suite follows the **Given-When-Then** BDD style
with inline comments (`# GIVEN`, `# WHEN`, `# THEN`).

```bash
# Run the full test suite
uv run pytest tests/

# Run a specific test file
uv run pytest tests/test_backup.py -v

# Filter tests by name pattern
uv run pytest tests/ -k "test_keyboard_interrupt"

# Run with coverage report
uv run pytest --cov src/barman --cov-report term-missing tests/
```

### Key Test Helpers

The `tests/testing_helpers.py` module provides shared helpers used across the test
suite:

- `build_backup_manager()` — creates a fully mocked `BackupManager` instance
- `build_mocked_server()` — creates a mocked `Server` instance
- `build_config_from_dicts()` — builds a `Config` object from dictionaries

### Mocking Guidelines

- Use `@patch` decorators and `MagicMock` for isolating units under test
- `MagicMock(name=...)` does **not** set the `.name` attribute — set it explicitly after
  creation: `mock.name = "value"`
- Use `@pytest.mark.parametrize` to cover multiple scenarios efficiently

### Troubleshooting

If `psycopg2` fails to build from source locally due to missing `libpq` development
headers, temporarily replace it with `psycopg2-binary` in `pyproject.toml` under
`[project] dependencies`:

```python
# Before (original)
"psycopg2 >= 2.4.2",
# After (temporary local workaround)
"psycopg2-binary >= 2.4.2",
```

> **Warning:** Revert this change before committing. Do not push `psycopg2-binary`
> to the repository.

---

## Running Linters

```bash
# Auto-format with ruff
uv run ruff format .

# Run ruff linter
uv run ruff check .

# Fix auto-fixable issues
uv run ruff check --fix .
```

The `ruff` configuration is defined in `pyproject.toml` under `[tool.ruff]`. It
enforces copyright headers, line length of 88 characters, and checks for common
errors, style issues, and import ordering.

---

## Building Documentation

Documentation is built with Sphinx from the `docs/` directory.

```bash
# Build HTML docs
uv run --locked --all-extras --no-dev --group docs make -C docs html

# Clean build artifacts
make -C docs clean
```

To visualize the HTML output locally after building:

```bash
open docs/_build/html/index.html
```

Documentation source files are in reStructuredText (`.rst`) format. When adding new
commands or features, update the corresponding files in `docs/user_guide/` and
`docs/contributor_guide/`.

---

## Triggering Packaging in PRs

Add the **`run-packaging`** label to a PR to trigger the packaging workflow.
This builds and validates the release artifacts. We only trigger this in
certain situations:

- When you need to manually test the packages for some reason
- When you make changes that are expected to affect the packages

In general, avoid building packages during the CI/CD of PRs to save
unnecessary costs and time.

---

## Triggering Integration Tests in PRs

Add the **`run-integration-tests`** label to a PR to trigger the integration test
workflow. We suggest triggering this workflow in a PR only if you are changing
bigger parts of the code and/or you suspect something is going to break.
Otherwise, we rely on the weekly runs to avoid unnecessary costs and times.

When triggered, this runs the full pytest-based integration test suite against
real PostgreSQL instances across multiple combinations of:

- **Distributions**: Debian 11/12, RHEL 8/9/10, SLES 15.7, Ubuntu 22.04/24.04
- **PostgreSQL flavours**: `pg` (PostgreSQL), `pge` (Postgres Extended), `epas` (EPAS)
- **PostgreSQL versions**: 13 through 18
- **Encryption modes**: `plain` and `tde` (TDE is only available for EPAS/PGE 15+)

The workflow also runs automatically every Monday at midnight UTC to catch regressions.

---

## Release Notes

Every user-facing change (bug fix, new feature, or notable improvement) requires a
release note. Create a YAML file at `release_notes/bar-XXXX.yaml`:

```yaml
---
- summary: Short one-line description of the change
  description: |
    Detailed description with markdown support. Explain the impact
    to the user, not the internal implementation.
  type: minor_change
  jira_tickets:
    - BAR-XXXX
```

Valid values for `type` are defined in `release_notes/relnote.yml.template`:
`notable_change`, `minor_change`, `bugfix` and `breaking_change`.

Release notes are **public and user-facing**. Do not reference internal class names,
method names, or implementation details. Where a change affects a command-line option,
verify the option's spelling against the argument parser — internal keyword arguments
are not always spelled the same way as the option they back.
