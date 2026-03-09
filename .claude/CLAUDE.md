# CLAUDE.md

## Project Overview

Barman (Backup and Recovery Manager) - an enterprise/internal fork for PostgreSQL backup management. Supports local and cloud storage (S3, Azure Blob, GCS) for both backups and WAL files.

## Development Environment

- **Testing**: `tox -e py -- tests/test_file.py -v` (use `-k pattern` to filter tests)
- **Formatting**: `tox -e black` (auto-formats with black)
- **Linting**: `tox -e flake8` (requires Python 3.7, may not be available locally)
- **Local testing note**: `psycopg2` requires libpq development headers to build from source, which may not be available locally — temporarily swap to `psycopg2-binary` in `setup.py` when running tox, as it embeds the required libraries in the wheel. Don't commit the change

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

- Location: `release_notes/bar-XXXX.yaml`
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
