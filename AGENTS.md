# Notes for coding agents

`ultima-scraper-backend` is UltimaScraper's API, control plane, job system and
workers. UltimaScraper (`../../UltimaScraper`) runs it, and its
`AGENTS.md` covers how the repositories fit together.

## Code

- Python 3.14. The backend knows nothing of the WebUI: it never installs,
  imports or configures it, and exposes generic APIs the WebUI calls.
- The archive database's tables and Alembic migrations are defined in
  `ultima-scraper-db-archive`; `database/` here holds the code that reads and
  writes them. The API applies pending migrations when it starts, so a migration
  that fails stops the whole runtime. Check a new one with that package's
  `usdb-archive-migrate` first.
- Failure messages redact URLs (`safe_failure_text` in
  `job_system/download_manager.py`): signed links carry credentials.
- Requests to real sites with real accounts need the owner's OK first: sites
  suspend accounts that look automated.

## Tests

The backend's tests live in UltimaScraper's `tests/`, not here. Run them from
UltimaScraper with this checkout first on `PYTHONPATH`, for example
`PYTHONPATH=<this checkout> .venv/bin/python -m pytest -q tests`. Don't run
`uv sync` in a venv with editable sibling checkouts: it replaces them with the
PyPI versions.

## Working here

- More than one agent may edit this checkout at the same time. Commit only
  your own files (`git commit -- <paths>`); never commit, stash, revert or
  check out changes you didn't make. Prepare releases in a detached worktree
  from `origin/main`.
- Never log or print credentials, cookies, tokens or signed media URLs. Use
  made-up values in tests and docs (`192.0.2.x`, `example.test`).

## Releases

Tags and PyPI uploads need the maintainer's approval.

- A release is a "Release X.Y.Z" commit (the version in `pyproject.toml` and
  `uv lock`), then an annotated tag `vX.Y.Z` pushed to GitHub. `publish.yml`
  builds it with `uv build --no-sources` and publishes it to PyPI through
  trusted publishing.
- Order: DB archive and API, then the backend (raising its minimums), then
  UltimaScraper, which pins the release commits in
  `release/components.lock.json` for its images.
- Sibling packages come from git in `[tool.uv.sources]`. Plain `uv lock`
  keeps the commits already locked: use `uv lock -P <package>` to move one.
- A new third-party dependency breaks UltimaScraper's image build until this
  package is released and UltimaScraper is relocked.
