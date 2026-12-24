"""
Integration tests for the `nats-outbox relay` CLI commands.

Tests are synchronous on purpose: each command calls asyncio.run(), which
cannot be nested inside the session event loop used by async tests.
"""

from pathlib import Path

import pytest
from typer.testing import CliRunner

from nats_outbox.cli import app

pytestmark = pytest.mark.integration

runner = CliRunner()


@pytest.fixture
def env_file(tmp_path: Path, db_url: str) -> str:
    """A .env file pointing at the test database. NATS is deliberately unreachable."""
    path = tmp_path / "outbox.env"
    path.write_text(f"OUTBOX_DATABASE_URL={db_url}\nOUTBOX_NATS_URL=nats://127.0.0.1:1\n")
    return str(path)


def test_cleanup_reads_env_file_and_does_not_need_nats(env_file: str) -> None:
    result = runner.invoke(app, ["relay", "cleanup", "--env-file", env_file])

    assert result.exit_code == 0, result.output
    assert "Cleanup complete: 0 row(s) deleted." in result.output


def test_requeue_dry_run_reads_env_file(env_file: str) -> None:
    result = runner.invoke(app, ["relay", "requeue", "--dry-run", "--env-file", env_file])

    assert result.exit_code == 0, result.output
    assert "Would requeue 0 event(s)." in result.output


def test_inbox_cleanup_reads_env_file(env_file: str) -> None:
    result = runner.invoke(app, ["inbox", "cleanup", "--env-file", env_file])

    assert result.exit_code == 0, result.output
    assert "Inbox cleanup complete: 0 row(s) deleted." in result.output
