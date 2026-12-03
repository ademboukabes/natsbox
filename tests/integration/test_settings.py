"""Tests for OutboxSettings parsing and derived values."""

import pytest

from nats_outbox.settings import OutboxSettings

pytestmark = pytest.mark.integration


def test_nats_servers_splits_comma_separated_urls(db_url: str) -> None:
    settings = OutboxSettings(
        database_url=db_url,
        nats_url="nats://a:4222, nats://b:4222,",
    )

    assert settings.nats_servers == ["nats://a:4222", "nats://b:4222"]
