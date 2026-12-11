"""Rate limit tests using fakeredis to verify RateLimitExceeded in execute_outreach."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date

import fakeredis
import pytest

from app.tasks import actor


class _DummyResult:
    def first(self):
        return None


class _DummySession:
    def execute(self, *args, **kwargs):
        return _DummyResult()


@contextmanager
def _dummy_sync_session():
    yield _DummySession()


def test_execute_outreach_raises_rate_limit_exceeded(monkeypatch) -> None:
    """When daily cap is reached in Redis, execute_outreach raises RateLimitExceeded."""
    fake_redis = fakeredis.FakeRedis(decode_responses=True)
    identity = "test-identity"

    monkeypatch.setenv("ENABLE_LINKEDIN_ACTIONS", "true")
    monkeypatch.setenv("STEALTH_IDENTITY_NAME", identity)
    monkeypatch.setattr(actor, "_get_redis_client", lambda: fake_redis)
    monkeypatch.setattr(actor, "get_sync_session", _dummy_sync_session)
    monkeypatch.setattr(actor, "write_audit_log_sync", lambda *a, **kw: None)
    monkeypatch.setattr(
        actor,
        "load_rate_limits",
        lambda: {"daily_caps": {"comment": 2, "connect": 2, "dm": 2}},
    )

    today_key = f"rate_limit:{identity}:comment:{date.today().isoformat()}"
    fake_redis.set(today_key, 2)

    with pytest.raises(actor.RateLimitExceeded):
        actor.execute_outreach(post_id=1)

