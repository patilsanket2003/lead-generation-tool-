"""Deduplication tests verifying source_post_id uniqueness in posts."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from app.tasks import watcher


def test_duplicate_source_post_id_inserts_only_once(monkeypatch) -> None:
    """Inserting the same source_post_id twice must persist only one row."""
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE posts ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                "source TEXT NOT NULL, "
                "source_post_id TEXT NOT NULL UNIQUE, "
                "author_name TEXT, "
                "author_url TEXT, "
                "author_headline TEXT, "
                "company TEXT, "
                "post_text TEXT NOT NULL, "
                "detected_at TIMESTAMP NOT NULL, "
                "status TEXT NOT NULL DEFAULT 'new'"
                ")"
            )
        )

    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)

    @contextmanager
    def _fake_session():
        session = SessionLocal()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    monkeypatch.setattr(watcher, "get_sync_session", _fake_session)

    sample_post = {
        "source": "linkedin",
        "source_post_id": "urn:li:activity:999999999",
        "author_name": "Jane Doe",
        "author_url": "https://www.linkedin.com/in/jane-doe",
        "author_headline": "VP Engineering",
        "company": "Acme Corp",
        "post_text": "Looking for a staffing vendor for senior Python engineers.",
        "detected_at": datetime.now(timezone.utc),
    }

    first_id = watcher.insert_post_if_new(sample_post)
    second_id = watcher.insert_post_if_new(sample_post)

    assert first_id is not None
    assert second_id is None

    with engine.connect() as conn:
        count = conn.execute(
            text("SELECT COUNT(*) FROM posts WHERE source_post_id = :pid"),
            {"pid": sample_post["source_post_id"]},
        ).scalar_one()

    assert count == 1

