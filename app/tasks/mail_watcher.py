"""Celery Beat task for polling the dedicated JD inbox every 2 minutes."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from app.celery_app import celery_app
from app.services.mail_ingest import poll_jd_mailbox_once

logger = logging.getLogger(__name__)


@celery_app.task(name="app.tasks.mail_watcher.poll_jd_inbox", autoretry_for=())
def poll_jd_inbox(force: bool = False) -> dict[str, Any]:
    """Poll configured IMAP mailbox for incoming JD emails and queue auto-posts."""
    return asyncio.run(poll_jd_mailbox_once(force=force))

