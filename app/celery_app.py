"""Celery application configuration and Beat schedule."""

from __future__ import annotations

import os

from celery import Celery
from celery.schedules import crontab
from dotenv import load_dotenv

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL", "").strip() or "redis://localhost:6379/0"

celery_app = Celery(
    "bd_agent",
    broker=REDIS_URL,
    backend=REDIS_URL,
    include=[
        "app.tasks.watcher",
        "app.tasks.analyser",
        "app.tasks.actor",
        "app.tasks.notifier",
        "app.tasks.enrichment",
        "app.tasks.publisher",
        "app.tasks.image_gen",
        "app.tasks.free_lab",
        "app.tasks.mail_watcher",
    ],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_routes={
        "app.tasks.image_gen.*": {"queue": "image_gen"},
    },
    beat_schedule={
        "poll-jd-inbox-every-2m": {
            "task": "app.tasks.mail_watcher.poll_jd_inbox",
            "schedule": crontab(minute="*/2"),
        },
        "watch-for-posts-every-20m": {
            "task": "app.tasks.watcher.watch_for_posts",
            "schedule": crontab(minute="*/20"),
        },
        "check-for-replies-every-10m": {
            "task": "app.tasks.notifier.check_for_replies",
            "schedule": crontab(minute="*/10"),
        },
        "poll-account-health-every-6h": {
            "task": "app.tasks.actor.poll_account_health",
            "schedule": crontab(minute=0, hour="*/6"),
        },
    },
)

