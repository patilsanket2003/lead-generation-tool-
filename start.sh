#!/usr/bin/env sh
set -eu

if [ "${RUN_EMBEDDED_WORKER:-false}" = "true" ]; then
  celery -A app.celery_app:celery_app worker -Q "${CELERY_QUEUES:-celery,image_gen}" --loglevel=info --concurrency="${CELERY_CONCURRENCY:-2}" &
fi

if [ "${RUN_EMBEDDED_BEAT:-false}" = "true" ]; then
  celery -A app.celery_app:celery_app beat --loglevel=info &
fi

exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8000}"
