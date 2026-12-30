FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --upgrade pip && \
    pip install \
        fastapi \
        "uvicorn[standard]" \
        websockets \
        celery \
        redis \
        asyncpg \
        sqlalchemy \
        httpx \
        pydantic \
        python-dotenv \
        apscheduler \
        pyyaml \
        numpy \
        pillow \
        psycopg2-binary \
        agentic-stealth-browser

RUN playwright install --with-deps chromium

RUN pip install --no-cache-dir openpyxl fpdf2 pypdf python-docx

COPY . /app
RUN chmod +x /app/start.sh

EXPOSE 8000

CMD ["/app/start.sh"]

