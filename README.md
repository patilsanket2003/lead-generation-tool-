# BD Agent

Automated LinkedIn staffing business development pipeline built with FastAPI, Celery, Redis, PostgreSQL, Apify, and `agentic-stealth-browser`.

## Architecture

- **Watcher (`app/tasks/watcher.py`)**: Polls Apify `memo23/linkedin-posts-scraper` every 20 minutes using queries from `config/searches.yaml`, deduplicates on `posts.source_post_id`, and enqueues `analyse_post`.
- **Analyser (`app/tasks/analyser.py`)**: Loads `config/prompts/analyse_post.md` and `config/prompts/match_client.md` at runtime, validates strict JSON responses with Pydantic (`AnalysisResult`, `ClientMatch`), scores vendor requirements, and enqueues `execute_outreach` (plus `enrich_prospect`).
- **Actor (`app/tasks/actor.py`)**: Enforces circuit breaker (`account_health.restricted_at`), Redis daily rate limits (`config/rate_limits.yaml`), and 14-day warm-up limits (`check_warmup`), then drafts and posts comments, connection requests, and DMs via `agentic-stealth-browser`.
- **Notifier (`app/tasks/notifier.py`)**: Polls actioned posts every 10 minutes for author replies and sends HTML notifications to Telegram.
- **Enrichment (`app/tasks/enrichment.py`)**: Enriches author profiles via Apify (`apify_free_limited` if fields are missing) and links them via `post_prospects`, plus discovers B2B decision makers via `pipelinelabs/lead-scraper-apollo-zoominfo-lusha-ppe`.
- **Dashboard & Export (`app/main.py`, `app/services/data_export.py`)**: Web UI at `http://localhost:8000/` with `Leads`, `Contacts`, `Data Sheet` (built-in spreadsheet + CSV, Excel `.xlsx`, PDF, and JSON exports), `Setup`, and `Activity` tabs. Connection requests are disabled by default (`ENABLE_LINKEDIN_CONNECT=false`).

## Free Tier Limitations

- Apify free tier is limited to **5 results per run** for some LinkedIn actors and **\$5 credit per month**. Running every 20 minutes will exhaust the monthly credit quickly; use it to validate the pipeline, then upgrade before continuous operation.
- `agentic-stealth-browser` **does not solve CAPTCHAs** and **is not a wire-level uTLS stack**. When a block/challenge is detected (`BlockDetected`), automation stops immediately, logs `CRITICAL` to `audit_log`, trips the circuit breaker, and sends a Telegram alert for human intervention.
- **Running from a datacenter IP will likely trigger detection.** Use your home connection for local testing and attach a residential proxy via `PROXY_URL` for production.

## Warm-Up

The stealth browser wrapper enforces a **14-day graduated ramp-up** (`check_warmup` against `account_health.warmup_day` and `config/rate_limits.yaml`). Do not attempt high-volume actions before the 14-day warm-up completes.

## Compliance

Automating LinkedIn violates LinkedIn's User Agreement. Operate only with a dedicated account, keep volumes conservative, and accept the account restriction risk.

## Setup

1. Copy `.env.example` to `.env` and fill in your credentials (`DATABASE_URL`, `REDIS_URL`, `APIFY_TOKEN`, `OPENAI_API_KEY`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `STEALTH_IDENTITY_NAME`, optional `PROXY_URL`).
2. Populate `db/seed_clients.csv` with your real past client placements (columns: `industry,role_placed,client_name,key_skills,anonymised`).
3. Start the stack:
   ```bash
   docker compose up --build -d
   ```
4. Import your client seed rows:
   ```bash
   docker compose exec api python scripts/import_clients.py
   ```
5. Verify health:
   ```bash
   curl http://localhost:8000/health
   ```

## Tests

```bash
pytest -v
```

To run the live stealth browser smoke test:

```bash
RUN_INTEGRATION=1 pytest tests/test_stealth_browser.py -v
```

