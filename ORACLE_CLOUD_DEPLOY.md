# Future Oracle Cloud (OCI) Deployment Guide

## 1. Choose the Right Always Free VM
- Shape: **VM.Standard.A1.Flex (Ampere ARM64)** — allocate **4 OCPUs, 16–24 GB RAM, 100 GB Boot Volume** (Ubuntu 22.04/24.04).
- Do **not** use `E2.1.Micro` (1 GB RAM will OOM Chromium + Postgres + WhatsApp).

## 2. Open Oracle Cloud Firewalls
1. **OCI VCN Security List:** allow TCP ingress on `80` and `443` (and `22` restricted to your IP).
2. **Ubuntu Host `iptables`:**
   ```bash
   sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
   sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
   sudo netfilter-persistent save
   ```

## 3. Configure `.env` for Safe 100-Leads/Day Operation
Add or verify these variables in `.env` on your OCI server:
```env
DASHBOARD_USERNAME=admin
DASHBOARD_PASSWORD=<strong-password>

# Keep outreach & scraping strictly separated
STEALTH_IDENTITY_NAME=bd-bot-1
SCRAPER_IDENTITIES=scraper-bot-1,scraper-bot-2
SCRAPER_STRICT_ISOLATION=true

# Datacenter IP Guard (point to Tailscale home exit/HTTP proxy OR sticky Indian residential proxy)
REQUIRE_SCRAPER_PROXY=true
SCRAPER_PROXY_URL=http://user:pass@host:port
PROXY_URL=http://user:pass@host:port

# Engine: hybrid (Free Stealth Posts/Waterfall + Apify Contacts) or stealth (100% Free)
SCRAPER_PROVIDER=hybrid

# Safe 100-leads/day pacing (IST hours)
SCRAPER_ACTIVE_START_HOUR=9
SCRAPER_ACTIVE_END_HOUR=21
SCRAPER_MAX_SEARCHES_HOUR=3
SCRAPER_MAX_SEARCHES_DAY=8
SCRAPER_MAX_PROFILES_DAY=12
SCRAPER_MIN_COOLDOWN_SEC=120

# Point to Mac Tailscale IP if running ChatGPT Chrome daemon on home broadband
CHATGPT_WORKER_URL=http://chatgpt_worker:8100
```

## 4. Launch All Services
```bash
docker compose -f docker-compose.yml -f docker-compose.oci.yml --profile automation up -d --build
```

## 5. First-Time Account Setup in UI
1. Open **Setup** -> **LinkedIn Account** -> sign in as **`bd-bot-1`** (`Main Outreach & Posting Account`).
2. Switch **Account Role** to **`Dedicated Burner Scraper Account (scraper-bot-1)`** and sign in with your secondary LinkedIn account.
3. Open **Free Lab** -> verify the **OCI Ready** badge is green (`Burner + Proxy + Isolated`).

