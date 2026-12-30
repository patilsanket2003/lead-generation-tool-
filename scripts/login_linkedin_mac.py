#!/usr/bin/env python3
"""Open a compact visible Chromium window on macOS to log into LinkedIn normally,
save the session cookies to .sessions/<identity>.cookies.json, and optionally upload
them to the Lightsail bd-agent-api-1 container.

Usage:
  .venv/bin/python scripts/login_linkedin_mac.py --identity bd-bot-1 --upload
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SESSIONS_DIR = PROJECT_ROOT / ".sessions"

DEFAULT_SSH_HOST = "ubuntu@2406:da1c:f87:4400:2c8f:6854:ed31:dfbc"
DEFAULT_SSH_KEY = (
    "/Users/sanketpatil/Desktop/project zodiac business call agent/"
    "linkedin/LightsailDefaultKey-ap-southeast-2.pem"
)


def _validate_identity(name: str) -> str:
    clean = name.strip()
    if not clean or not all(c.isalnum() or c in {"-", "_"} for c in clean):
        raise ValueError("Identity name may only contain letters, digits, '-' and '_'.")
    return clean


def _has_li_at(cookies: list[dict]) -> bool:
    return any(
        isinstance(c, dict) and c.get("name") == "li_at" and bool(c.get("value"))
        for c in cookies
    )


def _upload_to_lightsail(local_path: Path, identity: str, host: str, key_path: str) -> None:
    if not Path(key_path).exists():
        print(f"[upload] SSH key not found at {key_path}", file=sys.stderr)
        sys.exit(2)

    remote_tmp = f"/tmp/{identity}.cookies.json"
    ssh_opts = [
        "-i", key_path,
        "-o", "ConnectTimeout=15",
        "-o", "StrictHostKeyChecking=yes",
        "-o", "BatchMode=yes",
    ]
    print(f"[upload] Copying session to {host} ...")
    subprocess.run(
        ["scp", *ssh_opts, str(local_path), f"{host}:{remote_tmp}"],
        check=True,
    )
    remote_cmd = (
        f"docker exec bd-agent-api-1 mkdir -p /app/.sessions && "
        f"docker cp {remote_tmp} bd-agent-api-1:/app/.sessions/{identity}.cookies.json && "
        f"docker exec bd-agent-api-1 chmod 600 /app/.sessions/{identity}.cookies.json && "
        f"rm -f {remote_tmp}"
    )
    subprocess.run(["ssh", *ssh_opts, host, remote_cmd], check=True)
    print(f"[upload] Installed /app/.sessions/{identity}.cookies.json in bd-agent-api-1.")


def main() -> int:
    parser = argparse.ArgumentParser(description="Normal visible-browser LinkedIn login for BD Agent.")
    parser.add_argument(
        "--identity",
        default=os.getenv("STEALTH_IDENTITY_NAME", "bd-bot-1") or "bd-bot-1",
        help="Identity name matching STEALTH_IDENTITY_NAME (default: bd-bot-1).",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=300,
        help="Seconds to wait for login to finish (default: 300).",
    )
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Upload saved cookies directly into bd-agent-api-1 on Lightsail.",
    )
    parser.add_argument("--ssh-host", default=os.getenv("LIGHTSAIL_SSH_HOST", DEFAULT_SSH_HOST))
    parser.add_argument("--ssh-key", default=os.getenv("LIGHTSAIL_SSH_KEY", DEFAULT_SSH_KEY))
    args = parser.parse_args()

    identity = _validate_identity(args.identity)
    SESSIONS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = SESSIONS_DIR / f"{identity}.cookies.json"

    print(f"Opening LinkedIn login window for identity '{identity}'...")
    print("Log in normally (email, password, any 2FA/CAPTCHA). The window closes automatically once signed in.")

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=False,
            args=["--window-size=520,720", "--disable-blink-features=AutomationControlled"],
        )
        context = browser.new_context(viewport={"width": 500, "height": 660})
        page = context.new_page()
        page.goto("https://www.linkedin.com/login", wait_until="domcontentloaded")

        deadline = time.time() + args.timeout
        saved_cookies: list[dict] = []
        while time.time() < deadline:
            if page.is_closed():
                print("Browser window closed before login completed.", file=sys.stderr)
                browser.close()
                return 1
            cookies = context.cookies(["https://www.linkedin.com"])
            if _has_li_at(cookies):
                # Give LinkedIn a moment to settle any secondary cookies.
                time.sleep(2)
                saved_cookies = context.cookies(["https://www.linkedin.com"])
                break
            time.sleep(1.5)

        browser.close()

    if not _has_li_at(saved_cookies):
        print("Timed out waiting for LinkedIn login (no li_at cookie detected).", file=sys.stderr)
        return 1

    out_path.write_text(json.dumps(saved_cookies, indent=2), encoding="utf-8")
    os.chmod(out_path, 0o600)
    print(f"Saved {len(saved_cookies)} LinkedIn cookie(s) to {out_path} (chmod 600).")

    if args.upload:
        _upload_to_lightsail(out_path, identity, args.ssh_host, args.ssh_key)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
