"""Import past client placements from db/seed_clients.csv into clients_experience."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

from sqlalchemy import text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.models import get_sync_session, write_audit_log_sync  # noqa: E402

CSV_PATH = PROJECT_ROOT / "db" / "seed_clients.csv"


def _parse_bool(value: str | None) -> bool:
    return str(value or "").strip().lower() in {"1", "true", "yes", "y"}


def _parse_skills(value: str | None) -> list[str]:
    raw = (value or "").strip()
    if not raw:
        return []
    delimiter = "|" if "|" in raw else ","
    return [item.strip() for item in raw.split(delimiter) if item.strip()]


def main() -> int:
    if not CSV_PATH.exists():
        msg = "MISSING_FILE_seed_clients_csv"
        write_audit_log_sync(
            level="ERROR",
            service="import_clients",
            message=msg,
            meta={"expected_path": str(CSV_PATH)},
        )
        print(msg, file=sys.stderr)
        return 1

    rows: list[dict[str, object]] = []
    with CSV_PATH.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            industry = (row.get("industry") or "").strip()
            role_placed = (row.get("role_placed") or "").strip()
            client_name = (row.get("client_name") or "").strip()
            if not (industry and role_placed and client_name):
                continue
            rows.append(
                {
                    "industry": industry,
                    "role_placed": role_placed,
                    "client_name": client_name,
                    "key_skills": _parse_skills(row.get("key_skills")),
                    "anonymised": _parse_bool(row.get("anonymised")),
                }
            )

    if not rows:
        write_audit_log_sync(
            level="WARNING",
            service="import_clients",
            message="seed_clients.csv contained zero data rows; nothing inserted.",
            meta={"path": str(CSV_PATH)},
        )
        print("No client rows found in db/seed_clients.csv; 0 rows inserted.")
        return 0

    with get_sync_session() as session:
        for row in rows:
            session.execute(
                text(
                    "INSERT INTO clients_experience "
                    "(industry, role_placed, client_name, key_skills, anonymised) "
                    "VALUES (:industry, :role_placed, :client_name, :key_skills, :anonymised)"
                ),
                row,
            )

    write_audit_log_sync(
        level="INFO",
        service="import_clients",
        message=f"Imported {len(rows)} client experience row(s).",
        meta={"count": len(rows)},
    )
    print(f"Imported {len(rows)} client row(s) into clients_experience.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

