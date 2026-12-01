"""Deployment-specific settings, read from the environment (or a local .env).

Nothing personal lives in the source code: set these in `.env` (see
`.env.example`) or in the container/job environment.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).with_name(".env"))


def env_list(name: str) -> list[str]:
    """Comma- or semicolon-separated environment variable as a clean list."""
    raw = os.environ.get(name, "")
    parts = raw.replace(";", ",").split(",")
    return [part.strip() for part in parts if part.strip()]


EMAIL_FROM = os.environ.get("EMAIL_FROM", "").strip() or "sender@example.com"
EMAIL_TO = env_list("EMAIL_TO") or ["alerts@example.com"]
PRODUCTION_EMAIL_TO = env_list("PRODUCTION_EMAIL_TO") or list(EMAIL_TO)

SPREADSHEET_ID = os.environ.get("SPREADSHEET_ID", "").strip() or "YOUR_GOOGLE_SHEET_ID"
