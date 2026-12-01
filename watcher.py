"""Always-on watcher: checks Azure SQL every 10 seconds for a new submission.

The cheap check is a single `SELECT MAX(id)`. Only when a submission with an ID
above the stored watermark appears does it run the full flow, which refreshes
the Google Sheet and emails the new submission(s) to the alert recipients.

Safety rules:
  * The "already announced" watermark is the Prefect Variable
    `gsg-last-notified-submission-id`; the flow moves it only after SMTP accepted
    the email, so nothing is announced twice.
  * A failed flow run is retried with an increasing back-off (2 min .. 15 min),
    never in a tight loop.
  * One process, one loop: runs can never overlap.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
import time
from dataclasses import dataclass

from prefect.variables import Variable
from prefect_sqlalchemy import SqlAlchemyConnector

from email_notifications import EMAIL_TO, LAST_NOTIFIED_VARIABLE
from settings import SPREADSHEET_ID

WORKSHEET_NAME = "Sheet1"
FORM_ID = 1
SQL_BLOCK = "gsg-azure-sql"
SMTP_BLOCK = "gsg-smtp"
SOURCE_TIMEZONE = "Asia/Hebron"
RECIPIENTS = list(EMAIL_TO)

CHECK_INTERVAL = float(os.getenv("WATCH_INTERVAL_SECONDS", "10"))
SETTLE_SECONDS = float(os.getenv("WATCH_SETTLE_SECONDS", "20"))
BACKOFF_START = 120.0
BACKOFF_MAX = 900.0
HEARTBEAT_SECONDS = 300.0

MAX_ID_SQL = """
SELECT MAX(fs.id)
FROM website.form_submissions AS fs
INNER JOIN website.forms AS f ON f.id = fs.form_id
WHERE fs.form_id = :form_id;
"""

log = logging.getLogger("watcher")


@dataclass
class WatchState:
    attempted_id: int = 0
    next_allowed: float = 0.0
    backoff: float = BACKOFF_START
    last_heartbeat: float = 0.0


def latest_submission_id() -> int:
    with SqlAlchemyConnector.load(SQL_BLOCK) as db:
        row = db.fetch_one(MAX_ID_SQL, parameters={"form_id": FORM_ID})
    return int(row[0]) if row and row[0] is not None else 0


def read_watermark() -> int | None:
    value = Variable.get(LAST_NOTIFIED_VARIABLE, default=None)
    return None if value is None else int(str(value))


def should_run_flow(latest_id: int, watermark: int | None, attempted_id: int) -> bool:
    """Run when there is no baseline yet, or a newer submission than anything handled."""
    if watermark is None:
        return True
    return latest_id > max(watermark, attempted_id)


def run_flow() -> None:
    from flow import azure_forms_to_google_sheets

    azure_forms_to_google_sheets(
        spreadsheet_id=SPREADSHEET_ID,
        worksheet_name=WORKSHEET_NAME,
        form_id=FORM_ID,
        send_email_notification=True,
        smtp_secret_block_name=SMTP_BLOCK,
        source_timezone=SOURCE_TIMEZONE,
        notification_mode="new",
        recipients=RECIPIENTS,
    )


def check_once(state: WatchState, now: float, sleep=time.sleep) -> None:
    """One 10-second cycle. Raises nothing for a failed flow run; it backs off."""
    latest_id = latest_submission_id()
    watermark = read_watermark()

    if now - state.last_heartbeat >= HEARTBEAT_SECONDS:
        state.last_heartbeat = now
        log.info("watching: latest submission id=%s, last announced=%s", latest_id, watermark)

    if not should_run_flow(latest_id, watermark, state.attempted_id):
        return
    if now < state.next_allowed:
        return

    log.info("new submission detected (latest id=%s, last announced=%s); waiting %ss",
             latest_id, watermark, SETTLE_SECONDS)
    sleep(SETTLE_SECONDS)
    try:
        run_flow()
    except Exception:
        state.next_allowed = time.monotonic() + state.backoff
        log.exception("flow run failed; retrying in %.0fs", state.backoff)
        state.backoff = min(state.backoff * 2, BACKOFF_MAX)
        return
    state.attempted_id = latest_id
    state.backoff = BACKOFF_START
    log.info("flow run finished for submission id=%s", latest_id)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    stopping = False

    def _stop(signum, _frame):
        nonlocal stopping
        stopping = True
        log.info("signal %s received; stopping after the current cycle", signum)

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    log.info("started: every %.0fs, recipients=%s", CHECK_INTERVAL, ", ".join(RECIPIENTS))
    state = WatchState()
    while not stopping:
        started = time.monotonic()
        try:
            check_once(state, started)
        except Exception:
            log.exception("check failed")
        remaining = CHECK_INTERVAL - (time.monotonic() - started)
        end = time.monotonic() + max(remaining, 1.0)
        while not stopping and time.monotonic() < end:
            time.sleep(0.5)
    log.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
