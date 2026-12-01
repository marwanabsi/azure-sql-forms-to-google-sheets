"""One-shot entry point for scheduled jobs (container job, cron, manual runs).

Runs the flow once in "new submissions only" mode. It shares the Prefect Variable
watermark with `watcher.py`, so a submission is never announced twice.
"""

import sys

from email_notifications import EMAIL_TO
from flow import azure_forms_to_google_sheets
from settings import SPREADSHEET_ID


def main() -> int:
    azure_forms_to_google_sheets(
        spreadsheet_id=SPREADSHEET_ID,
        worksheet_name="Sheet1",
        form_id=1,
        send_email_notification=True,
        smtp_secret_block_name="gsg-smtp",
        source_timezone="Asia/Hebron",
        notification_mode="new",
        recipients=list(EMAIL_TO),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
