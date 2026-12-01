"""Serve the flow on a 10-minute schedule (alternative to the always-on watcher).

Each run refreshes the Google Sheet and emails only the submissions that were
not announced before, to the EMAIL_TO recipients. Starting this registers a
Prefect deployment and schedule.
"""

from multiprocessing import freeze_support

from prefect.schedules import Cron

from email_notifications import EMAIL_TO
from flow import azure_forms_to_google_sheets
from settings import SPREADSHEET_ID


def main():
    azure_forms_to_google_sheets.serve(
        name="gsg-new-submission-alerts",
        schedule=Cron(
            "*/10 * * * *",
            timezone="Asia/Hebron",
        ),
        limit=1,
        parameters={
            "spreadsheet_id": SPREADSHEET_ID,
            "worksheet_name": "Sheet1",
            "form_id": 1,
            "send_email_notification": True,
            "smtp_secret_block_name": "gsg-smtp",
            "source_timezone": "Asia/Hebron",
            "notification_mode": "new",
            "recipients": list(EMAIL_TO),
        },
    )


if __name__ == "__main__":
    freeze_support()
    main()
