"""Check SMTP login without sending email, querying Azure, or updating Sheets."""

import argparse
import json
import os
import smtplib
from pathlib import Path

from dotenv import load_dotenv
from prefect.blocks.system import Secret

from email_notifications import check_smtp_connection, smtp_settings_from_env


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--env", action="store_true",
        help="Check local .env/environment settings instead of the saved Prefect secret.",
    )
    parser.add_argument("--block", default="gsg-smtp", help="Prefect SMTP secret name.")
    args = parser.parse_args()
    try:
        if args.env:
            load_dotenv(Path(__file__).with_name(".env"))
            settings = smtp_settings_from_env(os.environ)
        else:
            value = Secret.load(args.block).get()
            settings = json.loads(value) if isinstance(value, str) else value
        if not isinstance(settings, dict):
            raise ValueError("SMTP secret must contain a JSON object with SMTP settings")
        check_smtp_connection(settings)
    except (smtplib.SMTPException, OSError, ValueError, RuntimeError) as error:
        print(f"SMTP check failed: {error}")
        return 1
    print("SMTP connection, TLS, and authentication succeeded. No email was sent.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
