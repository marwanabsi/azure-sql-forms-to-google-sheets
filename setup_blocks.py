"""One-time Prefect block setup.

Set the environment variables listed in .env.example, then run:
    python setup_blocks.py

Do NOT commit your service-account JSON or database password to Git.
"""

import argparse
import json
import os
from pathlib import Path
from dotenv import load_dotenv
from prefect.blocks.system import Secret
from prefect_sqlalchemy import ConnectionComponents, SqlAlchemyConnector, SyncDriver

from email_notifications import smtp_settings_from_env

def required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing environment variable: {name}")
    return value


def setup_data_blocks() -> None:
    sql = SqlAlchemyConnector(
        connection_info=ConnectionComponents(
            driver=SyncDriver.MSSQL_PYODBC,
            username=required("AZURE_SQL_USER"),
            password=required("AZURE_SQL_PASSWORD"),
            host=required("AZURE_SQL_HOST"),
            port=int(os.getenv("AZURE_SQL_PORT", "1433")),
            database=required("AZURE_SQL_DATABASE"),
            query={
                "driver": os.getenv("ODBC_DRIVER", "ODBC Driver 18 for SQL Server"),
                "Encrypt": "yes",
                "TrustServerCertificate": "no",
            },
        )
    )
    sql.save("gsg-azure-sql", overwrite=True)

    service_account_path = Path(required("GOOGLE_SERVICE_ACCOUNT_FILE"))
    Secret(value=service_account_path.read_text(encoding="utf-8")).save(
        "gsg-google-service-account",
        overwrite=True,
    )
    print("Saved Prefect blocks: gsg-azure-sql, gsg-google-service-account")


def setup_email_block() -> None:
    settings = smtp_settings_from_env(os.environ)
    Secret(value=json.dumps(settings)).save("gsg-smtp", overwrite=True)
    print("Saved Prefect block: gsg-smtp")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--email-only", action="store_true",
        help="Create/update only the SMTP secret, leaving existing data blocks alone.",
    )
    args = parser.parse_args()
    load_dotenv()
    if args.email_only:
        setup_email_block()
        return
    setup_data_blocks()
    if os.getenv("SMTP_PASSWORD"):
        setup_email_block()
    else:
        print("Email is not configured. Set SMTP_PASSWORD and run setup_blocks.py --email-only.")


if __name__ == "__main__":
    main()
