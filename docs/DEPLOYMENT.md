# Deployment guide

The pipeline can run in four ways. Pick **one** scheduler per environment, since two schedulers
running the same flow will double-send digests.

| Mode | Command | Best for |
| --- | --- | --- |
| Always-on watcher | `python watcher.py` | Near-real-time "new submission" alerts (checks every 10 s) |
| Prefect `serve` | `python serve.py` | Simple scheduled runs (default: every 10 min) managed from the Prefect UI |
| One-shot job | `python job.py` | Container jobs, cron, manual runs |
| Direct cron call | see below | A small VM that runs once a day |

All modes read the same environment variables (see the [configuration table](../README.md#configuration))
and the same three Prefect blocks (`gsg-azure-sql`, `gsg-google-service-account`, `gsg-smtp`).

## Option A: Linux VM with system cron (daily digest)

1. Create an Ubuntu VM and connect over SSH.
2. Copy the project to `/opt/forms-pipeline`. Install Python 3.12, `venv`, `cron`, `tzdata` and the
   Microsoft ODBC Driver 18 for SQL Server. Create `.venv` and `pip install -r requirements.txt`.
3. Log in to Prefect for the same Linux user: `.venv/bin/prefect cloud login`. Pick the workspace
   that holds the three blocks. The VM needs network access to Azure SQL (firewall rule), Prefect,
   Google APIs and your SMTP provider.
4. Set the VM timezone. Cron uses the system timezone, not the Python process:

   ```bash
   sudo timedatectl set-timezone Asia/Hebron
   sudo systemctl enable --now cron
   ```

5. Add a single line with `crontab -e`:

   ```cron
   0 8 * * * cd /opt/forms-pipeline && /usr/bin/flock -n /opt/forms-pipeline/daily.lock /opt/forms-pipeline/.venv/bin/python -c 'from flow import azure_forms_to_google_sheets; azure_forms_to_google_sheets(spreadsheet_id="YOUR_GOOGLE_SHEET_ID", worksheet_name="Sheet1", form_id=1, send_email_notification=True, smtp_secret_block_name="gsg-smtp", source_timezone="Asia/Hebron")' >> /opt/forms-pipeline/daily.log 2>&1
   ```

   `flock` prevents overlapping runs. Cron does not replay runs missed while the VM was off.

> Running that command by hand refreshes the real Sheet and can send real email. It is not a dry run.

## Option B: Container job

The included `Dockerfile` installs the ODBC drivers and the application code only. Credentials are
**not** baked into the image.

```bash
docker build -t forms-to-sheets .
docker run --rm \
  -e PREFECT_API_URL=... -e PREFECT_API_KEY=... \
  -e SPREADSHEET_ID=... -e EMAIL_FROM=... -e EMAIL_TO=... \
  forms-to-sheets                      # runs job.py once
```

To run the watcher in a container instead, override the command: `python watcher.py`.

On Azure Container Apps Jobs, cron expressions are evaluated in **UTC**. 08:00 in Palestine is
`0 5 * * *` during UTC+03:00 and `0 6 * * *` during UTC+02:00, so the expression needs updating when
the clock changes. Do not schedule both hours.

## Email behaviour by mode

| Mode | Email contents | Repeat protection |
| --- | --- | --- |
| `notification_mode="digest"` | Everything dated in the last 24 elapsed hours | None. A rerun can resend the same digest |
| `notification_mode="new"` | Only submissions above the stored Submission ID | Prefect Variable watermark, moved after SMTP accepts the message |

For continuous alerting use `"new"` (the default for `watcher.py`, `serve.py` and `job.py`).

## References

- [Create an Azure Linux VM](https://learn.microsoft.com/en-us/azure/virtual-machines/linux/quick-create-portal)
- [Install the Microsoft ODBC Driver 18 on Linux](https://learn.microsoft.com/en-us/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server)
- [Azure Container Apps Jobs](https://learn.microsoft.com/en-us/azure/container-apps/jobs)
