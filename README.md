<div align="center">

# Azure SQL Forms → Google Sheets

**A Prefect pipeline that turns normalized web-form submissions into a clean, wide Google Sheet and emails your team the moment a new submission arrives.**

![Python](https://img.shields.io/badge/python-3.12-3776AB?logo=python&logoColor=white)
![Prefect](https://img.shields.io/badge/orchestrated%20by-Prefect%203-024DFD?logo=prefect&logoColor=white)
![Azure SQL](https://img.shields.io/badge/source-Azure%20SQL-0078D4?logo=microsoftazure&logoColor=white)
![Google Sheets](https://img.shields.io/badge/sink-Google%20Sheets-34A853?logo=googlesheets&logoColor=white)
![Tests](https://img.shields.io/badge/tests-57%20passing-brightgreen)
![Docker](https://img.shields.io/badge/docker-ready-2496ED?logo=docker&logoColor=white)

</div>

---

## Why this exists

Website forms are usually stored in a normalized database: one row per submission, and **one row per answer** in a separate table. That is great for the application and painful for the people who just want to read responses. This pipeline reshapes the data into **one row per submission** in a Google Sheet that stays in sync, and sends an email with a CSV attachment whenever someone fills in the form.

| | |
| --- | --- |
| **Extract** | Reads submissions, answers and answer options from Azure SQL (`website` schema), with retries |
| **Transform** | Pivots the answer-per-row (EAV) data into a fixed 51-column layout, decoding option keys and localized values |
| **Validate** | Refuses to touch the sheet if the data is empty, has the wrong width, or has duplicate IDs |
| **Load** | Clears and rewrites the worksheet in chunks, keeping your formatting and preserving values like `+970…` |
| **Notify** | Emails new submissions (or a 24-hour digest) with an HTML summary and a CSV attachment |
| **Watch** | An always-on watcher polls every 10 seconds and only runs the full flow when something is new |

## Architecture

```mermaid
flowchart LR
    subgraph Source["Azure SQL · website schema"]
        FS[(form_submissions)]
        FQS[(form_question_submissions)]
        OPT[(options / questions)]
    end

    W["watcher.py<br/>polls MAX(id) every 10 s"]
    S["serve.py / job.py / cron<br/>scheduled runs"]

    subgraph Flow["Prefect flow · azure_forms_to_google_sheets"]
        direction TB
        E[Extract<br/>3 SQL queries · 3 retries]
        T[Transform<br/>pivot to 51 columns]
        V{Validate<br/>rows · width · unique IDs}
        L[Load<br/>clear + chunked write]
        N[Notify<br/>HTML email + CSV]
        E --> T --> V
        V -- ok --> L --> N
        V -- fail --> X([Abort · sheet untouched])
    end

    GS[(Google Sheet)]
    MAIL[/Recipients' inbox/]
    VAR[("Prefect Variable<br/>last announced ID")]

    FS --> E
    FQS --> E
    OPT --> E
    W -- new ID found --> Flow
    S --> Flow
    L --> GS
    N --> MAIL
    N <-- read / advance --> VAR
```

## From answers-per-row to one row per submission

The source stores every answer as its own row. The flow groups them by `form_submission_id` and pivots `label → value`.

```mermaid
erDiagram
    forms ||--o{ form_submissions : "form_id"
    forms ||--o{ questions : "form_id"
    form_steps ||--o{ questions : "step_id"
    form_submissions ||--o{ form_question_submissions : "form_submission_id"
    questions ||--o{ form_question_submissions : "question_id"
    questions ||--o{ options : "question_id"

    form_submissions {
        int id PK
        int form_id FK
        string meta_data "page, path, IP, referer"
        string form_data
        datetime created_at
    }
    form_question_submissions {
        int form_submission_id FK
        int question_id FK
        string label
        string value
    }
    questions {
        int id PK
        int form_id FK
        int step_id FK
    }
    options {
        int question_id FK
        string key
        string value
    }
```

**Before** (3 rows for one submission) **→ After** (1 row):

| form_submission_id | label | value |
| --- | --- | --- |
| 101 | Full name | Ada Lovelace |
| 101 | Country | UK |
| 101 | Email | ada@example.com |

| Submission ID | Forms | … | Full name | Country | Email |
| --- | --- | --- | --- | --- | --- |
| 101 | Mentorship | … | Ada Lovelace | UK | ada@example.com |

The 51 output columns are 7 submission-level fields (`Submission ID`, `Forms`, `Page`, `Page Path`, `IP Address`, `Referer`, `Date`) followed by 44 form questions. The list lives in `OUTPUT_HEADERS` in [`flow.py`](flow.py), so adapting it to your own form is a one-place change.

## How a new-submission alert works

```mermaid
sequenceDiagram
    autonumber
    participant W as watcher.py
    participant DB as Azure SQL
    participant PF as Prefect (Variable)
    participant F as Flow
    participant GS as Google Sheets
    participant SMTP as SMTP server

    loop every 10 seconds
        W->>DB: SELECT MAX(id)
        W->>PF: read last announced ID
        alt no new submission
            W-->>W: sleep
        else newer ID found
            W->>W: wait 20 s so answers finish saving
            W->>F: run flow (mode = new)
            F->>DB: extract + pivot
            F->>GS: refresh worksheet
            F->>SMTP: send email with CSV
            SMTP-->>F: accepted
            F->>PF: advance watermark
        end
    end
```

The watermark moves **only after the SMTP server accepts the message**, so a failed send is retried and a successful one is never repeated.

### Two notification modes

| | `digest` | `new` (default for the watcher) |
| --- | --- | --- |
| Email contains | Everything dated in the last 24 elapsed hours | Only submissions above the stored Submission ID |
| Repeat protection | None, a rerun can resend | Prefect Variable watermark |
| First run | Sends if there is data | Records a baseline and sends nothing (no mass-mailing history) |
| Typical use | Daily summary | Instant alerts |

## Built to fail safely

```mermaid
stateDiagram-v2
    [*] --> Watching
    Watching --> Watching: no new ID
    Watching --> Settling: newer ID found
    Settling --> RunningFlow: after 20 s
    RunningFlow --> Watching: success, watermark advanced
    RunningFlow --> BackingOff: flow failed
    BackingOff --> Watching: wait elapsed, retry
```

After a failure the watcher never retries in a tight loop. The wait doubles each time and is capped at 15 minutes:

```mermaid
xychart-beta
    title "Back-off between retries after consecutive failures"
    x-axis ["1st", "2nd", "3rd", "4th", "5th"]
    y-axis "Seconds to wait" 0 --> 1000
    line [120, 240, 480, 900, 900]
```

Other guard rails:

- **Empty extract never wipes the sheet.** Validation fails before the clear step.
- **Idempotent full refresh.** Re-running does not duplicate rows.
- **Formatting is preserved.** Only cell values are cleared, and writes are chunked (250 rows).
- **`RAW` writes** keep phone numbers like `+970…` from being converted to numbers.
- **Duplicate answer labels** in one submission are joined with ` | ` instead of silently dropped.
- **CSV formula protection.** Cells that start like formulas (`=`, `+`, `-`, `@`) are prefixed so a spreadsheet will not run them.
- **HTML-escaped email body.** Submitted text cannot inject markup.
- **TLS always verified.** `starttls` and implicit `ssl` both check the server certificate; failed logins are not retried.
- **One process, one loop.** Runs can never overlap.

## Project layout

```text
.
├── flow.py                 # Extract → transform → validate → load (Prefect flow)
├── email_notifications.py  # Email building, SMTP, digest and new-submission logic
├── watcher.py              # Always-on 10-second watcher with back-off
├── serve.py                # Serve the flow on a cron schedule
├── job.py                  # One-shot entry point (containers, cron, manual)
├── settings.py             # Env-driven settings (sender, recipients, sheet id)
├── setup_blocks.py         # One-time creation of the Prefect blocks
├── check_email.py          # Verify SMTP login without sending anything
├── check_connections.py    # Verify the Prefect blocks and SQL connectivity
├── scripts/                # Read-only helpers for inspecting source data
├── tests/                  # 57 offline unit tests
├── docs/DEPLOYMENT.md      # VM, cron and container deployment
├── Dockerfile
├── requirements.txt
└── .env.example
```

```mermaid
pie showData
    title Non-blank lines of Python by area
    "Flow (ETL)" : 665
    "Email and SMTP" : 890
    "Watcher" : 123
    "Entry points and settings" : 72
    "Setup and diagnostics" : 159
    "Tests" : 534
```

## Quick start

### 1. Install

Windows and Linux both need the [Microsoft ODBC Driver 18 for SQL Server](https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server).

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Connect Prefect

Use Prefect Cloud or your own server, then log in as usual (`prefect cloud login`).

### 3. Prepare Google

1. Create a Google Cloud service account and enable the **Google Sheets API**.
2. Download its JSON key and keep it **outside the repository**.
3. Share the target Sheet with the service account's `client_email` as **Editor**.

### 4. Configure

```bash
cp .env.example .env     # then edit the values
```

#### Configuration

| Variable | Purpose |
| --- | --- |
| `AZURE_SQL_HOST`, `AZURE_SQL_PORT`, `AZURE_SQL_DATABASE` | Azure SQL server and database |
| `AZURE_SQL_USER`, `AZURE_SQL_PASSWORD` | SQL login |
| `ODBC_DRIVER` | ODBC driver name (default `ODBC Driver 18 for SQL Server`) |
| `GOOGLE_SERVICE_ACCOUNT_FILE` | Path to the service-account JSON key |
| `SPREADSHEET_ID` | The id in the Sheet URL between `/d/` and `/edit` |
| `SMTP_HOST`, `SMTP_PORT`, `SMTP_SECURITY` | Mail server. `starttls` (587) or `ssl` (465) |
| `SMTP_USER`, `SMTP_PASSWORD` | SMTP login. Use an app password for Gmail |
| `EMAIL_FROM` | Visible From address (must match the SMTP account or an authorized alias) |
| `EMAIL_TO` | Comma-separated alert recipients |
| `WATCH_INTERVAL_SECONDS` / `WATCH_SETTLE_SECONDS` | Optional watcher tuning (defaults 10 and 20) |

### 5. Create the Prefect blocks

```bash
python setup_blocks.py
```

| Block | Type | Holds |
| --- | --- | --- |
| `gsg-azure-sql` | SQLAlchemy connector | Azure SQL connection (MSSQL via pyodbc) |
| `gsg-google-service-account` | Secret | The Google service-account JSON |
| `gsg-smtp` | Secret | SMTP settings (created when `SMTP_PASSWORD` is set) |

Secrets live in Prefect, not in the code or the image. To update only the email credentials later, run `python setup_blocks.py --email-only`.

### 6. Verify, then run

```bash
python check_connections.py      # blocks load and SELECT 1 works
python check_email.py            # SMTP login works (sends nothing)
```

```python
from flow import azure_forms_to_google_sheets

azure_forms_to_google_sheets(
    spreadsheet_id="YOUR_GOOGLE_SHEET_ID",
    worksheet_name="Sheet1",
    form_id=1,
)
```

> This refreshes the real Sheet and may send real email. The first run in `new` mode only records a baseline and sends nothing.

Then pick how it should run continuously. See the [deployment guide](docs/DEPLOYMENT.md).

| Command | Behaviour |
| --- | --- |
| `python watcher.py` | Always on, checks every 10 s, alerts within about 30 s |
| `python serve.py` | Prefect-managed schedule (every 10 min) |
| `python job.py` | Run once, then exit |

## Testing

```bash
python -m pytest tests -q
```

All 57 tests run offline: SMTP, Prefect secrets, Azure extraction and Sheet writes are mocked, so no email is sent and no production data is touched.

## Troubleshooting

**Gmail `535 BadCredentials`.** Gmail needs a [Google app password](https://support.google.com/accounts/answer/185833) (requires 2-Step Verification), not your normal password. It must belong to the account in `SMTP_USER`. Then:

```bash
python check_email.py --env        # test your local .env
python setup_blocks.py --email-only # push it to the gsg-smtp block
python check_email.py              # test the stored block
```

Editing `.env` alone does not update the Prefect block. Restart `serve.py` or `watcher.py` after changing code.

**A metadata column (Page, IP Address, Referer…) is blank.** `meta_data` is JSON whose keys vary by site. Inspect one real value with `scripts/inspect_data.py` and add its key to `META_ALIASES` in `flow.py`. Question columns are unaffected, since they use the answer labels directly.

**Find the right `form_id`.** Pass `form_id` so unrelated forms do not create mostly empty rows:

```sql
SELECT id, name, slug, type, status FROM website.forms ORDER BY id DESC;
```

## Adapting it to your form

1. Edit `OUTPUT_HEADERS` in `flow.py` to match your form's question labels (the first 7 columns are metadata).
2. Add any new metadata keys to `META_ALIASES`.
3. Adjust the HTML in `build_submission_email` if you want a different email layout.

## Security

- No credentials are stored in the repository. `.env`, `credentials/` and key files are git-ignored.
- The Docker image contains application code only. Secrets come from Prefect blocks and environment variables.
- Sender and recipient addresses are configuration, not code.
