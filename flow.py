from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from datetime import date, datetime
from typing import Any

from google.oauth2 import service_account
from googleapiclient.discovery import build
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect_sqlalchemy import SqlAlchemyConnector

from email_notifications import (
    LAST_NOTIFIED_VARIABLE,
    SOURCE_TIMEZONE,
    email_new_submissions,
    email_recent_submissions,
)


OUTPUT_HEADERS = [
    "Submission ID",
    "Forms",
    "Page",
    "Page Path",
    "IP Address",
    "Referer",
    "Date",
    "I agree to adhere to Mercy Corps Safeguarding Policy",
    "Full name",
    "Gender",
    "Country",
    "Email",
    "WhatsApp number",
    "LinkedIn profile URL",
    "How would you rate your experience in the tech industry?",
    "How would you rate your knowledge of the Palestinian tech ecosystem?",
    "Which of the following do you have experience in?",
    "Please share a few sentences of detail",
    "Do you have experience working with C-level managers?",
    "Current position",
    "Current employer",
    "Total years of experience",
    "Which of the following ways would you be interested in engaging with Palestinian talent? (Select all that apply)",
    "I would like to support in",
    "Technical specializations or technologies",
    "Other technical areas",
    "Have you worked or volunteered with GSG before?",
    "Are you looking for a paid or volunteering opportunity?",
    "Expected hourly rate in USD",
    "Markets / regions you have professional experience working in",
    "How did you hear about us?",
    "Add more detail  (on how you heard)",
    "Upload your CV",
    "Anything else you would like to share",
    "Would you like to sign up for our monthly international newsletter?",
    "Are you currently a university student",
    "What are you currently studying/what have you studied?",
    "What is your current or highest completed level of education?",
    "How many hours per month can you dedicate to mentorship? (Estimate)",
    "Preferred frequency of meetings",
    "Preferred mentorship model",
    "Would you prefer mentoring one or multiple mentees?",
    "Have you been a mentor before?",
    "What type of guidance are you most comfortable providing? (Select all that apply)",
    "If you are offering technical mentorship, please specify your area(s) of expertise.",
    "Would you be open to participating in a feedback session at the end of the program to share your experience?",
    "Comments",
    "Please share more detail",
    "Briefly describe your experience in the selected markets",
    "Non-Technical subjects you have experience in",
    "Other non-technical subjects",
]

QUESTION_HEADERS = OUTPUT_HEADERS[7:]

META_ALIASES = {
    "Page": ["page", "page_title", "pagetitle", "title", "post_title"],
    "Page Path": [
        "page_path",
        "pagepath",
        "path",
        "request_path",
        "request_uri",
        "page_url",
        "pageurl",
        "url",
    ],
    "IP Address": [
        "ip_address",
        "ipaddress",
        "ip",
        "client_ip",
        "clientip",
        "remote_addr",
        "remoteaddr",
    ],
    "Referer": ["referer", "referrer", "http_referer", "httpreferer"],
}

SUBMISSIONS_SQL = """
SELECT
    fs.id,
    fs.form_id,
    fs.form_data,
    fs.meta_data,
    fs.created_at,
    fs.updated_at,
    f.name,
    f.slug
FROM website.form_submissions AS fs
INNER JOIN website.forms AS f
    ON f.id = fs.form_id
WHERE (:form_id IS NULL OR fs.form_id = :form_id)
ORDER BY fs.id;
"""

ANSWERS_SQL = """
SELECT
    fqs.form_submission_id,
    fqs.question_id,
    fqs.label,
    fqs.value,
    fqs.created_at,
    fqs.updated_at,
    q.form_id,
    q.step_id,
    q.[order] AS question_order,
    s.title AS step_title,
    s.slug AS step_slug,
    s.[order] AS step_order
FROM website.form_question_submissions AS fqs
INNER JOIN website.form_submissions AS fs
    ON fs.id = fqs.form_submission_id
LEFT JOIN website.questions AS q
    ON q.id = fqs.question_id
LEFT JOIN website.form_steps AS s
    ON s.id = q.step_id
WHERE (:form_id IS NULL OR fs.form_id = :form_id)
ORDER BY fqs.form_submission_id, s.[order], q.[order], fqs.id;
"""

OPTIONS_SQL = """
SELECT
    o.question_id,
    o.[key],
    o.value
FROM website.options AS o
ORDER BY o.question_id, o.id;
"""


def _to_dicts(rows: list[Any], columns: list[str]) -> list[dict[str, Any]]:
    return [dict(zip(columns, row)) for row in rows]


def _normalize(value: Any) -> str:
    if value is None:
        return ""
    text = str(value).strip().lower()
    text = text.replace("\u00a0", " ")
    text = re.sub(r"\s+", " ", text)
    return text


def _safe_json(value: Any) -> Any:
    if value is None or isinstance(value, (dict, list)):
        return value
    if not isinstance(value, str):
        return value
    text = value.strip()
    if not text or text[0] not in "[{":
        return value
    try:
        return json.loads(text)
    except (json.JSONDecodeError, TypeError):
        return value


def _flatten_json(value: Any, prefix: str = "") -> dict[str, Any]:
    parsed = _safe_json(value)
    out: dict[str, Any] = {}

    if isinstance(parsed, dict):
        for key, child in parsed.items():
            current = f"{prefix}.{key}" if prefix else str(key)
            out[current] = child
            out.update(_flatten_json(child, current))
    elif isinstance(parsed, list):
        if prefix:
            out[prefix] = parsed
    elif prefix:
        out[prefix] = parsed

    return out


def _find_by_alias(payloads: list[Any], aliases: list[str]) -> str:
    wanted = {_normalize(a).replace(" ", "").replace("-", "").replace("_", "") for a in aliases}

    for payload in payloads:
        flat = _flatten_json(payload)
        for key, value in flat.items():
            leaf = key.split(".")[-1]
            norm_key = _normalize(leaf).replace(" ", "").replace("-", "").replace("_", "")
            if norm_key in wanted and value not in (None, "", [], {}):
                return _stringify(value)
    return ""

def _localized_value(value: Any) -> str:
    parsed = _safe_json(value)

    if isinstance(parsed, dict):
        return _stringify(
            parsed.get("en")
            or parsed.get("ar")
            or next(iter(parsed.values()), "")
        )

    return _stringify(value)

def _stringify(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (datetime, date)):
        return value.isoformat(sep=" ") if isinstance(value, datetime) else value.isoformat()
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, list):
        return "; ".join(_stringify(v) for v in value if v not in (None, ""))
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value).strip()


def _decode_answer(
    value: Any,
    question_id: Any,
    option_lookup: dict[int, dict[str, str]],
) -> str:

    if value is None:
        return ""

    qid = int(question_id) if question_id is not None else None

    choices = (
        option_lookup.get(qid, {})
        if qid is not None
        else {}
    )

    parsed = _safe_json(value)

    if isinstance(parsed, list):

        decoded = [
            choices.get(
                str(item),
                _localized_value(item)
            )
            for item in parsed
        ]

        return "; ".join(
            item
            for item in decoded
            if item
        )

    if isinstance(parsed, dict):

        if "path" in parsed:

            return _stringify(
                parsed.get("original")
                or parsed.get("path")
            )

        selected: list[str] = []

        for key, item in parsed.items():

            if item in (
                True,
                1,
                "1",
                "true",
                "True",
                "yes",
                "Yes",
            ):

                selected.append(
                    choices.get(
                        str(key),
                        _localized_value(key)
                    )
                )

            elif item not in (
                False,
                0,
                "0",
                "false",
                "False",
                None,
                "",
            ):

                selected.append(
                    choices.get(
                        str(item),
                        _localized_value(item)
                    )
                )

        if selected:
            return "; ".join(selected)

        return _localized_value(parsed)

    text = _stringify(parsed)

    if text in choices:
        return choices[text]

    tokens = [
        token.strip()
        for token in re.split(r"[;,]", text)
        if token.strip()
    ]

    if (
        len(tokens) > 1
        and all(token in choices for token in tokens)
    ):

        return "; ".join(
            choices[token]
            for token in tokens
        )

    return text


def _append_unique(target: dict[str, list[str]], key: str, value: str) -> None:
    if not value:
        return
    values = target.setdefault(key, [])
    if value not in values:
        values.append(value)


def _column_letter(n: int) -> str:
    letters = ""
    while n:
        n, rem = divmod(n - 1, 26)
        letters = chr(65 + rem) + letters
    return letters


@task(name="Extract Azure form data", retries=3, retry_delay_seconds=30)
def extract_source(
    sql_block_name: str,
    form_id: int | None = None,
) -> dict[str, list[dict[str, Any]]]:

    logger = get_run_logger()

    params = {
        "form_id": form_id
    }

    with SqlAlchemyConnector.load(sql_block_name) as db:

        logger.info(
            "Extracting submissions from Azure SQL..."
        )

        submission_rows = db.fetch_all(
            SUBMISSIONS_SQL,
            parameters=params,
        )

        logger.info(
            "Extracting question answers from Azure SQL..."
        )

        answer_rows = db.fetch_all(
            ANSWERS_SQL,
            parameters=params,
        )

        logger.info(
            "Extracting question options from Azure SQL..."
        )

        option_rows = db.fetch_all(
            OPTIONS_SQL
        )


    submissions = _to_dicts(
        submission_rows,
        [
            "id",
            "form_id",
            "form_data",
            "meta_data",
            "created_at",
            "updated_at",
            "form_name",
            "form_slug",
        ],
    )

    answers = _to_dicts(
        answer_rows,
        [
            "form_submission_id",
            "question_id",
            "label",
            "value",
            "created_at",
            "updated_at",
            "form_id",
            "step_id",
            "question_order",
            "step_title",
            "step_slug",
            "step_order",
        ],
    )

    options = _to_dicts(
        option_rows,
        [
            "question_id",
            "key",
            "value",
        ],
    )

    logger.info(
        "Extracted %s submissions, %s answer rows, %s option rows",
        len(submissions),
        len(answers),
        len(options),
    )

    return {
        "submissions": submissions,
        "answers": answers,
        "options": options,
    }
@task(name="Flatten submissions to Google Sheet schema")
def transform_to_wide(
    extracted: dict[str, list[dict[str, Any]]]
) -> list[list[str]]:

    logger = get_run_logger()

    submissions = extracted["submissions"]
    answers = extracted["answers"]
    options = extracted["options"]


    option_lookup: dict[
        int,
        dict[str, str]
    ] = defaultdict(dict)

    for option in options:

        question_id = option.get("question_id")

        if question_id is None:
            continue

        option_key = str(
            option.get("key", "")
        )

        option_value = _localized_value(
            option.get("value")
        )

        option_lookup[
            int(question_id)
        ][option_key] = option_value


    answer_lookup: dict[
        int,
        dict[str, list[str]]
    ] = defaultdict(dict)

    for answer in answers:

        submission_id = int(
            answer["form_submission_id"]
        )

        normalized_label = _normalize(
            answer.get("label")
        )

        if not normalized_label:
            continue

        decoded_value = _decode_answer(
            value=answer.get("value"),
            question_id=answer.get("question_id"),
            option_lookup=option_lookup,
        )

        _append_unique(
            answer_lookup[submission_id],
            normalized_label,
            decoded_value,
        )


    normalized_question_headers = {
        _normalize(header): header
        for header in QUESTION_HEADERS
    }


    output_rows: list[list[str]] = []

    for submission in submissions:

        submission_id = int(
            submission["id"]
        )


        meta = _safe_json(
            submission.get("meta_data")
        )

        if not isinstance(meta, dict):
            meta = {}

        client = meta.get("client")

        if not isinstance(client, dict):
            client = {}

        page = meta.get("page")

        if not isinstance(page, dict):
            page = {}


        row: dict[str, str] = {

            "Submission ID": str(
                submission_id
            ),

            "Forms": _localized_value(
                submission.get("form_name")
            ),

            "Page": _stringify(
                page.get("name")
            ),

            "Page Path": _stringify(
                page.get("path")
                or page.get("slug")
            ),

            "IP Address": _stringify(
                client.get("ip")
            ),

            "Referer": _stringify(
                meta.get("referer")
                or meta.get("referrer")
                or client.get("referer")
                or client.get("referrer")
            ),

            "Date": _stringify(
                submission.get("created_at")
            ),
        }


        submission_answers = answer_lookup.get(
            submission_id,
            {}
        )

        for (
            normalized_header,
            original_header
        ) in normalized_question_headers.items():

            values = submission_answers.get(
                normalized_header,
                []
            )

            row[original_header] = " | ".join(
                values
            )


        output_row = [
            row.get(header, "")
            for header in OUTPUT_HEADERS
        ]

        output_rows.append(
            output_row
        )

    logger.info(
        "Built %s flattened rows with %s columns",
        len(output_rows),
        len(OUTPUT_HEADERS),
    )

    return output_rows


@task(name="Validate flattened dataset")
def validate_output(rows: list[list[str]], allow_empty: bool = False) -> None:
    if not rows and not allow_empty:
        raise ValueError(
            "Extraction returned zero submissions. Aborting before Google Sheet clear to protect existing data."
        )

    bad_width = [idx + 1 for idx, row in enumerate(rows) if len(row) != len(OUTPUT_HEADERS)]
    if bad_width:
        raise ValueError(f"Rows with unexpected column count: {bad_width[:10]}")

    id_counts = Counter(row[0] for row in rows)
    duplicate_ids = sorted(submission_id for submission_id, count in id_counts.items() if count > 1)
    if duplicate_ids:
        raise ValueError(f"Duplicate Submission IDs detected: {duplicate_ids[:20]}")


@task(name="Load Google Sheet", retries=3, retry_delay_seconds=30)
def load_google_sheet(
    rows: list[list[str]],
    spreadsheet_id: str,
    worksheet_name: str,
    google_secret_block_name: str,
    chunk_size: int = 250,
) -> int:

    logger = get_run_logger()


    secret_value = Secret.load(
        google_secret_block_name
    ).get()

    if isinstance(secret_value, str):

        service_account_info = json.loads(
            secret_value
        )

    elif isinstance(secret_value, dict):

        service_account_info = secret_value

    else:

        raise TypeError(
            "Google service account secret must be "
            f"a JSON string or dict, got {type(secret_value).__name__}"
        )


    credentials = (
        service_account.Credentials.from_service_account_info(
            service_account_info,
            scopes=[
                "https://www.googleapis.com/auth/spreadsheets"
            ],
        )
    )


    sheets = build(
        "sheets",
        "v4",
        credentials=credentials,
        cache_discovery=False,
    )

    end_col = _column_letter(
        len(OUTPUT_HEADERS)
    )

    full_range = (
        f"'{worksheet_name}'!A:{end_col}"
    )

    logger.info(
        "Preparing to load %s rows into Google Sheet...",
        len(rows),
    )


    sheets.spreadsheets().values().clear(
        spreadsheetId=spreadsheet_id,
        range=full_range,
        body={},
    ).execute()

    logger.info(
        "Existing worksheet values cleared."
    )


    all_rows = [
        OUTPUT_HEADERS
    ] + rows


    for offset in range(
        0,
        len(all_rows),
        chunk_size,
    ):

        chunk = all_rows[
            offset:offset + chunk_size
        ]

        start_row = offset + 1

        target_range = (
            f"'{worksheet_name}'!A{start_row}"
        )

        sheets.spreadsheets().values().update(
            spreadsheetId=spreadsheet_id,
            range=target_range,
            valueInputOption="RAW",
            body={
                "majorDimension": "ROWS",
                "values": chunk,
            },
        ).execute()

        logger.info(
            "Uploaded rows %s to %s",
            start_row,
            start_row + len(chunk) - 1,
        )

    logger.info(
        "Loaded %s data rows + header into spreadsheet %s / tab %s",
        len(rows),
        spreadsheet_id,
        worksheet_name,
    )

    return len(rows)


@flow(name="Azure SQL forms to Google Sheets", log_prints=True)
def azure_forms_to_google_sheets(
    spreadsheet_id: str,
    worksheet_name: str = "Sheet1",
    form_id: int | None = None,
    sql_block_name: str = "gsg-azure-sql",
    google_secret_block_name: str = "gsg-google-service-account",
    allow_empty: bool = False,
    send_email_notification: bool = True,
    smtp_secret_block_name: str = "gsg-smtp",
    source_timezone: str = SOURCE_TIMEZONE,
    notification_mode: str = "digest",
    recipients: list[str] | None = None,
    last_notified_variable: str = LAST_NOTIFIED_VARIABLE,
) -> int:
    """Refresh one Google Sheet tab, then send the email notification.

    notification_mode="digest": email everything dated in the last 24 hours.
    notification_mode="new": email only submissions not announced before
    (tracked by a Submission ID watermark in a Prefect Variable).
    recipients=None uses the default list in email_notifications.EMAIL_TO.
    """
    if notification_mode not in ("digest", "new"):
        raise ValueError("notification_mode must be 'digest' or 'new'")
    extracted = extract_source(sql_block_name=sql_block_name, form_id=form_id)
    rows = transform_to_wide(extracted)
    validate_output(rows, allow_empty=allow_empty)
    loaded_count = load_google_sheet(
        rows=rows,
        spreadsheet_id=spreadsheet_id,
        worksheet_name=worksheet_name,
        google_secret_block_name=google_secret_block_name,
    )
    if send_email_notification and notification_mode == "new":
        email_new_submissions(
            rows=rows,
            headers=OUTPUT_HEADERS,
            spreadsheet_id=spreadsheet_id,
            smtp_secret_block_name=smtp_secret_block_name,
            source_timezone=source_timezone,
            recipients=recipients,
            state_variable=last_notified_variable,
        )
    elif send_email_notification:
        email_recent_submissions(
            rows=rows,
            headers=OUTPUT_HEADERS,
            spreadsheet_id=spreadsheet_id,
            smtp_secret_block_name=smtp_secret_block_name,
            source_timezone=source_timezone,
            recipients=recipients,
        )
    return loaded_count


if __name__ == "__main__":
    raise SystemExit("Import this flow and call azure_forms_to_google_sheets(...) with your spreadsheet_id.")
