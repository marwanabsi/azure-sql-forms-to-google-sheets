"""Email a rolling 24-hour digest using the source-derived Date column."""

from __future__ import annotations

import csv
import io
import json
import smtplib
import ssl
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import format_datetime, make_msgid
from html import escape
from typing import Any
from zoneinfo import ZoneInfo

from prefect import get_run_logger, task
from prefect.blocks.system import Secret
from prefect.cache_policies import NO_CACHE
from prefect.variables import Variable


from settings import EMAIL_FROM, EMAIL_TO, PRODUCTION_EMAIL_TO

SOURCE_TIMEZONE = "Asia/Hebron"
LAST_NOTIFIED_VARIABLE = "gsg-last-notified-submission-id"


def _recipient_list(recipients: list[str] | None) -> list[str]:
    cleaned = [address.strip() for address in (recipients or EMAIL_TO) if address and address.strip()]
    if not cleaned:
        raise ValueError("At least one email recipient is required")
    return cleaned


def select_new_submissions(
    rows: list[list[str]],
    headers: list[str],
    last_notified_id: int,
) -> tuple[list[list[str]], int, int]:
    """Return (rows with Submission ID > last_notified_id, highest ID seen, skipped).

    IDs come from an auto-increment column, so a numeric watermark is enough to
    avoid re-announcing a submission. Rows without a numeric ID are skipped.
    """
    id_index = headers.index("Submission ID")
    new_rows: list[list[str]] = []
    highest = last_notified_id
    skipped = 0
    for row in rows:
        try:
            submission_id = int(str(row[id_index]).strip())
        except (ValueError, IndexError):
            skipped += 1
            continue
        highest = max(highest, submission_id)
        if submission_id > last_notified_id:
            new_rows.append(row)
    return new_rows, highest, skipped


def select_recent_submissions(
    rows: list[list[str]],
    headers: list[str],
    window_end: datetime,
    source_timezone: str = SOURCE_TIMEZONE,
) -> tuple[list[list[str]], int]:
    """Select (end - 24 hours, end]; report missing/invalid Dates separately.

    Offset-aware dates retain their offset. Naive source dates use the configured
    source timezone, then all comparisons use UTC for an elapsed 24-hour window.
    """
    if window_end.tzinfo is None or window_end.utcoffset() is None:
        raise ValueError("window_end must include a timezone")
    source_zone = ZoneInfo(source_timezone)
    end = window_end.astimezone(timezone.utc)
    start = end - timedelta(hours=24)
    date_index = headers.index("Date")
    recent = []
    invalid_dates = 0

    for row in rows:
        try:
            submitted_at = datetime.fromisoformat(row[date_index].strip())
        except (ValueError, TypeError, AttributeError, IndexError):
            invalid_dates += 1
            continue
        if submitted_at.tzinfo is None:
            submitted_at = submitted_at.replace(tzinfo=source_zone)
        submitted_at = submitted_at.astimezone(timezone.utc)
        if start < submitted_at <= end:
            recent.append(row)

    return recent, invalid_dates


def _csv_cell(value: str) -> str:
    if value.lstrip().startswith(("=", "+", "-", "@")) or value.startswith(("\t", "\r", "\n")):
        return "'" + value
    return value


def build_submission_email(
    rows: list[list[str]],
    headers: list[str],
    window_end: datetime,
    spreadsheet_id: str,
    source_timezone: str = SOURCE_TIMEZONE,
    recipients: list[str] | None = None,
    new_only: bool = False,
    sender: str | None = None,
) -> EmailMessage:
    """Build the alert. new_only=True describes "new since the last check"
    instead of the rolling 24-hour digest. sender=None uses EMAIL_FROM."""

    sender = sender or EMAIL_FROM
    recipients = _recipient_list(recipients)
    display_zone = ZoneInfo(source_timezone)
    end = window_end.astimezone(timezone.utc)
    start = end - timedelta(hours=24)

    report_date = end.astimezone(display_zone).strftime("%d %b %Y")
    if new_only:
        window_label = f"New since the previous check · checked {end.astimezone(display_zone).strftime('%d %b %Y, %I:%M %p')}"
        intro_sentence = "Below are the mentorship applications received since the previous check."
        plain_intro = "since the previous check"
    else:
        window_label = (
            f"{start.astimezone(display_zone).strftime('%d %b %Y, %I:%M %p')} – "
            f"{end.astimezone(display_zone).strftime('%d %b %Y, %I:%M %p')}"
        )
        intro_sentence = "Below is the summary of mentorship applications received during the last 24 hours."
        plain_intro = "in the last 24 hours"

    sheet_url = f"https://docs.google.com/spreadsheets/d/{spreadsheet_id}/edit"
    safe_sheet_url = escape(sheet_url, quote=True)

    total = len(rows)
    submission_label = "application" if total == 1 else "applications"

    header_map = {name: index for index, name in enumerate(headers)}

    def get_value(row, column):
        index = header_map.get(column)
        if index is None or index >= len(row):
            return ""
        value = row[index]
        return str(value).strip() if value is not None else ""

    def display(value, max_length=None):
        value = value or "—"
        if max_length and len(value) > max_length:
            value = value[:max_length - 1].rstrip() + "…"
        return escape(value)


    if total == 1:
        applicant = " ".join(get_value(rows[0], "Full name").split())[:60]
        subject = "New Advisor filled the form" + (f" | {applicant}" if applicant else "")
    else:
        subject = f"{total} New Advisors filled the form"


    font = "Arial, Helvetica, sans-serif"

    cell_style = (
        f"padding:17px 13px;"
        f"font-family:{font};"
        "font-size:13px;"
        "line-height:20px;"
        "color:#283747;"
        "vertical-align:top;"
        "border-bottom:1px solid #E6EBF0;"
        "word-wrap:break-word;"
    )

    muted_style = (
        "font-size:12px;"
        "line-height:18px;"
        "color:#66788A;"
    )

    strong_style = (
        "font-size:13px;"
        "font-weight:bold;"
        "line-height:19px;"
        "color:#172B4D;"
    )


    html_rows = []
    plain_details = []

    for index, row in enumerate(rows):

        name = get_value(row, "Full name")
        email = get_value(row, "Email")
        country = get_value(row, "Country")

        position = get_value(row, "Current position")
        employer = get_value(row, "Current employer")
        experience = get_value(row, "Total years of experience")

        interests = get_value(row, "I would like to support in")

        if not interests:
            interests = get_value(
                row,
                "What type of guidance are you most comfortable providing? (Select all that apply)"
            )

        technical = get_value(
            row, "Technical specializations or technologies"
        )

        if not technical:
            technical = get_value(
                row,
                "If you are offering technical mentorship, please specify your area(s) of expertise."
            )

        nontechnical = get_value(
            row, "Non-Technical subjects you have experience in"
        )

        expertise = " | ".join(
            item for item in [technical, nontechnical] if item
        )

        availability = get_value(
            row,
            "How many hours per month can you dedicate to mentorship? (Estimate)"
        )

        submitted = get_value(row, "Date")

        plain_details.append(
            f"Applicant: {name or 'Not provided'}\n"
            f"Email: {email or 'Not provided'}\n"
            f"Country: {country or 'Not provided'}\n"
            f"Position: {position or 'Not provided'}\n"
            f"Employer: {employer or 'Not provided'}\n"
            f"Experience: {experience or 'Not provided'}\n"
            f"Mentorship interests: {interests or 'Not provided'}\n"
            f"Expertise: {expertise or 'Not provided'}\n"
            f"Availability (hours/month): {availability or 'Not provided'}\n"
            f"Submitted: {submitted or 'Not provided'}"
        )

        row_background = "#FFFFFF" if index % 2 == 0 else "#F8FAFC"

        applicant_html = f"""
            <div style="{strong_style}">
                {display(name)}
            </div>
            <div style="{muted_style} padding-top:5px;">
                {display(email)}
            </div>
            <div style="{muted_style} padding-top:5px;">
                {display(country)}
            </div>
        """

        background_html = f"""
            <div style="{strong_style}">
                {display(position, 65)}
            </div>
            <div style="{muted_style} padding-top:5px;">
                {display(employer, 60)}
            </div>
            <div style="{muted_style} padding-top:7px;">
                <strong style="color:#40566B;">Experience:</strong>
                {display(experience)}
                {'' if not experience else ' years'}
            </div>
        """

        focus_html = f"""
            <div style="{strong_style}">
                {display(interests, 110)}
            </div>
            <div style="{muted_style} padding-top:7px;">
                <strong style="color:#40566B;">Expertise:</strong>
                {display(expertise, 140)}
            </div>
        """

        availability_html = f"""
            <div style="{strong_style}">
                {display(availability, 45)}
            </div>
            <div style="{muted_style} padding-top:2px;">
                Hours / month
            </div>
            <div style="
                border-top:1px solid #E5EAF0;
                margin-top:10px;
                padding-top:9px;
                font-size:12px;
                line-height:18px;
                color:#526578;
            ">
                {display(submitted, 45)}
            </div>
        """

        html_rows.append(f"""
            <tr bgcolor="{row_background}" style="background-color:{row_background};">
                <td width="25%" valign="top" style="{cell_style}">
                    {applicant_html}
                </td>
                <td width="25%" valign="top" style="{cell_style}">
                    {background_html}
                </td>
                <td width="32%" valign="top" style="{cell_style}">
                    {focus_html}
                </td>
                <td width="18%" valign="top" style="{cell_style}">
                    {availability_html}
                </td>
            </tr>
        """)

    if not html_rows:
        html_rows.append("""
            <tr>
                <td colspan="4" align="center"
                    style="padding:30px 15px;
                           font-family:Arial,Helvetica,sans-serif;
                           color:#66788A;
                           font-size:13px;">
                    No new mentorship applications were received
                    during this reporting period.
                </td>
            </tr>
        """)


    html_body = f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>GSG Mentorship Applications</title>
</head>

<body style="
    margin:0;
    padding:0;
    background-color:#F2F5F8;
    font-family:{font};
    -webkit-text-size-adjust:100%;
    -ms-text-size-adjust:100%;
">

<table role="presentation"
       cellpadding="0"
       cellspacing="0"
       border="0"
       width="100%"
       bgcolor="#F2F5F8"
       style="border-collapse:collapse;background-color:#F2F5F8;">

<tr>
<td align="center" style="padding:32px 12px;">

<!--[if mso]>
<table role="presentation" width="820" align="center"
       cellpadding="0" cellspacing="0" border="0">
<tr><td>
<![endif]-->

<table role="presentation"
       width="100%"
       cellpadding="0"
       cellspacing="0"
       border="0"
       bgcolor="#FFFFFF"
       style="
           width:100%;
           max-width:820px;
           border-collapse:collapse;
           background-color:#FFFFFF;
           border:1px solid #E1E7ED;
       ">

    <!-- BRAND HEADER -->
    <tr>
        <td bgcolor="#17324D"
            style="
                background-color:#17324D;
                padding:22px 30px;
                font-family:{font};
                color:#FFFFFF;
            ">

            <div style="
                font-size:17px;
                font-weight:bold;
                letter-spacing:0.3px;
                color:#FFFFFF;
            ">
                GAZA SKY GEEKS
            </div>

            <div style="
                font-size:11px;
                letter-spacing:1.4px;
                color:#C6D5E2;
                padding-top:6px;
            ">
                MENTORSHIP PROGRAM | INTERNAL REPORT
            </div>

        </td>
    </tr>

    <!-- REPORT HEADING -->
    <tr>
        <td style="padding:30px 30px 14px 30px;">

            <h1 style="
                margin:0;
                padding:0;
                color:#172B4D;
                font-family:{font};
                font-size:24px;
                line-height:31px;
                font-weight:bold;
            ">
                New Mentorship Applications
            </h1>

            <p style="
                margin:10px 0 0 0;
                font-size:14px;
                line-height:23px;
                color:#526578;
            ">
                Hello Team,<br>
                {escape(intro_sentence)}
                The information is provided for internal review
                and follow-up.
            </p>

        </td>
    </tr>

    <!-- REPORT SUMMARY -->
    <tr>
        <td style="padding:12px 30px 25px 30px;">

            <table role="presentation"
                   width="100%"
                   cellpadding="0"
                   cellspacing="0"
                   border="0"
                   bgcolor="#F1F5F9"
                   style="
                       width:100%;
                       border-collapse:collapse;
                       background-color:#F1F5F9;
                       border-left:4px solid #17324D;
                   ">

                <tr>

                    <td width="25%" valign="middle"
                        style="padding:19px 20px;">

                        <div style="
                            font-size:11px;
                            color:#66788A;
                            font-weight:bold;
                            letter-spacing:0.5px;
                        ">
                            NEW APPLICATIONS
                        </div>

                        <div style="
                            padding-top:6px;
                            font-size:30px;
                            line-height:36px;
                            font-weight:bold;
                            color:#17324D;
                        ">
                            {total}
                        </div>

                    </td>

                    <td width="75%" valign="middle"
                        style="
                            padding:19px 20px;
                            border-left:1px solid #DDE5ED;
                        ">

                        <div style="
                            font-size:11px;
                            color:#66788A;
                            font-weight:bold;
                            letter-spacing:0.5px;
                        ">
                            REPORTING PERIOD
                        </div>

                        <div style="
                            padding-top:8px;
                            font-size:13px;
                            line-height:21px;
                            color:#243B53;
                            font-weight:bold;
                        ">
                            {escape(window_label)}
                        </div>

                        <div style="
                            padding-top:4px;
                            font-size:12px;
                            color:#66788A;
                        ">
                            Timezone: {escape(source_timezone)}
                        </div>

                    </td>

                </tr>
            </table>

        </td>
    </tr>

    <!-- TABLE SECTION HEADING -->
    <tr>
        <td style="padding:0 30px 14px 30px;">

            <table role="presentation"
                   width="100%"
                   cellpadding="0"
                   cellspacing="0"
                   border="0">
                <tr>

                    <td align="left"
                        style="
                            font-size:16px;
                            line-height:23px;
                            font-weight:bold;
                            color:#172B4D;
                        ">
                        Application Overview
                    </td>

                    <td align="right"
                        style="
                            font-size:12px;
                            color:#66788A;
                        ">
                        {total} {submission_label}
                    </td>

                </tr>
            </table>

        </td>
    </tr>

    <!-- APPLICATION TABLE -->
    <tr>
        <td style="padding:0 20px 25px 20px;">

            <table role="presentation"
                   width="100%"
                   cellpadding="0"
                   cellspacing="0"
                   border="0"
                   style="
                       width:100%;
                       border-collapse:collapse;
                       table-layout:fixed;
                       border:1px solid #E1E7ED;
                   ">

                <thead>
                    <tr bgcolor="#E9EFF5"
                        style="background-color:#E9EFF5;">

                        <th width="25%" align="left"
                            style="
                                padding:13px;
                                font-family:{font};
                                font-size:11px;
                                line-height:17px;
                                color:#334E68;
                                font-weight:bold;
                                border-bottom:2px solid #D5DFE9;
                            ">
                            APPLICANT
                        </th>

                        <th width="25%" align="left"
                            style="
                                padding:13px;
                                font-family:{font};
                                font-size:11px;
                                line-height:17px;
                                color:#334E68;
                                font-weight:bold;
                                border-bottom:2px solid #D5DFE9;
                            ">
                            PROFESSIONAL BACKGROUND
                        </th>

                        <th width="32%" align="left"
                            style="
                                padding:13px;
                                font-family:{font};
                                font-size:11px;
                                line-height:17px;
                                color:#334E68;
                                font-weight:bold;
                                border-bottom:2px solid #D5DFE9;
                            ">
                            MENTORSHIP FOCUS
                        </th>

                        <th width="18%" align="left"
                            style="
                                padding:13px;
                                font-family:{font};
                                font-size:11px;
                                line-height:17px;
                                color:#334E68;
                                font-weight:bold;
                                border-bottom:2px solid #D5DFE9;
                            ">
                            AVAILABILITY / DATE
                        </th>

                    </tr>
                </thead>

                <tbody>
                    {''.join(html_rows)}
                </tbody>

            </table>

        </td>
    </tr>

    <!-- FULL DATA LINK -->
    <tr>
        <td style="padding:0 30px 25px 30px;">

            <table role="presentation"
                   width="100%"
                   cellpadding="0"
                   cellspacing="0"
                   border="0"
                   bgcolor="#F8FAFC"
                   style="
                       width:100%;
                       border-collapse:collapse;
                       background-color:#F8FAFC;
                       border:1px solid #E5EBF0;
                   ">

                <tr>
                    <td style="padding:19px 20px;">

                        <div style="
                            font-size:13px;
                            font-weight:bold;
                            color:#172B4D;
                        ">
                            Full Application Details
                        </div>

                        <div style="
                            font-size:12px;
                            color:#526578;
                            line-height:20px;
                            margin-top:6px;
                        ">
                            The table above provides a concise overview.
                            Complete responses are available in the attached
                            CSV file and the source Google Sheet.
                        </div>

                        <div style="padding-top:13px;">
                            <a href="{safe_sheet_url}"
                               target="_blank"
                               style="
                                   color:#175D91;
                                   font-size:13px;
                                   line-height:20px;
                                   font-weight:bold;
                                   text-decoration:underline;
                               ">
                                View Full Applications in Google Sheets
                            </a>
                        </div>

                    </td>
                </tr>

            </table>

        </td>
    </tr>

    <!-- CLOSING -->
    <tr>
        <td style="padding:0 30px 28px 30px;">

            <p style="
                margin:0;
                font-size:13px;
                line-height:22px;
                color:#526578;
            ">
                Please review the submitted profiles and coordinate
                any necessary follow-up with the relevant team.
            </p>

            <p style="
                margin:19px 0 0 0;
                font-size:13px;
                line-height:21px;
                color:#334E68;
            ">
                Best regards,<br>
                <strong>Gaza Sky Geeks | Data Team</strong>
            </p>

        </td>
    </tr>

    <!-- FOOTER -->
    <tr>
        <td bgcolor="#F1F5F9"
            style="
                padding:18px 30px;
                background-color:#F1F5F9;
                border-top:1px solid #E1E7ED;
            ">

            <div style="
                font-size:11px;
                line-height:18px;
                color:#66788A;
            ">
                This is an automated internal notification from
                Gaza Sky Geeks.
                Please handle applicant information confidentially.
            </div>

            <div style="
                font-size:11px;
                line-height:18px;
                color:#8A99A8;
                padding-top:5px;
            ">
                Reporting date: {escape(report_date)}
            </div>

        </td>
    </tr>

</table>

<!--[if mso]>
</td></tr></table>
<![endif]-->

</td>
</tr>
</table>

</body>
</html>
"""


    message = EmailMessage()

    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message["Subject"] = subject
    message["Date"] = format_datetime(datetime.now(timezone.utc))
    message["Message-ID"] = make_msgid(
        domain=sender.rsplit("@", 1)[1]
    )

    plain_body = (
        f"Hello Team,\n\n"
        f"Mentorship Applications - {'New Submission Alert' if new_only else 'Daily Summary'}\n\n"
        f"{total} new {submission_label} received "
        f"{plain_intro}.\n\n"
        f"Reporting period: {window_label}\n"
        f"Timezone: {source_timezone}\n\n"
        f"APPLICATION DETAILS\n"
        f"{'-' * 45}\n\n"
        + (
            "\n\n".join(plain_details)
            if plain_details
            else "No new applications during this period."
        )
        + f"\n\n{'-' * 45}\n"
        f"Full submission details are attached as CSV.\n"
        f"Google Sheet: {sheet_url}\n\n"
        f"Best regards,\n"
        f"Gaza Sky Geeks | Data Team\n\n"
        f"This is an automated internal notification."
    )

    message.set_content(plain_body)

    message.add_alternative(
        html_body,
        subtype="html",
    )


    csv_output = io.StringIO(newline="")
    writer = csv.writer(csv_output)

    writer.writerow(headers)
    writer.writerows(
        [_csv_cell(value) for value in row]
        for row in rows
    )

    message.add_attachment(
        csv_output.getvalue().encode("utf-8-sig"),
        maintype="text",
        subtype="csv",
        filename=(
            "new-mentorship-applications.csv" if new_only
            else "mentorship-applications-last-24-hours.csv"
        ),
    )

    return message


def smtp_settings_from_env(environ: Any) -> dict[str, Any]:
    """Build the encrypted Prefect Secret without embedding credentials in code."""
    password = environ.get("SMTP_PASSWORD", "")
    if not password:
        raise RuntimeError("Missing environment variable: SMTP_PASSWORD")
    host = environ.get("SMTP_HOST", "smtp.gmail.com").strip()
    if host.lower() == "smtp.gmail.com":
        password = "".join(password.split())
    security = environ.get("SMTP_SECURITY", "starttls").lower()
    settings = {
        "host": host,
        "port": int(environ.get("SMTP_PORT", "465" if security == "ssl" else "587")),
        "username": environ.get("SMTP_USER", EMAIL_FROM),
        "password": password,
        "security": security,
    }
    from_address = environ.get("SMTP_FROM", "").strip()
    if from_address:
        settings["from_address"] = from_address
    _validate_smtp_settings(settings)
    return settings


def sender_for(settings: dict[str, Any]) -> str:
    """Visible From address: the secret's `from_address`, else EMAIL_FROM."""
    return (settings.get("from_address") or "").strip() or EMAIL_FROM


def _validate_smtp_settings(settings: dict[str, Any]) -> None:
    for field in ("host", "username", "password"):
        if not isinstance(settings.get(field), str) or not settings[field].strip():
            raise ValueError(f"SMTP secret must contain a non-empty {field}")
    sender = sender_for(settings)
    if sender.count("@") != 1 or any(ch in sender for ch in "\r\n <>,;"):
        raise ValueError("SMTP from_address must be a single plain email address")
    if settings.get("security", "starttls") not in ("starttls", "ssl"):
        raise ValueError("SMTP_SECURITY must be starttls or ssl")
    if not 1 <= int(settings.get("port", 587)) <= 65535:
        raise ValueError("SMTP_PORT must be between 1 and 65535")


def _authenticate_smtp(smtp: smtplib.SMTP, settings: dict[str, Any]) -> None:
    try:
        smtp.ehlo_or_helo_if_needed()
        if "PLAIN" in smtp.esmtp_features.get("auth", "").upper().split():
            smtp.auth(
                "PLAIN",
                lambda challenge=None: f"\0{settings['username']}\0{settings['password']}",
            )
        else:
            smtp.login(settings["username"], settings["password"])
    except smtplib.SMTPAuthenticationError as error:
        guidance = (
            "SMTP authentication rejected. Check SMTP_USER and SMTP_PASSWORD. "
            "For smtp.gmail.com, use a Google app password for the sending account. "
            "After updating .env, run: python setup_blocks.py --email-only. "
            "No email was sent."
        )
        raise smtplib.SMTPAuthenticationError(error.smtp_code, guidance.encode()) from None
    except smtplib.SMTPServerDisconnected:
        raise smtplib.SMTPServerDisconnected(
            "SMTP server closed the connection during authentication. "
            "Check the SMTP credentials and account's SMTP access policy. "
            "Run python check_email.py to check the saved Prefect credentials. "
            "No email was sent."
        ) from None


@contextmanager
def _smtp_connection(settings: dict[str, Any]) -> Iterator[smtplib.SMTP]:
    _validate_smtp_settings(settings)
    context = ssl.create_default_context()
    security = settings.get("security", "starttls")
    host = settings["host"]
    port = int(settings.get("port", 465 if security == "ssl" else 587))
    if security == "ssl":
        connection = smtplib.SMTP_SSL(host, port, timeout=30, context=context)
    else:
        connection = smtplib.SMTP(host, port, timeout=30)
    with connection as smtp:
        if security == "starttls":
            smtp.ehlo()
            smtp.starttls(context=context)
            smtp.ehlo()
        _authenticate_smtp(smtp, settings)
        yield smtp


def check_smtp_connection(settings: dict[str, Any]) -> None:
    """Check TLS and authentication without sending an email."""
    with _smtp_connection(settings):
        pass


def send_smtp_message(
    message: EmailMessage,
    settings: dict[str, Any],
    recipients: list[str] | None = None,
) -> None:
    to_addrs = _recipient_list(recipients)
    with _smtp_connection(settings) as smtp:
        smtp.send_message(message, from_addr=sender_for(settings), to_addrs=to_addrs)


@task(name="Email submissions from last 24 hours", retries=0, cache_policy=NO_CACHE)
def email_recent_submissions(
    rows: list[list[str]],
    headers: list[str],
    spreadsheet_id: str,
    smtp_secret_block_name: str = "gsg-smtp",
    source_timezone: str = SOURCE_TIMEZONE,
    window_end: datetime | None = None,
    recipients: list[str] | None = None,
) -> int:
    logger = get_run_logger()
    recipients = _recipient_list(recipients)
    end = window_end if window_end is not None else datetime.now(timezone.utc)
    recent, invalid_dates = select_recent_submissions(rows, headers, end, source_timezone)
    if invalid_dates:
        logger.warning("Skipped %s submission(s) with missing or invalid Date values", invalid_dates)
    if not recent:
        logger.info("No submissions in the last 24 hours; no notification sent")
        return 0

    settings = _load_smtp_settings(smtp_secret_block_name)
    sender = sender_for(settings)
    message = build_submission_email(
        recent, headers, end, spreadsheet_id, source_timezone,
        recipients=recipients, sender=sender,
    )
    send_smtp_message(message, settings, recipients)
    logger.info("Sent %s recent submission(s) from %s to %s", len(recent), sender, ", ".join(recipients))
    return len(recent)


def _load_smtp_settings(smtp_secret_block_name: str) -> dict[str, Any]:
    secret_value = Secret.load(smtp_secret_block_name).get()
    settings = json.loads(secret_value) if isinstance(secret_value, str) else secret_value
    if not isinstance(settings, dict):
        raise TypeError("SMTP secret must be a JSON object containing SMTP credentials")
    return settings


@task(name="Email new submissions", retries=0, cache_policy=NO_CACHE)
def email_new_submissions(
    rows: list[list[str]],
    headers: list[str],
    spreadsheet_id: str,
    smtp_secret_block_name: str = "gsg-smtp",
    source_timezone: str = SOURCE_TIMEZONE,
    recipients: list[str] | None = None,
    state_variable: str = LAST_NOTIFIED_VARIABLE,
    window_end: datetime | None = None,
) -> int:
    """Email only submissions whose ID is above the stored watermark.

    The watermark lives in a Prefect Variable, so overlapping, repeated or late
    runs cannot re-announce a submission. The first run (no Variable yet) only
    records the current highest ID and sends nothing, so existing submissions are
    never mass-emailed. The watermark moves forward only after the email was
    accepted by the SMTP server.
    """
    logger = get_run_logger()
    recipients = _recipient_list(recipients)
    stored = Variable.get(state_variable, default=None)
    if stored is None:
        _, highest, _ = select_new_submissions(rows, headers, 0)
        if highest > 0:
            Variable.set(state_variable, str(highest), overwrite=True)
        logger.info("First run: baseline set to Submission ID %s; no email sent", highest)
        return 0
    try:
        last_notified_id = int(str(stored))
    except ValueError:
        raise ValueError(f"Prefect Variable {state_variable!r} must hold an integer, got {stored!r}") from None

    new_rows, highest, skipped = select_new_submissions(rows, headers, last_notified_id)
    if skipped:
        logger.warning("Skipped %s submission(s) without a numeric Submission ID", skipped)
    if not new_rows:
        logger.info("No new submissions since Submission ID %s; no email sent", last_notified_id)
        return 0

    end = window_end if window_end is not None else datetime.now(timezone.utc)
    settings = _load_smtp_settings(smtp_secret_block_name)
    sender = sender_for(settings)
    message = build_submission_email(
        new_rows, headers, end, spreadsheet_id, source_timezone,
        recipients=recipients, new_only=True, sender=sender,
    )
    send_smtp_message(message, settings, recipients)
    Variable.set(state_variable, str(highest), overwrite=True)
    logger.info(
        "Sent %s new submission(s) (IDs up to %s) from %s to %s",
        len(new_rows), highest, sender, ", ".join(recipients),
    )
    return len(new_rows)
