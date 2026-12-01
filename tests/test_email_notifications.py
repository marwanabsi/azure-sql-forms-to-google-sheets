import os

os.environ["EMAIL_FROM"] = "sender@example.com"
os.environ["EMAIL_TO"] = "first@example.com,second@example.com"
os.environ["PRODUCTION_EMAIL_TO"] = "first@example.com,second@example.com,third@example.com"

import csv
import io
import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import email_notifications as notifications
import check_email
import flow as pipeline
import setup_blocks


NOW = datetime(2026, 9, 29, 9, 0, tzinfo=timezone.utc)
HEADERS = pipeline.OUTPUT_HEADERS


def submission(identifier, submitted_at, name="Example Submitter", email="example@example.com"):
    values = {
        "Submission ID": str(identifier),
        "Forms": "Mentorship",
        "Full name": name,
        "Email": email,
        "Date": submitted_at,
    }
    return [values.get(header, "") for header in HEADERS]


def smtp_settings(security="starttls"):
    return {
        "host": "smtp.example.com", "port": 465 if security == "ssl" else 587,
        "username": notifications.EMAIL_FROM, "password": "test-only-password",
        "security": security,
    }


class DateFilterTests(unittest.TestCase):
    def test_elapsed_window_boundaries_and_future_dates(self):
        cutoff = NOW - timedelta(hours=24)
        rows = [
            submission("old", (cutoff - timedelta(seconds=1)).isoformat()),
            submission("cutoff", cutoff.isoformat()),
            submission("inside", (cutoff + timedelta(microseconds=1)).isoformat()),
            submission("now", NOW.isoformat()),
            submission("future", (NOW + timedelta(seconds=1)).isoformat()),
        ]
        recent, invalid = notifications.select_recent_submissions(rows, HEADERS, NOW)
        self.assertEqual([row[0] for row in recent], ["inside", "now"])
        self.assertEqual(invalid, 0)

    def test_naive_dates_use_hebron_and_explicit_offsets_are_respected(self):
        rows = [
            submission("local-recent", "2026-09-29 11:30:00"),
            submission("local-old", "2026-09-28 11:59:59"),
            submission("zulu", "2026-09-29T08:30:00Z"),
            submission("offset", "2026-09-29T11:30:00+03:00"),
        ]
        recent, invalid = notifications.select_recent_submissions(rows, HEADERS, NOW)
        self.assertEqual([row[0] for row in recent], ["local-recent", "zulu", "offset"])
        self.assertEqual(invalid, 0)

    def test_configurable_source_timezone(self):
        row = submission("utc", "2026-09-29 10:00:00")
        self.assertEqual(notifications.select_recent_submissions([row], HEADERS, NOW, "UTC"), ([], 0))
        self.assertEqual(notifications.select_recent_submissions([row], HEADERS, NOW)[0], [row])

    def test_daylight_saving_uses_elapsed_hours(self):
        end = datetime(2026, 3, 28, 10, tzinfo=timezone.utc)
        row = submission("recent", "2026-03-27 12:30:00")
        recent, invalid = notifications.select_recent_submissions([row], HEADERS, end)
        self.assertEqual(recent, [row])
        self.assertEqual(invalid, 0)

    def test_missing_and_invalid_dates_are_counted(self):
        rows = [submission(1, ""), submission(2, "not-a-date"), submission(3, None), []]
        self.assertEqual(notifications.select_recent_submissions(rows, HEADERS, NOW), ([], 4))

    def test_naive_reference_time_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "timezone"):
            notifications.select_recent_submissions([], HEADERS, NOW.replace(tzinfo=None))

    def test_source_date_is_created_at_not_updated_at(self):
        extracted = {
            "submissions": [{
                "id": 1, "form_name": "Mentorship", "meta_data": {},
                "created_at": datetime(2026, 9, 27, 11),
                "updated_at": datetime(2026, 9, 29, 11),
            }],
            "answers": [], "options": [],
        }
        with patch.object(pipeline, "get_run_logger"):
            rows = pipeline.transform_to_wide.fn(extracted)
        self.assertEqual(rows[0][HEADERS.index("Date")], "2026-09-27 11:00:00")
        self.assertEqual(notifications.select_recent_submissions(rows, HEADERS, NOW)[0], [])


class EmailContentTests(unittest.TestCase):
    def test_sender_recipient_unicode_html_escaping_and_attachment(self):
        row = submission(1, "2026-09-29 11:30:00", name="أحمد <script>alert(1)</script>")
        row[HEADERS.index("Comments")] = '=HYPERLINK("https://example.com")'
        message = notifications.build_submission_email([row], HEADERS, NOW, "test-sheet")
        self.assertEqual(message["From"], "sender@example.com")
        self.assertEqual(message["To"], "first@example.com, second@example.com")
        self.assertTrue(message["Subject"].startswith("New Advisor filled the form"))
        self.assertIn("last 24 hours", message.get_body(preferencelist=("plain",)).get_content())
        self.assertIn("example@example.com", message.get_body(preferencelist=("plain",)).get_content())
        html = message.get_body(preferencelist=("html",)).get_content()
        self.assertNotIn("<script>", html)
        self.assertIn("&lt;script&gt;", html)
        self.assertIn("https://docs.google.com/spreadsheets/d/test-sheet/edit", html)
        self.assertIn("Asia/Hebron", html)
        attachments = list(message.iter_attachments())
        self.assertEqual(len(attachments), 1)
        content = attachments[0].get_payload(decode=True).decode("utf-8-sig")
        csv_rows = list(csv.reader(io.StringIO(content)))
        self.assertEqual(csv_rows[0], HEADERS)
        self.assertEqual(csv_rows[1][HEADERS.index("Full name")], row[HEADERS.index("Full name")])
        self.assertTrue(csv_rows[1][HEADERS.index("Comments")].startswith("'="))


class SMTPTests(unittest.TestCase):
    def test_starttls_login_and_envelope(self):
        message = notifications.build_submission_email([], HEADERS, NOW, "test-sheet")
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            notifications.send_smtp_message(message, smtp_settings())
        factory.assert_called_once_with("smtp.example.com", 587, timeout=30)
        self.assertEqual(
            [call[0] for call in smtp.method_calls],
            ["ehlo", "starttls", "ehlo", "ehlo_or_helo_if_needed", "auth", "send_message"],
        )
        smtp.auth.assert_called_once()
        self.assertEqual(smtp.auth.call_args.args[0], "PLAIN")
        self.assertEqual(
            smtp.auth.call_args.args[1](),
            "\0sender@example.com\0test-only-password",
        )
        smtp.login.assert_not_called()
        smtp.send_message.assert_called_once_with(
            message, from_addr=notifications.EMAIL_FROM, to_addrs=notifications.EMAIL_TO,
        )

    def test_multiple_recipients_are_separate_envelope_addresses(self):
        recipients = ["a@example.com", "b@example.com", " c@example.com "]
        message = notifications.build_submission_email([], HEADERS, NOW, "test-sheet", recipients=recipients)
        self.assertEqual(message["To"], "a@example.com, b@example.com, c@example.com")
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            notifications.send_smtp_message(message, smtp_settings(), recipients)
        self.assertEqual(
            smtp.send_message.call_args.kwargs["to_addrs"],
            ["a@example.com", "b@example.com", "c@example.com"],
        )

    def test_default_recipients_come_from_environment(self):
        self.assertEqual(notifications.EMAIL_TO, ["first@example.com", "second@example.com"])
        self.assertTrue(all(";" not in address for address in notifications.EMAIL_TO))
        self.assertTrue(all(";" not in address for address in notifications.PRODUCTION_EMAIL_TO))

    def test_subject_single_and_multiple(self):
        one = notifications.build_submission_email(
            [submission(1, "2026-09-29 11:30:00", name="Jane\r\nBcc: evil@example.com   Doe")],
            HEADERS, NOW, "test-sheet")
        self.assertEqual(one["Subject"], "New Advisor filled the form | Jane Bcc: evil@example.com Doe")
        self.assertNotIn("\n", one["Subject"])
        nameless = notifications.build_submission_email(
            [submission(1, "2026-09-29 11:30:00", name="")], HEADERS, NOW, "test-sheet")
        self.assertEqual(nameless["Subject"], "New Advisor filled the form")
        many = notifications.build_submission_email(
            [submission(1, "2026-09-29 11:30:00"), submission(2, "2026-09-29 11:31:00")],
            HEADERS, NOW, "test-sheet")
        self.assertEqual(many["Subject"], "2 New Advisors filled the form")

    def test_sender_comes_from_secret_and_is_used_for_header_and_envelope(self):
        settings = {**smtp_settings(), "username": "alias@example.com",
                    "from_address": "alias@example.com"}
        self.assertEqual(notifications.sender_for(settings), "alias@example.com")
        self.assertEqual(notifications.sender_for(smtp_settings()), notifications.EMAIL_FROM)
        message = notifications.build_submission_email(
            [], HEADERS, NOW, "test-sheet", sender="alias@example.com")
        self.assertEqual(message["From"], "alias@example.com")
        self.assertIn("@example.com>", message["Message-ID"])
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            notifications.send_smtp_message(message, settings)
        self.assertEqual(smtp.send_message.call_args.kwargs["from_addr"], "alias@example.com")

    def test_invalid_from_address_is_rejected(self):
        for bad in ("not-an-address", "a@b.com, c@d.com", "x@y.com\r\nBcc: z@z.com"):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "from_address"):
                notifications.send_smtp_message(None, {**smtp_settings(), "from_address": bad})

    def test_smtp_from_env_is_optional(self):
        base = {"SMTP_PASSWORD": "test-only-password"}
        self.assertNotIn("from_address", notifications.smtp_settings_from_env(base))
        with_from = notifications.smtp_settings_from_env({**base, "SMTP_FROM": "alias@example.com"})
        self.assertEqual(with_from["from_address"], "alias@example.com")

    def test_empty_recipient_list_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "recipient"):
            notifications.send_smtp_message(None, smtp_settings(), ["", "  "])

    def test_implicit_tls(self):
        message = notifications.build_submission_email([], HEADERS, NOW, "test-sheet")
        with patch.object(notifications.smtplib, "SMTP_SSL") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            notifications.send_smtp_message(message, smtp_settings("ssl"))
        self.assertEqual(factory.call_args.args, ("smtp.example.com", 465))
        self.assertIn("context", factory.call_args.kwargs)
        factory.return_value.__enter__.return_value.starttls.assert_not_called()
        smtp.auth.assert_called_once()

    def test_authentication_failure_is_propagated(self):
        message = notifications.build_submission_email([], HEADERS, NOW, "test-sheet")
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            smtp.auth.side_effect = notifications.smtplib.SMTPAuthenticationError(535, b"BadCredentials")
            smtp.login.side_effect = notifications.smtplib.SMTPServerDisconnected("Connection closed")
            with self.assertRaises(notifications.smtplib.SMTPAuthenticationError) as raised:
                notifications.send_smtp_message(message, smtp_settings())
            self.assertEqual(raised.exception.smtp_code, 535)
            self.assertIn("setup_blocks.py --email-only", str(raised.exception))
            self.assertIn("Google app password", str(raised.exception))
            self.assertNotIn("test-only-password", str(raised.exception))
            smtp.auth.assert_called_once()
            smtp.login.assert_not_called()
            smtp.send_message.assert_not_called()

    def test_disconnect_during_authentication_has_actionable_error(self):
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            smtp.auth.side_effect = notifications.smtplib.SMTPServerDisconnected("Connection closed")
            with self.assertRaisesRegex(notifications.smtplib.SMTPServerDisconnected, "during authentication"):
                notifications.send_smtp_message(None, smtp_settings())
            factory.assert_called_once()
            smtp.send_message.assert_not_called()

    def test_server_without_plain_uses_standard_login(self):
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "LOGIN"}
            notifications.check_smtp_connection(smtp_settings())
            smtp.login.assert_called_once_with(notifications.EMAIL_FROM, "test-only-password")
            smtp.auth.assert_not_called()

    def test_connection_check_authenticates_without_sending(self):
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            notifications.check_smtp_connection(smtp_settings())
            smtp.auth.assert_called_once()
            smtp.send_message.assert_not_called()
            smtp.sendmail.assert_not_called()

    def test_disconnect_during_delivery_is_never_retried(self):
        with patch.object(notifications.smtplib, "SMTP") as factory:
            smtp = factory.return_value.__enter__.return_value
            smtp.esmtp_features = {"auth": "PLAIN LOGIN"}
            smtp.send_message.side_effect = notifications.smtplib.SMTPServerDisconnected("Delivery unknown")
            with self.assertRaisesRegex(notifications.smtplib.SMTPServerDisconnected, "Delivery unknown"):
                notifications.send_smtp_message(None, smtp_settings())
            factory.assert_called_once()
            smtp.send_message.assert_called_once()

    def test_unencrypted_transport_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "starttls or ssl"):
            notifications.send_smtp_message(None, smtp_settings("plain"))


class NotificationTaskTests(unittest.TestCase):
    def test_only_matching_rows_are_sent(self):
        rows = [submission("old", "2026-09-27 11:00:00"), submission("recent", "2026-09-29 11:00:00")]
        with (
            patch.object(notifications, "get_run_logger"),
            patch.object(notifications.Secret, "load") as load,
            patch.object(notifications, "send_smtp_message") as send,
        ):
            load.return_value.get.return_value = json.dumps(smtp_settings())
            count = notifications.email_recent_submissions.fn(rows, HEADERS, "test-sheet", window_end=NOW)
        self.assertEqual(count, 1)
        load.assert_called_once_with("gsg-smtp")
        send.assert_called_once()
        message = send.call_args.args[0]
        plain = message.get_body(preferencelist=("plain",)).get_content()
        self.assertIn("Applicant: Example Submitter", plain)
        self.assertIn("Submitted: 2026-09-29 11:00:00", plain)
        self.assertNotIn("2026-09-27", message.as_string())

    def test_empty_or_expired_rows_do_not_load_credentials_or_send(self):
        for rows in ([], [submission(1, "2026-09-27 11:00:00")], [submission(1, "invalid")]):
            with (
                self.subTest(rows=rows),
                patch.object(notifications, "get_run_logger") as logger,
                patch.object(notifications.Secret, "load") as load,
                patch.object(notifications, "send_smtp_message") as send,
            ):
                self.assertEqual(notifications.email_recent_submissions.fn(rows, HEADERS, "test-sheet", window_end=NOW), 0)
                load.assert_not_called()
                send.assert_not_called()
                if rows and rows[0][HEADERS.index("Date")] == "invalid":
                    logger.return_value.warning.assert_called_once()


class NewSubmissionTests(unittest.TestCase):
    ROWS = [
        submission(10, "2026-09-29 10:00:00"),
        submission(11, "2026-09-29 10:05:00"),
        submission(12, "2026-09-29 10:09:00"),
    ]

    def run_task(self, stored, rows=None):
        patches = (
            patch.object(notifications, "get_run_logger"),
            patch.object(notifications.Variable, "get", return_value=stored),
            patch.object(notifications.Variable, "set"),
            patch.object(notifications.Secret, "load"),
            patch.object(notifications, "send_smtp_message"),
        )
        _, get, set_, load, send = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        load.return_value.get.return_value = json.dumps(smtp_settings())
        count = notifications.email_new_submissions.fn(
            self.ROWS if rows is None else rows, HEADERS, "test-sheet", window_end=NOW,
        )
        return count, set_, send

    def test_select_new_submissions_uses_numeric_watermark(self):
        rows = self.ROWS + [submission("abc", "2026-09-29 10:10:00"), []]
        new, highest, skipped = notifications.select_new_submissions(rows, HEADERS, 10)
        self.assertEqual([row[0] for row in new], ["11", "12"])
        self.assertEqual((highest, skipped), (12, 2))
        new, highest, _ = notifications.select_new_submissions([submission(9, "x"), submission(100, "x")], HEADERS, 10)
        self.assertEqual(([row[0] for row in new], highest), (["100"], 100))

    def test_first_run_sets_baseline_and_sends_nothing(self):
        count, set_, send = self.run_task(None)
        self.assertEqual(count, 0)
        send.assert_not_called()
        set_.assert_called_once_with(notifications.LAST_NOTIFIED_VARIABLE, "12", overwrite=True)

    def test_only_ids_above_watermark_are_sent_then_watermark_advances(self):
        count, set_, send = self.run_task("10")
        self.assertEqual(count, 2)
        send.assert_called_once()
        message, _settings, recipients = send.call_args.args
        self.assertEqual(recipients, ["first@example.com", "second@example.com"])
        self.assertEqual(message["To"], "first@example.com, second@example.com")
        plain = message.get_body(preferencelist=("plain",)).get_content()
        self.assertIn("since the previous check", plain)
        self.assertNotIn("last 24 hours", plain)
        csv_rows = list(csv.reader(io.StringIO(
            list(message.iter_attachments())[0].get_payload(decode=True).decode("utf-8-sig"))))
        self.assertEqual([row[0] for row in csv_rows[1:]], ["11", "12"])
        set_.assert_called_once_with(notifications.LAST_NOTIFIED_VARIABLE, "12", overwrite=True)

    def test_nothing_new_sends_nothing_and_keeps_watermark(self):
        count, set_, send = self.run_task("12")
        self.assertEqual(count, 0)
        send.assert_not_called()
        set_.assert_not_called()

    def test_failed_send_does_not_advance_watermark(self):
        patches = (
            patch.object(notifications, "get_run_logger"),
            patch.object(notifications.Variable, "get", return_value="10"),
            patch.object(notifications.Variable, "set"),
            patch.object(notifications.Secret, "load"),
            patch.object(notifications, "send_smtp_message", side_effect=RuntimeError("SMTP failed")),
        )
        _, _, set_, load, _ = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)
        load.return_value.get.return_value = json.dumps(smtp_settings())
        with self.assertRaisesRegex(RuntimeError, "SMTP failed"):
            notifications.email_new_submissions.fn(self.ROWS, HEADERS, "test-sheet", window_end=NOW)
        set_.assert_not_called()

    def test_corrupt_watermark_is_an_error_not_a_resend(self):
        with self.assertRaisesRegex(ValueError, "integer"):
            self.run_task("not-a-number")


class FlowIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.mocks = {}
        for name in ("extract_source", "transform_to_wide", "validate_output", "load_google_sheet",
                     "email_recent_submissions", "email_new_submissions"):
            patcher = patch.object(pipeline, name)
            self.mocks[name] = patcher.start()
            self.addCleanup(patcher.stop)
        self.rows = [submission(1, "2026-09-29 11:00:00")]
        self.mocks["transform_to_wide"].return_value = self.rows
        self.mocks["load_google_sheet"].return_value = 1

    def test_email_follows_successful_sheet_write_and_preserves_row_count(self):
        calls = MagicMock()
        calls.attach_mock(self.mocks["load_google_sheet"], "sheet")
        calls.attach_mock(self.mocks["email_recent_submissions"], "email")
        self.assertEqual(pipeline.azure_forms_to_google_sheets.fn("test-sheet"), 1)
        self.assertEqual([call[0] for call in calls.mock_calls], ["sheet", "email"])
        self.mocks["email_recent_submissions"].assert_called_once_with(
            rows=self.rows, headers=HEADERS, spreadsheet_id="test-sheet",
            smtp_secret_block_name="gsg-smtp", source_timezone="Asia/Hebron", recipients=None,
        )
        self.mocks["email_new_submissions"].assert_not_called()

    def test_new_mode_uses_watermark_task_after_sheet_write(self):
        calls = MagicMock()
        calls.attach_mock(self.mocks["load_google_sheet"], "sheet")
        calls.attach_mock(self.mocks["email_new_submissions"], "email")
        pipeline.azure_forms_to_google_sheets.fn(
            "test-sheet", notification_mode="new", recipients=["alias@example.com"],
        )
        self.assertEqual([call[0] for call in calls.mock_calls], ["sheet", "email"])
        self.mocks["email_new_submissions"].assert_called_once_with(
            rows=self.rows, headers=HEADERS, spreadsheet_id="test-sheet",
            smtp_secret_block_name="gsg-smtp", source_timezone="Asia/Hebron",
            recipients=["alias@example.com"], state_variable=pipeline.LAST_NOTIFIED_VARIABLE,
        )
        self.mocks["email_recent_submissions"].assert_not_called()

    def test_unknown_notification_mode_fails_before_touching_anything(self):
        with self.assertRaisesRegex(ValueError, "notification_mode"):
            pipeline.azure_forms_to_google_sheets.fn("test-sheet", notification_mode="hourly")
        self.mocks["extract_source"].assert_not_called()

    def test_failed_sheet_write_does_not_send(self):
        self.mocks["load_google_sheet"].side_effect = RuntimeError("Sheet failed")
        with self.assertRaisesRegex(RuntimeError, "Sheet failed"):
            pipeline.azure_forms_to_google_sheets.fn("test-sheet")
        self.mocks["email_recent_submissions"].assert_not_called()

    def test_email_can_be_disabled(self):
        self.assertEqual(pipeline.azure_forms_to_google_sheets.fn("test-sheet", send_email_notification=False), 1)
        self.mocks["email_recent_submissions"].assert_not_called()

    def test_failed_email_is_not_reported_as_success(self):
        self.mocks["email_recent_submissions"].side_effect = RuntimeError("SMTP failed")
        with self.assertRaisesRegex(RuntimeError, "SMTP failed"):
            pipeline.azure_forms_to_google_sheets.fn("test-sheet")


class SetupTests(unittest.TestCase):
    def test_email_environment_defaults(self):
        settings = notifications.smtp_settings_from_env({"SMTP_PASSWORD": "test-only-password"})
        self.assertEqual(settings["host"], "smtp.gmail.com")
        self.assertEqual(settings["username"], "sender@example.com")
        self.assertEqual(settings["port"], 587)

    def test_ssl_default_port(self):
        settings = notifications.smtp_settings_from_env({"SMTP_PASSWORD": "test-only-password", "SMTP_SECURITY": "ssl"})
        self.assertEqual(settings["port"], 465)

    def test_gmail_app_password_formatting_spaces_are_removed(self):
        settings = notifications.smtp_settings_from_env({
            "SMTP_HOST": "smtp.gmail.com",
            "SMTP_USER": "sender@example.com",
            "SMTP_PASSWORD": " abcd efgh ijkl mnop ",
        })
        self.assertEqual(settings["password"], "abcdefghijklmnop")
        self.assertEqual(settings["username"], "sender@example.com")

    def test_other_smtp_providers_keep_password_spaces(self):
        settings = notifications.smtp_settings_from_env({
            "SMTP_HOST": "smtp.example.com", "SMTP_PASSWORD": "test password with spaces",
        })
        self.assertEqual(settings["password"], "test password with spaces")

    def test_missing_password_requires_configuration(self):
        with self.assertRaisesRegex(RuntimeError, "SMTP_PASSWORD"):
            notifications.smtp_settings_from_env({})

    def test_email_only_setup_leaves_data_blocks_alone(self):
        with (
            patch("sys.argv", ["setup_blocks.py", "--email-only"]),
            patch.object(setup_blocks, "load_dotenv"),
            patch.object(setup_blocks, "setup_data_blocks") as data,
            patch.object(setup_blocks, "setup_email_block") as email,
        ):
            setup_blocks.main()
        data.assert_not_called()
        email.assert_called_once_with()


class CheckEmailTests(unittest.TestCase):
    def test_default_check_uses_prefect_secret(self):
        with (
            patch("sys.argv", ["check_email.py"]),
            patch.object(check_email.Secret, "load") as load,
            patch.object(check_email, "check_smtp_connection") as check,
            patch("builtins.print"),
        ):
            load.return_value.get.return_value = json.dumps(smtp_settings())
            self.assertEqual(check_email.main(), 0)
        load.assert_called_once_with("gsg-smtp")
        check.assert_called_once_with(smtp_settings())

    def test_local_check_does_not_read_or_update_prefect_secret(self):
        with (
            patch("sys.argv", ["check_email.py", "--env"]),
            patch.object(check_email, "load_dotenv"),
            patch.object(check_email, "smtp_settings_from_env", return_value=smtp_settings()),
            patch.object(check_email.Secret, "load") as load,
            patch.object(check_email, "check_smtp_connection") as check,
            patch("builtins.print"),
        ):
            self.assertEqual(check_email.main(), 0)
        load.assert_not_called()
        check.assert_called_once_with(smtp_settings())

    def test_failed_check_exits_with_error_status(self):
        with (
            patch("sys.argv", ["check_email.py"]),
            patch.object(check_email.Secret, "load") as load,
            patch.object(check_email, "check_smtp_connection") as check,
            patch("builtins.print") as output,
        ):
            load.return_value.get.return_value = json.dumps(smtp_settings())
            check.side_effect = notifications.smtplib.SMTPAuthenticationError(535, b"Rejected")
            self.assertEqual(check_email.main(), 1)
        self.assertIn("535", output.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
