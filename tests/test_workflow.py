"""Tests for the mail-campaign workflow."""

from __future__ import annotations

import os
import smtplib
import unittest
from unittest.mock import MagicMock, patch

from dagflows.failure import EXECUTION, PERMANENT, Fail
from dagflows.runtime import Ctx

from sheets import CampaignSettings, SheetSenderRow
from workflow import EmailRequest, send_email


class SendEmailTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ctx = Ctx(workflow_run_id="run-1", node_key="send_email")

    def test_dry_run_when_smtp_host_unset(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            result = send_email(
                self.ctx,
                EmailRequest(
                    to="alice@example.com",
                    subject="Hello",
                    body="Plain body",
                    html="<p>Plain body</p>",
                    reply_to="reply@example.com",
                ),
            )

        self.assertEqual(result.status, "dry_run")
        self.assertEqual(result.to, "alice@example.com")
        self.assertEqual(result.from_addr, "noreply@example.com")
        self.assertTrue(result.message_id.endswith("@example.com>"))
        self.assertIsNotNone(result.sent_at.tzinfo)

    def test_missing_smtp_host_fails_when_dry_run_false(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(Fail) as raised:
                send_email(
                    self.ctx,
                    EmailRequest(
                        to="alice@example.com",
                        subject="Hello",
                        body="Body",
                        dry_run=False,
                    ),
                )

        self.assertEqual(raised.exception.category, PERMANENT)
        self.assertEqual(raised.exception.code, "SMTP_NOT_CONFIGURED")

    def test_rejects_invalid_email_and_header_injection(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(Fail) as bad_addr:
                send_email(
                    self.ctx,
                    EmailRequest(to="not-an-email", subject="Hello", body="Body"),
                )
            self.assertEqual(bad_addr.exception.code, "INVALID_EMAIL_ADDRESS")

            with self.assertRaises(Fail) as bad_subj:
                send_email(
                    self.ctx,
                    EmailRequest(
                        to="alice@example.com",
                        subject="Hello\r\nBcc: evil@example.com",
                        body="Body",
                    ),
                )
            self.assertEqual(bad_subj.exception.code, "INVALID_EMAIL_HEADER")

    def test_requires_body_or_html(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(Fail) as raised:
                send_email(
                    self.ctx,
                    EmailRequest(to="alice@example.com", subject="Hello"),
                )

        self.assertEqual(raised.exception.code, "EMPTY_EMAIL_BODY")

    def test_smtp_starttls_delivery(self) -> None:
        client = MagicMock()
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        env = {
            "SMTP_HOST": "smtp.example.com",
            "SMTP_PORT": "587",
            "SMTP_USER": "mailer@example.com",
            "SMTP_PASSWORD": "secret",
            "SMTP_FROM": "Campaign <mailer@example.com>",
        }
        with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", smtp_cls):
            result = send_email(
                self.ctx,
                EmailRequest(
                    to="Bob <bob@example.com>",
                    subject="Campaign",
                    html="<p>Hi Bob</p>",
                ),
            )

        self.assertEqual(result.status, "sent")
        self.assertEqual(result.from_addr, "Campaign <mailer@example.com>")
        smtp_cls.assert_called_once_with("smtp.example.com", 587, timeout=15)
        client.starttls.assert_called_once()
        client.login.assert_called_once_with("mailer@example.com", "secret")
        client.send_message.assert_called_once()

    def test_smtp_ssl_port_465_delivery(self) -> None:
        client = MagicMock()
        smtp_ssl_cls = MagicMock()
        smtp_ssl_cls.return_value.__enter__.return_value = client

        env = {
            "SMTP_HOST": "smtp.example.com",
            "SMTP_PORT": "465",
            "SMTP_USER": "mailer@example.com",
            "SMTP_PASSWORD": "secret",
        }
        with (
            patch.dict(os.environ, env, clear=True),
            patch("mailer.smtplib.SMTP_SSL", smtp_ssl_cls),
        ):
            result = send_email(
                self.ctx,
                EmailRequest(to="bob@example.com", subject="SSL Test", body="Hi"),
            )

        self.assertEqual(result.status, "sent")
        self.assertEqual(smtp_ssl_cls.call_args.args, ("smtp.example.com", 465))
        client.login.assert_called_once_with("mailer@example.com", "secret")
        client.send_message.assert_called_once()

    def test_smtp_error_classification(self) -> None:
        client = MagicMock()
        client.send_message.side_effect = smtplib.SMTPConnectError(421, b"try again")
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        env = {"SMTP_HOST": "smtp.example.com", "SMTP_FROM": "mailer@example.com"}
        with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", smtp_cls):
            with self.assertRaises(Fail) as raised:
                send_email(
                    self.ctx,
                    EmailRequest(to="bob@example.com", subject="Test", body="Hi"),
                )

        self.assertEqual(raised.exception.category, EXECUTION)
        self.assertEqual(raised.exception.code, "SMTP_DELIVERY_FAILED")

    def test_send_email_extracts_credentials_from_sheet_url_env(self) -> None:
        client = MagicMock()
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        sender_row = SheetSenderRow(
            sender_id="sheet-1",
            host="smtp.gmail.com",
            port=587,
            username="sheet@gmail.com",
            password="abcd efgh ijkl mnop",
            from_addr="sheet@gmail.com",
            sender_name="Sheet Mailer",
            reply_to="reply@sheet.example",
        )
        env = {"SHEET_URL": "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml"}
        with (
            patch.dict(os.environ, env, clear=True),
            patch(
                "workflow.load_sheet_credentials",
                return_value=([sender_row], CampaignSettings()),
            ) as mock_creds,
            patch("mailer.smtplib.SMTP", smtp_cls),
        ):
            result = send_email(
                self.ctx,
                EmailRequest(to="bob@example.com", subject="From Sheet", body="Hi"),
            )

        mock_creds.assert_called_once_with("https://docs.google.com/spreadsheets/d/e/ABC/pubhtml")
        self.assertEqual(result.status, "sent")
        self.assertEqual(result.sender_id, "sheet-1")
        self.assertEqual(result.from_addr, "Sheet Mailer <sheet@gmail.com>")
        client.login.assert_called_once_with("sheet@gmail.com", "abcdefghijklmnop")
        sent_msg = client.send_message.call_args.args[0]
        self.assertEqual(sent_msg["Reply-To"], "reply@sheet.example")


if __name__ == "__main__":
    unittest.main()
