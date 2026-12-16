"""Tests for mail batching, rotational SMTP senders, MX checks, and bounce protection."""

from __future__ import annotations

import json
import os
from pathlib import Path
import smtplib
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from dagflows.runtime import Ctx
import dns.exception
import dns.resolver

from mailer import (
    EmailRequest,
    build_message,
    check_domain_mx,
    interleave_by_domain,
    load_sender_pool,
)
from sheets import (
    CampaignConfig,
    CampaignSettings,
    ContactRow,
    SheetData,
    SheetSenderRow,
    load_published_sheet,
    parse_senders,
    parse_settings,
)
from store import FileCampaignStore, RedisCampaignStore
from workflow import (
    CampaignRunRequest,
    LoadedSheetOutput,
    campaign_status,
    prepare_batch,
    send_batch,
)


class MxAndHygieneTests(unittest.TestCase):
    def test_check_domain_mx_valid_null_nxdomain_and_cache(self) -> None:
        mx_answer = MagicMock()
        mx_answer.exchange = "alt1.gmail-smtp-in.l.google.com."
        cache: dict[str, tuple[bool, str]] = {}

        with patch("mailer.dns.resolver.resolve", return_value=[mx_answer]) as mock_res:
            ok, reason = check_domain_mx("alice@gmail.com", cache=cache)
            ok2, reason2 = check_domain_mx("bob@GMAIL.COM", cache=cache)

        self.assertTrue(ok)
        self.assertEqual(reason, "mx_ok")
        self.assertTrue(ok2)
        self.assertEqual(reason2, "mx_ok")
        mock_res.assert_called_once()

        null_mx = MagicMock()
        null_mx.exchange = "."
        with patch("mailer.dns.resolver.resolve", return_value=[null_mx]):
            ok_null, reason_null = check_domain_mx("no@example.com")
        self.assertFalse(ok_null)
        self.assertEqual(reason_null, "null_mx")

        with patch("mailer.dns.resolver.resolve", side_effect=dns.resolver.NXDOMAIN()):
            ok_nx, reason_nx = check_domain_mx("bad@doesnotexist.invalid")
        self.assertFalse(ok_nx)
        self.assertEqual(reason_nx, "nxdomain")

        with patch("mailer.dns.resolver.resolve", side_effect=dns.exception.Timeout()):
            ok_to, reason_to = check_domain_mx("slow@example.org")
        self.assertTrue(ok_to)
        self.assertEqual(reason_to, "dns_unavailable")

    def test_interleave_by_domain(self) -> None:
        emails = [
            "a1@gmail.com",
            "a2@gmail.com",
            "a3@gmail.com",
            "b1@yahoo.com",
            "b2@yahoo.com",
            "c1@acme.io",
        ]
        result = interleave_by_domain(emails, lambda e: e)
        self.assertEqual(
            result,
            [
                "a1@gmail.com",
                "b1@yahoo.com",
                "c1@acme.io",
                "a2@gmail.com",
                "b2@yahoo.com",
                "a3@gmail.com",
            ],
        )

    def test_build_message_includes_list_unsubscribe_headers(self) -> None:
        msg = build_message(
            EmailRequest(
                to="alice@example.com",
                subject="News",
                body="Hi",
                unsubscribe_url="https://example.com/unsub?id=1",
            ),
            "Sender <s1@example.com>",
        )
        self.assertEqual(msg["List-Unsubscribe"], "<https://example.com/unsub?id=1>")
        self.assertEqual(msg["List-Unsubscribe-Post"], "List-Unsubscribe=One-Click")


class SheetSendersAndSettingsTests(unittest.TestCase):
    def test_parse_extended_settings_and_senders_tab(self) -> None:
        settings = parse_settings(
            [
                {"Setting": "Batch Size", "Value": "20"},
                {"Setting": "Sub Batch Size", "Value": "4"},
                {"Setting": "Batch Pause", "Value": "15"},
                {"Setting": "Validate MX", "Value": "FALSE"},
                {"Setting": "Max Bounce Rate", "Value": "7.5"},
                {"Setting": "Bounce Min Samples", "Value": "3"},
                {"Setting": "Rotation Strategy", "Value": "least_used"},
                {"Setting": "Unsubscribe URL", "Value": "https://example.com/unsub"},
            ]
        )
        self.assertEqual(settings.batch_size, 20)
        self.assertEqual(settings.sub_batch_size, 4)
        self.assertEqual(settings.batch_pause_secs, 15.0)
        self.assertFalse(settings.validate_mx)
        self.assertEqual(settings.max_bounce_rate_pct, 7.5)
        self.assertEqual(settings.bounce_min_samples, 3)
        self.assertEqual(settings.rotation_strategy, "least_used")
        self.assertEqual(settings.unsubscribe_url, "https://example.com/unsub")

        senders = parse_senders(
            [
                {
                    "Sender ID": "gmail-1",
                    "Host": "smtp.gmail.com",
                    "Port": "587",
                    "Username": "s1@gmail.com",
                    "Password Env": "SMTP_PASSWORD_1",
                    "From Email": "s1@gmail.com",
                    "Sender Name": "Team 1",
                    "Reply To": "reply@example.com",
                    "Daily Limit": "250",
                    "Per Minute Limit": "5",
                    "Enabled": "TRUE",
                },
                {
                    "Sender ID": "disabled-2",
                    "Host": "smtp.gmail.com",
                    "Username": "s2@gmail.com",
                    "Enabled": "FALSE",
                },
            ]
        )
        self.assertEqual(len(senders), 2)
        self.assertEqual(senders[0].password_env, "SMTP_PASSWORD_1")
        self.assertEqual(senders[0].daily_limit, 250)
        self.assertFalse(senders[1].enabled)

    def test_load_published_sheet_reads_optional_senders_tab(self) -> None:
        pubhtml = """
        items.push({name: "Campaign", gid: "1"});
        items.push({name: "Contacts", gid: "2"});
        items.push({name: "Settings", gid: "3"});
        items.push({name: "Senders", gid: "4"});
        """
        urls = {
            "https://docs.google.com/spreadsheets/d/e/XYZ/pubhtml": pubhtml,
            "https://docs.google.com/spreadsheets/d/e/XYZ/pub?gid=1&single=true&output=csv": (
                "Campaign ID,Campaign Name,Subject,HTML Body,Text Body,Sender Name,Reply To\r\n"
                "C1,Test,Hi {{Full Name}},,Hello,,\r\n"
            ),
            "https://docs.google.com/spreadsheets/d/e/XYZ/pub?gid=2&single=true&output=csv": (
                "S.No.,Full Name,Email,Already Sent,Remark\r\n1,A,a@gmail.com,FALSE,\r\n"
            ),
            "https://docs.google.com/spreadsheets/d/e/XYZ/pub?gid=3&single=true&output=csv": (
                "Setting,Value,Description\r\nBatch Size,10,\r\n"
            ),
            "https://docs.google.com/spreadsheets/d/e/XYZ/pub?gid=4&single=true&output=csv": (
                "Sender ID,Host,Port,Username,App Password,Enabled\r\n"
                "s1,smtp.gmail.com,587,s1@gmail.com,abcd efgh ijkl mnop,TRUE\r\n"
            ),
        }
        with patch("sheets.fetch_text", side_effect=lambda u: urls[u]):
            sheet = load_published_sheet("https://docs.google.com/spreadsheets/d/e/XYZ/pubhtml")
        self.assertEqual(len(sheet.senders), 1)
        self.assertEqual(sheet.senders[0].sender_id, "s1")
        self.assertEqual(sheet.senders[0].password, "abcd efgh ijkl mnop")
        self.assertNotIn("abcd efgh ijkl mnop", repr(sheet.senders[0]))

    def test_extracts_credentials_from_credentials_tab_and_settings_fallback(self) -> None:
        pubhtml_kv = """
        items.push({name: "Campaign", gid: "1"});
        items.push({name: "Contacts", gid: "2"});
        items.push({name: "Settings", gid: "3"});
        items.push({name: "Mail Credentials", gid: "4"});
        """
        urls_kv = {
            "https://docs.google.com/spreadsheets/d/e/CRED/pubhtml": pubhtml_kv,
            "https://docs.google.com/spreadsheets/d/e/CRED/pub?gid=1&single=true&output=csv": (
                "Campaign ID,Campaign Name,Subject,HTML Body,Text Body,Sender Name,Reply To\r\n"
                "C1,Test,Hi {{Full Name}},,Hello,,\r\n"
            ),
            "https://docs.google.com/spreadsheets/d/e/CRED/pub?gid=2&single=true&output=csv": (
                "S.No.,Full Name,Email,Already Sent,Remark\r\n1,A,a@gmail.com,FALSE,\r\n"
            ),
            "https://docs.google.com/spreadsheets/d/e/CRED/pub?gid=3&single=true&output=csv": (
                "Setting,Value,Description\r\nBatch Size,10,\r\n"
            ),
            "https://docs.google.com/spreadsheets/d/e/CRED/pub?gid=4&single=true&output=csv": (
                "Field,Value\r\n"
                "SMTP Host,smtp.gmail.com\r\n"
                "SMTP Port,465\r\n"
                "Username,cred@gmail.com\r\n"
                "App Password,qrst uvwx yzab cdef\r\n"
                "From Email,cred@gmail.com\r\n"
                "Sender Name,Cred Team\r\n"
            ),
        }
        with patch("sheets.fetch_text", side_effect=lambda u: urls_kv[u]):
            sheet = load_published_sheet("https://docs.google.com/spreadsheets/d/e/CRED/pubhtml")
        self.assertEqual(len(sheet.senders), 1)
        self.assertEqual(sheet.senders[0].host, "smtp.gmail.com")
        self.assertEqual(sheet.senders[0].port, 465)
        self.assertEqual(sheet.senders[0].username, "cred@gmail.com")
        with patch.dict(os.environ, {}, clear=True):
            pool = load_sender_pool(sheet_senders=sheet.senders, sheet_settings=sheet.settings)
        self.assertEqual(pool[0].password, "qrstuvwxyzabcdef")

        # Settings-only SMTP fallback without Senders or Credentials tab
        settings = parse_settings(
            [
                {"Setting": "Batch Size", "Value": "5"},
                {"Setting": "SMTP Host", "Value": "smtp.gmail.com"},
                {"Setting": "SMTP Port", "Value": "587"},
                {"Setting": "SMTP User", "Value": "set@gmail.com"},
                {"Setting": "App Password", "Value": "abcd efgh ijkl mnop"},
                {"Setting": "SMTP From", "Value": "set@gmail.com"},
                {"Setting": "SMTP Use TLS", "Value": "TRUE"},
            ]
        )
        with patch.dict(os.environ, {}, clear=True):
            s_pool = load_sender_pool(sheet_settings=settings)
        self.assertEqual(len(s_pool), 1)
        self.assertEqual(s_pool[0].sender_id, "sheet-default")
        self.assertEqual(s_pool[0].host, "smtp.gmail.com")
        self.assertEqual(s_pool[0].user, "set@gmail.com")
        self.assertEqual(s_pool[0].password, "abcdefghijklmnop")

    def test_load_sender_pool_variants_and_gmail_pw_normalization(self) -> None:
        with patch.dict(
            os.environ,
            {
                "SMTP_HOST_1": "smtp.gmail.com",
                "SMTP_USER_1": "s1@gmail.com",
                "SMTP_PASSWORD_1": "abcd efgh ijkl mnop",
                "SMTP_HOST_2": "smtp.gmail.com",
                "SMTP_USER_2": "s2@gmail.com",
                "SMTP_PASSWORD_2": "qrst uvwx yzab cdef",
            },
            clear=True,
        ):
            pool = load_sender_pool()
        self.assertEqual([s.sender_id for s in pool], ["sender-1", "sender-2"])
        self.assertEqual(pool[0].password, "abcdefghijklmnop")

        senders_json = json.dumps(
            [
                {"id": "j1", "host": "smtp.example.com", "user": "u1@example.com", "password": "p1"},
                {"id": "j2", "host": "smtp.example.com", "user": "u2@example.com", "password": "p2"},
            ]
        )
        with patch.dict(os.environ, {"SMTP_SENDERS_JSON": senders_json}, clear=True):
            j_pool = load_sender_pool()
        self.assertEqual([s.sender_id for s in j_pool], ["j1", "j2"])

        with patch.dict(os.environ, {"SMTP_PASSWORD_1": "secret1"}, clear=True):
            s_pool = load_sender_pool(
                sheet_senders=[
                    SheetSenderRow(
                        sender_id="sheet-1",
                        host="smtp.example.com",
                        username="u1@example.com",
                        password_env="SMTP_PASSWORD_1",
                        from_addr="u1@example.com",
                    )
                ]
            )
        self.assertEqual(s_pool[0].password, "secret1")


class StoreRotationSuppressionTests(unittest.TestCase):
    def test_file_store_rotation_stats_and_suppression(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = FileCampaignStore(Path(tmp) / "state.json")
            self.assertEqual(store.get_rotation_index("C1"), 0)
            store.set_rotation_index("C1", 2)
            self.assertEqual(store.get_rotation_index("C1"), 2)

            store.mark_suppressed("bad@example.com", {"code": "HARD_BOUNCE"})
            self.assertIn("bad@example.com", store.get_suppressed_map())

            s1 = store.record_sender_success("sender-1", day="2026-12-16", sent_at="2026-12-16T10:00:00Z")
            self.assertEqual(s1["sent_today"], 1)
            s1_fail = store.record_sender_failure(
                "sender-1", day="2026-12-16", hard_bounce=True, error="550"
            )
            self.assertEqual(s1_fail["hard_bounces"], 1)
            self.assertEqual(s1_fail["consecutive_failures"], 1)

    def test_redis_store_rotation_and_suppression(self) -> None:
        fake = MagicMock()
        pipe = MagicMock()
        fake.pipeline.return_value = pipe
        fake.get.return_value = "3"
        fake.hgetall.return_value = {"bounce@example.com": '{"code":"HARD_BOUNCE"}'}

        with patch("store.redis.from_url", return_value=fake):
            r_store = RedisCampaignStore("redis://localhost:6379/0")

        self.assertEqual(r_store.get_rotation_index("C1"), 3)
        r_store.set_rotation_index("C1", 4)
        fake.set.assert_called_with("campaign:C1:rotation_idx", "4")
        self.assertIn("bounce@example.com", r_store.get_suppressed_map())


class RotationalBatchWorkflowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ctx = Ctx(workflow_run_id="run-rot", node_key="test")
        self.campaign = CampaignConfig(
            campaign_id="CMP_ROT",
            campaign_name="Rotational Campaign",
            subject="Hi {{Full Name}}",
            html_body="<p>Hi {{Full Name}}</p>",
            text_body="Hi {{Full Name}}",
            sender_name="Code Prompt",
            reply_to="reply@codeprompt.in",
        )

    def _sheet(
        self,
        contacts: list[ContactRow],
        *,
        batch_size: int = 10,
        sub_batch_size: int = 2,
        batch_pause_secs: float = 0.0,
        max_bounce_rate_pct: float = 10.0,
        bounce_min_samples: int = 5,
        rotation_strategy: str = "round_robin",
        validate_mx: bool = False,
    ) -> SheetData:
        return SheetData(
            sheet_url="https://docs.google.com/spreadsheets/d/e/ABC/pubhtml",
            campaign=self.campaign,
            contacts=contacts,
            settings=CampaignSettings(
                batch_size=batch_size,
                sub_batch_size=sub_batch_size,
                batch_pause_secs=batch_pause_secs,
                max_retries=1,
                retry_delay_secs=60,
                max_retry_delay_secs=3600,
                delay_between_emails_secs=0.0,
                rate_limit_per_min=0,
                skip_already_sent=True,
                validate_email=True,
                validate_mx=validate_mx,
                max_bounce_rate_pct=max_bounce_rate_pct,
                bounce_min_samples=bounce_min_samples,
                rotation_strategy=rotation_strategy,
            ),
        )

    def test_round_robin_rotation_and_micro_batch_cooldown(self) -> None:
        contacts = [
            ContactRow(2, "1", "U1", "u1@gmail.com", False),
            ContactRow(3, "2", "U2", "u2@gmail.com", False),
            ContactRow(4, "3", "U3", "u3@yahoo.com", False),
            ContactRow(5, "4", "U4", "u4@acme.io", False),
            ContactRow(6, "5", "U5", "u5@gmail.com", False),
        ]
        senders_json = json.dumps(
            [
                {"id": "s1", "host": "smtp.gmail.com", "user": "s1@gmail.com", "password": "p1"},
                {"id": "s2", "host": "smtp.gmail.com", "user": "s2@gmail.com", "password": "p2"},
                {"id": "s3", "host": "smtp.gmail.com", "user": "s3@gmail.com", "password": "p3"},
            ]
        )

        client = MagicMock()
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "CAMPAIGN_STATE_FILE": str(Path(tmp) / "state.json"),
                "SMTP_SENDERS_JSON": senders_json,
            }
            sheet = self._sheet(contacts, sub_batch_size=2, batch_pause_secs=1.5)
            with (
                patch.dict(os.environ, env, clear=True),
                patch("mailer.smtplib.SMTP", smtp_cls),
                patch.object(self.ctx.done, "wait", return_value=False) as mock_wait,
            ):
                prep = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=sheet),
                )
                # Interleaved order: gmail, yahoo, acme, gmail, gmail
                self.assertEqual(
                    [r.to for r in prep.batch],
                    ["u1@gmail.com", "u3@yahoo.com", "u4@acme.io", "u2@gmail.com", "u5@gmail.com"],
                )
                self.assertEqual([r.sub_batch_index for r in prep.batch], [0, 0, 1, 1, 2])

                out = send_batch(self.ctx, prep)
                report = campaign_status(self.ctx, out)

        self.assertEqual(report.sub_batches_executed, 3)
        self.assertEqual(report.batch_sent, 5)
        self.assertEqual(
            [d.sender_id for d in report.deliveries],
            ["s1", "s2", "s3", "s1", "s2"],
        )
        # 3 sub-batches => 2 cooldown pauses of 1.5s
        pause_calls = [c.args[0] for c in mock_wait.call_args_list]
        self.assertEqual(pause_calls, [1.5, 1.5])
        self.assertEqual(report.sender_usage["s1"]["sent"], 2)
        self.assertEqual(report.sender_usage["s2"]["sent"], 2)
        self.assertEqual(report.sender_usage["s3"]["sent"], 1)

    def test_sender_auth_failover_and_least_used_quota(self) -> None:
        contacts = [
            ContactRow(2, "1", "U1", "u1@gmail.com", False),
            ContactRow(3, "2", "U2", "u2@yahoo.com", False),
        ]
        senders_json = json.dumps(
            [
                {"id": "bad", "host": "smtp.gmail.com", "user": "bad@gmail.com", "password": "pw", "daily_limit": 5},
                {"id": "good", "host": "smtp.gmail.com", "user": "good@gmail.com", "password": "pw", "daily_limit": 1},
                {"id": "spare", "host": "smtp.gmail.com", "user": "spare@gmail.com", "password": "pw", "daily_limit": 5},
            ]
        )

        good_client = MagicMock()
        bad_client = MagicMock()
        bad_client.login.side_effect = smtplib.SMTPAuthenticationError(535, b"bad credentials")

        def smtp_factory(host: str, port: int, timeout: int = 15):
            cm = MagicMock()
            # Alternate based on which user logs in; track via login argument
            client = MagicMock()

            def login_side_effect(user: str, pw: str):
                if user == "bad@gmail.com":
                    raise smtplib.SMTPAuthenticationError(535, b"bad credentials")

            client.login.side_effect = login_side_effect
            cm.__enter__.return_value = client
            return cm

        with tempfile.TemporaryDirectory() as tmp:
            env = {
                "CAMPAIGN_STATE_FILE": str(Path(tmp) / "state.json"),
                "SMTP_SENDERS_JSON": senders_json,
            }
            sheet = self._sheet(contacts, rotation_strategy="least_used")
            with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", side_effect=smtp_factory):
                prep = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=sheet),
                )
                out = send_batch(self.ctx, prep)

        self.assertEqual(out.sent_count, 2)
        self.assertEqual(out.failed_count, 0)
        # First email tries 'bad' -> fails auth -> rotates to 'good' (hits daily_limit=1) -> second uses 'spare'
        self.assertEqual([d.sender_id for d in out.deliveries], ["good", "spare"])
        self.assertTrue(out.sender_usage["bad"]["in_cooldown"])

    def test_hard_bounce_suppression_and_circuit_breaker(self) -> None:
        contacts = [
            ContactRow(2, "1", "B1", "b1@gmail.com", False),
            ContactRow(3, "2", "B2", "b2@yahoo.com", False),
            ContactRow(4, "3", "G3", "g3@acme.io", False),
        ]

        def bounce_smtp(host: str, port: int, timeout: int = 15):
            cm = MagicMock()
            client = MagicMock()
            client.send_message.side_effect = smtplib.SMTPRecipientsRefused(
                {"b@example.com": (550, b"5.1.1 User Unknown")}
            )
            cm.__enter__.return_value = client
            return cm

        with tempfile.TemporaryDirectory() as tmp:
            state_file = str(Path(tmp) / "state.json")
            env = {
                "CAMPAIGN_STATE_FILE": state_file,
                "SMTP_HOST": "smtp.example.com",
                "SMTP_FROM": "s1@example.com",
            }
            # Trip circuit breaker after 2 samples when bounce rate > 10%
            sheet = self._sheet(
                contacts,
                max_bounce_rate_pct=10.0,
                bounce_min_samples=2,
            )
            with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", side_effect=bounce_smtp):
                prep1 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=sheet),
                )
                out1 = send_batch(self.ctx, prep1)
                report1 = campaign_status(self.ctx, out1)

                self.assertTrue(report1.circuit_breaker_tripped)
                self.assertEqual(report1.hard_bounces, 2)
                self.assertEqual(report1.bounce_rate_pct, 100.0)
                self.assertEqual(report1.batch_attempted, 2)
                self.assertEqual(report1.remaining_eligible, 1)  # G3 spared by circuit breaker
                self.assertEqual(report1.suppressed_total, 2)

                # Re-running skips B1 and B2 via global suppression list and only prepares G3
                prep2 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=sheet),
                )
                self.assertEqual([r.to for r in prep2.batch], ["g3@acme.io"])
                self.assertEqual(
                    [s.reason for s in prep2.skipped],
                    ["suppressed_hard_bounce", "suppressed_hard_bounce"],
                )

    def test_mx_validation_blocks_bad_domain_in_prepare_batch(self) -> None:
        contacts = [
            ContactRow(2, "1", "Good", "ok@gmail.com", False),
            ContactRow(3, "2", "Typo", "bad@gmial-typo.invalid", False),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            env = {"CAMPAIGN_STATE_FILE": str(Path(tmp) / "state.json")}
            sheet = self._sheet(contacts, validate_mx=True)
            with (
                patch.dict(os.environ, env, clear=True),
                patch(
                    "workflow.check_domain_mx",
                    side_effect=lambda addr, cache=None: (
                        (True, "mx_ok") if "gmail.com" in addr else (False, "nxdomain")
                    ),
                ),
            ):
                prep = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=sheet),
                )

        self.assertEqual([r.to for r in prep.batch], ["ok@gmail.com"])
        self.assertEqual(prep.skipped[0].reason, "invalid_domain_mx")

    def test_live_campaign_uses_sheet_senders_credentials_without_smtp_env(self) -> None:
        contacts = [ContactRow(2, "1", "U1", "u1@gmail.com", False)]
        sheet = SheetData(
            sheet_url="https://docs.google.com/spreadsheets/d/e/ABC/pubhtml",
            campaign=self.campaign,
            contacts=contacts,
            settings=CampaignSettings(
                batch_size=5,
                sub_batch_size=5,
                batch_pause_secs=0.0,
                delay_between_emails_secs=0.0,
                rate_limit_per_min=0,
                validate_mx=False,
            ),
            senders=[
                SheetSenderRow(
                    sender_id="sheet-gmail-1",
                    host="smtp.gmail.com",
                    port=587,
                    username="sender@gmail.com",
                    password="abcd efgh ijkl mnop",
                    from_addr="sender@gmail.com",
                    sender_name="Sheet Sender",
                )
            ],
        )

        client = MagicMock()
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        with tempfile.TemporaryDirectory() as tmp:
            env = {"CAMPAIGN_STATE_FILE": str(Path(tmp) / "state.json")}
            with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", smtp_cls):
                prep = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=sheet),
                )
                self.assertFalse(prep.dry_run)
                out = send_batch(self.ctx, prep)

        self.assertEqual(out.sent_count, 1)
        self.assertEqual(out.deliveries[0].sender_id, "sheet-gmail-1")
        self.assertEqual(out.deliveries[0].from_addr, "Sheet Sender <sender@gmail.com>")
        client.login.assert_called_once_with("sender@gmail.com", "abcdefghijklmnop")
        client.send_message.assert_called_once()


if __name__ == "__main__":
    unittest.main()
