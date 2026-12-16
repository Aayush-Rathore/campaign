"""Tests for Google Sheet loading, Redis/local state persistence, and the campaign DAG."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import smtplib
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from dagflows.failure import EXECUTION, Fail
from dagflows.runtime import Ctx
import redis

from env_loader import load_env, parse_env_text
from sheets import (
    CampaignConfig,
    CampaignSettings,
    ContactRow,
    SheetData,
    extract_tab_gids,
    load_published_sheet,
    normalize_pubhtml_url,
    parse_contacts,
    parse_settings,
)
from store import FileCampaignStore, RedisCampaignStore, open_store
from workflow import (
    CampaignRunRequest,
    LoadedSheetOutput,
    campaign_status,
    load_sheet,
    prepare_batch,
    send_batch,
)

SAMPLE_PUBHTML = """
<script>
items.push({name: "Campaign", pageUrl: "https://docs.google.com/pubhtml?gid=1902360956", gid: "1902360956"});
items.push({name: "Contacts", pageUrl: "https://docs.google.com/pubhtml?gid=1347099859", gid: "1347099859"});
items.push({name: "Settings", pageUrl: "https://docs.google.com/pubhtml?gid=327199284", gid: "327199284"});
</script>
"""

SAMPLE_CAMPAIGN_CSV = (
    "Campaign ID,Campaign Name,Subject,HTML Body,Text Body,Sender Name,Reply To\r\n"
    'CMP001,New Campaign,Hello {{Full Name}},"<html><style>h2{color:red}</style>'
    '<body><h2>Hello {{Full Name}},</h2></body></html>","Hello {{Full Name}}, Welcome!",'
    "Your Business,support@example.com\r\n"
)

SAMPLE_CONTACTS_CSV = (
    "S.No.,Full Name,Email,Already Sent,Remark\r\n"
    "1,Alice Smith,alice@example.com,FALSE,VIP\r\n"
    "2,Bob Jones,bob@example.com,TRUE,Manual skip\r\n"
    "3,Bad Contact,not-an-email,FALSE,\r\n"
    "4,Alice Dup,ALICE@example.com,FALSE,Duplicate email\r\n"
    "5,Carol White,carol@example.com,FALSE,\r\n"
    "6,,,FALSE,\r\n"
)

SAMPLE_SETTINGS_CSV = (
    "Setting,Value,Description\r\n"
    "Batch Size,2,\r\n"
    "Max Retries,2,\r\n"
    "Retry Delay,60,\r\n"
    "Max Retry Delay,3600,\r\n"
    "Delay Between Emails,2,\r\n"
    "Rate Limit,5,\r\n"
    "Skip Already Sent,TRUE,\r\n"
    "Validate Email,TRUE,\r\n"
)


class SheetsTests(unittest.TestCase):
    def test_normalize_pubhtml_url(self) -> None:
        pubhtml, pub_base = normalize_pubhtml_url(
            "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml?gid=123"
        )
        self.assertEqual(pubhtml, "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml")
        self.assertEqual(pub_base, "https://docs.google.com/spreadsheets/d/e/ABC/pub")

        pubhtml2, _ = normalize_pubhtml_url("https://docs.google.com/spreadsheets/d/e/ABC/pub")
        self.assertEqual(pubhtml2, "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml")

    def test_load_published_sheet_parses_all_tabs(self) -> None:
        url_map = {
            "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml": SAMPLE_PUBHTML,
            "https://docs.google.com/spreadsheets/d/e/ABC/pub?gid=1902360956&single=true&output=csv": SAMPLE_CAMPAIGN_CSV,
            "https://docs.google.com/spreadsheets/d/e/ABC/pub?gid=1347099859&single=true&output=csv": SAMPLE_CONTACTS_CSV,
            "https://docs.google.com/spreadsheets/d/e/ABC/pub?gid=327199284&single=true&output=csv": SAMPLE_SETTINGS_CSV,
        }

        with patch("sheets.fetch_text", side_effect=lambda url: url_map[url]):
            data = load_published_sheet("https://docs.google.com/spreadsheets/d/e/ABC/pubhtml")

        self.assertEqual(data.campaign.campaign_id, "CMP001")
        self.assertEqual(data.campaign.sender_name, "Your Business")
        self.assertEqual(len(data.contacts), 5)  # blank row 6 is skipped
        self.assertTrue(data.contacts[1].already_sent)
        self.assertEqual(data.settings.batch_size, 2)
        self.assertEqual(data.settings.rate_limit_per_min, 5)
        self.assertTrue(data.settings.skip_already_sent)

    def test_extract_tab_gids_and_blank_contacts(self) -> None:
        gids = extract_tab_gids(SAMPLE_PUBHTML)
        self.assertEqual(gids["Contacts"], "1347099859")
        contacts = parse_contacts([{"S.No.": "1", "Full Name": "", "Email": "", "Already Sent": "FALSE"}])
        self.assertEqual(contacts, [])
        settings = parse_settings([{"Setting": "Batch Size", "Value": "10"}])
        self.assertEqual(settings.batch_size, 10)


class EnvLoaderTests(unittest.TestCase):
    def test_parse_env_text_handles_quotes_exports_comments_and_urls(self) -> None:
        raw = """
        # leading comment
        SHEET_URL=https://docs.google.com/spreadsheets/d/e/ABC/pubhtml?gid=0#top # trailing comment
        export SMTP_PASSWORD="abcd efgh ijkl mnop" # gmail app pw
        SINGLE_QUOTED='val # not comment'
        EMPTY_KEY=
        INVALID-KEY=ignored
        """
        parsed = parse_env_text(raw)
        self.assertEqual(
            parsed["SHEET_URL"],
            "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml?gid=0#top",
        )
        self.assertEqual(parsed["SMTP_PASSWORD"], "abcd efgh ijkl mnop")
        self.assertEqual(parsed["SINGLE_QUOTED"], "val # not comment")
        self.assertEqual(parsed["EMPTY_KEY"], "")
        self.assertNotIn("INVALID-KEY", parsed)

    def test_load_env_respects_existing_env_unless_override(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text(
                "SHEET_URL=https://example.com/pubhtml\nREDIS_URL=redis://localhost:6379/1\n",
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"SHEET_URL": "https://override.example/pubhtml"}, clear=True):
                load_env(env_path)
                self.assertEqual(os.environ["SHEET_URL"], "https://override.example/pubhtml")
                self.assertEqual(os.environ["REDIS_URL"], "redis://localhost:6379/1")

                load_env(env_path, override=True)
                self.assertEqual(os.environ["SHEET_URL"], "https://example.com/pubhtml")


class StoreTests(unittest.TestCase):
    def test_file_store_round_trip_and_failure_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "state.json"
            store = FileCampaignStore(state_path)
            store.mark_failed("CMP001", "a@example.com", {"attempts": 1, "permanent": False})
            self.assertIn("a@example.com", store.get_failed_map("CMP001"))

            store.mark_sent("CMP001", "a@example.com", {"message_id": "<1@example.com>"})
            self.assertIn("a@example.com", store.get_sent_map("CMP001"))
            self.assertNotIn("a@example.com", store.get_failed_map("CMP001"))

            store.update_progress("CMP001", {"last_batch_sent": 1})
            progress = store.get_progress("CMP001")
            self.assertEqual(progress["last_batch_sent"], 1)
            self.assertIn("updated_at", progress)

    def test_open_store_selects_redis_or_local_file(self) -> None:
        with patch.dict(os.environ, {"CAMPAIGN_STATE_FILE": "/tmp/custom-state.json"}, clear=True):
            local_store = open_store()
            self.assertEqual(local_store.backend_name, "local_file")

        fake_client = MagicMock()
        with (
            patch.dict(os.environ, {"REDIS_URL": "redis://localhost:6379/0"}, clear=True),
            patch("store.redis.from_url", return_value=fake_client),
        ):
            r_store = open_store()
            self.assertEqual(r_store.backend_name, "redis")

    def test_redis_store_operations_and_error_mapping(self) -> None:
        fake_client = MagicMock()
        pipe = MagicMock()
        fake_client.pipeline.return_value = pipe
        fake_client.hgetall.return_value = {"a@example.com": '{"status":"sent"}'}

        with patch("store.redis.from_url", return_value=fake_client):
            r_store = RedisCampaignStore("redis://localhost:6379/0")

        self.assertEqual(r_store.get_sent_map("CMP001"), {"a@example.com": {"status": "sent"}})
        r_store.mark_sent("CMP001", "a@example.com", {"status": "sent"})
        pipe.hset.assert_called_once()
        pipe.hdel.assert_called_once_with("campaign:CMP001:failed", "a@example.com")
        pipe.execute.assert_called_once()

        fake_client.hgetall.side_effect = redis.RedisError("connection refused")
        with self.assertRaises(Fail) as raised:
            r_store.get_failed_map("CMP001")
        self.assertEqual(raised.exception.category, EXECUTION)
        self.assertEqual(raised.exception.code, "REDIS_ERROR")


class CampaignDagTests(unittest.TestCase):
    def setUp(self) -> None:
        self.ctx = Ctx(workflow_run_id="run-test", node_key="test")
        self.sheet = SheetData(
            sheet_url="https://docs.google.com/spreadsheets/d/e/ABC/pubhtml",
            campaign=CampaignConfig(
                campaign_id="CMP001",
                campaign_name="New Campaign",
                subject="Hello {{Full Name}}",
                html_body="<html><style>h2{color:red}</style><body><h2>Hello {{Full Name}}</h2></body></html>",
                text_body="Hello {{Full Name}}, Welcome!",
                sender_name="Your Business",
                reply_to="support@example.com",
            ),
            contacts=[
                ContactRow(2, "1", "Alice Smith", "alice@example.com", False, "VIP"),
                ContactRow(3, "2", "Bob Jones", "bob@example.com", True, "Manual skip"),
                ContactRow(4, "3", "Bad Contact", "not-an-email", False, ""),
                ContactRow(5, "4", "Alice Dup", "ALICE@example.com", False, "Dup"),
                ContactRow(6, "5", "Carol White", "carol@example.com", False, ""),
                ContactRow(7, "6", "Dave Green", "dave@example.com", False, ""),
            ],
            settings=CampaignSettings(
                batch_size=2,
                max_retries=1,
                retry_delay_secs=60,
                max_retry_delay_secs=3600,
                delay_between_emails_secs=0.0,
                rate_limit_per_min=0,
                skip_already_sent=True,
                validate_email=True,
                validate_mx=False,
            ),
        )

    def test_load_sheet_uses_env_fallback(self) -> None:
        with (
            patch.dict(os.environ, {"SHEET_URL": "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml"}, clear=True),
            patch("workflow.load_published_sheet", return_value=self.sheet) as mock_load,
        ):
            out = load_sheet(self.ctx, CampaignRunRequest())

        mock_load.assert_called_once_with(
            "https://docs.google.com/spreadsheets/d/e/ABC/pubhtml",
            campaign_id="",
        )
        self.assertEqual(out.sheet.campaign.campaign_id, "CMP001")

    def test_dry_run_does_not_mark_sent_and_renders_templates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            state_file = str(Path(tmp) / "state.json")
            with patch.dict(os.environ, {"CAMPAIGN_STATE_FILE": state_file}, clear=True):
                prepared = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=self.sheet),
                )
                self.assertTrue(prepared.dry_run)
                self.assertEqual(len(prepared.batch), 2)
                self.assertEqual(prepared.remaining_eligible, 1)  # Dave remains
                self.assertEqual(
                    [s.reason for s in prepared.skipped],
                    ["sheet_already_sent", "invalid_email", "duplicate_in_sheet"],
                )
                self.assertEqual(prepared.batch[0].subject, "Hello Alice Smith")
                self.assertIn("h2{color:red}", prepared.batch[0].html_body)

                batch_out = send_batch(self.ctx, prepared)
                status = campaign_status(self.ctx, batch_out)

            self.assertEqual(status.deliveries[0].from_addr, "Your Business <noreply@example.com>")

            self.assertEqual(status.batch_dry_run, 2)
            self.assertEqual(status.batch_sent, 0)
            self.assertEqual(status.cumulative_sent, 0)
            self.assertEqual(status.remaining_eligible, 1)

    def test_live_send_persists_sent_and_deduplicates_next_run(self) -> None:
        client = MagicMock()
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        with tempfile.TemporaryDirectory() as tmp:
            state_file = str(Path(tmp) / "state.json")
            env = {
                "CAMPAIGN_STATE_FILE": state_file,
                "SMTP_HOST": "smtp.example.com",
                "SMTP_FROM": "mailer@example.com",
            }
            with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", smtp_cls):
                # Run 1: sends Alice and Carol (batch_size=2)
                prep1 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=self.sheet),
                )
                out1 = send_batch(self.ctx, prep1)
                status1 = campaign_status(self.ctx, out1)

                self.assertEqual(status1.batch_sent, 2)
                self.assertEqual(status1.cumulative_sent, 2)
                self.assertEqual(status1.remaining_eligible, 1)

                # Run 2: Alice and Carol are skipped via store; Dave is sent
                prep2 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=self.sheet),
                )
                out2 = send_batch(self.ctx, prep2)
                status2 = campaign_status(self.ctx, out2)

                self.assertEqual([r.to for r in prep2.batch], ["dave@example.com"])
                self.assertEqual(status2.batch_sent, 1)
                self.assertEqual(status2.cumulative_sent, 3)
                self.assertEqual(status2.remaining_eligible, 0)

    def test_retry_backoff_and_permanent_cutoff(self) -> None:
        client = MagicMock()
        client.send_message.side_effect = smtplib.SMTPConnectError(421, b"temporary failure")
        smtp_cls = MagicMock()
        smtp_cls.return_value.__enter__.return_value = client

        single_contact_sheet = SheetData(
            sheet_url=self.sheet.sheet_url,
            campaign=self.sheet.campaign,
            contacts=[ContactRow(2, "1", "Alice Smith", "alice@example.com", False, "")],
            settings=self.sheet.settings,  # max_retries=1 -> attempt 1 transient, attempt 2 permanent
        )

        with tempfile.TemporaryDirectory() as tmp:
            state_file = str(Path(tmp) / "state.json")
            env = {
                "CAMPAIGN_STATE_FILE": state_file,
                "SMTP_HOST": "smtp.example.com",
                "SMTP_FROM": "mailer@example.com",
            }
            with patch.dict(os.environ, env, clear=True), patch("mailer.smtplib.SMTP", smtp_cls):
                # Attempt 1 fails transiently -> stored with next_retry_at in future
                prep1 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=single_contact_sheet),
                )
                out1 = send_batch(self.ctx, prep1)
                self.assertEqual(out1.failed_count, 1)
                self.assertFalse(out1.deliveries[0].permanent)

                # Immediate re-run is skipped due to active backoff
                prep_backoff = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=single_contact_sheet),
                )
                self.assertEqual(prep_backoff.batch, [])
                self.assertEqual(prep_backoff.skipped[0].reason, "retry_backoff_active")

                # Simulate backoff elapsed -> attempt 2 runs and hits max_retries cutoff
                store = FileCampaignStore(state_file)
                failed = store.get_failed_map("CMP001")
                failed["alice@example.com"]["next_retry_at"] = (
                    (datetime.now(timezone.utc) - timedelta(seconds=5))
                    .isoformat()
                    .replace("+00:00", "Z")
                )
                store.mark_failed("CMP001", "alice@example.com", failed["alice@example.com"])

                prep2 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=single_contact_sheet),
                )
                self.assertEqual(prep2.batch[0].attempt, 2)
                out2 = send_batch(self.ctx, prep2)
                self.assertTrue(out2.deliveries[0].permanent)

                # Subsequent run permanently skips
                prep3 = prepare_batch(
                    self.ctx,
                    LoadedSheetOutput(request=CampaignRunRequest(), sheet=single_contact_sheet),
                )
                self.assertEqual(prep3.skipped[0].reason, "permanent_failure")


if __name__ == "__main__":
    unittest.main()
