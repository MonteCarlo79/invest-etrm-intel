import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from services.feishu_groups import codex_text, run, summarize, trading_feed


class FeishuCodexTest(unittest.TestCase):
    def test_read_only_stdin(self):
        def fake(args, **opts):
            self.assertIn("read-only", args)
            self.assertIn("--ephemeral", args)
            self.assertNotIn("sensitive text", str(args))
            self.assertIn("sensitive text", opts["input"])
            self.assertNotIn("ANTHROPIC_API_KEY", opts["env"])
            Path(args[args.index("-o") + 1]).write_text('{"feed":"ok"}')
            return type("Process", (), {"returncode": 0})
        with patch.object(codex_text.subprocess, "run", fake):
            self.assertEqual(codex_text.generate("test", "sensitive text", {"feed": {"type":"string"}}),
                             {"feed": "ok"})

    def test_only_originating_messages_and_approved_groups(self):
        group, bot = run.sc.GROUPS[0], run.sc.GROUPS[2]
        msg = dict(id="22", sender="A", time="10:00", kind="text", links=[], text="Question")
        draft = dict(group=group, reply_to_id="22", to="A", text="Which one?", why="asked")
        res = dict(summary_md="summary", drafts=[draft, draft, dict(draft, group=bot),
                   dict(draft, reply_to_id="99"), dict(draft, reply_to_id="23")])
        msgs = {group:[msg, dict(msg, id="23", sender="我", self=True),
                       dict(msg, id="24", text="机密 hidden")], bot:[msg]}
        with tempfile.TemporaryDirectory() as tmp, patch.object(run,"STATE_DIR",Path(tmp)), \
                patch.object(run,"NOTE_DIR",Path(tmp)), patch.object(summarize,"generate",return_value=res) as gen:
            result = summarize.summarize(msgs,"--- date/转商电许涉网跟踪/x\n+hidden",[], "")
            self.assertNotIn("hidden", gen.call_args.args[1])
            self.assertEqual(len(result["drafts"]), 3)
            self.assertEqual(len(run.queue_drafts(result["drafts"])), 1)
            self.assertEqual(run.queue_drafts(result["drafts"]), [])
            self.assertEqual(json.loads(Path(tmp,"drafts.json").read_text())[0]["status"], "pending")

    def test_empty_and_failed(self):
        self.assertEqual(summarize.summarize({}, "", [], "")["drafts"], [])
        with patch.object(summarize,"generate",return_value={"summary_md":"", "drafts":[]}):
            with self.assertRaises(ValueError):
                summarize.summarize({}, "test", [], "")
        with patch.object(trading_feed, "day_messages", return_value=[]):
            self.assertIsNone(trading_feed.trading_feed())

    def test_cli_failure_has_no_input_in_error(self):
        with patch.object(codex_text.subprocess, "run") as proc:
            proc.return_value.returncode = 1
            with self.assertRaisesRegex(RuntimeError, "Codex exec failed") as error:
                codex_text.generate("instructions", "private text", {})
            self.assertNotIn("private text", str(error.exception))

    def test_trading_feed_filters_restricted_messages(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(trading_feed, "OUT_DIR", Path(tmp)), \
                patch.object(trading_feed, "day_messages", return_value=[
                    dict(time="10:00", sender="Test", text="不做汇报用 secret"),
                    dict(time="10:15", sender="Test", text="public")]), \
                patch.object(trading_feed, "generate", return_value={"feed": "test item"}) as gen:
            out = trading_feed.trading_feed("2026-12-14")
            self.assertIn("test item", out.read_text())
            self.assertIn("public", gen.call_args.args[1])
            self.assertNotIn("secret", gen.call_args.args[1])
