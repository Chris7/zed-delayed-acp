import sys
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from delay_acp_proxy import DelayProxy, build_confirmation_message, clone_prompt_params, parse_delay_command


class DelayProxyTests(unittest.TestCase):
    def test_parses_relative_duration(self) -> None:
        spec, message = parse_delay_command("/delay 30m message goes here")
        self.assertEqual(spec.normalized, "30m")
        self.assertEqual(spec.status_label, "after 30 minutes")
        self.assertEqual(message, "message goes here")

    def test_rejects_ambiguous_time(self) -> None:
        with self.assertRaisesRegex(Exception, 'Use 02:03 or 2:03am\\|pm'):
            parse_delay_command("/delay 2:03 message")

    def test_parses_twelve_hour_time(self) -> None:
        spec, _ = parse_delay_command("/delay 2:03PM hello")
        self.assertEqual(spec.normalized, "2:03pm")
        self.assertEqual(spec.status_label, "at 2:03pm local time")

    def test_rewrites_prompt_payload(self) -> None:
        params = {
            "sessionId": "session-1",
            "prompt": [{"type": "text", "text": "/delay 30m hi later"}],
        }
        cloned = clone_prompt_params(params, "hi later")
        self.assertEqual(cloned["prompt"][0]["text"], "hi later")
        self.assertRegex(cloned["messageId"], r"^[0-9a-f-]{36}$")

    def test_appends_delay_command_to_available_commands(self) -> None:
        notification = {
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "session-1",
                "update": {
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": [{"name": "review", "description": "Review code"}],
                },
            },
        }
        proxy = DelayProxy(["codex-acp"])
        proxy._augment_available_commands(notification)
        commands = notification["params"]["update"]["availableCommands"]
        self.assertEqual(commands[-1]["name"], "delay")

    def test_confirmation_message_contains_absolute_time(self) -> None:
        target_at = datetime(2026, 4, 24, 17, 3, tzinfo=ZoneInfo("America/New_York"))
        text = build_confirmation_message(
            type("Spec", (), {"target_at": target_at, "status_label": "after 30 minutes"})(),
            "ship it",
        )
        self.assertIn("2026-04-24 5:03 PM EDT", text)
        self.assertIn("ship it", text)


if __name__ == "__main__":
    unittest.main()
