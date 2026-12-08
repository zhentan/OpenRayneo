"""Hermetic tests for prompt-mode defaults and flags in rayneo_notify."""

from __future__ import annotations

import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

GLUE_DIR = Path(__file__).resolve().parent.parent
TESTS_DIR = Path(__file__).resolve().parent
for path in (str(GLUE_DIR), str(TESTS_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

import rayneo_notify  # noqa: E402
from test_desktop_glue import MockBridge, health, hook_env, notify_routes  # noqa: E402


class PromptAlertNotifyTests(unittest.TestCase):
    def setUp(self):
        self.servers = []

    def tearDown(self):
        for server in self.servers:
            server.close()

    def bridge(self, routes):
        server = MockBridge(routes)
        self.servers.append(server)
        return server

    def test_build_notification_payload_prompt_default_and_toast_mode(self):
        self.assertEqual(rayneo_notify.DEFAULT_NOTIFY_MODE, "prompt")
        self.assertEqual(rayneo_notify.DEFAULT_DURATION_MS, 15_000)

        default_payload = rayneo_notify.build_notification_payload("T", "B")
        self.assertEqual(
            default_payload,
            {
                "title": "T",
                "body": "B",
                "appName": "OpenRayneo",
                "mode": "prompt",
                "duration_ms": 15000,
            },
        )

        toast_payload = rayneo_notify.build_notification_payload("T", "B", mode="toast")
        self.assertEqual(
            toast_payload,
            {"title": "T", "body": "B", "appName": "OpenRayneo", "mode": "toast"},
        )
        self.assertNotIn("duration_ms", toast_payload)

        custom_prompt = rayneo_notify.build_notification_payload(
            "T", "B", mode="prompt", duration_ms=5000
        )
        self.assertEqual(custom_prompt["mode"], "prompt")
        self.assertEqual(custom_prompt["duration_ms"], 5000)

    def test_resolve_config_honors_flags_env_and_invalid_env_fallback(self):
        defaults = rayneo_notify.resolve_config(None, {})
        self.assertEqual(defaults["mode"], "prompt")
        self.assertEqual(defaults["duration_ms"], 15000)

        from_env = rayneo_notify.resolve_config(
            None,
            {
                "OPENRAYNEO_NOTIFY_MODE": "toast",
                "OPENRAYNEO_NOTIFY_DURATION_MS": "25000",
            },
        )
        self.assertEqual(from_env["mode"], "toast")
        self.assertEqual(from_env["duration_ms"], 25000)

        args = rayneo_notify.build_parser().parse_args(
            ["--mode", "toast", "--duration-ms", "8000", "Title", "Body"]
        )
        from_flags = rayneo_notify.resolve_config(
            args,
            {
                "OPENRAYNEO_NOTIFY_MODE": "prompt",
                "OPENRAYNEO_NOTIFY_DURATION_MS": "20000",
            },
        )
        self.assertEqual(from_flags["mode"], "toast")
        self.assertEqual(from_flags["duration_ms"], 8000)

        for bad_env in (
            {"OPENRAYNEO_NOTIFY_MODE": "alert", "OPENRAYNEO_NOTIFY_DURATION_MS": "abc"},
            {"OPENRAYNEO_NOTIFY_MODE": "", "OPENRAYNEO_NOTIFY_DURATION_MS": "500"},
            {"OPENRAYNEO_NOTIFY_MODE": "TOAST ", "OPENRAYNEO_NOTIFY_DURATION_MS": "999999"},
        ):
            resolved = rayneo_notify.resolve_config(None, bad_env)
            expected_mode = "toast" if bad_env["OPENRAYNEO_NOTIFY_MODE"].strip().lower() == "toast" else "prompt"
            self.assertEqual(resolved["mode"], expected_mode)
            self.assertEqual(resolved["duration_ms"], 15000)

    def test_spawn_detached_delivery_propagates_mode_and_duration_ms(self):
        popen = mock.Mock()
        stdout = io.StringIO()
        config = {
            "primary_url": "http://127.0.0.1:8765",
            "primary_token": "tok",
            "fallback_url": None,
            "fallback_token": None,
            "mode": "toast",
            "duration_ms": 9000,
        }
        with tempfile.TemporaryDirectory() as home:
            code = rayneo_notify.run_hook(
                "antigravity",
                config,
                stdin=io.StringIO('{"lastUserInput":"Ship it"}'),
                stdout=stdout,
                popen=popen,
                env=hook_env(home),
            )
        self.assertEqual((code, stdout.getvalue()), (0, "{}"))
        argv = popen.call_args[0][0]
        self.assertEqual(argv[argv.index("--mode") + 1], "toast")
        self.assertEqual(argv[argv.index("--duration-ms") + 1], "9000")

        popen.reset_mock()
        rayneo_notify.spawn_detached_delivery(
            {"title": "T", "body": "B", "app_name": "Antigravity"},
            {"primary_url": "http://127.0.0.1:8765", "primary_token": "tok"},
            popen=popen,
        )
        default_argv = popen.call_args[0][0]
        self.assertEqual(default_argv[default_argv.index("--mode") + 1], "prompt")
        self.assertEqual(default_argv[default_argv.index("--duration-ms") + 1], "15000")

    def test_local_post_timeout_exceeds_accept_wait_and_fallback_ignores_extra_keys(self):
        local_slow = self.bridge({
            ("GET", "/health"): (200, health(data_ready=True), 0),
            ("POST", "/v1/notifications"): (
                202,
                {"ok": True, "sent": "notification", "fallback": True},
                1.2,
            ),
        })
        with mock.patch.object(
            rayneo_notify, "post_notification", wraps=rayneo_notify.post_notification
        ) as spy_post:
            result = rayneo_notify.route_notification(
                "T",
                "B",
                primary_url=local_slow.url,
                primary_token="tok",
                primary_timeout_s=0.25,
            )
        self.assertEqual(result, "local")
        self.assertGreaterEqual(spy_post.call_args[0][3], 4.0)

        local_down = self.bridge(notify_routes(health(data_ready=False, rfcomm=False)))
        fallback = self.bridge({
            ("GET", "/health"): (200, health(rfcomm=True), 0),
            ("POST", "/v1/notifications"): (202, {"ok": True, "sent": "notification"}, 0),
        })
        fb_result = rayneo_notify.route_notification(
            "Title",
            "Body",
            primary_url=local_down.url,
            primary_token="tok",
            fallback_url=fallback.url,
            fallback_token="fb-tok",
        )
        self.assertEqual(fb_result, "fallback")
        fb_post = fallback.posts()[0]
        self.assertEqual(fb_post["json"]["title"], "Title")
        self.assertEqual(fb_post["json"]["body"], "Body")
        self.assertEqual(fb_post["json"]["mode"], "prompt")
        self.assertEqual(fb_post["json"]["duration_ms"], 15000)

    def test_cli_flags_and_help_document_prompt_mode(self):
        local = self.bridge(notify_routes(health(data_ready=True)))
        with mock.patch.dict(
            "os.environ",
            {"OPENRAYNEO_PRIMARY_URL": local.url, "OPENRAYNEO_TOKEN": "cli-tok"},
            clear=True,
        ):
            rc = rayneo_notify.main(["--quiet", "--mode", "toast", "CliTitle", "CliBody"])
        self.assertEqual(rc, 0)
        self.assertEqual(
            local.posts()[0]["json"],
            {
                "title": "CliTitle",
                "body": "CliBody",
                "appName": "OpenRayneo",
                "mode": "toast",
            },
        )
        proc = subprocess.run(
            [sys.executable, str(GLUE_DIR / "rayneo_notify.py"), "--help"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("--mode", proc.stdout)
        self.assertIn("--duration-ms", proc.stdout)


if __name__ == "__main__":
    unittest.main()
