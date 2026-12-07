"""Hermetic tests for rayneoctl.py (0x0f launcher control CLI)."""

from __future__ import annotations

import datetime
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

GLUE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(GLUE_DIR))

import rayneoctl  # noqa: E402

SCRIPT_PATH = GLUE_DIR / "rayneoctl.py"


class MockGlassesBridge:
    """Real loopback HTTP server supporting GET and PATCH with request capture."""

    def __init__(self, routes: dict | None = None):
        self.routes = dict(routes or {})
        self.requests: list[dict] = []
        bridge = self

        class Handler(BaseHTTPRequestHandler):
            def _handle(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                bridge.requests.append(
                    {
                        "method": self.command,
                        "path": self.path,
                        "headers": dict(self.headers.items()),
                        "json": json.loads(raw) if raw else None,
                    }
                )
                entry = bridge.routes.get((self.command, self.path), (404, {"error": "not found"}))
                status, body = entry[0], entry[1]
                extra_headers = entry[2] if len(entry) > 2 else {}
                data = json.dumps(body).encode("utf-8")
                self.send_response(status)
                for name, value in extra_headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_PATCH = _handle

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


SAMPLE_STATUS = {
    "generalStatus": {
        "deviceName": "RayNeo iO Test",
        "battery": 84,
        "isCharging": False,
        "batt_temp": 31,
        "brightness": 6,
        "automaticBrightness": True,
        "screenStatus": 1,
        "hallStatus": 1,
        "micStatus": 0,
        "focusMode": {"enable": 0, "enableGlassClose": 1},
    }
}

SAMPLE_SETTINGS = {
    "generalSettings": {
        "firmwareVersion": "1.0.5.12",
        "deviceType": "S3",
        "autoLockTime": 40,
        "crownConfig": {"direction": 1, "double": 0, "longPress": 1},
    }
}


class RayneoCtlTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockGlassesBridge] = []

    def tearDown(self):
        for srv in self.servers:
            srv.close()

    def bridge(self, routes: dict) -> MockGlassesBridge:
        srv = MockGlassesBridge(routes)
        self.servers.append(srv)
        return srv

    def run_cli(
        self,
        argv: list[str],
        *,
        env: dict[str, str] | None = None,
    ) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        code = rayneoctl.main(argv, env={} if env is None else env, stdout=out, stderr=err)
        return code, out.getvalue(), err.getvalue()

    def test_script_is_executable_and_stdlib_only(self):
        mode = SCRIPT_PATH.stat().st_mode
        self.assertTrue(mode & stat.S_IXUSR, "rayneoctl.py must be executable")

    def test_loopback_url_validation_rejects_remote_and_weird_urls(self):
        for good in (
            "http://127.0.0.1:8765",
            "http://127.0.0.1:8765/",
            "http://localhost:8765",
            "http://[::1]:8765",
        ):
            self.assertTrue(rayneoctl.validate_loopback_url(good).startswith("http://"))

        for bad in (
            "http://example.com:8765",
            "http://192.168.1.10:8765",
            "https://127.0.0.1:8765",
            "file:///etc/passwd",
            "http://127.0.0.1@evil.example:8765",
            "http://user:pass@127.0.0.1:8765",
            "http://127.0.0.1:8765/prefix",
            "http://127.0.0.1:8765?x=1",
            "http://127.0.0.1:99999",
        ):
            with self.assertRaises(ValueError, msg=f"should reject {bad}"):
                rayneoctl.validate_loopback_url(bad)

        code, _, stderr = self.run_cli(["--url", "http://example.com:8765", "status"])
        self.assertEqual(code, 2)
        self.assertIn("loopback", stderr)

    def test_xdg_token_resolution_and_bearer_header(self):
        srv = self.bridge(
            {
                ("GET", "/v1/glasses/status"): (200, SAMPLE_STATUS),
                ("GET", "/v1/glasses/settings"): (200, SAMPLE_SETTINGS),
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            token_dir = Path(tmp) / "openrayneo"
            token_dir.mkdir()
            (token_dir / "token").write_text("xdg-secret-tok\n", encoding="utf-8")

            env = {"XDG_CONFIG_HOME": tmp}
            code, _, _ = self.run_cli(["--url", srv.url, "status"], env=env)
            self.assertEqual(code, 0)
            self.assertEqual(srv.requests[0]["headers"]["Authorization"], "Bearer xdg-secret-tok")

            # OPENRAYNEO_TOKEN overrides token file.
            env["OPENRAYNEO_TOKEN"] = "env-tok"
            code, _, _ = self.run_cli(["--url", srv.url, "status"], env=env)
            self.assertEqual(code, 0)
            self.assertEqual(srv.requests[2]["headers"]["Authorization"], "Bearer env-tok")

            # --token overrides both.
            code, _, _ = self.run_cli(
                ["--url", srv.url, "--token", "cli-tok", "status"], env=env
            )
            self.assertEqual(code, 0)
            self.assertEqual(srv.requests[4]["headers"]["Authorization"], "Bearer cli-tok")

    def test_ignores_http_proxy_and_refuses_redirects(self):
        srv = self.bridge(
            {
                ("PATCH", "/v1/glasses/brightness"): (
                    202,
                    {"sent": "brightness_change", "acknowledged": True},
                ),
                ("GET", "/v1/glasses/status"): (
                    302,
                    {"error": "moved"},
                    {"Location": "http://example.com/steal"},
                ),
            }
        )
        with mock.patch.dict(
            os.environ,
            {"http_proxy": "http://127.0.0.1:1", "HTTP_PROXY": "http://127.0.0.1:1"},
        ):
            code, stdout, _ = self.run_cli(
                ["--url", srv.url, "--token", "secret", "brightness", "5"]
            )
            self.assertEqual(code, 0)
            self.assertIn("acknowledged", stdout)

        code, _, stderr = self.run_cli(["--url", srv.url, "--token", "secret", "status"])
        self.assertEqual(code, 1)
        self.assertIn("302", stderr)

    def test_status_human_and_json_output(self):
        srv = self.bridge(
            {
                ("GET", "/v1/glasses/status"): (200, SAMPLE_STATUS),
                ("GET", "/v1/glasses/settings"): (200, SAMPLE_SETTINGS),
            }
        )
        code, stdout, stderr = self.run_cli(["--url", srv.url, "status"])
        self.assertEqual(code, 0, stderr)
        for token in (
            "RayNeo iO Test",
            "1.0.5.12",
            "84%",
            "Brightness: 6",
            "screen=on",
            "hall=on",
            "mic=off",
            "focus=off",
            "40s",
            "direction=1 double=0(ask-ai) longPress=1(dashboard)",
        ):
            self.assertIn(token, stdout)

        # --json works after the subcommand as well as before it.
        code, stdout, _ = self.run_cli(["status", "--url", srv.url, "--json"])
        self.assertEqual(code, 0)
        parsed = json.loads(stdout)
        self.assertEqual(parsed["status"], SAMPLE_STATUS)
        self.assertEqual(parsed["settings"], SAMPLE_SETTINGS)

    def test_brightness_auto_lock_crown_focus_declutter_and_sync_time(self):
        srv = self.bridge(
            {
                ("PATCH", "/v1/glasses/brightness"): (
                    202,
                    {"sent": "brightness_change", "acknowledged": True},
                ),
                ("PATCH", "/v1/glasses/control"): (
                    202,
                    {"sent": "control", "acknowledged": True},
                ),
                ("PATCH", "/v1/glasses/focus/enabled"): (
                    202,
                    {"sent": "focus_mode", "acknowledged": True},
                ),
                ("PATCH", "/v1/glasses/dashboard"): (
                    202,
                    {"sent": "dashboard_update", "acknowledged": True},
                ),
            }
        )

        # brightness 0..10
        code, _, _ = self.run_cli(["--url", srv.url, "brightness", "0"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["path"], "/v1/glasses/brightness")
        self.assertEqual(srv.requests[-1]["json"], {"value": 0})

        code, _, _ = self.run_cli(["--url", srv.url, "brightness", "10"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["json"], {"value": 10})

        # auto-lock
        code, _, _ = self.run_cli(["--url", srv.url, "auto-lock", "120"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["path"], "/v1/glasses/control")
        self.assertEqual(
            srv.requests[-1]["json"], {"command": "auto_lock_time", "value": 120, "mode": 0}
        )

        # crown with --double and --long-press
        code, _, _ = self.run_cli(
            ["--url", srv.url, "crown", "--direction", "1", "--double", "0", "--long-press", "2"]
        )
        self.assertEqual(code, 0)
        self.assertEqual(
            srv.requests[-1]["json"],
            {
                "command": "crown_config",
                "value": 1,
                "mode": 0,
                "data": {"double": 0, "longPress": 2},
            },
        )

        # crown with --direction only
        code, _, _ = self.run_cli(["--url", srv.url, "crown", "--direction", "0"])
        self.assertEqual(code, 0)
        self.assertEqual(
            srv.requests[-1]["json"], {"command": "crown_config", "value": 0, "mode": 0}
        )

        # focus on / off
        code, _, _ = self.run_cli(["--url", srv.url, "focus", "on"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["path"], "/v1/glasses/focus/enabled")
        self.assertEqual(srv.requests[-1]["json"], {"enabled": True})

        code, _, _ = self.run_cli(["--url", srv.url, "focus", "off"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["json"], {"enabled": False})

        # declutter default and explicit --simple-mode (never fabricates widgets_data)
        code, _, _ = self.run_cli(["--url", srv.url, "declutter"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["path"], "/v1/glasses/dashboard")
        self.assertEqual(srv.requests[-1]["json"], {"simple_mode": 0, "widgets": []})
        self.assertNotIn("widgets_data", srv.requests[-1]["json"])

        code, _, _ = self.run_cli(["--url", srv.url, "declutter", "--simple-mode", "2"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["json"], {"simple_mode": 2, "widgets": []})

        # sync-time
        code, _, _ = self.run_cli(["--url", srv.url, "sync-time"])
        self.assertEqual(code, 0)
        self.assertEqual(srv.requests[-1]["path"], "/v1/glasses/control")
        sync_body = srv.requests[-1]["json"]
        self.assertEqual(sync_body["command"], "sync_time")
        self.assertEqual(sync_body["value"], 0)
        self.assertEqual(sync_body["mode"], 0)
        self.assertTrue(sync_body["data"]["utc"].isdigit())
        self.assertIsInstance(sync_body["data"]["offset"], int)
        self.assertTrue(bool(sync_body["data"]["timezone"]))

    def test_sync_time_payload_helper_uses_exact_utc_offset_and_tz(self):
        tz = datetime.timezone(datetime.timedelta(hours=-7), "PDT")
        fixed = datetime.datetime(2026, 6, 1, 12, 0, 0, tzinfo=tz)
        payload = rayneoctl.build_sync_time_payload(fixed, tz_name="America/Los_Angeles")
        self.assertEqual(
            payload,
            {
                "command": "sync_time",
                "value": 0,
                "mode": 0,
                "data": {
                    "utc": str(int(fixed.timestamp())),
                    "offset": -25200,
                    "timezone": "America/Los_Angeles",
                },
            },
        )
        self.assertEqual(
            rayneoctl.detect_timezone(fixed, env={"TZ": ":Europe/Berlin"}), "Europe/Berlin"
        )

    def test_cli_rejects_invalid_arguments_and_surfaces_bridge_errors(self):
        parser = rayneoctl.build_parser()
        for bad_argv in (
            ["brightness", "-1"],
            ["brightness", "11"],
            ["auto-lock", "30"],
            ["crown", "--direction", "2"],
            ["crown"],
            ["focus", "maybe"],
            ["declutter", "--simple-mode", "3"],
        ):
            with self.assertRaises(SystemExit) as ctx:
                with mock.patch("sys.stderr", io.StringIO()):
                    parser.parse_args(bad_argv)
            self.assertEqual(ctx.exception.code, 2, f"expected exit 2 for {bad_argv}")

        srv = self.bridge({("GET", "/v1/glasses/status"): (503, {"error": "disconnected"})})
        code, _, stderr = self.run_cli(["--url", srv.url, "status"])
        self.assertEqual(code, 1)
        self.assertIn("503", stderr)
        self.assertIn("disconnected", stderr)

    def test_subprocess_invocation_against_loopback_bridge(self):
        srv = self.bridge(
            {
                ("PATCH", "/v1/glasses/dashboard"): (
                    202,
                    {"sent": "dashboard_update", "acknowledged": True},
                )
            }
        )
        proc = subprocess.run(
            [sys.executable, str(SCRIPT_PATH), "--url", srv.url, "--token", "sub-tok", "declutter"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("dashboard_update: acknowledged", proc.stdout)
        self.assertEqual(srv.requests[0]["headers"]["Authorization"], "Bearer sub-tok")


if __name__ == "__main__":
    unittest.main()
