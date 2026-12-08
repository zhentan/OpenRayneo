"""Hermetic tests for rayneo_hud.py (20x5 grid, pipe tailer, agent watch board)."""

from __future__ import annotations

from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

GLUE_DIR = Path(__file__).resolve().parent.parent
TESTS_DIR = Path(__file__).resolve().parent
for p in (str(GLUE_DIR), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import rayneo_hud  # noqa: E402
from test_desktop_glue import MockBridge  # noqa: E402

HUD_SCRIPT = str(GLUE_DIR / "rayneo_hud.py")


class FakeClock:
    def __init__(self, start: float = 0.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, delta: float) -> None:
        self.now += delta


class SlowPipe:
    """Thread-safe iterable stream that lets tests feed lines incrementally."""

    def __init__(self):
        self._cond = threading.Condition()
        self._items: list[str | None] = []

    def push(self, line: str) -> None:
        with self._cond:
            self._items.append(line)
            self._cond.notify()

    def close(self) -> None:
        with self._cond:
            self._items.append(None)
            self._cond.notify()

    def __iter__(self):
        while True:
            with self._cond:
                while not self._items:
                    self._cond.wait()
                item = self._items.pop(0)
            if item is None:
                return
            yield item


class GridAndParserTests(unittest.TestCase):
    def test_format_grid_exact_dimensions_cjk_and_control_stripping(self):
        grid = rayneo_hud.format_grid([
            "\x1b[32mPASS\x1b[0m\t100%",
            "你好世界测试长度超长截断",
            "A你好世界测试长度超长",
            "drop\x00ctrl\x07\nstill-row",
        ])
        rows = grid.split("\n")
        self.assertEqual(len(rows), 5)
        for row in rows:
            self.assertEqual(rayneo_hud.display_width(row), 20, repr(row))
            self.assertNotIn("\x1b", row)
            self.assertNotIn("\x00", row)
            self.assertNotIn("\x07", row)
            self.assertNotIn("\r", row)
        self.assertTrue(rows[0].startswith("PASS 100%"))
        self.assertEqual(rows[1], "你好世界测试长度超长")
        # 1 ASCII + 9 CJK (18 cols) = 19 cols + 1 ASCII space pad = 20 cols.
        self.assertEqual(rows[2], "A你好世界测试长度超 ")
        self.assertTrue(rows[3].startswith("dropctrlstill-row"))
        self.assertEqual(rows[4], " " * 20)

        # Extra lines beyond rows=5 are dropped cleanly.
        truncated = rayneo_hud.format_grid(["1", "2", "3", "4", "5", "6", "7"]).split("\n")
        self.assertEqual(len(truncated), 5)
        self.assertTrue(truncated[4].startswith("5"))

    def test_format_grid_preserves_combining_marks_and_variation_selectors(self):
        rows = rayneo_hud.format_grid([
            "cafe\u0301 \u2600\ufe0f \u0915\u093e",
            "\u0301leading-mark",
            "a\u200bb\u202ec\x00d",
            "1234567890123456789e\u0301Z",
        ]).split("\n")
        for row in rows:
            self.assertEqual(rayneo_hud.display_width(row), 20, repr(row))
        self.assertTrue(rows[0].startswith("cafe\u0301 \u2600\ufe0f \u0915\u093e"))
        self.assertTrue(rows[1].startswith("leading-mark"))
        self.assertNotIn("\u0301", rows[1])
        self.assertTrue(rows[2].startswith("abcd"))
        self.assertEqual(rows[3], "1234567890123456789e\u0301")

    def test_parse_supervisor_status_and_render_agent_board(self):
        self.assertEqual(rayneo_hud.parse_supervisor_status("No supervised agent sessions.\n"), [])
        sample = (
            "codex     pid=2001    idle    generation=1 cwd=/workspace/api-server\n"
            "claude    pid=1002    working generation=4 cwd=/workspace/OpenRayneo\n"
            "agy       pid=3003    working generation=2 cwd=/workspace/my long project name\n"
            "gemini    pid=4004    idle    generation=9 cwd=/workspace/fourth-repo\n"
        )
        parsed = rayneo_hud.parse_supervisor_status(sample)
        self.assertEqual(len(parsed), 4)
        self.assertEqual(parsed[1].agent, "claude")
        self.assertEqual(parsed[1].pid, 1002)
        self.assertEqual(parsed[1].state, "working")
        self.assertEqual(parsed[1].generation, 4)
        self.assertEqual(parsed[1].project, "OpenRayneo")
        self.assertEqual(parsed[2].project, "my long project name")

        board = rayneo_hud.render_agent_board(
            parsed, 84, now=datetime(2026, 5, 1, 14, 32)
        )
        rows = board.split("\n")
        self.assertEqual(len(rows), 5)
        for row in rows:
            self.assertEqual(rayneo_hud.display_width(row), 20, repr(row))
        self.assertEqual(rows[0], "AGENTS       BAT 84%")
        # Working sessions sorted ahead of idle, capped to 3 rows.
        self.assertTrue(rows[1].startswith("* OpenRayneo"))
        self.assertIn("claude", rows[1])
        self.assertTrue(rows[2].startswith("* my long project na"))
        self.assertTrue(rows[3].startswith("\u00b7 api-server"))
        self.assertIn("codex", rows[3])
        self.assertEqual(rows[4], "14:32    [Crown=off]")

        empty_board = rayneo_hud.render_agent_board([], None, now=datetime(2026, 5, 1, 9, 5)).split("\n")
        self.assertEqual(empty_board[0], "AGENTS       BAT --%")
        self.assertTrue(empty_board[1].startswith("(no active agents)"))
        self.assertEqual(empty_board[4], "09:05    [Crown=off]")

    def test_extract_battery_variants(self):
        self.assertEqual(rayneo_hud.extract_battery({"generalStatus": {"battery": 73}}), 73)
        self.assertEqual(rayneo_hud.extract_battery({"reply": {"generalStatus": {"battery": 100}}}), 100)
        self.assertEqual(rayneo_hud.extract_battery({"battery": 42}), 42)
        self.assertIsNone(rayneo_hud.extract_battery({"generalStatus": {"battery": True}}))
        self.assertIsNone(rayneo_hud.extract_battery({"generalStatus": {"battery": 150}}))
        self.assertIsNone(rayneo_hud.extract_battery({}))


class SecurityAndClientTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockBridge] = []

    def tearDown(self):
        for s in self.servers:
            s.close()

    def bridge(self, routes):
        server = MockBridge(routes)
        self.servers.append(server)
        return server

    def test_loopback_validation_token_resolution_and_no_redirect_no_proxy(self):
        self.assertEqual(rayneo_hud.validate_loopback_url("http://127.0.0.1:8765/"), "http://127.0.0.1:8765")
        self.assertEqual(rayneo_hud.validate_loopback_url("http://localhost:8765"), "http://localhost:8765")
        for bad in (
            "https://127.0.0.1:8765", "http://example.com:8765", "http://10.0.0.5:8765",
            "http://u:p@127.0.0.1:8765", "http://127.0.0.1:8765?q=1",
            "http://127.0.0.1:8765#frag", "http://127.0.0.1:8765/path", "http://127.0.0.1:0",
        ):
            with self.assertRaises(ValueError):
                rayneo_hud.validate_loopback_url(bad)

        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "openrayneo"
            cfg.mkdir()
            (cfg / "token").write_text("file-secret\n", encoding="utf-8")
            self.assertEqual(rayneo_hud.read_token(None, {"XDG_CONFIG_HOME": tmp}), "file-secret")
            self.assertEqual(
                rayneo_hud.read_token(None, {"XDG_CONFIG_HOME": tmp, "OPENRAYNEO_TOKEN": "env-secret"}),
                "env-secret",
            )
            self.assertEqual(rayneo_hud.read_token("cli-secret", {"OPENRAYNEO_TOKEN": "env-secret"}), "cli-secret")

        server = self.bridge({
            ("GET", "/v1/captions"): (302, {"error": "redirect"}, 0, {"Location": "http://example.com/steal"}),
        })
        client = rayneo_hud.HudClient(server.url, token="tok")
        with mock.patch.dict("os.environ", {"http_proxy": "http://127.0.0.1:1", "HTTP_PROXY": "http://127.0.0.1:1"}):
            with self.assertRaises(rayneo_hud.BridgeHTTPError) as ctx:
                client.captions_status()
        self.assertEqual(ctx.exception.status, 302)
        self.assertEqual(server.requests[0]["headers"].get("Authorization"), "Bearer tok")


class PipeModeTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockBridge] = []

    def tearDown(self):
        for s in self.servers:
            s.close()

    def bridge(self, routes):
        server = MockBridge(routes)
        self.servers.append(server)
        return server

    def test_pipe_mode_rolls_window_throttles_dedups_and_sends_sid_scoped_stop_on_eof(self):
        sid = "a" * 32
        server = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": True, "sid": sid, "phase": "active"}, 0),
        })
        client = rayneo_hud.HudClient(server.url, token="tok")
        lines = "".join(f"step {i}\n" for i in range(1, 25))
        rc = rayneo_hud.run_pipe_mode(client, io.StringIO(lines), title="BUILD", fps=10.0)
        self.assertEqual(rc, 0)

        starts = server.posts("/v1/captions/start")
        texts = server.posts("/v1/captions/text")
        stops = server.posts("/v1/captions/stop")
        self.assertEqual(len(starts), 1)
        self.assertRegex(str(starts[0]["json"].get("sid", "")), r"^[0-9a-f]{32}$")
        self.assertGreaterEqual(len(texts), 1)
        self.assertLessEqual(len(texts), 2, "burst should be coalesced under <= 3 Hz throttle")
        final_rows = texts[-1]["json"]["text"].split("\n")
        self.assertEqual(len(final_rows), 5)
        self.assertTrue(final_rows[0].startswith("BUILD"))
        self.assertTrue(final_rows[1].startswith("step 21"))
        self.assertTrue(final_rows[4].startswith("step 24"))
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["json"], {"sid": sid})

    def test_pipe_mode_exits_cleanly_on_crown_dismiss_status_and_409(self):
        sid1 = "b" * 32
        server1 = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid1, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid1, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid1, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": False, "sid": None, "phase": "idle"}, 0),
        })
        pipe = SlowPipe()
        client1 = rayneo_hud.HudClient(server1.url, token="tok")
        rc1 = rayneo_hud.run_pipe_mode(client1, pipe, status_poll_s=0.05)  # type: ignore[arg-type]
        pipe.close()
        self.assertEqual(rc1, 0)
        self.assertEqual(server1.posts("/v1/captions/stop")[0]["json"], {"sid": sid1})

        # Also exit cleanly when POST /v1/captions/text returns 409.
        sid2 = "c" * 32
        server2 = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid2, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (409, {"error": "dismissed"}, 0),
            ("POST", "/v1/captions/stop"): (409, {"error": "changed"}, 0),
            ("GET", "/v1/captions"): (200, {"active": True, "sid": sid2, "phase": "active"}, 0),
        })
        client2 = rayneo_hud.HudClient(server2.url, token="tok")
        rc2 = rayneo_hud.run_pipe_mode(client2, io.StringIO("line 1\n"))
        self.assertEqual(rc2, 0)
        self.assertEqual(server2.posts("/v1/captions/stop")[0]["json"], {"sid": sid2})

    def test_lost_start_response_still_sends_client_generated_sid_stop(self):
        captured: dict[str, list] = {"starts": [], "stops": []}

        class DropStartHandler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else {}
                if self.path == "/v1/captions/start":
                    captured["starts"].append(body)
                    # Simulate dropped HTTP response after glasses accepted start.
                    self.connection.close()
                    return
                if self.path == "/v1/captions/stop":
                    captured["stops"].append(body)
                    data = json.dumps({"sent": "stop", "sid": body.get("sid")}).encode()
                    self.send_response(202)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                self.send_response(404)
                self.end_headers()

            def log_message(self, *args):
                pass

        srv = ThreadingHTTPServer(("127.0.0.1", 0), DropStartHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            client = rayneo_hud.HudClient(f"http://127.0.0.1:{srv.server_address[1]}", token="tok")
            with self.assertRaises(rayneo_hud.BRIDGE_ERRORS):
                rayneo_hud.run_pipe_mode(client, io.StringIO("hello\n"))
            with self.assertRaises(rayneo_hud.BRIDGE_ERRORS):
                rayneo_hud.run_watch_agents(client, max_ticks=1)
        finally:
            srv.shutdown()
            srv.server_close()

        self.assertEqual(len(captured["starts"]), 2)
        self.assertEqual(len(captured["stops"]), 2)
        for start_body, stop_body in zip(captured["starts"], captured["stops"]):
            sid = start_body.get("sid", "")
            self.assertTrue(re.fullmatch(r"[0-9a-f]{32}", sid), repr(sid))
            self.assertEqual(stop_body, {"sid": sid})

    def test_pipe_mode_eof_honors_3hz_throttle_and_bounded_buffer_exits_promptly(self):
        sid = "1" * 32
        server = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": True, "sid": sid, "phase": "active"}, 0),
        })
        client = rayneo_hud.HudClient(server.url, token="tok")
        pipe = SlowPipe()
        result: dict[str, int] = {}

        def _run() -> None:
            result["rc"] = rayneo_hud.run_pipe_mode(client, pipe, fps=3.0, status_poll_s=0.1)  # type: ignore[arg-type]

        t = threading.Thread(target=_run, daemon=True)
        t.start()
        pipe.push("first\n")
        self.assertIsNotNone(server.wait_for_post("/v1/captions/text", timeout=3.0))
        pipe.push("second\n")
        pipe.close()
        t.join(3.0)
        self.assertEqual(result.get("rc"), 0)
        texts = server.posts("/v1/captions/text")
        self.assertEqual(len(texts), 2)
        self.assertIn("second", texts[1]["json"]["text"])
        self.assertGreaterEqual(texts[1]["time"] - texts[0]["time"], 0.30, "EOF bypassed <= 3 Hz throttle")

        # Sustained high-rate stream uses bounded O(1) buffer and exits promptly on stop/dismiss.
        stop_ev = threading.Event()
        produced = {"n": 0}

        def _flood():
            while not stop_ev.is_set() and produced["n"] < 200_000:
                produced["n"] += 1
                yield f"flood line {produced['n']}\n"

        server2 = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": False, "sid": None, "phase": "idle"}, 0),
        })
        started_at = time.monotonic()
        rc = rayneo_hud.run_pipe_mode(
            rayneo_hud.HudClient(server2.url, token="tok"), _flood(),  # type: ignore[arg-type]
            fps=3.0, status_poll_s=0.05, stop_event=stop_ev,
        )
        stop_ev.set()
        self.assertEqual(rc, 0)
        self.assertLess(time.monotonic() - started_at, 1.5, "high-rate stream delayed dismiss exit")
        self.assertEqual(server2.posts("/v1/captions/stop")[-1]["json"], {"sid": sid})


class WatchAgentsTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockBridge] = []
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        iso = {
            "HOME": str(root / "home"),
            "XDG_RUNTIME_DIR": str(root / "runtime"),
            "XDG_CONFIG_HOME": str(root / "config"),
        }
        for directory in iso.values():
            Path(directory).mkdir(parents=True, exist_ok=True)
        patcher = mock.patch.dict(os.environ, iso, clear=False)
        patcher.start()
        self.addCleanup(patcher.stop)
        for key in ("OPENRAYNEO_REMOTE_STATE", "OPENRAYNEO_HOOKS_STATE"):
            os.environ.pop(key, None)

    def tearDown(self):
        for s in self.servers:
            s.close()

    def bridge(self, routes):
        server = MockBridge(routes)
        self.servers.append(server)
        return server

    def test_watch_agents_caches_battery_dedups_unchanged_frames_and_stops_with_sid(self):
        sid = "d" * 32
        server = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": True, "sid": sid, "phase": "active"}, 0),
            ("GET", "/v1/glasses/status"): (200, {"generalStatus": {"battery": 88}}, 0),
        })
        clock = FakeClock(100.0)
        outputs = [
            "claude    pid=111     working generation=1 cwd=/work/OpenRayneo\n",
            "claude    pid=111     working generation=1 cwd=/work/OpenRayneo\n",
            "claude    pid=111     idle    generation=2 cwd=/work/OpenRayneo\n",
            "No supervised agent sessions.\n",
        ]
        call_idx = {"n": 0}

        def fake_supervisor(_cmd: list[str]) -> str:
            idx = call_idx["n"]
            call_idx["n"] += 1
            if idx == 2:
                clock.advance(35.0)  # expire 30 s battery TTL before tick 4
            else:
                clock.advance(2.0)
            return outputs[min(idx, len(outputs) - 1)]

        client = rayneo_hud.HudClient(server.url, token="tok")
        rc = rayneo_hud.run_watch_agents(
            client,
            interval_s=0.01,
            battery_ttl_s=30.0,
            supervisor_runner=fake_supervisor,
            monotonic=clock,
            now_fn=lambda: datetime(2026, 5, 1, 15, 0),
            max_ticks=4,
        )
        self.assertEqual(rc, 0)

        # Tick 1 sent, tick 2 identical (deduped!), tick 3 changed (idle), tick 4 changed (empty).
        texts = server.posts("/v1/captions/text")
        self.assertEqual(len(texts), 3)
        self.assertIn("BAT 88%", texts[0]["json"]["text"])
        self.assertIn("* OpenRayneo", texts[0]["json"]["text"])
        self.assertIn("\u00b7 OpenRayneo", texts[1]["json"]["text"])
        self.assertIn("(no active agents)", texts[2]["json"]["text"])

        # Battery queried on tick 1 and after 35 s jump on tick 4 (not ticks 2 & 3).
        status_gets = [r for r in server.requests if r["method"] == "GET" and r["path"] == "/v1/glasses/status"]
        self.assertEqual(len(status_gets), 2)
        stops = server.posts("/v1/captions/stop")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["json"], {"sid": sid})

    def test_watch_agents_detects_crown_dismiss_and_missing_supervisor(self):
        sid = "e" * 32
        server = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": False, "sid": None, "phase": "idle"}, 0),
            ("GET", "/v1/glasses/status"): (503, {"error": "offline"}, 0),
        })
        client = rayneo_hud.HudClient(server.url, token="tok")
        rc = rayneo_hud.run_watch_agents(
            client,
            interval_s=0.01,
            supervisor_runner=lambda _cmd: None,
            now_fn=lambda: datetime(2026, 5, 1, 16, 45),
            max_ticks=5,
        )
        self.assertEqual(rc, 0)
        texts = server.posts("/v1/captions/text")
        self.assertEqual(len(texts), 1, "must exit on tick 2 when GET /v1/captions reports inactive")
        self.assertIn("supervisor n/a", texts[0]["json"]["text"])
        self.assertIn("BAT --%", texts[0]["json"]["text"])
        self.assertEqual(server.posts("/v1/captions/stop")[0]["json"], {"sid": sid})

    def test_cli_subprocess_pipe_and_sigterm_watch_agents_send_sid_scoped_stop(self):
        sid = "f" * 32
        server = self.bridge({
            ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
            ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
            ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
            ("GET", "/v1/captions"): (200, {"active": True, "sid": sid, "phase": "active"}, 0),
            ("GET", "/v1/glasses/status"): (200, {"generalStatus": {"battery": 91}}, 0),
        })
        env = {**os.environ, "OPENRAYNEO_TOKEN": "sub-tok"}

        # --help smoke test
        help_proc = subprocess.run([sys.executable, HUD_SCRIPT, "--help"], capture_output=True, text=True, timeout=10)
        self.assertEqual(help_proc.returncode, 0, help_proc.stderr)
        self.assertIn("--watch-agents", help_proc.stdout)

        # Subprocess Mode 1 pipe
        pipe_proc = subprocess.run(
            [sys.executable, HUD_SCRIPT, "--base-url", server.url, "--title", "TEST"],
            input="alpha\nbeta\n",
            capture_output=True,
            text=True,
            env=env,
            timeout=10,
        )
        self.assertEqual(pipe_proc.returncode, 0, pipe_proc.stderr)
        self.assertEqual(server.posts("/v1/captions/stop")[-1]["json"], {"sid": sid})

        # Subprocess Mode 2 --watch-agents + SIGTERM clean shutdown with SID-scoped stop.
        server.requests.clear()
        sup_cmd = (
            f"{sys.executable} -c "
            "\"print('claude    pid=99      working generation=1 cwd=/tmp/demo-app')\""
        )
        proc = subprocess.Popen(
            [
                sys.executable, HUD_SCRIPT,
                "--base-url", server.url,
                "--watch-agents",
                "--interval", "0.5",
                "--supervisor-cmd", sup_cmd,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        try:
            posted = server.wait_for_post("/v1/captions/text", timeout=5.0)
            self.assertIsNotNone(posted, "watch-agents never sent initial board")
            self.assertIn("demo-app", posted["json"]["text"])
            proc.send_signal(signal.SIGTERM)
            _, stderr = proc.communicate(timeout=5.0)
            self.assertEqual(proc.returncode, 0, stderr)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5.0)
        stops = server.posts("/v1/captions/stop")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["json"], {"sid": sid})


if __name__ == "__main__":
    unittest.main()
