"""Hermetic tests for hybrid 20x5 HUD board (hud_board.py + rayneo_hud.py --watch-agents)."""

from __future__ import annotations

from datetime import datetime
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for _path in (str(GLUE_DIR), str(TESTS_DIR)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

import hud_board  # noqa: E402
import rayneo_hud  # noqa: E402
import remote_state  # noqa: E402
from test_desktop_glue import MockBridge, NOTIFY_SCRIPT, health, notify_routes  # noqa: E402

HUD_SCRIPT = str(GLUE_DIR / "rayneo_hud.py")
CLOCK_DT = datetime(2026, 5, 1, 14, 32)


def _isolated_env(base_dir: str, *, primary_url: str, token: str = "hud-tok", **extra: str) -> dict[str, str]:
    """Minimal isolated env with private XDG/HOME, MockBridge URL/token, and stripped overrides."""
    root = Path(base_dir)
    home, runtime, config = root / "home", root / "runtime", root / "config"
    for directory in (home, runtime, config):
        directory.mkdir(parents=True, exist_ok=True)
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "XDG_RUNTIME_DIR": str(runtime),
        "XDG_CONFIG_HOME": str(config),
        "OPENRAYNEO_PRIMARY_URL": primary_url,
        "OPENRAYNEO_TOKEN": token,
    }
    env.update(extra)
    return env


def _hud_routes(sid: str = "a" * 32, *, battery: int = 84) -> dict:
    routes = notify_routes(health(data_ready=True))
    routes.update({
        ("POST", "/v1/captions/start"): (200, {"sid": sid, "accepted": True}, 0),
        ("POST", "/v1/captions/text"): (202, {"sid": sid, "sent": "text"}, 0),
        ("POST", "/v1/captions/stop"): (202, {"sid": sid, "sent": "stop"}, 0),
        ("GET", "/v1/captions"): (200, {"active": True, "sid": sid, "phase": "active"}, 0),
        ("GET", "/v1/glasses/status"): (200, {"generalStatus": {"battery": battery}}, 0),
    })
    return routes


def _assert_grid_20x5(tc: unittest.TestCase, frame: str) -> list[str]:
    rows = frame.split("\n")
    tc.assertEqual(len(rows), 5, repr(frame))
    for row in rows:
        tc.assertEqual(hud_board.display_width(row), 20, repr(row))
        tc.assertNotIn("\x1b", row)
        tc.assertNotIn("\r", row)
        tc.assertNotIn("\x00", row)
    return rows


def _live_remote(**overrides) -> remote_state.RemoteState:
    ident = remote_state.process_identity(os.getpid())
    boot_id, start_ticks = ident if ident is not None else ("boot-test", 1)
    defaults = dict(
        pid=os.getpid(), conversation_id="cid-live", cwd="/work/OpenRayneo",
        mode="accept-edits", state="thinking", active_tool="", subagents=(),
        updated_at=time.time(), owner_token="owner-1", boot_id=boot_id, start_ticks=start_ticks,
    )
    defaults.update(overrides)
    return remote_state.RemoteState(**defaults)


class HybridBoardContractTests(unittest.TestCase):
    def test_legacy_parity_and_reexports(self):
        for symbol in hud_board.__all__:
            self.assertIs(getattr(rayneo_hud, symbol), getattr(hud_board, symbol), symbol)

        na_rows = _assert_grid_20x5(self, hud_board.render_agent_board(None, None, now=CLOCK_DT))
        self.assertEqual(na_rows[0], "AGENTS       BAT --%")
        self.assertEqual(na_rows[1], "supervisor n/a      ")
        self.assertEqual(na_rows[2], " " * 20)
        self.assertEqual(na_rows[3], " " * 20)
        self.assertEqual(na_rows[4], "14:32    [Crown=off]")

        empty_rows = _assert_grid_20x5(self, hud_board.render_agent_board([], 72, now=CLOCK_DT))
        self.assertEqual(empty_rows[0], "AGENTS       BAT 72%")
        self.assertEqual(empty_rows[1], "(no active agents)  ")

        sessions = [
            hud_board.AgentSession("codex", 2001, "idle", 1, "/work/api-server"),
            hud_board.AgentSession("claude", 1002, "working", 4, "/work/OpenRayneo"),
            hud_board.AgentSession("agy", 3003, "working", 2, "/work/my long project name"),
            hud_board.AgentSession("gemini", 4004, "idle", 9, "/work/fourth-repo"),
        ]
        legacy = _assert_grid_20x5(self, hud_board.render_agent_board(sessions, 84, now=CLOCK_DT))
        self.assertEqual(legacy[0], "AGENTS       BAT 84%")
        self.assertEqual(legacy[1], "* OpenRayneo  claude")
        self.assertEqual(legacy[2], "* my long project na")
        self.assertEqual(legacy[3], "\u00b7 api-server   codex")
        self.assertEqual(legacy[4], "14:32    [Crown=off]")

    def test_overflow_priority_voice_reserved_dedup_and_cjk_ansi(self):
        voice_busy = _live_remote(
            cwd="/work/VoiceProj", state="tool", active_tool="run_command: cargo test",
        )
        supervisors = [
            hud_board.AgentSession("codex", 10, "idle", 1, "/work/idle-app"),
            hud_board.AgentSession("agy", 11, "working", 2, "/work/OpenRayneo"),
            hud_board.AgentSession("claude", 12, "working", 3, "/work/api-core"),
        ]
        dup_hook = remote_state.DesktopHookEntry("Antigravity", "OpenRayneo", "done", "dup", 2000.0)
        distinct_hook = remote_state.DesktopHookEntry("codex", "fresh-repo", "done", "ok", 2010.0)

        # 3 supervisors + 2 hooks + live voice -> Row 1 MUST stay live voice (compressed tool);
        # Rows 2..3 take the 2 working supervisors.
        rows = _assert_grid_20x5(
            self,
            hud_board.render_agent_board(
                supervisors, 90, remote_state=voice_busy,
                desktop_hooks=[dup_hook, distinct_hook], now=CLOCK_DT,
            ),
        )
        self.assertTrue(rows[1].startswith("> VoiceProj"), repr(rows[1]))
        self.assertIn("[run]", rows[1])
        self.assertEqual(rows[2], "* OpenRayneo     agy")
        self.assertEqual(rows[3], "* api-core    claude")

        # 1 supervisor ("agy" @ OpenRayneo) + duplicate Antigravity hook + distinct newer hook ->
        # duplicate hook skipped; distinct hook fills the remaining slot; Row 1 stays voice.
        voice_idle = _live_remote(cwd="/work/VoiceProj", state="idle")
        rows_open = _assert_grid_20x5(
            self,
            hud_board.render_agent_board(
                [supervisors[1]], 90, remote_state=voice_idle,
                desktop_hooks=[dup_hook, distinct_hook], now=CLOCK_DT,
            ),
        )
        self.assertEqual(rows_open[1], "\u00b7 VoiceProj    voice")
        self.assertEqual(rows_open[2], "* OpenRayneo     agy")
        self.assertEqual(rows_open[3], "\u00b7 fresh-repo   codex")

        # Priority 3 bonus voice detail slot when < 2 desktop rows exist (0 or 1 desktop row).
        voice_sub = _live_remote(
            cwd="/work/VoiceStageProj", state="tool",
            active_tool="run_command: cargo test", subagents=(),
        )
        desk_hook = remote_state.DesktopHookEntry("agy", "DeskStageProj", "done", "ok", 2050.0)
        bonus_rows = _assert_grid_20x5(
            self,
            hud_board.render_agent_board([], 84, remote_state=voice_sub, desktop_hooks=[desk_hook], now=CLOCK_DT),
        )
        self.assertTrue(bonus_rows[1].startswith("> VoiceStagePr"))
        self.assertTrue(bonus_rows[1].endswith("voice"))
        self.assertIn("cargo test", bonus_rows[2])
        self.assertEqual(bonus_rows[3], "\u00b7 DeskStageProj  agy")

        # Subagent-only detail row on free slot + error/attention hook markers.
        only_sub = _live_remote(cwd="/work/app", state="tool", active_tool="", subagents=("verifier",))
        err_hook = remote_state.DesktopHookEntry("agy", "broken", "error", "boom", 2060.0)
        sub_rows = _assert_grid_20x5(
            self,
            hud_board.render_agent_board([], 80, remote_state=only_sub, desktop_hooks=[err_hook], now=CLOCK_DT),
        )
        self.assertEqual(sub_rows[1], "> app          voice")
        self.assertTrue(sub_rows[2].startswith("  [sub] verifier"))
        self.assertEqual(sub_rows[3], "! broken         agy")

        # CJK + ANSI + combining marks across voice, tool, supervisor, and hook rows.
        cjk_voice = _live_remote(
            cwd="/work/\x1b[32m语音测试项目超长\x1b[0m", state="tool",
            active_tool="edit_file: \x1b[31m文件cafe\u0301测试\x1b[0m",
        )
        cjk_hook = remote_state.DesktopHookEntry("claude", "\x1b[33m中文项目很长名字\x1b[0m", "attention", "", 2070.0)
        cjk_rows = _assert_grid_20x5(
            self,
            hud_board.render_agent_board([], 66, remote_state=cjk_voice, desktop_hooks=[cjk_hook], now=CLOCK_DT),
        )
        self.assertTrue(cjk_rows[1].startswith("> 语音测试"))
        self.assertTrue(cjk_rows[1].endswith("voice"))
        self.assertIn("[edit]", cjk_rows[2])
        self.assertTrue(cjk_rows[3].startswith("? 中文"))
        self.assertTrue(cjk_rows[3].endswith("claude"))

    def test_hook_expiry_boundary_on_rendered_board_and_watch_loop(self):
        t0 = 1000.0
        ttl = remote_state.DEFAULT_HOOK_TTL_S
        with tempfile.TemporaryDirectory() as tmp:
            hooks_path = Path(tmp) / "openrayneo-hooks.json"
            state_path = Path(tmp) / "openrayneo-remote.json"
            remote_state.record_desktop_hook("codex", "ttl-proj", "done", "ok", path=hooks_path, updated_at=t0)

            # Direct read_desktop_hooks + render_agent_board at exact TTL vs TTL + 0.1s.
            at_ttl = remote_state.read_desktop_hooks(hooks_path, now=t0 + ttl)
            board_at = _assert_grid_20x5(
                self, hud_board.render_agent_board([], 80, desktop_hooks=at_ttl, now=CLOCK_DT),
            )
            self.assertEqual(board_at[1], "\u00b7 ttl-proj     codex")

            past_ttl = remote_state.read_desktop_hooks(hooks_path, now=t0 + ttl + 0.1)
            board_past = _assert_grid_20x5(
                self, hud_board.render_agent_board([], 80, desktop_hooks=past_ttl, now=CLOCK_DT),
            )
            self.assertEqual(board_past[1], "(no active agents)  ")

            # Direct render_agent_board now_ts boundary check (synthetic CLOCK_DT does not falsely expire).
            raw_entry = at_ttl[0]
            self.assertIn("ttl-proj", hud_board.render_agent_board([], 80, desktop_hooks=[raw_entry], now=CLOCK_DT))
            self.assertIn(
                "ttl-proj",
                hud_board.render_agent_board([], 80, desktop_hooks=[raw_entry], now=CLOCK_DT, now_ts=t0 + ttl),
            )
            self.assertIn(
                "(no active agents)",
                hud_board.render_agent_board([], 80, desktop_hooks=[raw_entry], now=CLOCK_DT, now_ts=t0 + ttl + 0.1),
            )

            # Active run_watch_agents advancing time_fn across TTL boundary.
            bridge = MockBridge(_hud_routes())
            self.addCleanup(bridge.close)
            times = iter([t0 + ttl, t0 + ttl + 0.1])
            client = rayneo_hud.HudClient(bridge.url, token="tok")
            rc = rayneo_hud.run_watch_agents(
                client, interval_s=0.01, supervisor_runner=lambda _c: "No supervised agent sessions.\n",
                remote_state_path=state_path, hooks_state_path=hooks_path,
                now_fn=lambda: CLOCK_DT, time_fn=lambda: next(times), max_ticks=2,
            )
            self.assertEqual(rc, 0)
            texts = bridge.posts("/v1/captions/text")
            self.assertEqual(len(texts), 2)
            self.assertIn("ttl-proj", texts[0]["json"]["text"])
            self.assertIn("(no active agents)", texts[1]["json"]["text"])


class RealProducerAndLivenessTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockBridge] = []

    def tearDown(self):
        for server in self.servers:
            server.close()

    def bridge(self, routes: dict) -> MockBridge:
        server = MockBridge(routes)
        self.servers.append(server)
        return server

    def test_real_isolated_notify_hooks_dedup_into_hud_and_cli_watch_agents(self):
        sid = "b" * 32
        bridge = self.bridge(_hud_routes(sid=sid, battery=88))
        with tempfile.TemporaryDirectory() as tmp:
            env = _isolated_env(tmp, primary_url=bridge.url, token="iso-tok")
            hooks_path = remote_state.hooks_file_path(env=env)
            state_path = remote_state.state_file_path(env=env)

            # 1. Real isolated Antigravity hook (detached async persist + MockBridge delivery).
            ag_payload = {
                "hookEventName": "Stop", "terminationReason": "NO_TOOL_CALL",
                "lastUserInput": "Check HUD", "workspacePaths": ["/work/OpenRayneo"],
            }
            ag_proc = subprocess.run(
                [sys.executable, NOTIFY_SCRIPT, "--hook", "antigravity"],
                input=json.dumps(ag_payload), capture_output=True, text=True, env=env, timeout=10,
            )
            self.assertEqual((ag_proc.returncode, ag_proc.stdout), (0, "{}"), ag_proc.stderr)
            self.assertIsNotNone(bridge.wait_for_post("/v1/notifications", timeout=5.0))
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if any(e.agent == "agy" and e.project == "OpenRayneo" for e in remote_state.read_desktop_hooks(hooks_path)):
                    break
                time.sleep(0.02)

            # 2. Real isolated Claude (Stop + Notification) and Codex hooks.
            for kind, payload in (
                ("claude", {"hook_event_name": "Stop", "cwd": "/work/OpenRayneo", "last_assistant_message": "Done"}),
                ("claude", {"hook_event_name": "Notification", "cwd": "/work/beta", "message": "Approve"}),
                ("codex", {"hook_event_name": "Stop", "cwd": "/work/gamma", "last_assistant_message": "Shipped"}),
            ):
                proc = subprocess.run(
                    [sys.executable, NOTIFY_SCRIPT, "--hook", kind],
                    input=json.dumps(payload), capture_output=True, text=True, env=env, timeout=10,
                )
                self.assertEqual((proc.returncode, proc.stdout), (0, ""), proc.stderr)

            persisted = remote_state.read_desktop_hooks(hooks_path)
            self.assertEqual(
                {(e.agent, e.project) for e in persisted},
                {("agy", "OpenRayneo"), ("claude", "OpenRayneo"), ("claude", "beta"), ("codex", "gamma")},
            )

            # Supervisor has "agy" and "claude" on OpenRayneo -> both matching hooks deduped,
            # leaving slot 3 for newest distinct hook ("codex" on gamma).
            sup_text = (
                "agy       pid=101     working generation=1 cwd=/work/OpenRayneo\n"
                "claude    pid=102     idle    generation=1 cwd=/work/OpenRayneo\n"
            )
            sup_sessions = hud_board.parse_supervisor_status(sup_text)
            rows = _assert_grid_20x5(
                self, hud_board.render_agent_board(sup_sessions, 88, desktop_hooks=persisted, now=CLOCK_DT),
            )
            self.assertEqual(rows[1], "* OpenRayneo     agy")
            self.assertEqual(rows[2], "\u00b7 OpenRayneo  claude")
            self.assertEqual(rows[3], "\u00b7 gamma        codex")
            self.assertEqual(sum(1 for r in rows[1:4] if "OpenRayneo" in r and "agy" in r), 1)
            self.assertEqual(sum(1 for r in rows[1:4] if "OpenRayneo" in r and "claude" in r), 1)

            # In-process run_watch_agents (explicit paths AND injected readers) reproduces identical dedup.
            client = rayneo_hud.HudClient(bridge.url, token="iso-tok")
            rc = rayneo_hud.run_watch_agents(
                client, interval_s=0.01, supervisor_runner=lambda _c: sup_text,
                remote_state_path=state_path, hooks_state_path=hooks_path,
                now_fn=lambda: CLOCK_DT, max_ticks=1,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(bridge.posts("/v1/captions/text")[-1]["json"]["text"].split("\n"), rows)

            rc_injected = rayneo_hud.run_watch_agents(
                client, interval_s=0.01, supervisor_runner=lambda _c: sup_text,
                remote_state_reader=lambda: None, hooks_reader=lambda: persisted,
                now_fn=lambda: CLOCK_DT, max_ticks=1,
            )
            self.assertEqual(rc_injected, 0)
            self.assertEqual(bridge.posts("/v1/captions/text")[-1]["json"]["text"].split("\n"), rows)

            # Real CLI subprocess --watch-agents using default $XDG_RUNTIME_DIR, plus explicit --state-file/--hooks-file.
            empty_sup = f"{sys.executable} -c \"print('No supervised agent sessions.')\""
            custom_state = Path(tmp) / "custom-remote.json"
            custom_hooks = Path(tmp) / "custom-hooks.json"
            remote_state.record_desktop_hook("codex", "flag-hook", "done", "ok", path=custom_hooks)
            for state_target, cli_extra, expect_row1, expect_other in (
                (state_path, [], "> VoiceApp", ("gamma", "beta")),
                (
                    custom_state,
                    ["--state-file", str(custom_state), "--hooks-file", str(custom_hooks)],
                    "> VoiceApp",
                    ("flag-hook",),
                ),
            ):
                bridge.requests.clear()
                with remote_state.RemoteStateTracker(
                    state_target, cwd="/work/VoiceApp", mode="plan", state="tool",
                ) as tracker:
                    tracker.update(state="tool", active_tool="run_command: cargo test")
                    hud_proc = subprocess.Popen(
                        [
                            sys.executable, HUD_SCRIPT, "--base-url", bridge.url,
                            "--watch-agents", "--interval", "0.2", "--supervisor-cmd", empty_sup, *cli_extra,
                        ],
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
                    )
                    try:
                        posted = bridge.wait_for_post("/v1/captions/text", timeout=5.0)
                        self.assertIsNotNone(posted, "CLI --watch-agents never sent hybrid board")
                        cli_rows = _assert_grid_20x5(self, posted["json"]["text"])
                        self.assertTrue(cli_rows[1].startswith(expect_row1), repr(cli_rows[1]))
                        joined = "\n".join(cli_rows[1:4])
                        for needle in expect_other:
                            self.assertIn(needle, joined)
                        hud_proc.send_signal(signal.SIGTERM)
                        _, stderr = hud_proc.communicate(timeout=5.0)
                        self.assertEqual(hud_proc.returncode, 0, stderr)
                    finally:
                        if hud_proc.poll() is None:
                            hud_proc.kill()
                            hud_proc.wait(timeout=5.0)
                self.assertEqual(bridge.posts("/v1/captions/stop")[-1]["json"], {"sid": sid})

    def test_dead_zombie_reused_missing_identity_filtered_and_missing_supervisor_hybrid(self):
        bridge = self.bridge(_hud_routes(battery=77))
        real_boot, real_ticks = remote_state.process_identity(os.getpid())  # type: ignore[misc]
        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "openrayneo-remote.json"
            hooks_path = Path(tmp) / "openrayneo-hooks.json"
            remote_state.record_desktop_hook("codex", "solo-desk", "done", "ok", path=hooks_path)

            # Spawn a real short-lived child and wait until it enters unreaped Linux zombie ('Z').
            child = subprocess.Popen([sys.executable, "-c", "pass"])
            zombie_pid = child.pid
            zombie_ticks = None
            try:
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    raw = Path(f"/proc/{zombie_pid}/stat").read_text(encoding="utf-8")
                    fields = raw[raw.rfind(")") + 1 :].split()
                    if fields[0] == "Z":
                        zombie_ticks = int(fields[19])
                        break
                    time.sleep(0.01)
                self.assertIsNotNone(zombie_ticks, "child did not reach zombie state")

                invalid_states = (
                    remote_state.RemoteState(pid=zombie_pid, cwd="/work/ZProj", state="tool",
                                             owner_token="z", boot_id=real_boot, start_ticks=zombie_ticks),
                    remote_state.RemoteState(pid=os.getpid(), cwd="/work/BadBoot", state="thinking",
                                             owner_token="b", boot_id="wrong-boot-id", start_ticks=real_ticks),
                    remote_state.RemoteState(pid=os.getpid(), cwd="/work/BadTicks", state="thinking",
                                             owner_token="t", boot_id=real_boot, start_ticks=real_ticks + 777),
                    remote_state.RemoteState(pid=os.getpid(), cwd="/work/NoId", state="thinking",
                                             owner_token="n", boot_id="", start_ticks=None),
                )
                client = rayneo_hud.HudClient(bridge.url, token="tok")

                # Missing supervisor + live voice tracker + desktop hook -> renders BOTH (no "supervisor n/a").
                with remote_state.RemoteStateTracker(state_path, cwd="/work/LiveVoice", state="thinking"):
                    rc = rayneo_hud.run_watch_agents(
                        client, interval_s=0.01, supervisor_runner=lambda _c: None,
                        remote_state_path=state_path, hooks_state_path=hooks_path, now_fn=lambda: CLOCK_DT, max_ticks=1,
                    )
                    self.assertEqual(rc, 0)
                    live_rows = _assert_grid_20x5(self, bridge.posts("/v1/captions/text")[-1]["json"]["text"])
                    self.assertEqual(live_rows[1], "> LiveVoice    voice")
                    self.assertEqual(live_rows[2], "\u00b7 solo-desk    codex")
                    self.assertNotIn("supervisor n/a", "\n".join(live_rows))

                # Each invalid state file is ignored; missing supervisor still renders desktop hook cleanly.
                for bad in invalid_states:
                    remote_state.write_remote_state(bad, state_path)
                    bridge.requests.clear()
                    rc = rayneo_hud.run_watch_agents(
                        client, interval_s=0.01, supervisor_runner=lambda _c: None,
                        remote_state_path=state_path, hooks_state_path=hooks_path, now_fn=lambda: CLOCK_DT, max_ticks=1,
                    )
                    self.assertEqual(rc, 0)
                    rows = _assert_grid_20x5(self, bridge.posts("/v1/captions/text")[-1]["json"]["text"])
                    self.assertEqual(rows[1], "\u00b7 solo-desk    codex")
                    self.assertNotIn(bad.project, "\n".join(rows))
                    self.assertNotIn("supervisor n/a", "\n".join(rows))
            finally:
                child.wait(timeout=5)

            # Reaped dead PID + no hooks + missing supervisor -> falls back to legacy "supervisor n/a".
            remote_state.write_remote_state(
                remote_state.RemoteState(pid=zombie_pid, cwd="/work/DeadProj", state="tool",
                                         owner_token="d", boot_id=real_boot, start_ticks=zombie_ticks),
                state_path,
            )
            bridge.requests.clear()
            rc = rayneo_hud.run_watch_agents(
                rayneo_hud.HudClient(bridge.url, token="tok"), interval_s=0.01, supervisor_runner=lambda _c: None,
                remote_state_path=state_path, hooks_state_path=Path(tmp) / "empty-hooks.json",
                now_fn=lambda: CLOCK_DT, max_ticks=1,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(_assert_grid_20x5(self, bridge.posts("/v1/captions/text")[-1]["json"]["text"])[1], "supervisor n/a      ")


if __name__ == "__main__":
    unittest.main()
