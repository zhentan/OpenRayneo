"""Hermetic tests for Slice C: voice remote integration, AppendStreamSender, atomic state, lifetimes, systemd."""

from __future__ import annotations

import contextlib, io, json, os, re, stat, subprocess, sys, tempfile, threading, time, unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
LINUX_DIR = GLUE_DIR.parent.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from test_desktop_glue import MockBridge, event, native  # noqa: E402
from test_voice_agent_ux import StreamVoiceClient  # noqa: E402
import agy_session as agy  # noqa: E402
import rayneo_dictate  # noqa: E402
import rayneo_voice_agent as va  # noqa: E402
import remote_state as rs  # noqa: E402
import voice_remote_helpers as vrh  # noqa: E402

_STRIP_ENV = (
    "OPENRAYNEO_REMOTE_STATE", "OPENRAYNEO_HOOKS_STATE", "OPENRAYNEO_AGY_CWD",
    "OPENRAYNEO_AGY_MODE", "OPENRAYNEO_AGY_MODEL", "OPENRAYNEO_AGY_CMD",
    "OPENRAYNEO_FALLBACK_URL", "OPENRAYNEO_FALLBACK_TOKEN", "OPENRAYNEO_PRIMARY_URL", "OPENRAYNEO_UI_TOKEN",
)
_PCM = b"\x10\x00" * 1600
_STUB_SCRIPT = r"""
import json, os, sys, time
from pathlib import Path
plan = json.loads(Path(os.environ["AGY_STUB_PLAN"]).read_text(encoding="utf-8"))
log_path = Path(os.environ["AGY_STUB_LOG"])
def rec(obj):
    with log_path.open("a", encoding="utf-8") as fh: fh.write(json.dumps(obj) + "\n")
rec({"kind": "spawn", "pid": os.getpid(), "argv": sys.argv[1:], "cwd": os.getcwd(), "voice_env": os.environ.get("OPENRAYNEO_VOICE_AGENT", "")})
idx = 0
for raw in sys.stdin:
    if not raw.strip(): continue
    rec({"kind": "turn", "pid": os.getpid(), "turn": idx, "content": json.loads(raw).get("message", {}).get("content", "")})
    spec = plan["turns"][min(idx, len(plan["turns"]) - 1)]; idx += 1
    for ev in spec.get("events", []):
        if gate := ev.get("_wait_file"):
            if sig := ev.get("_signal_file"): Path(sig).write_text(str(os.getpid()), encoding="utf-8")
            end = time.monotonic() + float(ev.get("_timeout_s", 10.0))
            while time.monotonic() < end and not Path(gate).exists(): time.sleep(0.01)
        else:
            sys.stdout.write(json.dumps(ev) + "\n"); sys.stdout.flush()
    if spec.get("exit_code") is not None: sys.exit(int(spec["exit_code"]))
"""

def _ev_init(cid: str) -> dict: return {"event": "init", "init": {"conversation_id": cid}}
def _ev_delta(idx: int, text: str) -> dict: return {"event": "step_update", "step_update": {"step_index": idx, "step_type": "agent_response", "text_delta": text}}
def _ev_tool(idx: int, name: str = "read_file", status: str = "running", **extra) -> dict:
    return {"event": "step_update", "step_update": {"step_index": idx, "step_type": "tool_call", "tool_name": name, "status": status, **extra}}
def _ev_res(response: str, **extra) -> dict: return {"event": "result", "result": {"status": "SUCCESS", "response": response, **extra}}
def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()] if path.exists() else []

def _wait_for(pred, timeout: float = 4.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred(): return True
        time.sleep(0.015)
    return False

def _wait_dead(pid: int, timeout: float = 2.5) -> bool:
    def _dead():
        try: os.kill(pid, 0); return False
        except ProcessLookupError: return True
    return _wait_for(_dead, timeout)

def _isolated_env(tmp: Path, extra: dict[str, str] | None = None) -> dict[str, str]:
    home, xdg_rt, xdg_cfg = tmp / "home", tmp / "rt", tmp / "cfg"
    for d in (home, xdg_rt, xdg_cfg): d.mkdir(exist_ok=True)
    env = {k: v for k, v in os.environ.items() if k not in _STRIP_ENV}
    env.update({"HOME": str(home), "XDG_RUNTIME_DIR": str(xdg_rt), "XDG_CONFIG_HOME": str(xdg_cfg), "OPENRAYNEO_TOKEN": "tok-test"})
    if extra: env.update(extra)
    return env

def _make_stub(tmp: Path, plan: dict, name: str = "stub") -> tuple[str, Path, Path]:
    stub, plan_p, log_p = tmp / f"{name}.py", tmp / f"{name}_plan.json", tmp / f"{name}_log.jsonl"
    stub.write_text(_STUB_SCRIPT, encoding="utf-8")
    plan_p.write_text(json.dumps(plan), encoding="utf-8")
    return f"{sys.executable} {stub}", plan_p, log_p

def _make_session(tmp: Path, plan: dict, name: str, *, cwd: Path | None = None, **kw) -> tuple[agy.AgySession, Path, Path]:
    cmd, plan_p, log_p = _make_stub(tmp, plan, name)
    real_popen = subprocess.Popen
    def _popen(argv, **pkw):
        pkw["env"] = {**(pkw.get("env") or os.environ), "AGY_STUB_PLAN": str(plan_p), "AGY_STUB_LOG": str(log_p)}
        return real_popen(argv, **pkw)
    return agy.AgySession(agy_cmd=cmd, cwd=cwd or tmp, timeout_s=kw.pop("timeout_s", 5.0), popen=_popen, **kw), plan_p, log_p

def _make_voice_bridge(wake_id: str = "w1") -> MockBridge:
    return MockBridge({
        ("GET", "/v1/assistant/native"): (200, native(1, []), 0),
        ("POST", "/v1/assistant/native/start"): (200, native(2, [], active=True, capturing=True, wake_id=wake_id), 0),
        ("POST", "/v1/assistant/native/stop"): (200, native(2, [], active=True, wake_id=wake_id), 0),
        ("POST", "/v1/assistant/native/asr"): (202, {"sent": "asr", "wakeID": wake_id}, 0),
        ("POST", "/v1/assistant/native/reply"): (202, {"sent": "reply", "wakeID": wake_id}, 0),
        ("POST", "/v1/assistant/native/exit"): (200, {"sent": "exit", "wakeID": wake_id}, 0),
    })


class VoiceRemoteHelpersAndSystemdTests(unittest.TestCase):
    def test_helpers_backend_matrix_cwd_git_meta_and_status_safety(self):
        for args, exp in (
            (("auto", "agy", None), "agy-stream"), (("auto", "claude", None), "oneshot"),
            (("auto", "codex", None), "oneshot"), (("auto", "agy", "mycli {prompt}"), "oneshot"),
            (("oneshot", "agy", None), "oneshot"), (("agy-stream", "agy", None), "agy-stream"),
        ):
            self.assertEqual(vrh.resolve_backend(*args), exp, args)
        for bad in (("agy-stream", "claude", None), ("agy-stream", "agy", "echo hi"), ("bogus", "agy", None)):
            with self.assertRaises(ValueError, msg=str(bad)):
                vrh.resolve_backend(*bad)
        self.assertEqual(va.resolve_agent_argv("agy"), [
            "agy", "-p", "{prompt}", "--model", "gemini-4-hydrogen-low", "--output-format", "stream-json", "--disable-slash-commands",
        ])
        for p, exp in (("new chat", "reset"), ("New Conversation!", "reset"), ("reset", "reset"),
                       ("reset chat", "reset"), ("start over", "reset"), ("status", "status"),
                       ("agent status", "status"), ("session status", "status"), ("stop", "cancel"), ("Cancel.", "cancel")):
            self.assertEqual(vrh.classify_meta_command(p), exp, p)
        for non in ("bye", "done", "check git status", "stop the server", "/reset", "/status", "/stop", "/cancel", "  /reset"):
            self.assertIsNone(vrh.classify_meta_command(non), non)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            a, b, repo = p / "ws_cli", p / "ws_env", p / "demo-repo"
            for d in (a, b, repo): d.mkdir()
            self.assertEqual(vrh.resolve_cwd(str(a), {"OPENRAYNEO_AGY_CWD": str(b)}), str(a))
            self.assertEqual(vrh.resolve_cwd(None, {"OPENRAYNEO_AGY_CWD": str(b)}), str(b))
            self.assertEqual(vrh.resolve_cwd(None, {}), os.path.abspath(os.getcwd()))
            self.assertEqual(vrh.detect_git_repo_branch(str(a)), "ws_cli")
            subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
            self.assertEqual(vrh.detect_git_repo_branch(str(repo)), "demo-repo@main")
            st = vrh.format_status_reply(va.AgentResponder(["echo"]), str(repo), "accept-edits")
            self.assertIn("demo-repo@main", st); self.assertIn("idle", st)
            p_env = va.build_parser({"OPENRAYNEO_AGY_MODE": "plan", "OPENRAYNEO_AGY_MODEL": "m-env", "OPENRAYNEO_AGY_CMD": "agy-env", "OPENRAYNEO_AGY_CWD": str(b)})
            a_env = p_env.parse_args([])
            with mock.patch.dict(os.environ, {}, clear=True):
                _, _, cwd_env, _ = vrh.validate_voice_args(p_env, a_env)
            self.assertEqual((a_env.mode, a_env.agy_model, a_env.agy_cmd, cwd_env), ("plan", "m-env", "agy-env", str(b)))

    def test_systemd_unit_lists_all_13_modules_assets_and_preserves_portability(self):
        unit = (LINUX_DIR / "systemd" / "openrayneo-voice-agent.service").read_text(encoding="utf-8")
        for tok in (
            "{dictate_backends,stt_backends,turn_detector,rayneo_dictate,voice_agent_responder,agy_session,agy_meta,remote_state,crown_cancel,voice_remote_helpers,remote_chat_hub,remote_ui_server,rayneo_voice_agent}.py",
            "linux/contrib/desktop-glue/remote_ui.{html,css,js}",
            "WorkingDirectory=%h", "Environment=OPENRAYNEO_AGY_CWD=%h",
            "--preset agy --backend agy-stream --mode accept-edits",
            "%h/", "%h/.cargo/bin", "/home/linuxbrew/.linuxbrew/bin", "rayneo_voice_agent.py",
        ):
            self.assertIn(tok, unit)
        self.assertNotIn("--with numpy", unit)
        self.assertEqual(set(re.findall(r"/home/[^:\s/]+", unit)), {"/home/linuxbrew"})


class ProductionCliMatrixAndIsolationTests(unittest.TestCase):
    def setUp(self): self.bridges: list[MockBridge] = []
    def tearDown(self):
        for b in self.bridges: b.close()

    def _run_cli_bg(self, argv: list[str], *, env: dict[str, str], transcripts=()):
        stop, ready, it, rc_box = threading.Event(), threading.Event(), iter(transcripts), []
        def _target():
            with mock.patch.dict(os.environ, env, clear=True):
                rc_box.append(va.run_voice_agent_cli(
                    argv, recorder_factory=lambda: (lambda _s: _PCM),
                    transcriber_factory=lambda: (lambda _p: next(it, "")),
                    stop_event=stop, on_ready=ready.set,
                ))
        t = threading.Thread(target=_target, daemon=True)
        t.start()
        self.assertTrue(ready.wait(5.0), f"CLI never fired on_ready for {argv}")
        return t, stop, rc_box

    def test_cli_matrix_exclusive_state_ownership_workspace_precedence_and_shutdown(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cli_ws, env_ws = root / "cli_ws", root / "env_ws"
            cli_ws.mkdir(); env_ws.mkdir()

            # 1. Invalid / conflicting flags exit 2 before HTTP or spawn.
            with mock.patch.dict(os.environ, _isolated_env(root), clear=True), \
                 mock.patch.object(rayneo_dictate._OPENER, "open") as opener_open, \
                 contextlib.redirect_stderr(io.StringIO()):
                for bad in (
                    ["--backend", "agy-stream", "--preset", "claude", "--no-preload"],
                    ["--backend", "agy-stream", "--agent-cmd", "echo hi", "--no-preload"],
                    ["--resume", "c1", "--continue", "--no-preload"],
                    ["--mode", "bogus", "--no-preload"],
                    ["--cwd", str(root / "missing_dir"), "--no-preload"],
                    ["--base-url", "http://evil.example:8765", "--no-preload"],
                    ["--agy-cmd", "   ", "--no-preload"],
                    ["--backend", "oneshot", "--preset", "agy", "--cwd", str(cli_ws), "--mode", "plan", "--no-preload"],
                    ["--preset", "claude", "--cwd", str(cli_ws), "--no-preload"],
                    ["--backend", "oneshot", "--preset", "agy", "--resume", "c1", "--no-preload"],
                    ["--backend", "oneshot", "--preset", "agy", "--continue", "--no-preload"],
                    ["--backend", "oneshot", "--preset", "agy", "--state-file", str(root / "s.json"), "--no-preload"],
                ):
                    with self.assertRaises(SystemExit) as ctx:
                        va.run_voice_agent_cli(bad)
                    self.assertEqual(ctx.exception.code, 2, bad)
                opener_open.assert_not_called()

            # 2. Simultaneous agy-stream + oneshot daemons: exclusive ownership + --cwd > OPENRAYNEO_AGY_CWD + flags.
            stub_cmd, plan_p, log_p = _make_stub(root, {"turns": [{"events": [_ev_init("cid-cli-1"), _ev_delta(1, "ok1"), _ev_res("ok1")]}]}, "cli1")
            b_agy, b_one = _make_voice_bridge("w-agy"), _make_voice_bridge("w-one")
            self.bridges.extend((b_agy, b_one))
            env1 = _isolated_env(root, {"OPENRAYNEO_AGY_CWD": str(env_ws), "AGY_STUB_PLAN": str(plan_p), "AGY_STUB_LOG": str(log_p)})
            state_path = Path(env1["XDG_RUNTIME_DIR"]) / rs.DEFAULT_STATE_FILENAME

            t_agy, stop_agy, rc_agy = self._run_cli_bg([
                "--base-url", b_agy.url, "--no-preload", "--no-ui", "--poll-interval-s", "0.02",
                "--agy-cmd", stub_cmd, "--cwd", str(cli_ws), "--mode", "plan",
                "--project", "custom-proj", "--agy-model", "custom-llm",
            ], env=env1, transcripts=["hello cli"])
            self.assertEqual(stat.S_IMODE(state_path.stat().st_mode), 0o600)
            st0 = rs.read_remote_state(state_path)
            self.assertEqual((st0.cwd, st0.mode), (str(cli_ws), "plan"))

            for extra_args in (
                ["--backend", "oneshot", "--preset", "agy"], ["--preset", "claude"], ["--preset", "codex"],
                ["--agent-cmd", f"{sys.executable} -c 'import sys; print(sys.stdin.read())'"],
                ["--agent-cmd", f"{sys.executable} -c 'import sys; print(sys.argv[1])' {{prompt}}"],
            ):
                t_o, stop_o, rc_o = self._run_cli_bg(["--base-url", b_one.url, "--no-preload", "--poll-interval-s", "0.02", *extra_args], env=env1)
                self.assertEqual(rs.read_remote_state(state_path).owner_token, st0.owner_token, extra_args)
                stop_o.set(); t_o.join(3.0)
                self.assertEqual(rc_o, [0])
                self.assertEqual(rs.read_remote_state(state_path).owner_token, st0.owner_token, extra_args)

            w = event(2, "wake", "w-agy", rc=1)
            b_agy.routes[("GET", "/v1/assistant/native")] = (200, native(2, [w], active=True, wake_id="w-agy", rc=1), 0)
            self.assertTrue(_wait_for(lambda: any(p["json"].get("final", True) for p in b_agy.posts("/v1/assistant/native/reply"))))
            sp = [e for e in _read_jsonl(log_p) if e["kind"] == "spawn"][0]
            self.assertEqual((sp["cwd"], sp["voice_env"]), (str(cli_ws), "1"))
            for fl, val in (("--mode", "plan"), ("--project", "custom-proj"), ("--model", "custom-llm")):
                self.assertEqual(sp["argv"][sp["argv"].index(fl) + 1], val)
            stop_agy.set(); t_agy.join(4.0)
            self.assertEqual(rc_agy, [0]); self.assertFalse(state_path.exists())

            # 3. Omitted --cwd uses OPENRAYNEO_AGY_CWD != launcher cwd for BOTH stub cwd and published state cwd.
            stub2, plan2_p, log2_p = _make_stub(root, {"turns": [{"events": [_ev_init("cid-env-2"), _ev_res("env ok")]}]}, "cli2")
            b2 = _make_voice_bridge("w-env"); self.bridges.append(b2)
            env2 = _isolated_env(root, {"OPENRAYNEO_AGY_CWD": str(env_ws), "AGY_STUB_PLAN": str(plan2_p), "AGY_STUB_LOG": str(log2_p)})
            state2 = Path(env2["XDG_RUNTIME_DIR"]) / rs.DEFAULT_STATE_FILENAME
            t2, stop2, rc2 = self._run_cli_bg(["--base-url", b2.url, "--no-preload", "--no-ui", "--poll-interval-s", "0.02", "--agy-cmd", stub2], env=env2, transcripts=["go"])
            self.assertEqual(rs.read_remote_state(state2).cwd, str(env_ws))
            w2 = event(2, "wake", "w-env", rc=1)
            b2.routes[("GET", "/v1/assistant/native")] = (200, native(2, [w2], active=True, wake_id="w-env", rc=1), 0)
            self.assertTrue(_wait_for(lambda: any(p["json"].get("final", True) for p in b2.posts("/v1/assistant/native/reply"))))
            self.assertEqual([e for e in _read_jsonl(log2_p) if e["kind"] == "spawn"][0]["cwd"], str(env_ws))
            self.assertEqual(rs.read_remote_state(state2).cwd, str(env_ws))
            stop2.set(); t2.join(4.0); self.assertEqual(rc2, [0])

            # 4. Verify constructed responder types, default timeouts (0s unlimited vs 45s), meta_commands, and state ownership.
            captured, orig_va = [], va.VoiceAgent
            with mock.patch.object(va, "VoiceAgent", side_effect=lambda *a, **kw: (captured.append(orig_va(*a, **kw)) or captured[-1])):
                for extra, exp_cls, exp_to, exp_meta, exp_st in (
                    ([], agy.AgySession, 0.0, True, True),
                    (["--backend", "oneshot"], va.AgentResponder, 45.0, False, False),
                    (["--preset", "claude"], va.AgentResponder, 45.0, False, False),
                ):
                    tc, sc, rc = self._run_cli_bg(["--base-url", b_one.url, "--no-preload", "--no-ui", "--poll-interval-s", "0.02", *extra], env=env2)
                    sc.set(); tc.join(3.0); self.assertEqual(rc, [0])
                    ag = captured[-1]
                    self.assertIsInstance(ag.responder, exp_cls)
                    self.assertEqual((ag.responder.timeout_s, ag.enable_meta_commands, ag.state_tracker is not None), (exp_to, exp_meta, exp_st))


class AppendStreamAndFailedPostTests(unittest.TestCase):
    def _run_stub_turn(self, tmp: Path, events: list[dict], *, max_reply_chars: int = 2000, name: str = "s"):
        sess, _, _ = _make_session(tmp, {"turns": [{"events": events}]}, name)
        client, clk = StreamVoiceClient(), [10.0]
        def _tick(): clk[0] += 1.0; return clk[0]
        agent = va.VoiceAgent(client, lambda _s: _PCM, lambda _p: "go", sess, max_reply_chars=max_reply_chars,
                              show_thinking=True, stream_replies=True, monotonic=_tick)
        try:
            self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
            agent.wait(5.0)
            return [(t, f) for _, t, f in client.reply_events], agent.last_reply, agent.history
        finally:
            agent.stop(wait=True, timeout=3.0)

    def test_streaming_tool_boundaries_monotonic_prefix_and_cap_safety(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            cases = [
                ("cat_dog", [_ev_init("c1"), _ev_delta(1, "cat"), _ev_tool(2, "read_file"), _ev_delta(3, "dog"), _ev_res("cat\ndog")],
                 "Thinking...\ncat\n[read_file]\ndog", "cat\ndog"),
                ("cat_dog_concat", [_ev_init("c1b"), _ev_delta(1, "cat"), _ev_tool(2, "read_file"), _ev_delta(3, "dog"), _ev_res("catdog")],
                 "Thinking...\ncat\n[read_file]\ndog", "cat\ndog"),
                ("x_xy", [_ev_init("c2"), _ev_delta(1, "x"), _ev_tool(2, "read_file"), _ev_delta(3, "x\ny"), _ev_res("x\nx\ny")],
                 "Thinking...\nx\n[read_file]\nx\ny", "x\nx\ny"),
                ("xx_xx", [_ev_init("c3"), _ev_delta(1, "x"), _ev_tool(2, "read_file"), _ev_delta(3, "x"), _ev_res("x\nx")],
                 "Thinking...\nx\n[read_file]\nx", "x\nx"),
                ("xx_xxz", [_ev_init("c4"), _ev_delta(1, "x"), _ev_tool(2, "read_file"), _ev_delta(3, "x"), _ev_res("x\nx\nz")],
                 "Thinking...\nx\n[read_file]\nx\nz", "x\nx\nz"),
                ("lead_ws", [_ev_init("c5"), _ev_delta(1, "  x"), _ev_tool(2, "read_file"), _ev_delta(3, "y"), _ev_res("x\ny")],
                 "Thinking...\nx\n[read_file]\ny", "x\ny"),
                ("trail_ws", [_ev_init("c6"), _ev_delta(1, "ab  "), _ev_tool(2, "read_file"), _ev_delta(3, "cd"), _ev_res("ab\ncd")],
                 "Thinking...\nab\n[read_file]\ncd", "ab\ncd"),
            ]
            for name, evs, exp_wire, exp_ans in cases:
                chunks, last_reply, hist = self._run_stub_turn(p, evs, name=name)
                self.assertEqual(chunks[0], ("Thinking...\n", False), name)
                self.assertTrue(chunks[-1][1] and not any(f for _, f in chunks[:-1]) and all(t for t, _ in chunks), (name, chunks))
                self.assertEqual(("".join(t for t, _ in chunks), last_reply, hist), (exp_wire, exp_ans, [("go", exp_ans)]), name)

            # Cap-safe at-limit: "abcdefgh" -> tool -> "z" at max_reply_chars=10 (stream_cap=7): zero "h" moved past tool!
            chunks, last_reply, hist = self._run_stub_turn(
                p, [_ev_init("c7"), _ev_delta(1, "abcdefgh"), _ev_tool(2, "tool"), _ev_delta(3, "z"), _ev_res("abcdefgh\nz")],
                max_reply_chars=10, name="at_limit",
            )
            self.assertEqual(chunks, [("Thinking...\n", False), ("abcdef", False), ("g", False), ("h\nz", True)])
            self.assertEqual(("".join(t for t, _ in chunks), last_reply, hist), ("Thinking...\nabcdefgh\nz", "abcdefgh\nz", [("go", "abcdefgh\nz")]))

            # Cap-safe over-limit: "abc def" -> tool -> "ghijkl" at max_reply_chars=10: preserves irrevocable prefix!
            chunks, last_reply, hist = self._run_stub_turn(
                p, [_ev_init("c8"), _ev_delta(1, "abc def"), _ev_tool(2, "tool"), _ev_delta(3, "ghijkl"), _ev_res("abc def\nghijkl")],
                max_reply_chars=10, name="over_limit",
            )
            self.assertEqual(chunks, [("Thinking...\n", False), ("abc de", False), ("f", False), ("\n[tool]\n", False), ("...", True)])
            self.assertEqual(("".join(t for t, _ in chunks), last_reply, hist), ("Thinking...\nabc def\n[tool]\n...", "abc def...", [("go", "abc def...")]))

    def test_failed_post_tri_state_rejected_unknown_and_final_failure(self):
        class FaultyClient(StreamVoiceClient):
            def __init__(self, handler):
                super().__init__()
                self.wire: list[tuple[str, bool]] = []
                self._handler = handler
            def post_native_reply(self, wake_id, text, query="", final=True):
                self._handler(self.wire, text, final)
                return super().post_native_reply(wake_id, text, query, final=final)

        def _run_case(handler, responder):
            c, clk = FaultyClient(handler), [10.0]
            def _tick(): clk[0] += 1.0; return clk[0]
            ag = va.VoiceAgent(c, lambda _s: _PCM, lambda _p: "q", responder, show_thinking=True, stream_replies=True, monotonic=_tick)
            ag.start_turn(event(1, "wake", "w1", rc=1)); ag.wait(5.0)
            ag.stop(wait=True, timeout=2.0)  # verifies safe optional close on callable responder
            return c.wire, ag.last_reply, ag.history

        def r_cat(_p, _c, on_delta=None): on_delta("cat"); return "cat"
        def r_cat_tool_dog(_p, _c, on_delta=None, on_activity=None):
            on_delta("cat")
            on_activity(agy.ToolActivity(2, "tool_call", "t", "running", "t", "[tool]\n"))
            on_delta("cat\ndog"); return "cat\ndog"

        # (i) Known 4xx rejection on "ca" -> final delivers full "cat" and commits history.
        wire, last, hist = _run_case(
            lambda w, t, f: (_ for _ in ()).throw(rayneo_dictate.BridgeHTTPError(400, {})) if (t == "ca" and not f) else w.append((t, f)),
            r_cat,
        )
        self.assertEqual(("".join(t for t, _ in wire), last, hist), ("Thinking...\ncat", "cat", [("q", "cat")]))

        # (ii) Known 4xx rejection on pre-tool flush "t" -> status skipped, final delivers "t\ndog".
        wire, last, hist = _run_case(
            lambda w, t, f: (_ for _ in ()).throw(rayneo_dictate.BridgeHTTPError(400, {})) if (t == "t" and not f) else w.append((t, f)),
            r_cat_tool_dog,
        )
        self.assertEqual(("".join(t for t, _ in wire), last, hist), ("Thinking...\ncat\ndog", "cat\ndog", [("q", "cat\ndog")]))

        # (iii) Transport error ("unknown") AFTER wire already delivered flush "t" -> NO replay, NO history commit!
        def h_unknown(w, t, f):
            w.append((t, f))
            if t == "t" and not f: raise OSError("reset after BLE frame")
        wire, last, hist = _run_case(h_unknown, r_cat_tool_dog)
        self.assertEqual(("".join(t for t, _ in wire), last, hist), ("Thinking...\ncat", "", []))

        # (iv) final=True rejected -> history NOT committed.
        _, last, hist = _run_case(
            lambda w, t, f: (_ for _ in ()).throw(rayneo_dictate.BridgeHTTPError(409, {})) if f else w.append((t, f)),
            r_cat,
        )
        self.assertEqual((last, hist), ("", []))

        # (v) Failed Thinking... cue (503 / timeout -> "unknown") must NOT suppress final answer or history commit!
        for err in (rayneo_dictate.BridgeHTTPError(503, {}), OSError("timeout on thinking")):
            wire, last, hist = _run_case(
                lambda w, t, f, e=err: (_ for _ in ()).throw(e) if (t == va.THINKING_TEXT and not f) else w.append((t, f)),
                r_cat,
            )
            self.assertEqual((wire, last, hist), ([("cat", True)], "cat", [("q", "cat")]))


class AtomicStateRaceCancelAndLifetimesTests(unittest.TestCase):
    def test_live_state_tool_subagent_atomic_lock_race_and_busy_cancel_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            repo = root / "race-repo"; repo.mkdir()
            subprocess.run(["git", "init", "-q", "-b", "feat-x", str(repo)], check=True)
            state_path, gate, entered = root / "openrayneo-remote.json", root / "gate", root / "entered"

            plan = {"turns": [{"events": [
                _ev_init("cid-tool-1"),
                _ev_tool(1, "run_command", "running", tool_args={"command": "cargo test"}),
                _ev_tool(2, "invoke_subagent", "running", subagent_info={"name": "verifier"}),
                {"_signal_file": str(entered), "_wait_file": str(gate), "_timeout_s": 8.0},
                _ev_res("done"),
            ]}]}
            sess, _, log_p = _make_session(root, plan, "tool", cwd=repo, mode="plan", timeout_s=8.0)
            tracker = rs.RemoteStateTracker(path=state_path, cwd=str(repo), mode="plan")
            tx, cap_state = iter(["run tests", "status", "stop"]), [{"active": False, "phase": "settling"}]
            client = StreamVoiceClient()
            client.get_captions = lambda: cap_state[0]
            agent = va.VoiceAgent(client, lambda _s: _PCM, lambda _p: next(tx), sess, state_tracker=tracker,
                                  enable_meta_commands=True, cwd=str(repo), mode="plan", show_thinking=True, stream_replies=True)
            try:
                self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
                self.assertTrue(_wait_for(lambda: entered.exists() and (s := rs.read_remote_state(state_path)) is not None and s.state == "tool" and bool(s.subagents)))
                self.assertEqual(stat.S_IMODE(state_path.stat().st_mode), 0o600)
                st, stub_pid = rs.read_remote_state(state_path), int(entered.read_text(encoding="utf-8").strip())
                self.assertEqual((st.pid, st.conversation_id, st.state, st.subagents), (os.getpid(), "cid-tool-1", "tool", ("verifier",)))
                self.assertEqual((st.boot_id, st.start_ticks), rs.process_identity(os.getpid()))
                self.assertIn("run_command: cargo test", st.active_tool)

                # Captions takeover (0x13 --watch-agents) detaches 0x0d WITHOUT killing agy, even if HUD later closes!
                agent.sync_snapshot({"active": False, "wakeID": None})
                cap_state[0] = {"active": False, "phase": "idle"}
                agent.sync_snapshot({"active": False, "wakeID": None})
                os.kill(stub_pid, 0)
                self.assertTrue(agent.busy and rs.read_remote_state(state_path).state == "tool")

                # Overlay wake "status" reports LIVE running tool + subagents WITHOUT killing stub (zero LLM calls).
                turns_before = len([e for e in _read_jsonl(log_p) if e["kind"] == "turn"])
                self.assertTrue(agent.start_turn(event(2, "wake", "w2", rc=1)))
                self.assertTrue(_wait_for(lambda: "run_command: cargo test" in agent.last_reply))
                os.kill(stub_pid, 0)
                self.assertEqual(len([e for e in _read_jsonl(log_p) if e["kind"] == "turn"]), turns_before)
                for expected in ("cid-tool-1", "race-repo@feat-x", "plan", "tool", "run_command: cargo test", "verifier"):
                    self.assertIn(expected, agent.last_reply)

                # Overlay wake "stop" cancels active tool cleanly (stub dies, cid preserved, state -> idle).
                self.assertTrue(agent.start_turn(event(3, "wake", "w3", rc=1)))
                self.assertTrue(_wait_dead(stub_pid))
                agent.wait(4.0)
                self.assertEqual((agent.last_reply, sess.conversation_id, rs.read_remote_state(state_path).state), ("Cancelled.", "cid-tool-1", "idle"))
            finally:
                agent.stop(wait=True, timeout=3.0)

            # Atomic _state_lock race: pause Turn 1 inside state_tracker.update() -> Turn 2 blocks -> release -> Turn 2 owns final file & late Turn 1 rejected.
            tracker2 = rs.RemoteStateTracker(path=state_path, cwd=str(repo), mode="accept-edits")
            t1_in, t1_go, t2_try, t2_got = threading.Event(), threading.Event(), threading.Event(), threading.Event()
            orig_update, paused, cbs = tracker2.update, [False], []
            def _spied_update(state=None, **kw):
                if state == "tool" and not paused[0]:
                    paused[0] = True; t1_in.set(); t1_go.wait(5.0)
                return orig_update(state, **kw)
            tracker2.update = _spied_update
            def _race_resp(_p, _c, on_state=None):
                cbs.append(on_state)
                on_state(agy.AgySessionInfo(state="tool", conversation_id="cid-t1", cwd=str(repo), mode="accept-edits", active_tool="grep"))
                return "t1 ok"
            ag2 = va.VoiceAgent(StreamVoiceClient(), lambda _s: _PCM, lambda _p: "go", _race_resp, state_tracker=tracker2, cwd=str(repo), mode="accept-edits")
            try:
                ag2.start_turn(event(1, "wake", "wr1", rc=1))
                self.assertTrue(t1_in.wait(3.0) and ag2._state_lock.locked())
                def _turn2():
                    t2_try.set()
                    ag2._claim_state_owner(object(), "listening", conversation_id="cid-t2", cwd=str(root), mode="plan")
                    t2_got.set()
                th2 = threading.Thread(target=_turn2, daemon=True); th2.start()
                self.assertTrue(t2_try.wait(2.0))
                time.sleep(0.06)
                self.assertFalse(t2_got.is_set(), "Turn 2 must block while Turn 1 holds _state_lock")
                t1_go.set(); self.assertTrue(t2_got.wait(3.0)); th2.join(2.0); ag2.wait(3.0)
                cbs[0](agy.AgySessionInfo(state="tool", conversation_id="cid-stale", active_tool="stale"))
                final_st = rs.read_remote_state(state_path)
                self.assertEqual((final_st.state, final_st.conversation_id, final_st.mode), ("listening", "cid-t2", "plan"))
            finally:
                ag2.stop(wait=True, timeout=3.0)

    def test_conversation_lifetimes_meta_cancel_reset_bye_ttl_crash_resume_slash_and_oneshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, state_path = Path(tmp), Path(tmp) / "remote.json"

            # A. Warm lifetime: Turn 1 (sys prompt) -> "bye" (no stop_native, keeps PID+cid) -> post-bye & post-TTL (same PID+cid, raw) ->
            #    "stop" & "cancel" (zero LLM, "Cancelled.", preserves cid) -> "new chat" (zero LLM, clears cid) -> fresh cid + sys prompt.
            plan_a = {"turns": [
                {"events": [_ev_init("cid-A1"), _ev_delta(1, "r1"), _ev_res("r1")]},
                {"events": [_ev_delta(2, "r2"), _ev_res("r2")]},
                {"events": [_ev_delta(3, "r3"), _ev_res("r3")]},
            ]}
            sess_a, plan_a_p, log_a = _make_session(root, plan_a, "life_a")
            tracker_a = rs.RemoteStateTracker(path=state_path, cwd=str(root), mode="accept-edits")
            client_a, clk = StreamVoiceClient(), [100.0]
            tx = iter(["first q", "bye", "after bye", "after ttl", "stop", "cancel", "new chat", "fresh after reset"])
            ag_a = va.VoiceAgent(
                client_a, lambda _s: _PCM, lambda _p: next(tx), sess_a, system_prompt="SYS_HUD", history_ttl_s=30.0,
                enable_voice_dismiss=True, enable_meta_commands=True, state_tracker=tracker_a,
                cwd=str(root), mode="accept-edits", monotonic=lambda: clk[0],
            )
            try:
                ag_a.start_turn(event(1, "wake", "w1", rc=1)); ag_a.wait(4.0)
                pid1 = sess_a.pid
                self.assertEqual((sess_a.conversation_id, ag_a.last_reply), ("cid-A1", "r1"))
                stops_before = [c for c in client_a.calls if c[0] == "stop_native_assistant"]
                ag_a.start_turn(event(2, "wake", "w2", rc=1)); ag_a.wait(4.0)  # "bye"
                self.assertEqual((client_a.exit_calls, [c for c in client_a.calls if c[0] == "stop_native_assistant"]), (["w2"], stops_before))
                self.assertEqual((sess_a.pid, sess_a.conversation_id), (pid1, "cid-A1"))

                for seq, wid, t_now in ((3, "w3", 110.0), (4, "w4", 500.0)):
                    clk[0] = t_now
                    ag_a.start_turn(event(seq, "wake", wid, rc=1)); ag_a.wait(4.0)
                    self.assertEqual((sess_a.pid, sess_a.conversation_id), (pid1, "cid-A1"))

                turns_pre = len([e for e in _read_jsonl(log_a) if e["kind"] == "turn"])
                for seq, wid in ((5, "w5"), (6, "w6")):  # "stop", "cancel"
                    ag_a.start_turn(event(seq, "wake", wid, rc=1)); ag_a.wait(4.0)
                    self.assertEqual((ag_a.last_reply, sess_a.conversation_id), ("Cancelled.", "cid-A1"))
                ag_a.start_turn(event(7, "wake", "w7", rc=1)); ag_a.wait(4.0)  # "new chat"
                self.assertEqual((ag_a.last_reply, sess_a.conversation_id, rs.read_remote_state(state_path).conversation_id), ("Started new chat.", None, ""))
                self.assertEqual(len([e for e in _read_jsonl(log_a) if e["kind"] == "turn"]), turns_pre)

                plan_a_p.write_text(json.dumps({"turns": [{"events": [_ev_init("cid-A2"), _ev_res("r-fresh")]}]}), encoding="utf-8")
                ag_a.start_turn(event(8, "wake", "w8", rc=1)); ag_a.wait(4.0)
                self.assertEqual((sess_a.conversation_id, ag_a.last_reply), ("cid-A2", "r-fresh"))
                evs_a = _read_jsonl(log_a)
                self.assertEqual([e["content"] for e in evs_a if e["kind"] == "turn"], ["SYS_HUD\n\nfirst q", "after bye", "after ttl", "SYS_HUD\n\nfresh after reset"])
                last_argv = [e for e in evs_a if e["kind"] == "spawn"][-1]["argv"]
                self.assertNotIn("--resume", last_argv); self.assertNotIn("--continue", last_argv)
            finally:
                ag_a.stop(wait=True, timeout=3.0)

            # B. Post-init crash -> original child exits -> replacement child (pid2 != pid1) receives --resume <cid> + raw transcript.
            sess_b, plan_b_p, log_b = _make_session(root, {"turns": [{"events": [_ev_init("cid-crash")], "exit_code": 1}]}, "crash_b")
            tx_b = iter(["turn1", "turn2"])
            ag_b = va.VoiceAgent(StreamVoiceClient(), lambda _s: _PCM, lambda _p: next(tx_b), sess_b, system_prompt="SYS_HUD")
            try:
                ag_b.start_turn(event(1, "wake", "wb1", rc=1)); ag_b.wait(4.0)
                sp1 = [e for e in _read_jsonl(log_b) if e["kind"] == "spawn"][0]
                self.assertTrue(_wait_dead(sp1["pid"]))
                plan_b_p.write_text(json.dumps({"turns": [{"events": [_ev_res("recovered")]}]}), encoding="utf-8")
                ag_b.start_turn(event(2, "wake", "wb2", rc=1)); ag_b.wait(4.0)
                evs_b = _read_jsonl(log_b)
                spawns_b, turns_b = [e for e in evs_b if e["kind"] == "spawn"], [e for e in evs_b if e["kind"] == "turn"]
                self.assertNotEqual(spawns_b[1]["pid"], spawns_b[0]["pid"])
                self.assertEqual(spawns_b[1]["argv"][spawns_b[1]["argv"].index("--resume") + 1], "cid-crash")
                self.assertEqual(turns_b[1]["content"], "turn2")
            finally:
                ag_b.stop(wait=True, timeout=3.0)

            # C. --resume / --continue raw transcript; slash commands (/plan, /reset, /status, /exit) pass through to agy; reset clears continue_last.
            for label, kw, text_in, exp_flag in (
                ("res", {"resume_id": "cid-pre"}, "hello resumed", "--resume"),
                ("cont", {"continue_last": True}, "hello cont", "--continue"),
                ("slash_plan", {}, "/plan fix auth", None),
                ("slash_reset", {}, "/reset", None),
                ("slash_status", {}, "/status", None),
                ("slash_exit", {}, "/exit", None),
            ):
                sess_c, _, log_c = _make_session(root, {"turns": [{"events": [_ev_init(f"cid-{label}"), _ev_res("ok")]}]}, f"c_{label}", **kw)
                ag_c = va.VoiceAgent(StreamVoiceClient(), lambda _s: _PCM, lambda _p, t=text_in: t, sess_c,
                                     system_prompt="SYS_HUD", enable_meta_commands=True, enable_voice_dismiss=True)
                try:
                    ag_c.start_turn(event(1, "wake", f"wc-{label}", rc=1)); ag_c.wait(4.0)
                    evs_c = _read_jsonl(log_c)
                    self.assertEqual([e for e in evs_c if e["kind"] == "turn"][0]["content"], text_in, label)
                    if exp_flag:
                        self.assertIn(exp_flag, [e for e in evs_c if e["kind"] == "spawn"][0]["argv"])
                finally:
                    ag_c.stop(wait=True, timeout=3.0)

            # Local meta-command replies respect --max-reply-chars (including reset and cancel).
            for cap_n, phrase in ((10, "new chat"), (6, "cancel")):
                ag_cap = va.VoiceAgent(StreamVoiceClient(), lambda _s: _PCM, lambda _p, s=phrase: s, mock.Mock(),
                                       max_reply_chars=cap_n, enable_meta_commands=True)
                ag_cap.start_turn(event(1, "wake", f"wcap-{cap_n}", rc=1)); ag_cap.wait(3.0)
                self.assertTrue(0 < len(ag_cap.last_reply) <= cap_n, (phrase, ag_cap.last_reply))

            sess_r, _, log_r = _make_session(root, {"turns": [{"events": [_ev_init("cid-fresh"), _ev_res("ok")]}]}, "c_rst", continue_last=True)
            tx_r = iter(["reset", "hello"])
            ag_r = va.VoiceAgent(StreamVoiceClient(), lambda _s: _PCM, lambda _p: next(tx_r), sess_r, system_prompt="SYS_HUD", enable_meta_commands=True)
            try:
                ag_r.start_turn(event(1, "wake", "wr1", rc=1)); ag_r.wait(4.0)
                self.assertEqual(ag_r.last_reply, "Started new chat.")
                ag_r.start_turn(event(2, "wake", "wr2", rc=1)); ag_r.wait(4.0)
                evs_r = _read_jsonl(log_r)
                self.assertNotIn("--continue", [e for e in evs_r if e["kind"] == "spawn"][0]["argv"])
                self.assertEqual([e for e in evs_r if e["kind"] == "turn"][0]["content"], "SYS_HUD\n\nhello")
            finally:
                ag_r.stop(wait=True, timeout=3.0)

            # D. Oneshot (enable_meta_commands=False) retains legacy "stop"/"cancel" voice dismiss.
            for phrase in ("stop", "cancel"):
                c_one = StreamVoiceClient()
                ag_o = va.VoiceAgent(c_one, lambda _s: _PCM, lambda _p, s=phrase: s, mock.Mock(return_value="bad"),
                                     enable_voice_dismiss=True, enable_meta_commands=False)
                ag_o.start_turn(event(1, "wake", f"wo-{phrase}", rc=1)); ag_o.wait(3.0)
                self.assertEqual((c_one.exit_calls, [c for c in c_one.calls if c[0] == "stop_native_assistant"], c_one.reply_events),
                                 ([f"wo-{phrase}"], [], []))


if __name__ == "__main__":
    unittest.main()
