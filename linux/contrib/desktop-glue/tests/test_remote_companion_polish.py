"""Hermetic tests for Companion UI polish: agy_meta, noise filtering, model switch, quota API, and assets."""

from __future__ import annotations

import json, os, subprocess, sys, tempfile, threading, time, unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from test_remote_companion_ui import _SseStream, _make_persist_session, _raw_http, _req, _wait_idle  # noqa: E402
from test_voice_remote import _ev_delta, _ev_init, _ev_res, _ev_tool, _read_jsonl, _wait_dead, _wait_for  # noqa: E402
import agy_meta as meta  # noqa: E402
import agy_session as agy  # noqa: E402
import rayneo_voice_agent as va  # noqa: E402
import remote_chat_hub as hub_mod  # noqa: E402
import remote_ui_server as ui  # noqa: E402
import turn_detector as td  # noqa: E402
import voice_remote_helpers as vrh  # noqa: E402

_SAMPLE_MODELS = (
    "\r⠋ Fetching available models...\r\x1b[2K"
    "gemini-4-neon-high\tGemini 4 Neon (High)\n"
    "claude-opus-5-5-high           Claude Opus 5.5 (High)\n"
    "gemini-4-neon-high\tDuplicate Ignored\n"
    "--bad-flag\tIgnored Flag\n"
    "Fetching available models...\n"
)

_SAMPLE_USAGE_JSON = json.dumps({
    "status": "SUCCESS",
    "command": {
        "name": "usage",
        "data": {
            "groups": [
                {
                    "name": "Gemini Models",
                    "buckets": [
                        {"id": "gemini-weekly", "name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.5116, "reset_time": "2026-12-12T23:16:44Z"},
                        {"id": "gemini-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.9799, "reset_time": "2026-12-10T03:59:08Z"},
                    ],
                },
                {
                    "name": "Claude and GPT models",
                    "buckets": [
                        {"id": "3p-weekly", "name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0, "reset_time": "2026-12-13T00:00:42Z"},
                        {"id": "3p-5h", "name": "Five Hour Limit Remaining", "window": "5h", "disabled": True, "remaining_fraction": 1},
                    ],
                },
            ]
        },
    },
})


class _FakeMetaProc:
    def __init__(self, stdout: str, rc: int = 0, delay_s: float = 0.0, killed_ev: threading.Event | None = None) -> None:
        self._out, self.returncode, self._delay_s, self._killed = stdout.encode("utf-8"), rc, delay_s, killed_ev or threading.Event()
        self.pid = 999999

    def poll(self):
        return self.returncode if self._killed.is_set() else None

    def communicate(self, timeout=None):
        if self._delay_s > 0:
            self._killed.wait(min(self._delay_s, timeout or self._delay_s))
        return self._out, b""

    def kill(self) -> None:
        self._killed.set()

    def terminate(self) -> None:
        self._killed.set()

    def wait(self, timeout=None) -> int:
        self._killed.set()
        return self.returncode


class AgyMetaUnitTests(unittest.TestCase):
    def test_parsers_validation_and_home_shortening(self):
        self.assertEqual(meta.parse_agy_models(_SAMPLE_MODELS), [
            {"id": "gemini-4-neon-high", "label": "Gemini 4 Neon (High)"},
            {"id": "claude-opus-5-5-high", "label": "Claude Opus 5.5 (High)"},
        ])
        usage = meta.parse_agy_usage(_SAMPLE_USAGE_JSON, fetched_at=1000.0)
        self.assertTrue(usage["available"])
        self.assertEqual(usage["fetched_at"], 1000.0)
        self.assertEqual([g["short"] for g in usage["groups"]], ["Gemini", "Claude / GPT"])
        g0 = usage["groups"][0]["buckets"]
        self.assertEqual([(b["window"], b["remaining_pct"]) for b in g0], [("5h", 98), ("weekly", 51)])
        g1 = usage["groups"][1]["buckets"]
        self.assertEqual([(b["window"], b["disabled"], b["remaining_pct"]) for b in g1], [("5h", True, None), ("weekly", False, 0)])

        tsv_only = json.dumps({"status": "SUCCESS", "response": "Gemini Models\tWeekly Limit Remaining\t44%\t2026-12-12T00:00:00Z\nGemini Models\tFive Hour Limit Remaining\t88%\t\n"})
        u_tsv = meta.parse_agy_usage(tsv_only, fetched_at=2000.0)
        self.assertTrue(u_tsv["available"])
        self.assertEqual([(b["window"], b["remaining_pct"]) for b in u_tsv["groups"][0]["buckets"]], [("5h", 88), ("weekly", 44)])

        self.assertFalse(meta.parse_agy_usage("{bad")["available"])
        self.assertFalse(meta.parse_agy_usage(json.dumps({"status": "ERROR", "error": "auth"}))["available"])

        self.assertIsNone(meta.validate_model_id(""))
        self.assertIsNone(meta.validate_model_id(None))
        self.assertEqual(meta.validate_model_id("claude-opus-5-5-high"), "claude-opus-5-5-high")
        for bad in ("--dangerously-skip-permissions", "has space", "bad\nline", "../x", 123):
            with self.assertRaises(ValueError, msg=repr(bad)):
                meta.validate_model_id(bad)  # type: ignore[arg-type]

        self.assertTrue(meta.is_real_agy_cmd(("agy",)))
        self.assertTrue(meta.is_real_agy_cmd("/usr/local/bin/agy"))
        self.assertFalse(meta.is_real_agy_cmd(f"{sys.executable} stub.py"))
        home = str(Path.home())
        self.assertEqual(meta.shorten_home_path(home), "~")
        self.assertEqual(meta.shorten_home_path(os.path.join(home, "work", "repo")), "~/work/repo")
        self.assertEqual(meta.shorten_home_path("/tmp/outside"), "/tmp/outside")

    def test_meta_cache_close_interrupts_inflight_subprocess(self):
        started = threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            sleep_py = Path(tmp) / "slow_meta.py"
            sleep_py.write_text("import sys, time\nPath = __import__('pathlib').Path\nPath(sys.argv[1]).write_text('go')\ntime.sleep(30)\n", encoding="utf-8")
            sig = Path(tmp) / "sig"
            cache = meta.AgyMetaCache([sys.executable, str(sleep_py), str(sig)], enabled=True, timeout_s=10.0)
            cache.request_refresh(force=True, block=False)
            self.assertTrue(_wait_for(sig.exists, 3.0))
            t0 = time.monotonic()
            cache.close()
            self.assertLess(time.monotonic() - t0, 1.5)
            started.set()
            self.assertTrue(started.is_set())


class CompanionPolishEndToEndTests(unittest.TestCase):
    def test_non_tool_noise_filtered_and_init_permission_metrics_captured(self):
        for noisy in ("user_input", "system_message", "checkpoint", "ephemeral_message", "conversation_history"):
            self.assertIsNone(agy.format_tool_status({"step_index": 0, "step_type": noisy, "state": "DONE"}), noisy)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            plan = {"turns": [{"events": [
                {"event": "init", "conversation_id": "cid-pol-1", "init": {"cwd": str(root), "permission_mode": "request-review", "model": "gemini-4-neon-high"}},
                {"event": "step_update", "step_update": {"step_index": 0, "state": "DONE", "step_type": "user_input"}},
                {"event": "step_update", "step_update": {"step_index": 1, "state": "DONE", "step_type": "system_message"}},
                _ev_tool(2, "run_command", "running", tool_args={"command": "pwd"}),
                _ev_tool(2, "run_command", "done", tool_args={"command": "pwd"}),
                _ev_delta(3, "Working dir ok."),
                {
                    "event": "result",
                    "result": {
                        "status": "SUCCESS", "response": "Working dir ok.", "duration_seconds": 1.45,
                        "usage": {"input_tokens": 12000, "output_tokens": 35, "thinking_tokens": 12, "total_tokens": 12035},
                    },
                },
            ]}]}
            sess, _ = _make_persist_session(root, plan, "noise")
            hub = hub_mod.RemoteChatHub(sess, cwd=str(root), mode="accept-edits")
            with ui.RemoteUIServer(hub, host="127.0.0.1", port=0, log_fn=lambda _m: None) as srv:
                srv.start()
                self.assertEqual(_req(srv, "POST", "/api/message", {"content": "pwd?"})[0], 202)
                self.assertTrue(_wait_idle(hub, 1))
                snap = _req(srv, "GET", "/api/state")[2]
                self.assertEqual(snap["permission_mode"], "request-review")
                self.assertFalse(snap["skip_permissions"])
                self.assertEqual(snap["model"], "gemini-4-neon-high")
                self.assertEqual(snap["cwd"], str(root))
                self.assertTrue(snap["cwd_display"])
                turn = snap["turns"][0]
                self.assertEqual([t["tool_name"] for t in turn["tools"]], ["run_command"])
                self.assertEqual(turn["model"], "gemini-4-neon-high")
                self.assertEqual(turn["metrics"], {"input_tokens": 12000, "output_tokens": 35, "thinking_tokens": 12, "total_tokens": 12035, "duration_s": 1.45})
            sess.close()

    def test_model_switch_usage_refresh_and_static_assets(self):
        calls: list[list[str]] = []

        def _fake_popen(argv, **_kw):
            calls.append(list(argv))
            if "models" in argv:
                return _FakeMetaProc(_SAMPLE_MODELS)
            return _FakeMetaProc(_SAMPLE_USAGE_JSON)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gate, sig = root / "g_mod", root / "s_mod"
            plan = {"turns": [
                {"events": [_ev_init("cid-mod-1"), _ev_res("first ok")]},
                {"events": [{"_signal_file": str(sig), "_wait_file": str(gate), "_timeout_s": 8.0}, _ev_res("busy ok")]},
                {"events": [_ev_res("after model switch")]},
            ]}
            sess, lp = _make_persist_session(root, plan, "modsw", skip_permissions=True)
            cache = meta.AgyMetaCache(("agy",), cwd=str(root), enabled=True, popen=_fake_popen, now_fn=lambda: 5000.0)
            hub = hub_mod.RemoteChatHub(sess, cwd=str(root), mode="accept-edits", meta_cache=cache)
            with ui.RemoteUIServer(hub, host="127.0.0.1", port=0, log_fn=lambda _m: None) as srv:
                srv.start()
                # Static CSS/JS asset endpoints & security headers.
                for path, ctype in (("/remote_ui.css", "text/css"), ("/remote_ui.js", "text/javascript")):
                    st, hdrs, body = _raw_http(srv.host, srv.port, "GET", path)
                    self.assertEqual(st, 200, path)
                    self.assertIn(ctype, hdrs.get("content-type", ""))
                    self.assertEqual((hdrs.get("x-content-type-options"), hdrs.get("cache-control")), ("nosniff", "no-store"))
                    self.assertGreater(len(body), 100)
                    self.assertEqual(_raw_http(srv.host, srv.port, "POST", path)[0], 405)
                    self.assertEqual(_raw_http(srv.host, srv.port, "GET", path, {"Host": f"evil.example:{srv.port}"})[0], 403)

                # Initial SSE triggers background meta fetch (models + usage).
                with _SseStream(srv) as sse:
                    self.assertTrue(_wait_for(lambda: bool(hub.snapshot()["models"]) and hub.snapshot()["usage"]["available"], 3.0))
                    snap0 = _req(srv, "GET", "/api/state")[2]
                    self.assertTrue(snap0["skip_permissions"])
                    self.assertEqual(snap0["permission_mode"], "always-proceed")
                    self.assertEqual(len(snap0["models"]), 2)
                    self.assertEqual(snap0["usage"]["groups"][0]["buckets"][0]["remaining_pct"], 98)

                    # Seed conversation_id with first turn.
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "turn 1"})[0], 202)
                    self.assertTrue(_wait_idle(hub, 1))
                    old_pid = sess.pid

                    # Start a busy turn: POST /api/model -> 409, POST /api/usage/refresh -> 200!
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "turn busy"})[0], 202)
                    self.assertTrue(_wait_for(sig.exists, 4.0))
                    self.assertEqual(_req(srv, "POST", "/api/model", {"model": "claude-opus-5-5-high"})[0], 409)
                    st_u, _, res_u = _req(srv, "POST", "/api/usage/refresh", {})
                    self.assertEqual((st_u, res_u.get("ok"), res_u["usage"]["available"]), (200, True, True))
                    gate.write_text("go")
                    self.assertTrue(_wait_idle(hub, 2))

                    # Validation errors on /api/model.
                    self.assertEqual(_req(srv, "POST", "/api/model", {"model": "--evil"})[0], 400)
                    self.assertEqual(_req(srv, "POST", "/api/model", {"model": 123})[0], 400)
                    self.assertEqual(_raw_http(srv.host, srv.port, "POST", "/api/model", body=b'{"model":"x"}')[0], 401)

                    # Switch model while idle: reaps old child, preserves cid, passes --model + --resume on next turn.
                    st_m, _, res_m = _req(srv, "POST", "/api/model", {"model": "claude-opus-5-5-high"})
                    self.assertEqual((st_m, res_m["ok"], res_m["model"], res_m["conversation_id"]), (200, True, "claude-opus-5-5-high", "cid-mod-1"))
                    self.assertTrue(_wait_dead(old_pid))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "turn 3"})[0], 202)
                    self.assertTrue(_wait_idle(hub, 3))
                    spawns = [e for e in _read_jsonl(lp) if e["kind"] == "spawn"]
                    self.assertTrue({"--model", "claude-opus-5-5-high", "--resume", "cid-mod-1"}.issubset(set(spawns[-1]["argv"])))
                    self.assertEqual(hub.snapshot()["turns"][-1]["model"], "claude-opus-5-5-high")

                    # Empty string reverts back to CLI default model while preserving cid.
                    st_d, _, res_d = _req(srv, "POST", "/api/model", {"model": ""})
                    self.assertEqual((st_d, res_d["model"], res_d["conversation_id"]), (200, "", "cid-mod-1"))
                    self.assertTrue(any(e == "state" and d.get("model") == "claude-opus-5-5-high" for e, d in sse.snap()))
            hub.begin_close()
            sess.close()
            self.assertTrue(any("models" in c for c in calls) and any("usage" in c for c in calls))

    def test_cancel_only_listening_guard_and_voice_agent_handoff(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            t_sig, t_gate = root / "t_sig", root / "t_gate"
            v_sig, v_gate = root / "v_sig", root / "v_gate"
            plan = {"turns": [
                {"events": [_ev_init("cid-ol-1"), {"_signal_file": str(t_sig), "_wait_file": str(t_gate), "_timeout_s": 8.0}, _ev_res("text done")]},
                {"events": [_ev_res("handoff ok")]},
                {"events": [{"_signal_file": str(v_sig), "_wait_file": str(v_gate), "_timeout_s": 8.0}, _ev_res("voice done")]},
            ]}
            sess, _ = _make_persist_session(root, plan, "only_listen")
            ep_sample = {"requested": "smart", "active": "smart", "smart_turn": True, "silero_vad": True, "silence_s": 0.7, "degraded": False, "reason": "", "label": "Smart Turn v3 + Silero VAD"}
            hub = hub_mod.RemoteChatHub(sess, cwd=str(root), mode="accept-edits", endpoint=ep_sample)

            class _FakeBridge:
                def __init__(self) -> None:
                    self.exits: list[str] = []
                def start_native_assistant(self, wake_id: str, duration: int = 120) -> dict: return {"ok": True}
                def stop_native_assistant(self, wake_id: str) -> dict: return {"ok": True}
                def exit_native(self, wake_id: str | None = None) -> dict: self.exits.append(str(wake_id)); return {"ok": True}
                def post_native_asr(self, wake_id: str, text: str, final: bool = True) -> dict: return {"ok": True}
                def post_native_reply(self, wake_id: str, text: str, query: str = "", final: bool = True) -> dict: return {"ok": True}

            rec_started, rec_mode = threading.Event(), {"block": True}

            class _ToggleRecorder:
                def record(self, stop_ev: threading.Event) -> bytes:
                    rec_started.set()
                    if rec_mode["block"]:
                        stop_ev.wait(5.0)
                        return b""
                    return b"\x01\x00" * 1600

            bridge = _FakeBridge()
            agent = va.VoiceAgent(
                bridge, _ToggleRecorder(), (lambda _pcm: "hello from voice"), sess,
                chat_hub=hub, show_thinking=False, stream_replies=False, enable_meta_commands=True, cwd=str(root),
            )
            hub.attach_voice_hooks(cancel_voice_fn=agent.cancel_voice_turn)
            with ui.RemoteUIServer(hub, host="127.0.0.1", port=0, log_fn=lambda _m: None) as srv:
                srv.start()
                # Endpoint status exposed in /api/state.
                self.assertEqual(_req(srv, "GET", "/api/state")[2]["endpoint"], ep_sample)
                # Invalid non-boolean only_listening rejected with 400.
                self.assertEqual(_req(srv, "POST", "/api/cancel", {"only_listening": "yes"})[0], 400)
                self.assertEqual(_req(srv, "POST", "/api/cancel", {"only_listening": 1})[0], 400)

                # 1. Active text turn: only_listening=True must NOT cancel it.
                self.assertEqual(_req(srv, "POST", "/api/message", {"content": "keep running"})[0], 202)
                self.assertTrue(_wait_for(t_sig.exists, 4.0))
                st_c, _, res_c = _req(srv, "POST", "/api/cancel", {"only_listening": True})
                self.assertEqual((st_c, res_c["ok"], res_c["cancelled"]), (200, True, False))
                t_gate.write_text("go")
                self.assertTrue(_wait_idle(hub, 1))
                self.assertEqual(hub.snapshot()["turns"][-1]["status"], "done")

                # 2. Voice listening (before transcript/LLM): only_listening=True cancels cleanly and hands off to text.
                rec_started.clear()
                rec_mode["block"] = True
                self.assertTrue(agent.start_turn({"wakeID": "w-listen-1", "kind": "wake"}))
                self.assertTrue(rec_started.wait(3.0))
                self.assertTrue(_wait_for(lambda: hub.snapshot()["state"] == "listening", 3.0))
                tid = hub.snapshot()["active_target_id"]
                self.assertTrue(tid)
                st_l, _, res_l = _req(srv, "POST", "/api/cancel", {"target_id": tid, "only_listening": True})
                self.assertEqual((st_l, res_l["ok"], res_l["cancelled"], res_l["target_id"]), (200, True, True, tid))
                self.assertTrue(_wait_for(lambda: not hub.snapshot()["busy"] and hub.snapshot()["state"] == "idle", 4.0))
                self.assertIn("w-listen-1", bridge.exits)
                # Immediate text message succeeds right after listening teardown.
                self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed after listen"})[0], 202)
                self.assertTrue(_wait_idle(hub, 2))
                self.assertEqual(hub.snapshot()["turns"][-1]["reply"], "handoff ok")

                # 3. Voice turn already in LLM inference (thinking): only_listening=True must NOT cancel it.
                rec_started.clear()
                rec_mode["block"] = False
                self.assertTrue(agent.start_turn({"wakeID": "w-llm-2", "kind": "wake"}))
                self.assertTrue(_wait_for(v_sig.exists, 4.0))
                self.assertTrue(_wait_for(lambda: hub.snapshot()["active_turn"] is not None, 3.0))
                v_tid = hub.snapshot()["active_target_id"]
                st_v, _, res_v = _req(srv, "POST", "/api/cancel", {"target_id": v_tid, "only_listening": True})
                self.assertEqual((st_v, res_v["ok"], res_v["cancelled"]), (200, True, False))
                v_gate.write_text("go")
                self.assertTrue(_wait_idle(hub, 3))
                self.assertEqual(hub.snapshot()["turns"][-1]["status"], "done")
                self.assertEqual(hub.snapshot()["turns"][-1]["reply"], "voice done")
            agent.stop()
            hub.begin_close()
            sess.close()

    def test_smart_turn_missing_deps_fallback_floor_and_endpoint_status(self):
        class _Rec:
            def __init__(self, **kw) -> None:
                self.__dict__.update(kw)

        parser = va.build_parser(env={})
        logs: list[str] = []

        # 1. Missing faster_whisper/onnxruntime under default --endpoint-mode smart logs actionable hint & raises silence_s floor to 1.8s.
        def _fake_find_spec(name: str, *_a, **_k):
            return None if name in ("faster_whisper", "onnxruntime", "huggingface_hub", "numpy") else object()

        with mock.patch.object(td.importlib.util, "find_spec", side_effect=_fake_find_spec), \
             mock.patch.object(td, "_default_model_resolver", side_effect=ModuleNotFoundError("No module named 'huggingface_hub'")):
            args = parser.parse_args([])
            _, _, rec, fu = vrh.build_cli_io(
                parser, args, validate_url=lambda u: u, read_token=lambda: "tok",
                client_cls=lambda u, t: (u, t), transcriber_cls=lambda *_a: object(),
                recorder_cls=_Rec, transcriber_factory=lambda _a: object(), log_fn=logs.append,
            )
            self.assertIsNone(rec.turn_detector)
            self.assertIsNone(rec.vad)
            self.assertEqual(rec.silence_s, 1.8)
            self.assertEqual(fu.silence_s, 1.8)
            self.assertTrue(any("--with faster-whisper" in m and "Smart Turn v3 & Silero VAD" in m and "1.8s" in m for m in logs), logs)
            st = td.describe_endpoint_status(args, rec)
            self.assertEqual((st["requested"], st["active"], st["smart_turn"], st["silero_vad"], st["degraded"]), ("smart", "timer", False, False, True))
            self.assertEqual(st["silence_s"], 1.8)
            self.assertIn("timer fallback 1.8s", str(st["label"]))
            self.assertIn("--with faster-whisper", str(st["reason"]))

            # Higher explicit --silence-s is preserved even on fallback.
            args_hi = parser.parse_args(["--silence-s", "2.4"])
            _, _, rec_hi, fu_hi = vrh.build_cli_io(
                parser, args_hi, validate_url=lambda u: u, read_token=lambda: "tok",
                client_cls=lambda u, t: (u, t), transcriber_cls=lambda *_a: object(),
                recorder_cls=_Rec, transcriber_factory=lambda _a: object(), log_fn=lambda _m: None,
            )
            self.assertEqual((rec_hi.silence_s, fu_hi.silence_s), (2.4, 2.4))

            # Explicit --endpoint-mode timer keeps default 0.7s silence_s and is not marked degraded.
            timer_logs: list[str] = []
            args_tm = parser.parse_args(["--endpoint-mode", "timer"])
            _, _, rec_tm, fu_tm = vrh.build_cli_io(
                parser, args_tm, validate_url=lambda u: u, read_token=lambda: "tok",
                client_cls=lambda u, t: (u, t), transcriber_cls=lambda *_a: object(),
                recorder_cls=_Rec, transcriber_factory=lambda _a: object(), log_fn=timer_logs.append,
            )
            self.assertEqual((rec_tm.silence_s, fu_tm.silence_s, timer_logs), (0.7, 0.7, []))
            st_tm = td.describe_endpoint_status(args_tm, rec_tm)
            self.assertEqual((st_tm["active"], st_tm["degraded"]), ("timer", False))

        # 2. Healthy Smart Turn + Silero VAD reports clean non-degraded status.
        healthy_rec = _Rec(turn_detector=object(), vad=object(), silence_s=0.7)
        st_ok = td.describe_endpoint_status(parser.parse_args([]), healthy_rec)
        self.assertEqual(
            (st_ok["active"], st_ok["smart_turn"], st_ok["silero_vad"], st_ok["degraded"], st_ok["label"]),
            ("smart", True, True, False, "Smart Turn v3 + Silero VAD"),
        )

    def test_agy_stream_unlimited_timeout_default_env_override_and_cancel(self):
        import contextlib, io
        parser = va.build_parser(env={})
        # Default agy-stream timeout is 0.0 (unlimited), env OPENRAYNEO_AGY_TIMEOUT_S overrides it, explicit --timeout-s wins.
        self.assertEqual(vrh.validate_voice_args(parser, parser.parse_args([]), env={})[1], 0.0)
        self.assertEqual(vrh.validate_voice_args(parser, parser.parse_args(["--timeout-s", "0"]), env={})[1], 0.0)
        self.assertEqual(vrh.validate_voice_args(parser, parser.parse_args([]), env={"OPENRAYNEO_AGY_TIMEOUT_S": "600"})[1], 600.0)
        self.assertEqual(vrh.validate_voice_args(parser, parser.parse_args(["--timeout-s", "120"]), env={"OPENRAYNEO_AGY_TIMEOUT_S": "600"})[1], 120.0)
        self.assertEqual(vrh.validate_voice_args(parser, parser.parse_args(["--backend", "oneshot"]), env={"OPENRAYNEO_AGY_TIMEOUT_S": "600"})[1], 45.0)
        for bad_argv, bad_env in (
            (["--timeout-s", "-1"], {}),
            (["--backend", "oneshot", "--timeout-s", "0"], {}),
            ([], {"OPENRAYNEO_AGY_TIMEOUT_S": "bogus"}),
            ([], {"OPENRAYNEO_AGY_TIMEOUT_S": "-5"}),
        ):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ctx:
                vrh.validate_voice_args(parser, parser.parse_args(bad_argv), env=bad_env)
            self.assertEqual(ctx.exception.code, 2, (bad_argv, bad_env))

        # Live AgySession(timeout_s=0) waits across multiple poll ticks without timing out, and still cancels cleanly.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sig, gate = root / "s0", root / "g0"
            plan = {"turns": [
                {"events": [_ev_init("cid-inf-1"), {"_delay_s": 0.15}, _ev_res("slow ok")]},
                {"events": [{"_signal_file": str(sig), "_wait_file": str(gate), "_timeout_s": 10.0}, _ev_res("never")]},
            ]}
            sess, _ = _make_persist_session(root, plan, "inf_to", timeout_s=0.0)
            try:
                self.assertEqual(sess.timeout_s, 0.0)
                self.assertEqual(sess.respond("turn 1"), "slow ok")
                cancel_ev = threading.Event()
                err_box: list[BaseException] = []
                def _run():
                    try:
                        sess.respond("turn 2", cancel_event=cancel_ev)
                    except BaseException as exc:
                        err_box.append(exc)
                t = threading.Thread(target=_run, daemon=True)
                t.start()
                self.assertTrue(_wait_for(sig.exists, 4.0))
                cancel_ev.set()
                sess.cancel(cancel_event=cancel_ev)
                t.join(3.0)
                self.assertFalse(t.is_alive())
                self.assertEqual(len(err_box), 1)
                self.assertIsInstance(err_box[0], agy.TurnCancelledError)
            finally:
                sess.close()


if __name__ == "__main__":
    unittest.main()
