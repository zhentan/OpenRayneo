"""Hermetic unit & subprocess tests for agy_session.py (Contracts 1 & 2)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import agy_session as agy  # noqa: E402
from voice_agent_responder import AgentCommandError, AgentTimeoutError, TurnCancelledError  # noqa: E402


_STUB_SCRIPT = r"""
import json, os, subprocess, sys, time
from pathlib import Path

plan = json.loads(Path(os.environ["AGY_STUB_PLAN"]).read_text(encoding="utf-8"))
log_path = Path(os.environ["AGY_STUB_LOG"])
marker_path = Path(os.environ["AGY_STUB_MARKER"]) if os.environ.get("AGY_STUB_MARKER") else None

def record(entry):
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")

def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

record({"kind": "spawn", "pid": os.getpid(), "argv": sys.argv[1:], "cwd": os.getcwd(),
        "voice_env": os.environ.get("OPENRAYNEO_VOICE_AGENT", "")})

if plan.get("close_stdin_immediately"):
    sys.stdin.close()
    os.close(0)
    if ready_f := plan.get("closed_ready_file"):
        Path(ready_f).write_text("closed\n", encoding="utf-8")
    time.sleep(float(plan.get("close_sleep_s", 5.0)))
    sys.exit(1)

turn = 0
for raw in sys.stdin:
    if not raw.strip():
        continue
    msg = json.loads(raw)
    if marker_path is not None:
        prev = int(marker_path.read_text(encoding="utf-8").strip()) if marker_path.exists() else 0
        marker_path.write_text(str(prev + 1), encoding="utf-8")
    record({"kind": "turn", "pid": os.getpid(), "turn": turn, "content": msg.get("message", {}).get("content", "")})
    spec = plan["turns"][min(turn, len(plan["turns"]) - 1)]
    turn += 1
    if gfile := spec.get("spawn_grandchild_file"):
        gp = subprocess.Popen(
            [sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        Path(gfile).write_text(str(gp.pid), encoding="utf-8")
    for ev in spec.get("events", []):
        if ev.get("_sleep"):
            time.sleep(float(ev["_sleep"]))
        else:
            emit(ev)
    if spec.get("stderr"):
        sys.stderr.write(spec["stderr"] + "\n")
        sys.stderr.flush()
    if spec.get("stall_s"):
        time.sleep(float(spec["stall_s"]))
    if spec.get("exit_code") is not None:
        sys.exit(int(spec["exit_code"]))
"""


def _ev_init(cid: str) -> dict:
    return {"event": "init", "init": {"conversation_id": cid}}


def _ev_delta(idx: int, text: str, **extra) -> dict:
    return {"event": "step_update", "step_update": {"step_index": idx, "step_type": "agent_response", "text_delta": text, **extra}}


def _ev_tool(idx: int, name: str = "read_file", status: str = "running", **extra) -> dict:
    return {"event": "step_update", "step_update": {"step_index": idx, "step_type": "tool_call", "tool_name": name, "status": status, **extra}}


def _ev_res(response: str, status: str = "SUCCESS", **extra) -> dict:
    return {"event": "result", "result": {"status": status, "response": response, **extra}}


def _wait_dead(pid: int, timeout_s: float = 2.5) -> bool:
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        time.sleep(0.02)
    return False


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(ln) for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()] if path.exists() else []


class AgySessionUnitAndProtocolTests(unittest.TestCase):
    def _make_harness(self, tmp: str, plan: dict, *, marker: bool = False):
        tmp_path = Path(tmp)
        stub = tmp_path / "agy_stub.py"
        stub.write_text(_STUB_SCRIPT, encoding="utf-8")
        plan_path = tmp_path / "plan.json"
        plan_path.write_text(json.dumps(plan), encoding="utf-8")
        log_path = tmp_path / "log.jsonl"
        marker_path = tmp_path / "marker.txt" if marker else None
        real_popen, procs = subprocess.Popen, []

        def wrapped_popen(argv, **kwargs):
            env = dict(kwargs.get("env") or os.environ)
            env["AGY_STUB_PLAN"], env["AGY_STUB_LOG"] = str(plan_path), str(log_path)
            if marker_path is not None:
                env["AGY_STUB_MARKER"] = str(marker_path)
            kwargs["env"] = env
            proc = real_popen(argv, **kwargs)
            procs.append(proc)
            return proc

        return [sys.executable, str(stub)], plan_path, log_path, marker_path, wrapped_popen, procs

    def test_parsers_formatters_and_constructor_validation(self):
        self.assertTrue(agy.AgySession.manages_history)
        self.assertEqual(agy.AGY_MODES, ("accept-edits", "plan", "auto"))
        self.assertEqual((agy.DEFAULT_AGY_MODE, agy.DEFAULT_AGY_TIMEOUT_S), ("accept-edits", 0.0))

        for bad in ("", "not json", "[1, 2]", '{"no_event": 1}'):
            self.assertIsNone(agy.parse_stream_event(bad))
        self.assertEqual(agy.parse_stream_event(json.dumps(_ev_init("c1")))["event"], "init")
        self.assertIn("agy -r cid-99", agy.format_handoff_banner("cid-99"))
        self.assertEqual(agy.format_handoff_banner("   "), "")

        for non_tool in ({"step_type": "agent_response", "text_delta": "hi"}, {"step_type": "thinking"}, {}):
            self.assertIsNone(agy.format_tool_status(non_tool))

        t1 = agy.format_tool_status({
            "step_index": 2, "step_type": "tool_call", "tool_name": "run_command",
            "tool_args": {"command": "cargo test"}, "status": "STEP_STATUS_RUNNING",
        })
        self.assertIsNotNone(t1)
        self.assertFalse(t1.is_subagent)
        self.assertTrue(t1.is_active)
        self.assertEqual((t1.label, t1.hud_line), ("run_command: cargo test", "[run_command: cargo test]\n"))

        # Real agy 1.5.25 tool_info.parameters (capitalized keys) and subagent_info.subagents[] multi-worker list.
        t_real = agy.format_tool_status({
            "step_index": 6, "step_type": "tool_call",
            "tool_info": {"name": "run_command", "parameters": {"CommandLine": "ls -la linux/systemd"}},
            "status": "STEP_STATUS_RUNNING",
        })
        self.assertEqual((t_real.tool_name, t_real.label), ("run_command", "run_command: ls -la linux/systemd"))
        t_path = agy.format_tool_status({
            "step_index": 7, "step_type": "tool_call",
            "tool_info": {"name": "read_file", "parameters": {"Path": "src/main.rs"}},
        })
        self.assertEqual(t_path.label, "read_file: src/main.rs")
        s_multi = agy.format_tool_status({
            "step_index": 8, "step_type": "subagent", "status": "STEP_STATUS_RUNNING",
            "subagent_info": {"subagents": [
                {"name": "verifier", "status": "RUNNING"},
                {"role": "reviewer", "status": "RUNNING"},
                {"name": "finished", "status": "COMPLETED"},
            ]},
        })
        self.assertTrue(s_multi.is_subagent and s_multi.is_active)
        self.assertEqual(s_multi.subagent_names, ("verifier", "reviewer"))
        self.assertEqual(s_multi.label, "subagent: verifier, reviewer")

        # All 3 subagent representations: subagent_info dict, tool_name=="invoke_subagent", step_type=="subagent".
        s1 = agy.format_tool_status({"step_index": 3, "step_type": "tool_call", "subagent_info": {"name": "verifier"}, "status": "RUNNING"})
        s2 = agy.format_tool_status({"step_index": 4, "step_type": "tool_call", "tool_name": "invoke_subagent", "tool_args": {"name": "reviewer"}, "status": "running"})
        s3 = agy.format_tool_status({"step_index": 5, "step_type": "subagent", "summary": "lint pass", "status": "COMPLETED"})
        self.assertTrue(s1.is_subagent and s1.is_active and s1.subagent_name == "verifier" and "[subagent: verifier]" in s1.hud_line)
        self.assertTrue(s2.is_subagent and s2.is_active and s2.subagent_name == "reviewer" and "[subagent: reviewer]" in s2.hud_line)
        self.assertTrue(s3.is_subagent and (not s3.is_active) and s3.state == "done")

        for bad_kw in ({"agy_cmd": "  "}, {"mode": "bogus"}, {"resume_id": "c1", "continue_last": True},
                       {"timeout_s": -1}, {"timeout_s": float("nan")}, {"timeout_s": float("inf")}):
            with self.assertRaises(ValueError, msg=str(bad_kw)):
                agy.AgySession(**bad_kw)
        self.assertEqual((agy.AgySession(timeout_s=0).timeout_s, agy.AgySession(timeout_s=None).timeout_s), (0.0, 0.0))
        self.assertTrue(agy.AgySession().needs_initial_system_prompt)
        self.assertFalse(agy.AgySession(resume_id="cid-r").needs_initial_system_prompt)
        self.assertFalse(agy.AgySession(continue_last=True).needs_initial_system_prompt)
        self.assertIn("--continue", agy.AgySession(continue_last=True).build_argv(continue_last=True))
        self.assertNotIn("--dangerously-skip-permissions", agy.AgySession().build_argv())
        self.assertIn("--dangerously-skip-permissions", agy.AgySession(skip_permissions=True).build_argv())

    def test_warm_multi_turn_lazy_init_flags_cwd_env_and_single_handoff_banner(self):
        with tempfile.TemporaryDirectory() as tmp:
            ws = Path(tmp) / "workspace_dir"
            ws.mkdir()
            plan = {"turns": [
                {"events": [_ev_init("cid-warm-1"), _ev_delta(1, "hello 1"), _ev_res("hello 1", conversation_id="cid-warm-1")]},
                {"events": [_ev_delta(2, "hello 2"), _ev_res("hello 2", conversation_id="cid-warm-1")]},
            ]}
            cmd, _, log_path, _, popen, procs = self._make_harness(tmp, plan)
            logs: list[str] = []
            with agy.AgySession(
                agy_cmd=cmd, cwd=ws, mode="plan", project="custom-proj", model="custom-llm",
                timeout_s=5.0, log_fn=logs.append, popen=popen,
            ) as sess:
                # Lazy startup: start() does not block waiting for init (init arrives only after turn 1 user event).
                self.assertIsNone(sess.pid)
                pid_started = sess.start()
                self.assertIsNotNone(pid_started)
                self.assertTrue(sess.needs_initial_system_prompt)

                self.assertEqual(sess.respond("first prompt"), "hello 1")
                pid1 = sess.pid
                self.assertEqual((pid1, sess.conversation_id, sess.needs_initial_system_prompt), (pid_started, "cid-warm-1", False))

                self.assertEqual(sess.respond("second prompt"), "hello 2")
                self.assertEqual(sess.pid, pid1, "must reuse the exact same warm PID across turns")
                self.assertEqual(sess.snapshot().num_turns, 2)

            entries = _read_jsonl(log_path)
            spawns = [e for e in entries if e["kind"] == "spawn"]
            turns = [e for e in entries if e["kind"] == "turn"]
            self.assertEqual(len(spawns), 1)
            self.assertEqual(Path(spawns[0]["cwd"]).resolve(), ws.resolve())
            self.assertEqual(spawns[0]["voice_env"], "1")
            argv = spawns[0]["argv"]
            self.assertNotIn("--disable-slash-commands", argv)
            for flag, val in (("--input-format", "stream-json"), ("--output-format", "stream-json"),
                              ("--mode", "plan"), ("--project", "custom-proj"), ("--model", "custom-llm")):
                self.assertEqual(argv[argv.index(flag) + 1], val)
            self.assertEqual([t["content"] for t in turns], ["first prompt", "second prompt"])
            self.assertEqual(len([m for m in logs if "agy -r cid-warm-1" in m]), 1, logs)
            self.assertTrue(all(p.poll() is not None for p in procs))

    def test_monotonic_on_delta_authoritative_result_rule_and_denied_actions(self):
        cases = [
            ("ab_ws_tool_cd", [_ev_delta(1, "ab  "), _ev_tool(2), _ev_tool(2, status="done"), _ev_delta(3, "cd"), _ev_res("ab\ncd")],
             ["ab", "ab\ncd"], "ab\ncd"),
            ("same_step_ws_then_char", [_ev_delta(1, "ab"), _ev_delta(1, "  "), _ev_delta(1, "c"), _ev_res("ab  c")],
             ["ab", "ab  c"], "ab  c"),
            ("leading_ws_x_tool_y", [_ev_delta(1, "  "), _ev_delta(1, "  x"), _ev_tool(2, "run_command"), _ev_delta(3, "y"), _ev_res("x\ny")],
             ["x", "x\ny"], "x\ny"),
            ("x_tool_x_nl_y", [_ev_delta(1, "x"), _ev_tool(2), _ev_delta(3, "x\ny"), _ev_res("x\nx\ny")],
             ["x", "x\nx\ny"], "x\nx\ny"),
            ("x_x_res_x_nl_x", [_ev_delta(1, "x"), _ev_tool(2), _ev_delta(3, "x"), _ev_res("x\nx")],
             ["x", "x\nx"], "x\nx"),
            ("x_x_res_x_nl_x_nl_z", [_ev_delta(1, "x"), _ev_tool(2), _ev_delta(3, "x"), _ev_res("x\nx\nz")],
             ["x", "x\nx"], "x\nx\nz"),
            ("cat_tool_dog_nl", [_ev_delta(1, "cat"), _ev_tool(2, "run_command"), _ev_delta(3, "dog"), _ev_res("cat\ndog")],
             ["cat", "cat\ndog"], "cat\ndog"),
            ("cat_tool_dog_concat", [_ev_delta(1, "cat"), _ev_tool(2, "run_command"), _ev_delta(3, "dog"), _ev_res("catdog")],
             ["cat", "cat\ndog"], "cat\ndog"),
            ("zero_steps_res", [_ev_res("direct only")], [], "direct only"),
            ("single_step_empty_res", [_ev_delta(1, "only step"), _ev_res("")], ["only step"], "only step"),
        ]
        error_turns = [
            {"events": [_ev_res("", denied_actions=["run_command", {"tool": "edit_file"}])]},
            {"events": [_ev_res("", status="ERROR", error="quota hit")]},
            {"events": [{"event": "error", "error": {"message": "stream fault"}}]},
            {"events": [_ev_res("")]},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            plan = {"turns": [{"events": evs} for _, evs, _, _ in cases] + error_turns}
            cmd, _, _, _, popen, _ = self._make_harness(tmp, plan)
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=5.0, popen=popen, log_fn=lambda _: None) as sess:
                for label, _, exp_deltas, exp_ans in cases:
                    deltas: list[str] = []
                    ans = sess.respond(f"case {label}", on_delta=deltas.append)
                    self.assertTrue(all(b.startswith(a) for a, b in zip(deltas, deltas[1:])), f"{label}: {deltas}")
                    self.assertEqual(deltas, exp_deltas, label)
                    self.assertEqual(ans, exp_ans, label)

                with self.assertRaises(AgentCommandError) as denied_ctx:
                    sess.respond("denied turn")
                dmsg = str(denied_ctx.exception)
                for needle in ("run_command", "edit_file", "--dangerously-skip-permissions", "--mode auto", "settings.json"):
                    self.assertIn(needle, dmsg)
                with self.assertRaisesRegex(AgentCommandError, "quota hit"):
                    sess.respond("status error")
                with self.assertRaisesRegex(AgentCommandError, "stream fault"):
                    sess.respond("stream error")
                with self.assertRaisesRegex(AgentCommandError, "empty reply"):
                    sess.respond("empty turn")

    def test_overlapping_concurrent_subagents_and_tool_step_index_tracking(self):
        with tempfile.TemporaryDirectory() as tmp:
            plan = {"turns": [{"events": [
                _ev_init("cid-sub"),
                _ev_tool(1, "run_command", "running", tool_info={"name": "run_command", "parameters": {"CommandLine": "pytest"}}),
                {"event": "step_update", "step_update": {"step_index": 2, "step_type": "tool_call", "subagent_info": {"subagents": [{"name": "verifier", "status": "RUNNING"}, {"role": "auditor", "status": "RUNNING"}]}, "status": "running"}},
                {"event": "step_update", "step_update": {"step_index": 2, "step_type": "tool_call", "subagent_info": {"subagents": [{"name": "verifier", "status": "RUNNING"}, {"role": "auditor", "status": "RUNNING"}]}, "status": "RUNNING"}},
                _ev_tool(3, "invoke_subagent", "running", tool_args={"name": "reviewer"}),
                {"event": "step_update", "step_update": {"step_index": 2, "step_type": "tool_call", "subagent_info": {"subagents": [{"name": "verifier", "status": "COMPLETED"}, {"role": "auditor", "status": "COMPLETED"}]}, "status": "done"}},
                _ev_tool(1, "run_command", "completed"),
                {"event": "step_update", "step_update": {"step_index": 3, "step_type": "subagent", "status": "done"}},
                _ev_delta(4, "all good"),
                _ev_res("all good"),
            ]}]}
            cmd, _, _, _, popen, _ = self._make_harness(tmp, plan)
            states, activities = [], []
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=5.0, on_state=states.append, on_activity=activities.append, popen=popen, log_fn=lambda _: None) as sess:
                self.assertEqual(sess.respond("check all"), "all good")

            self.assertEqual([(a.step_index, a.is_subagent, a.subagent_names) for a in activities],
                             [(1, False, ()), (2, True, ("verifier", "auditor")), (3, True, ("reviewer",))])
            snaps = [(s.state, s.active_tool, s.subagents) for s in states]
            self.assertIn(("tool", "run_command: pytest", ("verifier", "auditor", "reviewer")), snaps)
            self.assertIn(("tool", "run_command: pytest", ("reviewer",)), snaps)
            self.assertIn(("tool", "", ("reviewer",)), snaps)
            self.assertEqual((states[-1].state, states[-1].active_tool, states[-1].subagents), ("idle", "", ()))

    def test_zero_replay_crash_safety_and_post_init_prompt_lifetime(self):
        # (a) Warm child killed while idle -> reaped automatically AND surviving stderr=DEVNULL PGID worker is killed -> respawns with --resume.
        with tempfile.TemporaryDirectory() as tmp:
            gfile = Path(tmp) / "idle_worker.pid"
            plan = {"turns": [{"events": [_ev_init("cid-respawn"), _ev_res("ok")], "spawn_grandchild_file": str(gfile)}]}
            cmd, _, log_path, _, popen, procs = self._make_harness(tmp, plan)
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=5.0, popen=popen, log_fn=lambda _: None) as sess:
                self.assertEqual(sess.respond("t1"), "ok")
                pid1, gpid = sess.pid, int(gfile.read_text(encoding="utf-8").strip())
                procs[0].kill()
                self.assertTrue(_wait_dead(pid1, timeout_s=2.5), f"idle dead warm child {pid1} lingered as zombie")
                self.assertTrue(_wait_dead(gpid, timeout_s=2.5), f"PGID worker {gpid} outlived idle warm child {pid1}")
                self.assertIsNotNone(procs[0].poll())
                self.assertFalse(sess.snapshot().alive)
                self.assertEqual(sess.respond("t2"), "ok")
                self.assertNotEqual(sess.pid, pid1)
            spawns = [e for e in _read_jsonl(log_path) if e["kind"] == "spawn"]
            self.assertEqual(len(spawns), 2)
            self.assertEqual(spawns[1]["argv"][spawns[1]["argv"].index("--resume") + 1], "cid-respawn")

        # (a2) Child exiting right after result (during on_state callback while _turn_active is still True) is reaped in finally.
        with tempfile.TemporaryDirectory() as tmp:
            plan = {"turns": [{"events": [_ev_init("cid-race"), _ev_res("ok")], "exit_code": 0}]}
            cmd, _, _, _, popen, procs = self._make_harness(tmp, plan)
            def _slow_state(info):
                if info.state == "idle" and procs:
                    time.sleep(0.15)  # let child exit and stderr EOF fire while _turn_active is still True
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=5.0, popen=popen, log_fn=lambda _: None) as sess:
                self.assertEqual(sess.respond("t1", on_state=_slow_state), "ok")
                self.assertTrue(_wait_dead(procs[0].pid, timeout_s=2.0), "post-result exiting child remained zombie")
                self.assertIsNotNone(procs[0].poll())
                self.assertFalse(sess.snapshot().alive)

        # (b) Live stub records durable marker and exits with ZERO step_updates -> marker == 1 (ZERO replay!), preserves cid.
        with tempfile.TemporaryDirectory() as tmp:
            plan = {"turns": [{"events": [], "stderr": "sudden crash", "exit_code": 2}]}
            cmd, _, log_path, marker_path, popen, procs = self._make_harness(tmp, plan, marker=True)
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, resume_id="cid-noreplay", timeout_s=5.0, popen=popen, log_fn=lambda _: None) as sess:
                sess.start()
                with self.assertRaisesRegex(AgentCommandError, "exited 2: sudden crash"):
                    sess.respond("side-effecting turn")
                self.assertEqual(marker_path.read_text(encoding="utf-8").strip(), "1", "MUST NOT replay")
                self.assertEqual(sess.conversation_id, "cid-noreplay")
                self.assertEqual(len([e for e in _read_jsonl(log_path) if e["kind"] == "spawn"]), 1)
                self.assertIsNotNone(procs[0].poll())

        # (b2) Live child closes stdin -> BrokenPipeError NEVER retries, preserves cid.
        with tempfile.TemporaryDirectory() as tmp:
            closed_flag = Path(tmp) / "stdin_closed"
            plan_pipe = {"close_stdin_immediately": True, "closed_ready_file": str(closed_flag), "close_sleep_s": 5.0, "turns": []}
            cmd, _, log_path, _, popen, procs = self._make_harness(tmp, plan_pipe)
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, resume_id="cid-pipe", timeout_s=5.0, popen=popen, log_fn=lambda _: None) as sess:
                sess.start()
                end = time.monotonic() + 3.0
                while time.monotonic() < end and not closed_flag.exists():
                    time.sleep(0.01)
                self.assertTrue(closed_flag.exists(), "stub never closed stdin")
                self.assertIsNone(procs[0].poll(), "stub must still be alive when stdin write is attempted")
                with self.assertRaisesRegex(AgentCommandError, "failed to send prompt to agy"):
                    sess.respond("broken pipe")
                self.assertEqual(sess.conversation_id, "cid-pipe")
                self.assertEqual(len([e for e in _read_jsonl(log_path) if e["kind"] == "spawn"]), 1)
                self.assertIsNotNone(procs[0].poll())

        # (c) Fresh child emits init(cid-1) then dies before result -> needs_initial_system_prompt flips False on init;
        #     next turn spawns replacement child (pid2 != pid1) with --resume cid-1 and raw next transcript.
        with tempfile.TemporaryDirectory() as tmp:
            plan1 = {"turns": [{"events": [_ev_init("cid-init-crash")], "exit_code": 1}]}
            cmd, plan_path, log_path, _, popen, procs = self._make_harness(tmp, plan1)
            prompt_flags: list[bool] = []
            with agy.AgySession(
                agy_cmd=cmd, cwd=tmp, timeout_s=5.0, popen=popen, log_fn=lambda _: None,
                on_state=lambda info: prompt_flags.append(info.needs_initial_system_prompt),
            ) as sess:
                self.assertTrue(sess.needs_initial_system_prompt)
                with self.assertRaises(AgentCommandError):
                    sess.respond("sys + turn 1")
                self.assertIn(False, prompt_flags, "must flip False immediately on init")
                self.assertFalse(sess.needs_initial_system_prompt)
                self.assertEqual(sess.conversation_id, "cid-init-crash")
                pid1 = procs[0].pid
                self.assertIsNotNone(procs[0].poll())

                plan_path.write_text(json.dumps({"turns": [{"events": [_ev_res("recovered")]}]}), encoding="utf-8")
                self.assertEqual(sess.respond("raw next transcript"), "recovered")
                self.assertNotEqual(procs[1].pid, pid1)

            entries = _read_jsonl(log_path)
            spawns = [e for e in entries if e["kind"] == "spawn"]
            turns = [e for e in entries if e["kind"] == "turn"]
            self.assertEqual(spawns[1]["argv"][spawns[1]["argv"].index("--resume") + 1], "cid-init-crash")
            self.assertEqual(turns[1]["content"], "raw next transcript")

        # (c2) step_update carrying conversation_id (without init) also flips needs_initial_system_prompt False.
        with tempfile.TemporaryDirectory() as tmp:
            plan = {"turns": [{"events": [_ev_delta(1, "hi", conversation_id="cid-step")], "exit_code": 1}]}
            cmd, _, _, _, popen, _ = self._make_harness(tmp, plan)
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=5.0, popen=popen, log_fn=lambda _: None) as sess:
                with self.assertRaises(AgentCommandError):
                    sess.respond("turn 1")
                self.assertEqual((sess.needs_initial_system_prompt, sess.conversation_id), (False, "cid-step"))

    def test_persistent_timeout_kills_grandchild_no_retry_and_preserves_cid(self):
        with tempfile.TemporaryDirectory() as tmp:
            gpid_file = Path(tmp) / "gpid_timeout.txt"
            plan1 = {"turns": [{"events": [_ev_init("cid-to-1")], "spawn_grandchild_file": str(gpid_file), "stall_s": 30}]}
            cmd, plan_path, log_path, marker_path, popen, procs = self._make_harness(tmp, plan1, marker=True)
            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=0.45, popen=popen, log_fn=lambda _: None) as sess:
                started = time.monotonic()
                with self.assertRaises(AgentTimeoutError):
                    sess.respond("slow turn")
                self.assertLess(time.monotonic() - started, 3.0)
                self.assertEqual(marker_path.read_text(encoding="utf-8").strip(), "1", "timeout must NEVER retry")
                self.assertEqual(sess.conversation_id, "cid-to-1")
                self.assertIsNotNone(procs[0].poll(), "timed-out child must be reaped")
                gpid = int(gpid_file.read_text(encoding="utf-8").strip())
                self.assertTrue(_wait_dead(gpid), f"grandchild {gpid} survived timeout")

                plan_path.write_text(json.dumps({"turns": [{"events": [_ev_res("resumed ok")]}]}), encoding="utf-8")
                self.assertEqual(sess.respond("after timeout"), "resumed ok")
            spawns = [e for e in _read_jsonl(log_path) if e["kind"] == "spawn"]
            self.assertEqual(spawns[1]["argv"][spawns[1]["argv"].index("--resume") + 1], "cid-to-1")

    def test_cancel_lock_safety_grandchild_cleanup_and_full_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            gpid_file = Path(tmp) / "gpid_cancel.txt"
            plan1 = {"turns": [{"events": [
                _ev_init("cid-cx-1"), _ev_tool(1, "run_command"), _ev_delta(2, "working"),
            ], "spawn_grandchild_file": str(gpid_file), "stall_s": 30}]}
            cmd, plan_path, log_path, marker_path, popen, procs = self._make_harness(tmp, plan1, marker=True)
            saw_tool, cb_snaps, logs = threading.Event(), [], []

            with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=10.0, popen=popen, log_fn=logs.append) as sess:
                def _on_act(_act):
                    # Calling snapshot() inside callback proves callbacks run OUTSIDE _proc_lock (no deadlock).
                    cb_snaps.append(sess.snapshot())
                    saw_tool.set()

                canceller = threading.Thread(target=lambda: saw_tool.wait(3.0) and sess.cancel(), daemon=True)
                canceller.start()
                with self.assertRaises(TurnCancelledError):
                    sess.respond("cancellable turn", on_activity=_on_act)
                canceller.join(timeout=3.0)
                self.assertTrue(cb_snaps and cb_snaps[0].state == "tool")
                self.assertEqual(marker_path.read_text(encoding="utf-8").strip(), "1", "cancel must NOT retry")
                self.assertEqual(sess.conversation_id, "cid-cx-1")
                self.assertIsNotNone(procs[0].poll())
                self.assertTrue(_wait_dead(int(gpid_file.read_text(encoding="utf-8").strip())))

                # Re-entrant cancel() directly from inside on_delta must also never deadlock.
                plan_path.write_text(json.dumps({"turns": [{"events": [_ev_delta(1, "stop me")], "stall_s": 10}]}), encoding="utf-8")
                with self.assertRaises(TurnCancelledError):
                    sess.respond("reentrant", on_delta=lambda _d: sess.cancel())
                self.assertEqual(sess.conversation_id, "cid-cx-1")

                # Resume turn succeeds, then reset() clears cid, resume_id, continue_last, num_turns, active_tool, subagents.
                plan_path.write_text(json.dumps({"turns": [{"events": [_ev_delta(1, "hi"), _ev_res("hi", conversation_id="cid-cx-1")]}]}), encoding="utf-8")
                self.assertEqual(sess.respond("resume turn"), "hi")
                self.assertEqual(sess.snapshot().num_turns, 1)

                reset_states: list[agy.AgySessionInfo] = []
                sess._on_state = reset_states.append
                sess.reset()
                snap = sess.snapshot()
                self.assertEqual((snap.conversation_id, snap.num_turns, snap.active_tool, snap.subagents, snap.alive, snap.needs_initial_system_prompt),
                                 (None, 0, "", (), False, True))
                self.assertTrue(reset_states and reset_states[-1].state == "idle")

                # Next turn gets fresh cid & logs new handoff banner without --resume/--continue.
                plan_path.write_text(json.dumps({"turns": [{"events": [_ev_init("cid-fresh"), _ev_res("brand new")]}]}), encoding="utf-8")
                self.assertEqual(sess.respond("fresh chat"), "brand new")
                self.assertEqual(sess.conversation_id, "cid-fresh")
                self.assertTrue(any("agy -r cid-fresh" in m for m in logs))

            spawns = [e for e in _read_jsonl(log_path) if e["kind"] == "spawn"]
            self.assertIn("--resume", spawns[1]["argv"])
            self.assertNotIn("--resume", spawns[-1]["argv"])
            self.assertNotIn("--continue", spawns[-1]["argv"])
            self.assertTrue(all(p.poll() is not None for p in procs))

        # Verify reset() also clears initial resume_id and continue_last before any turn runs.
        with tempfile.TemporaryDirectory() as tmp:
            plan = {"turns": [{"events": [_ev_init("cid-after-reset"), _ev_res("ok")]}]}
            for init_kw in ({"resume_id": "cid-pre"}, {"continue_last": True}):
                cmd, _, log_path, _, popen, _ = self._make_harness(tmp, plan)
                if log_path.exists():
                    log_path.unlink()
                with agy.AgySession(agy_cmd=cmd, cwd=tmp, timeout_s=5.0, popen=popen, log_fn=lambda _: None, **init_kw) as sess:
                    self.assertFalse(sess.needs_initial_system_prompt)
                    sess.reset()
                    self.assertTrue(sess.needs_initial_system_prompt)
                    self.assertIsNone(sess.conversation_id)
                    self.assertEqual(sess.respond("hi"), "ok")
                argv = [e for e in _read_jsonl(log_path) if e["kind"] == "spawn"][0]["argv"]
                self.assertNotIn("--resume", argv)
                self.assertNotIn("--continue", argv)


if __name__ == "__main__":
    unittest.main()
