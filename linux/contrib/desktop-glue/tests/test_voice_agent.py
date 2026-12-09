"""Hermetic tests for rayneo_voice_agent.py, rayneo_dictate.py --crown-mode, and systemd unit."""

from __future__ import annotations

import contextlib
import io
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
LINUX_DIR = GLUE_DIR.parent.parent
for p in (str(TESTS_DIR), str(GLUE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from test_desktop_glue import FakeClient, MockBridge, event, make_dictator, native  # noqa: E402
import rayneo_dictate  # noqa: E402
import rayneo_voice_agent  # noqa: E402


class FakeVoiceClient(FakeClient):
    def __init__(self, snapshots=(), asr_error=None, reply_error=None):
        super().__init__(snapshots or [native()])
        self.asr_error = asr_error
        self.reply_error = reply_error

    def post_native_asr(self, wake_id, text, final=True):
        self.calls.append(("post_native_asr", wake_id, text, final))
        if self.asr_error is not None:
            raise self.asr_error
        return {"sent": "asr", "wakeID": wake_id, "visible": "unverified"}

    def post_native_reply(self, wake_id, text, query=""):
        self.calls.append(("post_native_reply", wake_id, text, query))
        if self.reply_error is not None:
            raise self.reply_error
        return {"sent": "reply", "wakeID": wake_id, "sid": wake_id.replace("-", "").lower(),
                "visible": "unverified"}


class ResponderAndFormattingTests(unittest.TestCase):
    def test_presets_agent_cmd_and_no_shell_injection(self):
        self.assertEqual(rayneo_voice_agent.resolve_agent_argv("claude"), ["claude", "-p"])
        self.assertEqual(rayneo_voice_agent.resolve_agent_argv("codex"), ["codex", "exec", "-s", "read-only"])
        self.assertEqual(
            rayneo_voice_agent.resolve_agent_argv("agy"),
            [
                "agy", "-p", "{prompt}",
                "--model", "gemini-4-hydrogen-low",
                "--output-format", "stream-json",
                "--disable-slash-commands",
            ],
        )
        self.assertEqual(
            rayneo_voice_agent.resolve_agent_argv("claude", 'my-cli --flag "a b" {prompt}'),
            ["my-cli", "--flag", "a b", "{prompt}"],
        )
        for bad_cmd in ("   ", "{prompt} --flag", "/bin/{prompt}"):
            with self.assertRaises(ValueError):
                rayneo_voice_agent.resolve_agent_argv("claude", bad_cmd)
        with self.assertRaises(ValueError):
            rayneo_voice_agent.resolve_agent_argv("unknown")

        # build_invocation keeps argv[0] verbatim and substitutes only argv[1:].
        self.assertEqual(
            rayneo_voice_agent.AgentResponder(["{prompt}", "--msg", "{prompt}"]).build_invocation("pwn"),
            (["{prompt}", "--msg", "pwn"], None),
        )
        self.assertEqual(
            rayneo_voice_agent.AgentResponder(["{prompt}", "--flag"]).build_invocation("pwn"),
            (["{prompt}", "--flag"], b"pwn"),
        )

        stdin_responder = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import sys; print('ECHO:' + sys.stdin.read())"], timeout_s=5.0,
        )
        self.assertEqual(stdin_responder.respond("hello glasses"), "ECHO:hello glasses")

        with tempfile.TemporaryDirectory() as tmp:
            canary = Path(tmp) / "pwned"
            payload = f"$(touch {canary}); `touch {canary}` | hi"
            arg_responder = rayneo_voice_agent.AgentResponder(
                [sys.executable, "-c", "import sys; print(sys.argv[1])", "{prompt}"], timeout_s=5.0,
            )
            self.assertEqual(arg_responder.respond(payload), payload)
            self.assertFalse(canary.exists(), "shell metacharacters must never execute")

    def test_responder_timeout_cancel_and_error_paths(self):
        procs, real_popen = [], subprocess.Popen

        def tracking_popen(argv, **kwargs):
            self.assertIs(kwargs.get("shell"), False)
            proc = real_popen(argv, **kwargs)
            procs.append(proc)
            return proc

        sleeper = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import time; time.sleep(30)"], timeout_s=0.25, popen=tracking_popen,
        )
        started = time.monotonic()
        with self.assertRaises(rayneo_voice_agent.AgentTimeoutError):
            sleeper.respond("hi")
        self.assertLess(time.monotonic() - started, 2.5)

        cancel = threading.Event()
        threading.Timer(0.15, cancel.set).start()
        long_sleeper = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import time; time.sleep(30)"], timeout_s=15.0, popen=tracking_popen,
        )
        started = time.monotonic()
        with self.assertRaises(rayneo_voice_agent.TurnCancelledError):
            long_sleeper.respond("hi", cancel_event=cancel)
        self.assertLess(time.monotonic() - started, 2.5)
        self.assertTrue(all(p.returncode is not None for p in procs))

        failer = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import sys; sys.stderr.write('boom\\n'); sys.exit(2)"], timeout_s=5.0,
        )
        with self.assertRaisesRegex(rayneo_voice_agent.AgentCommandError, "exited 2: boom"):
            failer.respond("hi")
        empty = rayneo_voice_agent.AgentResponder([sys.executable, "-c", "print('   ')"], timeout_s=5.0)
        with self.assertRaisesRegex(rayneo_voice_agent.AgentCommandError, "empty reply"):
            empty.respond("hi")
        missing = rayneo_voice_agent.AgentResponder(["/nonexistent/openrayneo-agent-bin"], timeout_s=5.0)
        with self.assertRaises(rayneo_voice_agent.AgentCommandError):
            missing.respond("hi")

    def test_grandchild_process_group_killed_on_timeout_and_cancel(self):
        spawn_grandchild = (
            "import signal, subprocess, sys, time; "
            "p = subprocess.Popen([sys.executable, '-c', "
            "'import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)']); "
            "open(sys.argv[1], 'w').write(str(p.pid)); time.sleep(30)"
        )
        for mode in ("timeout", "cancel"):
            with tempfile.TemporaryDirectory() as tmp:
                pid_file, cancel = Path(tmp) / "gpid", threading.Event()
                if mode == "cancel":
                    def _trigger(pf=pid_file, ev=cancel):
                        end = time.monotonic() + 3.0
                        while time.monotonic() < end and not pf.exists():
                            time.sleep(0.02)
                        ev.set()
                    threading.Thread(target=_trigger, daemon=True).start()
                responder = rayneo_voice_agent.AgentResponder(
                    [sys.executable, "-c", spawn_grandchild, str(pid_file)],
                    timeout_s=0.35 if mode == "timeout" else 10.0,
                )
                expected = (rayneo_voice_agent.AgentTimeoutError if mode == "timeout"
                            else rayneo_voice_agent.TurnCancelledError)
                with self.assertRaises(expected):
                    responder.respond("hi", cancel_event=cancel)
                gpid = int(pid_file.read_text(encoding="utf-8").strip())
                end, dead = time.monotonic() + 2.0, False
                while time.monotonic() < end:
                    try:
                        os.kill(gpid, 0)
                        time.sleep(0.02)
                    except ProcessLookupError:
                        dead = True
                        break
                self.assertTrue(dead, f"grandchild {gpid} survived {mode}")

    def test_clip_reply_and_format_prompt(self):
        self.assertEqual(rayneo_voice_agent.clip_reply("  short answer \n"), "short answer")
        huge = ("word " * 600).strip()
        clipped = rayneo_voice_agent.clip_reply(huge, max_chars=2000)
        self.assertLessEqual(len(clipped), 2000)
        self.assertTrue(clipped.endswith("..."))
        self.assertFalse(clipped[:-3].endswith(" "))

        solid = "x" * 2500
        solid_clipped = rayneo_voice_agent.clip_reply(solid, max_chars=2000)
        self.assertEqual(len(solid_clipped), 2000)
        self.assertTrue(solid_clipped.endswith("..."))

        self.assertEqual(rayneo_voice_agent.format_prompt("status?", []), "status?")
        self.assertEqual(
            rayneo_voice_agent.format_prompt("status?", [], system_prompt="Be brief."),
            "Be brief.\n\nstatus?",
        )
        multi = rayneo_voice_agent.format_prompt("and tests?", [("status?", "clean")])
        self.assertIn("User: status?", multi)
        self.assertIn("Assistant: clean", multi)
        self.assertTrue(multi.endswith("User: and tests?"))


class VoiceAgentLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.servers = []

    def tearDown(self):
        for server in self.servers:
            server.close()

    def test_full_loopback_http_asr_and_reply_with_clipping_and_no_proxy(self):
        bridge = MockBridge({
            ("POST", "/v1/assistant/native/start"): (200, native(active=True, capturing=True, wake_id="w1"), 0),
            ("POST", "/v1/assistant/native/stop"): (200, native(active=True, wake_id="w1"), 0),
            ("POST", "/v1/assistant/native/asr"): (202, {"sent": "asr", "wakeID": "w1", "visible": "unverified"}, 0),
            ("POST", "/v1/assistant/native/reply"): (202, {"sent": "reply", "wakeID": "w1", "sid": "w1", "visible": "unverified"}, 0),
        })
        self.servers.append(bridge)
        proxy = MockBridge({("POST", "/v1/assistant/native/asr"): (200, {}, 0)})
        self.servers.append(proxy)

        client = rayneo_voice_agent.VoiceBridgeClient(bridge.url, token="tok-voice", timeout_s=2.0)
        huge_answer = "A" * 2400
        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x10\x00" * 8000, lambda _p: "Check the build",
            lambda prompt, _c: huge_answer if prompt == "Check the build" else "bad",
        )
        with mock.patch.dict(os.environ, {"http_proxy": proxy.url, "HTTP_PROXY": proxy.url}):
            self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
            agent.wait(5.0)

        self.assertEqual(proxy.requests, [])
        self.assertEqual([(r["method"], r["path"]) for r in bridge.requests], [
            ("POST", "/v1/assistant/native/start"), ("POST", "/v1/assistant/native/stop"),
            ("POST", "/v1/assistant/native/asr"), ("POST", "/v1/assistant/native/reply"),
        ])
        for req in bridge.requests:
            self.assertEqual(req["headers"]["Authorization"], "Bearer tok-voice")
        asr_body = bridge.posts("/v1/assistant/native/asr")[0]["json"]
        self.assertEqual(asr_body, {"wakeID": "w1", "text": "Check the build", "final": True})
        reply_body = bridge.posts("/v1/assistant/native/reply")[0]["json"]
        self.assertEqual(reply_body["wakeID"], "w1")
        self.assertEqual(reply_body["query"], "Check the build")
        self.assertEqual(len(reply_body["text"]), 2000)
        self.assertTrue(reply_body["text"].endswith("..."))

    def test_multi_turn_next_round_history_and_clear_on_wake_or_exit(self):
        client = FakeVoiceClient()
        transcripts = iter(["first question", "follow up", "fresh session"])
        seen_prompts = []

        def responder(prompt, _cancel):
            seen_prompts.append(prompt)
            return f"reply #{len(seen_prompts)}"

        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x01\x00" * 4000, lambda _p: next(transcripts), responder, max_history=2,
        )

        self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
        agent.wait(5.0)
        self.assertEqual(seen_prompts[0], "first question")
        self.assertEqual(agent.history, [("first question", "reply #1")])

        # next_round preserves rolling history.
        self.assertTrue(agent.start_turn(event(2, "next_round", "w2", rc=1)))
        agent.wait(5.0)
        self.assertIn("User: first question", seen_prompts[1])
        self.assertIn("Assistant: reply #1", seen_prompts[1])
        self.assertIn("User: follow up", seen_prompts[1])
        self.assertEqual(len(agent.history), 2)

        # exit clears history.
        agent.on_exit(event(3, "exit", "w2"))
        self.assertEqual(agent.history, [])

        # New wake starts fresh with empty history.
        self.assertTrue(agent.start_turn(event(4, "wake", "w3", rc=1)))
        agent.wait(5.0)
        self.assertEqual(seen_prompts[2], "fresh session")
        self.assertEqual(agent.history, [("fresh session", "reply #3")])

    def test_mid_inference_exit_aborts_without_posting_reply(self):
        client = FakeVoiceClient()
        in_inference = threading.Event()
        real_responder = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import time; time.sleep(30)"], timeout_s=15.0,
        )

        def slow_responder(prompt, cancel):
            in_inference.set()
            return real_responder.respond(prompt, cancel_event=cancel)

        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x01\x00" * 4000, lambda _p: "long running question", slow_responder,
        )
        self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
        self.assertTrue(in_inference.wait(3.0))

        agent.on_exit(event(2, "exit", "w1"))
        agent.wait(3.0)
        self.assertFalse(agent.busy)
        self.assertEqual([c for c in client.calls if c[0] == "post_native_reply"], [])
        self.assertEqual(agent.history, [])

    def test_superseding_wake_cancels_inflight_inference_and_runs_new_turn(self):
        w1 = event(2, "wake", "w1", rc=1)
        w2 = event(3, "wake", "w2", rc=1)
        in_w1 = threading.Event()
        stop = threading.Event()

        class SequencingClient(FakeVoiceClient):
            def __init__(self):
                super().__init__([native(1, [])])
                self.polls = 0

            def get_native_assistant(self):
                self.polls += 1
                if self.polls == 1:
                    return native(1, [])
                if not in_w1.is_set():
                    return native(2, [w1], active=True, wake_id="w1", rc=1)
                return native(3, [w1, w2], active=True, wake_id="w2", rc=1)

            def post_native_reply(self, wake_id, text, query=""):
                res = super().post_native_reply(wake_id, text, query)
                if wake_id == "w2":
                    stop.set()
                return res

        client = SequencingClient()
        transcripts = iter(["old query", "new query"])

        def responder(prompt, cancel):
            if prompt == "old query":
                in_w1.set()
                cancel.wait(5.0)
                raise rayneo_voice_agent.TurnCancelledError("superseded")
            return "fresh answer"

        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x01\x00" * 4000, lambda _p: next(transcripts), responder,
        )
        loop = threading.Thread(target=rayneo_voice_agent.run_loop, args=(agent, client, stop, 0.02), daemon=True)
        loop.start()
        self.assertTrue(stop.wait(5.0), "w2 never finished")
        loop.join(2.0)
        agent.wait(2.0)

        replies = [c for c in client.calls if c[0] == "post_native_reply"]
        self.assertEqual(replies, [("post_native_reply", "w2", "fresh answer", "new query")])

    def test_agent_failure_and_timeout_post_concise_error_reply_without_history(self):
        for err in (
            rayneo_voice_agent.AgentTimeoutError("agent timed out after 45s"),
            rayneo_voice_agent.AgentCommandError("claude exited 1: auth missing"),
        ):
            client = FakeVoiceClient()
            agent = rayneo_voice_agent.VoiceAgent(
                client, lambda _s: b"\x01\x00" * 4000, lambda _p: "help me", mock.Mock(side_effect=err),
            )
            self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=1)))
            agent.wait(5.0)
            replies = [c for c in client.calls if c[0] == "post_native_reply"]
            self.assertEqual(len(replies), 1)
            self.assertEqual(replies[0][1], "w1")
            self.assertTrue(replies[0][2].startswith("Error: "))
            self.assertEqual(replies[0][3], "help me")
            self.assertEqual(agent.history, [])

    def test_409_on_asr_skips_responder_and_empty_transcript_skips_posts(self):
        client = FakeVoiceClient(asr_error=rayneo_dictate.BridgeHTTPError(409, {"error": "round changed"}))
        responder = mock.Mock(return_value="should not run")
        agent = rayneo_voice_agent.VoiceAgent(client, lambda _s: b"\x01\x00" * 4000, lambda _p: "hello", responder)
        agent.start_turn(event(1, "wake", "w1", rc=1))
        agent.wait(5.0)
        responder.assert_not_called()
        self.assertEqual([c for c in client.calls if c[0] == "post_native_reply"], [])

        client2 = FakeVoiceClient()
        agent2 = rayneo_voice_agent.VoiceAgent(client2, lambda _s: b"", lambda _p: "   ", responder)
        agent2.start_turn(event(2, "wake", "w2", rc=1))
        agent2.wait(5.0)
        responder.assert_not_called()
        self.assertEqual([c for c in client2.calls if c[0] == "post_native_asr"], [])

    def test_sequence_less_snapshot_loss_cancels_active_turn_and_clears_history(self):
        w1 = event(2, "wake", "w1", rc=1)
        for next_snap in (
            native(2, [w1], active=False, wake_id=None),
            native(2, [w1], active=True, wake_id="w2", rc=1),
        ):
            in_resp, cancelled, stop = threading.Event(), threading.Event(), threading.Event()

            class DropClient(FakeVoiceClient):
                def __init__(self, snap=next_snap):
                    super().__init__([native(1, [])])
                    self.step, self.snap = 0, snap

                def get_native_assistant(self):
                    self.step += 1
                    if self.step == 1:
                        return native(1, [])
                    return native(2, [w1], active=True, wake_id="w1", rc=1) if not in_resp.is_set() else self.snap

            client = DropClient()

            def slow_resp(_prompt, cancel, ir=in_resp, cx=cancelled, st=stop):
                ir.set()
                if cancel.wait(3.0):
                    cx.set()
                    st.set()
                    raise rayneo_voice_agent.TurnCancelledError("lost")
                return "stale"

            agent = rayneo_voice_agent.VoiceAgent(client, lambda _s: b"\x01\x00" * 4000, lambda _p: "q", slow_resp)
            loop = threading.Thread(target=rayneo_voice_agent.run_loop, args=(agent, client, stop, 0.02), daemon=True)
            loop.start()
            self.assertTrue(cancelled.wait(3.0), f"sequence-less snapshot {next_snap} must cancel turn")
            loop.join(2.0)
            agent.wait(2.0)
            self.assertEqual([c for c in client.calls if c[0] == "post_native_reply"], [])
            if not next_snap["active"]:
                self.assertEqual(agent.history, [])

    def test_recorder_whisper_and_non_409_asr_errors_post_on_lens_error_and_max_history_zero(self):
        cases = [
            ("rec", lambda _s: (_ for _ in ()).throw(RuntimeError("no pw-record")), lambda _p: "hi", None, ""),
            ("stt", lambda _s: b"\x01\x00" * 4000, lambda _p: (_ for _ in ()).throw(RuntimeError("cuda oom")), None, ""),
            ("asr", lambda _s: b"\x01\x00" * 4000, lambda _p: "hello",
             rayneo_dictate.BridgeHTTPError(500, {"error": "ble busy"}), "hello"),
        ]
        for label, rec, stt, asr_err, exp_query in cases:
            client = FakeVoiceClient(asr_error=asr_err)
            agent = rayneo_voice_agent.VoiceAgent(client, rec, stt, mock.Mock(return_value="ok"))
            agent.start_turn(event(1, "wake", f"w-{label}", rc=1))
            agent.wait(3.0)
            replies = [c for c in client.calls if c[0] == "post_native_reply"]
            self.assertEqual(len(replies), 1, label)
            self.assertTrue(replies[0][2].startswith("Error: "), replies[0])
            self.assertEqual(replies[0][3], exp_query)

        # --max-history 0 never accumulates history across next_round.
        prompts = []
        client0 = FakeVoiceClient()
        agent0 = rayneo_voice_agent.VoiceAgent(
            client0, lambda _s: b"\x01\x00" * 4000, lambda _p: "ping",
            lambda p, _c: (prompts.append(p), "pong")[1], max_history=0,
        )
        for seq, kind, wid in ((1, "wake", "w1"), (2, "next_round", "w2")):
            agent0.start_turn(event(seq, kind, wid, rc=1))
            agent0.wait(3.0)
        self.assertEqual(agent0.history, [])
        self.assertEqual(prompts, ["ping", "ping"])

    def test_sigterm_graceful_stop_sends_wake_scoped_stop_during_recording(self):
        bridge = MockBridge({
            ("GET", "/v1/assistant/native"): (200, native(1, []), 0),
            ("POST", "/v1/assistant/native/start"): (200, native(2, [], active=True, capturing=True, wake_id="w-sig"), 0),
            ("POST", "/v1/assistant/native/stop"): (200, native(2, [], active=True, wake_id="w-sig"), 0),
        })
        self.servers.append(bridge)
        w = event(2, "wake", "w-sig", rc=1)
        with tempfile.TemporaryDirectory() as tmp:
            fake_rec = Path(tmp) / "pw-record"
            fake_rec.write_text("#!/bin/sh\nexec sleep 30\n", encoding="utf-8")
            fake_rec.chmod(0o755)
            env = {k: v for k, v in os.environ.items() if k not in ("OPENRAYNEO_REMOTE_STATE", "OPENRAYNEO_HOOKS_STATE", "OPENRAYNEO_AGY_CWD", "OPENRAYNEO_UI_TOKEN")}
            env.update({"PATH": f"{tmp}:{os.environ.get('PATH', '')}", "OPENRAYNEO_TOKEN": "tok", "HOME": tmp, "XDG_RUNTIME_DIR": tmp, "XDG_CONFIG_HOME": tmp})
            proc = subprocess.Popen(
                [sys.executable, str(GLUE_DIR / "rayneo_voice_agent.py"),
                 "--base-url", bridge.url, "--no-preload", "--no-ui", "--poll-interval-s", "0.02"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env,
            )
            try:
                deadline = time.monotonic() + 4.0
                while time.monotonic() < deadline and not bridge.requests:
                    time.sleep(0.02)
                bridge.routes[("GET", "/v1/assistant/native")] = (
                    200, native(2, [w], active=True, wake_id="w-sig", rc=1), 0
                )
                started = bridge.wait_for_post("/v1/assistant/native/start", timeout=4.0)
                self.assertIsNotNone(started, "voice agent never started recording")
                bridge.routes[("GET", "/v1/assistant/native")] = (
                    200, native(2, [w], active=True, capturing=True, wake_id="w-sig", rc=1), 0
                )
                proc.send_signal(signal.SIGTERM)
                _, stderr = proc.communicate(timeout=5.0)
                self.assertEqual(proc.returncode, 0, stderr)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)
        stops = bridge.posts("/v1/assistant/native/stop")
        self.assertEqual(len(stops), 1)
        self.assertEqual(stops[0]["json"], {"wakeID": "w-sig"})


class DictateCrownModeAndPackagingTests(unittest.TestCase):
    def test_dictate_crown_mode_cli_env_and_off_skips_poller_while_ptt_works(self):
        self.assertEqual(rayneo_dictate.build_parser(env={}).parse_args(["--daemon"]).crown_mode, "dictate")
        self.assertEqual(
            rayneo_dictate.build_parser(env={"OPENRAYNEO_CROWN_MODE": "off"}).parse_args(["--daemon"]).crown_mode,
            "off",
        )
        self.assertEqual(
            rayneo_dictate.build_parser(env={"OPENRAYNEO_CROWN_MODE": "off"}).parse_args(
                ["--daemon", "--crown-mode", "dictate"]
            ).crown_mode,
            "dictate",
        )
        client = FakeClient([native(1, [event(1, "wake", "w1", rc=1)], active=True, wake_id="w1", rc=1)])
        dictator, pasted = make_dictator(client)
        stop = threading.Event()
        with tempfile.TemporaryDirectory() as tmp:
            sock = os.path.join(tmp, "ctl.sock")
            daemon = threading.Thread(
                target=rayneo_dictate.run_daemon, args=(dictator, client, sock, stop, 0.02, "off"), daemon=True,
            )
            daemon.start()
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and not os.path.exists(sock):
                time.sleep(0.02)
            self.assertTrue(os.path.exists(sock))
            time.sleep(0.12)
            # CrownPoller must NOT run when crown_mode == "off".
            self.assertEqual([c for c in client.calls if c[0] == "get_native_assistant"], [])
            # Hotkey PTT control socket keeps working identically.
            self.assertEqual(rayneo_dictate.send_control("toggle", sock), "started")
            self.assertTrue(dictator.recorder.started.wait(2.0))
            self.assertEqual(rayneo_dictate.send_control("toggle", sock), "stopping")
            dictator.wait(3.0)
            stop.set()
            daemon.join(2.0)
        self.assertEqual(pasted, [("hello world", False)])
        self.assertEqual([c for c in client.calls if c[0] == "get_native_assistant"], [])

    def test_stdlib_only_import_help_and_portable_systemd_unit(self):
        probe = (
            "import sys; sys.path.insert(0, %r); import rayneo_voice_agent; "
            "bad = {'faster_whisper', 'numpy'} & set(sys.modules); "
            "sys.exit(1 if bad else 0)" % str(GLUE_DIR)
        )
        proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.returncode, 0, proc.stderr)

        help_proc = subprocess.run(
            [sys.executable, str(GLUE_DIR / "rayneo_voice_agent.py"), "--help"],
            capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(help_proc.returncode, 0, help_proc.stderr)
        self.assertIn("--preset", help_proc.stdout)
        self.assertIn("--agent-cmd", help_proc.stdout)

        unit = (LINUX_DIR / "systemd" / "openrayneo-voice-agent.service").read_text(encoding="utf-8")
        self.assertIn("%h/", unit)
        self.assertIn("%h/.cargo/bin", unit)
        self.assertIn("/home/linuxbrew/.linuxbrew/bin", unit)
        self.assertIn("rayneo_voice_agent.py", unit)
        self.assertNotIn("--with numpy", unit)
        self.assertEqual(set(re.findall(r"/home/[^:\s/]+", unit)), {"/home/linuxbrew"})

    def test_remote_base_url_and_invalid_tuning_flags_rejected_before_http(self):
        for good in ("http://127.0.0.1:8765", "http://localhost:8765/", "http://[::1]:8765"):
            self.assertTrue(rayneo_dictate.validate_loopback_url(good).startswith("http://"))
        bad_urls = (
            "https://127.0.0.1:8765", "http://evil.example:8765", "http://10.0.0.1:8765",
            "http://u:p@127.0.0.1:8765", "http://@127.0.0.1:8765",
            "http://127.0.0.1:8765?x=1", "http://127.0.0.1:8765#f",
            "http://127.0.0.1:8765/api", "http://127.0.0.1:99999", "http://127.0.0.1:0",
        )
        with mock.patch.object(rayneo_dictate._OPENER, "open") as opener_open, \
                contextlib.redirect_stderr(io.StringIO()):
            for url in bad_urls:
                with self.assertRaises(ValueError, msg=url):
                    rayneo_dictate.BridgeClient(url, token="secret")
                with self.assertRaises(ValueError, msg=url):
                    rayneo_voice_agent.VoiceBridgeClient(url, token="secret")
            for bad_argv in (
                ["--base-url", "http://evil.example:8765", "--no-preload"],
                ["--timeout-s", "nan", "--no-preload"],
                ["--timeout-s", "inf", "--no-preload"],
                ["--poll-interval-s", "0", "--no-preload"],
                ["--max-history", "-1", "--no-preload"],
            ):
                with self.assertRaises(SystemExit) as ctx:
                    rayneo_voice_agent.main(bad_argv)
                self.assertEqual(ctx.exception.code, 2, bad_argv)
            with mock.patch.dict(os.environ, {"OPENRAYNEO_PRIMARY_URL": "http://evil.example:8765"}):
                with self.assertRaises(SystemExit) as ctx:
                    rayneo_voice_agent.main(["--no-preload"])
                self.assertEqual(ctx.exception.code, 2)
            opener_open.assert_not_called()
        with self.assertRaises(ValueError):
            rayneo_voice_agent.AgentResponder(["echo"], timeout_s=float("inf"))
        with self.assertRaises(ValueError):
            rayneo_voice_agent.run_loop(mock.Mock(), mock.Mock(), interval_s=0.0)


if __name__ == "__main__":
    unittest.main()
