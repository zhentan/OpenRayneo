"""Hermetic tests for voice agent UX: single Thinking cue, incremental deltas, hold mode, TTL, no-speech."""

from __future__ import annotations

import contextlib
import io
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for p in (str(TESTS_DIR), str(GLUE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from test_desktop_glue import FakeClient, MockBridge, event, native  # noqa: E402
import dictate_backends  # noqa: E402
import rayneo_notify  # noqa: E402
import rayneo_voice_agent  # noqa: E402
import voice_agent_responder  # noqa: E402


class StreamVoiceClient(FakeClient):
    def __init__(self, snapshots=()):
        super().__init__(snapshots or [native()])
        self.reply_events: list[tuple[str, str, bool]] = []
        self.exit_calls: list[str | None] = []

    def post_native_asr(self, wake_id, text, final=True):
        self.calls.append(("post_native_asr", wake_id, text, final))
        return {"sent": "asr", "wakeID": wake_id, "visible": "unverified"}

    def post_native_reply(self, wake_id, text, query="", final=True):
        self.calls.append(("post_native_reply", wake_id, text, query, final))
        self.reply_events.append((wake_id, text, final))
        return {"sent": "reply", "wakeID": wake_id, "sid": wake_id, "visible": "unverified"}

    def exit_native(self, wake_id=None):
        self.calls.append(("exit_native", wake_id))
        self.exit_calls.append(wake_id)
        return {"sent": "exit", "wakeID": wake_id, "wasActive": True}


class VoiceAgentUxTests(unittest.TestCase):
    def setUp(self):
        self.servers = []

    def tearDown(self):
        for server in self.servers:
            server.close()

    def test_no_speech_timeout_returns_empty_on_silent_pcm_and_none_polls(self):
        quiet = b"\x00\x00" * 1600  # 100 ms
        chunks = [quiet] * 10
        recorder = dictate_backends.PipeWireRecorder(silence_s=0.3, no_speech_s=0.3, backend="pw-record")
        pcm = recorder.record_stream(lambda _n: chunks.pop(0) if chunks else b"", threading.Event())
        self.assertEqual(pcm, b"")
        self.assertEqual(len(chunks), 7, "should stop at 300ms of pre-speech silence")

        wall_recorder = dictate_backends.PipeWireRecorder(silence_s=0.3, no_speech_s=0.12, backend="pw-record")
        started = time.monotonic()
        pcm2 = wall_recorder.record_stream(lambda _n: (time.sleep(0.03), None)[1], threading.Event())
        self.assertEqual(pcm2, b"")
        self.assertLess(time.monotonic() - started, 1.0)

    def test_dismiss_phrases_and_single_thinking_text(self):
        self.assertEqual(voice_agent_responder.THINKING_TEXT, "Thinking...\n")
        for phrase in ("bye", "Bye!", "  close. ", "dismiss", "Never mind!", "exit", "cancel", "stop", "done"):
            self.assertTrue(rayneo_voice_agent.is_dismiss_phrase(phrase), phrase)
        for non_phrase in ("don't close this PR", "stop the docker container", "what time is it"):
            self.assertFalse(rayneo_voice_agent.is_dismiss_phrase(non_phrase), non_phrase)

    def test_stream_json_emits_deltas_and_preserves_stdout_error_on_nonzero(self):
        stream_script = (
            "import json, sys, time\n"
            "for chunk in ('Hello ', 'world', '!'):\n"
            "    print(json.dumps({'event': 'step_update', 'step_update': "
            "{'step_type': 'agent_response', 'text_delta': chunk}}), flush=True)\n"
            "    time.sleep(0.02)\n"
            "print(json.dumps({'event': 'result', 'result': {'response': 'Hello world!'}}), flush=True)\n"
        )
        deltas: list[str] = []
        responder = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", stream_script, "--output-format", "stream-json"], timeout_s=5.0,
        )
        answer = responder.respond("hi", on_delta=deltas.append)
        self.assertEqual(answer, "Hello world!")
        self.assertEqual(deltas, ["Hello ", "Hello world", "Hello world!"])

        err_responder = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import sys; print('auth expired'); sys.exit(1)",
             "--output-format=stream-json"],
            timeout_s=5.0,
        )
        with self.assertRaisesRegex(rayneo_voice_agent.AgentCommandError, "exited 1: auth expired"):
            err_responder.respond("hi")

    def test_single_thinking_cue_and_non_duplicating_incremental_deltas(self):
        client = StreamVoiceClient()
        clock = [10.0]

        def streaming_responder(prompt, _cancel, on_delta=None):
            clock[0] += 1.0
            on_delta("Hello ")
            clock[0] += 0.1  # inside throttle window -> suppressed
            on_delta("Hello brave ")
            clock[0] += 0.5  # past throttle window -> sends incremental delta only
            on_delta("Hello brave world!")
            return "Hello brave world!"

        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x10\x00" * 4000, lambda _p: "ping", streaming_responder,
            show_thinking=True, stream_replies=True, monotonic=lambda: clock[0],
        )
        self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=2)))
        agent.wait(5.0)

        asrs = [c for c in client.calls if c[0] == "post_native_asr"]
        self.assertEqual(asrs, [("post_native_asr", "w1", "ping", True)])

        texts = [(text, is_final) for _, text, is_final in client.reply_events]
        # Sent Thinking... once, then non-overlapping deltas, then non-empty final tail "!".
        self.assertEqual(texts[0], ("Thinking...\n", False))
        self.assertEqual([t for t, _ in texts].count("Thinking...\n"), 1)
        self.assertTrue(all(len(t) > 0 for t, _ in texts), "all chunks must be non-empty for HTTP 400 contract")
        self.assertTrue(texts[-1][1])
        self.assertFalse(any(f for _, f in texts[:-1]))
        # Concatenating all appended 0x0d type=32 chunks yields Thinking...\n + exact answer with zero duplication.
        rendered = "".join(t for t, _ in texts)
        self.assertEqual(rendered, "Thinking...\nHello brave world!")
        # History stores the full answer, not just the final tail chunk.
        self.assertEqual(agent.last_reply, "Hello brave world!")
        self.assertEqual(agent.history, [("ping", "Hello brave world!")])

    def test_hold_mode_keeps_display_on_next_round_and_ttl_carries_history_until_voice_dismiss(self):
        bridge = MockBridge({
            ("POST", "/v1/assistant/native/start"): (200, native(active=True, capturing=True, wake_id="w1"), 0),
            ("POST", "/v1/assistant/native/stop"): (200, native(active=True, wake_id="w1"), 0),
            ("POST", "/v1/assistant/native/asr"): (202, {"sent": "asr", "wakeID": "w1", "visible": "unverified"}, 0),
            ("POST", "/v1/assistant/native/reply"): (202, {"sent": "reply", "wakeID": "w1", "sid": "w1", "visible": "unverified"}, 0),
            ("POST", "/v1/assistant/native/exit"): (200, {"sent": "exit", "wakeID": "w4", "wasActive": True}, 0),
        })
        self.servers.append(bridge)
        client = rayneo_voice_agent.VoiceBridgeClient(bridge.url, token="tok", timeout_s=2.0)
        clock = [100.0]
        prompts: list[str] = []
        transcripts = iter(["turn one", "follow up", "bye", "fresh turn"])

        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x10\x00" * 4000, lambda _p: next(transcripts),
            lambda p, _c: (prompts.append(p), f"ans {len(prompts)}")[1],
            next_round_mode="hold", history_ttl_s=120.0, enable_voice_dismiss=True,
            monotonic=lambda: clock[0],
        )

        # Turn 1 via Hey RayNeo wake.
        self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=2)))
        agent.wait(5.0)
        self.assertEqual(prompts, ["turn one"])

        # Automatic Strix OS type=11 next_round in hold mode neither exits nor starts capture.
        starts_before = len(bridge.posts("/v1/assistant/native/start"))
        self.assertTrue(agent.start_turn(event(2, "next_round", "w2", rc=2)))
        self.assertEqual(bridge.posts("/v1/assistant/native/exit"), [])
        self.assertEqual(len(bridge.posts("/v1/assistant/native/start")), starts_before)

        # Follow-up Hey RayNeo within 120s retains rolling history.
        clock[0] = 150.0
        self.assertTrue(agent.start_turn(event(3, "wake", "w3", rc=2)))
        agent.wait(5.0)
        self.assertIn("User: turn one", prompts[1])
        self.assertIn("Assistant: ans 1", prompts[1])
        self.assertIn("User: follow up", prompts[1])

        # Saying "bye" dismisses via /exit AND clears history so next conversation starts fresh.
        clock[0] = 170.0
        self.assertTrue(agent.start_turn(event(4, "wake", "w4", rc=2)))
        agent.wait(5.0)
        self.assertEqual([p["json"] for p in bridge.posts("/v1/assistant/native/exit")], [{"wakeID": "w4"}])
        self.assertEqual(agent.history, [])

        # Next wake right after "bye" starts with empty history.
        clock[0] = 180.0
        self.assertTrue(agent.start_turn(event(5, "wake", "w5", rc=2)))
        agent.wait(5.0)
        self.assertEqual(prompts[2], "fresh turn")

    def test_follow_up_next_round_uses_follow_up_recorder_and_bye_dismisses_and_clears_history(self):
        client = StreamVoiceClient()
        used_recorders: list[str] = []
        prompts: list[str] = []
        transcripts = iter(["turn one", "", "bye"])

        agent = rayneo_voice_agent.VoiceAgent(
            client,
            lambda _s: (used_recorders.append("wake"), b"\x10\x00" * 4000)[1],
            lambda _p: next(transcripts),
            lambda p, _c: (prompts.append(p), f"ans {len(prompts)}")[1],
            next_round_mode="follow-up", history_ttl_s=600.0,
            dismiss_on_empty=True, enable_voice_dismiss=True,
            follow_up_recorder=lambda _s: (used_recorders.append("follow-up"), b"\x10\x00" * 4000)[1],
        )

        # Turn 1 via wake uses wake recorder.
        self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=2)))
        agent.wait(5.0)
        self.assertEqual(used_recorders, ["wake"])
        self.assertEqual(len(agent.history), 1)

        # Silent next_round uses follow_up_recorder and does NOT dismiss or wipe history.
        self.assertTrue(agent.start_turn(event(2, "next_round", "w2", rc=2)))
        agent.wait(5.0)
        self.assertEqual(used_recorders, ["wake", "follow-up"])
        self.assertEqual(client.exit_calls, [])
        self.assertEqual(len(agent.history), 1)

        # Saying "bye" on next_round immediately dismisses via /exit without premature stop_native.
        stops_before = [c for c in client.calls if c[0] == "stop_native_assistant"]
        self.assertTrue(agent.start_turn(event(3, "next_round", "w3", rc=2)))
        agent.wait(5.0)
        self.assertEqual(client.exit_calls, ["w3"])
        self.assertEqual([c for c in client.calls if c[0] == "stop_native_assistant"], stops_before)
        self.assertEqual(agent.history, [])

    def test_voice_agent_marks_child_env_and_suppresses_self_notify_hooks(self):
        env_responder = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c", "import os; print(os.environ.get('OPENRAYNEO_VOICE_AGENT', ''))"],
            timeout_s=5.0,
        )
        self.assertEqual(env_responder.respond("hi"), "1")

        stream_env_responder = rayneo_voice_agent.AgentResponder(
            [sys.executable, "-c",
             "import json, os; print(json.dumps({'event':'result','result':{'response':os.environ.get('OPENRAYNEO_VOICE_AGENT','')}}))",
             "--output-format", "stream-json"],
            timeout_s=5.0,
        )
        self.assertEqual(stream_env_responder.respond("hi"), "1")

        popen = mock.Mock()
        cfg = {"primary_url": "http://127.0.0.1:1", "primary_token": "t",
               "fallback_url": None, "fallback_token": None}
        out = io.StringIO()
        code = rayneo_notify.run_hook(
            "antigravity", cfg, stdin=io.StringIO('{"lastUserInput":"hi"}'),
            stdout=out, popen=popen, env={"OPENRAYNEO_VOICE_AGENT": "1"},
        )
        self.assertEqual((code, out.getvalue()), (0, "{}"))
        popen.assert_not_called()

        with mock.patch.object(rayneo_notify, "route_notification") as route:
            for kind in ("claude", "codex"):
                self.assertEqual(
                    rayneo_notify.run_hook(
                        kind, cfg, stdin=io.StringIO('{"last_assistant_message":"done"}'),
                        stdout=io.StringIO(), popen=popen, env={"OPENRAYNEO_VOICE_AGENT": "1"},
                    ),
                    0,
                )
            route.assert_not_called()

    def test_dismiss_mode_and_empty_transcript_exit_native(self):
        client = StreamVoiceClient()
        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x10\x00" * 4000, lambda _p: "   ", mock.Mock(return_value="bad"),
            next_round_mode="dismiss", dismiss_on_empty=True,
        )
        self.assertTrue(agent.start_turn(event(1, "next_round", "w-nr", rc=2)))
        self.assertEqual(client.exit_calls, ["w-nr"])

        self.assertTrue(agent.start_turn(event(2, "wake", "w-empty", rc=2)))
        agent.wait(5.0)
        self.assertEqual(client.exit_calls, ["w-nr", "w-empty"])
        self.assertEqual(client.reply_events, [])

    def test_cli_ux_defaults_and_negative_flag_validation(self):
        args = rayneo_voice_agent.build_parser(env={}).parse_args([])
        self.assertEqual(args.preset, "agy")
        self.assertEqual(args.next_round_mode, "follow-up")
        self.assertEqual(args.history_ttl_s, 600.0)
        self.assertEqual(args.no_speech_s, 6.0)
        self.assertEqual(args.silence_s, 0.7)
        self.assertFalse(args.no_thinking)
        self.assertFalse(args.no_stream)
        self.assertIn("smart glasses HUD", args.system_prompt)

        with contextlib.redirect_stderr(io.StringIO()):
            for bad in (
                ["--history-ttl-s", "-1", "--no-preload"],
                ["--no-speech-s", "nan", "--no-preload"],
                ["--no-speech-s", "-0.5", "--no-preload"],
            ):
                with self.assertRaises(SystemExit) as ctx:
                    rayneo_voice_agent.main(bad)
                self.assertEqual(ctx.exception.code, 2, bad)

    def test_preload_cuda_libs_ignores_missing_nvidia_namespace_package(self):
        with mock.patch("importlib.util.find_spec", side_effect=ModuleNotFoundError("No module named 'nvidia'")):
            dictate_backends._preload_cuda_libs()

    def test_empty_follow_up_clean_exit_relisten_on_noise_and_skip_permissions_flag(self):
        import voice_remote_helpers as vrh

        # 1. dismiss_empty_follow_up=True exits native directly (no stop_native -> no 120s Strix OS hang) and preserves history.
        client = StreamVoiceClient()
        tx = iter(["turn one", ""])
        agent = rayneo_voice_agent.VoiceAgent(
            client, lambda _s: b"\x10\x00" * 4000, lambda _p: next(tx), lambda _p, _c: "ok",
            next_round_mode="follow-up", history_ttl_s=600.0,
            dismiss_on_empty=True, dismiss_empty_follow_up=True,
        )
        self.assertTrue(agent.start_turn(event(1, "wake", "w1", rc=2)))
        agent.wait(5.0)
        stops_before = [c for c in client.calls if c[0] == "stop_native_assistant"]
        self.assertTrue(agent.start_turn(event(2, "next_round", "w2", rc=2)))
        agent.wait(5.0)
        self.assertEqual(client.exit_calls, ["w2"])
        self.assertEqual([c for c in client.calls if c[0] == "stop_native_assistant"], stops_before)
        self.assertEqual(len(agent.history), 1)

        # 2. relisten_budget_s ignores brief non-speech noise (empty Whisper output) and captures real follow-up speech.
        heard = iter(["", "check git status"])
        clk = [100.0]
        text, stopped = vrh.capture_and_transcribe(
            client, lambda _s: b"\x10\x00" * 4000, lambda _p: next(heard), "w3",
            threading.Event(), threading.Event(), lambda *a, **kw: None, lambda _m: None,
            relisten_budget_s=60.0, monotonic=lambda: clk[0],
        )
        self.assertEqual((text, stopped), ("check git status", False))

        # 3. --dangerously-skip-permissions works on agy-stream (+ env var) and exits 2 on oneshot.
        p = rayneo_voice_agent.build_parser(env={"OPENRAYNEO_AGY_SKIP_PERMISSIONS": "1"})
        a_env = p.parse_args([])
        vrh.validate_voice_args(p, a_env)
        self.assertTrue(a_env.skip_permissions)
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                vrh.validate_voice_args(p, p.parse_args(["--backend", "oneshot", "--dangerously-skip-permissions"]))
            self.assertEqual(ctx.exception.code, 2)

    def test_dismiss_variants_end_conversation_and_overlay_cancel(self):
        import tempfile
        import remote_state as rs

        for phrase in ("Bye-bye.", "Bye bye!", "By.", "Buy.", "Good bye", "Okay, bye.", "All done!", "I'm done.", "好的拜拜", "先这样"):
            self.assertTrue(voice_agent_responder.is_dismiss_phrase(phrase), phrase)
        for non in ("buy a domain", "sort by date", "bye for now check git", "/exit", "/bye"):
            self.assertFalse(voice_agent_responder.is_dismiss_phrase(non), non)
        for phrase in ("end conversation", "End chat!", "stop and exit", "close and reset", "结束对话", "停止并退出"):
            self.assertTrue(voice_agent_responder.is_end_conversation_phrase(phrase), phrase)
        for non in ("end conversation later", "/end", "bye"):
            self.assertFalse(voice_agent_responder.is_end_conversation_phrase(non), non)

        with tempfile.TemporaryDirectory() as tmp:
            state_path = Path(tmp) / "remote.json"
            tracker = rs.RemoteStateTracker(path=state_path, cwd=tmp, mode="accept-edits", conversation_id="cid-1")
            in_resp = threading.Event()
            resets: list[str] = []
            cancels: list[str] = []

            class FakeSession:
                manages_history = True
                conversation_id = "cid-1"

                def respond(self, prompt, cancel_event=None, **_kw):
                    if prompt == "long work":
                        in_resp.set()
                        cancel_event.wait(4.0)
                        raise voice_agent_responder.TurnCancelledError("cancelled")
                    return "ok"

                def cancel(self):
                    cancels.append("cancel")

                def reset(self):
                    self.conversation_id = None
                    resets.append("reset")

                def snapshot(self):
                    return type("S", (), {"conversation_id": self.conversation_id})()

            # 1. Overlay "bye-bye" cancels active turn, closes UI, and preserves conversation_id.
            sess, client = FakeSession(), StreamVoiceClient()
            tx = iter(["long work", "Bye-bye."])
            ag = rayneo_voice_agent.VoiceAgent(
                client, lambda _s: b"\x10\x00" * 4000, lambda _p: next(tx), sess,
                enable_voice_dismiss=True, enable_meta_commands=True, state_tracker=tracker,
            )
            try:
                self.assertTrue(ag.start_turn(event(1, "wake", "w1", rc=2)))
                self.assertTrue(in_resp.wait(3.0))
                self.assertTrue(ag.start_turn(event(2, "wake", "w2", rc=2)))
                ag.wait(4.0)
                self.assertEqual(client.exit_calls, ["w2"])
                self.assertEqual(sess.conversation_id, "cid-1")
                self.assertEqual(resets, [])
                self.assertTrue(cancels)

                # 2. "End conversation." resets conversation_id, clears remote state cid, and closes UI.
                tx2 = iter(["End conversation."])
                ag.transcriber = lambda _p: next(tx2)
                self.assertTrue(ag.start_turn(event(3, "wake", "w3", rc=2)))
                ag.wait(4.0)
                self.assertEqual(client.exit_calls, ["w2", "w3"])
                self.assertEqual(resets, ["reset"])
                self.assertIsNone(sess.conversation_id)
                st = rs.read_remote_state(state_path)
                self.assertEqual((st.state, st.conversation_id), ("idle", ""))
            finally:
                ag.stop(wait=True, timeout=3.0)

    def test_saving_transcriber_writes_0600_wav_and_manifest_jsonl(self):
        import json, os, stat, tempfile, wave
        import stt_backends

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "eval-clips"
            parser = rayneo_voice_agent.build_parser(env={"OPENRAYNEO_SAVE_AUDIO_DIR": str(out_dir)})
            args = parser.parse_args(["--stt-backend", "faster-whisper"])
            wrapped = stt_backends.build_transcriber(
                args, parser, whisper_cls=lambda *_a: (lambda _pcm: "hello 世界"),
            )
            self.assertIsInstance(wrapped, stt_backends.SavingTranscriber)
            # Short PCM (<100ms) is not saved.
            self.assertEqual(wrapped.transcribe(b"\x00\x00" * 100), "hello 世界")
            self.assertFalse((out_dir / "manifest.jsonl").exists())
            # Real utterance (>=100ms) writes 0600 WAV + 0600 manifest.jsonl.
            pcm = b"\x10\x00" * 8000  # 0.5 s @ 16 kHz
            self.assertEqual(wrapped.transcribe(pcm), "hello 世界")
            manifest = out_dir / "manifest.jsonl"
            lines = manifest.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 1)
            row = json.loads(lines[0])
            self.assertEqual((row["transcript"], row["duration_s"], row["reference"]), ("hello 世界", 0.5, ""))
            wav_path = out_dir / row["wav"]
            self.assertTrue(wav_path.is_file())
            self.assertEqual(stat.S_IMODE(os.stat(wav_path).st_mode), 0o600)
            self.assertEqual(stat.S_IMODE(os.stat(manifest).st_mode), 0o600)
            with wave.open(str(wav_path), "rb") as wf:
                self.assertEqual((wf.getnchannels(), wf.getsampwidth(), wf.getframerate(), wf.getnframes()), (1, 2, 16000, 8000))


if __name__ == "__main__":
    unittest.main()
