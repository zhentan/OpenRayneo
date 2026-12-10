"""Hermetic tests for Smart Turn v3 adaptive endpointing (turn_detector + PipeWireRecorder)."""

from __future__ import annotations

import argparse
import contextlib
import io
import struct
import subprocess
import sys
import threading
import unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
for p in (str(TESTS_DIR), str(GLUE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import dictate_backends  # noqa: E402
import rayneo_dictate  # noqa: E402
import turn_detector  # noqa: E402


class FakeOnnxSession:
    def __init__(self, probs):
        self.probs = list(probs)
        self.calls = []

    def run(self, output_names, feed_dict):
        self.calls.append((output_names, feed_dict))
        val = self.probs.pop(0) if len(self.probs) > 1 else self.probs[0]
        return [[[val]]]


class FakeScalar:
    def __init__(self, value: float):
        self._value = value

    def item(self) -> float:
        return self._value


class SmartTurnUnitTests(unittest.TestCase):
    def test_stdlib_only_import_and_cli_help(self):
        probe = (
            "import sys; sys.path.insert(0, %r); import turn_detector, rayneo_dictate; "
            "bad = {'faster_whisper', 'numpy', 'onnxruntime', 'huggingface_hub'} & set(sys.modules); "
            "sys.exit(1 if bad else 0)" % str(GLUE_DIR)
        )
        proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.returncode, 0, proc.stderr)

        help_proc = subprocess.run(
            [sys.executable, str(GLUE_DIR / "turn_detector.py"), "--help"],
            capture_output=True, text=True, timeout=20,
        )
        self.assertEqual(help_proc.returncode, 0, help_proc.stderr)
        self.assertIn("--endpoint-mode", help_proc.stdout)
        self.assertIn("--max-pause-s", help_proc.stdout)

    def test_detector_validation_lazy_preload_and_probability_scoring(self):
        for bad in (0.0, 1.0, -0.1, 1.5, float("nan"), float("inf")):
            with self.assertRaises(ValueError, msg=repr(bad)):
                turn_detector.SmartTurnDetector(threshold=bad)

        resolved_calls = []
        session = FakeOnnxSession([FakeScalar(0.18), FakeScalar(0.87), FakeScalar(1.4)])

        def resolver(repo_id, filename):
            resolved_calls.append((repo_id, filename))
            return "/fake/smart-turn-v3.2-cpu.onnx"

        session_args = []

        def factory(path, threads):
            session_args.append((path, threads))
            return session

        seen_inputs = []

        def fake_extract(normed):
            seen_inputs.append(normed)
            return "fake-mel-tensor"

        detector = turn_detector.SmartTurnDetector(
            threshold=0.5,
            intra_op_threads=3,
            session_factory=factory,
            feature_extractor=fake_extract,
            model_resolver=resolver,
        )

        # Empty / 1-byte PCM short-circuits without loading ONNX.
        empty_pred = detector.predict_pcm(b"")
        self.assertEqual((empty_pred.complete, empty_pred.probability), (False, 0.0))
        self.assertEqual(resolved_calls, [])

        # Sample rate mismatch fails loudly.
        with self.assertRaises(ValueError):
            detector.predict_pcm(b"\x01\x00" * 160, sample_rate=48000)

        # Predict with mocked prepare_smart_turn_audio so test stays 100% numpy-free / stdlib hermetic.
        with mock.patch.object(turn_detector, "prepare_smart_turn_audio", return_value="normed-8s") as prep:
            p1 = detector.predict_pcm(b"\x10\x00" * 1600)
            p2 = detector.predict_pcm(b"\x10\x00" * 1600)
            p3 = detector.predict_pcm(b"\x10\x00" * 1600)
            self.assertTrue(detector.is_complete(b"\x10\x00" * 1600))

        self.assertEqual(resolved_calls, [(turn_detector.SMART_TURN_REPO_ID, turn_detector.SMART_TURN_FILENAME)])
        self.assertEqual(session_args, [("/fake/smart-turn-v3.2-cpu.onnx", 3)])
        self.assertEqual(detector.resolved_path, "/fake/smart-turn-v3.2-cpu.onnx")
        self.assertEqual((p1.complete, round(p1.probability, 2)), (False, 0.18))
        self.assertEqual((p2.complete, round(p2.probability, 2)), (True, 0.87))
        self.assertEqual((p3.complete, p3.probability), (True, 1.0))  # clamped <= 1.0
        self.assertEqual(prep.call_count, 4)
        self.assertEqual(len(seen_inputs), 4)
        self.assertEqual(session.calls[0][1], {"input_features": "fake-mel-tensor"})

    def test_prepare_smart_turn_audio_left_pads_truncates_and_normalizes(self):
        try:
            import numpy as np
        except ImportError:
            self.skipTest("numpy not installed in this Python environment")

        # Short clip (1 s) is left-padded with 7 s of zeros before normalization.
        ones = struct.pack("<" + "h" * 16000, *([16384] * 16000))
        normed = turn_detector.prepare_smart_turn_audio(ones + b"\xff")  # odd byte safely trimmed
        self.assertEqual(normed.shape, (turn_detector.SMART_TURN_SAMPLES,))
        self.assertEqual(normed.dtype, np.float32)
        self.assertAlmostEqual(float(normed.mean()), 0.0, places=4)
        self.assertAlmostEqual(float(normed.std()), 1.0, places=3)
        # First 7 s are uniform padded baseline; final 1 s is strictly greater (left-padded!).
        self.assertLess(float(normed[:112000].mean()), float(normed[112000:].mean()))

        # Pure silence normalizes cleanly to zeros with no NaN.
        silent = turn_detector.prepare_smart_turn_audio(b"\x00\x00" * 16000)
        self.assertFalse(bool(np.isnan(silent).any()))
        self.assertEqual(float(np.abs(silent).max()), 0.0)

        # Long clip (10 s) keeps only the trailing 8 s.
        first_2s = struct.pack("<" + "h" * 32000, *([20000] * 32000))
        last_8s = struct.pack("<" + "h" * 128000, *([0] * 128000))
        truncated = turn_detector.prepare_smart_turn_audio(first_2s + last_8s)
        self.assertEqual(float(np.abs(truncated).max()), 0.0)


class AdaptiveRecorderTests(unittest.TestCase):
    def setUp(self):
        self.loud = b"\x00\x40" * 1600   # 100 ms loud speech
        self.quiet = b"\x00\x00" * 1600  # 100 ms silence

    def _stream(self, chunks):
        pending = list(chunks)
        return lambda _n: pending.pop(0) if pending else b""

    def test_smart_turn_stops_promptly_on_complete_utterance(self):
        evals = []
        detector = mock.Mock()
        detector.predict_pcm.return_value = turn_detector.TurnPrediction(True, 0.93, 15.0)
        recorder = dictate_backends.PipeWireRecorder(
            silence_s=1.2, turn_detector=detector, min_silence_s=0.5, max_pause_s=3.5,
            recheck_s=0.5, short_speech_s=0.0, on_turn_eval=lambda p, s: evals.append((p.complete, round(s, 1))),
            backend="pw-record",
        )
        chunks = [self.loud] * 3 + [self.quiet] * 15
        pcm = recorder.record_stream(self._stream(chunks), threading.Event())
        # 3 speech + 5 quiet (0.5 s) -> stopped at min_silence_s, not silence_s or max_pause_s.
        self.assertEqual(len(pcm), 8 * len(self.loud))
        self.assertEqual(evals, [(True, 0.5)])

    def test_smart_turn_waits_through_stutter_pause_resets_and_stops_on_finish(self):
        evals, seen_lens = [], []
        # Pause #1 (1.3 s stutter/thinking pause): evaluated ONCE at 0.5s (incomplete -> holds without re-scoring
        # growing trailing silence!), then speaker resumes and resets pause state!
        # Pause #2 (after finishing thought): evaluated once at 0.5s -> complete!
        preds = iter([
            turn_detector.TurnPrediction(False, 0.12, 14.0),
            turn_detector.TurnPrediction(True, 0.91, 12.0),
        ])
        detector = mock.Mock()
        detector.predict_pcm.side_effect = lambda pcm, sample_rate=16000: (seen_lens.append(len(pcm)), next(preds))[1]
        recorder = dictate_backends.PipeWireRecorder(
            silence_s=0.7, turn_detector=detector, min_silence_s=0.5, max_pause_s=4.5,
            recheck_s=0.5, short_speech_s=0.0, on_turn_eval=lambda p, s: evals.append((p.complete, round(s, 1))),
            backend="pw-record",
        )
        chunks = (
            [self.loud] * 4      # "Can you check the..."
            + [self.quiet] * 13  # 1.3 s pause (longer than old 0.7 s timer!)
            + [self.loud] * 4    # "...auth handler?"
            + [self.quiet] * 10  # trailing silence
        )
        pcm = recorder.record_stream(self._stream(chunks), threading.Event())
        # Must capture 4 + 13 + 4 + 5 = 26 chunks (did NOT cut off at 0.7 s or 1.0 s!).
        self.assertEqual(len(pcm), 26 * len(self.loud))
        self.assertEqual(evals, [(False, 0.5), (True, 0.5)])
        self.assertEqual(seen_lens, [9 * len(self.loud), 26 * len(self.loud)])

    def test_smart_turn_honors_max_pause_ceiling_and_caps_trailing_silence(self):
        evals, seen_lens = [], []
        detector = mock.Mock()
        detector.predict_pcm.side_effect = lambda pcm, sample_rate=16000: (
            seen_lens.append(len(pcm)), turn_detector.TurnPrediction(False, 0.25, 10.0),
        )[1]
        recorder = dictate_backends.PipeWireRecorder(
            silence_s=0.7, turn_detector=detector, min_silence_s=1.0, max_pause_s=1.5,
            recheck_s=0.5, short_speech_s=0.0, on_turn_eval=lambda p, s: evals.append(round(s, 1)),
            backend="pw-record",
        )
        chunks = [self.loud] * 2 + [self.quiet] * 30
        pcm = recorder.record_stream(self._stream(chunks), threading.Event())
        # 2 speech + 15 quiet (1.5 s max_pause_s ceiling); evaluated ONCE at 1.0 s with <= 0.5 s tail (2 + 5 = 7 chunks).
        self.assertEqual(len(pcm), 17 * len(self.loud))
        self.assertEqual(evals, [1.0])
        self.assertEqual(seen_lens, [7 * len(self.loud)])

    def test_short_starter_grace_and_vad_speech_gate_with_rms_fallback(self):
        # 1. Short starter ("Okay," = 0.4 s) waits up to short_silence_s (1.8 s) before checking,
        # so a 1.4 s pause before "let's do something" (1.2 s) is never cut off; full sentence stops at 1.2 s!
        evals = []
        detector = mock.Mock()
        detector.predict_pcm.return_value = turn_detector.TurnPrediction(True, 0.92, 10.0)
        rec = dictate_backends.PipeWireRecorder(
            silence_s=1.2, turn_detector=detector, min_silence_s=1.2, max_pause_s=4.5,
            short_speech_s=1.0, short_silence_s=1.8,
            on_turn_eval=lambda p, s: evals.append(round(s, 1)), backend="pw-record",
        )
        chunks = [self.loud] * 4 + [self.quiet] * 14 + [self.loud] * 12 + [self.quiet] * 20
        pcm = rec.record_stream(self._stream(chunks), threading.Event())
        self.assertEqual(len(pcm), (4 + 14 + 12 + 12) * len(self.loud))
        self.assertEqual(evals, [1.2])

        # 2. Standalone short command ("bye" = 0.4 s) stops cleanly at short_silence_s (1.8 s).
        evals.clear()
        pcm_short = rec.record_stream(self._stream([self.loud] * 4 + [self.quiet] * 30), threading.Event())
        self.assertEqual(len(pcm_short), (4 + 18) * len(self.loud))
        self.assertEqual(evals, [1.8])

        # 3. Custom VAD detects soft speech (< silence_rms) and falls back cleanly to RMS on error.
        soft = struct.pack("<" + "h" * 1600, *([100] * 1600))  # RMS ~0.003 < 0.005
        vad_calls = []

        class FakeVadStream:
            def is_speech(self, chunk, rate=16000):
                vad_calls.append(len(chunk))
                return chunk == soft

        class FakeVad:
            def new_stream(self):
                return FakeVadStream()

        rec_vad = dictate_backends.PipeWireRecorder(
            silence_rms=0.005, silence_s=0.3, vad=FakeVad(), backend="pw-record",
        )
        pcm_vad = rec_vad.record_stream(self._stream([soft] * 2 + [self.quiet] * 5), threading.Event())
        self.assertEqual(len(pcm_vad), 5 * len(soft))
        self.assertEqual(len(vad_calls), 5)

        class BrokenVad:
            def new_stream(self):
                raise RuntimeError("ort crash")

        rec_fb = dictate_backends.PipeWireRecorder(
            silence_rms=0.005, silence_s=0.3, vad=BrokenVad(), backend="pw-record",
        )
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            pcm_fb = rec_fb.record_stream(self._stream([self.loud] * 2 + [self.quiet] * 5), threading.Event())
        self.assertEqual(len(pcm_fb), 5 * len(self.loud))
        self.assertIn("falling back to RMS", err_buf.getvalue())

    def test_smart_turn_runtime_error_falls_back_to_silence_timer(self):
        class FakeOrtError(Exception):
            pass

        detector = mock.Mock()
        detector.predict_pcm.side_effect = FakeOrtError("NoSuchFile")
        recorder = dictate_backends.PipeWireRecorder(
            silence_s=1.2, turn_detector=detector, min_silence_s=0.5, max_pause_s=3.5,
            recheck_s=0.5, short_speech_s=0.0, backend="pw-record",
        )
        chunks = [self.loud] * 2 + [self.quiet] * 25
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            pcm = recorder.record_stream(self._stream(chunks), threading.Event())
        # Checked once at 0.5 s (failed -> disabled), then stopped at exact 1.2 s silence_s (2 + 12 = 14 chunks).
        self.assertEqual(len(pcm), 14 * len(self.loud))
        self.assertEqual(detector.predict_pcm.call_count, 1)
        self.assertIn("falling back to 1.2s silence timer", err_buf.getvalue())

    def test_cold_detector_never_blocks_capture_and_translates_onnx_errors(self):
        gate = threading.Event()
        loaded = threading.Event()

        def slow_factory(_path, _threads):
            gate.wait(2.0)
            loaded.set()
            return FakeOnnxSession([FakeScalar(0.92)])

        det = turn_detector.SmartTurnDetector(
            session_factory=slow_factory,
            feature_extractor=lambda _x: "mel",
            model_resolver=lambda _r, _f: "/fake/model.onnx",
        )
        with mock.patch.object(turn_detector, "prepare_smart_turn_audio", return_value="norm"):
            # Non-blocking check while cold returns None immediately without stalling on slow_factory.
            self.assertIsNone(det.predict_pcm(b"\x10\x00" * 1600, block_on_load=False))
            gate.set()
            self.assertTrue(loaded.wait(2.0))
            # Wait briefly for ready state to publish, then subsequent non-blocking call runs inference.
            for _ in range(50):
                if det.ready:
                    break
                threading.Event().wait(0.01)
            pred = det.predict_pcm(b"\x10\x00" * 1600, block_on_load=False)
            self.assertIsNotNone(pred)
            self.assertTrue(pred.complete)

        # Custom non-RuntimeError ONNX load failure is wrapped in TurnDetectorError.
        class FakeOrtNoSuchFile(Exception):
            pass

        bad_det = turn_detector.SmartTurnDetector(
            session_factory=lambda _p, _t: (_ for _ in ()).throw(FakeOrtNoSuchFile("missing.onnx")),
            model_resolver=lambda _r, _f: "/missing.onnx",
        )
        with self.assertRaises(turn_detector.TurnDetectorError):
            bad_det.preload()


class EndpointFlagTests(unittest.TestCase):
    def test_dictate_and_shared_endpoint_flags_and_validation(self):
        parser = rayneo_dictate.build_parser(env={})
        args = parser.parse_args(["--daemon"])
        self.assertEqual(args.endpoint_mode, "timer")
        self.assertIsNone(turn_detector.build_turn_detector(args))

        env_parser = rayneo_dictate.build_parser(env={"OPENRAYNEO_ENDPOINT_MODE": "smart"})
        smart_args = env_parser.parse_args(["--daemon", "--turn-threshold", "0.6", "--max-pause-s", "4.0"])
        self.assertEqual(smart_args.endpoint_mode, "smart")
        det = turn_detector.build_turn_detector(smart_args)
        self.assertIsInstance(det, turn_detector.SmartTurnDetector)
        self.assertEqual(det.threshold, 0.6)

        for bad_flags in (
            ["--daemon", "--endpoint-mode", "smart", "--turn-threshold", "1.0"],
            ["--daemon", "--endpoint-mode", "smart", "--turn-threshold", "nan"],
            ["--daemon", "--endpoint-mode", "smart", "--min-silence-s", "0"],
            ["--daemon", "--endpoint-mode", "smart", "--min-silence-s", "2.0", "--max-pause-s", "1.0"],
            ["--daemon", "--endpoint-mode", "smart", "--turn-recheck-s", "-0.5"],
        ):
            p = rayneo_dictate.build_parser(env={})
            parsed = p.parse_args(bad_flags)
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ctx:
                turn_detector.build_turn_detector(parsed, p)
            self.assertEqual(ctx.exception.code, 2, bad_flags)

        # Standalone argparse helper also works on arbitrary parsers.
        custom = argparse.ArgumentParser()
        turn_detector.add_endpoint_flags(custom, env={}, default_mode="smart")
        parsed_custom = custom.parse_args([])
        self.assertEqual(parsed_custom.endpoint_mode, "smart")

    def test_live_test_honors_timer_mode_and_surfaces_mic_cleanup_error(self):
        calls = []

        class FakeBridge:
            def __init__(self, fail_stop=False):
                self.fail_stop = fail_stop

            def start_virtual_mic(self, duration=120, sid=None):
                active_sid = sid or "sid-turn"
                calls.append(("start", duration, active_sid))
                return {"running": True, "sid": active_sid}

            def stop_virtual_mic(self, sid=None):
                calls.append(("stop", sid))
                if self.fail_stop:
                    raise OSError("bridge offline")

        # 1. --endpoint-mode timer passes turn_detector=None and never preloads Smart Turn.
        seen_recorders = []

        class StubRecorder:
            def __init__(self, **kwargs):
                seen_recorders.append(kwargs)

            def record(self, _stop):
                return b"\x10\x00" * 1600

        with mock.patch.object(dictate_backends, "PipeWireRecorder", StubRecorder), \
                contextlib.redirect_stdout(io.StringIO()):
            rc = turn_detector.main(["--live-test", "--endpoint-mode", "timer", "--no-whisper", "--once", "--silence-s", "1.5"])
        self.assertEqual(rc, 0)
        self.assertIsNone(seen_recorders[0]["turn_detector"])
        self.assertEqual(seen_recorders[0]["silence_s"], 1.5)

        # 2. --open-glasses-mic starts/stops per turn and returns exit code 1 if stop fails.
        err_buf = io.StringIO()
        with mock.patch.object(dictate_backends, "PipeWireRecorder", StubRecorder), \
                mock.patch.object(rayneo_dictate, "BridgeClient", lambda *_a, **_k: FakeBridge(fail_stop=True)), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err_buf):
            rc = turn_detector.main(["--live-test", "--endpoint-mode", "timer", "--open-glasses-mic", "--no-whisper", "--once"])
        self.assertEqual(rc, 1)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][:2], ("start", 120))
        self.assertTrue(isinstance(calls[0][2], str) and calls[0][2])
        self.assertEqual(calls[1], ("stop", calls[0][2]))
        self.assertIn("failed to stop glasses virtual mic", err_buf.getvalue())

    def test_voice_agent_smart_turn_defaults_env_override_and_preload_fallback(self):
        import rayneo_voice_agent as va
        import voice_remote_helpers as vrh

        # 1. Default mode is smart (threshold 0.65, min_silence 1.2, short_silence 1.8, max_pause 4.5, rms 0.005).
        p_def = va.build_parser(env={})
        def_args = p_def.parse_args([])
        self.assertEqual(
            (def_args.endpoint_mode, def_args.turn_threshold, def_args.min_silence_s,
             def_args.short_silence_s, def_args.max_pause_s, def_args.silence_rms),
            ("smart", 0.65, 1.2, 1.8, 4.5, 0.005),
        )
        p_env = va.build_parser(env={"OPENRAYNEO_ENDPOINT_MODE": "timer"})
        self.assertEqual(p_env.parse_args([]).endpoint_mode, "timer")
        self.assertEqual(p_env.parse_args(["--endpoint-mode", "smart"]).endpoint_mode, "smart")

        # 2. Invalid Smart Turn flags fail validation with exit code 2.
        for bad in (
            ["--turn-threshold", "1.0"],
            ["--min-silence-s", "2.0", "--max-pause-s", "1.0"],
            ["--turn-recheck-s", "0"],
            ["--silence-rms", "0"],
            ["--short-silence-s", "-0.5"],
        ):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ctx:
                vrh.validate_voice_args(p_def, p_def.parse_args(bad))
            self.assertEqual(ctx.exception.code, 2, bad)
        p_bad_env = va.build_parser(env={"OPENRAYNEO_ENDPOINT_MODE": "bogus"})
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ctx:
            vrh.validate_voice_args(p_bad_env, p_bad_env.parse_args([]))
        self.assertEqual(ctx.exception.code, 2)

        # 3. build_cli_io wires one shared SmartTurnDetector into both wake & follow-up recorders and preloads once.
        seen_recorders, preload_calls, logs = [], [], []

        class StubRecorder:
            def __init__(self, **kwargs):
                seen_recorders.append(kwargs)

        class StubDetector:
            def __init__(self, fail_preload=False):
                self.fail_preload = fail_preload
                self.threshold = 0.65

            def preload(self):
                preload_calls.append("preload")
                if self.fail_preload:
                    raise turn_detector.TurnDetectorError("offline")

        stub_det = StubDetector()
        args = p_def.parse_args(["--min-silence-s", "0.6", "--max-pause-s", "4.0", "--turn-recheck-s", "0.4"])
        with mock.patch.object(vrh, "build_turn_detector", return_value=stub_det):
            vrh.build_cli_io(
                p_def, args, validate_url=lambda u: u, read_token=lambda: "tok",
                client_cls=lambda u, t: (u, t), transcriber_cls=lambda *_a: object(),
                recorder_cls=StubRecorder, transcriber_factory=lambda _a: object(), log_fn=logs.append,
            )
        self.assertEqual(len(seen_recorders), 2)
        self.assertIs(seen_recorders[0]["turn_detector"], stub_det)
        self.assertIs(seen_recorders[1]["turn_detector"], stub_det)
        self.assertEqual(seen_recorders[0]["no_speech_s"], 6.0)
        self.assertIsNone(seen_recorders[1]["no_speech_s"])
        self.assertEqual(seen_recorders[0]["min_silence_s"], 0.6)
        self.assertEqual(seen_recorders[0]["max_pause_s"], 4.0)
        self.assertEqual(seen_recorders[0]["recheck_s"], 0.4)
        self.assertIsNotNone(seen_recorders[0]["on_turn_eval"])
        self.assertEqual(preload_calls, ["preload"])
        self.assertEqual(logs, [])
        seen_recorders[0]["on_turn_eval"](turn_detector.TurnPrediction(False, 0.18, 12.0), 0.5)
        seen_recorders[0]["on_turn_eval"](turn_detector.TurnPrediction(True, 0.92, 11.0), 0.5)
        self.assertIn("incomplete -> waiting up to 4s", logs[0])
        self.assertIn("complete", logs[1])
        logs.clear()

        # 4. Preload failure falls back cleanly to timer endpointing (turn_detector=None) with a warning.
        seen_recorders.clear()
        with mock.patch.object(vrh, "build_turn_detector", return_value=StubDetector(fail_preload=True)):
            vrh.build_cli_io(
                p_def, p_def.parse_args([]), validate_url=lambda u: u, read_token=lambda: "tok",
                client_cls=lambda u, t: (u, t), transcriber_cls=lambda *_a: object(),
                recorder_cls=StubRecorder, transcriber_factory=lambda _a: object(), log_fn=logs.append,
            )
        self.assertIsNone(seen_recorders[0]["turn_detector"])
        self.assertIsNone(seen_recorders[1]["turn_detector"])
        self.assertTrue(any("falling back to timer" in m for m in logs))

        # 5. --endpoint-mode timer passes turn_detector=None and skips preload.
        seen_recorders.clear()
        vrh.build_cli_io(
            p_def, p_def.parse_args(["--endpoint-mode", "timer", "--no-preload"]),
            validate_url=lambda u: u, read_token=lambda: "tok",
            client_cls=lambda u, t: (u, t), transcriber_cls=lambda *_a: object(),
            recorder_cls=StubRecorder, transcriber_factory=lambda _a: object(), log_fn=logs.append,
        )
        self.assertIsNone(seen_recorders[0]["turn_detector"])
        self.assertIsNone(seen_recorders[1]["turn_detector"])

    def test_filler_phrases_relisten_and_never_block_real_confirmations(self):
        import voice_agent_responder as var
        import voice_remote_helpers as vrh

        for filler in ("um", "Um...", "uh", "hmm!", "嗯。", "呃", "啊？"):
            self.assertTrue(var.is_filler_phrase(filler), filler)
        for keep in ("ok", "okay", "yes", "好的", "stop", "bye", "um check git status", "/plan"):
            self.assertFalse(var.is_filler_phrase(keep), keep)

        # Filler with relisten budget continues listening and returns the real prompt.
        tx = iter(["嗯。", "check git status"])
        logs: list[str] = []
        val, stopped = vrh.capture_and_transcribe(
            object(), lambda _s: b"\x10\x00" * 1600, lambda _p: next(tx), "w1",
            threading.Event(), threading.Event(), lambda *_a: None, logs.append,
            relisten_budget_s=30.0, monotonic=lambda: 10.0,
        )
        self.assertEqual((val, stopped), ("check git status", False))
        self.assertTrue(any("ignoring filler" in m for m in logs))

        # Standalone filler without relisten returns empty instead of triggering an LLM turn.
        logs.clear()
        val2, stopped2 = vrh.capture_and_transcribe(
            object(), lambda _s: b"\x10\x00" * 1600, lambda _p: "Um...", "w2",
            threading.Event(), threading.Event(), lambda *_a: None, logs.append,
            relisten_budget_s=0.0,
        )
        self.assertEqual((val2, stopped2), ("", False))
        self.assertTrue(any("ignoring standalone filler" in m for m in logs))

    def test_silero_vad_stream_batches_frames_and_preserves_state_across_chunks(self):
        try:
            import numpy as np
        except ImportError:
            self.skipTest("numpy not installed in this Python environment")

        seen_shapes = []

        class FakeVadSession:
            def run(self, _out, feed):
                seen_shapes.append(feed["input"].shape)
                k = feed["input"].shape[0]
                peak = float(np.abs(feed["input"][:, 64:]).max())
                probs = np.full((k,), 0.9 if peak > 0.1 else 0.05, dtype=np.float32)
                return probs, feed["h"] + 1.0, feed["c"] + 1.0

        det = turn_detector.SileroSpeechDetector(threshold=0.35, session_factory=FakeVadSession)
        stream = det.new_stream()
        loud_100ms = struct.pack("<" + "h" * 1600, *([8000] * 1600))
        quiet_100ms = b"\x00\x00" * 1600
        self.assertTrue(stream.is_speech(loud_100ms))
        # Chunk 2 carries the 64-sample loud tail from chunk 1 into frame 0; chunk 3 is pure silence.
        self.assertTrue(stream.is_speech(quiet_100ms))
        self.assertFalse(stream.is_speech(quiet_100ms))
        # 1600 -> 3 frames (64 rem) -> +1600=1664 -> 3 frames (128 rem) -> +1600=1728 -> 3 frames (192 rem).
        self.assertEqual(seen_shapes, [(3, 576), (3, 576), (3, 576)])


if __name__ == "__main__":
    unittest.main()
