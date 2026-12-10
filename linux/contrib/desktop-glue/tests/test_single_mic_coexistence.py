# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Hermetic tests for Linux single-mic + native 0x0d recorder tagging coexistence."""

from __future__ import annotations

import ast
import io
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

GLUE_DIR = Path(__file__).resolve().parent.parent
if str(GLUE_DIR) not in sys.path:
    sys.path.insert(0, str(GLUE_DIR))

import dictate_backends  # noqa: E402
import rayneo_dictate  # noqa: E402
import rayneo_voice_agent  # noqa: E402
import voice_remote_helpers  # noqa: E402

PW_INTERNAL_PROPS = '{ openrayneo.internal = "native" application.id = "com.openrayneo.voice-agent" }'
PA_INTERNAL_FLAG = "--property=openrayneo.internal=native"
PA_APP_ID_FLAG = "--property=application.id=com.openrayneo.voice-agent"


class _FakeProc:
    """Minimal Popen double returning one speech chunk + silence so record() finishes cleanly."""

    def __init__(self, pcm: bytes | None = None):
        loud = b"\x00\x40" * 1600  # 100 ms speech @ 16 kHz s16le
        quiet = b"\x00\x00" * 1600
        self.stdout = io.BytesIO(pcm if pcm is not None else (loud * 2 + quiet * 4))
        self.terminated = False
        self.killed = False

    def terminate(self):
        self.terminated = True

    def kill(self):
        self.killed = True

    def wait(self, timeout=None):
        return 0


class _CapturingPopen:
    def __init__(self):
        self.commands: list[list[str]] = []

    def __call__(self, cmd, **kwargs):
        self.commands.append(list(cmd))
        return _FakeProc()


class _FakeBridgeClient:
    def __init__(self):
        self.calls: list[tuple] = []

    def start_virtual_mic(self, duration=3600, language="en-US", sid=None):
        active_sid = sid or "sid-ptt"
        self.calls.append(("start_virtual_mic", duration, language, active_sid))
        return {"running": True, "sid": active_sid}

    def stop_virtual_mic(self, sid=None):
        self.calls.append(("stop_virtual_mic", sid))
        return {"running": False, "sid": None}

    def start_native_assistant(self, wake_id, duration=60):
        self.calls.append(("start_native_assistant", wake_id, duration))
        return {"active": True, "capturing": True, "wakeID": wake_id, "captureID": wake_id}

    def stop_native_assistant(self, wake_id=None):
        self.calls.append(("stop_native_assistant", wake_id))
        return {"active": True, "capturing": False, "wakeID": wake_id}


class _FakeTranscriber:
    def preload(self):
        return None

    def transcribe(self, pcm: bytes) -> str:
        return "ok" if pcm else ""


def _assert_tagged(tc: unittest.TestCase, backend: str, argv: list[str]) -> None:
    if backend == "pw-record":
        tc.assertEqual(argv[0], "pw-record")
        tc.assertEqual(argv[-1], "-")
        tc.assertIn("-P", argv)
        idx = argv.index("-P")
        tc.assertEqual(argv[idx + 1], PW_INTERNAL_PROPS)
    else:
        tc.assertEqual(argv[0], "parecord")
        tc.assertIn(PA_INTERNAL_FLAG, argv)
        tc.assertIn(PA_APP_ID_FLAG, argv)


def _assert_untagged(tc: unittest.TestCase, backend: str, argv: list[str]) -> None:
    joined = " ".join(argv)
    tc.assertEqual(argv[0], backend)
    tc.assertNotIn("openrayneo.internal", joined)
    tc.assertNotIn("com.openrayneo.voice-agent", joined)
    if backend == "pw-record":
        tc.assertNotIn("-P", argv)
        tc.assertEqual(argv[-1], "-")


class SingleMicCoexistenceTests(unittest.TestCase):
    def test_pipewire_recorder_default_untagged_vs_internal_native_both_backends(self):
        for backend in ("pw-record", "parecord"):
            with self.subTest(backend=backend):
                popen = _CapturingPopen()
                untagged = dictate_backends.PipeWireRecorder(
                    silence_s=0.2, backend=backend, popen=popen,
                )
                self.assertFalse(untagged.internal_native)
                _assert_untagged(self, backend, untagged.command())
                pcm1 = untagged.record(threading.Event())
                self.assertTrue(pcm1)

                tagged = dictate_backends.PipeWireRecorder(
                    silence_s=0.2, backend=backend, popen=popen, internal_native=True,
                )
                self.assertTrue(tagged.internal_native)
                _assert_tagged(self, backend, tagged.command())
                pcm2 = tagged.record(threading.Event())
                self.assertTrue(pcm2)

                self.assertEqual(len(popen.commands), 2)
                _assert_untagged(self, backend, popen.commands[0])
                _assert_tagged(self, backend, popen.commands[1])

    def test_voice_remote_build_cli_io_tags_both_recorders_for_both_backends(self):
        parser = rayneo_voice_agent.build_parser(env={})
        args = parser.parse_args(["--endpoint-mode", "timer", "--no-preload", "--silence-s", "0.2"])
        for backend, which_ret in (("pw-record", "/usr/bin/pw-record"), ("parecord", None)):
            with self.subTest(backend=backend):
                popen = _CapturingPopen()
                with mock.patch.object(dictate_backends.shutil, "which", return_value=which_ret):
                    _, _, recorder, follow_up = voice_remote_helpers.build_cli_io(
                        parser, args,
                        validate_url=lambda u: u,
                        read_token=lambda: "tok",
                        client_cls=lambda u, t: (u, t),
                        transcriber_cls=lambda *_a, **_k: _FakeTranscriber(),
                        recorder_cls=dictate_backends.PipeWireRecorder,
                        transcriber_factory=lambda _a: _FakeTranscriber(),
                    )
                    self.assertIsInstance(recorder, dictate_backends.PipeWireRecorder)
                    self.assertIsInstance(follow_up, dictate_backends.PipeWireRecorder)
                    self.assertIsNot(recorder, follow_up)
                    self.assertIs(recorder.popen, subprocess.Popen)
                    self.assertIs(follow_up.popen, subprocess.Popen)
                    self.assertTrue(recorder.internal_native)
                    self.assertTrue(follow_up.internal_native)
                    self.assertEqual(recorder.backend, backend)
                    self.assertEqual(follow_up.backend, backend)
                    self.assertIsNotNone(recorder.no_speech_s)
                    self.assertIsNone(follow_up.no_speech_s)

                    recorder.popen = popen
                    follow_up.popen = popen
                    self.assertTrue(recorder.record(threading.Event()))
                    self.assertTrue(follow_up.record(threading.Event()))

                self.assertEqual(len(popen.commands), 2)
                _assert_tagged(self, backend, popen.commands[0])
                _assert_tagged(self, backend, popen.commands[1])

    def test_rayneo_dictate_main_wires_untagged_ptt_and_tagged_crown_both_backends(self):
        for backend, which_ret in (("pw-record", "/usr/bin/pw-record"), ("parecord", None)):
            with self.subTest(backend=backend):
                captured: dict[str, object] = {}

                def fake_run_daemon(dictator, client, socket_path, crown_mode="dictate"):
                    captured["dictator"] = dictator
                    captured["crown_mode"] = crown_mode

                with tempfile.TemporaryDirectory() as tmp:
                    sock_path = os.path.join(tmp, "dictate.sock")
                    with mock.patch.object(dictate_backends.shutil, "which", return_value=which_ret), \
                            mock.patch.object(rayneo_dictate, "run_daemon", fake_run_daemon), \
                            mock.patch.object(rayneo_dictate, "_read_token", return_value="tok"), \
                            mock.patch.object(rayneo_dictate, "build_transcriber", return_value=_FakeTranscriber()):
                        rc = rayneo_dictate.main([
                            "--daemon", "--no-preload", "--endpoint-mode", "timer",
                            "--silence-s", "0.2", "--socket", sock_path,
                        ])
                self.assertEqual(rc, 0)
                dictator = captured["dictator"]
                self.assertIsInstance(dictator, rayneo_dictate.Dictator)
                self.assertIsNot(dictator.recorder, dictator.crown_recorder)
                self.assertFalse(dictator.recorder.internal_native)
                self.assertTrue(dictator.crown_recorder.internal_native)
                self.assertEqual(dictator.recorder.backend, backend)
                self.assertEqual(dictator.crown_recorder.backend, backend)

                popen_ptt = _CapturingPopen()
                popen_crown = _CapturingPopen()
                dictator.recorder.popen = popen_ptt
                dictator.crown_recorder.popen = popen_crown
                dictator.client = _FakeBridgeClient()
                pasted: list[tuple[str, bool]] = []
                dictator.paster = lambda text, term: pasted.append((text, term))
                dictator.terminal_detector = lambda: False

                self.assertTrue(dictator.start_ptt())
                dictator.wait(5)
                self.assertTrue(dictator.start_crown({"wakeID": "w-crown-1"}))
                dictator.wait(5)

                self.assertEqual(len(popen_ptt.commands), 1)
                self.assertEqual(len(popen_crown.commands), 1)
                _assert_untagged(self, backend, popen_ptt.commands[0])
                _assert_tagged(self, backend, popen_crown.commands[0])
                self.assertEqual(pasted, [("ok", False), ("ok", False)])

    def test_injected_pipewire_recorder_subclass_preserved_without_isinstance_branching(self):
        class SubclassRecorder(dictate_backends.PipeWireRecorder):
            def __init__(self):
                super().__init__(silence_s=0.2, backend="pw-record")
                self.invocations = 0

            def record(self, stop_event: threading.Event) -> bytes:
                self.invocations += 1
                return b"\x00\x40" * 3200

        sub = SubclassRecorder()
        client = _FakeBridgeClient()
        pasted: list[tuple[str, bool]] = []
        dictator = rayneo_dictate.Dictator(
            client, sub, _FakeTranscriber(),
            paster=lambda text, term: pasted.append((text, term)),
            terminal_detector=lambda: False,
        )
        self.assertIs(dictator.crown_recorder, sub)
        self.assertIs(dictator.recorder, sub)

        self.assertTrue(dictator.start_crown({"wakeID": "w-sub"}))
        dictator.wait(5)
        self.assertTrue(dictator.start_ptt())
        dictator.wait(5)

        self.assertEqual(sub.invocations, 2)
        self.assertEqual(pasted, [("ok", False), ("ok", False)])

    def test_single_arg_fake_recorder_compatibility_untouched(self):
        class OneArgFakeRecorder:
            def __init__(self):
                self.calls = 0

            def record(self, stop_event: threading.Event) -> bytes:
                self.calls += 1
                return b"\x10\x00" * 3200

        fake_rec = OneArgFakeRecorder()
        client = _FakeBridgeClient()
        pasted: list[tuple[str, bool]] = []
        dictator = rayneo_dictate.Dictator(
            client, fake_rec, _FakeTranscriber(),
            paster=lambda text, term: pasted.append((text, term)),
            terminal_detector=lambda: True,
        )
        self.assertIs(dictator.crown_recorder, fake_rec)
        self.assertTrue(dictator.start_crown({"wakeID": "w-fake"}))
        dictator.wait(5)
        self.assertTrue(dictator.start_ptt())
        dictator.wait(5)
        self.assertEqual(fake_rec.calls, 2)
        self.assertEqual(pasted, [("ok", True), ("ok", True)])

    def test_desktop_glue_top_level_imports_are_stdlib_or_local_siblings_only(self):
        local_modules = {p.stem for p in GLUE_DIR.glob("*.py")}
        allowed = set(sys.stdlib_module_names) | local_modules | {"__future__"}
        for name in ("dictate_backends.py", "voice_remote_helpers.py", "rayneo_dictate.py"):
            tree = ast.parse((GLUE_DIR / name).read_text(encoding="utf-8"), filename=name)
            for node in tree.body:
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        root = alias.name.split(".", 1)[0]
                        self.assertIn(root, allowed, f"{name} imports non-stdlib module {root!r}")
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    root = node.module.split(".", 1)[0]
                    self.assertIn(root, allowed, f"{name} imports non-stdlib module {root!r}")


if __name__ == "__main__":
    unittest.main()
