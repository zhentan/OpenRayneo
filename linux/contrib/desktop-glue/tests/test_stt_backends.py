"""Hermetic loopback tests for stt_backends, CLI wiring, CJK dismiss/meta phrases, and vLLM unit."""

from __future__ import annotations

import contextlib
import email.parser
import email.policy
import io
import json
import os
import re
import struct
import subprocess
import sys
import threading
import unittest
import urllib.request
import wave
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR = TESTS_DIR.parent
LINUX_DIR = GLUE_DIR.parent.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from test_desktop_glue import dead_url, event  # noqa: E402
from test_voice_agent_ux import StreamVoiceClient  # noqa: E402
import rayneo_dictate  # noqa: E402
import rayneo_voice_agent as va  # noqa: E402
import stt_backends as sb  # noqa: E402
import voice_agent_responder as var  # noqa: E402
import voice_remote_helpers as vrh  # noqa: E402


def _make_pcm(samples: int = 3200) -> bytes:
    return struct.pack(f"<{samples}h", *((i * 137) % 16000 - 8000 for i in range(samples)))


def _parse_multipart(content_type: str, body: bytes) -> dict[str, dict]:
    raw_msg = f"Content-Type: {content_type}\r\nMIME-Version: 1.0\r\n\r\n".encode("ascii") + body
    msg = email.parser.BytesParser(policy=email.policy.default).parsebytes(raw_msg)
    fields: dict[str, dict] = {}
    for part in msg.iter_parts():
        name = part.get_param("name", header="content-disposition")
        if name:
            fields[name] = {
                "filename": part.get_filename(),
                "content_type": part.get_content_type(),
                "payload": part.get_payload(decode=True),
            }
    return fields


class MockSTTServer:
    """Hermetic stdlib ThreadingHTTPServer speaking OpenAI /v1/audio/transcriptions + /v1/models."""

    def __init__(self, handler_fn=None):
        self.handler_fn = handler_fn
        self.requests: list[dict] = []
        srv = self

        class Handler(BaseHTTPRequestHandler):
            def _dispatch(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                ctype = self.headers.get("Content-Type") or ""
                fields = _parse_multipart(ctype, raw) if ctype.startswith("multipart/form-data") else None
                rec = {
                    "method": self.command,
                    "path": self.path,
                    "headers": dict(self.headers.items()),
                    "raw": raw,
                    "fields": fields,
                }
                srv.requests.append(rec)
                if srv.handler_fn is not None:
                    status, body, extra_headers = srv.handler_fn(rec)
                elif self.command == "GET" and self.path == "/v1/models":
                    status, body, extra_headers = 200, {"data": [{"id": sb.DEFAULT_STT_MODEL}]}, {}
                else:
                    status, body, extra_headers = 200, {"text": "hello world"}, {}
                data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                for k, v in extra_headers.items():
                    self.send_header(k, v)
                if "Content-Type" not in extra_headers:
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                try:
                    self.wfile.write(data)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            do_GET = do_POST = _dispatch

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.url = f"{self.base_url}/v1/audio/transcriptions"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class HttpTranscriberTests(unittest.TestCase):
    def setUp(self):
        self.servers: list[MockSTTServer] = []

    def tearDown(self):
        for s in self.servers:
            s.close()

    def _start_server(self, handler_fn=None) -> MockSTTServer:
        srv = MockSTTServer(handler_fn)
        self.servers.append(srv)
        return srv

    def test_pcm_to_wav_and_multipart_utf8_en_zh_mixed_and_language_toggle(self):
        pcm = _make_pcm(2400)  # 4800 bytes = 150 ms
        wav_bytes = sb.pcm_to_wav_bytes(pcm + b"\xff")  # odd byte safely trimmed
        with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
            self.assertEqual((wf.getnchannels(), wf.getsampwidth(), wf.getframerate()), (1, 2, 16000))
            self.assertEqual(wf.readframes(wf.getnframes()), pcm)
        with self.assertRaises(ValueError):
            sb.pcm_to_wav_bytes(pcm, sample_rate=0)

        replies = iter([
            "  Hello world  ",
            "请帮我检查一下今天的提交",
            "  请帮我 check 一下 git status \n",
            "   ",
        ])
        srv = self._start_server(lambda _r: (200, {"text": next(replies)}, {}))

        # Auto-detect (language=None): omits language field; handles EN, ZH, code-switching, empty.
        tx_auto = sb.HttpTranscriber(srv.url, model="Qwen/Qwen3-ASR-0.6B", language=None)
        self.assertEqual(tx_auto.transcribe(pcm), "Hello world")
        self.assertEqual(tx_auto.transcribe(pcm), "请帮我检查一下今天的提交")
        self.assertEqual(tx_auto.transcribe(pcm), "请帮我 check 一下 git status")
        self.assertEqual(tx_auto.transcribe(pcm), "")

        req0 = srv.requests[0]
        self.assertEqual((req0["method"], req0["path"]), ("POST", "/v1/audio/transcriptions"))
        self.assertNotIn("Authorization", req0["headers"])
        fields0 = req0["fields"]
        self.assertEqual(set(fields0), {"file", "model"})
        self.assertNotIn("language", fields0)
        self.assertEqual(fields0["model"]["payload"].decode("utf-8"), "Qwen/Qwen3-ASR-0.6B")
        self.assertEqual(fields0["file"]["filename"], "audio.wav")
        self.assertEqual(fields0["file"]["content_type"], "audio/wav")
        with wave.open(io.BytesIO(fields0["file"]["payload"]), "rb") as wf:
            self.assertEqual((wf.getnchannels(), wf.getsampwidth(), wf.getframerate()), (1, 2, 16000))
            self.assertEqual(wf.readframes(wf.getnframes()), pcm)

        # Explicit language: includes language field.
        srv2 = self._start_server(lambda _r: (200, {"text": "你好"}, {}))
        tx_zh = sb.HttpTranscriber(srv2.url, model="Qwen/Qwen3-ASR-1.7B", language="zh")
        self.assertEqual(tx_zh.transcribe(pcm), "你好")
        fields_zh = srv2.requests[0]["fields"]
        self.assertEqual(fields_zh["model"]["payload"].decode("utf-8"), "Qwen/Qwen3-ASR-1.7B")
        self.assertEqual(fields_zh["language"]["payload"].decode("utf-8"), "zh")

    def test_short_or_empty_pcm_skips_http_and_exact_threshold_runs(self):
        srv = self._start_server(lambda _r: (200, {"text": "ok"}, {}))
        tx = sb.HttpTranscriber(srv.url)
        for short in (b"", b"\x10\x00" * 100, b"\x10\x00" * 1599, b"\x10" * 3199):
            self.assertEqual(tx.transcribe(short), "")
        self.assertEqual(srv.requests, [])
        self.assertEqual(tx.transcribe(b"\x10\x00" * 1600), "ok")
        self.assertEqual(len(srv.requests), 1)

    def test_api_key_auth_header_and_zero_leakage_on_errors_and_repr(self):
        secret = "sk-openrayneo-super-secret-999"

        def _handler(req):
            if req["path"] == "/v1/models":
                return 401, {"error": f"bad token {secret}"}, {}
            if req["headers"].get("Authorization") == f"Bearer {secret}" and len(srv.requests) == 1:
                return 200, {"text": "authed"}, {}
            # Put secret straddling the 200-char snippet boundary to verify redact-before-truncate.
            return 401, {"error": ("x" * 185) + secret + " tail"}, {}

        srv = self._start_server(_handler)
        logs: list[str] = []
        tx = sb.HttpTranscriber(srv.url, api_key=secret, log_fn=logs.append)
        self.assertNotIn(secret, repr(tx))

        self.assertEqual(tx.transcribe(_make_pcm()), "authed")
        self.assertEqual(srv.requests[0]["headers"].get("Authorization"), f"Bearer {secret}")

        with self.assertRaises(RuntimeError) as ctx:
            tx.transcribe(_make_pcm())
        self.assertIn("401", str(ctx.exception))
        self.assertNotIn(secret, str(ctx.exception))
        self.assertNotIn(secret[:10], str(ctx.exception))

        tx.preload()
        self.assertEqual(len(logs), 1)
        self.assertNotIn(secret, logs[0])
        self.assertEqual(srv.requests[-1]["headers"].get("Authorization"), f"Bearer {secret}")

        for bad_key in ("bad\r\nkey", "sk-\u2014secret", "sk bad key"):
            with self.assertRaises(ValueError, msg=repr(bad_key)) as kctx:
                sb.HttpTranscriber(srv.url, api_key=bad_key)
            self.assertNotIn("secret", str(kctx.exception))
            self.assertNotIn("bad", str(kctx.exception))

        # Child agent env strips STT secrets so tools/subagents never inherit them.
        with mock.patch.dict(os.environ, {"OPENRAYNEO_STT_API_KEY": secret, "VLLM_API_KEY": secret}):
            cenv = var._child_env()
            self.assertEqual(cenv.get("OPENRAYNEO_VOICE_AGENT"), "1")
            self.assertNotIn("OPENRAYNEO_STT_API_KEY", cenv)
            self.assertNotIn("VLLM_API_KEY", cenv)

    def test_proxy_ignored_redirects_refused_and_loopback_validation(self):
        proxy = self._start_server()
        target = self._start_server()
        redirector = self._start_server(
            lambda _r: (307, b"", {"Location": f"{target.base_url}/v1/audio/transcriptions"})
        )
        local = self._start_server(lambda _r: (200, {"text": "direct"}, {}))

        # 1. HTTP_PROXY / http_proxy ignored on both transcribe and preload.
        with mock.patch.dict(os.environ, {"HTTP_PROXY": proxy.url, "http_proxy": proxy.url}):
            for k in ("no_proxy", "NO_PROXY"):
                os.environ.pop(k, None)
            self.assertEqual(urllib.request.getproxies().get("http"), proxy.url)
            tx = sb.HttpTranscriber(local.url)
            tx.preload()
            self.assertEqual(tx.transcribe(_make_pcm()), "direct")
        self.assertEqual(proxy.requests, [])
        self.assertEqual([r["path"] for r in local.requests], ["/v1/models", "/v1/audio/transcriptions"])

        # 2. 307 redirects refused on both transcribe and preload (target never touched).
        logs: list[str] = []
        tx_redir = sb.HttpTranscriber(redirector.url, api_key="secret-k", log_fn=logs.append)
        tx_redir.preload()
        self.assertEqual(len(logs), 1)
        with self.assertRaises(RuntimeError) as ctx:
            tx_redir.transcribe(_make_pcm())
        self.assertIn("307", str(ctx.exception))
        self.assertNotIn("secret-k", str(ctx.exception))
        self.assertEqual(target.requests, [])

        # 3. Loopback-only URL validation.
        for good in (
            "http://127.0.0.1:8000/v1/audio/transcriptions",
            "http://localhost:8000/v1/audio/transcriptions",
            "http://[::1]:8000/v1/audio/transcriptions",
        ):
            self.assertEqual(sb.validate_stt_url(good), good)
        for bad in (
            "",
            "https://127.0.0.1:8000/v1/audio/transcriptions",
            "http://example.com/v1/audio/transcriptions",
            "http://10.0.0.1:8000/v1/audio/transcriptions",
            "http://127.0.0.1@evil.example/v1/audio/transcriptions",
            "http://user:topsecret@127.0.0.1:8000/v1/audio/transcriptions",
            "https://user:topsecret@evil.example/v1/audio/transcriptions",
            "http://@127.0.0.1:8000/v1/audio/transcriptions",
            "http://127.0.0.1:8000/v1/audio/transcriptions?api_key=topsecret",
            "http://127.0.0.1:8000/v1/audio/transcriptions#frag",
            "http://127.0.0.1:0/v1/audio/transcriptions",
            "http://127.0.0.1:99999/v1/audio/transcriptions",
            "http://127.0.0.1:8000/v1\nX-Inject: 1",
            "http://127.0.0.1:8000/v1/audio/\u2014transcriptions",
            "http://user:topsecret＠127.0.0.1:8000/v1/audio/transcriptions",
            "file:///etc/passwd",
        ):
            with self.assertRaises(ValueError, msg=bad) as uctx:
                sb.HttpTranscriber(bad)
            self.assertNotIn("topsecret", str(uctx.exception))

    def test_preload_warns_without_crashing_and_malformed_responses_raise(self):
        logs: list[str] = []
        dead = f"{dead_url()}/v1/audio/transcriptions"
        tx_dead = sb.HttpTranscriber(dead, timeout_s=1.0, log_fn=logs.append)
        tx_dead.preload()  # must warn, never crash startup
        self.assertEqual(len(logs), 1)
        self.assertIn("/v1/models", logs[0])
        with self.assertRaises(RuntimeError):
            tx_dead.transcribe(_make_pcm())

        # Prefixed /v1/audio/transcriptions preserves path prefix; other custom paths probe /v1/models.
        custom_srv = self._start_server()
        tx_prefixed = sb.HttpTranscriber(f"{custom_srv.base_url}/asr/v1/audio/transcriptions", log_fn=logs.append)
        self.assertEqual(tx_prefixed.health_url, f"{custom_srv.base_url}/asr/v1/models")
        tx_prefixed.preload()
        self.assertEqual(custom_srv.requests[-1]["path"], "/asr/v1/models")
        tx_custom = sb.HttpTranscriber(f"{custom_srv.base_url}/custom/transcribe", log_fn=logs.append)
        self.assertEqual(tx_custom.health_url, f"{custom_srv.base_url}/v1/models")
        tx_custom.preload()
        self.assertEqual(custom_srv.requests[-1]["path"], "/v1/models")

        # Broken HTTPError body read does not crash preload() and wraps as RuntimeError in transcribe().
        class BrokenErrFp:
            closed = False
            def read(self, _n=-1): raise OSError("reset during 503 body")
            def close(self): self.closed = True

        broken_opener = mock.Mock()
        broken_opener.open.side_effect = lambda req, timeout=None: (_ for _ in ()).throw(
            sb.urllib.error.HTTPError(req.full_url, 503, "Unavailable", {}, BrokenErrFp())
        )
        broken_logs: list[str] = []
        tx_broken = sb.HttpTranscriber(custom_srv.url, opener=broken_opener, log_fn=broken_logs.append)
        tx_broken.preload()
        self.assertEqual(len(broken_logs), 1)
        with self.assertRaisesRegex(RuntimeError, "HTTP 503"):
            tx_broken.transcribe(_make_pcm())

        # Malformed HTTP / JSON payloads raise descriptive RuntimeError.
        bad_cases = [
            (500, b"internal boom"),
            (200, b"not-json"),
            (200, b"\xff\xfe"),
            (200, b'{"result": "wrong key"}'),
            (200, b'{"text": 123}'),
            (200, b'["list"]'),
        ]
        for status, payload in bad_cases:
            srv = self._start_server(lambda _r, s=status, p=payload: (s, p, {}))
            with self.assertRaises(RuntimeError, msg=(status, payload)):
                sb.HttpTranscriber(srv.url).transcribe(_make_pcm())


class CliFlagsAndWiringTests(unittest.TestCase):
    def test_defaults_env_overrides_and_auto_detect_language_on_http(self):
        class StubWhisper:
            def __init__(self, model, device, compute_type, language):
                self.args = (model, device, compute_type, language)

        # 1. Defaults preserve faster-whisper + whisper_language='en'.
        for build_fn, base_argv in (
            (rayneo_dictate.build_parser, ["--daemon"]),
            (va.build_parser, []),
        ):
            p = build_fn(env={})
            args = p.parse_args(base_argv)
            self.assertEqual(args.stt_backend, "faster-whisper")
            self.assertEqual(args.stt_url, sb.DEFAULT_STT_URL)
            self.assertEqual(args.stt_model, sb.DEFAULT_STT_MODEL)
            self.assertEqual(args.stt_timeout_s, sb.DEFAULT_STT_TIMEOUT_S)
            self.assertEqual(args.whisper_language, "en")
            w = sb.build_transcriber(args, p, whisper_cls=StubWhisper)
            self.assertIsInstance(w, StubWhisper)
            self.assertEqual(w.args[3], "en")

            # Explicit --whisper-language "" on faster-whisper -> auto-detect None.
            w_auto = sb.build_transcriber(p.parse_args([*base_argv, "--whisper-language", ""]), p, whisper_cls=StubWhisper)
            self.assertIsNone(w_auto.args[3])

            # --stt-backend http WITHOUT --whisper-language -> auto-detect None (multilingual EN+ZH!).
            h_auto = sb.build_transcriber(p.parse_args([*base_argv, "--stt-backend", "http"]), p, whisper_cls=StubWhisper)
            self.assertIsInstance(h_auto, sb.HttpTranscriber)
            self.assertIsNone(h_auto.language)

            # --stt-backend http WITH explicit --whisper-language -> honored.
            h_en = sb.build_transcriber(
                p.parse_args([*base_argv, "--stt-backend", "http", "--whisper-language", "en"]),
                p, whisper_cls=StubWhisper,
            )
            self.assertEqual(h_en.language, "en")
            h_zh = sb.build_transcriber(
                p.parse_args([*base_argv, "--stt-backend", "http", "--whisper-language", "zh"]),
                p, whisper_cls=StubWhisper,
            )
            self.assertEqual(h_zh.language, "zh")

            # Env overrides for OPENRAYNEO_STT_*.
            env = {
                "OPENRAYNEO_STT_BACKEND": "http",
                "OPENRAYNEO_STT_URL": "http://localhost:8123/v1/audio/transcriptions",
                "OPENRAYNEO_STT_MODEL": "Qwen/Qwen3-ASR-1.7B",
                "OPENRAYNEO_STT_TIMEOUT_S": "15.5",
                "OPENRAYNEO_STT_API_KEY": "env-key-1",
            }
            p_env = build_fn(env=env)
            a_env = p_env.parse_args(base_argv)
            tx = sb.build_transcriber(a_env, p_env, whisper_cls=StubWhisper)
            self.assertIsInstance(tx, sb.HttpTranscriber)
            self.assertEqual(tx.url, "http://localhost:8123/v1/audio/transcriptions")
            self.assertEqual(tx.model, "Qwen/Qwen3-ASR-1.7B")
            self.assertEqual(tx.timeout_s, 15.5)
            self.assertIsNone(tx.language)
            self.assertEqual(tx._api_key, "env-key-1")
            # Stale OPENRAYNEO_STT_TIMEOUT_S must not break faster-whisper, but rejects http unless overridden.
            for bad_to in ("bogus", "-5"):
                p_stale = build_fn(env={"OPENRAYNEO_STT_TIMEOUT_S": bad_to})
                a_fw = p_stale.parse_args(base_argv)
                self.assertEqual(sb.validate_stt_args(a_fw, p_stale)[0], "faster-whisper")
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as to_ctx:
                    sb.validate_stt_args(p_stale.parse_args([*base_argv, "--stt-backend", "http"]), p_stale)
                self.assertEqual(to_ctx.exception.code, 2)
                a_ovr = p_stale.parse_args([*base_argv, "--stt-backend", "http", "--stt-timeout-s", "20"])
                self.assertEqual(sb.validate_stt_args(a_ovr, p_stale)[3], 20.0)

    def test_invalid_stt_flags_exit_2_before_http_on_dictate_and_voice_agent(self):
        bad_cases = (
            ["--stt-backend", "bogus"],
            ["--stt-backend", "http", "--stt-url", "http://example.com/v1/audio/transcriptions"],
            ["--stt-backend", "http", "--stt-url", "https://127.0.0.1:8000/v1/audio/transcriptions"],
            ["--stt-backend", "http", "--stt-url", "http://127.0.0.1@evil.example/v1/audio/transcriptions"],
            ["--stt-backend", "http", "--stt-model", "   "],
            ["--stt-timeout-s", "0"],
            ["--stt-timeout-s", "-2"],
            ["--stt-timeout-s", "nan"],
            ["--stt-timeout-s", "inf"],
        )
        with mock.patch.object(rayneo_dictate._OPENER, "open") as bridge_open, \
                mock.patch.object(sb._OPENER, "open") as stt_open, \
                contextlib.redirect_stderr(io.StringIO()):
            for extra in bad_cases:
                with self.assertRaises(SystemExit) as d_ctx:
                    rayneo_dictate.main(["--daemon", "--no-preload", *extra])
                self.assertEqual(d_ctx.exception.code, 2, ("dictate", extra))
                with self.assertRaises(SystemExit) as v_ctx:
                    va.main(["--no-preload", *extra])
                self.assertEqual(v_ctx.exception.code, 2, ("voice_agent", extra))
            with mock.patch.dict(os.environ, {"OPENRAYNEO_STT_BACKEND": "bogus"}):
                with self.assertRaises(SystemExit) as ctx1:
                    rayneo_dictate.main(["--daemon", "--no-preload"])
                self.assertEqual(ctx1.exception.code, 2)
                with self.assertRaises(SystemExit) as ctx2:
                    va.main(["--no-preload"])
                self.assertEqual(ctx2.exception.code, 2)
            bridge_open.assert_not_called()
            stt_open.assert_not_called()

    def test_build_cli_io_constructs_and_preloads_http_transcriber(self):
        srv = MockSTTServer()
        try:
            logs: list[str] = []
            p = va.build_parser(env={})
            args = p.parse_args(["--stt-backend", "http", "--stt-url", srv.url, "--endpoint-mode", "timer"])
            _, tx, _, _ = vrh.build_cli_io(
                p, args, validate_url=lambda u: u, read_token=lambda: "tok",
                client_cls=lambda u, t: (u, t), transcriber_cls=mock.Mock(),
                recorder_cls=lambda **kw: kw, log_fn=logs.append,
            )
            self.assertIsInstance(tx, sb.HttpTranscriber)
            self.assertIsNone(tx.language)
            self.assertEqual([r["path"] for r in srv.requests], ["/v1/models"])
            self.assertEqual(logs, [])
        finally:
            srv.close()

    def test_stdlib_only_import_for_stt_backends(self):
        probe = (
            "import sys; sys.path.insert(0, %r); import stt_backends; "
            "bad = {'faster_whisper', 'numpy', 'requests', 'httpx'} & set(sys.modules); "
            "sys.exit(1 if bad else 0)" % str(GLUE_DIR)
        )
        proc = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.returncode, 0, proc.stderr)


class ChineseDismissMetaAndSystemdTests(unittest.TestCase):
    def test_chinese_dismiss_phrases_and_sentence_rejection(self):
        for phrase in (
            "拜拜", "拜拜。", "拜拜！", "  再见! ", "退出.", "关闭", "关闭！", "结束。", "好了", "好了!",
            "bye", "Bye!", "bye。", "done",
        ):
            self.assertTrue(var.is_dismiss_phrase(phrase), phrase)
        for non in (
            "不要退出这个循环",
            "请帮我关闭这个窗口",
            "关闭ＡＰＩ",
            "／exit",
            "／退出",
            "退出しないで",
            "bye привет",
            "好了，帮我看一下测试",
            "会议什么时候结束",
            "下次再说拜拜",
            "don't close this PR",
            "你好",
            "",
            "  。！ ",
        ):
            self.assertFalse(var.is_dismiss_phrase(non), non)

    def test_chinese_meta_commands_and_sentence_or_slash_rejection(self):
        for phrase, expected in (
            ("新对话", "reset"),
            ("新对话。", "reset"),
            ("重新开始！", "reset"),
            ("重置", "reset"),
            ("重置对话.", "reset"),
            ("新 对话", "reset"),
            ("状态", "status"),
            ("查看状态。", "status"),
            ("当前状态！", "status"),
            ("status。", "status"),
            ("停止", "cancel"),
            ("停止！", "cancel"),
            ("取消", "cancel"),
            ("取消.", "cancel"),
        ):
            self.assertEqual(vrh.classify_meta_command(phrase), expected, phrase)
        for non in (
            "/reset", "/status", "/状态", "/停止", "  /取消", "／status", "／reset",
            "停止しないで",
            "状态ＡＰＩ",
            "取消하세요",
            "请帮我查看一下当前状态",
            "不要停止这个服务",
            "帮我取消刚才的修改",
            "我想开启一个新对话来调试",
            "帮我重置一下数据库",
            "请帮我 check 一下 git status",
            "拜拜",
            "退出",
        ):
            self.assertIsNone(vrh.classify_meta_command(non), non)

    def test_voice_agent_end_to_end_with_http_transcriber_and_chinese_phrases(self):
        utterances = iter(["请帮我 check 一下 git status", "当前状态", "停止！", "新对话。", "拜拜！"])
        srv = MockSTTServer(lambda _r: (200, {"text": next(utterances)}, {}))
        try:
            client = StreamVoiceClient()
            seen_prompts: list[str] = []
            tx = sb.HttpTranscriber(srv.url)
            agent = va.VoiceAgent(
                client, lambda _s: _make_pcm(), tx,
                lambda p, _c: (seen_prompts.append(p), "一切正常")[1],
                enable_voice_dismiss=True, enable_meta_commands=True,
            )
            agent.start_turn(event(1, "wake", "w1", rc=1))
            agent.wait(4.0)
            self.assertEqual(seen_prompts, ["请帮我 check 一下 git status"])
            self.assertEqual(agent.last_reply, "一切正常")

            agent.start_turn(event(2, "next_round", "w2", rc=1))
            agent.wait(4.0)
            self.assertTrue(agent.last_reply.startswith("Status: idle"))

            agent.start_turn(event(3, "next_round", "w3", rc=1))
            agent.wait(4.0)
            self.assertEqual(agent.last_reply, "Cancelled.")

            agent.start_turn(event(4, "next_round", "w4", rc=1))
            agent.wait(4.0)
            self.assertEqual(agent.last_reply, "Started new chat.")
            self.assertEqual(len(seen_prompts), 1)

            agent.start_turn(event(5, "next_round", "w5", rc=1))
            agent.wait(4.0)
            self.assertEqual(client.exit_calls, ["w5"])
        finally:
            srv.close()

    def test_vllm_systemd_unit_portability_and_loopback_pinning(self):
        unit = (LINUX_DIR / "systemd" / "openrayneo-asr-vllm.service").read_text(encoding="utf-8")
        for tok in (
            "CUDA_DEVICE_ORDER=PCI_BUS_ID",
            "CUDA_VISIBLE_DEVICES=0",
            "vllm serve Qwen/Qwen3-ASR-0.6B --host 127.0.0.1 --port 8000 --gpu-memory-utilization 0.25 --max-model-len 4096",
            "vllm serve Qwen/Qwen3-ASR-1.7B --host 127.0.0.1 --port 8000 --gpu-memory-utilization 0.35 --max-model-len 4096",
            "WorkingDirectory=%h",
            "%h/.local/share/openrayneo/asr-venv/bin",
            "OPENRAYNEO_STT_BACKEND=http",
            "VLLM_API_KEY",
            "OPENRAYNEO_STT_API_KEY",
            "EnvironmentFile=%h/.config/openrayneo/stt.env",
        ):
            self.assertIn(tok, unit)
        self.assertNotIn("--api-key", unit)
        self.assertNotIn("0.0.0.0", unit)
        self.assertLessEqual(set(re.findall(r"/home/[^:\s/]+", unit)), {"/home/linuxbrew"})


if __name__ == "__main__":
    unittest.main()
