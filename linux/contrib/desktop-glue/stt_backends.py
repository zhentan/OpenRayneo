# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Stdlib-only OpenAI-compatible loopback HTTP STT backend and shared CLI helpers.

Supports local GPU speech-to-text servers such as ``vllm serve Qwen/Qwen3-ASR-0.6B``
exposing ``POST /v1/audio/transcriptions`` alongside the existing in-process
``faster-whisper`` backend. Loopback-only, ignores proxy environment variables,
refuses HTTP redirects, and never logs or leaks optional API keys.
"""

from __future__ import annotations

import argparse
import datetime
import http.client
import io
import json
import math
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import wave
from pathlib import Path
from typing import Callable, Mapping

STT_BACKENDS: tuple[str, ...] = ("faster-whisper", "http")
DEFAULT_STT_URL = "http://127.0.0.1:8000/v1/audio/transcriptions"
DEFAULT_STT_MODEL = "Qwen/Qwen3-ASR-0.6B"
DEFAULT_STT_TIMEOUT_S = 30.0
DEFAULT_SAMPLE_RATE = 16000
MIN_PCM_BYTES = 3200  # 100 ms of 16 kHz mono s16le PCM
HEALTH_PROBE_TIMEOUT_S = 3.0
LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "localhost", "::1"})

__all__ = [
    "DEFAULT_SAMPLE_RATE",
    "DEFAULT_STT_MODEL",
    "DEFAULT_STT_TIMEOUT_S",
    "DEFAULT_STT_URL",
    "HEALTH_PROBE_TIMEOUT_S",
    "LOOPBACK_HOSTS",
    "MIN_PCM_BYTES",
    "STT_BACKENDS",
    "HttpTranscriber",
    "SavingTranscriber",
    "add_stt_flags",
    "build_stt_opener",
    "build_transcriber",
    "pcm_to_wav_bytes",
    "validate_stt_args",
    "validate_stt_url",
]


def _default_log(message: str) -> None:
    print(f"[stt_backends] {message}", file=sys.stderr, flush=True)


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse 3xx responses so audio and optional API keys never leave loopback."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # urllib then raises HTTPError(code)


def build_stt_opener() -> urllib.request.OpenerDirector:
    """Opener that ignores ``*_proxy`` environment variables and refuses redirects."""
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())


_OPENER = build_stt_opener()


def validate_stt_url(url: str) -> str:
    """Validate ``url`` is ``http://`` on loopback with no credentials, query, or fragment."""
    if not isinstance(url, str) or not url:
        raise ValueError("STT URL must be a non-empty http:// loopback URL")
    if "\\" in url or any(ord(ch) <= 0x20 or ord(ch) >= 0x7F for ch in url):
        raise ValueError("STT URL contains invalid characters")
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
        or "?" in url
        or "#" in url
    ):
        raise ValueError("STT URL must not contain credentials, query, or fragment")
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "http" or host not in LOOPBACK_HOSTS:
        raise ValueError(
            f"STT URL must use http:// on a loopback host (got scheme={parsed.scheme!r}, host={host!r})"
        )
    try:
        port = parsed.port  # raises ValueError on malformed or out-of-range port
    except ValueError:
        raise ValueError("STT URL port must be in 1..65535") from None
    if port == 0:
        raise ValueError("STT URL port must be in 1..65535")
    return url


def _derive_health_url(url: str) -> str:
    parsed = urllib.parse.urlsplit(url)
    stripped_path = (parsed.path or "").rstrip("/")
    suffix = "/v1/audio/transcriptions"
    if stripped_path.endswith(suffix):
        models_path = f"{stripped_path[: -len(suffix)]}/v1/models"
    else:
        models_path = "/v1/models"
    return f"{parsed.scheme}://{parsed.netloc}{models_path}"


def pcm_to_wav_bytes(pcm: bytes, sample_rate: int = DEFAULT_SAMPLE_RATE) -> bytes:
    """Wrap raw mono s16le PCM bytes into an in-memory RIFF/WAVE payload."""
    rate = int(sample_rate)
    if rate <= 0:
        raise ValueError(f"sample_rate must be positive, got {sample_rate!r}")
    even = len(pcm) - (len(pcm) % 2)
    aligned = bytes(pcm[:even])
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wav_file:
        wav_file.setnchannels(1)
        wav_file.setsampwidth(2)
        wav_file.setframerate(rate)
        wav_file.writeframes(aligned)
    return buf.getvalue()


def _encode_multipart(
    wav_bytes: bytes,
    model: str,
    language: str | None = None,
    *,
    filename: str = "audio.wav",
) -> tuple[bytes, str]:
    boundary = f"----OpenRayneoSTT{uuid.uuid4().hex}"
    while boundary.encode("ascii") in wav_bytes:
        boundary = f"----OpenRayneoSTT{uuid.uuid4().hex}"
    sep = f"--{boundary}\r\n".encode("ascii")
    parts: list[bytes] = [
        sep,
        (
            f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
            f"Content-Type: audio/wav\r\n\r\n"
        ).encode("ascii"),
        wav_bytes,
        b"\r\n",
        sep,
        b'Content-Disposition: form-data; name="model"\r\n\r\n',
        model.encode("utf-8"),
        b"\r\n",
    ]
    if language:
        parts.extend((
            sep,
            b'Content-Disposition: form-data; name="language"\r\n\r\n',
            language.encode("utf-8"),
            b"\r\n",
        ))
    parts.append(f"--{boundary}--\r\n".encode("ascii"))
    return b"".join(parts), f"multipart/form-data; boundary={boundary}"


def _redact(text: str, secret: str) -> str:
    return text.replace(secret, "[REDACTED]") if secret else text


class HttpTranscriber:
    """Loopback OpenAI-compatible HTTP ``/v1/audio/transcriptions`` client."""

    def __init__(
        self,
        url: str = DEFAULT_STT_URL,
        model: str = DEFAULT_STT_MODEL,
        language: str | None = None,
        timeout_s: float = DEFAULT_STT_TIMEOUT_S,
        api_key: str | None = None,
        log_fn: Callable[[str], None] | None = None,
        opener: urllib.request.OpenerDirector | None = None,
    ) -> None:
        self.url = validate_stt_url(url)
        cleaned_model = (model or "").strip()
        if not cleaned_model:
            raise ValueError("STT model must not be empty")
        self.model = cleaned_model
        cleaned_lang = (language or "").strip()
        self.language: str | None = cleaned_lang or None
        timeout = float(timeout_s)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError(f"STT timeout_s must be finite and positive, got {timeout_s!r}")
        self.timeout_s = timeout
        raw_key = (api_key or "").strip()
        if any(ord(ch) <= 0x20 or ord(ch) >= 0x7F for ch in raw_key):
            raise ValueError("STT API key must contain only visible ASCII characters")
        self._api_key = raw_key
        self._log = log_fn if log_fn is not None else _default_log
        self._opener = opener if opener is not None else _OPENER
        self.health_url = _derive_health_url(self.url)

    def __repr__(self) -> str:
        return (
            f"HttpTranscriber(url={self.url!r}, model={self.model!r}, "
            f"language={self.language!r}, timeout_s={self.timeout_s!r})"
        )

    def _auth_headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        return headers

    def preload(self) -> None:
        """Probe ``GET /v1/models`` with a short timeout; warn and continue if warming up."""
        request = urllib.request.Request(self.health_url, method="GET", headers=self._auth_headers())
        probe_timeout = min(HEALTH_PROBE_TIMEOUT_S, self.timeout_s)
        try:
            with self._opener.open(request, timeout=probe_timeout) as response:
                response.read(65536)
        except urllib.error.HTTPError as err:
            try:
                with err:
                    pass
            except (OSError, http.client.HTTPException):
                pass
            self._log(
                f"STT health probe {self.health_url} returned HTTP {err.code}; "
                "continuing startup (server may still be warming up)"
            )
        except (urllib.error.URLError, OSError, http.client.HTTPException) as err:
            detail = _redact(str(getattr(err, "reason", None) or err), self._api_key)
            self._log(
                f"STT server not ready at {self.health_url} ({detail}); "
                "continuing startup (server may still be warming up)"
            )

    def transcribe(self, pcm: bytes, rate: int = DEFAULT_SAMPLE_RATE) -> str:
        """Transcribe raw mono s16le PCM via ``POST /v1/audio/transcriptions``."""
        sample_rate = int(rate)
        if sample_rate <= 0:
            raise ValueError(f"sample_rate must be positive, got {rate!r}")
        even = len(pcm) - (len(pcm) % 2)
        min_bytes = MIN_PCM_BYTES if sample_rate == DEFAULT_SAMPLE_RATE else max(2, sample_rate * 2 // 10)
        if even < min_bytes:
            return ""
        wav_bytes = pcm_to_wav_bytes(pcm[:even], sample_rate=sample_rate)
        body, content_type = _encode_multipart(wav_bytes, self.model, self.language)
        headers = self._auth_headers()
        headers["Content-Type"] = content_type
        request = urllib.request.Request(self.url, data=body, method="POST", headers=headers)
        try:
            with self._opener.open(request, timeout=self.timeout_s) as response:
                raw = response.read()
        except urllib.error.HTTPError as err:
            try:
                with err:
                    raw_err = err.read(8192)
            except (OSError, http.client.HTTPException):
                raw_err = b""
            snippet = _redact(raw_err.decode("utf-8", "replace").strip(), self._api_key)[:200]
            if 300 <= err.code < 400:
                msg = f"STT server HTTP {err.code} (redirects refused)"
            else:
                msg = f"STT server HTTP {err.code}" + (f": {snippet}" if snippet else "")
            raise RuntimeError(msg) from None
        except (urllib.error.URLError, OSError, http.client.HTTPException) as err:
            detail = _redact(str(getattr(err, "reason", None) or err), self._api_key)
            raise RuntimeError(f"STT request failed: {detail}") from None
        try:
            text_raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise RuntimeError("STT server returned non-UTF-8 response") from None
        try:
            payload = json.loads(text_raw)
        except ValueError:
            raise RuntimeError("STT server returned malformed JSON") from None
        if not isinstance(payload, dict) or not isinstance(payload.get("text"), str):
            raise RuntimeError("STT server response missing string 'text' field")
        return payload["text"].strip()


class _TrackWhisperLanguageAction(argparse.Action):
    """Store ``--whisper-language`` and record that it was explicitly passed on argv."""

    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        setattr(namespace, "_whisper_language_explicit", True)


class _TrackTimeoutAction(argparse.Action):
    """Store ``--stt-timeout-s`` and record explicit CLI use (clearing any stale env error)."""

    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        setattr(namespace, "_stt_timeout_explicit", True)
        setattr(namespace, "_stt_timeout_bad_env", None)


def _parse_env_timeout(raw: str) -> tuple[float, str | None]:
    if not raw:
        return DEFAULT_STT_TIMEOUT_S, None
    try:
        val = float(raw)
    except ValueError:
        return DEFAULT_STT_TIMEOUT_S, raw
    return (val, None) if (math.isfinite(val) and val > 0) else (val, raw)


class SavingTranscriber:
    """Opt-in wrapper saving each transcribed utterance as a ``0600`` WAV + ``manifest.jsonl``."""

    def __init__(
        self,
        inner: object,
        save_dir: str | os.PathLike[str],
        *,
        backend: str = "",
        model: str = "",
        log_fn: Callable[[str], None] | None = None,
    ) -> None:
        self.inner = inner
        self.save_dir = Path(save_dir).expanduser()
        self.backend = backend
        self.model = model
        self._log = log_fn or _default_log
        self._lock = threading.Lock()
        self._seq = 0

    def preload(self):
        if callable(fn := getattr(self.inner, "preload", None)):
            return fn()
        return None

    def close(self) -> None:
        if callable(fn := getattr(self.inner, "close", None)):
            fn()

    def transcribe(self, pcm: bytes, rate: int = DEFAULT_SAMPLE_RATE) -> str:
        t0 = time.monotonic()
        text = (self.inner(pcm) if callable(self.inner) else self.inner.transcribe(pcm, rate=rate)) or ""
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        even = len(pcm) - (len(pcm) % 2)
        if even >= MIN_PCM_BYTES:
            self._record(pcm[:even], rate, text, elapsed_ms)
        return text

    def _record(self, pcm: bytes, rate: int, transcript: str, elapsed_ms: float) -> None:
        try:
            with self._lock:
                self.save_dir.mkdir(parents=True, exist_ok=True)
                try:
                    os.chmod(self.save_dir, 0o700)
                except OSError:
                    pass
                self._seq += 1
                now = datetime.datetime.now(datetime.timezone.utc)
                stem = f"{now.strftime('%Y%m%d_%H%M%S')}_{now.microsecond // 1000:03d}_{self._seq:03d}"
                wav_name = f"{stem}.wav"
                wav_path = self.save_dir / wav_name
                fd = os.open(wav_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "wb") as fh:
                    fh.write(pcm_to_wav_bytes(pcm, sample_rate=rate))
                entry = {
                    "id": stem,
                    "wav": wav_name,
                    "created_at": now.isoformat(),
                    "duration_s": round(len(pcm) / 2 / rate, 3),
                    "sample_rate": rate,
                    "stt_backend": self.backend,
                    "stt_model": self.model,
                    "elapsed_ms": round(elapsed_ms, 1),
                    "transcript": transcript,
                    "reference": "",
                }
                manifest = self.save_dir / "manifest.jsonl"
                mfd = os.open(manifest, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
                with os.fdopen(mfd, "ab") as mfh:
                    mfh.write((json.dumps(entry, ensure_ascii=False) + "\n").encode("utf-8"))
        except OSError as error:
            self._log(f"save-audio failed ({error})")


def add_stt_flags(
    parser: argparse.ArgumentParser,
    *,
    env: Mapping[str, str] | None = None,
) -> None:
    """Attach shared STT backend flags (and tracked ``--whisper-language``) to a CLI parser."""
    active = os.environ if env is None else env
    parser._stt_env = None if env is None else dict(env)  # type: ignore[attr-defined]
    backend_default = (active.get("OPENRAYNEO_STT_BACKEND") or "").strip().lower() or "faster-whisper"
    url_default = (active.get("OPENRAYNEO_STT_URL") or "").strip() or DEFAULT_STT_URL
    model_default = (active.get("OPENRAYNEO_STT_MODEL") or "").strip() or DEFAULT_STT_MODEL
    raw_timeout = (active.get("OPENRAYNEO_STT_TIMEOUT_S") or "").strip()
    timeout_default, bad_env_timeout = _parse_env_timeout(raw_timeout)

    parser.add_argument(
        "--stt-backend", choices=STT_BACKENDS, default=backend_default,
        help="STT backend: faster-whisper (local CUDA) or http (loopback OpenAI-compatible, env: OPENRAYNEO_STT_BACKEND)",
    )
    parser.add_argument(
        "--stt-url", default=url_default,
        help=f"loopback HTTP transcription URL for --stt-backend http (env: OPENRAYNEO_STT_URL, default {DEFAULT_STT_URL})",
    )
    parser.add_argument(
        "--stt-model", default=model_default,
        help=f"model name for --stt-backend http (env: OPENRAYNEO_STT_MODEL, default {DEFAULT_STT_MODEL})",
    )
    parser.add_argument(
        "--stt-timeout-s", type=float, default=timeout_default, action=_TrackTimeoutAction,
        help=f"HTTP STT request timeout in seconds (default {DEFAULT_STT_TIMEOUT_S:g})",
    )
    save_dir_default = (active.get("OPENRAYNEO_SAVE_AUDIO_DIR") or "").strip() or None
    parser.add_argument(
        "--save-audio-dir", default=save_dir_default,
        help="optional dir to save per-turn 16 kHz WAVs + manifest.jsonl for offline ASR eval (env: OPENRAYNEO_SAVE_AUDIO_DIR)",
    )
    parser.set_defaults(_stt_timeout_explicit=False, _stt_timeout_bad_env=bad_env_timeout)
    if "--whisper-language" not in parser._option_string_actions:
        parser.add_argument(
            "--whisper-language",
            default="en",
            action=_TrackWhisperLanguageAction,
            help="STT language code; '' for auto-detect (http backend defaults to auto-detect unless set)",
        )
        parser.set_defaults(_whisper_language_explicit=False)


def _fail_validation(parser: argparse.ArgumentParser | None, message: str) -> None:
    if parser is not None:
        parser.error(message)
    raise ValueError(message)


def validate_stt_args(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser | None = None,
) -> tuple[str, str, str, float]:
    """Validate STT CLI arguments before any bridge HTTP request or subprocess spawn."""
    backend = (getattr(args, "stt_backend", "faster-whisper") or "").strip().lower()
    if backend not in STT_BACKENDS:
        _fail_validation(
            parser,
            f"invalid --stt-backend {backend!r}; expected one of {', '.join(STT_BACKENDS)}",
        )
    explicit_timeout = getattr(args, "_stt_timeout_explicit", True)
    bad_env_timeout = getattr(args, "_stt_timeout_bad_env", None)
    if backend == "http" or explicit_timeout:
        if bad_env_timeout is not None and not explicit_timeout:
            _fail_validation(parser, "--stt-timeout-s must be finite and positive")
        raw_timeout = getattr(args, "stt_timeout_s", DEFAULT_STT_TIMEOUT_S)
        try:
            timeout_s = float(raw_timeout)
        except (TypeError, ValueError):
            _fail_validation(parser, "--stt-timeout-s must be finite and positive")
            timeout_s = DEFAULT_STT_TIMEOUT_S  # unreachable when parser is set
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            _fail_validation(parser, "--stt-timeout-s must be finite and positive")
    else:
        timeout_s = DEFAULT_STT_TIMEOUT_S

    url = getattr(args, "stt_url", DEFAULT_STT_URL)
    model = (getattr(args, "stt_model", DEFAULT_STT_MODEL) or "").strip()
    if backend == "http":
        try:
            url = validate_stt_url(url)
        except ValueError as error:
            _fail_validation(parser, str(error))
        if not model:
            _fail_validation(parser, "--stt-model must not be empty when --stt-backend is http")
    return backend, url, model, timeout_s


def build_transcriber(
    args: argparse.Namespace,
    parser: argparse.ArgumentParser | None = None,
    *,
    whisper_cls,
    env: Mapping[str, str] | None = None,
    log_fn: Callable[[str], None] | None = None,
):
    """Construct ``HttpTranscriber`` or ``whisper_cls`` from validated CLI args.

    When ``--stt-backend http`` is selected and ``--whisper-language`` was not
    explicitly passed on the CLI, ``language`` defaults to ``None`` so
    multilingual servers (e.g. Qwen3-ASR) auto-detect EN + ZH + code-switching.
    """
    backend, url, model, timeout_s = validate_stt_args(args, parser)
    if backend == "http":
        parser_env = getattr(parser, "_stt_env", None) if parser is not None else None
        active = env if env is not None else (parser_env if parser_env is not None else os.environ)
        api_key = (active.get("OPENRAYNEO_STT_API_KEY") or "").strip() or None
        raw_lang = getattr(args, "whisper_language", None)
        if hasattr(args, "_whisper_language_explicit"):
            language = ((raw_lang or "").strip() or None) if args._whisper_language_explicit else None
        else:
            language = (raw_lang or "").strip() or None
        try:
            transcriber = HttpTranscriber(
                url=url,
                model=model,
                language=language,
                timeout_s=timeout_s,
                api_key=api_key,
                log_fn=log_fn,
            )
        except ValueError as error:
            _fail_validation(parser, str(error))
            raise AssertionError("unreachable")
        model_label = model
    else:
        whisper_lang = (getattr(args, "whisper_language", "en") or "").strip() or None
        transcriber = whisper_cls(args.model, args.device, args.compute_type, whisper_lang)
        model_label = getattr(args, "model", "")
    save_dir = (getattr(args, "save_audio_dir", None) or "").strip()
    if save_dir:
        return SavingTranscriber(transcriber, save_dir, backend=backend, model=model_label, log_fn=log_fn)
    return transcriber
