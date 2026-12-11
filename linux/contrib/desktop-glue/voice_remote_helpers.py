# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Stdlib-only backend resolution, CLI/workspace helpers, meta-commands, and append-only streaming."""

from __future__ import annotations

import argparse, inspect, math, os, shlex, subprocess, threading, time, unicodedata
from pathlib import Path
from typing import Callable, Literal, Mapping

from agy_session import AGY_MODES, DEFAULT_AGY_MODE, DEFAULT_AGY_TIMEOUT_S
from rayneo_dictate import BRIDGE_ERRORS, BridgeClient, BridgeHTTPError, CrownPoller, POLL_INTERVAL_S
from stt_backends import add_stt_flags, build_transcriber, validate_stt_args
from turn_detector import add_endpoint_flags, build_recorder_endpoint_kwargs, build_turn_detector, effective_fallback_silence_s
from voice_agent_responder import (
    AGENT_PRESETS, DEFAULT_AGENT_TIMEOUT_S, DEFAULT_HUD_SYSTEM_PROMPT,
    MAX_REPLY_CHARS, THINKING_TEXT, clip_reply, is_filler_phrase, normalize_voice_phrase, resolve_agent_argv,
)

BACKENDS: tuple[str, ...] = ("auto", "agy-stream", "oneshot")
PostOutcome = Literal["ok", "rejected", "unknown"]
META_RESET_PHRASES: frozenset[str] = frozenset({"new chat", "new conversation", "reset", "reset chat", "start over", "新对话", "重新开始", "重置", "重置对话"})
META_STATUS_PHRASES: frozenset[str] = frozenset({"status", "agent status", "session status", "状态", "查看状态", "当前状态"})
META_CANCEL_PHRASES: frozenset[str] = frozenset({"stop", "cancel", "停止", "取消"})
DEFAULT_STREAM_INTERVAL_S, DEFAULT_MAX_STATUS_LINES, _GIT_TIMEOUT_S = 0.30, 8, 0.6

__all__ = [
    "BACKENDS", "DEFAULT_MAX_STATUS_LINES", "DEFAULT_STREAM_INTERVAL_S",
    "META_CANCEL_PHRASES", "META_RESET_PHRASES", "META_STATUS_PHRASES",
    "PostOutcome", "AppendStreamSender", "VoiceBridgeClient", "build_cli_io",
    "build_voice_parser", "call_factory", "captions_active", "capture_and_transcribe",
    "capture_pcm", "classify_meta_command", "close_optional", "detect_git_repo_branch",
    "echo_native_asr", "exit_native_safe", "format_status_reply", "invoke_responder",
    "post_reply_outcome", "resolve_backend", "resolve_cwd", "run_voice_loop",
    "stop_native_safe", "transcribe_pcm", "validate_voice_args",
]


class VoiceBridgeClient(BridgeClient):
    """Loopback-only bridge client with v2 ``0x0d`` ASR echo, streaming reply, exit, and captions status."""

    def post_native_asr(self, wake_id: str, text: str, final: bool = True) -> dict:
        return self._request("POST", "/v1/assistant/native/asr", {"wakeID": wake_id, "text": text, "final": bool(final)})

    def post_native_reply(self, wake_id: str, text: str, query: str = "", final: bool = True) -> dict:
        body: dict = {"wakeID": wake_id, "text": text, "query": query}
        if not final:
            body["final"] = False
        return self._request("POST", "/v1/assistant/native/reply", body)

    def exit_native(self, wake_id: str | None = None) -> dict:
        return self._request("POST", "/v1/assistant/native/exit", {"wakeID": wake_id} if wake_id else {})

    def get_captions(self) -> dict:
        return self._request("GET", "/v1/captions")


def capture_pcm(recorder, stop_event: threading.Event) -> bytes:
    return recorder(stop_event) if callable(recorder) else recorder.record(stop_event)


def transcribe_pcm(transcriber, pcm: bytes) -> str:
    return (transcriber(pcm) if callable(transcriber) else transcriber.transcribe(pcm)) or ""


def close_optional(obj: object) -> None:
    if callable(close_fn := getattr(obj, "close", None)):
        close_fn()


def captions_active(client: object) -> bool:
    """Return True when ``GET /v1/captions`` reports an active or starting ``0x13`` session."""
    if not callable(fn := getattr(client, "get_captions", None)):
        return False
    try:
        cap = fn()
    except BRIDGE_ERRORS:
        return False
    return isinstance(cap, dict) and (
        bool(cap.get("active")) or cap.get("phase") in ("starting", "layout", "settling", "active")
    )


def stop_native_safe(client: object, wake_id: str, log_fn: Callable[[str], None]) -> None:
    try:
        client.stop_native_assistant(wake_id)
    except BRIDGE_ERRORS as error:
        log_fn(f"stop native capture failed: {error}")


def exit_native_safe(client: object, wake_id: str | None, log_fn: Callable[[str], None]) -> None:
    if not callable(exit_fn := getattr(client, "exit_native", None)):
        return
    try:
        exit_fn(wake_id)
    except BRIDGE_ERRORS as error:
        if not (isinstance(error, BridgeHTTPError) and error.status == 409):
            log_fn(f"exit native failed: {error}")


def post_reply_outcome(
    client: object, wake_id: str, text: str, query: str, cancel_event: threading.Event,
    *, final: bool = True, suppressed: threading.Event | None = None, log_fn: Callable[[str], None],
) -> PostOutcome:
    if cancel_event.is_set() or (suppressed is not None and suppressed.is_set()):
        return "rejected"
    try:
        (client.post_native_reply(wake_id, text, query) if final
         else client.post_native_reply(wake_id, text, query, final=False))
        return "ok"
    except BridgeHTTPError as error:
        log_fn(f"turn {wake_id} superseded before reply; skipping overwrite" if error.status == 409
               else f"post reply failed: {error}")
        return "rejected" if 400 <= error.status < 500 else "unknown"
    except BRIDGE_ERRORS as error:
        log_fn(f"post reply failed: {error}")
        return "unknown"


def capture_and_transcribe(
    client: object, recorder, transcriber, wake_id: str, stop_event: threading.Event,
    cancel_event: threading.Event, post_error: Callable[..., None], log_fn: Callable[[str], None],
    *, relisten_budget_s: float = 0.0, monotonic: Callable[[], float] = time.monotonic,
) -> tuple[str | None, bool]:
    deadline = (monotonic() + max(0.0, relisten_budget_s - 2.0)) if relisten_budget_s > 2.0 else 0.0
    for attempt in range(5 if deadline else 1):
        pcm = b""
        for stage, fn in (("recorder", lambda: capture_pcm(recorder, stop_event)),
                          ("transcription", lambda: transcribe_pcm(transcriber, pcm).strip())):
            try:
                val = fn()
            except Exception as error:
                log_fn(f"{stage} failed for {wake_id}: {error}")
                stop_native_safe(client, wake_id, log_fn)
                post_error(wake_id, f"{stage} failed: {error or type(error).__name__}", "", cancel_event)
                return None, True
            if cancel_event.is_set():
                return None, False
            if stage == "recorder":
                pcm = val
            else:
                if val and is_filler_phrase(val):
                    if deadline and attempt < 4 and monotonic() < deadline and not stop_event.is_set():
                        log_fn(f"ignoring filler {val!r} on {wake_id}; continuing listen")
                        break
                    log_fn(f"ignoring standalone filler {val!r} on {wake_id}")
                    return "", False
                if val or not deadline or not pcm or attempt >= 4 or monotonic() >= deadline or stop_event.is_set():
                    return val, False
                log_fn(f"ignoring non-speech audio on {wake_id}; continuing follow-up listen")
    return "", False


def build_cli_io(
    parser: argparse.ArgumentParser, args: argparse.Namespace, *,
    validate_url: Callable[[str], str], read_token: Callable[[], str],
    client_cls, transcriber_cls, recorder_cls,
    client_factory=None, transcriber_factory=None, recorder_factory=None,
    log_fn: Callable[[str], None] = lambda _m: None,
) -> tuple[object, object, object, object]:
    """Construct validated bridge client, transcriber, and wake/follow-up recorders for CLI startup."""
    try:
        validate_url(args.base_url)
        token = read_token()
        client = client_cls(args.base_url, token) if client_factory is None else call_factory(client_factory, args.base_url, token)
    except ValueError as error:
        parser.error(str(error))
    transcriber = (build_transcriber(args, parser, whisper_cls=transcriber_cls, log_fn=log_fn)
                   if transcriber_factory is None else call_factory(transcriber_factory, args))
    if not args.no_preload and callable(getattr(transcriber, "preload", None)):
        transcriber.preload()
    if recorder_factory is None:
        turn_detector = build_turn_detector(args, parser)
        ep_kw = build_recorder_endpoint_kwargs(args, turn_detector, preload=not args.no_preload, log_fn=log_fn)
        eff_silence_s = effective_fallback_silence_s(args, ep_kw["turn_detector"])
        recorder = recorder_cls(silence_s=eff_silence_s, no_speech_s=args.no_speech_s if args.no_speech_s > 0 else None,
                                max_s=float(args.native_duration), internal_native=True, **ep_kw)
        follow_up = recorder_cls(silence_s=eff_silence_s, no_speech_s=None, max_s=float(args.native_duration),
                                 internal_native=True, **ep_kw)
    else:
        rec_val = call_factory(recorder_factory, args)
        recorder, follow_up = rec_val if isinstance(rec_val, tuple) and len(rec_val) == 2 else (rec_val, rec_val)
    return client, transcriber, recorder, follow_up


def echo_native_asr(
    client: object, wake_id: str, transcript: str, cancel_event: threading.Event,
    post_error: Callable[..., None], log_fn: Callable[[str], None],
) -> bool:
    stop_native_safe(client, wake_id, log_fn)
    try:
        client.post_native_asr(wake_id, transcript, final=True)
    except BridgeHTTPError as error:
        if error.status == 409:
            log_fn(f"turn {wake_id} superseded before ASR echo")
        else:
            log_fn(f"post ASR failed: {error}")
            post_error(wake_id, f"ASR failed: {error}", "" if error.status == 413 else transcript, cancel_event)
        return False
    except BRIDGE_ERRORS as error:
        log_fn(f"post ASR failed: {error}")
        post_error(wake_id, f"ASR failed: {error}", transcript, cancel_event)
        return False
    return not cancel_event.is_set()


def run_voice_loop(
    agent, client: VoiceBridgeClient, stop_event: threading.Event | None = None,
    interval_s: float = POLL_INTERVAL_S, on_ready: Callable[[], None] | None = None,
    log_fn: Callable[[str], None] = lambda _m: None,
) -> None:
    """Poll ``GET /v1/assistant/native`` every ``interval_s`` until ``stop_event``."""
    interval = float(interval_s)
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("interval_s must be finite and positive")
    stop = stop_event if stop_event is not None else threading.Event()
    def on_wake(event: dict) -> bool:
        try:
            return agent.start_turn(event)
        except BRIDGE_ERRORS as error:
            log_fn(f"voice start failed: {error}")
            return False
    poller, ready_fired = CrownPoller(client, on_wake, on_exit=agent.on_exit), False
    while not stop.is_set():
        try:
            snapshot = poller.poll_once()
        except BRIDGE_ERRORS:
            pass
        else:
            agent.sync_snapshot(snapshot)
            if not ready_fired:
                ready_fired = True
                if on_ready is not None:
                    on_ready()
        stop.wait(interval)


_normalize_phrase = normalize_voice_phrase

def classify_meta_command(text: str) -> str | None:
    """Classify a standalone spoken voice-remote meta-command, or ``None`` (slash commands pass through)."""
    if unicodedata.normalize("NFKC", text or "").lstrip().startswith("/"):
        return None
    norm = _normalize_phrase(text)
    if norm in META_RESET_PHRASES:
        return "reset"
    if norm in META_STATUS_PHRASES:
        return "status"
    return "cancel" if norm in META_CANCEL_PHRASES else None

def resolve_backend(backend: str, preset: str, agent_cmd: str | None) -> str:
    """Resolve effective execution backend per Contract 4."""
    if backend not in BACKENDS:
        raise ValueError(f"unknown backend {backend!r}; expected one of {', '.join(BACKENDS)}")
    if backend == "oneshot":
        return "oneshot"
    if backend == "auto":
        return "agy-stream" if (preset == "agy" and agent_cmd is None) else "oneshot"
    if agent_cmd is not None:
        raise ValueError("--backend agy-stream cannot be combined with --agent-cmd")
    if preset != "agy":
        raise ValueError(f"--backend agy-stream requires --preset agy (got {preset!r})")
    return "agy-stream"

def _expand_home(raw: str, env: Mapping[str, str] | None) -> str:
    if env is not None and (raw == "~" or raw.startswith("~/")) and (home := (env.get("HOME") or "").strip()):
        return home if raw == "~" else os.path.join(home, raw[2:])
    return os.path.expanduser(raw)

def resolve_cwd(cli_cwd: str | None, env: Mapping[str, str] | None = None) -> str:
    """Resolve workspace directory with precedence: ``--cwd`` > ``OPENRAYNEO_AGY_CWD`` > ``os.getcwd()``."""
    active = os.environ if env is None else env
    if cli_cwd is not None and str(cli_cwd).strip():
        raw = str(cli_cwd).strip()
    elif env_cwd := (active.get("OPENRAYNEO_AGY_CWD") or "").strip():
        raw = env_cwd
    else:
        raw = os.getcwd()
    return os.path.abspath(_expand_home(raw, env))

def _run_git(cwd: str, *args: str) -> list[str] | None:
    try:
        proc = subprocess.run(
            ["git", "-C", cwd, *args], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, timeout=_GIT_TIMEOUT_S, shell=False, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()] if proc.returncode == 0 else None

def detect_git_repo_branch(cwd: str) -> str:
    """Return ``repo@branch`` for a git workspace (<= 1s), failing open to directory name."""
    cleaned = (cwd or "").strip() or os.getcwd()
    fallback = Path(cleaned).name or cleaned
    lines = _run_git(cleaned, "rev-parse", "--show-toplevel", "--abbrev-ref", "HEAD")
    if lines and len(lines) >= 2:
        return f"{Path(lines[0]).name or fallback}@{lines[1]}"
    if top := _run_git(cleaned, "rev-parse", "--show-toplevel"):
        repo = Path(top[0]).name or fallback
        branch = _run_git(cleaned, "symbolic-ref", "--short", "HEAD")
        return f"{repo}@{branch[0]}" if branch else repo
    return fallback

def format_status_reply(responder: object, cwd: str, mode: str) -> str:
    """Format a concise zero-LLM status reply (safe on both ``AgySession`` and ``AgentResponder``)."""
    snap_fn = getattr(responder, "snapshot", None)
    snap = snap_fn() if callable(snap_fn) else None
    state = (getattr(snap, "state", None) or "idle") if snap is not None else "idle"
    cid = ((getattr(snap, "conversation_id", None) if snap is not None else None)
           or getattr(responder, "conversation_id", None) or "")
    eff_cwd = (getattr(snap, "cwd", None) if snap is not None else None) or cwd or os.getcwd()
    eff_mode = (getattr(snap, "mode", None) if snap is not None else None) or mode or ""
    active_tool = (getattr(snap, "active_tool", "") if snap is not None else "") or ""
    subagents = (getattr(snap, "subagents", ()) if snap is not None else ()) or ()
    parts = [f"Status: {state}", detect_git_repo_branch(eff_cwd)]
    if eff_mode:
        parts.append(f"mode {eff_mode}")
    parts.append(f"session {cid}" if cid else "session none")
    if active_tool:
        parts.append(f"tool {active_tool}")
    if subagents:
        parts.append(f"subagents {', '.join(str(s) for s in subagents)}")
    return " | ".join(parts)

def _accepted_kwargs(fn, candidates: dict[str, object]) -> dict[str, object]:
    try:
        params = inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {}
    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    return {k: v for k, v in candidates.items() if v is not None and (has_varkw or k in params)}

def invoke_responder(
    responder, prompt: str, cancel_event: threading.Event,
    on_delta: Callable[[str], None] | None = None,
    on_activity: Callable[[object], None] | None = None,
    on_state: Callable[[object], None] | None = None,
) -> str:
    """Invoke a callable or object responder with only the callbacks its signature accepts."""
    cands = {"on_delta": on_delta, "on_activity": on_activity, "on_state": on_state}
    if callable(responder):
        return responder(prompt, cancel_event, **_accepted_kwargs(responder, cands)) or ""
    return responder.respond(prompt, cancel_event=cancel_event, **_accepted_kwargs(responder.respond, cands)) or ""

def call_factory(factory, *args):
    """Call an injected test/CLI factory passing as many positional arguments as it accepts."""
    try:
        params = list(inspect.signature(factory).parameters.values())
    except (TypeError, ValueError):
        return factory()
    pos = [p for p in params if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)]
    has_var = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
    return factory(*args[: (len(args) if has_var else min(len(pos), len(args)))])

class _TrackFlagAction(argparse.Action):
    """Store option value and record canonical flag name so env defaults are distinguished from CLI flags."""

    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        flags = getattr(namespace, "_explicit_agy_flags", None)
        if flags is None:
            flags = set()
            setattr(namespace, "_explicit_agy_flags", flags)
        flags.add(self.option_strings[0])


def build_voice_parser(
    env: Mapping[str, str] | None, *, default_base_url: str, default_max_history: int,
    default_history_ttl_s: float, default_no_speech_s: float, default_silence_s: float,
    poll_interval_s: float,
) -> argparse.ArgumentParser:
    """Construct the CLI argument parser for ``rayneo_voice_agent.py``."""
    active = os.environ if env is None else env
    default_mode = (active.get("OPENRAYNEO_AGY_MODE") or DEFAULT_AGY_MODE).strip() or DEFAULT_AGY_MODE
    parser = argparse.ArgumentParser(
        prog="rayneo_voice_agent.py",
        description="RayNeo iO two-way 0x0d voice agent loop (Whisper ASR -> streaming coding agent -> reply).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser._voice_env = None if env is None else dict(env)  # type: ignore[attr-defined]
    parser.add_argument("--base-url", default=active.get("OPENRAYNEO_PRIMARY_URL", default_base_url))
    parser.add_argument("--preset", choices=tuple(AGENT_PRESETS), default="agy")
    parser.add_argument("--backend", choices=BACKENDS, default="auto")
    parser.add_argument("--mode", choices=AGY_MODES, default=default_mode, action=_TrackFlagAction)
    parser.add_argument("--agy-model", "--agent-model", dest="agy_model", action=_TrackFlagAction,
                        default=(active.get("OPENRAYNEO_AGY_MODEL") or "").strip() or None)
    parser.add_argument("--agy-cmd", action=_TrackFlagAction,
                        default=(active.get("OPENRAYNEO_AGY_CMD") or "").strip() or "agy")
    parser.add_argument("--continue", dest="continue_last", action="store_true")
    parser.add_argument("--dangerously-skip-permissions", dest="skip_permissions", action="store_true")
    parser.add_argument("--next-round-mode", choices=("follow-up", "hold", "dismiss"), default="follow-up")
    for flag, default in (
        ("--agent-cmd", None), ("--cwd", None), ("--project", None), ("--resume", None),
        ("--state-file", None), ("--system-prompt", DEFAULT_HUD_SYSTEM_PROMPT),
        ("--model", "large-v3-turbo"), ("--device", "cuda"), ("--compute-type", "float16"),
    ):
        parser.add_argument(flag, default=default)
    for flag, typ, default in (
        ("--timeout-s", float, None), ("--max-reply-chars", int, MAX_REPLY_CHARS),
        ("--max-history", int, default_max_history), ("--history-ttl-s", float, default_history_ttl_s),
        ("--silence-s", float, default_silence_s), ("--no-speech-s", float, default_no_speech_s),
        ("--native-duration", int, 60), ("--poll-interval-s", float, poll_interval_s),
    ):
        parser.add_argument(flag, type=typ, default=default)
    for flag in ("--no-thinking", "--no-stream", "--no-preload", "--no-crown-cancel"):
        parser.add_argument(flag, action="store_true")
    add_stt_flags(parser, env=env)
    add_endpoint_flags(parser, env=active, default_mode="smart")
    return parser

def validate_voice_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace, env: Mapping[str, str] | None = None,
) -> tuple[str, float, str, list[str]]:
    """Validate CLI flags before any HTTP call or subprocess spawn; returns ``(backend, timeout_s, cwd, agent_argv)``."""
    parser_env = getattr(parser, "_voice_env", None)
    active = env if env is not None else (parser_env if parser_env is not None else os.environ)
    explicit_tracked = set(getattr(args, "_explicit_agy_flags", ()))
    try:
        backend = resolve_backend(args.backend, args.preset, args.agent_cmd)
    except ValueError as error:
        parser.error(str(error))
    if backend == "oneshot":
        bad_flags = [flag for flag, explicit in (
            ("--cwd", args.cwd is not None), ("--mode", "--mode" in explicit_tracked),
            ("--project", args.project is not None), ("--agy-model", "--agy-model" in explicit_tracked),
            ("--agy-cmd", "--agy-cmd" in explicit_tracked), ("--resume", args.resume is not None),
            ("--continue", bool(args.continue_last)), ("--state-file", args.state_file is not None),
            ("--dangerously-skip-permissions", bool(getattr(args, "skip_permissions", False))),
        ) if explicit]
        if bad_flags:
            parser.error(f"{', '.join(bad_flags)} require --backend agy-stream (not supported with oneshot backend)")
        args.mode, args.agy_cmd, args.skip_permissions = DEFAULT_AGY_MODE, "agy", False
    else:
        if not getattr(args, "skip_permissions", False):
            args.skip_permissions = (active.get("OPENRAYNEO_AGY_SKIP_PERMISSIONS") or "").strip().lower() in ("1", "true", "yes")
        if env is not None:
            if "--mode" not in explicit_tracked:
                args.mode = (active.get("OPENRAYNEO_AGY_MODE") or DEFAULT_AGY_MODE).strip() or DEFAULT_AGY_MODE
            if "--agy-model" not in explicit_tracked:
                args.agy_model = (active.get("OPENRAYNEO_AGY_MODEL") or "").strip() or None
            if "--agy-cmd" not in explicit_tracked:
                args.agy_cmd = (active.get("OPENRAYNEO_AGY_CMD") or "").strip() or "agy"
    if args.mode not in AGY_MODES:
        parser.error(f"invalid --mode {args.mode!r}; expected one of {', '.join(AGY_MODES)}")
    if args.resume is not None and not args.resume.strip():
        parser.error("--resume must not be empty")
    if args.resume and args.continue_last:
        parser.error("--resume and --continue are mutually exclusive")
    env_to = (active.get("OPENRAYNEO_AGY_TIMEOUT_S") or "").strip() if backend == "agy-stream" else ""
    try:
        timeout_s = args.timeout_s if args.timeout_s is not None else (
            (float(env_to) if env_to else DEFAULT_AGY_TIMEOUT_S) if backend == "agy-stream" else DEFAULT_AGENT_TIMEOUT_S
        )
    except ValueError:
        parser.error(f"invalid OPENRAYNEO_AGY_TIMEOUT_S {env_to!r}")
    if not math.isfinite(float(timeout_s)) or (float(timeout_s) < 0 if backend == "agy-stream" else float(timeout_s) <= 0):
        parser.error("--timeout-s must be finite and >= 0 (0=unlimited)" if backend == "agy-stream" else "--timeout-s must be finite and positive")
    for name, val in (("--poll-interval-s", args.poll_interval_s), ("--silence-s", args.silence_s)):
        if not math.isfinite(float(val)) or float(val) <= 0: parser.error(f"{name} must be finite and positive")
    if args.max_reply_chars <= 0: parser.error("--max-reply-chars must be positive")
    if args.max_history < 0: parser.error("--max-history must be non-negative")
    if not (10 <= args.native_duration <= 600): parser.error("--native-duration must be between 10 and 600")
    for name, val in (("--history-ttl-s", args.history_ttl_s), ("--no-speech-s", args.no_speech_s)):
        if not math.isfinite(val) or val < 0: parser.error(f"{name} must be finite and non-negative")
    validate_stt_args(args, parser)
    build_turn_detector(args, parser)

    cwd, agent_argv = (resolve_cwd(args.cwd, active) if backend == "agy-stream" else os.path.abspath(os.getcwd())), []
    if backend == "agy-stream":
        if args.cwd is not None and not args.cwd.strip():
            parser.error("--cwd must not be empty")
        if not os.path.isdir(cwd):
            parser.error(f"--cwd directory does not exist: {cwd}")
        try:
            if not shlex.split(args.agy_cmd):
                parser.error("--agy-cmd must not be empty")
        except ValueError as error:
            parser.error(f"invalid --agy-cmd: {error}")
    else:
        try:
            agent_argv = resolve_agent_argv(args.preset, args.agent_cmd)
        except ValueError as error:
            parser.error(str(error))
    return backend, float(timeout_s), cwd, agent_argv


class AppendStreamSender:
    """Irrevocable-prefix, cap-safe, failed-post-safe append-only sender for ``0x0d type=32``."""

    def __init__(
        self, post_fn: Callable[..., PostOutcome], *, max_reply_chars: int = MAX_REPLY_CHARS,
        show_thinking: bool = False, stream_replies: bool = True,
        stream_interval_s: float = DEFAULT_STREAM_INTERVAL_S,
        max_status_lines: int = DEFAULT_MAX_STATUS_LINES,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._post_fn, self.max_reply_chars = post_fn, max_reply_chars
        self.show_thinking, self.stream_replies = bool(show_thinking), bool(stream_replies)
        self._stream_interval_s, self._max_status_lines = float(stream_interval_s), int(max_status_lines)
        self._monotonic, self._stream_cap = monotonic, max(1, max_reply_chars - 3)
        self._emitted_answer, self._latest_full, self._last_stream_at = "", "", 0.0
        self._cap_reached = self._stream_aborted = self._delivery_uncertain = self._thinking_sent = False
        self.has_emitted = False
        self._status_count, self._last_status_line = 0, ""

    def _post_non_final(self, text: str, *, is_answer: bool = False) -> bool:
        outcome = self._post_fn(text, final=False)
        if outcome == "ok":
            self.has_emitted = True
            return True
        self._stream_aborted = True
        if is_answer and outcome != "rejected":
            self._delivery_uncertain = True
        return False

    def send_thinking(self) -> None:
        if not self.show_thinking or self._thinking_sent or self._stream_aborted:
            return
        self._thinking_sent = True
        self._post_non_final(THINKING_TEXT, is_answer=False)

    def on_delta(self, accumulated: str) -> None:
        if not self.stream_replies or self._stream_aborted or self._cap_reached:
            return
        self._latest_full = accumulated.lstrip().rstrip()
        capped = self._latest_full[: self._stream_cap]
        if len(capped) - len(self._emitted_answer) <= 1 or not capped.startswith(self._emitted_answer):
            return
        now = self._monotonic()
        if self._last_stream_at and (now - self._last_stream_at) < self._stream_interval_s:
            return
        delta = capped[len(self._emitted_answer) : len(capped) - 1]
        if delta and self._post_non_final(delta, is_answer=True):
            self._last_stream_at, self._emitted_answer, self._last_status_line = now, self._emitted_answer + delta, ""

    def send_status(self, hud_line: str) -> None:
        if not self.stream_replies or self._stream_aborted or self._cap_reached:
            return
        cleaned = (hud_line or "").strip()
        if not cleaned or self._status_count >= self._max_status_lines:
            return
        line = f"{cleaned}\n"
        if len(self._latest_full) > self._stream_cap:
            capped = self._latest_full[: self._stream_cap]
            pending = capped[len(self._emitted_answer) :] if capped.startswith(self._emitted_answer) else ""
            if pending:
                if not self._post_non_final(pending, is_answer=True):
                    return
                self._emitted_answer += pending
            self._cap_reached = True
            return
        pending = self._latest_full[len(self._emitted_answer) :] if self._latest_full.startswith(self._emitted_answer) else ""
        if line == self._last_status_line and not pending:
            return
        if pending:
            if not self._post_non_final(pending, is_answer=True):
                return
            self._emitted_answer += pending
        if self._emitted_answer and not self._emitted_answer.endswith("\n"):
            if not self._post_non_final("\n" + line, is_answer=False):
                return
            if len(self._emitted_answer) < self._stream_cap:
                self._emitted_answer += "\n"
            else:
                self._cap_reached = True
        elif not self._post_non_final(line, is_answer=False):
            return
        self._status_count += 1
        self._last_status_line = line

    def send_final(self, raw_answer: str) -> tuple[str, bool]:
        cleaned = (raw_answer or "").strip()
        if not cleaned or self.max_reply_chars <= 0:
            return "", False
        if len(cleaned) <= self.max_reply_chars:
            answer = cleaned
        elif not self._emitted_answer:
            answer = clip_reply(cleaned, self.max_reply_chars)
        elif self.max_reply_chars <= 3:
            answer = cleaned[: self.max_reply_chars]
        else:
            answer, emitted_base = clip_reply(cleaned, self.max_reply_chars), self._emitted_answer.rstrip("\n")
            if not answer.startswith(emitted_base):
                cand_head = cleaned[: self.max_reply_chars - 3].rstrip()
                answer = f"{cand_head if cand_head.startswith(emitted_base) else emitted_base}..."
        if self._delivery_uncertain:
            return answer, False
        if self._emitted_answer:
            if answer.startswith(self._emitted_answer):
                final_chunk = answer[len(self._emitted_answer) :] or " "
            else:
                prefix = next((i for i, (a, e) in enumerate(zip(answer, self._emitted_answer)) if a != e),
                              min(len(answer), len(self._emitted_answer)))
                final_chunk = answer[prefix:] or " "
        else:
            final_chunk = answer
        return answer, (self._post_fn(final_chunk, final=True) == "ok")
