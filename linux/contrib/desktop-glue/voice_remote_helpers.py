# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Stdlib-only backend resolution, CLI/workspace helpers, meta-commands, and append-only streaming."""

from __future__ import annotations

import argparse, inspect, math, os, re, shlex, subprocess, threading, time
from pathlib import Path
from typing import Callable, Literal, Mapping

from agy_session import AGY_MODES, DEFAULT_AGY_MODE, DEFAULT_AGY_TIMEOUT_S
from voice_agent_responder import (
    AGENT_PRESETS, DEFAULT_AGENT_TIMEOUT_S, DEFAULT_HUD_SYSTEM_PROMPT,
    MAX_REPLY_CHARS, THINKING_TEXT, clip_reply, resolve_agent_argv,
)

BACKENDS: tuple[str, ...] = ("auto", "agy-stream", "oneshot")
PostOutcome = Literal["ok", "rejected", "unknown"]
META_RESET_PHRASES: frozenset[str] = frozenset({"new chat", "new conversation", "reset", "reset chat", "start over"})
META_STATUS_PHRASES: frozenset[str] = frozenset({"status", "agent status", "session status"})
META_CANCEL_PHRASES: frozenset[str] = frozenset({"stop", "cancel"})
DEFAULT_STREAM_INTERVAL_S, DEFAULT_MAX_STATUS_LINES, _GIT_TIMEOUT_S = 0.30, 8, 0.6

__all__ = [
    "BACKENDS", "DEFAULT_MAX_STATUS_LINES", "DEFAULT_STREAM_INTERVAL_S",
    "META_CANCEL_PHRASES", "META_RESET_PHRASES", "META_STATUS_PHRASES",
    "PostOutcome", "AppendStreamSender", "build_voice_parser", "call_factory",
    "classify_meta_command", "detect_git_repo_branch", "format_status_reply",
    "invoke_responder", "resolve_backend", "resolve_cwd", "validate_voice_args",
]


def _normalize_phrase(text: str) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]+", "", (text or "").lower()).strip())

def classify_meta_command(text: str) -> str | None:
    """Classify a standalone spoken voice-remote meta-command, or ``None``."""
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
    parser.add_argument("--base-url", default=active.get("OPENRAYNEO_PRIMARY_URL", default_base_url))
    parser.add_argument("--preset", choices=tuple(AGENT_PRESETS), default="agy")
    parser.add_argument("--backend", choices=BACKENDS, default="auto")
    parser.add_argument("--mode", choices=AGY_MODES, default=default_mode)
    parser.add_argument("--agy-model", "--agent-model", dest="agy_model",
                        default=(active.get("OPENRAYNEO_AGY_MODEL") or "").strip() or None)
    parser.add_argument("--continue", dest="continue_last", action="store_true")
    parser.add_argument("--next-round-mode", choices=("follow-up", "hold", "dismiss"), default="follow-up")
    for flag, default in (
        ("--agent-cmd", None), ("--cwd", None), ("--project", None), ("--resume", None),
        ("--agy-cmd", (active.get("OPENRAYNEO_AGY_CMD") or "").strip() or "agy"),
        ("--state-file", None), ("--system-prompt", DEFAULT_HUD_SYSTEM_PROMPT),
        ("--model", "large-v3-turbo"), ("--device", "cuda"),
        ("--compute-type", "float16"), ("--whisper-language", "en"),
    ):
        parser.add_argument(flag, default=default)
    for flag, typ, default in (
        ("--timeout-s", float, None), ("--max-reply-chars", int, MAX_REPLY_CHARS),
        ("--max-history", int, default_max_history), ("--history-ttl-s", float, default_history_ttl_s),
        ("--silence-s", float, default_silence_s), ("--no-speech-s", float, default_no_speech_s),
        ("--native-duration", int, 60), ("--poll-interval-s", float, poll_interval_s),
    ):
        parser.add_argument(flag, type=typ, default=default)
    for flag in ("--no-thinking", "--no-stream", "--no-preload"):
        parser.add_argument(flag, action="store_true")
    return parser

def validate_voice_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> tuple[str, float, str, list[str]]:
    """Validate CLI flags before any HTTP call or subprocess spawn; returns ``(backend, timeout_s, cwd, agent_argv)``."""
    try:
        backend = resolve_backend(args.backend, args.preset, args.agent_cmd)
    except ValueError as error:
        parser.error(str(error))
    if args.mode not in AGY_MODES:
        parser.error(f"invalid --mode {args.mode!r}; expected one of {', '.join(AGY_MODES)}")
    if args.resume is not None and not args.resume.strip():
        parser.error("--resume must not be empty")
    if args.resume and args.continue_last:
        parser.error("--resume and --continue are mutually exclusive")
    timeout_s = args.timeout_s if args.timeout_s is not None else (
        DEFAULT_AGY_TIMEOUT_S if backend == "agy-stream" else DEFAULT_AGENT_TIMEOUT_S
    )
    for name, val in (("--timeout-s", timeout_s), ("--poll-interval-s", args.poll_interval_s), ("--silence-s", args.silence_s)):
        if not math.isfinite(float(val)) or float(val) <= 0:
            parser.error(f"{name} must be finite and positive")
    if args.max_reply_chars <= 0:
        parser.error("--max-reply-chars must be positive")
    if args.max_history < 0:
        parser.error("--max-history must be non-negative")
    if not (10 <= args.native_duration <= 600):
        parser.error("--native-duration must be between 10 and 600")
    for name, val in (("--history-ttl-s", args.history_ttl_s), ("--no-speech-s", args.no_speech_s)):
        if not math.isfinite(val) or val < 0:
            parser.error(f"{name} must be finite and non-negative")

    cwd, agent_argv = resolve_cwd(args.cwd), []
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
        self._status_count, self._last_status_line = 0, ""

    def _post_non_final(self, text: str) -> bool:
        outcome = self._post_fn(text, final=False)
        if outcome == "ok":
            return True
        self._stream_aborted = True
        if outcome != "rejected":
            self._delivery_uncertain = True
        return False

    def send_thinking(self) -> None:
        if not self.show_thinking or self._thinking_sent or self._stream_aborted:
            return
        self._thinking_sent = True
        self._post_non_final(THINKING_TEXT)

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
        if delta and self._post_non_final(delta):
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
                if not self._post_non_final(pending):
                    return
                self._emitted_answer += pending
            self._cap_reached = True
            return
        pending = self._latest_full[len(self._emitted_answer) :] if self._latest_full.startswith(self._emitted_answer) else ""
        if line == self._last_status_line and not pending:
            return
        if pending:
            if not self._post_non_final(pending):
                return
            self._emitted_answer += pending
        if self._emitted_answer and not self._emitted_answer.endswith("\n"):
            if not self._post_non_final("\n" + line):
                return
            if len(self._emitted_answer) < self._stream_cap:
                self._emitted_answer += "\n"
            else:
                self._cap_reached = True
        elif not self._post_non_final(line):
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
