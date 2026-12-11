# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Subprocess responder, NDJSON streaming, prompt formatting, and dismiss helpers for rayneo_voice_agent."""

from __future__ import annotations

import json
import math
import os
import re
import select
import shlex
import signal
import subprocess
import threading
import time
import unicodedata
from typing import Callable, Sequence

from dictate_backends import stop_process

DEFAULT_AGENT_TIMEOUT_S = 45.0
MAX_REPLY_CHARS = 2000
AGENT_POLL_S = 0.08

DEFAULT_HUD_SYSTEM_PROMPT = (
    "Reply concisely in 1-3 short plain-text sentences suitable for smart glasses HUD "
    "(no markdown tables, headings, or code fences)."
)

VOICE_TURN_HINT = (
    "[Voice turn: reply concisely in 1-3 short plain-text sentences for smart glasses HUD "
    "(no markdown tables, headings, or code fences) for this reply only; "
    "full markdown is welcome on later typed turns.]"
)

THINKING_TEXT = "Thinking...\n"

DISMISS_PHRASES: frozenset[str] = frozenset({
    "bye",
    "by",
    "buy",
    "bye bye",
    "byebye",
    "bye now",
    "goodbye",
    "good bye",
    "ok bye",
    "okay bye",
    "alright bye",
    "all right bye",
    "thanks bye",
    "thank you bye",
    "see ya",
    "see you",
    "close",
    "dismiss",
    "exit",
    "cancel",
    "never mind",
    "nevermind",
    "stop",
    "quit",
    "done",
    "all done",
    "im done",
    "thats all",
    "that is all",
    "拜拜",
    "拜拜啦",
    "好的拜拜",
    "好了拜拜",
    "再见",
    "退出",
    "关闭",
    "结束",
    "好了",
    "先这样",
    "没事了",
})

END_CONVERSATION_PHRASES: frozenset[str] = frozenset({
    "end conversation",
    "end the conversation",
    "end chat",
    "end the chat",
    "end session",
    "finish conversation",
    "close conversation",
    "close chat",
    "exit chat",
    "stop and exit",
    "stop and close",
    "close and reset",
    "结束对话",
    "结束会话",
    "关闭对话",
    "停止并退出",
    "退出对话",
})

FILLER_PHRASES: frozenset[str] = frozenset({
    "um", "umm", "uh", "uhh", "hmm", "hm", "hmmm", "er", "erm", "ah", "ahh", "eh", "mm", "mhm",
    "嗯", "嗯嗯", "呃", "额", "啊", "唔", "噢", "哦",
})

AGENT_PRESETS: dict[str, tuple[str, ...]] = {
    "claude": ("claude", "-p"),
    "codex": ("codex", "exec", "-s", "read-only"),
    "agy": (
        "agy", "-p", "{prompt}",
        "--model", "gemini-4-hydrogen-low",
        "--output-format", "stream-json",
        "--disable-slash-commands",
    ),
}


class TurnCancelledError(RuntimeError):
    """Raised when the active voice round is cancelled by a new wake or exit."""


class AgentTimeoutError(RuntimeError):
    """Raised when the external agent CLI exceeds its timeout budget."""


class AgentCommandError(RuntimeError):
    """Raised when the external agent CLI fails to start, exits non-zero, or returns empty."""


def _decode(data: bytes | str | None) -> str:
    if data is None:
        return ""
    return data.decode("utf-8", "replace") if isinstance(data, bytes) else str(data)


def _close_pipes(proc) -> None:
    for stream in (getattr(proc, "stdin", None), getattr(proc, "stdout", None),
                   getattr(proc, "stderr", None)):
        if stream is not None:
            try:
                stream.close()
            except OSError:
                pass


def normalize_voice_phrase(text: str) -> str:
    """NFKC-normalize and strip punctuation/symbols while preserving all scripts and digits."""
    nfkc = unicodedata.normalize("NFKC", text or "").lower()
    kept = "".join(
        " " if ch.isspace() else ch
        for ch in nfkc
        if ch.isspace() or unicodedata.category(ch)[0] not in ("P", "S", "C")
    )
    collapsed = re.sub(r"\s+", " ", kept).strip()
    return re.sub(r"(?<=[\u3400-\u4dbf\u4e00-\u9fff])\s+(?=[\u3400-\u4dbf\u4e00-\u9fff])", "", collapsed)


def is_dismiss_phrase(text: str) -> bool:
    """True when ``text`` is a standalone English or Chinese voice dismissal command."""
    if unicodedata.normalize("NFKC", text or "").lstrip().startswith("/"):
        return False
    return normalize_voice_phrase(text) in DISMISS_PHRASES


def is_end_conversation_phrase(text: str) -> bool:
    """True when ``text`` asks to stop, reset conversation state, and close the glasses UI."""
    if unicodedata.normalize("NFKC", text or "").lstrip().startswith("/"):
        return False
    return normalize_voice_phrase(text) in END_CONVERSATION_PHRASES


def is_filler_phrase(text: str) -> bool:
    """True when ``text`` is only a standalone hesitation filler (never a command or confirmation)."""
    if unicodedata.normalize("NFKC", text or "").lstrip().startswith("/"):
        return False
    return normalize_voice_phrase(text) in FILLER_PHRASES


def resolve_agent_argv(preset: str = "claude", agent_cmd: str | None = None) -> list[str]:
    """Resolve ``--agent-cmd`` (via ``shlex.split``, never shell) or a named preset."""
    if agent_cmd is not None:
        argv = shlex.split(agent_cmd)
        if not argv:
            raise ValueError("--agent-cmd must not be empty")
        if "{prompt}" in argv[0]:
            raise ValueError("executable argv[0] cannot contain {prompt}")
        return argv
    if preset not in AGENT_PRESETS:
        raise ValueError(f"unknown preset {preset!r}; expected one of {', '.join(AGENT_PRESETS)}")
    return list(AGENT_PRESETS[preset])


def clip_reply(text: str, max_chars: int = MAX_REPLY_CHARS) -> str:
    """Trim whitespace and clip huge answers cleanly to ``<= max_chars``."""
    cleaned = text.strip()
    if max_chars <= 0:
        return ""
    if len(cleaned) <= max_chars:
        return cleaned
    if max_chars <= 3:
        return cleaned[:max_chars]
    cutoff = max_chars - 3
    window_start = max(cutoff // 2, cutoff - 160)
    boundary = max(cleaned.rfind("\n", window_start, cutoff),
                   cleaned.rfind(" ", window_start, cutoff))
    head = cleaned[:boundary].rstrip() if boundary >= window_start else cleaned[:cutoff].rstrip()
    return f"{head}..."


def format_prompt(query: str, history: Sequence[tuple[str, str]],
                  system_prompt: str = "") -> str:
    """Build single-turn or rolling multi-turn prompt text for the agent CLI."""
    prefix = system_prompt.strip()
    if not history:
        return f"{prefix}\n\n{query}" if prefix else query
    lines: list[str] = []
    if prefix:
        lines.extend((prefix, ""))
    lines.append("Conversation so far:")
    for prev_q, prev_a in history:
        lines.append(f"User: {prev_q}")
        lines.append(f"Assistant: {prev_a}")
    lines.append(f"User: {query}")
    return "\n".join(lines)


def _killpg_safe(pid: int, sig: int) -> bool:
    try:
        os.killpg(pid, sig)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def _stop_process_group(proc, timeout_s: float = 0.5) -> None:
    """Terminate the child's entire process group (SIGTERM -> SIGKILL) and reap ``proc``."""
    pid = getattr(proc, "pid", None)
    if not isinstance(pid, int) or pid <= 0 or not hasattr(os, "killpg"):
        stop_process(proc, timeout_s=timeout_s)
        return
    _killpg_safe(pid, signal.SIGTERM)
    deadline = time.monotonic() + timeout_s
    try:
        proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        pass
    group_alive = True
    while True:
        if not _killpg_safe(pid, 0):
            group_alive = False
            break
        if time.monotonic() >= deadline:
            break
        time.sleep(0.02)
    if group_alive or proc.poll() is None:
        _killpg_safe(pid, signal.SIGKILL)
    if proc.poll() is None:
        try:
            proc.wait(timeout=timeout_s)
        except subprocess.TimeoutExpired:
            pass


def _uses_stream_json(argv: Sequence[str]) -> bool:
    for idx, token in enumerate(argv):
        if token == "--output-format" and idx + 1 < len(argv) and argv[idx + 1] == "stream-json":
            return True
        if token == "--output-format=stream-json":
            return True
    return False


def _parse_stream_json_line(line: str) -> tuple[str | None, str | None]:
    """Return ``(text_delta, final_response)`` from an ``agy --output-format stream-json`` line."""
    raw = line.strip()
    if not raw or not raw.startswith("{"):
        return None, None
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError:
        return None, None
    if not isinstance(obj, dict):
        return None, None
    event = obj.get("event")
    if event == "step_update":
        upd = obj.get("step_update")
        if isinstance(upd, dict) and upd.get("step_type") == "agent_response":
            delta = upd.get("text_delta")
            if isinstance(delta, str) and delta:
                return delta, None
    elif event == "result":
        res = obj.get("result")
        if isinstance(res, dict):
            resp = res.get("response")
            if isinstance(resp, str) and resp.strip():
                return None, resp
    return None, None


def _child_env() -> dict[str, str]:
    env = dict(os.environ)
    env.pop("OPENRAYNEO_STT_API_KEY", None)
    env.pop("VLLM_API_KEY", None)
    env.pop("OPENRAYNEO_UI_TOKEN", None)
    env["OPENRAYNEO_VOICE_AGENT"] = "1"
    return env


def _run_cancellable(
    argv: list[str], stdin_bytes: bytes | None, timeout_s: float,
    cancel_event: threading.Event, popen=subprocess.Popen,
) -> tuple[int, str, str]:
    try:
        proc = popen(
            argv,
            stdin=subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            shell=False, start_new_session=True, env=_child_env(),
        )
    except OSError as error:
        raise AgentCommandError(f"failed to launch {argv[0]}: {error}") from None

    deadline = time.monotonic() + timeout_s
    pending_input = stdin_bytes
    try:
        while True:
            if cancel_event.is_set():
                _stop_process_group(proc)
                raise TurnCancelledError("turn cancelled during agent inference")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _stop_process_group(proc)
                raise AgentTimeoutError(f"agent timed out after {timeout_s:g}s")
            try:
                stdout, stderr = proc.communicate(
                    input=pending_input, timeout=min(AGENT_POLL_S, remaining),
                )
                return int(proc.returncode or 0), _decode(stdout), _decode(stderr)
            except subprocess.TimeoutExpired:
                pending_input = None
    finally:
        if proc.poll() is None:
            _stop_process_group(proc)
        _close_pipes(proc)


def _run_stream_json(
    argv: list[str], stdin_bytes: bytes | None, timeout_s: float,
    cancel_event: threading.Event, on_delta: Callable[[str], None] | None,
    popen=subprocess.Popen,
) -> tuple[int, str, str]:
    """Run a streaming NDJSON agent CLI, firing ``on_delta(accumulated)`` as chunks arrive."""
    try:
        proc = popen(
            argv,
            stdin=subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            shell=False, start_new_session=True, env=_child_env(),
        )
    except OSError as error:
        raise AgentCommandError(f"failed to launch {argv[0]}: {error}") from None

    if stdin_bytes is not None and proc.stdin is not None:
        try:
            proc.stdin.write(stdin_bytes)
            proc.stdin.close()
        except OSError:
            pass

    stderr_chunks: list[bytes] = []

    def _drain_stderr() -> None:
        if proc.stderr is None:
            return
        try:
            data = proc.stderr.read()
            if data:
                stderr_chunks.append(data)
        except OSError:
            pass

    err_thread = threading.Thread(target=_drain_stderr, daemon=True)
    err_thread.start()

    deadline = time.monotonic() + timeout_s
    buf = bytearray()
    parts: list[str] = []
    final_response: str | None = None
    first_raw_line = ""
    stdout_fd = proc.stdout.fileno() if proc.stdout is not None else -1

    try:
        while True:
            if cancel_event.is_set():
                _stop_process_group(proc)
                raise TurnCancelledError("turn cancelled during agent inference")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _stop_process_group(proc)
                raise AgentTimeoutError(f"agent timed out after {timeout_s:g}s")
            if stdout_fd < 0:
                if proc.poll() is not None:
                    break
                time.sleep(min(AGENT_POLL_S, remaining))
                continue
            ready, _, _ = select.select([stdout_fd], [], [], min(AGENT_POLL_S, remaining))
            if not ready:
                if proc.poll() is not None:
                    break
                continue
            chunk = os.read(stdout_fd, 4096)
            if not chunk:
                break
            buf.extend(chunk)
            while True:
                nl = buf.find(b"\n")
                if nl < 0:
                    break
                line = bytes(buf[:nl]).decode("utf-8", "replace")
                del buf[: nl + 1]
                if not first_raw_line and line.strip():
                    first_raw_line = line.strip()
                delta, final = _parse_stream_json_line(line)
                if delta:
                    parts.append(delta)
                    if on_delta is not None and not cancel_event.is_set():
                        on_delta("".join(parts))
                if final is not None:
                    final_response = final
        if buf:
            tail = bytes(buf).decode("utf-8", "replace")
            if not first_raw_line and tail.strip():
                first_raw_line = tail.strip()
            delta, final = _parse_stream_json_line(tail)
            if delta:
                parts.append(delta)
            if final is not None:
                final_response = final
        remaining = max(0.05, deadline - time.monotonic())
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            _stop_process_group(proc)
            raise AgentTimeoutError(f"agent timed out after {timeout_s:g}s") from None
        err_thread.join(timeout=0.5)
        rc = int(proc.returncode or 0)
        text = final_response if final_response is not None else "".join(parts)
        if rc != 0 and not text:
            text = first_raw_line
        return rc, text, _decode(b"".join(stderr_chunks))
    finally:
        if proc.poll() is None:
            _stop_process_group(proc)
        _close_pipes(proc)


class AgentResponder:
    """Invoke a configured agent CLI without a shell, with timeout, cancellation, and streaming."""

    def __init__(self, argv: Sequence[str], timeout_s: float = DEFAULT_AGENT_TIMEOUT_S,
                 popen=subprocess.Popen):
        if not argv:
            raise ValueError("agent argv must not be empty")
        timeout = float(timeout_s)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout_s must be finite and positive")
        self.argv = list(argv)
        self.timeout_s = timeout
        self.popen = popen

    def build_invocation(self, prompt: str) -> tuple[list[str], bytes | None]:
        exe, args = self.argv[0], self.argv[1:]
        if any("{prompt}" in token for token in args):
            return [exe, *(token.replace("{prompt}", prompt) for token in args)], None
        return [exe, *args], prompt.encode("utf-8")

    def respond(
        self, prompt: str, cancel_event: threading.Event | None = None,
        on_delta: Callable[[str], None] | None = None,
    ) -> str:
        cancel = cancel_event if cancel_event is not None else threading.Event()
        cmd, stdin_bytes = self.build_invocation(prompt)
        if _uses_stream_json(cmd):
            rc, stdout, stderr = _run_stream_json(
                cmd, stdin_bytes, self.timeout_s, cancel, on_delta, popen=self.popen,
            )
        else:
            rc, stdout, stderr = _run_cancellable(
                cmd, stdin_bytes, self.timeout_s, cancel, popen=self.popen,
            )
        if cancel.is_set():
            raise TurnCancelledError("turn cancelled")
        if rc != 0:
            detail = next((ln.strip() for ln in (stderr or stdout).splitlines() if ln.strip()), "")
            suffix = f": {detail[:140]}" if detail else ""
            raise AgentCommandError(f"{cmd[0]} exited {rc}{suffix}")
        answer = stdout.strip()
        if not answer:
            raise AgentCommandError(f"{cmd[0]} returned an empty reply")
        return answer
