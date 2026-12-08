# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Persistent warm ``agy --input-format stream-json --output-format stream-json`` session."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import json, math, os, select, shlex, subprocess, sys, threading, time
from typing import Any, Callable, Sequence
from voice_agent_responder import (AGENT_POLL_S, AgentCommandError, AgentTimeoutError, TurnCancelledError,
                                   _child_env, _close_pipes, _decode, _stop_process_group)

AGY_MODES: tuple[str, ...] = ("accept-edits", "plan", "auto")
DEFAULT_AGY_MODE, DEFAULT_AGY_TIMEOUT_S = "accept-edits", 180.0
_NON_TOOL = frozenset({"agent_response", "thinking", "thought", "reasoning", "user", "system", "plan"})
_TERMINAL = frozenset({"done", "completed", "complete", "finished", "succeeded", "success", "failed", "failure", "error", "cancelled", "canceled", "denied", "skipped", "aborted"})
_STATE_ALIAS = {"completed": "done", "complete": "done", "finished": "done", "succeeded": "done", "success": "done", "failed": "error", "failure": "error", "cancelled": "canceled"}
_DETAIL_KEYS = ("command", "cmd", "CommandLine", "path", "file_path", "Path", "TargetFile", "query", "Query", "pattern", "url", "Url", "description", "summary", "title")
_SUB_KEYS = ("name", "subagent_name", "agent_name", "agent", "role", "type")
__all__ = ["AGY_MODES", "DEFAULT_AGY_MODE", "DEFAULT_AGY_TIMEOUT_S", "AgySessionInfo", "ToolActivity", "parse_stream_event", "format_tool_status", "format_handoff_banner", "AgySession"]


def _first_str(m: Any, keys: Sequence[str]) -> str:
    return next((v.strip() for k in keys if isinstance(v := m.get(k), str) and v.strip()), "") if isinstance(m, dict) else ""
def _compact(text: str, limit: int = 48) -> str:
    s = " ".join(text.split())
    return s if len(s) <= limit else s[: max(1, limit - 3)].rstrip() + "..."
def _cid(obj: dict[str, Any], payload: Any = None) -> str:
    return _first_str(payload, ("conversation_id", "conversationId")) or _first_str(obj, ("conversation_id", "conversationId"))
def _reap(proc: Any, err_t: threading.Thread | None = None) -> None:
    if proc is not None:
        _stop_process_group(proc)
        _close_pipes(proc)
    if err_t is not None:
        err_t.join(timeout=0.2)
def _emit(cb1: Callable[[Any], None] | None, cb2: Callable[[Any], None] | None, arg: Any) -> None:
    for cb in (cb1, cb2 if cb2 is not cb1 else None):
        if cb is not None:
            cb(arg)
def _drain_stderr(proc: Any, err_buf: deque[str]) -> None:
    try:
        while (s := getattr(proc, "stderr", None)) is not None and (chunk := s.readline()):
            if text := _decode(chunk).strip():
                err_buf.append(text)
    except OSError:
        pass
def _read_chunk(fd: int) -> bytes:
    try:
        return os.read(fd, 4096)
    except OSError:
        return b""

@dataclass(frozen=True)
class ToolActivity:
    step_index: int
    step_type: str
    tool_name: str
    state: str
    label: str
    hud_line: str
    is_subagent: bool = False
    subagent_name: str = ""
    @property
    def is_active(self) -> bool:
        return self.state not in _TERMINAL

@dataclass(frozen=True)
class AgySessionInfo:
    state: str = "idle"
    conversation_id: str | None = None
    cwd: str = ""
    mode: str = DEFAULT_AGY_MODE
    model: str | None = None
    project: str | None = None
    pid: int | None = None
    alive: bool = False
    num_turns: int = 0
    active_tool: str = ""
    subagents: tuple[str, ...] = ()
    needs_initial_system_prompt: bool = True
    last_error: str = ""

def parse_stream_event(line: str) -> dict[str, Any] | None:
    """Parse one NDJSON line emitted by ``agy --output-format stream-json``."""
    try:
        obj = json.loads(raw) if (raw := line.strip()).startswith("{") else None
    except json.JSONDecodeError:
        return None
    return obj if isinstance(obj, dict) and isinstance(obj.get("event"), str) else None

def format_handoff_banner(conversation_id: str) -> str:
    return f"Resume session in terminal: agy -r {cid}" if (cid := (conversation_id or "").strip()) else ""

def format_tool_status(step_update: dict[str, Any]) -> ToolActivity | None:
    """Parse a ``step_update`` into a ``ToolActivity``, or ``None`` for non-tool steps."""
    if not isinstance(step_update, dict):
        return None
    st, tn = str(step_update.get("step_type") or "").strip(), str(step_update.get("tool_name") or "").strip()
    sub = step_update.get("subagent_info")
    is_sub = (isinstance(sub, dict) and bool(sub)) or tn == "invoke_subagent" or st == "subagent"
    if not is_sub and (st in _NON_TOOL or not (tn or st)):
        return None
    args = step_update.get("tool_args") or step_update.get("arguments") or step_update.get("args") or step_update.get("input")
    if isinstance(args, str) and args.strip().startswith("{"):
        try:
            args = p if isinstance(p := json.loads(args), dict) else args
        except json.JSONDecodeError:
            pass
    raw_s = step_update["status"] if "status" in step_update else step_update.get("state")
    state = _STATE_ALIAS.get(norm := (raw_s.strip().lower().removeprefix("step_status_") if isinstance(raw_s, str) else ""), norm or "running")
    idx = raw_i if isinstance(raw_i := step_update.get("step_index"), int) and not isinstance(raw_i, bool) else -1
    if is_sub:
        name = _first_str(sub, _SUB_KEYS) or _first_str(args, _SUB_KEYS) or _first_str(step_update, ("subagent_name", "agent_name", "name")) or (tn if tn and tn != "invoke_subagent" else "")
        detail = _first_str(sub, ("task", "description", "summary", "title")) or _first_str(args, ("task", "description", "prompt", "summary")) or _first_str(step_update, ("summary", "title", "description"))
        label = f"subagent: {tag}" if (tag := _compact(name or detail, 40)) else "subagent"
        return ToolActivity(idx, st or "subagent", tn or "subagent", state, label, f"[{label}]\n", True, _compact(name or detail or "subagent", 32))
    eff = tn or st
    detail = _first_str(args, _DETAIL_KEYS) or _first_str(step_update, _DETAIL_KEYS)
    label = f"{eff}: {_compact(detail, 44)}" if detail and detail != eff else eff
    return ToolActivity(idx, st or "tool_call", eff, state, label, f"[{label}]\n")

def _assemble_result_answer(res: dict[str, Any], step_texts: list[str]) -> str:
    """Apply Contract 1's single unconditional authoritative final-step rule."""
    status, err = res.get("status"), res.get("error")
    err_s = err.strip() if isinstance(err, str) and err.strip() else ""
    if (status is not None and str(status).strip().upper() != "SUCCESS") or (status is None and err_s):
        raise AgentCommandError(err_s or f"agy status {status}")
    res_text = res["response"].strip() if isinstance(res.get("response"), str) else ""
    denied = [(it.strip() if isinstance(it, str) else _first_str(it, ("tool", "tool_name", "action", "name", "command", "reason")) or "action")
              for it in (res.get("denied_actions") if isinstance(res.get("denied_actions"), list) else [])
              if (isinstance(it, str) and it.strip()) or isinstance(it, dict)]
    if not res_text and denied:
        raise AgentCommandError(f"agy denied action(s): {', '.join(denied)} (use --mode auto or add a settings.json allow-rule)")
    norm = [s.strip() for s in step_texts if s.strip()]
    answer = "\n".join([*norm[:-1], res_text or norm[-1]]) if len(norm) > 1 else (res_text or (norm[0] if norm else ""))
    if not answer:
        raise AgentCommandError("agy returned an empty reply")
    return answer

def _canonical_delta(step_texts: list[str]) -> str:
    if not step_texts:
        return ""
    prior, active = "\n".join(s.rstrip() for s in step_texts[:-1] if s.strip()), step_texts[-1].rstrip()
    return f"{prior}\n{active}" if (prior and active) else (active or prior)


class AgySession:
    """Single warm persistent ``agy`` stream-json session honoring Contracts 1 & 2."""

    manages_history: bool = True

    def __init__(
        self, *, agy_cmd: Sequence[str] | str = ("agy",), cwd: str | os.PathLike[str] | None = None,
        mode: str = DEFAULT_AGY_MODE, project: str | None = None, model: str | None = None,
        resume_id: str | None = None, continue_last: bool = False, timeout_s: float = DEFAULT_AGY_TIMEOUT_S,
        on_state: Callable[[AgySessionInfo], None] | None = None, on_activity: Callable[[ToolActivity], None] | None = None,
        log_fn: Callable[[str], None] | None = None, popen=subprocess.Popen,
    ) -> None:
        cmd = shlex.split(agy_cmd) if isinstance(agy_cmd, str) else [str(p) for p in agy_cmd]
        clean_resume = resume_id.strip() if isinstance(resume_id, str) and resume_id.strip() else None
        timeout = float(timeout_s)
        if not cmd:
            raise ValueError("agy_cmd must not be empty")
        if mode not in AGY_MODES:
            raise ValueError(f"invalid agy mode {mode!r}; expected one of {', '.join(AGY_MODES)}")
        if clean_resume and continue_last:
            raise ValueError("resume_id and continue_last are mutually exclusive")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout_s must be finite and positive")
        self._agy_cmd, self.cwd, self.mode, self.timeout_s = tuple(cmd), (os.fspath(cwd) if cwd is not None else os.getcwd()), mode, timeout
        self._project = project.strip() if isinstance(project, str) and project.strip() else None
        self._model = model.strip() if isinstance(model, str) and model.strip() else None
        self._resume_id, self._continue_last = clean_resume, bool(continue_last)
        self._on_state, self._on_activity, self._popen = on_state, on_activity, popen
        self._log_fn = log_fn if log_fn is not None else (lambda m: print(f"[agy_session] {m}", file=sys.stderr, flush=True))
        self._turn_lock, self._proc_lock = threading.Lock(), threading.Lock()
        self._proc, self._stdout_buf, self._stderr_buf, self._stderr_thread = None, bytearray(), deque(maxlen=64), None
        self._turn_active, self._turn_cancel = False, None
        self._state, self._conversation_id, self._num_turns, self._last_error = "idle", clean_resume, 0, ""
        self._active_tools, self._active_subagents = {}, {}
        self._needs_initial_system_prompt, self._announced_cids = not (bool(clean_resume) or self._continue_last), set()

    @property
    def conversation_id(self) -> str | None:
        return self.snapshot().conversation_id
    @property
    def needs_initial_system_prompt(self) -> bool:
        return self.snapshot().needs_initial_system_prompt
    @property
    def pid(self) -> int | None:
        return self.snapshot().pid

    def _clear_proc_locked(self) -> tuple[Any, threading.Thread | None]:
        proc, err_t = self._proc, self._stderr_thread
        self._proc, self._stderr_thread, self._stdout_buf, self._stderr_buf = None, None, bytearray(), deque(maxlen=64)
        return proc, err_t
    def _finish_locked(self, *, last_error: str = "", bump_turns: bool = False) -> AgySessionInfo:
        self._num_turns += int(bump_turns)
        self._active_tools, self._active_subagents, self._state, self._last_error = {}, {}, "idle", last_error
        return self._snapshot_locked()
    def _snapshot_locked(self) -> AgySessionInfo:
        alive = self._proc is not None and self._proc.poll() is None
        return AgySessionInfo(
            self._state, self._conversation_id, self.cwd, self.mode, self._model, self._project,
            getattr(self._proc, "pid", None) if alive else None, alive, self._num_turns,
            next(reversed(self._active_tools.values()), ""), tuple(self._active_subagents.values()),
            self._needs_initial_system_prompt, self._last_error,
        )
    def snapshot(self) -> AgySessionInfo:
        with self._proc_lock:
            return self._snapshot_locked()
    def build_argv(self, *, resume_id: str | None = None, continue_last: bool = False) -> list[str]:
        argv = [*self._agy_cmd, "--input-format", "stream-json", "--output-format", "stream-json", "--mode", self.mode]
        for flag, val in (("--project", self._project), ("--model", self._model), ("--resume", resume_id)):
            if val:
                argv.extend((flag, val))
        return [*argv, "--continue"] if (not resume_id and continue_last) else argv
    def _record_cid(self, cid: str, *, always_snap: bool = False) -> AgySessionInfo | None:
        with self._proc_lock:
            banner, changed = None, False
            if always_snap:
                self._needs_initial_system_prompt = False
            if cid:
                changed = (self._conversation_id != cid) or self._needs_initial_system_prompt
                self._conversation_id, self._needs_initial_system_prompt = cid, False
                if cid not in self._announced_cids:
                    self._announced_cids.add(cid)
                    banner = format_handoff_banner(cid)
            snap = self._snapshot_locked() if (always_snap or changed) else None
        if banner:
            self._log_fn(banner)
        return snap
    def _spawn_if_needed(self) -> tuple[Any, bytearray, deque[str], threading.Thread | None]:
        with self._proc_lock:
            if self._proc is not None and self._proc.poll() is None:
                return self._proc, self._stdout_buf, self._stderr_buf, self._stderr_thread
            stale_proc, stale_err = self._clear_proc_locked()
            resume_id = self._conversation_id or self._resume_id
            continue_last = (not resume_id) and self._continue_last
        _reap(stale_proc, stale_err)
        argv = self.build_argv(resume_id=resume_id, continue_last=continue_last)
        try:
            proc = self._popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               cwd=self.cwd, shell=False, start_new_session=True, env=_child_env())
        except OSError as err:
            raise AgentCommandError(f"failed to launch {argv[0]}: {err}") from None
        buf, err_buf = bytearray(), deque(maxlen=64)
        err_t = threading.Thread(target=_drain_stderr, args=(proc, err_buf), name="agy-stderr-drain", daemon=True)
        err_t.start()
        with self._proc_lock:
            self._proc, self._stdout_buf, self._stderr_buf, self._stderr_thread = proc, buf, err_buf, err_t
        return proc, buf, err_buf, err_t
    def _reap_and_detach(self, proc: Any, err_t: threading.Thread | None, *, last_error: str = "") -> AgySessionInfo:
        _reap(proc, err_t)
        with self._proc_lock:
            if self._proc is proc:
                self._clear_proc_locked()
            return self._finish_locked(last_error=last_error)
    def start(self) -> int | None:
        with self._turn_lock:
            return getattr(self._spawn_if_needed()[0], "pid", None)
    def cancel(self) -> None:
        """Cancel any active turn (acquires ONLY ``_proc_lock``; kills process group outside lock)."""
        with self._proc_lock:
            if self._turn_cancel is not None:
                self._turn_cancel.set()
            proc, err_t, active = self._proc, self._stderr_thread, self._turn_active
            snap = self._finish_locked() if (not active and proc is not None and self._clear_proc_locked()) else None
        if proc is not None:
            _stop_process_group(proc) if active else _reap(proc, err_t)
        if snap is not None:
            _emit(self._on_state, None, snap)
    def _teardown(self, *, clear_meta: bool) -> None:
        self.cancel()
        with self._turn_lock:
            with self._proc_lock:
                proc, err_t = self._clear_proc_locked()
                if clear_meta:
                    self._conversation_id = self._resume_id = None
                    self._continue_last, self._num_turns, self._needs_initial_system_prompt = False, 0, True
                    self._announced_cids.clear()
                snap = self._finish_locked()
            _reap(proc, err_t)
        if clear_meta:
            _emit(self._on_state, None, snap)
    def reset(self) -> None:
        self._teardown(clear_meta=True)
    def close(self) -> None:
        self._teardown(clear_meta=False)
    def __enter__(self) -> AgySession:
        return self
    def __exit__(self, _t, _v, _tb) -> None:
        self.close()

    def respond(
        self, prompt: str, cancel_event: threading.Event | None = None,
        on_delta: Callable[[str], None] | None = None, on_activity: Callable[[ToolActivity], None] | None = None,
        on_state: Callable[[AgySessionInfo], None] | None = None,
    ) -> str:
        """Send one user turn on the warm persistent ``agy`` child and stream until ``result``."""
        with self._turn_lock:
            turn_cancel = threading.Event()
            is_cancelled = lambda: turn_cancel.is_set() or (cancel_event is not None and cancel_event.is_set())
            if is_cancelled():
                raise TurnCancelledError("turn cancelled before start")
            with self._proc_lock:
                self._turn_active, self._turn_cancel, self._state, self._last_error = True, turn_cancel, "thinking", ""
                self._active_tools, self._active_subagents = {}, {}
            try:
                try:
                    proc, buf, err_buf, err_t = self._spawn_if_needed()
                except AgentCommandError as err:
                    with self._proc_lock:
                        snap = self._finish_locked(last_error=str(err))
                    _emit(self._on_state, on_state, snap)
                    raise
                if is_cancelled():
                    _emit(self._on_state, on_state, self._reap_and_detach(proc, err_t))
                    raise TurnCancelledError("turn cancelled during spawn")
                payload = (json.dumps({"event": "user", "message": {"content": prompt}}, ensure_ascii=False) + "\n").encode("utf-8")
                # Once writing to a live child's stdin is attempted, NEVER auto-retry on failure.
                try:
                    if proc.stdin is None:
                        raise OSError("agy stdin pipe unavailable")
                    proc.stdin.write(payload)
                    proc.stdin.flush()
                except OSError as err:
                    msg = f"failed to send prompt to agy: {err}"
                    _emit(self._on_state, on_state, self._reap_and_detach(proc, err_t, last_error="" if is_cancelled() else msg))
                    raise (TurnCancelledError("turn cancelled during agent inference") if is_cancelled() else AgentCommandError(msg)) from None
                return self._read_turn(proc, buf, err_buf, err_t, is_cancelled, on_delta, on_activity, on_state)
            finally:
                with self._proc_lock:
                    self._turn_active = False
                    if self._turn_cancel is turn_cancel:
                        self._turn_cancel = None

    def _read_turn(
        self, proc: Any, buf: bytearray, err_buf: deque[str], err_t: threading.Thread | None,
        is_cancelled: Callable[[], bool], on_delta: Callable[[str], None] | None,
        on_activity: Callable[[ToolActivity], None] | None, on_state: Callable[[AgySessionInfo], None] | None,
    ) -> str:
        deadline, stdout_fd = time.monotonic() + self.timeout_s, (proc.stdout.fileno() if proc.stdout is not None else -1)
        step_texts, step_pos, seen_act = [], {}, set()
        epoch, last_emitted, saw_delta, first_raw = 0, "", False, ""
        def _abort(exc_cls, msg: str, *, reap: bool = True, err_text: str = "") -> None:
            snap = self._reap_and_detach(proc, err_t, last_error=err_text) if reap else None
            if snap is None:
                with self._proc_lock:
                    snap = self._finish_locked(last_error=err_text)
            _emit(self._on_state, on_state, snap)
            raise exc_cls(msg)
        def _handle(line: str) -> tuple[bool, str]:
            nonlocal epoch, last_emitted, saw_delta, first_raw
            if not first_raw and line.strip():
                first_raw = line.strip()
            if is_cancelled() or (ev := parse_stream_event(line)) is None:
                return False, ""
            kind = ev["event"]
            if kind == "init":
                _emit(self._on_state, on_state, self._record_cid(_cid(ev, ev.get("init")), always_snap=True))
            elif kind == "step_update" and isinstance(upd := ev.get("step_update"), dict):
                snap = self._record_cid(_cid(ev, upd))
                if upd.get("step_type") == "agent_response" and isinstance(delta := upd.get("text_delta"), str) and delta:
                    ri = upd.get("step_index")
                    key = ("idx", ri) if isinstance(ri, int) and not isinstance(ri, bool) else ("auto", epoch)
                    if key in step_pos:
                        step_texts[step_pos[key]] += delta
                    elif cleaned := delta.lstrip():
                        step_pos[key] = len(step_texts)
                        step_texts.append(cleaned)
                    if cand := _canonical_delta(step_texts):
                        with self._proc_lock:
                            if not saw_delta or (self._state != "streaming" and not self._active_tools and not self._active_subagents):
                                saw_delta, self._state, snap = True, "streaming", self._snapshot_locked()
                        if snap is not None:
                            _emit(self._on_state, on_state, snap)
                        if len(cand) > len(last_emitted) and cand.startswith(last_emitted):
                            last_emitted = cand
                            if on_delta is not None and not is_cancelled():
                                on_delta(cand)
                        return False, ""
                elif (act := format_tool_status(upd)) is not None:
                    epoch += 1
                    with self._proc_lock:
                        if act.is_active:
                            (self._active_subagents if act.is_subagent else self._active_tools)[act.step_index] = act.subagent_name if act.is_subagent else act.label
                            self._state = "tool"
                        else:
                            self._active_tools.pop(act.step_index, None)
                            self._active_subagents.pop(act.step_index, None)
                            self._state = "tool" if (self._active_tools or self._active_subagents) else ("streaming" if saw_delta else "thinking")
                        snap = self._snapshot_locked()
                    _emit(self._on_state, on_state, snap)
                    if act.is_active and (act.step_index, act.state) not in seen_act:
                        seen_act.add((act.step_index, act.state))
                        if not is_cancelled():
                            _emit(self._on_activity, on_activity, act)
                    return False, ""
                if snap is not None:
                    _emit(self._on_state, on_state, snap)
            elif kind == "error":
                ev_err = ev.get("error")
                msg = _first_str(ev_err, ("message", "error", "detail")) if isinstance(ev_err, dict) else str(ev_err or "agy stream error").strip()
                _abort(AgentCommandError, msg, reap=False, err_text=msg)
            elif kind == "result":
                res = ev.get("result") if isinstance(ev.get("result"), dict) else {}
                self._record_cid(_cid(ev, res))
                try:
                    answer = _assemble_result_answer(res, step_texts)
                except AgentCommandError as err:
                    _abort(AgentCommandError, str(err), reap=False, err_text=str(err))
                with self._proc_lock:
                    snap = self._finish_locked(bump_turns=True)
                _emit(self._on_state, on_state, snap)
                return True, answer
            return False, ""
        while True:
            while (nl := buf.find(b"\n")) >= 0:
                line = bytes(buf[:nl]).decode("utf-8", "replace")
                del buf[: nl + 1]
                done, answer = _handle(line)
                if is_cancelled():
                    _abort(TurnCancelledError, "turn cancelled during agent inference")
                if done:
                    return answer
            if is_cancelled():
                _abort(TurnCancelledError, "turn cancelled during agent inference")
            if (rem := deadline - time.monotonic()) <= 0:
                _abort(AgentTimeoutError, msg := f"agy timed out after {self.timeout_s:g}s", err_text=msg)
            if stdout_fd < 0 or not select.select([stdout_fd], [], [], min(AGENT_POLL_S, rem))[0]:
                if proc.poll() is not None and (stdout_fd < 0 or not select.select([stdout_fd], [], [], 0)[0]):
                    break
                if stdout_fd < 0:
                    time.sleep(min(AGENT_POLL_S, rem))
                continue
            if not (chunk := _read_chunk(stdout_fd)):
                break
            buf.extend(chunk)
        if buf:
            done, answer = _handle(bytes(buf).decode("utf-8", "replace"))
            buf.clear()
            if done and not is_cancelled():
                if proc.poll() is not None:
                    self._reap_and_detach(proc, err_t)
                return answer
        if is_cancelled():
            _abort(TurnCancelledError, "turn cancelled during agent inference")
        try:
            proc.wait(timeout=0.3)
        except subprocess.TimeoutExpired:
            pass
        rc = proc.returncode
        self._reap_and_detach(proc, err_t)
        detail = err_buf[0] if err_buf else first_raw
        suffix = f": {detail[:140]}" if detail else ""
        msg = f"agy exited {rc}{suffix}" if rc not in (None, 0) else f"agy stream closed before result{suffix}"
        _abort(AgentCommandError, msg, reap=False, err_text=msg)
