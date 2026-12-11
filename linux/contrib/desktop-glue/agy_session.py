# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Persistent warm ``agy --input-format stream-json --output-format stream-json`` session."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, replace
import json, math, os, queue, select, shlex, subprocess, sys, threading, time
from typing import Any, Callable, Sequence
from agy_meta import (_disarm_watchdog, _linux_pdeathsig_preexec, _start_pgid_watchdog,
                      extract_turn_metrics, validate_model_id)
from voice_agent_responder import (AGENT_POLL_S, AgentCommandError, AgentTimeoutError, TurnCancelledError,
                                   _child_env, _close_pipes, _decode, _stop_process_group)

AGY_MODES: tuple[str, ...] = ("accept-edits", "plan", "auto")
DEFAULT_AGY_MODE, DEFAULT_AGY_TIMEOUT_S = "accept-edits", 0.0
_NON_TOOL = frozenset({"agent_response", "thinking", "thought", "reasoning", "user", "system", "plan", "user_input", "system_message", "checkpoint", "ephemeral_message", "conversation_history"})
_TERMINAL = frozenset({"done", "completed", "complete", "finished", "succeeded", "success", "failed", "failure", "error", "cancelled", "canceled", "denied", "skipped", "aborted"})
_STATE_ALIAS = {"completed": "done", "complete": "done", "finished": "done", "succeeded": "done", "success": "done", "failed": "error", "failure": "error", "cancelled": "canceled"}
_DETAIL_KEYS = ("CommandLine", "command", "cmd", "Path", "AbsolutePath", "TargetFile", "SearchPath", "DirectoryPath", "file_path", "path", "Query", "query", "Pattern", "pattern", "Url", "url", "Role", "TypeName", "Description", "description", "summary", "title")
_SUB_KEYS = ("Role", "role", "name", "subagent_name", "agent_name", "agent", "agent_type", "TypeName", "type_name", "type", "id")
__all__ = ["AGY_MODES", "DEFAULT_AGY_MODE", "DEFAULT_AGY_TIMEOUT_S", "SessionBusyError", "AgySessionInfo", "ToolActivity", "parse_stream_event", "format_tool_status", "format_handoff_banner", "AgySession"]


class SessionBusyError(RuntimeError):
    """Raised when a session control operation is invoked while a turn is active."""


def _first_str(m: Any, keys: Sequence[str]) -> str:
    return next((v.strip() for k in keys if isinstance(v := m.get(k), str) and v.strip()), "") if isinstance(m, dict) else ""
def _compact(text: str, limit: int = 48) -> str:
    s = " ".join(text.split())
    return s if len(s) <= limit else s[: max(1, limit - 3)].rstrip() + "..."
def _cid(obj: dict[str, Any], payload: Any = None) -> str:
    return _first_str(payload, ("conversation_id", "conversationId")) or _first_str(obj, ("conversation_id", "conversationId"))
def _reap(proc: Any, err_t: threading.Thread | None = None, wd: tuple[Any, int] | None = None) -> None:
    if proc is not None:
        _stop_process_group(proc); _close_pipes(proc)
    _disarm_watchdog(wd)
    if err_t is not None: err_t.join(timeout=0.2)
def _emit(cb1: Callable[[Any], None] | None, cb2: Callable[[Any], None] | None, arg: Any) -> None:
    for cb in (cb1, cb2 if cb2 is not cb1 else None):
        if cb is not None: cb(arg)
def _drain_stderr(proc: Any, err_buf: deque[str], on_eof: Callable[[Any], None] | None = None) -> None:
    try:
        while (s := getattr(proc, "stderr", None)) is not None and (chunk := s.readline()):
            if text := _decode(chunk).strip(): err_buf.append(text)
    except OSError:
        pass
    finally:
        if on_eof is not None: on_eof(proc)
def _read_chunk(fd: int) -> bytes:
    try: return os.read(fd, 4096)
    except OSError: return b""

@dataclass(frozen=True)
class ToolActivity:
    step_index: int; step_type: str; tool_name: str; state: str; label: str; hud_line: str
    is_subagent: bool = False; subagent_name: str = ""; subagent_names: tuple[str, ...] = ()
    @property
    def is_active(self) -> bool: return self.state not in _TERMINAL

@dataclass(frozen=True)
class AgySessionInfo:
    state: str = "idle"; conversation_id: str | None = None; cwd: str = ""; mode: str = DEFAULT_AGY_MODE
    model: str | None = None; project: str | None = None; pid: int | None = None; alive: bool = False
    num_turns: int = 0; active_tool: str = ""; subagents: tuple[str, ...] = ()
    needs_initial_system_prompt: bool = True; last_error: str = ""
    last_tool_activity: ToolActivity | None = None
    permission_mode: str = ""; skip_permissions: bool = False; last_turn_metrics: dict[str, Any] | None = None

def parse_stream_event(line: str) -> dict[str, Any] | None:
    """Parse one NDJSON line emitted by ``agy --output-format stream-json``."""
    try:
        obj = json.loads(raw) if (raw := line.strip()).startswith("{") else None
    except json.JSONDecodeError:
        return None
    return obj if isinstance(obj, dict) and isinstance(obj.get("event"), str) else None

def format_handoff_banner(conversation_id: str) -> str:
    return f"Resume session in terminal: agy -r {cid}" if (cid := (conversation_id or "").strip()) else ""

def _extract_subagent_workers(sub: Any) -> tuple[tuple[str, ...], bool]:
    """Return ``(active_worker_names, saw_list)`` from ``subagent_info.subagents[]``."""
    if not isinstance(sub, dict) or not isinstance(raw_list := sub.get("subagents"), list):
        return (), False
    active: list[str] = []
    for entry in raw_list:
        if not isinstance(entry, dict):
            if isinstance(entry, str) and entry.strip():
                active.append(_compact(entry.strip(), 32))
            continue
        raw_st = entry.get("status") if "status" in entry else entry.get("state")
        norm = raw_st.strip().lower().removeprefix("step_status_") if isinstance(raw_st, str) else ""
        if _STATE_ALIAS.get(norm, norm) in _TERMINAL:
            continue
        worker = _first_str(entry, _SUB_KEYS) or _first_str(entry, ("task", "description", "summary", "title")) or "subagent"
        active.append(_compact(worker, 32))
    return tuple(dict.fromkeys(active)), True

def format_tool_status(step_update: dict[str, Any]) -> ToolActivity | None:
    """Parse a ``step_update`` into a ``ToolActivity``, or ``None`` for non-tool steps."""
    if not isinstance(step_update, dict):
        return None
    tool_info = step_update.get("tool_info") if isinstance(step_update.get("tool_info"), dict) else None
    st = str(step_update.get("step_type") or "").strip()
    tn = str(step_update.get("tool_name") or "").strip() or _first_str(tool_info, ("name", "tool_name"))
    sub = step_update.get("subagent_info")
    is_sub = (isinstance(sub, dict) and bool(sub)) or tn == "invoke_subagent" or st == "subagent"
    if not is_sub and (st in _NON_TOOL or not (tn or st)):
        return None
    args = (
        (tool_info.get("parameters") or tool_info.get("arguments") or tool_info.get("args") if tool_info else None)
        or step_update.get("tool_args") or step_update.get("arguments") or step_update.get("args") or step_update.get("input")
    )
    if isinstance(args, str) and args.strip().startswith("{"):
        try:
            args = p if isinstance(p := json.loads(args), dict) else args
        except json.JSONDecodeError:
            pass
    raw_s = step_update["status"] if "status" in step_update else step_update.get("state")
    state = _STATE_ALIAS.get(norm := (raw_s.strip().lower().removeprefix("step_status_") if isinstance(raw_s, str) else ""), norm or "running")
    idx = raw_i if isinstance(raw_i := step_update.get("step_index"), int) and not isinstance(raw_i, bool) else -1
    if is_sub:
        workers, has_list = _extract_subagent_workers(sub)
        if has_list:
            eff_state = state if state in _TERMINAL else ("done" if not workers else state)
            joined = _compact(", ".join(workers), 40) if workers else ""
            label = f"subagent: {joined}" if joined else "subagent"
            return ToolActivity(idx, st or "subagent", tn or "subagent", eff_state, label, f"[{label}]\n",
                                True, workers[0] if workers else "subagent", workers if eff_state not in _TERMINAL else ())
        name = _first_str(sub, _SUB_KEYS) or _first_str(args, _SUB_KEYS) or _first_str(step_update, ("subagent_name", "agent_name", "name")) or (tn if tn and tn != "invoke_subagent" else "")
        detail = _first_str(sub, ("task", "description", "summary", "title")) or _first_str(args, ("task", "description", "prompt", "summary")) or _first_str(step_update, ("summary", "title", "description"))
        tag = _compact(name or detail, 40)
        label = f"subagent: {tag}" if tag else "subagent"
        wname = _compact(name or detail or "subagent", 32)
        return ToolActivity(idx, st or "subagent", tn or "subagent", state, label, f"[{label}]\n", True, wname, (wname,))
    eff = tn or st
    detail = _first_str(args, _DETAIL_KEYS) or _first_str(tool_info, _DETAIL_KEYS) or _first_str(step_update, _DETAIL_KEYS)
    label = f"{eff}: {_compact(detail, 44)}" if detail and detail != eff else eff
    return ToolActivity(idx, st or "tool_call", eff, state, label, f"[{label}]\n")

def _assemble_result_answer(res: dict[str, Any], step_texts: list[str]) -> str:
    """Assemble final answer: ``agy`` accumulates response steps in ``result.response``."""
    status, err = res.get("status"), res.get("error")
    err_s = err.strip() if isinstance(err, str) and err.strip() else ""
    if (status is not None and str(status).strip().upper() != "SUCCESS") or (status is None and err_s):
        raise AgentCommandError(err_s or f"agy status {status}")
    res_text = res["response"].strip() if isinstance(res.get("response"), str) else ""
    denied = [(it.strip() if isinstance(it, str) else _first_str(it, ("tool", "tool_name", "action", "name", "command", "reason")) or "action")
              for it in (res.get("denied_actions") if isinstance(res.get("denied_actions"), list) else [])
              if (isinstance(it, str) and it.strip()) or isinstance(it, dict)]
    if not res_text and denied:
        raise AgentCommandError(f"agy denied action(s): {', '.join(denied)} (use --dangerously-skip-permissions, --mode auto, or a settings.json allow-rule)")
    norm = [s.strip() for s in step_texts if s.strip()]
    if res_text and len(norm) > 1:
        joined = "\n".join(norm)
        for variant in ("".join(norm), "\n\n".join(norm), "".join(step_texts).strip(), "\n".join(step_texts).strip()):
            if variant and res_text.startswith(variant) and (len(res_text) == len(variant) or res_text[len(variant)] in "\n\r \t.!?,:;"):
                res_text = joined + res_text[len(variant) :]
                break
    answer = res_text or "\n".join(norm)
    if not answer:
        raise AgentCommandError("agy returned an empty reply")
    return answer

def _canonical_delta(step_texts: list[str]) -> str:
    if not step_texts: return ""
    prior, active = "\n".join(s.rstrip() for s in step_texts[:-1] if s.strip()), step_texts[-1].rstrip()
    return f"{prior}\n{active}" if (prior and active) else (active or prior)


class AgySession:
    """Single warm persistent ``agy`` stream-json session honoring Contracts 1 & 2."""

    manages_history: bool = True

    def __init__(
        self, *, agy_cmd: Sequence[str] | str = ("agy",), cwd: str | os.PathLike[str] | None = None,
        mode: str = DEFAULT_AGY_MODE, project: str | None = None, model: str | None = None,
        resume_id: str | None = None, continue_last: bool = False, skip_permissions: bool = False,
        timeout_s: float | None = DEFAULT_AGY_TIMEOUT_S,
        on_state: Callable[[AgySessionInfo], None] | None = None, on_activity: Callable[[ToolActivity], None] | None = None,
        log_fn: Callable[[str], None] | None = None, popen=subprocess.Popen,
    ) -> None:
        cmd = shlex.split(agy_cmd) if isinstance(agy_cmd, str) else [str(p) for p in agy_cmd]
        clean_resume = resume_id.strip() if isinstance(resume_id, str) and resume_id.strip() else None
        timeout = 0.0 if timeout_s is None else float(timeout_s)
        if not cmd: raise ValueError("agy_cmd must not be empty")
        if mode not in AGY_MODES: raise ValueError(f"invalid agy mode {mode!r}; expected one of {', '.join(AGY_MODES)}")
        if clean_resume and continue_last: raise ValueError("resume_id and continue_last are mutually exclusive")
        if not math.isfinite(timeout) or timeout < 0: raise ValueError("timeout_s must be finite and >= 0")
        self._agy_cmd, self.cwd, self.mode, self.timeout_s = tuple(cmd), (os.fspath(cwd) if cwd is not None else os.getcwd()), mode, timeout
        self._project = project.strip() if isinstance(project, str) and project.strip() else None
        self._model = validate_model_id(model)
        self._detected_model: str | None = None
        self._resume_id, self._continue_last, self._skip_permissions = clean_resume, bool(continue_last), bool(skip_permissions)
        self._permission_mode, self._last_turn_metrics = ("always-proceed" if self._skip_permissions else ""), None
        self._on_state, self._on_activity, self._popen = on_state, on_activity, popen
        self._log_fn = log_fn if log_fn is not None else (lambda m: print(f"[agy_session] {m}", file=sys.stderr, flush=True))
        self._turn_lock, self._proc_lock = threading.Lock(), threading.Lock()
        self._proc, self._stdout_buf, self._stderr_buf, self._stderr_thread, self._watchdog = None, bytearray(), deque(maxlen=64), None, None
        self._turn_active, self._turn_cancel, self._active_cancel_event, self._eof_pending = False, None, None, False
        self._state, self._conversation_id, self._num_turns, self._last_error = "idle", clean_resume, 0, ""
        self._active_tools: dict[int, str] = {}
        self._active_subagents: dict[int, tuple[str, ...]] = {}
        self._needs_initial_system_prompt, self._announced_cids = not (bool(clean_resume) or self._continue_last), set()
        self._spawner_q: queue.Queue[Any] | None = None
        self._spawner_thread: threading.Thread | None = None

    @property
    def conversation_id(self) -> str | None: return self.snapshot().conversation_id
    @property
    def needs_initial_system_prompt(self) -> bool: return self.snapshot().needs_initial_system_prompt
    @property
    def pid(self) -> int | None: return self.snapshot().pid
    @property
    def agy_cmd(self) -> tuple[str, ...]: return self._agy_cmd
    @property
    def skip_permissions(self) -> bool: return self._skip_permissions

    def _clear_proc_locked(self) -> tuple[Any, threading.Thread | None, tuple[Any, int] | None]:
        proc, err_t, wd = self._proc, self._stderr_thread, self._watchdog
        self._proc, self._stderr_thread, self._watchdog, self._eof_pending = None, None, None, False
        self._stdout_buf, self._stderr_buf = bytearray(), deque(maxlen=64)
        return proc, err_t, wd
    def _finish_locked(self, *, last_error: str = "", bump_turns: bool = False) -> AgySessionInfo:
        self._num_turns += int(bump_turns)
        self._active_tools, self._active_subagents, self._state, self._last_error = {}, {}, "idle", last_error
        return self._snapshot_locked()
    def _snapshot_locked(self, *, last_tool_activity: ToolActivity | None = None) -> AgySessionInfo:
        alive = self._proc is not None and self._proc.poll() is None
        sub_flat = tuple(dict.fromkeys(w for ws in self._active_subagents.values() for w in ws))
        return AgySessionInfo(
            self._state, self._conversation_id, self.cwd, self.mode, self._model or self._detected_model, self._project,
            getattr(self._proc, "pid", None) if alive else None, alive, self._num_turns,
            next(reversed(self._active_tools.values()), ""), sub_flat, self._needs_initial_system_prompt,
            self._last_error, last_tool_activity, self._permission_mode, self._skip_permissions,
            dict(self._last_turn_metrics) if self._last_turn_metrics else None,
        )
    def snapshot(self) -> AgySessionInfo:
        with self._proc_lock: return self._snapshot_locked()
    def build_argv(self, *, resume_id: str | None = None, continue_last: bool = False) -> list[str]:
        argv = [*self._agy_cmd, "--input-format", "stream-json", "--output-format", "stream-json", "--mode", self.mode]
        if self._skip_permissions: argv.append("--dangerously-skip-permissions")
        for flag, val in (("--project", self._project), ("--model", self._model), ("--resume", resume_id)):
            if val: argv.extend((flag, val))
        return [*argv, "--continue"] if (not resume_id and continue_last) else argv
    def _record_cid(self, cid: str, *, always_snap: bool = False, init_obj: Any = None) -> AgySessionInfo | None:
        with self._proc_lock:
            banner, changed = None, False
            if always_snap: self._needs_initial_system_prompt = False
            if isinstance(init_obj, dict):
                if pm := _first_str(init_obj, ("permission_mode", "permissionMode")): self._permission_mode = pm
                if dm := _first_str(init_obj, ("model", "model_id", "modelId")): self._detected_model = dm
            if cid:
                changed = (self._conversation_id != cid) or self._needs_initial_system_prompt
                self._conversation_id, self._needs_initial_system_prompt = cid, False
                if cid not in self._announced_cids:
                    self._announced_cids.add(cid); banner = format_handoff_banner(cid)
            snap = self._snapshot_locked() if (always_snap or changed) else None
        if banner: self._log_fn(banner)
        return snap
    def _on_stderr_eof(self, proc: Any, on_state: Callable[[AgySessionInfo], None] | None = None) -> None:
        """Reap an idle dead warm child and terminate any surviving workers in its process group."""
        with self._proc_lock:
            if self._proc is not proc: return
            if self._turn_active:
                self._eof_pending = True
                return
        try: proc.wait(timeout=1.5)
        except (OSError, subprocess.TimeoutExpired): pass
        snap, err_t, wd = None, None, None
        with self._proc_lock:
            if self._proc is proc and not self._turn_active and proc.poll() is not None:
                _, err_t, wd = self._clear_proc_locked()
                snap = self._snapshot_locked()
        if snap is not None:
            _reap(proc, None if err_t is threading.current_thread() else err_t, wd)
            _emit(self._on_state, on_state, snap)

    def _spawn_process(self, argv: list[str]) -> Any:
        preexec = _linux_pdeathsig_preexec(os.getpid())
        kwargs: dict[str, Any] = {
            "stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "stderr": subprocess.PIPE,
            "cwd": self.cwd, "shell": False, "env": _child_env(),
            **({"preexec_fn": preexec} if preexec is not None else {"start_new_session": True}),
        }
        if preexec is None:
            return self._popen(argv, **kwargs)
        # Dedicated long-lived spawner thread so PR_SET_PDEATHSIG fires only on session close or parent SIGKILL.
        if self._spawner_thread is None or not self._spawner_thread.is_alive():
            q: queue.Queue[Any] = queue.Queue()
            def _worker() -> None:
                while (item := q.get()) is not None:
                    req_argv, req_kw, reply_q = item
                    try: reply_q.put((self._popen(req_argv, **req_kw), None))
                    except BaseException as exc: reply_q.put((None, exc))
            t = threading.Thread(target=_worker, name="agy-spawner", daemon=True)
            t.start()
            self._spawner_q, self._spawner_thread = q, t
        reply_q: queue.Queue[Any] = queue.Queue(maxsize=1)
        assert self._spawner_q is not None
        self._spawner_q.put((argv, kwargs, reply_q))
        proc, exc = reply_q.get()
        if exc is not None:
            raise exc
        return proc

    def _spawn_if_needed(self) -> tuple[Any, bytearray, deque[str], threading.Thread | None]:
        with self._proc_lock:
            if self._proc is not None and self._proc.poll() is None:
                return self._proc, self._stdout_buf, self._stderr_buf, self._stderr_thread
            stale_proc, stale_err, stale_wd = self._clear_proc_locked()
            resume_id = self._conversation_id or self._resume_id
            continue_last = (not resume_id) and self._continue_last
        _reap(stale_proc, stale_err, stale_wd)
        argv = self.build_argv(resume_id=resume_id, continue_last=continue_last)
        try:
            proc = self._spawn_process(argv)
        except OSError as err:
            raise AgentCommandError(f"failed to launch {argv[0]}: {err}") from None
        wd = _start_pgid_watchdog(proc.pid) if isinstance(proc, subprocess.Popen) else None
        buf, err_buf = bytearray(), deque(maxlen=64)
        err_t = threading.Thread(target=_drain_stderr, args=(proc, err_buf, self._on_stderr_eof), name="agy-stderr-drain", daemon=True)
        err_t.start()
        with self._proc_lock:
            self._proc, self._stdout_buf, self._stderr_buf, self._stderr_thread, self._watchdog = proc, buf, err_buf, err_t, wd
        return proc, buf, err_buf, err_t
    def _reap_and_detach(self, proc: Any, err_t: threading.Thread | None, *, last_error: str = "") -> AgySessionInfo:
        with self._proc_lock:
            wd = self._watchdog if self._proc is proc else None
            if self._proc is proc:
                self._clear_proc_locked()
        _reap(proc, err_t, wd)
        with self._proc_lock:
            return self._finish_locked(last_error=last_error)
    def start(self) -> int | None:
        with self._turn_lock: return getattr(self._spawn_if_needed()[0], "pid", None)
    def _reconfigure_idle(self, busy_msg: str, update_locked: Callable[[], bool]) -> AgySessionInfo:
        if not self._turn_lock.acquire(blocking=False): raise SessionBusyError(busy_msg)
        try:
            with self._proc_lock:
                if not update_locked(): return self._snapshot_locked()
                proc, err_t, wd = self._clear_proc_locked()
                snap = self._snapshot_locked()
            _reap(proc, err_t, wd)
        finally:
            self._turn_lock.release()
        _emit(self._on_state, None, snap); return snap
    def set_mode(self, mode: str) -> AgySessionInfo:
        """Switch ``agy`` permission mode while idle; detaches & reaps idle warm child, keeping cid."""
        if mode not in AGY_MODES: raise ValueError(f"invalid agy mode {mode!r}; expected one of {', '.join(AGY_MODES)}")
        def _upd() -> bool:
            if self.mode == mode: return False
            self.mode = mode; return True
        return self._reconfigure_idle("cannot change mode while a turn is active", _upd)
    def set_model(self, model: str | None) -> AgySessionInfo:
        """Switch ``agy --model`` while idle; detaches & reaps idle warm child, keeping cid."""
        clean = validate_model_id(model)
        def _upd() -> bool:
            if self._model == clean: return False
            self._model, self._detected_model = clean, None; return True
        return self._reconfigure_idle("cannot change model while a turn is active", _upd)
    def cancel(self, *, cancel_event: threading.Event | None = None) -> bool:
        """Cancel active turn (optionally scoped to ``cancel_event``); retires proc before unlock."""
        snap = None
        with self._proc_lock:
            if cancel_event is not None:
                if not self._turn_active or self._active_cancel_event is not cancel_event:
                    return False
                if self._turn_cancel is not None: self._turn_cancel.set()
                proc, err_t, wd = self._clear_proc_locked()
                active, did = True, True
            else:
                active = self._turn_active
                if self._turn_cancel is not None: self._turn_cancel.set()
                proc, err_t, wd = self._clear_proc_locked() if (active or self._proc is not None) else (None, None, None)
                did = active or (proc is not None)
                if not active and proc is not None: snap = self._finish_locked()
        if proc is not None:
            if active:
                _stop_process_group(proc); _disarm_watchdog(wd)
            else:
                _reap(proc, err_t, wd)
        if snap is not None: _emit(self._on_state, None, snap)
        return did
    def _teardown(self, *, clear_meta: bool) -> None:
        self.cancel()
        acquired = self._turn_lock.acquire() if clear_meta else self._turn_lock.acquire(timeout=1.5)
        try:
            with self._proc_lock:
                proc, err_t, wd = self._clear_proc_locked()
                if clear_meta:
                    self._conversation_id = self._resume_id = self._last_turn_metrics = None
                    self._continue_last, self._num_turns, self._needs_initial_system_prompt = False, 0, True
                    self._announced_cids.clear()
                snap = self._finish_locked()
            _reap(proc, err_t, wd)
            if not clear_meta and self._spawner_q is not None:
                q, t = self._spawner_q, self._spawner_thread
                self._spawner_q = self._spawner_thread = None
                q.put(None)
                if t is not None: t.join(timeout=0.5)
        finally:
            if acquired: self._turn_lock.release()
        if clear_meta: _emit(self._on_state, None, snap)
    def reset(self) -> None: self._teardown(clear_meta=True)
    def close(self) -> None: self._teardown(clear_meta=False)
    def __enter__(self) -> AgySession: return self
    def __exit__(self, _t, _v, _tb) -> None: self.close()

    def respond(
        self, prompt: str, cancel_event: threading.Event | None = None,
        on_delta: Callable[[str], None] | None = None, on_activity: Callable[[ToolActivity], None] | None = None,
        on_state: Callable[[AgySessionInfo], None] | None = None,
    ) -> str:
        """Send one user turn on the warm persistent ``agy`` child and stream until ``result``."""
        with self._turn_lock:
            turn_cancel = threading.Event()
            is_cancelled = lambda: turn_cancel.is_set() or (cancel_event is not None and cancel_event.is_set())
            if is_cancelled(): raise TurnCancelledError("turn cancelled before start")
            with self._proc_lock:
                self._turn_active, self._turn_cancel, self._active_cancel_event = True, turn_cancel, cancel_event
                self._state, self._last_error, self._active_tools, self._active_subagents, self._last_turn_metrics = "thinking", "", {}, {}, None
            try:
                try:
                    proc, buf, err_buf, err_t = self._spawn_if_needed()
                except AgentCommandError as err:
                    with self._proc_lock: snap = self._finish_locked(last_error=str(err))
                    _emit(self._on_state, on_state, snap)
                    raise
                if is_cancelled():
                    _emit(self._on_state, on_state, self._reap_and_detach(proc, err_t))
                    raise TurnCancelledError("turn cancelled during spawn")
                payload = (json.dumps({"event": "user", "message": {"content": prompt}}, ensure_ascii=False) + "\n").encode("utf-8")
                # Once writing to a live child's stdin is attempted, NEVER auto-retry on failure.
                try:
                    if proc.stdin is None: raise OSError("agy stdin pipe unavailable")
                    proc.stdin.write(payload); proc.stdin.flush()
                except OSError as err:
                    msg = f"failed to send prompt to agy: {err}"
                    _emit(self._on_state, on_state, self._reap_and_detach(proc, err_t, last_error="" if is_cancelled() else msg))
                    raise (TurnCancelledError("turn cancelled during agent inference") if is_cancelled() else AgentCommandError(msg)) from None
                return self._read_turn(proc, buf, err_buf, err_t, is_cancelled, on_delta, on_activity, on_state)
            finally:
                dead_proc = None
                with self._proc_lock:
                    self._turn_active = False
                    if self._turn_cancel is turn_cancel: self._turn_cancel = None
                    if self._active_cancel_event is cancel_event: self._active_cancel_event = None
                    if self._proc is not None and (self._eof_pending or self._proc.poll() is not None):
                        dead_proc, self._eof_pending = self._proc, False
                if dead_proc is not None: self._on_stderr_eof(dead_proc, on_state)

    def _read_turn(
        self, proc: Any, buf: bytearray, err_buf: deque[str], err_t: threading.Thread | None,
        is_cancelled: Callable[[], bool], on_delta: Callable[[str], None] | None,
        on_activity: Callable[[ToolActivity], None] | None, on_state: Callable[[AgySessionInfo], None] | None,
    ) -> str:
        deadline = (time.monotonic() + self.timeout_s) if self.timeout_s > 0 else None
        stdout_fd = proc.stdout.fileno() if proc.stdout is not None else -1
        step_texts, step_pos, seen_act, anon_active = [], {}, set(), {}
        epoch, anon_seq, last_emitted, saw_delta, first_raw = 0, 0, "", False, ""
        def _abort(exc_cls, msg: str, *, reap: bool = True, err_text: str = "") -> None:
            snap = self._reap_and_detach(proc, err_t, last_error=err_text) if reap else None
            if snap is None:
                with self._proc_lock: snap = self._finish_locked(last_error=err_text)
            _emit(self._on_state, on_state, snap)
            raise exc_cls(msg)
        def _handle(line: str) -> tuple[bool, str]:
            nonlocal epoch, anon_seq, last_emitted, saw_delta, first_raw
            if not first_raw and line.strip(): first_raw = line.strip()
            if is_cancelled() or (ev := parse_stream_event(line)) is None: return False, ""
            kind = ev["event"]
            if kind == "init":
                _emit(self._on_state, on_state, self._record_cid(_cid(ev, ev.get("init")), always_snap=True, init_obj=ev.get("init")))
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
                        if snap is not None: _emit(self._on_state, on_state, snap)
                        if len(cand) > len(last_emitted) and cand.startswith(last_emitted):
                            last_emitted = cand
                            if on_delta is not None and not is_cancelled(): on_delta(cand)
                        return False, ""
                elif (act := format_tool_status(upd)) is not None:
                    epoch += 1
                    if act.step_index < 0:
                        cid_k = _first_str(upd, ("tool_call_id", "call_id", "id"))
                        name_k = ("subagent" if act.is_subagent else act.tool_name, act.is_subagent)
                        ak = (cid_k, *name_k)
                        if act.is_active:
                            aid = anon_active.get(ak)
                            if aid is None and not cid_k: aid = next((v for k, v in anon_active.items() if k[1:] == name_k), None)
                        else:
                            aid = anon_active.pop(ak, None)
                            if aid is None and not cid_k and (mk := next((k for k in anon_active if k[1:] == name_k), None)) is not None:
                                aid = anon_active.pop(mk)
                        if aid is None:
                            anon_seq -= 1; aid = anon_seq
                            if act.is_active: anon_active[ak] = aid
                        act = replace(act, step_index=aid)
                    with self._proc_lock:
                        if act.is_active:
                            if act.is_subagent: self._active_subagents[act.step_index] = act.subagent_names or (act.subagent_name or "subagent",)
                            else: self._active_tools[act.step_index] = act.label
                            self._state = "tool"
                        else:
                            self._active_tools.pop(act.step_index, None)
                            self._active_subagents.pop(act.step_index, None)
                            self._state = "tool" if (self._active_tools or self._active_subagents) else ("streaming" if saw_delta else "thinking")
                        snap = self._snapshot_locked(last_tool_activity=act)
                    _emit(self._on_state, on_state, snap)
                    act_key = (act.step_index, act.state, act.label)
                    if act.is_active and act_key not in seen_act:
                        seen_act.add(act_key)
                        if not is_cancelled(): _emit(self._on_activity, on_activity, act)
                    return False, ""
                if snap is not None: _emit(self._on_state, on_state, snap)
            elif kind == "error":
                ev_err = ev.get("error")
                msg = _first_str(ev_err, ("message", "error", "detail")) if isinstance(ev_err, dict) else str(ev_err or "agy stream error").strip()
                _abort(AgentCommandError, msg, reap=False, err_text=msg)
            elif kind == "result":
                res = ev.get("result") if isinstance(ev.get("result"), dict) else {}
                self._record_cid(_cid(ev, res))
                try: answer = _assemble_result_answer(res, step_texts)
                except AgentCommandError as err: _abort(AgentCommandError, str(err), reap=False, err_text=str(err))
                with self._proc_lock:
                    self._last_turn_metrics = extract_turn_metrics(res)
                    snap = self._finish_locked(bump_turns=True)
                _emit(self._on_state, on_state, snap)
                return True, answer
            return False, ""
        while True:
            while (nl := buf.find(b"\n")) >= 0:
                line = bytes(buf[:nl]).decode("utf-8", "replace")
                del buf[: nl + 1]
                done, answer = _handle(line)
                if is_cancelled(): _abort(TurnCancelledError, "turn cancelled during agent inference")
                if done: return answer
            if is_cancelled(): _abort(TurnCancelledError, "turn cancelled during agent inference")
            if deadline is not None and (rem := deadline - time.monotonic()) <= 0:
                _abort(AgentTimeoutError, msg := f"agy timed out after {self.timeout_s:g}s", err_text=msg)
            poll_s = AGENT_POLL_S if deadline is None else min(AGENT_POLL_S, max(0.0, rem))
            if stdout_fd < 0 or not select.select([stdout_fd], [], [], poll_s)[0]:
                if proc.poll() is not None and (stdout_fd < 0 or not select.select([stdout_fd], [], [], 0)[0]): break
                if stdout_fd < 0: time.sleep(poll_s)
                continue
            if not (chunk := _read_chunk(stdout_fd)): break
            buf.extend(chunk)
        if buf:
            done, answer = _handle(bytes(buf).decode("utf-8", "replace"))
            buf.clear()
            if done and not is_cancelled():
                if proc.poll() is not None: self._reap_and_detach(proc, err_t)
                return answer
        if is_cancelled(): _abort(TurnCancelledError, "turn cancelled during agent inference")
        try: proc.wait(timeout=0.3)
        except subprocess.TimeoutExpired: pass
        rc = proc.returncode
        self._reap_and_detach(proc, err_t)
        detail = err_buf[0] if err_buf else first_raw
        suffix = f": {detail[:140]}" if detail else ""
        msg = f"agy exited {rc}{suffix}" if rc not in (None, 0) else f"agy stream closed before result{suffix}"
        _abort(AgentCommandError, msg, reap=False, err_text=msg)
