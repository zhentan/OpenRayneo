# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Shared voice + browser chat hub, turn reservations, SSE fan-out, and transcript hydration."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
import inspect, json, math, os, queue, re, secrets, stat, sys, threading, time
from pathlib import Path
from typing import Any, Callable

from agy_meta import AgyMetaCache, empty_usage, shorten_home_path, validate_model_id
from agy_session import AGY_MODES, DEFAULT_AGY_MODE, SessionBusyError
from remote_state import VALID_STATES
from voice_agent_responder import DEFAULT_HUD_SYSTEM_PROMPT, TurnCancelledError, VOICE_TURN_HINT
from voice_remote_helpers import AppendStreamSender, detect_git_repo_branch, invoke_responder

MAX_HISTORY_TURNS, _SUBSCRIBER_QUEUE_MAX, _MAX_TRANSCRIPT_BYTES, _CID_RE = 200, 256, 4 * 1024 * 1024, re.compile(r"^[A-Za-z0-9._-]+$")
__all__ = ["MAX_HISTORY_TURNS", "HubBusyError", "HubClosingError", "ChatTurn", "StateHooks", "VoiceTurnSink", "RemoteChatHub", "format_stream_voice_prompt", "hydrate_transcript", "cancel_responder_targeted"]
class HubBusyError(RuntimeError): pass
class HubClosingError(RuntimeError): pass
@dataclass
class ChatTurn:
    id: str; source: str; prompt: str; reply: str = ""
    tools: list[dict[str, Any]] = field(default_factory=list)
    status: str = "running"; error: str = ""; created_at: float = 0.0; finished_at: float | None = None
    model: str = ""; metrics: dict[str, Any] | None = None
    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "source": self.source, "prompt": self.prompt, "reply": self.reply, "tools": [dict(t, subagents=list(t.get("subagents", ()))) for t in self.tools], "status": self.status, "error": self.error, "created_at": self.created_at, "finished_at": self.finished_at, "model": self.model, "metrics": dict(self.metrics) if isinstance(self.metrics, dict) else None}
@dataclass(frozen=True)
class StateHooks: claim: Callable[..., bool]; publish: Callable[..., bool]; release: Callable[..., bool]; publish_idle_meta: Callable[..., bool]
@dataclass
class _Reservation: token: str; gen: int; kind: str; turn_id: str | None = None; cancel_ev: threading.Event | None = None; thread: threading.Thread | None = None; pre_cancel: bool = False
@dataclass
class _PendingHandoff: expected_token: str; next_token: str; next_kind: str; done_ev: threading.Event; transferred: bool = False

def cancel_responder_targeted(responder: object, cancel_event: threading.Event | None = None) -> bool:
    if not callable(cancel_fn := getattr(responder, "cancel", None)): return False
    if cancel_event is not None:
        try: params = inspect.signature(cancel_fn).parameters
        except (TypeError, ValueError): params = {}
        if "cancel_event" in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()): return bool(cancel_fn(cancel_event=cancel_event))
    return True if (res := cancel_fn()) is None else bool(res)
_cancel_responder_targeted = cancel_responder_targeted
def format_stream_voice_prompt(transcript: str, system_prompt: str, *, needs_initial_system_prompt: bool) -> str:
    if not transcript or transcript.lstrip().startswith("/") or not (prefix := (system_prompt or "").strip()): return transcript
    if prefix in (DEFAULT_HUD_SYSTEM_PROMPT.strip(), VOICE_TURN_HINT.strip()): return f"{VOICE_TURN_HINT}\n\n{transcript}"
    return f"{prefix}\n\n{transcript}" if needs_initial_system_prompt else transcript
def _replace_queue(q: queue.Queue[Any], item: Any) -> None:
    while True:
        try: q.get_nowait()
        except queue.Empty: break
    try: q.put_nowait(item)
    except queue.Full: pass
def _publish_tracker_info(publish_fn: Callable[..., bool], info: Any, cwd: str, mode: str) -> None:
    st, cid = getattr(info, "state", None) or "thinking", getattr(info, "conversation_id", None)
    publish_fn(st if st in VALID_STATES else "thinking", conversation_id=(cid if cid is not None else ""),
               cwd=getattr(info, "cwd", None) or cwd, mode=getattr(info, "mode", None) or mode,
               active_tool=getattr(info, "active_tool", "") or "", subagents=getattr(info, "subagents", ()) or ())
def _parse_ts(obj: dict[str, Any]) -> float:
    for key in ("created_at", "timestamp", "ts", "time"):
        if isinstance(raw := obj.get(key), (int, float)) and not isinstance(raw, bool) and math.isfinite(raw): return float(raw)
        if isinstance(raw, str) and raw.strip():
            try: return datetime.fromisoformat(raw.strip().replace("Z", "+00:00")).timestamp()
            except ValueError: pass
    return 0.0
def _extract_text(raw: Any) -> str:
    if isinstance(raw, str): return raw
    if isinstance(raw, dict): return next((t for k in ("content", "text", "response", "message") if k in raw and (t := _extract_text(raw[k]))), "")
    return "\n".join(t for item in raw if (t := _extract_text(item))) if isinstance(raw, list) else ""
def _read_transcript_tail(cid: str, brain_root: Path | None) -> str | None:
    if not isinstance(cid, str) or not _CID_RE.fullmatch(cid) or ".." in cid or cid == ".": return None
    root = Path(brain_root) if brain_root is not None else (Path.home() / ".gemini" / "antigravity-cli" / "brain")
    d_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    f_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    dfd: int | None = None
    try:
        dfd = os.open(root, d_flags)
        for seg in (cid, ".system_generated", "logs"):
            nxt = os.open(seg, d_flags, dir_fd=dfd); os.close(dfd); dfd = nxt
        with os.fdopen(os.open("transcript.jsonl", f_flags, dir_fd=dfd), "rb") as fh:
            if not stat.S_ISREG((st := os.fstat(fh.fileno())).st_mode): return None
            if st.st_size > _MAX_TRANSCRIPT_BYTES:
                fh.seek(st.st_size - _MAX_TRANSCRIPT_BYTES, os.SEEK_SET)
                raw = c.split(b"\n", 1)[1] if b"\n" in (c := fh.read(_MAX_TRANSCRIPT_BYTES)) else b""
            else: raw = fh.read(_MAX_TRANSCRIPT_BYTES)
        return raw.decode("utf-8", "replace")
    except OSError: return None
    finally:
        if dfd is not None:
            try: os.close(dfd)
            except OSError: pass
def hydrate_transcript(cid: str, *, brain_root: Path | None = None, max_turns: int = MAX_HISTORY_TURNS) -> list[ChatTurn]:
    if max_turns <= 0 or (text := _read_transcript_tail(cid, brain_root)) is None: return []
    turns, cur, seq, hint = [], None, 0, VOICE_TURN_HINT.strip()
    for line in text.splitlines():
        if not (raw := line.strip()).startswith("{"): continue
        try: obj = json.loads(raw)
        except json.JSONDecodeError: continue
        if not isinstance(obj, dict): continue
        typ, role, ts = str(obj.get("type") or "").strip().upper(), str(obj.get("role") or "").strip().lower(), _parse_ts(obj)
        if typ == "USER_INPUT" or (not typ and role == "user"):
            if not (body := _extract_text(obj)).strip(): continue
            if cur is not None: turns.append(cur)
            prompt, source = (s[len(hint) :].lstrip("\r\n "), "voice") if (s := body.lstrip()).startswith(hint) else (body, "text")
            seq += 1; cur = ChatTurn(id=f"h-{seq}", source=source, prompt=prompt, status="done", created_at=ts, finished_at=None)
        elif (typ == "PLANNER_RESPONSE" or (not typ and role == "assistant")) and cur is not None and (body := _extract_text(obj).strip()):
            cur.reply = f"{cur.reply}\n{body}" if cur.reply else body
            cur.finished_at = ts if ts > 0.0 else (cur.created_at or 0.0)
    if cur is not None: turns.append(cur)
    return turns[-max_turns:]
def _tool_dict(act: Any) -> dict[str, Any]:
    raw, is_sub = str(getattr(act, "state", "") or "").strip().lower(), bool(getattr(act, "is_subagent", False))
    state = "running" if getattr(act, "is_active", False) else ("cancelled" if raw in ("canceled", "cancelled", "aborted") else ("error" if raw in ("error", "failed", "failure", "denied") else "done"))
    subs = list(getattr(act, "subagent_names", ()) or ()) if (is_sub and state == "running") else []
    if is_sub and state == "running" and not subs and (sn := str(getattr(act, "subagent_name", "") or "").strip()): subs = [sn]
    idx = ri if isinstance(ri := getattr(act, "step_index", -1), int) and not isinstance(ri, bool) else -1
    tname = str(getattr(act, "tool_name", "") or getattr(act, "step_type", "") or "tool")
    return {"step_index": idx, "tool_name": tname, "label": str(getattr(act, "label", "") or tname), "state": state, "is_subagent": is_sub, "subagents": subs}
def _upsert_tool(tools: list[dict[str, Any]], inc: dict[str, Any]) -> dict[str, Any] | None:
    idx = inc["step_index"]
    target = next((t for t in tools if t["step_index"] == idx), None)
    if target is None: tools.append(inc); return dict(inc, subagents=list(inc["subagents"]))
    merged = {**target, "state": inc["state"], "is_subagent": bool(target["is_subagent"] or inc["is_subagent"])}
    if inc["state"] == "running": merged.update(tool_name=inc["tool_name"], label=inc["label"], subagents=list(inc["subagents"]))
    else:
        merged["subagents"] = []
        if not (target["label"].startswith(inc["label"] + ":") or (inc["label"] == "subagent" and target["label"].startswith("subagent:"))): merged["label"] = inc["label"]
        if inc["tool_name"] not in ("subagent", "tool_call", "tool"): merged["tool_name"] = inc["tool_name"]
    if merged == target: return None
    target.update(merged); return dict(target, subagents=list(target["subagents"]))

class VoiceTurnSink:
    """Fans out live voice turn events to ``RemoteChatHub`` before HUD gating, then forwards to HUD."""
    def __init__(self, hub: RemoteChatHub, turn_id: str, *, sender: AppendStreamSender | None, cancel_event: threading.Event,
                 suppressed: threading.Event, state_publish: Callable[..., bool] | None, cwd: str, mode_fn: Callable[[], str] | None) -> None:
        self._hub, self.turn_id, self._sender = hub, turn_id, sender
        self._cancel_event, self._suppressed, self._state_publish, self._cwd, self._mode_fn, self._finished, self._last_act = cancel_event, suppressed, state_publish, cwd, mode_fn, False, None
    def _hud_ok(self) -> bool: return self._sender is not None and self._sender.stream_replies and not self._suppressed.is_set()
    def on_delta(self, accumulated: str) -> None:
        if self._cancel_event.is_set() or self._finished: return
        self._hub._record_delta(self.turn_id, accumulated)
        if self._hud_ok(): self._sender.on_delta(accumulated)  # type: ignore[union-attr]
    def on_activity(self, act: Any) -> None:
        if self._cancel_event.is_set() or self._finished: return
        if act is not self._last_act: self._hub._record_tool(self.turn_id, act)
        if self._hud_ok() and getattr(act, "is_active", True) and (line := getattr(act, "hud_line", "")): self._sender.send_status(line)  # type: ignore[union-attr]
    def on_state(self, info: Any) -> None:
        if self._cancel_event.is_set() or self._finished: return
        if (la := getattr(info, "last_tool_activity", None)) is not None: self._last_act = la
        self._hub._handle_session_state(self.turn_id, info)
        if callable(self._state_publish): _publish_tracker_info(self._state_publish, info, self._cwd, self._mode_fn() if callable(self._mode_fn) else "")
    def finish(self, *, reply: str = "", status: str = "done", error: str = "") -> dict[str, Any] | None:
        if self._finished: return None
        self._finished = True
        cid = self._hub._responder_cid()
        done = self._hub._finish_active_turn(self.turn_id, reply=reply, status=status, error=error, release_token=None, latest_cid=cid)
        if cid: self._hub._hydrate_continue(cid, from_result=True)
        return done

class RemoteChatHub:
    """Thread-safe shared hub mediating persistent ``AgySession``, voice turns, and companion SSE."""
    def __init__(self, responder: Any, *, cwd: str = "", mode: str = DEFAULT_AGY_MODE, hydrate_mode: str = "none",
                 brain_root: Path | None = None, log_fn: Callable[[str], None] | None = None, now_fn: Callable[[], float] = time.time,
                 meta_cache: AgyMetaCache | None = None, fetch_meta: bool | None = None, endpoint: dict[str, Any] | None = None) -> None:
        self._responder, self._cwd = responder, (cwd or getattr(responder, "cwd", "") or os.getcwd())
        self._cwd_display = shorten_home_path(self._cwd)
        self._mode = mode if mode in AGY_MODES else (getattr(responder, "mode", DEFAULT_AGY_MODE) or DEFAULT_AGY_MODE)
        self._repo_branch, self._brain_root, self._now_fn = detect_git_repo_branch(self._cwd), brain_root, now_fn
        self._endpoint: dict[str, Any] | None = dict(endpoint) if isinstance(endpoint, dict) else None
        self._log_fn = log_fn or (lambda m: print(f"[remote_chat_hub] {m}", file=sys.stderr, flush=True))
        self._server_id, self._lock = secrets.token_hex(6), threading.Lock()
        self._rev, self._turn_seq, self._res_gen, self._reset_epoch, self._closing = 1, 0, 0, 0, False
        snap0 = self._responder_snap()
        self._state, self._conversation_id, self._active_tool, self._subagents = "idle", self._responder_cid(), "", ()
        self._model = str(getattr(snap0, "model", None) or "").strip() if snap0 is not None else ""
        self._skip_permissions = bool(getattr(snap0, "skip_permissions", None) if snap0 is not None else getattr(responder, "skip_permissions", False))
        self._permission_mode = str(getattr(snap0, "permission_mode", None) or "").strip() or ("always-proceed" if self._skip_permissions else "request-review")
        self._meta_cache = meta_cache if meta_cache is not None else AgyMetaCache(
            getattr(responder, "agy_cmd", ()), cwd=self._cwd, enabled=fetch_meta, on_update=self._on_meta_update, now_fn=now_fn,
        )
        if meta_cache is not None and meta_cache._on_update is None: meta_cache._on_update = self._on_meta_update
        self._models, self._usage = self._meta_cache.snapshot()
        self._active_turn: ChatTurn | None = None; self._turns: list[ChatTurn] = []
        self._reservation: _Reservation | None = None; self._pending_handoff: _PendingHandoff | None = None
        self._subscribers: set[queue.Queue[dict[str, Any] | None]] = set(); self._active_workers: set[threading.Thread] = set()
        self._state_hooks: StateHooks | None = None; self._cancel_voice_fn: Callable[[str | None], bool] | None = None; self._on_mode_change: Callable[[str], None] | None = None
        self._hydration_pending, self._hydration_inflight, self._first_turn_started_at = (hydrate_mode == "continue"), False, None
        if hydrate_mode == "resume" and self._conversation_id: self._turns = hydrate_transcript(self._conversation_id, brain_root=brain_root, max_turns=MAX_HISTORY_TURNS)
    def attach_voice_hooks(self, *, state_hooks: StateHooks | None = None, cancel_voice_fn: Callable[[str | None], bool] | None = None, on_mode_change: Callable[[str], None] | None = None) -> None:
        with self._lock: self._state_hooks, self._cancel_voice_fn, self._on_mode_change = state_hooks, cancel_voice_fn, on_mode_change
    def _responder_snap(self) -> Any:
        return snap_fn() if callable(snap_fn := getattr(self._responder, "snapshot", None)) else None
    def _responder_cid(self) -> str:
        snap = self._responder_snap()
        cid = (getattr(snap, "conversation_id", None) if snap is not None else None) or getattr(self._responder, "conversation_id", None)
        return str(cid).strip() if isinstance(cid, str) and cid.strip() else ""
    def _on_meta_update(self, models: list[dict[str, str]], usage: dict[str, Any]) -> None:
        with self._lock:
            if self._closing: return
            self._models, self._usage = [dict(m) for m in models], json.loads(json.dumps(usage))
            self._broadcast_state_locked(full=False)
    def _alloc_reservation_locked(self, kind: str) -> _Reservation:
        self._res_gen += 1; self._reservation = _Reservation(f"{self._server_id}-r-{self._res_gen}-{secrets.token_hex(3)}", self._res_gen, kind); return self._reservation
    def _snapshot_locked(self, *, full: bool) -> dict[str, Any]:
        res, active = self._reservation, self._active_turn
        source = active.source if active is not None else (res.kind if (res is not None and res.kind in ("voice", "text")) else None)
        target_id = active.id if active is not None else (res.token if (res is not None and res.kind in ("voice", "text")) else None)
        snap: dict[str, Any] = {
            "server_id": self._server_id, "rev": self._rev, "state": self._state, "conversation_id": self._conversation_id,
            "cwd": self._cwd, "cwd_display": self._cwd_display, "repo_branch": self._repo_branch,
            "mode": self._mode, "modes": list(AGY_MODES), "model": self._model, "models": [dict(m) for m in self._models],
            "permission_mode": self._permission_mode, "skip_permissions": self._skip_permissions,
            "usage": json.loads(json.dumps(self._usage)), "endpoint": dict(self._endpoint) if self._endpoint else None,
            "active_tool": self._active_tool, "subagents": list(self._subagents), "busy": res is not None, "active_source": source, "active_target_id": target_id,
        }
        if full: snap.update(active_turn=active.to_dict() if active is not None else None, turns=[t.to_dict() for t in self._turns])
        return snap
    def _push_event_locked(self, event: str, data: dict[str, Any]) -> int:
        if self._closing: return self._rev
        self._rev += 1; item, resync = {"event": event, "data": {**data, "rev": self._rev}}, None
        for q in list(self._subscribers):
            try: q.put_nowait(item)
            except queue.Full:
                if resync is None: resync = {"event": "state", "data": self._snapshot_locked(full=True)}
                _replace_queue(q, resync)
        return self._rev
    def _broadcast_state_locked(self, *, full: bool = False) -> int: return self._push_event_locked("state", self._snapshot_locked(full=full))
    def _emit_tool_locked(self, turn_id: str, tool: dict[str, Any]) -> None:
        self._push_event_locked("tool", {"turn_id": turn_id, "tool": tool, "active_tool": self._active_tool, "subagents": list(self._subagents)})
    def _release_reservation_locked(self, token: str, *, emit_idle_state: bool = False) -> bool:
        if self._reservation is None or self._reservation.token != token: return False
        if (handoff := self._pending_handoff) is not None and handoff.expected_token == token:
            self._pending_handoff = None
            if not self._closing: self._res_gen += 1; self._reservation, handoff.transferred = _Reservation(handoff.next_token, self._res_gen, handoff.next_kind), True
            else: self._reservation, handoff.transferred = None, False
            handoff.done_ev.set(); return True
        self._reservation = None
        if self._active_turn is None: self._state, self._active_tool, self._subagents = "idle", "", ()
        if emit_idle_state and not self._closing: self._broadcast_state_locked(full=False)
        return True
    def _start_turn_locked(self, *, source: str, prompt: str) -> ChatTurn:
        self._turn_seq += 1; now = float(self._now_fn())
        if self._hydration_pending and self._first_turn_started_at is None: self._first_turn_started_at = now
        turn = ChatTurn(id=f"{self._server_id}-t-{self._turn_seq}", source=source, prompt=prompt, created_at=now, model=self._model)
        self._active_turn, self._state, self._active_tool, self._subagents = turn, "thinking", "", ()
        if self._reservation is not None: self._reservation.turn_id = turn.id
        self._push_event_locked("turn_start", {"turn": turn.to_dict()}); self._broadcast_state_locked(full=False); return turn
    def _acquire_control_locked(self, owned_token: str | None = None) -> str | None:
        if self._closing: raise HubClosingError("hub is closing")
        if owned_token is None:
            if self._reservation is not None: raise HubBusyError("hub is busy")
            return self._alloc_reservation_locked("control").token
        if self._reservation is None or self._reservation.token != owned_token: raise HubBusyError("reservation token mismatch")
        return None
    def snapshot(self) -> dict[str, Any]:
        with self._lock: return self._snapshot_locked(full=True)
    def subscribe(self) -> tuple[queue.Queue[dict[str, Any] | None], dict[str, Any]]:
        with self._lock:
            if self._closing: raise HubClosingError("hub is closing")
            q: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=_SUBSCRIBER_QUEUE_MAX); self._subscribers.add(q); snap = self._snapshot_locked(full=True)
        if self._meta_cache is not None and self._meta_cache.enabled:
            self._meta_cache.request_refresh(force=False, block=False)
        return q, snap
    def unsubscribe(self, q: queue.Queue[dict[str, Any] | None]) -> None:
        with self._lock: self._subscribers.discard(q)
    def active_reservation_ref(self) -> tuple[str | None, int]:
        with self._lock: return (None, -1) if (self._closing or ((res := self._reservation) is not None and res.kind == "control")) else ((res.token, res.gen) if res is not None else (None, self._res_gen))
    def reserve_voice_capture(self) -> tuple[str | None, str | None, str | None, int]:
        with self._lock:
            if self._closing: return None, "closing", None, self._res_gen
            if self._reservation is None:
                res = self._alloc_reservation_locked("voice"); self._broadcast_state_locked(full=False); return res.token, None, None, res.gen
            return (None, "control", None, self._res_gen) if self._reservation.kind == "control" else (None, self._reservation.kind, self._reservation.token, self._reservation.gen)
    def bind_voice_turn(self, token: str, cancel_ev: threading.Event, thread: threading.Thread | None = None) -> bool:
        with self._lock:
            if self._closing or (res := self._reservation) is None or res.token != token or res.pre_cancel: cancel_ev.set(); return False
            res.cancel_ev, res.thread = cancel_ev, (thread or threading.current_thread()); return True
    def set_voice_listening(self, token: str, active: bool) -> None:
        with self._lock:
            if self._reservation is not None and self._reservation.token == token and self._active_turn is None and self._state != (nxt := "listening" if active else "idle"):
                self._state = nxt; self._broadcast_state_locked(full=False)
    def release_reservation(self, token: str) -> None:
        with self._lock: self._release_reservation_locked(token, emit_idle_state=True)
    def claim_overlay_handoff(self, expected_token: str | None, expected_gen: int, *, next_kind: str = "voice", timeout: float = 5.0, cancel_event: threading.Event | None = None) -> str | None:
        if next_kind not in ("voice", "control"): raise ValueError(f"invalid handoff kind: {next_kind!r}")
        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._lock:
            if self._closing or (cancel_event is not None and cancel_event.is_set()): return None
            if self._reservation is None:
                if self._res_gen != expected_gen: return None
                res = self._alloc_reservation_locked(next_kind)
                if next_kind == "voice": self._broadcast_state_locked(full=False)
                return res.token
            if expected_token is None or self._reservation.kind == "control" or self._reservation.token != expected_token or self._pending_handoff is not None: return None
            next_tok = f"{self._server_id}-ho-{self._res_gen + 1}-{secrets.token_hex(3)}"
            handoff = _PendingHandoff(expected_token, next_tok, next_kind, threading.Event())
            self._pending_handoff, target_thread = handoff, self._reservation.thread
        try: self.cancel(target_id=expected_token)
        except HubClosingError: pass
        handoff.done_ev.wait(timeout=max(0.0, deadline - time.monotonic()))
        if target_thread is not None and target_thread is not threading.current_thread() and target_thread.ident is not None:
            target_thread.join(timeout=max(0.0, deadline - time.monotonic()))
        with self._lock:
            alive = target_thread is not None and target_thread is not threading.current_thread() and target_thread.is_alive()
            aborted = cancel_event is not None and cancel_event.is_set()
            if handoff.transferred and not self._closing and not aborted and not alive and self._reservation is not None and self._reservation.token == next_tok: return next_tok
            if self._pending_handoff is handoff: self._pending_handoff = None
            if handoff.transferred: self._release_reservation_locked(next_tok, emit_idle_state=not self._closing)
            return None
    def start_voice_turn(self, reservation_token: str, prompt: str, *, sender: AppendStreamSender | None, cancel_event: threading.Event,
                         suppressed: threading.Event, state_publish: Callable[..., bool] | None, cwd: str, mode_fn: Callable[[], str] | None) -> VoiceTurnSink:
        with self._lock:
            if self._closing: raise HubClosingError("hub is closing")
            if self._reservation is None or self._reservation.token != reservation_token: raise HubBusyError("voice reservation not held")
            if self._reservation.pre_cancel: cancel_event.set()
            self._reservation.cancel_ev = cancel_event; turn = self._start_turn_locked(source="voice", prompt=prompt)
        return VoiceTurnSink(self, turn.id, sender=sender, cancel_event=cancel_event, suppressed=suppressed, state_publish=state_publish, cwd=cwd, mode_fn=mode_fn)
    def _record_delta(self, turn_id: str, accumulated: str) -> None:
        with self._lock:
            if (turn := self._active_turn) is None or turn.id != turn_id or accumulated == turn.reply: return
            prev, turn.reply = turn.reply, accumulated
            self._push_event_locked("delta", {"turn_id": turn_id, "reply": accumulated, "delta": accumulated[len(prev) :] if accumulated.startswith(prev) else accumulated})
    def _record_tool(self, turn_id: str, act: Any) -> None:
        with self._lock:
            if (turn := self._active_turn) is not None and turn.id == turn_id and (upd := _upsert_tool(turn.tools, _tool_dict(act))) is not None: self._emit_tool_locked(turn_id, upd)
    def _handle_session_state(self, turn_id: str, info: Any) -> None:
        hydrate_cid, from_result = "", False
        with self._lock:
            if (turn := self._active_turn) is None or turn.id != turn_id: return
            st, cid = str(getattr(info, "state", "") or "thinking"), (c.strip() if isinstance(c := getattr(info, "conversation_id", None), str) and c.strip() else "")
            prev_meta = (self._state, self._conversation_id, self._active_tool, self._subagents, self._mode, self._cwd, self._model, self._permission_mode, self._skip_permissions)
            if cid:
                self._conversation_id = cid
                if self._hydration_pending and not self._hydration_inflight: self._hydration_inflight, hydrate_cid, from_result = True, cid, (st == "idle")
            if isinstance(cwd_v := getattr(info, "cwd", None), str) and cwd_v: self._cwd, self._cwd_display = cwd_v, shorten_home_path(cwd_v)
            if (mode_v := getattr(info, "mode", None)) in AGY_MODES: self._mode = mode_v
            if isinstance(mod_v := getattr(info, "model", None), str) and mod_v.strip():
                self._model = mod_v.strip()
                if not turn.model: turn.model = self._model
            if isinstance(pm_v := getattr(info, "permission_mode", None), str) and pm_v.strip(): self._permission_mode = pm_v.strip()
            if isinstance(sp_v := getattr(info, "skip_permissions", None), bool): self._skip_permissions = sp_v
            if isinstance(met_v := getattr(info, "last_turn_metrics", None), dict) and met_v: turn.metrics = dict(met_v)
            self._active_tool, self._subagents = str(getattr(info, "active_tool", "") or ""), tuple(str(s) for s in (getattr(info, "subagents", ()) or ()) if str(s))
            if st != "idle" and st in VALID_STATES: self._state = st
            if (la := getattr(info, "last_tool_activity", None)) is not None and (upd := _upsert_tool(turn.tools, _tool_dict(la))) is not None: self._emit_tool_locked(turn_id, upd)
            if (self._state, self._conversation_id, self._active_tool, self._subagents, self._mode, self._cwd, self._model, self._permission_mode, self._skip_permissions) != prev_meta: self._broadcast_state_locked(full=False)
        if hydrate_cid: self._hydrate_continue(hydrate_cid, from_result=from_result, already_inflight=True)
    def _hydrate_continue(self, discover_cid: str, *, from_result: bool, already_inflight: bool = False) -> None:
        if not discover_cid: return
        with self._lock:
            if not already_inflight:
                if not self._hydration_pending or self._hydration_inflight or self._closing: return
                self._hydration_inflight = True
            epoch, started_at, brain_root = self._reset_epoch, self._first_turn_started_at, self._brain_root
            cur_prompt = self._active_turn.prompt if self._active_turn is not None else (self._turns[-1].prompt if self._turns else "")
        try:
            prior = hydrate_transcript(discover_cid, brain_root=brain_root, max_turns=MAX_HISTORY_TURNS)
            while prior:
                last = prior[-1]
                if started_at is not None and last.created_at > 0.0 and (last.created_at >= started_at or (last.created_at >= math.floor(started_at) and cur_prompt and last.prompt == cur_prompt)): prior.pop(); continue
                if not from_result and not last.reply and last.finished_at is None and cur_prompt and last.prompt == cur_prompt: prior.pop(); continue
                break
            with self._lock:
                if self._closing or not self._hydration_pending or self._reset_epoch != epoch or self._conversation_id != discover_cid: return
                self._hydration_pending = False
                if prior: self._turns = (prior + self._turns)[-MAX_HISTORY_TURNS:]; self._broadcast_state_locked(full=True)
        finally:
            with self._lock: self._hydration_inflight = False
    def _finish_active_turn(self, turn_id: str, *, reply: str, status: str, error: str, release_token: str | None, latest_cid: str = "") -> dict[str, Any] | None:
        final_status = status if status in ("done", "cancelled", "error") else "done"
        snap = self._responder_snap()
        snap_metrics = getattr(snap, "last_turn_metrics", None) if snap is not None else None
        turn_dict = None
        with self._lock:
            if latest_cid: self._conversation_id = latest_cid
            if (turn := self._active_turn) is None or turn.id != turn_id:
                if release_token is not None: self._release_reservation_locked(release_token, emit_idle_state=True)
                return None
            self._active_tool, self._subagents = "", ()
            for tool in turn.tools:
                if tool["state"] == "running": tool["state"], tool["subagents"] = final_status, []; self._emit_tool_locked(turn_id, dict(tool, subagents=[]))
            if reply: turn.reply = reply
            if isinstance(snap_metrics, dict) and snap_metrics and turn.metrics is None: turn.metrics = dict(snap_metrics)
            if not turn.model and self._model: turn.model = self._model
            turn.status, turn.error, turn.finished_at = final_status, error, float(self._now_fn())
            self._active_turn, self._state, self._turns = None, "idle", [*self._turns, turn][-MAX_HISTORY_TURNS:]
            if release_token is not None: self._release_reservation_locked(release_token, emit_idle_state=False)
            elif self._reservation is not None: self._reservation.turn_id = None
            turn_dict = turn.to_dict(); self._push_event_locked("turn_end", {"turn": turn_dict}); self._broadcast_state_locked(full=False)
        if self._meta_cache is not None and self._meta_cache.enabled:
            self._meta_cache.request_refresh(post_turn=True)
        return turn_dict
    def _run_text_turn(self, res_token: str, turn_id: str, prompt: str, cancel_ev: threading.Event) -> None:
        state_owner, reply, status, err_msg, last_act = object(), "", "done", "", [None]
        with self._lock: hooks, cwd, mode, cid0 = self._state_hooks, self._cwd, self._mode, self._conversation_id
        if hooks is not None: hooks.claim(state_owner, "thinking", conversation_id=cid0, cwd=cwd, mode=mode, active_tool="", subagents=())
        def _on_state(info: Any) -> None:
            if cancel_ev.is_set(): return
            if (la := getattr(info, "last_tool_activity", None)) is not None: last_act[0] = la
            self._handle_session_state(turn_id, info)
            if hooks is not None: _publish_tracker_info(lambda *a, **kw: hooks.publish(state_owner, *a, **kw), info, cwd, mode)
        try:
            if cancel_ev.is_set(): raise TurnCancelledError("turn cancelled before start")
            raw = invoke_responder(self._responder, prompt, cancel_ev, on_delta=lambda a: None if cancel_ev.is_set() else self._record_delta(turn_id, a),
                                   on_activity=lambda a: None if (cancel_ev.is_set() or a is last_act[0]) else self._record_tool(turn_id, a), on_state=_on_state)
            status, reply, err_msg = ("cancelled", "", "") if cancel_ev.is_set() else (("error", "", "agent returned an empty reply") if not raw.strip() else ("done", raw, ""))
        except TurnCancelledError: status = "cancelled"
        except Exception as exc: status, err_msg = ("cancelled", "") if cancel_ev.is_set() else ("error", str(exc) or type(exc).__name__)
        finally:
            cid = self._responder_cid()
            if hooks is not None:
                try: hooks.release(state_owner, "idle", conversation_id=cid, active_tool="", subagents=())
                except Exception: pass
            self._finish_active_turn(turn_id, reply=reply, status=status, error=err_msg, release_token=res_token, latest_cid=cid)
            if cid: self._hydrate_continue(cid, from_result=True)
            with self._lock: self._active_workers.discard(threading.current_thread())
    def submit_text(self, content: str) -> dict[str, Any]:
        if not isinstance(content, str) or not content.strip(): raise ValueError("message content must not be empty")
        with self._lock:
            if self._closing: raise HubClosingError("hub is closing")
            if self._reservation is not None: raise HubBusyError("hub is busy")
            res, cancel_ev = self._alloc_reservation_locked("text"), threading.Event(); res.cancel_ev = cancel_ev
            turn = self._start_turn_locked(source="text", prompt=content); turn_dict = turn.to_dict()
            t = threading.Thread(target=self._run_text_turn, args=(res.token, turn.id, content, cancel_ev), name=f"remote-chat-{turn.id}", daemon=True)
            res.thread = t; self._active_workers.add(t); t.start()
        return turn_dict
    def _cancel_active_locked(self, target_id: str | None, *, allow_closing: bool, only_listening: bool = False):
        if not allow_closing and self._closing: raise HubClosingError("hub is closing")
        if (res := self._reservation) is None or res.kind == "control" or (target_id and target_id not in (res.turn_id, res.token)): return None
        if only_listening and not (res.kind == "voice" and self._active_turn is None and self._state == "listening"): return None
        res.pre_cancel = True
        if (allow_closing or res.kind == "text" or self._cancel_voice_fn is None) and res.cancel_ev is not None: res.cancel_ev.set()
        return res.kind, res.cancel_ev, res.token, (res.turn_id or res.token), self._cancel_voice_fn
    def cancel(self, target_id: str | None = None, *, only_listening: bool = False) -> tuple[bool, str | None]:
        with self._lock: info = self._cancel_active_locked(target_id, allow_closing=False, only_listening=bool(only_listening))
        if info is None: return False, None
        kind, cancel_ev, token, matched_id, cancel_voice_fn = info
        if kind != "text" and cancel_voice_fn is not None:
            if not cancel_voice_fn(token) and cancel_ev is not None: cancel_ev.set()
        elif cancel_ev is not None: cancel_responder_targeted(self._responder, cancel_ev)
        return True, matched_id
    def _run_control(self, owned_token: str | None, work_fn: Callable[[StateHooks | None, Callable[[str], None] | None], Any],
                     commit_locked: Callable[[Any], dict[str, Any]]) -> dict[str, Any]:
        with self._lock: ctrl_tok, hooks, on_mode = self._acquire_control_locked(owned_token), self._state_hooks, self._on_mode_change
        try:
            work_res = work_fn(hooks, on_mode)
            with self._lock:
                if ctrl_tok is not None: self._release_reservation_locked(ctrl_tok, emit_idle_state=False); ctrl_tok = None
                return commit_locked(work_res)
        finally:
            if ctrl_tok is not None:
                with self._lock: self._release_reservation_locked(ctrl_tok, emit_idle_state=True)
    def reset(self, *, owned_token: str | None = None) -> dict[str, Any]:
        def _work(hooks, _om):
            if callable(fn := getattr(self._responder, "reset", None)): fn()
            if hooks is not None: hooks.publish_idle_meta(conversation_id="", active_tool="", subagents=())
        def _commit(_res):
            self._turns.clear(); self._active_turn, self._conversation_id, self._state, self._active_tool, self._subagents = None, "", "idle", "", ()
            self._reset_epoch += 1; self._hydration_pending, self._first_turn_started_at = False, None
            self._push_event_locked("reset", {"conversation_id": "", "mode": self._mode, "state": "idle"})
            return {"ok": True, "rev": self._broadcast_state_locked(full=True), "state": "idle", "conversation_id": ""}
        return self._run_control(owned_token, _work, _commit)
    def set_mode(self, mode: str) -> dict[str, Any]:
        if not isinstance(mode, str) or mode not in AGY_MODES: raise ValueError(f"invalid agy mode {mode!r}")
        def _work(hooks, on_mode):
            if callable(fn := getattr(self._responder, "set_mode", None)):
                try: cid = str(getattr(fn(mode), "conversation_id", None) or "").strip()
                except SessionBusyError as err: raise HubBusyError(str(err)) from None
            else: cid = self._responder_cid()
            if hooks is not None: hooks.publish_idle_meta(mode=mode, conversation_id=cid)
            if callable(on_mode): on_mode(mode)
            return cid
        def _commit(cid):
            self._mode = mode; self._conversation_id = cid or self._conversation_id
            return {"ok": True, "rev": self._broadcast_state_locked(full=False), "mode": mode, "conversation_id": self._conversation_id}
        return self._run_control(None, _work, _commit)
    def set_model(self, model: str) -> dict[str, Any]:
        clean = validate_model_id(model)
        def _work(_hooks, _om):
            if callable(fn := getattr(self._responder, "set_model", None)):
                try:
                    info = fn(clean)
                    return str(getattr(info, "conversation_id", None) or "").strip(), str(getattr(info, "model", None) or "").strip()
                except SessionBusyError as err: raise HubBusyError(str(err)) from None
            return self._responder_cid(), (clean or "")
        def _commit(res):
            cid, eff_model = res
            self._model, self._conversation_id = eff_model, (cid or self._conversation_id)
            return {"ok": True, "rev": self._broadcast_state_locked(full=False), "model": self._model, "conversation_id": self._conversation_id}
        return self._run_control(None, _work, _commit)
    def refresh_usage(self, *, force: bool = True) -> dict[str, Any]:
        with self._lock:
            if self._closing: raise HubClosingError("hub is closing")
            cache = self._meta_cache
        if cache is not None and cache.enabled:
            models, usage = cache.request_refresh(force=force, block=True)
            with self._lock:
                if self._closing: raise HubClosingError("hub is closing")
                self._models, self._usage = [dict(m) for m in models], json.loads(json.dumps(usage))
                rev = self._broadcast_state_locked(full=False)
                return {"ok": True, "rev": rev, "usage": json.loads(json.dumps(self._usage)), "models": [dict(m) for m in self._models]}
        with self._lock:
            return {"ok": True, "rev": self._rev, "usage": json.loads(json.dumps(self._usage)), "models": [dict(m) for m in self._models]}
    def begin_close(self) -> None:
        with self._lock:
            if self._closing: return
            self._closing = True
            cache = self._meta_cache
            if self._pending_handoff is not None: self._pending_handoff.transferred = False; self._pending_handoff.done_ev.set(); self._pending_handoff = None
            for q in list(self._subscribers): _replace_queue(q, None)
        if cache is not None: cache.close()
    def signal_cancel(self) -> None:
        with self._lock: info = self._cancel_active_locked(None, allow_closing=True)
        if info is not None and (info[0] == "text" or info[4] is None) and info[1] is not None: cancel_responder_targeted(self._responder, info[1])
    def join_workers(self, deadline: float) -> None:
        with self._lock: workers = list(self._active_workers)
        for t in workers:
            if t is not threading.current_thread() and t.ident is not None: t.join(timeout=max(0.0, deadline - time.monotonic()))
