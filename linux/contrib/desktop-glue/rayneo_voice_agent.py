#!/usr/bin/env python3
r"""Two-way voice coding-agent loop for RayNeo iO glasses (``0x0d`` native AI) + companion UI.

Pipeline: "Hey RayNeo" or Smart Crown wake (``GET /v1/assistant/native``)
-> ``POST /v1/assistant/native/start`` + PipeWire ``openrayneo.channel1`` PCM
-> local CUDA ``faster-whisper`` or loopback HTTP STT (e.g. ``Qwen3-ASR``) -> immediate ``POST /v1/assistant/native/asr``
-> persistent ``agy-stream`` (or ``oneshot`` CLI) with single ``Thinking...`` cue,
tool/subagent status lines, and append-only deltas -> ``POST /v1/assistant/native/reply``
-> automatic ``next_round`` listening or spoken "bye"/"done" to dismiss via
``POST /v1/assistant/native/exit`` (``0x0d type=7``).
"""

from __future__ import annotations

import argparse, os, shlex, signal, sys, threading, time
from typing import Callable

_GLUE_DIR = os.path.dirname(os.path.abspath(__file__))
if _GLUE_DIR not in sys.path:
    sys.path.insert(0, _GLUE_DIR)

from agy_session import AGY_MODES, AgySession, DEFAULT_AGY_MODE, DEFAULT_AGY_TIMEOUT_S  # noqa: E402
from crown_cancel import (  # noqa: E402
    CrownCancelTracker, begin_crown_inference, complete_crown_button_cancel, event_received_at,
    finish_crown_inference, handle_voice_exit, post_crown_cancelled, sync_voice_snapshot,
    try_consume_crown_button_wake,
)
from dictate_backends import PipeWireRecorder, WhisperTranscriber  # noqa: E402
from rayneo_dictate import (  # noqa: E402
    BRIDGE_ERRORS, BridgeClient, DEFAULT_BASE_URL, POLL_INTERVAL_S, _read_token,
    is_timeout, validate_loopback_url,
)
from remote_chat_hub import (  # noqa: E402
    HubBusyError, HubClosingError, RemoteChatHub, cancel_responder_targeted, format_stream_voice_prompt,
)
from remote_state import RemoteStateTracker, VALID_STATES  # noqa: E402
from remote_ui_server import (  # noqa: E402
    RemoteUIServer, activate_companion_ui, add_ui_flags, prepare_companion_ui,
    shutdown_companion_ui, validate_ui_args,
)
from turn_detector import describe_endpoint_status  # noqa: E402
from voice_agent_responder import (  # noqa: E402
    AGENT_POLL_S, AGENT_PRESETS, AgentCommandError, AgentResponder, AgentTimeoutError,
    DEFAULT_AGENT_TIMEOUT_S, DEFAULT_HUD_SYSTEM_PROMPT, DISMISS_PHRASES, MAX_REPLY_CHARS,
    THINKING_TEXT, TurnCancelledError, VOICE_TURN_HINT, clip_reply, format_prompt,
    is_dismiss_phrase, is_end_conversation_phrase, resolve_agent_argv,
)
from voice_remote_helpers import (  # noqa: E402
    BACKENDS, AppendStreamSender, PostOutcome, VoiceBridgeClient, build_cli_io,
    build_voice_parser, captions_active, capture_and_transcribe, classify_meta_command,
    close_optional, echo_native_asr, exit_native_safe, format_status_reply,
    invoke_responder, post_reply_outcome, resolve_backend, resolve_cwd,
    run_voice_loop, stop_native_safe, validate_voice_args,
)

DEFAULT_MAX_HISTORY, DEFAULT_HISTORY_TTL_S = 6, 600.0
DEFAULT_NO_SPEECH_S, DEFAULT_SILENCE_S, STREAM_UPDATE_INTERVAL_S = 6.0, 0.7, 0.30

__all__ = [
    "AGENT_POLL_S", "AGENT_PRESETS", "AGY_MODES", "AgentCommandError", "AgentResponder",
    "AgentTimeoutError", "AgySession", "AppendStreamSender", "BACKENDS",
    "DEFAULT_AGENT_TIMEOUT_S", "DEFAULT_AGY_MODE", "DEFAULT_AGY_TIMEOUT_S",
    "DEFAULT_HUD_SYSTEM_PROMPT", "DEFAULT_MAX_HISTORY", "DISMISS_PHRASES",
    "MAX_REPLY_CHARS", "RemoteChatHub", "RemoteStateTracker", "RemoteUIServer",
    "THINKING_TEXT", "TurnCancelledError", "VOICE_TURN_HINT", "VoiceAgent",
    "VoiceBridgeClient", "build_parser", "classify_meta_command", "clip_reply",
    "format_prompt", "is_dismiss_phrase", "main", "resolve_agent_argv",
    "resolve_backend", "resolve_cwd", "run_loop", "run_voice_agent_cli",
]


def _log(message: str) -> None: print(f"[rayneo_voice_agent] {message}", file=sys.stderr, flush=True)


class VoiceAgent:
    """Drives one ``0x0d`` voice turn at a time with streaming, meta-commands, and shared chat hub."""

    def __init__(
        self, client: VoiceBridgeClient, recorder, transcriber, responder,
        native_duration: int = 60, max_reply_chars: int = MAX_REPLY_CHARS,
        max_history: int = DEFAULT_MAX_HISTORY, system_prompt: str = "",
        next_round_mode: str = "follow-up", history_ttl_s: float = 0.0,
        show_thinking: bool = False, stream_replies: bool = False,
        dismiss_on_empty: bool = False, dismiss_empty_follow_up: bool = False,
        enable_voice_dismiss: bool = False, enable_crown_cancel: bool = True,
        follow_up_recorder=None, monotonic: Callable[[], float] = time.monotonic,
        wall_time: Callable[[], float] = time.time,
        state_tracker: RemoteStateTracker | None = None,
        enable_meta_commands: bool = False, cwd: str = "", mode: str = "",
        chat_hub: RemoteChatHub | None = None,
    ):
        self.client, self.recorder, self.transcriber, self.responder = client, recorder, transcriber, responder
        self.follow_up_recorder = follow_up_recorder if follow_up_recorder is not None else recorder
        self.native_duration, self.max_reply_chars = native_duration, max_reply_chars
        self.max_history, self.system_prompt, self.next_round_mode = max_history, system_prompt, next_round_mode
        self.history_ttl_s, self._monotonic, self._wall_time = max(0.0, float(history_ttl_s)), monotonic, wall_time
        self.show_thinking, self.stream_replies = bool(show_thinking), bool(stream_replies)
        self.dismiss_on_empty, self.dismiss_empty_follow_up = bool(dismiss_on_empty), bool(dismiss_empty_follow_up)
        self.enable_voice_dismiss, self.enable_crown_cancel = bool(enable_voice_dismiss), bool(enable_crown_cancel)
        self.state_tracker, self.enable_meta_commands = state_tracker, bool(enable_meta_commands)
        self.cwd, self.mode, self.chat_hub = cwd or os.getcwd(), mode, chat_hub
        self._lock, self._state_lock, self._state_owner = threading.Lock(), threading.Lock(), None
        self._thread: threading.Thread | None = None
        self._stop_event = self._cancel_event = self._reply_suppressed = self._browser_cancel_ev = None
        self._crown_cancel, self._crown_cancel_event = CrownCancelTracker(enable_crown_cancel), None
        self._shutdown_event = threading.Event()
        self._wake_id, self._hub_res_token = None, None
        self._capturing, self._in_responder, self._last_turn_at = False, False, None
        self._overlay_thread: threading.Thread | None = None
        self._overlay_wake_id = self._overlay_stop = self._overlay_cancel = None
        self._history: list[tuple[str, str]] = []
        self.last_transcript, self.last_reply = "", ""

    @property
    def busy(self) -> bool: return self._thread is not None and self._thread.is_alive()
    @property
    def _overlay_busy(self) -> bool: return self._overlay_thread is not None and self._overlay_thread.is_alive()
    @property
    def history(self) -> list[tuple[str, str]]:
        with self._lock: return list(self._history)
    def _current_mode(self) -> str: return getattr(self.responder, "mode", "") or self.mode
    def on_mode_change(self, mode: str) -> None: self.mode = mode

    def _cancel_locked_target(self) -> tuple[bool, threading.Event | None]:
        for ev in (self._stop_event, self._cancel_event):
            if ev is not None: ev.set()
        return self._in_responder, self._cancel_event
    def _cancel_locked(self) -> bool: return self._cancel_locked_target()[0]
    def _cancel_overlay_locked(self) -> None:
        for ev in (self._overlay_stop, self._overlay_cancel):
            if ev is not None: ev.set()
    def _cancel_responder_safe(self, cancel_event: threading.Event | None = None) -> None:
        cancel_responder_targeted(self.responder, cancel_event)

    def _clear_primary_locked(self, wake_id: str, hub_token: str | None) -> None:
        if self._wake_id == wake_id:
            self._wake_id = self._stop_event = self._cancel_event = self._reply_suppressed = self._browser_cancel_ev = None
            self._capturing = False
            if self._hub_res_token == hub_token: self._hub_res_token = None

    def cancel_voice_turn(self, expected_token: str | None = None) -> bool:
        with self._lock:
            if (expected_token is not None and self._hub_res_token != expected_token) or not self.busy: return False
            if self._browser_cancel_ev is not None: self._browser_cancel_ev.set()
            need_cancel, cancel_ev = self._cancel_locked_target()
        if need_cancel: self._cancel_responder_safe(cancel_event=cancel_ev)
        return True

    def _cancel_primary_and_wait(self, *, expected_wake_id: str | None = None) -> bool:
        with self._lock:
            if expected_wake_id is not None and self._wake_id != expected_wake_id: return True
            need_cancel, cancel_ev = self._cancel_locked_target()
            primary = self._thread
        if need_cancel: self._cancel_responder_safe(cancel_event=cancel_ev)
        if primary is not None and primary is not threading.current_thread():
            primary.join(timeout=5.0); return not primary.is_alive()
        return True

    def _captions_active(self) -> bool: return captions_active(self.client)
    def _claim_state_owner(self, owner: object, state: str, **kwargs) -> bool:
        if self.state_tracker is None: return False
        with self._state_lock: self._state_owner = owner; return self.state_tracker.update(state, **kwargs)
    def _publish_state(self, owner: object, state: str | None = None, **kwargs) -> bool:
        if self.state_tracker is None: return False
        with self._state_lock: return False if self._state_owner is not owner else self.state_tracker.update(state, **kwargs)
    def _release_state_owner(self, owner: object, state: str = "idle", **kwargs) -> bool:
        if self.state_tracker is None: return False
        with self._state_lock:
            if self._state_owner is not owner: return False
            ok = self.state_tracker.update(state, **kwargs); self._state_owner = None; return ok
    def _publish_idle_meta(self, **kwargs) -> bool:
        if self.state_tracker is None: return False
        with self._state_lock:
            return False if self._state_owner is not None else self.state_tracker.update("idle", **{"active_tool": "", "subagents": (), **kwargs})
    def _ensure_idle_state(self, *, force: bool = False) -> None:
        if self.state_tracker is None: return
        with self._state_lock:
            if self._state_owner is None and (force or self.state_tracker.current_state.state != "idle"):
                self.state_tracker.update("idle", conversation_id=self._responder_cid(), active_tool="", subagents=())
    def _responder_cid(self) -> str | None:
        return (getattr(snap_fn(), "conversation_id", None) or "") if callable(snap_fn := getattr(self.responder, "snapshot", None)) else None
    def _exit_native(self, wake_id: str | None) -> None: exit_native_safe(self.client, wake_id, _log)
    def _stop_native(self, wake_id: str) -> None: stop_native_safe(self.client, wake_id, _log)
    def on_exit(self, event: dict) -> None: handle_voice_exit(self, event)
    def sync_snapshot(self, snapshot: dict) -> None: sync_voice_snapshot(self, snapshot)

    def _start_native_capture(self, wake_id: str) -> None:
        try: self.client.start_native_assistant(wake_id, duration=self.native_duration)
        except BRIDGE_ERRORS as error:
            if is_timeout(error) and not isinstance(self.client, BridgeClient): self._stop_native(wake_id)
            raise

    def _spawn_overlay_locked(self, wake_id: str, kind: str, wake_ts: float | None, target_token: str | None, target_gen: int) -> None:
        self._start_native_capture(wake_id)
        if self._reply_suppressed is not None: self._reply_suppressed.set()
        ov_stop, ov_cancel = threading.Event(), threading.Event()
        self._overlay_wake_id, self._overlay_stop, self._overlay_cancel = wake_id, ov_stop, ov_cancel
        self._overlay_thread = threading.Thread(
            target=self._run_overlay_turn, args=(wake_id, kind, ov_stop, ov_cancel, wake_ts, target_token, target_gen),
            name="rayneo-voice-overlay", daemon=True,
        )
        self._overlay_thread.start()

    def start_turn(self, event: dict) -> bool:
        wake_id, kind = event.get("wakeID"), event.get("kind") or "wake"
        dismiss_id, need_cancel, cancel_ev = None, False, None
        with self._lock:
            if not wake_id: return False
            if kind == "next_round" and self.next_round_mode == "hold": return True
            if kind == "next_round" and self.next_round_mode == "dismiss":
                self._cancel_overlay_locked()
                if not (self._reply_suppressed is not None and self._reply_suppressed.is_set()):
                    need_cancel, cancel_ev = self._cancel_locked_target(); self._wake_id = None
                dismiss_id = wake_id
        if dismiss_id is not None:
            if need_cancel: self._cancel_responder_safe(cancel_event=cancel_ev)
            self._exit_native(dismiss_id); return True
        is_busy, busy_cancel, busy_ev, crown_btn, crown_src = False, False, None, False, None
        wake_ts, hub = event_received_at(event), self.chat_hub
        with self._lock:
            crown_btn, crown_src = try_consume_crown_button_wake(self, event)
            if crown_btn: pass
            elif self.busy:
                if self._wake_id != wake_id and self.enable_meta_commands and not self._capturing and not self._overlay_busy:
                    ov_tok, ov_gen = hub.active_reservation_ref() if hub is not None else (None, 0)
                    self._spawn_overlay_locked(wake_id, kind, wake_ts, ov_tok, ov_gen); return True
                if self._overlay_busy:
                    if self._overlay_wake_id != wake_id: self._cancel_overlay_locked()
                    return False
                if self._wake_id != wake_id: busy_cancel, busy_ev = self._cancel_locked_target()
                is_busy = True
            elif self._overlay_busy:
                if self._overlay_wake_id != wake_id: self._cancel_overlay_locked()
                return False
            else:
                res_tok: str | None = None
                if hub is not None:
                    res_tok, blk_kind, blk_tok, blk_gen = hub.reserve_voice_capture()
                    if res_tok is None:
                        if blk_kind == "text" and self.enable_meta_commands and not self._capturing:
                            self._spawn_overlay_locked(wake_id, kind, wake_ts, blk_tok, blk_gen); return True
                        return False
                now = self._monotonic()
                if kind == "wake" and (self.history_ttl_s <= 0.0 or self._last_turn_at is None or (now - self._last_turn_at) > self.history_ttl_s):
                    self._history.clear()
                history_snapshot = list(self._history)
                try: self._start_native_capture(wake_id)
                except BaseException:
                    if hub is not None and res_tok is not None: hub.release_reservation(res_tok)
                    raise
                stop_ev, cancel_ev, suppressed, br_ev = threading.Event(), threading.Event(), threading.Event(), threading.Event()
                self._wake_id, self._hub_res_token, self._browser_cancel_ev = wake_id, res_tok, br_ev
                self._stop_event, self._cancel_event, self._reply_suppressed, self._capturing = stop_ev, cancel_ev, suppressed, True
                self._crown_cancel.on_turn_start(wake_id, wake_ts, now)
                t = threading.Thread(
                    target=self._run_turn, args=(wake_id, kind, stop_ev, cancel_ev, suppressed, history_snapshot, res_tok, br_ev),
                    name="rayneo-voice-turn", daemon=True,
                )
                if hub is not None and res_tok is not None and not hub.bind_voice_turn(res_tok, cancel_ev, t): br_ev.set()
                self._thread = t; t.start()
        if crown_btn: return complete_crown_button_cancel(self, wake_id, crown_src, _log)
        if is_busy:
            if busy_cancel: self._cancel_responder_safe(cancel_event=busy_ev)
            return False
        return True

    def stop(self, wait: bool = True, timeout: float | None = None, *, close_resources: bool = True) -> None:
        self._shutdown_event.set()
        with self._lock:
            self._crown_cancel.reset_for_stop()
            if self._crown_cancel_event is not None: self._crown_cancel_event.clear()
            self._cancel_overlay_locked()
            need_cancel, cancel_ev = self._cancel_locked_target()
            thread, ov_thread = self._thread, self._overlay_thread
        if need_cancel: self._cancel_responder_safe(cancel_event=cancel_ev)
        if wait:
            for t in (ov_thread, thread):
                if t is not None and t is not threading.current_thread(): t.join(timeout)
        if not close_resources: return
        close_optional(self.responder)
        if self.state_tracker is not None:
            with self._state_lock: self._state_owner = None; self.state_tracker.close()

    def wait(self, timeout: float | None = None) -> None:
        for t in (self._overlay_thread, self._thread):
            if t is not None and t is not threading.current_thread(): t.join(timeout)

    def _post_reply_outcome(
        self, wake_id: str, text: str, query: str, cancel_event: threading.Event,
        final: bool = True, suppressed: threading.Event | None = None,
    ) -> PostOutcome:
        return post_reply_outcome(self.client, wake_id, text, query, cancel_event, final=final, suppressed=suppressed, log_fn=_log)

    def _post_error(
        self, wake_id: str, msg: str, query: str, cancel_event: threading.Event, suppressed: threading.Event | None = None,
    ) -> PostOutcome:
        cap = min(self.max_reply_chars, MAX_REPLY_CHARS)
        return self._post_reply_outcome(wake_id, clip_reply(f"Error: {msg}", cap), clip_reply(query, cap), cancel_event, suppressed=suppressed)

    def _build_prompt(self, transcript: str, history_snapshot: list[tuple[str, str]]) -> str:
        if getattr(self.responder, "manages_history", False):
            return format_stream_voice_prompt(
                transcript, self.system_prompt,
                needs_initial_system_prompt=bool(getattr(self.responder, "needs_initial_system_prompt", False)),
            )
        return format_prompt(transcript, history_snapshot, self.system_prompt)

    def _reset_session(self, turn_token: object | None, hub_token: str | None) -> None:
        with self._lock: self._history.clear(); self._last_turn_at = None
        if self.chat_hub is not None and hub_token is not None:
            self.chat_hub.reset(owned_token=hub_token)
            if turn_token is not None: self._publish_state(turn_token, "idle", conversation_id="", active_tool="", subagents=())
            return
        if callable(reset_fn := getattr(self.responder, "reset", None)): reset_fn()
        if turn_token is not None: self._publish_state(turn_token, "idle", conversation_id="", active_tool="", subagents=())
        else: self._ensure_idle_state(force=True)

    def _handle_meta_command(
        self, wake_id: str, turn_token: object | None, meta_cmd: str, transcript: str,
        cancel_event: threading.Event, *, hub_token: str | None = None, is_overlay: bool = False,
    ) -> None:
        if meta_cmd == "reset":
            self._reset_session(turn_token, hub_token); raw_reply = "Started new chat."
        elif meta_cmd == "status":
            raw_reply = format_status_reply(self.responder, self.cwd, self._current_mode())
        else:
            if not (is_overlay and self.chat_hub is not None): self._cancel_responder_safe()
            if turn_token is not None:
                self._publish_state(turn_token, "idle", conversation_id=self._responder_cid(), active_tool="", subagents=())
            raw_reply = "Cancelled."
        reply_text = clip_reply(raw_reply, min(self.max_reply_chars, MAX_REPLY_CHARS))
        if self._post_reply_outcome(wake_id, reply_text, transcript, cancel_event, final=True) == "ok":
            self.last_reply = reply_text; _log(f"meta {meta_cmd}: {reply_text!r}")

    def _prepare_turn(
        self, wake_id: str, kind: str, stop_event: threading.Event, cancel_event: threading.Event, *, overlay: bool,
    ) -> tuple[str | None, str | None, bool]:
        """Record, transcribe, handle empty/voice-dismiss, and echo ASR; returns ``(transcript, meta_cmd, capture_stopped)``."""
        recorder = self.follow_up_recorder if kind == "next_round" else self.recorder
        relisten_s = float(self.native_duration) if isinstance(recorder, PipeWireRecorder) else 0.0
        transcript, capture_stopped = capture_and_transcribe(
            self.client, recorder, self.transcriber, wake_id, stop_event, cancel_event, self._post_error, _log,
            relisten_budget_s=relisten_s, monotonic=self._monotonic,
        )
        if transcript is None: return None, None, capture_stopped
        if not transcript:
            if self.dismiss_on_empty and (kind != "next_round" or self.dismiss_empty_follow_up):
                _log(f"no speech on {kind}; closing native assistant"); self._exit_native(wake_id); return None, None, True
            return None, None, False
        self.last_transcript = transcript
        _log(f"{kind} heard{' (overlay)' if overlay else ''}: {transcript!r}")
        meta_cmd = classify_meta_command(transcript) if (overlay or self.enable_meta_commands) else None
        if meta_cmd is None and self.enable_voice_dismiss and is_end_conversation_phrase(transcript):
            _log(f"voice end conversation phrase {transcript!r}; closing native assistant")
            return transcript, "end_conversation", True
        if meta_cmd is None and self.enable_voice_dismiss and is_dismiss_phrase(transcript):
            _log(f"voice dismiss phrase {transcript!r}; closing native assistant")
            if overlay: self._cancel_primary_and_wait()
            else:
                with self._lock: self._history.clear(); self._last_turn_at = None
            self._exit_native(wake_id); return None, None, True
        if not echo_native_asr(self.client, wake_id, transcript, cancel_event, self._post_error, _log): return None, None, True
        return transcript, meta_cmd, True

    def _execute_inference(
        self, wake_id: str, turn_token: object, transcript: str, cancel_event: threading.Event,
        suppressed: threading.Event, history_snapshot: list[tuple[str, str]], *,
        hub_token: str | None = None, browser_cancel_ev: threading.Event | None = None,
    ) -> None:
        if (crown_cancel_ev := begin_crown_inference(self, wake_id, cancel_event)) is None: return
        sender = AppendStreamSender(
            lambda chunk, final=True: self._post_reply_outcome(wake_id, chunk, transcript, cancel_event, final=final, suppressed=suppressed),
            max_reply_chars=self.max_reply_chars, show_thinking=self.show_thinking,
            stream_replies=self.stream_replies, stream_interval_s=STREAM_UPDATE_INTERVAL_S, monotonic=self._monotonic,
        )
        sink = None
        if self.chat_hub is not None and hub_token is not None:
            try:
                sink = self.chat_hub.start_voice_turn(
                    hub_token, transcript, sender=sender, cancel_event=cancel_event, suppressed=suppressed,
                    state_publish=(lambda st=None, **kw: self._publish_state(turn_token, st, **kw)) if self.state_tracker is not None else None,
                    cwd=self.cwd, mode_fn=self._current_mode,
                )
            except (HubBusyError, HubClosingError):
                finish_crown_inference(self, wake_id, crown_cancel_ev, suppressed); return
        def _on_activity(act) -> None:
            if not cancel_event.is_set() and not suppressed.is_set() and getattr(act, "is_active", True) and (line := getattr(act, "hud_line", "")):
                sender.send_status(line)
        def _on_state(info) -> None:
            if cancel_event.is_set(): return
            st, cid = getattr(info, "state", None) or "thinking", getattr(info, "conversation_id", None)
            self._publish_state(
                turn_token, st if st in VALID_STATES else "thinking", conversation_id=(cid if cid is not None else ""),
                cwd=getattr(info, "cwd", None) or self.cwd, mode=getattr(info, "mode", None) or self._current_mode(),
                active_tool=getattr(info, "active_tool", "") or "", subagents=getattr(info, "subagents", ()) or (),
            )
        raw_answer, resp_err, should_post_cancel = None, None, False
        try:
            self._publish_state(turn_token, "thinking", active_tool="", subagents=())
            sender.send_thinking()
            if cancel_event.is_set(): raise TurnCancelledError("turn cancelled before inference")
            prompt = self._build_prompt(transcript, history_snapshot)
            if cancel_event.is_set(): raise TurnCancelledError("turn cancelled before inference")
            raw_answer = invoke_responder(
                self.responder, prompt, cancel_event,
                on_delta=(sink.on_delta if sink is not None else (sender.on_delta if self.stream_replies else None)),
                on_activity=(sink.on_activity if sink is not None else (_on_activity if self.stream_replies else None)),
                on_state=(sink.on_state if sink is not None else (_on_state if self.state_tracker is not None else None)),
            )
        except TurnCancelledError: pass
        except Exception as error: resp_err = error
        finally: should_post_cancel = finish_crown_inference(self, wake_id, crown_cancel_ev, suppressed)
        if should_post_cancel:
            if sink is not None: sink.finish(status="cancelled")
            post_crown_cancelled(self, wake_id, transcript, has_emitted=sender.has_emitted, suppressed=suppressed, log_fn=_log, reason="crown click"); return
        def _finish_cancelled() -> None:
            if sink is not None: sink.finish(status="cancelled")
            if browser_cancel_ev is not None and browser_cancel_ev.is_set() and not suppressed.is_set() and not self._shutdown_event.is_set():
                if sender.has_emitted:
                    post_crown_cancelled(self, wake_id, transcript, has_emitted=True, suppressed=suppressed, log_fn=_log, reason="browser cancel")
                else: self._exit_native(wake_id)
        if cancel_event.is_set(): _finish_cancelled(); return
        err_msg = (str(resp_err) or type(resp_err).__name__) if resp_err is not None else ("" if (raw_answer or "").strip() else "agent returned an empty reply")
        if err_msg:
            if resp_err is not None: _log(f"agent failed for {wake_id}: {resp_err}")
            if self._post_error(wake_id, err_msg, transcript, cancel_event, suppressed=suppressed) == "rejected" and cancel_event.is_set():
                _finish_cancelled(); return
            if sink is not None: sink.finish(status="error", error=err_msg)
            return
        answer, posted_ok = sender.send_final(raw_answer)
        if not posted_ok and cancel_event.is_set(): _finish_cancelled(); return
        if sink is not None: sink.finish(reply=raw_answer, status="done")
        if posted_ok:
            self.last_reply = answer; _log(f"replied ({len(answer)} chars)")
            with self._lock:
                if not cancel_event.is_set():
                    self._last_turn_at = self._monotonic()
                    self._history = ([*self._history, (transcript, answer)][-self.max_history:] if self.max_history > 0 else [])

    def _run_turn(
        self, wake_id: str, kind: str, stop_event: threading.Event, cancel_event: threading.Event,
        suppressed: threading.Event, history_snapshot: list[tuple[str, str]], hub_token: str | None = None,
        browser_cancel_ev: threading.Event | None = None,
    ) -> None:
        capture_stopped, turn_token, hub = False, object(), self.chat_hub
        self._claim_state_owner(turn_token, "listening", cwd=self.cwd, mode=self._current_mode(), active_tool="", subagents=())
        if hub is not None and hub_token is not None: hub.set_voice_listening(hub_token, True)
        try:
            transcript, meta_cmd, capture_stopped = self._prepare_turn(wake_id, kind, stop_event, cancel_event, overlay=False)
            if transcript is None:
                if browser_cancel_ev is not None and browser_cancel_ev.is_set() and not self._shutdown_event.is_set(): self._exit_native(wake_id)
                return
            if meta_cmd == "end_conversation":
                self._reset_session(turn_token, hub_token); self._exit_native(wake_id); return
            if meta_cmd is not None:
                self._handle_meta_command(wake_id, turn_token, meta_cmd, transcript, cancel_event, hub_token=hub_token); return
            self._execute_inference(wake_id, turn_token, transcript, cancel_event, suppressed, history_snapshot, hub_token=hub_token, browser_cancel_ev=browser_cancel_ev)
        except Exception as error: _log(f"voice turn failed: {error}")
        finally:
            if not capture_stopped: self._stop_native(wake_id)
            self._release_state_owner(turn_token, "idle", conversation_id=self._responder_cid(), active_tool="", subagents=())
            with self._lock: self._clear_primary_locked(wake_id, hub_token)
            if hub is not None and hub_token is not None: hub.release_reservation(hub_token)

    def _run_overlay_turn(
        self, wake_id: str, kind: str, stop_event: threading.Event, cancel_event: threading.Event,
        wake_ts: float | None = None, target_hub_token: str | None = None, target_hub_gen: int = 0,
    ) -> None:
        """Capture a wake while voice or typed ``agy`` works so ``status`` inspects live tools without killing them."""
        capture_stopped, promoted, turn_token, ov_hub_token, hub = False, False, None, None, self.chat_hub
        try:
            transcript, meta_cmd, capture_stopped = self._prepare_turn(wake_id, kind, stop_event, cancel_event, overlay=True)
            if transcript is None: return
            if meta_cmd == "status":
                self._handle_meta_command(wake_id, None, "status", transcript, cancel_event, is_overlay=True); return
            if cancel_event.is_set(): return
            if hub is not None:
                next_kind = "control" if meta_cmd in ("cancel", "reset", "end_conversation") else "voice"
                ov_hub_token = hub.claim_overlay_handoff(target_hub_token, target_hub_gen, next_kind=next_kind, timeout=5.0, cancel_event=cancel_event)
                if ov_hub_token is None:
                    _log(f"overlay {wake_id} handoff rejected or timed out; aborting"); self._exit_native(wake_id); return
            elif not self._cancel_primary_and_wait():
                _log(f"overlay {wake_id} primary cancel timed out; aborting"); self._exit_native(wake_id); return
            if cancel_event.is_set(): return
            if meta_cmd == "end_conversation":
                self._reset_session(None, ov_hub_token); self._exit_native(wake_id); return
            turn_token = object()
            self._claim_state_owner(turn_token, "thinking", cwd=self.cwd, mode=self._current_mode(), active_tool="", subagents=())
            if meta_cmd is not None:
                self._handle_meta_command(wake_id, turn_token, meta_cmd, transcript, cancel_event, hub_token=ov_hub_token, is_overlay=True); return
            if hub is not None and ov_hub_token is not None and not hub.bind_voice_turn(ov_hub_token, cancel_event, threading.current_thread()): return
            with self._lock:
                suppressed, br_ev = threading.Event(), threading.Event()
                self._thread, self._wake_id, self._hub_res_token, self._browser_cancel_ev = threading.current_thread(), wake_id, ov_hub_token, br_ev
                self._stop_event, self._cancel_event, self._reply_suppressed, self._capturing = stop_event, cancel_event, suppressed, False
                self._overlay_thread = self._overlay_wake_id = self._overlay_stop = self._overlay_cancel = None
                self._crown_cancel.on_turn_start(wake_id, wake_ts, self._monotonic())
                history_snapshot, promoted = list(self._history), True
            self._execute_inference(wake_id, turn_token, transcript, cancel_event, suppressed, history_snapshot, hub_token=ov_hub_token, browser_cancel_ev=br_ev)
        except Exception as error: _log(f"voice overlay turn failed: {error}")
        finally:
            if not capture_stopped: self._stop_native(wake_id)
            if turn_token is not None:
                self._release_state_owner(turn_token, "idle", conversation_id=self._responder_cid(), active_tool="", subagents=())
            with self._lock:
                if promoted: self._clear_primary_locked(wake_id, ov_hub_token)
                if self._overlay_wake_id == wake_id:
                    self._overlay_wake_id = self._overlay_stop = self._overlay_cancel = None
            if hub is not None and ov_hub_token is not None: hub.release_reservation(ov_hub_token)


def run_loop(
    agent: VoiceAgent, client: VoiceBridgeClient, stop_event: threading.Event | None = None,
    interval_s: float = POLL_INTERVAL_S, on_ready: Callable[[], None] | None = None,
) -> None:
    run_voice_loop(agent, client, stop_event=stop_event, interval_s=interval_s, on_ready=on_ready, log_fn=_log)


def build_parser(env: dict | None = None) -> argparse.ArgumentParser:
    parser = build_voice_parser(
        env, default_base_url=DEFAULT_BASE_URL, default_max_history=DEFAULT_MAX_HISTORY,
        default_history_ttl_s=DEFAULT_HISTORY_TTL_S, default_no_speech_s=DEFAULT_NO_SPEECH_S,
        default_silence_s=DEFAULT_SILENCE_S, poll_interval_s=POLL_INTERVAL_S,
    )
    add_ui_flags(parser, env=env); return parser


def run_voice_agent_cli(
    argv: list[str] | None = None, *,
    recorder_factory=None, transcriber_factory=None, client_factory=None,
    stop_event: threading.Event | None = None, on_ready: Callable[[], None] | None = None,
) -> int:
    parser = build_parser(); args = parser.parse_args(argv)
    backend, timeout_s, cwd, agent_argv = validate_voice_args(parser, args)
    validate_ui_args(parser, args, backend)
    os.environ.pop("OPENRAYNEO_UI_TOKEN", None)
    client, transcriber, recorder, follow_up_recorder = build_cli_io(
        parser, args, validate_url=validate_loopback_url, read_token=_read_token,
        client_cls=VoiceBridgeClient, transcriber_cls=WhisperTranscriber, recorder_cls=PipeWireRecorder,
        client_factory=client_factory, transcriber_factory=transcriber_factory, recorder_factory=recorder_factory, log_fn=_log,
    )
    ep_status = describe_endpoint_status(args, recorder)
    responder = state_tracker = agent = staged_ui = chat_hub = ui_server = None
    stop = stop_event if stop_event is not None else threading.Event()
    prev_sigterm = prev_sigint = None
    if threading.current_thread() is threading.main_thread():
        prev_sigterm = signal.signal(signal.SIGTERM, lambda _s, _f: stop.set())
        prev_sigint = signal.signal(signal.SIGINT, lambda _s, _f: stop.set())
    try:
        if backend == "agy-stream":
            try:
                responder = AgySession(
                    agy_cmd=args.agy_cmd, cwd=cwd, mode=args.mode, project=args.project, model=args.agy_model,
                    resume_id=args.resume, continue_last=args.continue_last, skip_permissions=args.skip_permissions,
                    timeout_s=timeout_s, log_fn=_log,
                )
            except ValueError as error: parser.error(str(error))
            hydrate_mode = "resume" if args.resume else ("continue" if args.continue_last else "none")
            try:
                staged_ui, port_fallback = prepare_companion_ui(
                    args, backend=backend, responder=responder, cwd=cwd, mode=args.mode,
                    hydrate_mode=hydrate_mode, endpoint_status=ep_status, log_fn=_log,
                )
            except OSError as error: parser.error(f"companion UI failed to bind {args.ui_host}:{args.ui_port}: {error}")
            state_tracker = RemoteStateTracker(
                path=args.state_file, cwd=cwd, mode=args.mode, conversation_id=responder.conversation_id or "",
                state="idle", claim_if_live=not port_fallback,
            )
            cmd_label = shlex.split(args.agy_cmd)[0]
        else:
            responder, cmd_label = AgentResponder(agent_argv, timeout_s=timeout_s), agent_argv[0]
        agent = VoiceAgent(
            client, recorder, transcriber, responder, native_duration=args.native_duration,
            max_reply_chars=args.max_reply_chars, max_history=args.max_history, system_prompt=args.system_prompt,
            next_round_mode=args.next_round_mode, history_ttl_s=args.history_ttl_s,
            show_thinking=not args.no_thinking, stream_replies=not args.no_stream,
            dismiss_on_empty=True, dismiss_empty_follow_up=True, enable_voice_dismiss=True,
            enable_crown_cancel=not args.no_crown_cancel, follow_up_recorder=follow_up_recorder,
            state_tracker=state_tracker, enable_meta_commands=(backend == "agy-stream"), cwd=cwd, mode=args.mode,
        )
        chat_hub, ui_server = activate_companion_ui(staged_ui, agent=agent, state_tracker=state_tracker, log_fn=_log)
        staged_ui = None
        _log(f"voice agent ready (bridge {args.base_url}, backend {backend}, stt {args.stt_backend}, cmd {cmd_label}, "
             f"next-round {args.next_round_mode}, endpoint {ep_status['label']}, timeout {f'{timeout_s:g}s' if timeout_s > 0 else 'none'})")
        run_loop(agent, client, interval_s=args.poll_interval_s, stop_event=stop, on_ready=on_ready)
    except KeyboardInterrupt: stop.set()
    finally:
        shutdown_companion_ui(staged_ui or ui_server, chat_hub, agent, responder, state_tracker, timeout_s=6.0)
        for sig, prev in ((signal.SIGTERM, prev_sigterm), (signal.SIGINT, prev_sigint)):
            if prev is not None: signal.signal(sig, prev)
    return 0


def main(argv: list[str] | None = None) -> int: return run_voice_agent_cli(argv)

if __name__ == "__main__": sys.exit(main())
