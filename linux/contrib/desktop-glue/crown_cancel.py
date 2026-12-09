# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Smart Crown short-press cancellation helpers for ``rayneo_voice_agent.py`` (stdlib-only)."""

from __future__ import annotations

import math
import threading
from typing import Callable

from rayneo_dictate import BRIDGE_ERRORS, BridgeHTTPError
from voice_agent_responder import MAX_REPLY_CHARS, clip_reply

REWAKEUP_ABORT_RC = 15
BUTTON_WAKE_RC = 3
CROWN_INTERRUPT_WINDOW_S = 2.0
CROWN_CLICK_GRACE_S = 0.35
CANCELLED_TEXT = "Cancelled."
CROWN_CANCEL_QUERY = "Stop"
_EPOCH_MATCH_S = 86400.0
_REAL_EPOCH_MIN_S = 1_000_000_000.0

__all__ = [
    "BUTTON_WAKE_RC", "CANCELLED_TEXT", "CROWN_CANCEL_QUERY", "CROWN_CLICK_GRACE_S",
    "CROWN_INTERRUPT_WINDOW_S", "REWAKEUP_ABORT_RC", "CrownCancelTracker", "begin_crown_inference",
    "complete_crown_button_cancel", "event_received_at", "finish_crown_inference",
    "format_cancelled_chunk", "handle_voice_exit", "is_button_wake", "is_rewakeup_abort_exit",
    "post_crown_cancelled", "snapshot_crown_click_received_at", "snapshot_crown_click_seq",
    "snapshot_sequence", "sync_voice_snapshot", "try_consume_crown_button_wake",
]


def _finite_timestamp(raw: object) -> float | None:
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw) and raw > 0.0:
        return float(raw)
    return None


def _nonneg_int(raw: object) -> int | None:
    return raw if (isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0) else None


def is_rewakeup_abort_exit(event: dict) -> bool:
    """True when a ``0x0d type=8`` exit carries ``rc == 15`` or ``'Rewakeup abort'``."""
    body = event.get("body") if isinstance(event, dict) else None
    if not isinstance(body, dict):
        return False
    rc = body.get("rc")
    if isinstance(rc, int) and not isinstance(rc, bool) and rc == REWAKEUP_ABORT_RC:
        return True
    text = body.get("text")
    return isinstance(text, str) and "rewakeup abort" in text.lower()


def is_button_wake(event: dict) -> bool:
    """True when ``event`` is a Smart Crown button ``wake`` (``body.rc == 3``, not ``next_round``)."""
    if not isinstance(event, dict) or (event.get("kind") or "wake") != "wake":
        return False
    body = event.get("body")
    if not isinstance(body, dict):
        return False
    rc = body.get("rc")
    return isinstance(rc, int) and not isinstance(rc, bool) and rc == BUTTON_WAKE_RC


def event_received_at(event: dict) -> float | None:
    """Extract bridge ``receivedAt`` timestamp (Unix seconds) from a native event, or ``None``."""
    return _finite_timestamp(event.get("receivedAt")) if isinstance(event, dict) else None


def snapshot_sequence(snapshot: dict) -> int | None:
    """Extract monotonic ``sequence`` from ``GET /v1/assistant/native``, or ``None``."""
    return _nonneg_int(snapshot.get("sequence")) if isinstance(snapshot, dict) else None


def snapshot_crown_click_seq(snapshot: dict) -> int | None:
    """Extract monotonic ``crownClickSequence`` from ``GET /v1/assistant/native``, or ``None``."""
    return _nonneg_int(snapshot.get("crownClickSequence")) if isinstance(snapshot, dict) else None


def snapshot_crown_click_received_at(snapshot: dict) -> float | None:
    """Extract bridge ``crownClickReceivedAt`` timestamp (Unix seconds), or ``None``."""
    return _finite_timestamp(snapshot.get("crownClickReceivedAt")) if isinstance(snapshot, dict) else None


def format_cancelled_chunk(
    *, has_emitted: bool, max_reply_chars: int = MAX_REPLY_CHARS,
) -> tuple[str, str]:
    """Return ``(wire_chunk, last_reply)`` for Smart Crown cancellation."""
    cap = min(max_reply_chars, MAX_REPLY_CHARS)
    if cap <= 0:
        return "", ""
    clipped = clip_reply(CANCELLED_TEXT, max(1, cap - 1) if (has_emitted and cap > 1) else cap)
    if not clipped:
        return "", ""
    return (f"\n{clipped}" if (has_emitted and cap > 1) else clipped), clipped


class CrownCancelTracker:
    """Tracks Path A (``Rewakeup abort`` + ``wake rc=3``) and Path B (``crownClickSequence``).

    Caller must serialize all method calls under ``VoiceAgent._lock``.
    """

    def __init__(
        self, enabled: bool = True, *,
        interrupt_window_s: float = CROWN_INTERRUPT_WINDOW_S,
        click_grace_s: float = CROWN_CLICK_GRACE_S,
    ) -> None:
        self.enabled = bool(enabled)
        self.interrupt_window_s = max(0.0, float(interrupt_window_s))
        self.click_grace_s = max(0.0, float(click_grace_s))
        self._last_native_seq: int | None = None
        self._last_click_seq: int = 0
        self._last_click_ts: float | None = None
        self._turn_wake_id: str | None = None
        self._turn_wake_ts: float | None = None
        self._turn_started_at: float | None = None
        self._responder_wake_id: str | None = None
        self._responder_started_at: float | None = None
        self._responder_started_wall: float | None = None
        self._responder_wake_ts: float | None = None
        self._responder_bridge_start_ts: float | None = None
        self._responder_base_seq: int = 0
        self._responder_base_click_ts: float | None = None
        self._responder_triggered: bool = False
        self._pending_cancel_wake_id: str | None = None
        self._undelivered_cancel_wake_id: str | None = None
        self._reply_posted_wake_id: str | None = None
        self._interrupt_until: float = 0.0
        self._interrupt_exit_ts: float | None = None
        self._interrupt_exit_seq: int | None = None
        self._interrupt_source_wake_id: str | None = None
        self._suppress_click_until: float = 0.0
        self._suppress_wake_ts: float | None = None
        self._suppress_after_seq: int = 0

    def _clear_interrupt(self) -> None:
        self._interrupt_until = 0.0
        self._interrupt_exit_ts = None
        self._interrupt_exit_seq = None
        self._interrupt_source_wake_id = None

    def _clear_suppress(self) -> None:
        self._suppress_click_until = 0.0
        self._suppress_wake_ts = None

    def on_turn_start(self, wake_id: str, wake_ts: float | None, now: float) -> None:
        self._turn_wake_id = wake_id
        self._turn_wake_ts = wake_ts
        self._turn_started_at = now
        self._undelivered_cancel_wake_id = None

    def on_responder_enter(self, wake_id: str, now: float, *, wall_now: float | None = None) -> None:
        self._responder_wake_id = wake_id
        self._responder_started_at = now
        self._responder_started_wall = wall_now
        self._responder_base_seq = self._last_click_seq
        self._responder_base_click_ts = self._last_click_ts
        self._responder_triggered = False
        if self._turn_wake_id == wake_id and self._turn_wake_ts is not None:
            elapsed = max(0.0, now - self._turn_started_at) if self._turn_started_at is not None else 0.0
            self._responder_wake_ts = self._turn_wake_ts
            self._responder_bridge_start_ts = self._turn_wake_ts + elapsed
        else:
            self._responder_wake_ts = None
            self._responder_bridge_start_ts = None
        if self._reply_posted_wake_id == wake_id:
            self._reply_posted_wake_id = None
        if self._pending_cancel_wake_id == wake_id:
            self._pending_cancel_wake_id = None

    def on_responder_exit(self, wake_id: str, *, pending_cancel: bool = False) -> None:
        if self._responder_wake_id == wake_id:
            self._responder_wake_id = None
            self._responder_started_at = None
            self._responder_started_wall = None
            self._responder_wake_ts = None
            self._responder_bridge_start_ts = None
        if pending_cancel:
            self._pending_cancel_wake_id = wake_id

    def on_cancel_reply_finished(self, wake_id: str, *, posted: bool) -> None:
        was_pending = self._pending_cancel_wake_id == wake_id
        if was_pending:
            self._pending_cancel_wake_id = None
        if posted:
            self._reply_posted_wake_id = wake_id
            if self._undelivered_cancel_wake_id == wake_id:
                self._undelivered_cancel_wake_id = None
        elif was_pending:
            self._undelivered_cancel_wake_id = wake_id

    def was_reply_posted(self, wake_id: str | None) -> bool:
        return wake_id is not None and self._reply_posted_wake_id == wake_id

    def reset_for_stop(self) -> None:
        self._clear_interrupt()
        self._clear_suppress()
        self._undelivered_cancel_wake_id = None

    def is_interrupt_pending(self, now: float) -> bool:
        return self.enabled and self._interrupt_until > 0.0 and now <= self._interrupt_until

    def _is_within_interrupt_window(self, wake_ts: float | None, now: float) -> bool:
        if self._interrupt_until <= 0.0:
            return False
        exit_ts = self._interrupt_exit_ts
        if exit_ts is not None and wake_ts is not None:
            if exit_ts >= _REAL_EPOCH_MIN_S and wake_ts >= _REAL_EPOCH_MIN_S:
                if wake_ts >= exit_ts:
                    return (wake_ts - exit_ts) <= self.interrupt_window_s
            elif wake_ts > exit_ts:
                return (wake_ts - exit_ts) <= self.interrupt_window_s
        return now <= self._interrupt_until

    def _is_suppressed_trailing_click(self, click_ts: float | None, now: float) -> bool:
        if self._suppress_click_until <= 0.0:
            return False
        sw = self._suppress_wake_ts
        if click_ts is not None and sw is not None:
            if click_ts >= _REAL_EPOCH_MIN_S and sw >= _REAL_EPOCH_MIN_S:
                return True if click_ts < sw else (click_ts - sw) <= self.click_grace_s
            if click_ts != sw:
                return True if click_ts < sw else (click_ts - sw) <= self.click_grace_s
        return now <= self._suppress_click_until

    def _is_click_in_grace(self, click_ts: float | None, now: float) -> bool:
        if click_ts is not None:
            wall = self._responder_started_wall
            if wall is not None and abs(click_ts - wall) < _EPOCH_MATCH_S:
                ref = wall
                if (
                    self._responder_bridge_start_ts is not None
                    and abs(self._responder_bridge_start_ts - wall) < _EPOCH_MATCH_S
                ):
                    ref = max(wall, self._responder_bridge_start_ts)
                return (click_ts - ref) < self.click_grace_s
            if (
                self._responder_bridge_start_ts is not None
                and self._responder_wake_ts is not None
                and click_ts != self._responder_wake_ts
                and click_ts != self._responder_base_click_ts
            ):
                return (click_ts - self._responder_bridge_start_ts) < self.click_grace_s
        assert self._responder_started_at is not None
        return (now - self._responder_started_at) < self.click_grace_s

    def on_exit_event(
        self, event: dict, *, wake_id: str | None, in_responder: bool, detached: bool, now: float,
    ) -> bool:
        active_target = in_responder or (
            wake_id is not None and wake_id in (self._pending_cancel_wake_id, self._undelivered_cancel_wake_id)
        )
        if not self.enabled or not active_target or detached:
            return False
        if not is_rewakeup_abort_exit(event):
            return False
        if wake_id is not None and self._reply_posted_wake_id == wake_id:
            return False
        if self._undelivered_cancel_wake_id == wake_id:
            self._undelivered_cancel_wake_id = None
        self._responder_triggered = True
        self._interrupt_until = now + self.interrupt_window_s
        self._interrupt_exit_ts = event_received_at(event)
        self._interrupt_exit_seq = _nonneg_int(event.get("sequence"))
        self._interrupt_source_wake_id = wake_id
        return True

    def consume_button_wake(
        self, event: dict, *, active_wake_id: str | None, in_responder: bool,
        capturing: bool, detached: bool, overlay_busy: bool, now: float,
    ) -> tuple[bool, str | None]:
        if not self.enabled:
            self._clear_interrupt()
            return False, None
        wake_seq = _nonneg_int(event.get("sequence"))
        if (
            self._interrupt_until > 0.0
            and wake_seq is not None
            and self._interrupt_exit_seq is not None
            and wake_seq <= self._interrupt_exit_seq
        ):
            self._clear_interrupt()
        wake_ts = event_received_at(event)
        window_open = self._is_within_interrupt_window(wake_ts, now)
        if not is_button_wake(event):
            if (event.get("kind") or "wake") == "wake":
                self._clear_interrupt()
            return False, None
        new_wake_id = event.get("wakeID")
        direct_active_cancel = (
            in_responder
            and not capturing
            and not detached
            and not overlay_busy
            and not self._responder_triggered
            and active_wake_id is not None
            and new_wake_id != active_wake_id
        )
        if not (window_open or direct_active_cancel):
            self._clear_interrupt()
            return False, None
        source_wake_id = self._interrupt_source_wake_id if window_open else active_wake_id
        self._clear_interrupt()
        self._responder_triggered = True
        self._suppress_after_seq = self._last_click_seq
        self._suppress_click_until = now + self.click_grace_s
        self._suppress_wake_ts = wake_ts
        return True, source_wake_id

    def observe_snapshot(
        self, snapshot: dict, *, wake_id: str | None, in_responder: bool,
        capturing: bool, detached: bool, overlay_busy: bool, now: float,
    ) -> bool:
        nav_seq = snapshot_sequence(snapshot)
        seq_restarted = nav_seq is not None and self._last_native_seq is not None and nav_seq < self._last_native_seq
        if nav_seq is not None:
            self._last_native_seq = nav_seq
        seq = snapshot_crown_click_seq(snapshot)
        click_ts = snapshot_crown_click_received_at(snapshot)
        click_restarted = seq is not None and seq < self._last_click_seq
        if seq_restarted or click_restarted:
            self._clear_interrupt()
            self._clear_suppress()
            self._undelivered_cancel_wake_id = None
            if seq is not None:
                self._last_click_seq = seq
                self._responder_base_seq = seq
                self._last_click_ts = click_ts
                self._responder_base_click_ts = click_ts
            return False
        if seq is None:
            return False
        if self._suppress_click_until > 0.0:
            if seq > self._suppress_after_seq:
                suppressed = self._is_suppressed_trailing_click(click_ts, now)
                self._clear_suppress()
                if suppressed:
                    self._last_click_seq, self._responder_base_seq = seq, seq
                    self._last_click_ts, self._responder_base_click_ts = click_ts, click_ts
                    return False
            elif self._suppress_wake_ts is None and now > self._suppress_click_until:
                self._clear_suppress()
        self._last_click_seq = seq
        if click_ts is not None:
            self._last_click_ts = click_ts
        if not self.enabled:
            return False
        active = bool(snapshot.get("active"))
        snap_wake = snapshot.get("wakeID")
        if (
            not active or not in_responder or capturing or detached or overlay_busy
            or wake_id is None or snap_wake != wake_id or self._responder_wake_id != wake_id
            or self._responder_started_at is None or self._responder_triggered
        ):
            return False
        if seq <= self._responder_base_seq:
            return False
        if self._is_click_in_grace(click_ts, now):
            self._responder_base_seq = seq
            self._responder_base_click_ts = click_ts
            return False
        self._responder_base_seq = seq
        self._responder_base_click_ts = click_ts
        self._responder_triggered = True
        return True


def begin_crown_inference(agent, wake_id: str, cancel_event: threading.Event) -> threading.Event | None:
    """Clear ``_capturing`` and arm crown-cancel tracking atomically under ``agent._lock``."""
    crown_cancel_ev = threading.Event()
    with agent._lock:
        agent._capturing = False
        if cancel_event.is_set():
            return None
        agent._in_responder, agent._crown_cancel_event = True, crown_cancel_ev
        agent._crown_cancel.on_responder_enter(wake_id, agent._monotonic(), wall_now=agent._wall_time())
    return crown_cancel_ev


def finish_crown_inference(
    agent, wake_id: str, crown_cancel_ev: threading.Event, suppressed: threading.Event,
) -> bool:
    """Release ``_in_responder`` if still owned and return whether Path B should post ``Cancelled.``."""
    with agent._lock:
        if agent._crown_cancel_event is crown_cancel_ev:
            agent._in_responder, agent._crown_cancel_event = False, None
        should_post = crown_cancel_ev.is_set() and not suppressed.is_set() and not agent._shutdown_event.is_set()
        agent._crown_cancel.on_responder_exit(wake_id, pending_cancel=should_post)
    return should_post


def post_crown_cancelled(
    agent, wake_id: str, query: str, *, has_emitted: bool,
    suppressed: threading.Event | None, log_fn: Callable[[str], None], reason: str,
) -> bool:
    """Post final ``'Cancelled.'`` / ``'\\nCancelled.'`` reply on ``wake_id`` and record completion."""
    chunk, reply_text = format_cancelled_chunk(has_emitted=has_emitted, max_reply_chars=agent.max_reply_chars)
    outcome = "unknown"
    try:
        if not chunk:
            return False
        cap = min(agent.max_reply_chars, MAX_REPLY_CHARS)
        clipped_query = clip_reply(query, cap) if query else ""
        outcome = agent._post_reply_outcome(
            wake_id, chunk, clipped_query, agent._shutdown_event, final=True, suppressed=suppressed,
        )
    finally:
        with agent._lock:
            agent._crown_cancel.on_cancel_reply_finished(wake_id, posted=(outcome == "ok"))
    if outcome == "ok":
        agent.last_reply = reply_text
        log_fn(f"crown cancel ({reason}): posted {chunk!r}")
        return True
    return False


def try_consume_crown_button_wake(agent, event: dict) -> tuple[bool, str | None]:
    """Check Path A button wake under ``agent._lock``; cancels primary/overlay atomically if claimed."""
    detached = agent._reply_suppressed is not None and agent._reply_suppressed.is_set()
    claimed, source_wake_id = agent._crown_cancel.consume_button_wake(
        event, active_wake_id=agent._wake_id, in_responder=agent._in_responder,
        capturing=agent._capturing, detached=detached,
        overlay_busy=agent._overlay_busy, now=agent._monotonic(),
    )
    if not claimed:
        return False, None
    if agent._crown_cancel_event is not None:
        agent._crown_cancel_event.clear()
    agent._cancel_overlay_locked()
    agent._cancel_locked()
    return True, source_wake_id


def handle_voice_exit(agent, event: dict) -> None:
    """Handle inbound ``0x0d type=8`` exit: cancel turn and arm Path A on ``Rewakeup abort``."""
    event_wake, need_cancel, cancel_ev = event.get("wakeID"), False, None
    with agent._lock:
        if agent._overlay_busy and event_wake in (None, agent._overlay_wake_id):
            agent._cancel_overlay_locked()
        detached = agent._reply_suppressed is not None and agent._reply_suppressed.is_set()
        if not detached and (not agent.busy or event_wake in (None, agent._wake_id)):
            if agent._crown_cancel_event is not None:
                agent._crown_cancel_event.clear()
            crown_abort = agent._crown_cancel.on_exit_event(
                event, wake_id=(agent._wake_id or event_wake), in_responder=agent._in_responder,
                detached=detached, now=agent._monotonic(),
            )
            if not crown_abort and agent.history_ttl_s <= 0.0:
                agent._history.clear()
            need_cancel, cancel_ev = agent._cancel_locked_target()
    if need_cancel:
        agent._cancel_responder_safe(cancel_event=cancel_ev)


def _prepare_crown_button_reply(agent, wake_id: str, log_fn: Callable[[str], None]) -> bool:
    """Drive Strix OS ``0x0d`` start -> stop -> final ASR handshake before posting ``Cancelled.``."""
    if agent._shutdown_event.is_set():
        return False
    started = False
    try:
        agent._start_native_capture(wake_id)
        started = True
    except BridgeHTTPError as error:
        if error.status == 409:
            log_fn(f"crown cancel (button wake): {wake_id} superseded before start")
            return False
        log_fn(f"crown cancel (button wake): start native failed ({error}); trying ASR/reply")
    except BRIDGE_ERRORS as error:
        log_fn(f"crown cancel (button wake): start native failed ({error}); trying ASR/reply")
    if started:
        agent._stop_native(wake_id)
    if callable(asr_fn := getattr(agent.client, "post_native_asr", None)):
        try:
            asr_fn(wake_id, CROWN_CANCEL_QUERY, final=True)
        except BridgeHTTPError as error:
            if error.status == 409:
                log_fn(f"crown cancel (button wake): {wake_id} superseded before ASR")
                return False
            log_fn(f"crown cancel (button wake): post ASR failed ({error}); trying reply")
        except BRIDGE_ERRORS as error:
            log_fn(f"crown cancel (button wake): post ASR failed ({error}); trying reply")
    return not agent._shutdown_event.is_set()


def complete_crown_button_cancel(
    agent, wake_id: str, source_wake_id: str | None, log_fn: Callable[[str], None],
) -> bool:
    """Path A completion: unwind primary responder, ensure idle state, and post ``'Cancelled.'``."""
    if not agent._cancel_primary_and_wait(expected_wake_id=source_wake_id):
        log_fn("crown cancel (button wake): primary turn still unwinding after timeout; skipping Cancelled.")
        return True
    agent._ensure_idle_state()
    with agent._lock:
        already_posted = agent._crown_cancel.was_reply_posted(source_wake_id)
    if already_posted:
        log_fn(f"crown cancel (button wake): {source_wake_id} already posted Cancelled.; dismissing {wake_id}")
        agent._exit_native(wake_id)
        return True
    if not _prepare_crown_button_reply(agent, wake_id, log_fn):
        return True
    post_crown_cancelled(
        agent, wake_id, CROWN_CANCEL_QUERY, has_emitted=False, suppressed=None, log_fn=log_fn, reason="button wake",
    )
    return True


def sync_voice_snapshot(agent, snapshot: dict) -> None:
    """Sync ``GET /v1/assistant/native`` snapshot: cancel obsolete turns and handle Path B crown click."""
    if not isinstance(snapshot, dict):
        return
    active, snap_wake, now = bool(snapshot.get("active")), snapshot.get("wakeID"), agent._monotonic()
    need_cancel, cancel_ev, check_captions = False, None, False
    with agent._lock:
        detached = agent._reply_suppressed is not None and agent._reply_suppressed.is_set()
        if agent._crown_cancel.observe_snapshot(
            snapshot, wake_id=agent._wake_id, in_responder=agent._in_responder,
            capturing=agent._capturing, detached=detached,
            overlay_busy=agent._overlay_busy, now=now,
        ):
            if agent._crown_cancel_event is not None:
                agent._crown_cancel_event.set()
            need_cancel, cancel_ev = agent._cancel_locked_target()
        elif not active:
            agent._cancel_overlay_locked()
            if not detached:
                if agent._crown_cancel.is_interrupt_pending(now):
                    pass
                elif agent.busy and agent.enable_meta_commands and not agent._capturing:
                    check_captions = True
                else:
                    if agent._crown_cancel_event is not None:
                        agent._crown_cancel_event.clear()
                    if agent.history_ttl_s <= 0.0:
                        agent._history.clear()
                    need_cancel, cancel_ev = agent._cancel_locked_target()
        else:
            if agent._overlay_busy and agent._overlay_wake_id is not None and snap_wake != agent._overlay_wake_id:
                agent._cancel_overlay_locked()
            if agent._wake_id is not None and snap_wake != agent._wake_id:
                if not (detached or (agent._overlay_busy and snap_wake == agent._overlay_wake_id)):
                    if agent._crown_cancel_event is not None:
                        agent._crown_cancel_event.clear()
                    need_cancel, cancel_ev = agent._cancel_locked_target()
    if check_captions:
        if agent._captions_active():
            with agent._lock:
                if agent._reply_suppressed is not None:
                    agent._reply_suppressed.set()
            return
        with agent._lock:
            if agent._reply_suppressed is None or not agent._reply_suppressed.is_set():
                if not agent._crown_cancel.is_interrupt_pending(agent._monotonic()):
                    if agent._crown_cancel_event is not None:
                        agent._crown_cancel_event.clear()
                    if agent.history_ttl_s <= 0.0:
                        agent._history.clear()
                need_cancel, cancel_ev = agent._cancel_locked_target()
    if need_cancel:
        agent._cancel_responder_safe(cancel_event=cancel_ev)
