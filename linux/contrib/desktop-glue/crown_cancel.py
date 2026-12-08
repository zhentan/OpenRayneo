# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Smart Crown short-press cancellation helpers for ``rayneo_voice_agent.py`` (stdlib-only)."""

from __future__ import annotations

import threading
from typing import Callable

from voice_agent_responder import MAX_REPLY_CHARS, clip_reply

REWAKEUP_ABORT_RC = 15
BUTTON_WAKE_RC = 3
CROWN_INTERRUPT_WINDOW_S = 2.0
CROWN_CLICK_GRACE_S = 0.35
CANCELLED_TEXT = "Cancelled."

__all__ = [
    "BUTTON_WAKE_RC", "CANCELLED_TEXT", "CROWN_CLICK_GRACE_S", "CROWN_INTERRUPT_WINDOW_S",
    "REWAKEUP_ABORT_RC", "CrownCancelTracker", "complete_crown_button_cancel",
    "format_cancelled_chunk", "handle_voice_exit", "is_button_wake", "is_rewakeup_abort_exit",
    "post_crown_cancelled", "snapshot_crown_click_seq", "sync_voice_snapshot",
    "try_consume_crown_button_wake",
]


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


def snapshot_crown_click_seq(snapshot: dict) -> int | None:
    """Extract monotonic ``crownClickSequence`` from ``GET /v1/assistant/native``, or ``None``."""
    if not isinstance(snapshot, dict):
        return None
    raw = snapshot.get("crownClickSequence")
    return raw if (isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0) else None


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
        self._last_click_seq: int = 0
        self._responder_wake_id: str | None = None
        self._responder_started_at: float | None = None
        self._responder_base_seq: int = 0
        self._responder_triggered: bool = False
        self._reply_posted_wake_id: str | None = None
        self._interrupt_until: float = 0.0
        self._suppress_click_until: float = 0.0
        self._suppress_after_seq: int = 0

    def on_responder_enter(self, wake_id: str, now: float) -> None:
        self._responder_wake_id = wake_id
        self._responder_started_at = now
        self._responder_base_seq = self._last_click_seq
        self._responder_triggered = False
        if self._reply_posted_wake_id == wake_id:
            self._reply_posted_wake_id = None

    def on_responder_exit(self, wake_id: str) -> None:
        if self._responder_wake_id == wake_id:
            self._responder_wake_id = None
            self._responder_started_at = None

    def mark_reply_posted(self, wake_id: str) -> None:
        self._reply_posted_wake_id = wake_id

    def reset_for_stop(self) -> None:
        self._interrupt_until = 0.0
        self._suppress_click_until = 0.0

    def is_interrupt_pending(self, now: float) -> bool:
        return self.enabled and self._interrupt_until > 0.0 and now <= self._interrupt_until

    def on_exit_event(
        self, event: dict, *, wake_id: str | None, in_responder: bool, detached: bool, now: float,
    ) -> bool:
        if not self.enabled or not in_responder or detached:
            return False
        if not is_rewakeup_abort_exit(event):
            return False
        if wake_id is not None and self._reply_posted_wake_id == wake_id:
            return False
        self._responder_triggered = True
        self._interrupt_until = now + self.interrupt_window_s
        return True

    def consume_button_wake(
        self, event: dict, *, active_wake_id: str | None, in_responder: bool,
        capturing: bool, detached: bool, overlay_busy: bool, now: float,
    ) -> bool:
        if not self.enabled:
            self._interrupt_until = 0.0
            return False
        window_open = self._interrupt_until > 0.0 and now <= self._interrupt_until
        if not is_button_wake(event):
            if (event.get("kind") or "wake") == "wake":
                self._interrupt_until = 0.0
            return False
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
            self._interrupt_until = 0.0
            return False
        self._interrupt_until = 0.0
        self._responder_triggered = True
        self._suppress_after_seq = self._last_click_seq
        self._suppress_click_until = now + self.click_grace_s
        return True

    def observe_snapshot(
        self, snapshot: dict, *, wake_id: str | None, in_responder: bool,
        capturing: bool, detached: bool, overlay_busy: bool, now: float,
    ) -> bool:
        seq = snapshot_crown_click_seq(snapshot)
        if seq is None:
            return False
        if seq < self._last_click_seq:
            self._last_click_seq = seq
            self._responder_base_seq = seq
            self._suppress_click_until = 0.0
            return False
        if self._suppress_click_until > 0.0:
            if now > self._suppress_click_until:
                self._suppress_click_until = 0.0
            elif seq > self._suppress_after_seq:
                self._last_click_seq = seq
                self._responder_base_seq = seq
                self._suppress_click_until = 0.0
                return False
        self._last_click_seq = seq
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
        if (now - self._responder_started_at) < self.click_grace_s:
            self._responder_base_seq = seq
            return False
        self._responder_base_seq = seq
        self._responder_triggered = True
        return True


def post_crown_cancelled(
    agent, wake_id: str, query: str, *, has_emitted: bool,
    suppressed: threading.Event | None, log_fn: Callable[[str], None], reason: str,
) -> bool:
    """Post final ``'Cancelled.'`` / ``'\\nCancelled.'`` reply on ``wake_id`` and mark posted."""
    chunk, reply_text = format_cancelled_chunk(has_emitted=has_emitted, max_reply_chars=agent.max_reply_chars)
    if not chunk:
        return False
    cap = min(agent.max_reply_chars, MAX_REPLY_CHARS)
    clipped_query = clip_reply(query, cap) if query else ""
    outcome = agent._post_reply_outcome(
        wake_id, chunk, clipped_query, agent._shutdown_event, final=True, suppressed=suppressed,
    )
    if outcome == "ok":
        with agent._lock:
            agent._crown_cancel.mark_reply_posted(wake_id)
        agent.last_reply = reply_text
        log_fn(f"crown cancel ({reason}): posted {chunk!r}")
        return True
    return False


def try_consume_crown_button_wake(agent, event: dict) -> bool:
    """Check Path A button wake under ``agent._lock``; clears Path B / overlay if claimed."""
    detached = agent._reply_suppressed is not None and agent._reply_suppressed.is_set()
    if not agent._crown_cancel.consume_button_wake(
        event, active_wake_id=agent._wake_id, in_responder=agent._in_responder,
        capturing=agent._capturing, detached=detached,
        overlay_busy=agent._overlay_busy, now=agent._monotonic(),
    ):
        return False
    if agent._crown_cancel_event is not None:
        agent._crown_cancel_event.clear()
    agent._cancel_overlay_locked()
    return True


def handle_voice_exit(agent, event: dict) -> None:
    """Handle inbound ``0x0d type=8`` exit: cancel turn and arm Path A on ``Rewakeup abort``."""
    event_wake, need_cancel = event.get("wakeID"), False
    with agent._lock:
        if agent._overlay_busy and event_wake in (None, agent._overlay_wake_id):
            agent._cancel_overlay_locked()
        detached = agent._reply_suppressed is not None and agent._reply_suppressed.is_set()
        if not detached and (not agent.busy or event_wake in (None, agent._wake_id)):
            if agent._crown_cancel_event is not None:
                agent._crown_cancel_event.clear()
            crown_abort = agent._crown_cancel.on_exit_event(
                event, wake_id=agent._wake_id, in_responder=agent._in_responder,
                detached=detached, now=agent._monotonic(),
            )
            if not crown_abort and agent.history_ttl_s <= 0.0:
                agent._history.clear()
            need_cancel = agent._cancel_locked()
    if need_cancel:
        agent._cancel_responder_safe()


def complete_crown_button_cancel(agent, wake_id: str, log_fn: Callable[[str], None]) -> bool:
    """Path A completion: unwind primary responder, ensure idle state, and post ``'Cancelled.'``."""
    agent._cancel_primary_and_wait()
    agent._ensure_idle_state()
    post_crown_cancelled(
        agent, wake_id, "", has_emitted=False, suppressed=None, log_fn=log_fn, reason="button wake",
    )
    return True


def sync_voice_snapshot(agent, snapshot: dict) -> None:
    """Sync ``GET /v1/assistant/native`` snapshot: cancel obsolete turns and handle Path B crown click."""
    if not isinstance(snapshot, dict):
        return
    active, snap_wake, now = bool(snapshot.get("active")), snapshot.get("wakeID"), agent._monotonic()
    need_cancel, check_captions = False, False
    with agent._lock:
        detached = agent._reply_suppressed is not None and agent._reply_suppressed.is_set()
        if agent._crown_cancel.observe_snapshot(
            snapshot, wake_id=agent._wake_id, in_responder=agent._in_responder,
            capturing=agent._capturing, detached=detached,
            overlay_busy=agent._overlay_busy, now=now,
        ):
            if agent._crown_cancel_event is not None:
                agent._crown_cancel_event.set()
            need_cancel = agent._cancel_locked()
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
                    need_cancel = agent._cancel_locked()
        else:
            if agent._overlay_busy and agent._overlay_wake_id is not None and snap_wake != agent._overlay_wake_id:
                agent._cancel_overlay_locked()
            if agent._wake_id is not None and snap_wake != agent._wake_id:
                if not (detached or (agent._overlay_busy and snap_wake == agent._overlay_wake_id)):
                    if agent._crown_cancel_event is not None:
                        agent._crown_cancel_event.clear()
                    need_cancel = agent._cancel_locked()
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
                need_cancel = agent._cancel_locked()
    if need_cancel:
        agent._cancel_responder_safe()
