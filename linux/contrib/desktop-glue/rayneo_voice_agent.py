#!/usr/bin/env python3
r"""Two-way voice coding-agent loop for RayNeo iO glasses (``0x0d`` native AI).

Pipeline: "Hey RayNeo" or Smart Crown wake (``GET /v1/assistant/native``)
-> ``POST /v1/assistant/native/start`` + PipeWire ``openrayneo.channel1`` PCM
-> local CUDA ``faster-whisper`` -> immediate ``POST /v1/assistant/native/asr``
-> persistent ``agy-stream`` (or ``oneshot`` CLI) with single ``Thinking...`` cue,
tool/subagent status lines, and append-only deltas -> ``POST /v1/assistant/native/reply``
-> automatic ``next_round`` listening or spoken "bye"/"done" to dismiss via
``POST /v1/assistant/native/exit`` (``0x0d type=7``).
"""

from __future__ import annotations

import argparse, math, os, shlex, signal, sys, threading, time
from typing import Callable

_GLUE_DIR = os.path.dirname(os.path.abspath(__file__))
if _GLUE_DIR not in sys.path:
    sys.path.insert(0, _GLUE_DIR)

from agy_session import AGY_MODES, AgySession, DEFAULT_AGY_MODE, DEFAULT_AGY_TIMEOUT_S  # noqa: E402
from dictate_backends import PipeWireRecorder, WhisperTranscriber  # noqa: E402
from rayneo_dictate import (  # noqa: E402
    BRIDGE_ERRORS, BridgeClient, BridgeHTTPError, CrownPoller,
    DEFAULT_BASE_URL, POLL_INTERVAL_S, _read_token, is_timeout, validate_loopback_url,
)
from remote_state import RemoteStateTracker, VALID_STATES  # noqa: E402
from voice_agent_responder import (  # noqa: E402
    AGENT_POLL_S, AGENT_PRESETS, AgentCommandError, AgentResponder, AgentTimeoutError,
    DEFAULT_AGENT_TIMEOUT_S, DEFAULT_HUD_SYSTEM_PROMPT, DISMISS_PHRASES, MAX_REPLY_CHARS,
    THINKING_TEXT, TurnCancelledError, clip_reply, format_prompt, is_dismiss_phrase,
    resolve_agent_argv,
)
from voice_remote_helpers import (  # noqa: E402
    BACKENDS, AppendStreamSender, PostOutcome, build_voice_parser, call_factory,
    classify_meta_command, format_status_reply, invoke_responder, resolve_backend,
    resolve_cwd, validate_voice_args,
)

DEFAULT_MAX_HISTORY, DEFAULT_HISTORY_TTL_S = 6, 600.0
DEFAULT_NO_SPEECH_S, DEFAULT_SILENCE_S, STREAM_UPDATE_INTERVAL_S = 6.0, 0.7, 0.30

__all__ = [
    "AGENT_POLL_S", "AGENT_PRESETS", "AGY_MODES", "AgentCommandError", "AgentResponder",
    "AgentTimeoutError", "AgySession", "AppendStreamSender", "BACKENDS",
    "DEFAULT_AGENT_TIMEOUT_S", "DEFAULT_AGY_MODE", "DEFAULT_AGY_TIMEOUT_S",
    "DEFAULT_HUD_SYSTEM_PROMPT", "DEFAULT_MAX_HISTORY", "DISMISS_PHRASES",
    "MAX_REPLY_CHARS", "RemoteStateTracker", "THINKING_TEXT", "TurnCancelledError",
    "VoiceAgent", "VoiceBridgeClient", "build_parser", "classify_meta_command",
    "clip_reply", "format_prompt", "is_dismiss_phrase", "main", "resolve_agent_argv",
    "resolve_backend", "resolve_cwd", "run_loop", "run_voice_agent_cli",
]


def _log(message: str) -> None: print(f"[rayneo_voice_agent] {message}", file=sys.stderr, flush=True)


class VoiceBridgeClient(BridgeClient):
    """Loopback-only bridge client with v2 ``0x0d`` ASR echo, streaming reply, and exit."""

    def post_native_asr(self, wake_id: str, text: str, final: bool = True) -> dict:
        return self._request("POST", "/v1/assistant/native/asr", {"wakeID": wake_id, "text": text, "final": bool(final)})

    def post_native_reply(self, wake_id: str, text: str, query: str = "", final: bool = True) -> dict:
        body: dict = {"wakeID": wake_id, "text": text, "query": query}
        if not final:
            body["final"] = False
        return self._request("POST", "/v1/assistant/native/reply", body)

    def exit_native(self, wake_id: str | None = None) -> dict:
        return self._request("POST", "/v1/assistant/native/exit", {"wakeID": wake_id} if wake_id else {})


def _capture_pcm(recorder, stop_event: threading.Event) -> bytes:
    return recorder(stop_event) if callable(recorder) else recorder.record(stop_event)

def _transcribe_pcm(transcriber, pcm: bytes) -> str:
    return (transcriber(pcm) if callable(transcriber) else transcriber.transcribe(pcm)) or ""

def _close_optional(obj: object) -> None:
    if callable(close_fn := getattr(obj, "close", None)):
        close_fn()


class VoiceAgent:
    """Drives one ``0x0d`` voice turn at a time with streaming, meta-commands, and live state."""

    def __init__(
        self, client: VoiceBridgeClient, recorder, transcriber, responder,
        native_duration: int = 60, max_reply_chars: int = MAX_REPLY_CHARS,
        max_history: int = DEFAULT_MAX_HISTORY, system_prompt: str = "",
        next_round_mode: str = "follow-up", history_ttl_s: float = 0.0,
        show_thinking: bool = False, stream_replies: bool = False,
        dismiss_on_empty: bool = False, enable_voice_dismiss: bool = False,
        follow_up_recorder=None, monotonic: Callable[[], float] = time.monotonic,
        state_tracker: RemoteStateTracker | None = None,
        enable_meta_commands: bool = False, cwd: str = "", mode: str = "",
    ):
        self.client, self.recorder, self.transcriber, self.responder = client, recorder, transcriber, responder
        self.follow_up_recorder = follow_up_recorder if follow_up_recorder is not None else recorder
        self.native_duration, self.max_reply_chars = native_duration, max_reply_chars
        self.max_history, self.system_prompt, self.next_round_mode = max_history, system_prompt, next_round_mode
        self.history_ttl_s, self._monotonic = max(0.0, float(history_ttl_s)), monotonic
        self.show_thinking, self.stream_replies = bool(show_thinking), bool(stream_replies)
        self.dismiss_on_empty, self.enable_voice_dismiss = bool(dismiss_on_empty), bool(enable_voice_dismiss)
        self.state_tracker, self.enable_meta_commands = state_tracker, bool(enable_meta_commands)
        self.cwd, self.mode = cwd or os.getcwd(), mode
        self._lock, self._state_lock, self._state_owner = threading.Lock(), threading.Lock(), None
        self._thread: threading.Thread | None = None
        self._stop_event = self._cancel_event = None
        self._wake_id, self._in_responder, self._last_turn_at = None, False, None
        self._history: list[tuple[str, str]] = []
        self.last_transcript, self.last_reply = "", ""

    @property
    def busy(self) -> bool: return self._thread is not None and self._thread.is_alive()

    @property
    def history(self) -> list[tuple[str, str]]:
        with self._lock:
            return list(self._history)

    def _cancel_locked(self) -> bool:
        for ev in (self._stop_event, self._cancel_event):
            if ev is not None:
                ev.set()
        return self._in_responder

    def _cancel_responder_safe(self) -> None:
        if callable(cancel_fn := getattr(self.responder, "cancel", None)):
            cancel_fn()

    def _claim_state_owner(self, owner: object, state: str, **kwargs) -> bool:
        if self.state_tracker is None:
            return False
        with self._state_lock:
            self._state_owner = owner
            return self.state_tracker.update(state, **kwargs)

    def _publish_state(self, owner: object, state: str | None = None, **kwargs) -> bool:
        if self.state_tracker is None:
            return False
        with self._state_lock:
            return False if self._state_owner is not owner else self.state_tracker.update(state, **kwargs)

    def _release_state_owner(self, owner: object, state: str = "idle", **kwargs) -> bool:
        if self.state_tracker is None:
            return False
        with self._state_lock:
            if self._state_owner is not owner:
                return False
            ok = self.state_tracker.update(state, **kwargs)
            self._state_owner = None
            return ok

    def _responder_cid(self) -> str | None:
        return (getattr(snap_fn(), "conversation_id", None) or "") if callable(snap_fn := getattr(self.responder, "snapshot", None)) else None

    def _exit_native(self, wake_id: str | None) -> None:
        if not callable(exit_fn := getattr(self.client, "exit_native", None)): return
        try: exit_fn(wake_id)
        except BRIDGE_ERRORS as error:
            if not (isinstance(error, BridgeHTTPError) and error.status == 409): _log(f"exit native failed: {error}")

    def start_turn(self, event: dict) -> bool:
        wake_id, kind = event.get("wakeID"), event.get("kind") or "wake"
        dismiss_id, need_cancel = None, False
        with self._lock:
            if not wake_id:
                return False
            if kind == "next_round" and self.next_round_mode == "hold":
                return True
            if kind == "next_round" and self.next_round_mode == "dismiss":
                need_cancel, self._wake_id, dismiss_id = self._cancel_locked(), None, wake_id
        if dismiss_id is not None:
            if need_cancel:
                self._cancel_responder_safe()
            self._exit_native(dismiss_id)
            return True
        is_busy, busy_cancel = False, False
        with self._lock:
            if self.busy:
                busy_cancel, is_busy = (self._cancel_locked() if self._wake_id != wake_id else False), True
            else:
                if kind == "wake" and (self.history_ttl_s <= 0.0 or self._last_turn_at is None
                                       or (self._monotonic() - self._last_turn_at) > self.history_ttl_s):
                    self._history.clear()
                history_snapshot = list(self._history)
                try:
                    self.client.start_native_assistant(wake_id, duration=self.native_duration)
                except BRIDGE_ERRORS as error:
                    if is_timeout(error) and not isinstance(self.client, BridgeClient):
                        self._stop_native(wake_id)
                    raise
                stop_ev, cancel_ev = threading.Event(), threading.Event()
                self._wake_id, self._stop_event, self._cancel_event = wake_id, stop_ev, cancel_ev
                self._thread = threading.Thread(
                    target=self._run_turn, args=(wake_id, kind, stop_ev, cancel_ev, history_snapshot),
                    name="rayneo-voice-turn", daemon=True,
                )
                self._thread.start()
        if is_busy:
            if busy_cancel:
                self._cancel_responder_safe()
            return False
        return True

    def on_exit(self, event: dict) -> None:
        event_wake, need_cancel = event.get("wakeID"), False
        with self._lock:
            if not self.busy or event_wake in (None, self._wake_id):
                if self.history_ttl_s <= 0.0:
                    self._history.clear()
                need_cancel = self._cancel_locked()
        if need_cancel:
            self._cancel_responder_safe()

    def sync_snapshot(self, snapshot: dict) -> None:
        """Cancel obsolete turns when disconnect or takeover clears wake without bumping sequence."""
        if not isinstance(snapshot, dict):
            return
        active, snap_wake, need_cancel = bool(snapshot.get("active")), snapshot.get("wakeID"), False
        with self._lock:
            if not active:
                if self.history_ttl_s <= 0.0:
                    self._history.clear()
                need_cancel = self._cancel_locked()
            elif self._wake_id is not None and snap_wake != self._wake_id:
                need_cancel = self._cancel_locked()
        if need_cancel:
            self._cancel_responder_safe()

    def stop(self, wait: bool = True, timeout: float | None = None) -> None:
        with self._lock:
            need_cancel, thread = self._cancel_locked(), self._thread
        if need_cancel:
            self._cancel_responder_safe()
        if wait and thread is not None and thread is not threading.current_thread():
            thread.join(timeout)
        _close_optional(self.responder)
        if self.state_tracker is not None:
            with self._state_lock:
                self._state_owner = None
                self.state_tracker.close()

    def wait(self, timeout: float | None = None) -> None:
        if (thread := self._thread) is not None: thread.join(timeout)

    def _stop_native(self, wake_id: str) -> None:
        try: self.client.stop_native_assistant(wake_id)
        except BRIDGE_ERRORS as error: _log(f"stop native capture failed: {error}")

    def _post_reply_outcome(
        self, wake_id: str, text: str, query: str, cancel_event: threading.Event, final: bool = True,
    ) -> PostOutcome:
        if cancel_event.is_set():
            return "rejected"
        try:
            (self.client.post_native_reply(wake_id, text, query) if final
             else self.client.post_native_reply(wake_id, text, query, final=False))
            return "ok"
        except BridgeHTTPError as error:
            _log(f"turn {wake_id} superseded before reply; skipping overwrite" if error.status == 409
                 else f"post reply failed: {error}")
            return "rejected" if 400 <= error.status < 500 else "unknown"
        except BRIDGE_ERRORS as error:
            _log(f"post reply failed: {error}")
            return "unknown"

    def _post_reply_safe(self, wake_id: str, text: str, query: str, cancel_event: threading.Event, final: bool = True) -> bool:
        return self._post_reply_outcome(wake_id, text, query, cancel_event, final=final) == "ok"

    def _post_error(self, wake_id: str, msg: str, query: str, cancel_event: threading.Event) -> None:
        cap = min(self.max_reply_chars, MAX_REPLY_CHARS)
        self._post_reply_safe(wake_id, clip_reply(f"Error: {msg}", cap), clip_reply(query, cap), cancel_event)

    def _build_prompt(self, transcript: str, history_snapshot: list[tuple[str, str]]) -> str:
        if getattr(self.responder, "manages_history", False):
            prefix = self.system_prompt.strip()
            if prefix and not transcript.lstrip().startswith("/") and getattr(self.responder, "needs_initial_system_prompt", False):
                return f"{prefix}\n\n{transcript}"
            return transcript
        return format_prompt(transcript, history_snapshot, self.system_prompt)

    def _handle_meta_command(
        self, wake_id: str, turn_token: object, meta_cmd: str, transcript: str, cancel_event: threading.Event,
    ) -> None:
        if meta_cmd == "reset":
            if callable(reset_fn := getattr(self.responder, "reset", None)):
                reset_fn()
            with self._lock:
                self._history.clear()
                self._last_turn_at = None
            self._publish_state(turn_token, "idle", conversation_id="", active_tool="", subagents=())
            reply_text = "Started new chat."
        elif meta_cmd == "status":
            reply_text = clip_reply(format_status_reply(self.responder, self.cwd, self.mode),
                                    min(self.max_reply_chars, MAX_REPLY_CHARS))
        else:
            self._cancel_responder_safe()
            self._publish_state(turn_token, "idle", conversation_id=self._responder_cid(), active_tool="", subagents=())
            reply_text = "Cancelled."
        if self._post_reply_outcome(wake_id, reply_text, transcript, cancel_event, final=True) == "ok":
            self.last_reply = reply_text
            _log(f"meta {meta_cmd}: {reply_text!r}")

    def _run_turn(
        self, wake_id: str, kind: str, stop_event: threading.Event,
        cancel_event: threading.Event, history_snapshot: list[tuple[str, str]],
    ) -> None:
        recorder = self.follow_up_recorder if kind == "next_round" else self.recorder
        capture_stopped, turn_token = False, object()
        self._claim_state_owner(turn_token, "listening", cwd=self.cwd, mode=self.mode, active_tool="", subagents=())
        try:
            for stage, fn in (("recorder", lambda: _capture_pcm(recorder, stop_event)),
                              ("transcription", lambda: _transcribe_pcm(self.transcriber, pcm).strip())):
                try:
                    val = fn()
                except Exception as error:
                    _log(f"{stage} failed for {wake_id}: {error}")
                    capture_stopped = True
                    self._stop_native(wake_id)
                    self._post_error(wake_id, f"{stage} failed: {error or type(error).__name__}", "", cancel_event)
                    return
                if cancel_event.is_set():
                    return
                if stage == "recorder":
                    pcm = val
                else:
                    transcript = val
            if not transcript:
                if self.dismiss_on_empty and kind != "next_round":
                    _log(f"no speech on {kind}; closing native assistant")
                    capture_stopped = True
                    self._exit_native(wake_id)
                return
            self.last_transcript = transcript
            _log(f"{kind} heard: {transcript!r}")
            meta_cmd = classify_meta_command(transcript) if self.enable_meta_commands else None
            if meta_cmd is None and self.enable_voice_dismiss and is_dismiss_phrase(transcript):
                _log(f"voice dismiss phrase {transcript!r}; closing native assistant")
                with self._lock:
                    self._history.clear()
                    self._last_turn_at = None
                capture_stopped = True
                self._exit_native(wake_id)
                return
            capture_stopped = True
            self._stop_native(wake_id)
            try:
                self.client.post_native_asr(wake_id, transcript, final=True)
            except BridgeHTTPError as error:
                if error.status == 409:
                    _log(f"turn {wake_id} superseded before ASR echo")
                else:
                    _log(f"post ASR failed: {error}")
                    self._post_error(wake_id, f"ASR failed: {error}", "" if error.status == 413 else transcript, cancel_event)
                return
            except BRIDGE_ERRORS as error:
                _log(f"post ASR failed: {error}")
                self._post_error(wake_id, f"ASR failed: {error}", transcript, cancel_event)
                return
            if cancel_event.is_set():
                return
            if meta_cmd is not None:
                self._handle_meta_command(wake_id, turn_token, meta_cmd, transcript, cancel_event)
                return

            self._publish_state(turn_token, "thinking", active_tool="", subagents=())
            sender = AppendStreamSender(
                lambda chunk, final=True: self._post_reply_outcome(wake_id, chunk, transcript, cancel_event, final=final),
                max_reply_chars=self.max_reply_chars, show_thinking=self.show_thinking,
                stream_replies=self.stream_replies, stream_interval_s=STREAM_UPDATE_INTERVAL_S, monotonic=self._monotonic,
            )
            sender.send_thinking()
            def _on_activity(act) -> None:
                if not cancel_event.is_set() and getattr(act, "is_active", True) and (line := getattr(act, "hud_line", "")):
                    sender.send_status(line)
            def _on_state(info) -> None:
                if cancel_event.is_set():
                    return
                st, cid = getattr(info, "state", None) or "thinking", getattr(info, "conversation_id", None)
                self._publish_state(
                    turn_token, st if st in VALID_STATES else "thinking",
                    conversation_id=(cid if cid is not None else ""),
                    cwd=getattr(info, "cwd", None) or self.cwd, mode=getattr(info, "mode", None) or self.mode,
                    active_tool=getattr(info, "active_tool", "") or "", subagents=getattr(info, "subagents", ()) or (),
                )
            prompt = self._build_prompt(transcript, history_snapshot)
            with self._lock:
                if cancel_event.is_set():
                    return
                self._in_responder = True
            try:
                raw_answer = invoke_responder(
                    self.responder, prompt, cancel_event,
                    on_delta=sender.on_delta if self.stream_replies else None,
                    on_activity=_on_activity if self.stream_replies else None,
                    on_state=_on_state if self.state_tracker is not None else None,
                )
            except TurnCancelledError:
                return
            except Exception as error:
                _log(f"agent failed for {wake_id}: {error}")
                self._post_error(wake_id, str(error) or type(error).__name__, transcript, cancel_event)
                return
            finally:
                with self._lock:
                    self._in_responder = False
            if cancel_event.is_set():
                return
            if not (raw_answer or "").strip():
                self._post_error(wake_id, "agent returned an empty reply", transcript, cancel_event)
                return
            answer, posted_ok = sender.send_final(raw_answer)
            if posted_ok:
                self.last_reply = answer
                _log(f"replied ({len(answer)} chars)")
                with self._lock:
                    if not cancel_event.is_set():
                        self._last_turn_at = self._monotonic()
                        self._history = ([*self._history, (transcript, answer)][-self.max_history:]
                                         if self.max_history > 0 else [])
        except Exception as error:
            _log(f"voice turn failed: {error}")
        finally:
            if not capture_stopped:
                self._stop_native(wake_id)
            self._release_state_owner(turn_token, "idle", conversation_id=self._responder_cid(), active_tool="", subagents=())
            with self._lock:
                if self._wake_id == wake_id:
                    self._wake_id = self._stop_event = self._cancel_event = None


def run_loop(
    agent: VoiceAgent, client: VoiceBridgeClient, stop_event: threading.Event | None = None,
    interval_s: float = POLL_INTERVAL_S, on_ready: Callable[[], None] | None = None,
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
            _log(f"voice start failed: {error}")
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


def build_parser(env: dict | None = None) -> argparse.ArgumentParser:
    return build_voice_parser(
        env, default_base_url=DEFAULT_BASE_URL, default_max_history=DEFAULT_MAX_HISTORY,
        default_history_ttl_s=DEFAULT_HISTORY_TTL_S, default_no_speech_s=DEFAULT_NO_SPEECH_S,
        default_silence_s=DEFAULT_SILENCE_S, poll_interval_s=POLL_INTERVAL_S,
    )


def run_voice_agent_cli(
    argv: list[str] | None = None, *,
    recorder_factory=None, transcriber_factory=None, client_factory=None,
    stop_event: threading.Event | None = None, on_ready: Callable[[], None] | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    backend, timeout_s, cwd, agent_argv = validate_voice_args(parser, args)
    try:
        validate_loopback_url(args.base_url)
        token = _read_token()
        client = (VoiceBridgeClient(args.base_url, token) if client_factory is None
                  else call_factory(client_factory, args.base_url, token))
    except ValueError as error:
        parser.error(str(error))

    transcriber = (WhisperTranscriber(args.model, args.device, args.compute_type, args.whisper_language or None)
                   if transcriber_factory is None else call_factory(transcriber_factory, args))
    if not args.no_preload and callable(getattr(transcriber, "preload", None)):
        transcriber.preload()
    if recorder_factory is None:
        recorder = PipeWireRecorder(silence_s=args.silence_s, no_speech_s=args.no_speech_s if args.no_speech_s > 0 else None, max_s=float(args.native_duration))
        follow_up_recorder = PipeWireRecorder(silence_s=args.silence_s, no_speech_s=None, max_s=float(args.native_duration))
    else:
        rec_val = call_factory(recorder_factory, args)
        recorder, follow_up_recorder = rec_val if isinstance(rec_val, tuple) and len(rec_val) == 2 else (rec_val, rec_val)

    responder, state_tracker, agent = None, None, None
    stop = stop_event if stop_event is not None else threading.Event()
    prev_sigterm = prev_sigint = None
    if threading.current_thread() is threading.main_thread():
        prev_sigterm = signal.signal(signal.SIGTERM, lambda _s, _f: stop.set())
        prev_sigint = signal.signal(signal.SIGINT, lambda _s, _f: stop.set())
    try:
        if backend == "agy-stream":
            try:
                responder = AgySession(
                    agy_cmd=args.agy_cmd, cwd=cwd, mode=args.mode, project=args.project,
                    model=args.agy_model, resume_id=args.resume, continue_last=args.continue_last,
                    timeout_s=timeout_s, log_fn=_log,
                )
            except ValueError as error:
                parser.error(str(error))
            state_tracker = RemoteStateTracker(
                path=args.state_file, cwd=cwd, mode=args.mode,
                conversation_id=responder.conversation_id or "", state="idle",
            )
            cmd_label = shlex.split(args.agy_cmd)[0]
        else:
            responder, cmd_label = AgentResponder(agent_argv, timeout_s=timeout_s), agent_argv[0]
        agent = VoiceAgent(
            client, recorder, transcriber, responder, native_duration=args.native_duration,
            max_reply_chars=args.max_reply_chars, max_history=args.max_history, system_prompt=args.system_prompt,
            next_round_mode=args.next_round_mode, history_ttl_s=args.history_ttl_s,
            show_thinking=not args.no_thinking, stream_replies=not args.no_stream,
            dismiss_on_empty=True, enable_voice_dismiss=True, follow_up_recorder=follow_up_recorder,
            state_tracker=state_tracker, enable_meta_commands=(backend == "agy-stream"), cwd=cwd, mode=args.mode,
        )
        _log(f"voice agent ready (bridge {args.base_url}, backend {backend}, cmd {cmd_label}, "
             f"next-round {args.next_round_mode}, timeout {timeout_s:g}s)")
        run_loop(agent, client, interval_s=args.poll_interval_s, stop_event=stop, on_ready=on_ready)
    except KeyboardInterrupt:
        stop.set()
    finally:
        try:
            if agent is not None:
                agent.stop(wait=True, timeout=5.0)
        finally:
            _close_optional(responder)
            if state_tracker is not None:
                state_tracker.close()
            for sig, prev in ((signal.SIGTERM, prev_sigterm), (signal.SIGINT, prev_sigint)):
                if prev is not None:
                    signal.signal(sig, prev)
    return 0


def main(argv: list[str] | None = None) -> int: return run_voice_agent_cli(argv)

if __name__ == "__main__":
    sys.exit(main())
