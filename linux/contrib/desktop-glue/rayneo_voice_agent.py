#!/usr/bin/env python3
r"""Two-way voice coding-agent loop for RayNeo iO glasses (``0x0d`` native AI).

Pipeline: "Hey RayNeo" or Smart Crown wake (``GET /v1/assistant/native``)
-> ``POST /v1/assistant/native/start`` + PipeWire ``openrayneo.channel1`` PCM
-> local CUDA ``faster-whisper`` -> immediate ``POST /v1/assistant/native/asr``
-> single ``Thinking...`` cue + incremental streaming CLI deltas
-> ``POST /v1/assistant/native/reply`` -> automatic ``next_round`` listening so
you can speak a follow-up directly or say "bye"/"done" to dismiss via
``POST /v1/assistant/native/exit`` (``0x0d type=7``).

Run with persistent GPU Whisper::

    uv run --no-project --with faster-whisper \
        --with nvidia-cublas-cu12 --with nvidia-cudnn-cu12 \
        python rayneo_voice_agent.py --preset agy

If you also run ``rayneo_dictate.py --daemon`` for hotkey push-to-talk, pass
``--crown-mode off`` (or ``OPENRAYNEO_CROWN_MODE=off``) to ``rayneo_dictate.py``
so only this agent handles ``0x0d`` Smart Crown wakes.
"""

from __future__ import annotations

import argparse
import inspect
import math
import os
import signal
import sys
import threading
import time
from typing import Callable

_GLUE_DIR = os.path.dirname(os.path.abspath(__file__))
if _GLUE_DIR not in sys.path:
    sys.path.insert(0, _GLUE_DIR)

from dictate_backends import PipeWireRecorder, WhisperTranscriber  # noqa: E402
from rayneo_dictate import (  # noqa: E402
    BRIDGE_ERRORS, BridgeClient, BridgeHTTPError, CrownPoller,
    DEFAULT_BASE_URL, POLL_INTERVAL_S, _read_token, is_timeout,
)
from voice_agent_responder import (  # noqa: E402
    AGENT_POLL_S, AGENT_PRESETS, AgentCommandError, AgentResponder, AgentTimeoutError,
    DEFAULT_AGENT_TIMEOUT_S, DEFAULT_HUD_SYSTEM_PROMPT, DISMISS_PHRASES, MAX_REPLY_CHARS,
    THINKING_TEXT, TurnCancelledError, clip_reply, format_prompt, is_dismiss_phrase,
    resolve_agent_argv,
)

DEFAULT_MAX_HISTORY = 6
DEFAULT_HISTORY_TTL_S = 600.0
DEFAULT_NO_SPEECH_S = 6.0
DEFAULT_SILENCE_S = 0.7
STREAM_UPDATE_INTERVAL_S = 0.30

__all__ = [
    "AGENT_POLL_S", "AGENT_PRESETS", "AgentCommandError", "AgentResponder",
    "AgentTimeoutError", "DEFAULT_AGENT_TIMEOUT_S", "DEFAULT_HUD_SYSTEM_PROMPT",
    "DEFAULT_MAX_HISTORY", "DISMISS_PHRASES", "MAX_REPLY_CHARS", "THINKING_TEXT",
    "TurnCancelledError", "VoiceAgent", "VoiceBridgeClient", "build_parser",
    "clip_reply", "format_prompt", "is_dismiss_phrase", "main", "resolve_agent_argv",
    "run_loop",
]


def _log(message: str) -> None:
    print(f"[rayneo_voice_agent] {message}", file=sys.stderr, flush=True)


class VoiceBridgeClient(BridgeClient):
    """Loopback-only bridge client with v2 ``0x0d`` ASR echo, streaming reply, and exit."""

    def post_native_asr(self, wake_id: str, text: str, final: bool = True) -> dict:
        return self._request("POST", "/v1/assistant/native/asr",
                             {"wakeID": wake_id, "text": text, "final": bool(final)})

    def post_native_reply(self, wake_id: str, text: str, query: str = "",
                          final: bool = True) -> dict:
        body: dict = {"wakeID": wake_id, "text": text, "query": query}
        if not final:
            body["final"] = False
        return self._request("POST", "/v1/assistant/native/reply", body)

    def exit_native(self, wake_id: str | None = None) -> dict:
        body = {"wakeID": wake_id} if wake_id else {}
        return self._request("POST", "/v1/assistant/native/exit", body)


def _capture_pcm(recorder, stop_event: threading.Event) -> bytes:
    return recorder(stop_event) if callable(recorder) else recorder.record(stop_event)


def _transcribe_pcm(transcriber, pcm: bytes) -> str:
    return (transcriber(pcm) if callable(transcriber) else transcriber.transcribe(pcm)) or ""


def _accepts_on_delta(fn) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return "on_delta" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )


def _invoke_responder(
    responder, prompt: str, cancel_event: threading.Event,
    on_delta: Callable[[str], None] | None = None,
) -> str:
    if callable(responder):
        if on_delta is not None and _accepts_on_delta(responder):
            return responder(prompt, cancel_event, on_delta=on_delta) or ""
        return responder(prompt, cancel_event) or ""
    if on_delta is not None and _accepts_on_delta(responder.respond):
        return responder.respond(prompt, cancel_event=cancel_event, on_delta=on_delta) or ""
    return responder.respond(prompt, cancel_event=cancel_event) or ""


class VoiceAgent:
    """Drives one ``0x0d`` voice turn at a time with streaming, thinking dots, and dismiss."""

    def __init__(
        self, client: VoiceBridgeClient, recorder, transcriber, responder,
        native_duration: int = 60, max_reply_chars: int = MAX_REPLY_CHARS,
        max_history: int = DEFAULT_MAX_HISTORY, system_prompt: str = "",
        next_round_mode: str = "follow-up", history_ttl_s: float = 0.0,
        show_thinking: bool = False, stream_replies: bool = False,
        dismiss_on_empty: bool = False, enable_voice_dismiss: bool = False,
        follow_up_recorder=None, monotonic: Callable[[], float] = time.monotonic,
    ):
        self.client, self.recorder, self.transcriber, self.responder = client, recorder, transcriber, responder
        self.follow_up_recorder = follow_up_recorder if follow_up_recorder is not None else recorder
        self.native_duration, self.max_reply_chars = native_duration, max_reply_chars
        self.max_history, self.system_prompt = max_history, system_prompt
        self.next_round_mode = next_round_mode
        self.history_ttl_s = max(0.0, float(history_ttl_s))
        self.show_thinking = bool(show_thinking)
        self.stream_replies = bool(stream_replies)
        self.dismiss_on_empty = bool(dismiss_on_empty)
        self.enable_voice_dismiss = bool(enable_voice_dismiss)
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop_event: threading.Event | None = None
        self._cancel_event: threading.Event | None = None
        self._wake_id: str | None = None
        self._history: list[tuple[str, str]] = []
        self._last_turn_at: float | None = None
        self.last_transcript, self.last_reply = "", ""

    @property
    def busy(self) -> bool:
        thread = self._thread
        return thread is not None and thread.is_alive()

    @property
    def history(self) -> list[tuple[str, str]]:
        with self._lock:
            return list(self._history)

    def _cancel_locked(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()
        if self._cancel_event is not None:
            self._cancel_event.set()

    def _exit_native(self, wake_id: str | None) -> None:
        exit_fn = getattr(self.client, "exit_native", None)
        if not callable(exit_fn):
            return
        try:
            exit_fn(wake_id)
        except BRIDGE_ERRORS as error:
            if not (isinstance(error, BridgeHTTPError) and error.status == 409):
                _log(f"exit native failed: {error}")

    def start_turn(self, event: dict) -> bool:
        wake_id = event.get("wakeID")
        kind = event.get("kind") or "wake"
        with self._lock:
            if not wake_id:
                return False
            if kind == "next_round" and self.next_round_mode == "hold":
                # Strix OS auto-emits 0x0d type=11 right after type=12; hold keeps the answer visible.
                return True
            if kind == "next_round" and self.next_round_mode == "dismiss":
                self._cancel_locked()
                self._wake_id = None
                dismiss_id = wake_id
            else:
                dismiss_id = None
        if dismiss_id is not None:
            self._exit_native(dismiss_id)
            return True

        with self._lock:
            if self.busy:
                if self._wake_id != wake_id:
                    self._cancel_locked()
                return False
            if kind == "wake":
                expired = (
                    self.history_ttl_s <= 0.0
                    or self._last_turn_at is None
                    or (self._monotonic() - self._last_turn_at) > self.history_ttl_s
                )
                if expired:
                    self._history.clear()
            history_snapshot = list(self._history)
            try:
                self.client.start_native_assistant(wake_id, duration=self.native_duration)
            except BRIDGE_ERRORS as error:
                if is_timeout(error) and not isinstance(self.client, BridgeClient):
                    self._stop_native(wake_id)
                raise
            stop_event = threading.Event()
            cancel_event = threading.Event()
            self._wake_id = wake_id
            self._stop_event = stop_event
            self._cancel_event = cancel_event
            self._thread = threading.Thread(
                target=self._run_turn,
                args=(wake_id, kind, stop_event, cancel_event, history_snapshot),
                name="rayneo-voice-turn",
                daemon=True,
            )
            self._thread.start()
            return True

    def on_exit(self, event: dict) -> None:
        event_wake = event.get("wakeID")
        with self._lock:
            if not self.busy or event_wake in (None, self._wake_id):
                if self.history_ttl_s <= 0.0:
                    self._history.clear()
                self._cancel_locked()

    def sync_snapshot(self, snapshot: dict) -> None:
        """Cancel obsolete turns when disconnect or takeover clears wake without bumping sequence."""
        if not isinstance(snapshot, dict):
            return
        active = bool(snapshot.get("active"))
        snap_wake = snapshot.get("wakeID")
        with self._lock:
            if not active:
                if self.history_ttl_s <= 0.0:
                    self._history.clear()
                self._cancel_locked()
            elif self._wake_id is not None and snap_wake != self._wake_id:
                self._cancel_locked()

    def stop(self, wait: bool = True, timeout: float | None = None) -> None:
        with self._lock:
            self._cancel_locked()
            thread = self._thread
        if wait and thread is not None and thread is not threading.current_thread():
            thread.join(timeout)

    def wait(self, timeout: float | None = None) -> None:
        thread = self._thread
        if thread is not None:
            thread.join(timeout)

    def _stop_native(self, wake_id: str) -> None:
        try:
            self.client.stop_native_assistant(wake_id)
        except BRIDGE_ERRORS as error:
            _log(f"stop native capture failed: {error}")

    def _post_reply_safe(
        self, wake_id: str, text: str, query: str,
        cancel_event: threading.Event, final: bool = True,
    ) -> bool:
        if cancel_event.is_set():
            return False
        try:
            if final:
                self.client.post_native_reply(wake_id, text, query)
            else:
                self.client.post_native_reply(wake_id, text, query, final=False)
            return True
        except BridgeHTTPError as error:
            if error.status == 409:
                _log(f"turn {wake_id} superseded before reply; skipping overwrite")
            else:
                _log(f"post reply failed: {error}")
            return False
        except BRIDGE_ERRORS as error:
            _log(f"post reply failed: {error}")
            return False

    def _post_error(self, wake_id: str, msg: str, query: str, cancel_event: threading.Event) -> None:
        cap = min(self.max_reply_chars, MAX_REPLY_CHARS)
        self._post_reply_safe(wake_id, clip_reply(f"Error: {msg}", cap), clip_reply(query, cap), cancel_event)

    def _run_turn(
        self, wake_id: str, kind: str, stop_event: threading.Event,
        cancel_event: threading.Event, history_snapshot: list[tuple[str, str]],
    ) -> None:
        recorder = self.follow_up_recorder if kind == "next_round" else self.recorder
        capture_stopped = False
        try:
            try:
                pcm = _capture_pcm(recorder, stop_event)
            except Exception as error:
                _log(f"recorder failed for {wake_id}: {error}")
                capture_stopped = True
                self._stop_native(wake_id)
                self._post_error(wake_id, f"recorder failed: {error or type(error).__name__}", "", cancel_event)
                return
            if cancel_event.is_set():
                return

            try:
                transcript = _transcribe_pcm(self.transcriber, pcm).strip()
            except Exception as error:
                _log(f"transcription failed for {wake_id}: {error}")
                capture_stopped = True
                self._stop_native(wake_id)
                self._post_error(wake_id, f"transcription failed: {error or type(error).__name__}", "", cancel_event)
                return
            if cancel_event.is_set():
                return
            if not transcript:
                if self.dismiss_on_empty and kind != "next_round":
                    _log(f"no speech on {kind}; closing native assistant")
                    capture_stopped = True
                    self._exit_native(wake_id)
                return
            self.last_transcript = transcript
            _log(f"{kind} heard: {transcript!r}")
            if self.enable_voice_dismiss and is_dismiss_phrase(transcript):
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
                    err_q = "" if error.status == 413 else transcript
                    self._post_error(wake_id, f"ASR failed: {error}", err_q, cancel_event)
                return
            except BRIDGE_ERRORS as error:
                _log(f"post ASR failed: {error}")
                self._post_error(wake_id, f"ASR failed: {error}", transcript, cancel_event)
                return

            if cancel_event.is_set():
                return
            if self.show_thinking:
                self._post_reply_safe(wake_id, THINKING_TEXT, transcript, cancel_event, final=False)

            last_stream_at, sent_text = [0.0], [""]
            stream_cap = max(1, self.max_reply_chars - 3)

            def _on_delta(accumulated: str) -> None:
                if not self.stream_replies or cancel_event.is_set():
                    return
                body = accumulated.lstrip()[:stream_cap]
                # Hold back 1 char so final=True always has a non-empty tail on append-only 0x0d type=32.
                if len(body) - len(sent_text[0]) <= 1 or not body.startswith(sent_text[0]):
                    return
                now = self._monotonic()
                if last_stream_at[0] and (now - last_stream_at[0]) < STREAM_UPDATE_INTERVAL_S:
                    return
                delta = body[len(sent_text[0]): len(body) - 1]
                if delta and self._post_reply_safe(wake_id, delta, transcript, cancel_event, final=False):
                    last_stream_at[0] = now
                    sent_text[0] += delta

            prompt = format_prompt(transcript, history_snapshot, self.system_prompt)
            try:
                raw_answer = _invoke_responder(
                    self.responder, prompt, cancel_event,
                    on_delta=_on_delta if self.stream_replies else None,
                )
            except TurnCancelledError:
                return
            except Exception as error:
                _log(f"agent failed for {wake_id}: {error}")
                self._post_error(wake_id, str(error) or type(error).__name__, transcript, cancel_event)
                return

            if cancel_event.is_set():
                return
            answer = clip_reply(raw_answer, self.max_reply_chars)
            if not answer:
                self._post_error(wake_id, "agent returned an empty reply", transcript, cancel_event)
                return
            if sent_text[0]:
                if answer.startswith(sent_text[0]):
                    final_chunk = answer[len(sent_text[0]):]
                else:
                    prefix = 0
                    for a_ch, s_ch in zip(answer, sent_text[0]):
                        if a_ch != s_ch:
                            break
                        prefix += 1
                    final_chunk = answer[prefix:]
                final_chunk = final_chunk or " "
            else:
                final_chunk = answer
            if self._post_reply_safe(wake_id, final_chunk, transcript, cancel_event, final=True):
                self.last_reply = answer
                _log(f"replied ({len(answer)} chars)")
                with self._lock:
                    if not cancel_event.is_set():
                        self._last_turn_at = self._monotonic()
                        if self.max_history > 0:
                            self._history.append((transcript, answer))
                            if len(self._history) > self.max_history:
                                self._history = self._history[-self.max_history:]
                        else:
                            self._history.clear()
        except Exception as error:
            _log(f"voice turn failed: {error}")
        finally:
            if not capture_stopped:
                self._stop_native(wake_id)
            with self._lock:
                if self._wake_id == wake_id:
                    self._wake_id = None
                    self._stop_event = None
                    self._cancel_event = None


def run_loop(
    agent: VoiceAgent, client: VoiceBridgeClient, stop_event: threading.Event | None = None,
    interval_s: float = POLL_INTERVAL_S,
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

    poller = CrownPoller(client, on_wake, on_exit=agent.on_exit)
    while not stop.is_set():
        try:
            snapshot = poller.poll_once()
        except BRIDGE_ERRORS:
            pass
        else:
            agent.sync_snapshot(snapshot)
        stop.wait(interval)


def _positive_finite(parser: argparse.ArgumentParser, name: str, value: float) -> float:
    val = float(value)
    if not math.isfinite(val) or val <= 0:
        parser.error(f"{name} must be finite and positive")
    return val


def build_parser(env: dict | None = None) -> argparse.ArgumentParser:
    env = os.environ if env is None else env
    parser = argparse.ArgumentParser(
        prog="rayneo_voice_agent.py",
        description="RayNeo iO two-way 0x0d voice agent loop (Whisper ASR -> streaming CLI agent -> reply).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--base-url", default=env.get("OPENRAYNEO_PRIMARY_URL", DEFAULT_BASE_URL))
    parser.add_argument("--preset", choices=tuple(AGENT_PRESETS), default="agy",
                        help="built-in coding agent preset (default: agy)")
    parser.add_argument("--agent-cmd", default=None,
                        help="custom command argv (shlex-split, no shell; optional {prompt} placeholder)")
    parser.add_argument("--timeout-s", type=float, default=DEFAULT_AGENT_TIMEOUT_S)
    parser.add_argument("--max-reply-chars", type=int, default=MAX_REPLY_CHARS)
    parser.add_argument("--max-history", type=int, default=DEFAULT_MAX_HISTORY)
    parser.add_argument("--history-ttl-s", type=float, default=DEFAULT_HISTORY_TTL_S,
                        help="keep rolling context across long-press wakes within N seconds (0=clear on wake)")
    parser.add_argument("--next-round-mode", choices=("follow-up", "hold", "dismiss"), default="follow-up",
                        help="action on 0x0d type=11 next_round: follow-up (default), hold, or dismiss")
    parser.add_argument("--system-prompt", default=DEFAULT_HUD_SYSTEM_PROMPT,
                        help="instruction prepended to agent prompts (pass '' to disable)")
    parser.add_argument("--no-thinking", action="store_true",
                        help="skip the single 'Thinking...' cue before streaming starts")
    parser.add_argument("--no-stream", action="store_true",
                        help="disable incremental delta streaming before final reply")
    for flag, default in (("--model", "large-v3-turbo"), ("--device", "cuda"),
                          ("--compute-type", "float16")):
        parser.add_argument(flag, default=default)
    parser.add_argument("--whisper-language", default="en", help="'' for auto-detect")
    parser.add_argument("--silence-s", type=float, default=DEFAULT_SILENCE_S)
    parser.add_argument("--no-speech-s", type=float, default=DEFAULT_NO_SPEECH_S,
                        help="auto-stop and dismiss if no speech starts within N seconds (0=off)")
    parser.add_argument("--native-duration", type=int, default=60)
    parser.add_argument("--poll-interval-s", type=float, default=POLL_INTERVAL_S)
    parser.add_argument("--no-preload", action="store_true", help="load Whisper on first use")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        agent_argv = resolve_agent_argv(args.preset, args.agent_cmd)
    except ValueError as error:
        parser.error(str(error))
    _positive_finite(parser, "--timeout-s", args.timeout_s)
    _positive_finite(parser, "--poll-interval-s", args.poll_interval_s)
    _positive_finite(parser, "--silence-s", args.silence_s)
    if args.max_reply_chars <= 0:
        parser.error("--max-reply-chars must be positive")
    if args.max_history < 0:
        parser.error("--max-history must be non-negative")
    if not (10 <= args.native_duration <= 600):
        parser.error("--native-duration must be between 10 and 600")
    for name, val in (("--history-ttl-s", args.history_ttl_s),
                      ("--no-speech-s", args.no_speech_s)):
        if not math.isfinite(val) or val < 0:
            parser.error(f"{name} must be finite and non-negative")

    try:
        client = VoiceBridgeClient(args.base_url, _read_token())
    except ValueError as error:
        parser.error(str(error))
    transcriber = WhisperTranscriber(
        args.model, args.device, args.compute_type, args.whisper_language or None,
    )
    if not args.no_preload:
        transcriber.preload()
    recorder = PipeWireRecorder(
        silence_s=args.silence_s,
        no_speech_s=args.no_speech_s if args.no_speech_s > 0 else None,
        max_s=float(args.native_duration),
    )
    follow_up_recorder = PipeWireRecorder(
        silence_s=args.silence_s,
        no_speech_s=None,
        max_s=float(args.native_duration),
    )
    responder = AgentResponder(agent_argv, timeout_s=args.timeout_s)
    agent = VoiceAgent(
        client, recorder, transcriber, responder,
        native_duration=args.native_duration,
        max_reply_chars=args.max_reply_chars,
        max_history=args.max_history,
        system_prompt=args.system_prompt,
        next_round_mode=args.next_round_mode,
        history_ttl_s=args.history_ttl_s,
        show_thinking=not args.no_thinking,
        stream_replies=not args.no_stream,
        dismiss_on_empty=True,
        enable_voice_dismiss=True,
        follow_up_recorder=follow_up_recorder,
    )
    stop_event = threading.Event()

    def _on_signal(_signum, _frame) -> None:
        stop_event.set()

    prev_sigterm = prev_sigint = None
    if threading.current_thread() is threading.main_thread():
        prev_sigterm = signal.signal(signal.SIGTERM, _on_signal)
        prev_sigint = signal.signal(signal.SIGINT, _on_signal)

    _log(f"voice agent ready (bridge {args.base_url}, cmd {agent_argv[0]}, "
         f"next-round {args.next_round_mode}, timeout {args.timeout_s:g}s)")
    try:
        run_loop(agent, client, interval_s=args.poll_interval_s, stop_event=stop_event)
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        agent.stop(wait=True, timeout=5.0)
        if prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)
        if prev_sigint is not None:
            signal.signal(signal.SIGINT, prev_sigint)
    return 0


if __name__ == "__main__":
    sys.exit(main())
