"""Audio capture, speech-to-text and Wayland paste backends for ``rayneo_dictate``.

Stdlib-only at import time; ``faster_whisper`` and ``numpy`` load lazily on the
first transcription. ``rayneo_dictate`` re-exports every public name here.
"""

from __future__ import annotations

import array
import io
import json
import math
import os
import select
import shutil
import subprocess
import sys
import threading
import time
from typing import Callable

CHANNEL1_NODE = "openrayneo.channel1"
SAMPLE_RATE = 16000
PIPE_POLL_S = 0.1
MAX_SMART_TURN_TAIL_S = 0.5
KEY_LEFTCTRL, KEY_LEFTSHIFT, KEY_V = 29, 42, 47
TERMINAL_WM_CLASSES = frozenset({
    "gnome-terminal-server", "org.gnome.terminal", "org.gnome.ptyxis", "ptyxis",
    "org.gnome.console", "kgx", "kitty", "alacritty", "foot", "footclient",
    "org.wezfurlong.wezterm", "wezterm", "com.mitchellh.ghostty", "ghostty",
    "tilix", "com.gexperts.tilix", "konsole", "org.kde.konsole", "xterm",
    "terminator", "com.raggesilver.blackbox", "blackbox", "warp", "dev.warp.warp",
})


# --- Wayland paste ---


def _default_runner(cmd: list[str], input: bytes | None = None) -> str:
    # wl-copy forks a clipboard server that keeps inherited pipes open, so only
    # capture output for query commands (gdbus).
    capture = subprocess.PIPE if cmd[0] == "gdbus" else subprocess.DEVNULL
    result = subprocess.run(cmd, input=input, stdout=capture, stderr=subprocess.DEVNULL,
                            check=True, timeout=5)
    return (result.stdout or b"").decode("utf-8", "replace")


def paste_keystroke(is_terminal: bool) -> list[str]:
    keys = [KEY_LEFTCTRL, KEY_LEFTSHIFT, KEY_V] if is_terminal else [KEY_LEFTCTRL, KEY_V]
    return ["ydotool", "key"] + [f"{k}:1" for k in keys] + [f"{k}:0" for k in reversed(keys)]


def paste_text(text: str, is_terminal: bool = False,
               runner: Callable[..., object] = _default_runner) -> list[list[str]]:
    """Copy ``text`` with ``wl-copy`` and send Ctrl+Shift+V (terminal) or Ctrl+V.

    Returns the commands issued; ``runner(cmd, input=bytes|None)`` executes them.
    """
    if not text:
        return []
    copy_cmd = ["wl-copy", "--type", "text/plain;charset=utf-8"]
    runner(copy_cmd, input=text.encode("utf-8"))
    key_cmd = paste_keystroke(is_terminal)
    runner(key_cmd, input=None)
    return [copy_cmd, key_cmd]


def is_terminal_wm_class(wm_class: str | None) -> bool:
    return bool(wm_class) and wm_class.strip().lower() in TERMINAL_WM_CLASSES


def parse_window_calls_output(output: str) -> str | None:
    """Extract the focused ``wm_class`` from Window Calls ``List`` gdbus output."""
    start, end = output.find("["), output.rfind("]")
    if start < 0 or end <= start:
        return None
    try:
        windows = json.loads(output[start:end + 1])
    except ValueError:
        return None
    for window in windows if isinstance(windows, list) else []:
        if isinstance(window, dict) and window.get("focus"):
            return window.get("wm_class") or window.get("wm_class_instance")
    return None


def focused_window_is_terminal(runner: Callable[..., object] = _default_runner,
                               env: dict | None = None) -> bool:
    """Detect a focused terminal on GNOME Wayland (Window Calls extension)."""
    env = os.environ if env is None else env
    mode = (env.get("RAYNEO_PASTE_MODE") or "").lower()
    if mode in ("terminal", "standard"):
        return mode == "terminal"
    try:
        output = runner(["gdbus", "call", "--session", "--dest", "org.gnome.Shell",
                         "--object-path", "/org/gnome/Shell/Extensions/Windows",
                         "--method", "org.gnome.Shell.Extensions.Windows.List"], input=None)
    except (OSError, subprocess.SubprocessError):
        return False
    return is_terminal_wm_class(parse_window_calls_output(str(output or "")))


# --- PipeWire recorder ---


def pcm_rms(chunk: bytes) -> float:
    samples = array.array("h")
    samples.frombytes(chunk[: len(chunk) - len(chunk) % 2])
    if not samples:
        return 0.0
    return math.sqrt(sum(s * s for s in samples) / len(samples)) / 32768.0


def pipe_reader(stream, poll_s: float = PIPE_POLL_S) -> Callable[[int], bytes | None]:
    """Return ``read(n)`` that waits at most ``poll_s`` for data.

    ``read`` returns ``None`` when nothing arrived in time (so the caller can
    re-check its stop conditions), ``b""`` at EOF, else up to ``n`` bytes.
    Streams without a real file descriptor (test doubles) fall back to
    ``stream.read``.
    """
    try:
        fd = stream.fileno()
    except (AttributeError, OSError, ValueError, io.UnsupportedOperation):
        return stream.read
    if not isinstance(fd, int) or isinstance(fd, bool) or fd < 0:
        return stream.read

    def read(n: int) -> bytes | None:
        ready, _, _ = select.select([fd], [], [], poll_s)
        return os.read(fd, n) if ready else None

    return read


def stop_process(proc, timeout_s: float = 2.0):
    """Terminate ``proc``, escalate to ``kill``, and always reap it."""
    proc.terminate()  # no-op for an already-reaped Popen
    try:
        proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=timeout_s)


def _eval_turn_detector(detector, pcm: bytes, rate: int):
    if hasattr(detector, "predict_pcm"):
        try:
            return detector.predict_pcm(pcm, sample_rate=rate, block_on_load=False)
        except TypeError:
            return detector.predict_pcm(pcm, sample_rate=rate)
    if hasattr(detector, "is_complete"):
        return bool(detector.is_complete(pcm, sample_rate=rate))
    return bool(detector(pcm))


class PipeWireRecorder:
    """Capture s16le mono PCM from ``openrayneo.channel1`` via pw-record/parecord.

    ``record(stop_event)`` returns when ``stop_event`` is set (key release /
    Crown exit), after ``silence_s`` of silence following speech (or semantic
    end-of-turn when ``turn_detector`` is supplied), or at ``max_s``.
    A recorder that stays alive without emitting PCM is still interrupted within
    ``PIPE_POLL_S`` because reads never block longer than that.
    """

    def __init__(self, target: str = CHANNEL1_NODE, rate: int = SAMPLE_RATE,
                 silence_rms: float = 0.005, silence_s: float = 1.2, max_s: float = 120.0,
                 no_speech_s: float | None = None, backend: str | None = None,
                 popen=subprocess.Popen, turn_detector=None,
                 min_silence_s: float = 1.2, max_pause_s: float = 4.5,
                 recheck_s: float = 0.5, short_speech_s: float = 1.0,
                 short_silence_s: float = 1.8, vad=None,
                 on_turn_eval: Callable[..., object] | None = None,
                 internal_native: bool = False):
        self.target, self.rate = target, rate
        self.silence_rms, self.silence_s, self.max_s = silence_rms, silence_s, max_s
        self.no_speech_s = no_speech_s
        self.turn_detector = turn_detector
        self.min_silence_s = max(0.1, float(min_silence_s))
        self.max_pause_s = max(self.min_silence_s, float(max_pause_s))
        self.recheck_s = max(0.1, float(recheck_s))
        self.short_speech_s = max(0.0, float(short_speech_s))
        self.short_silence_s = max(0.0, float(short_silence_s))
        self.vad = vad
        self.on_turn_eval = on_turn_eval
        self.internal_native = bool(internal_native)
        self.backend = backend or ("pw-record" if shutil.which("pw-record") else "parecord")
        self.popen = popen

    def command(self) -> list[str]:
        if self.backend == "parecord":
            cmd = ["parecord", f"--device={self.target}", "--raw", "--format=s16le",
                   f"--rate={self.rate}", "--channels=1", "--latency-msec=50"]
            if self.internal_native:
                cmd.extend(["--property=openrayneo.internal=native",
                            "--property=application.id=com.openrayneo.voice-agent"])
            return cmd
        cmd = ["pw-record", "--target", self.target, "--rate", str(self.rate),
               "--channels", "1", "--format", "s16", "--latency", "50ms", "--raw"]
        if self.internal_native:
            cmd.extend(["-P", '{ openrayneo.internal = "native" application.id = "com.openrayneo.voice-agent" }'])
        cmd.append("-")
        return cmd

    def record_stream(self, read: Callable[[int], bytes | None],
                      stop_event: threading.Event) -> bytes:
        chunk_bytes = int(self.rate * 0.1) * 2  # 100 ms
        max_tail_bytes = int(self.rate * MAX_SMART_TURN_TAIL_S) * 2
        captured = bytearray()
        heard_speech, speech_s, silent_for, pre_speech_s = False, 0.0, 0.0, 0.0
        speech_end_idx, pause_checked, detector_disabled = 0, False, False
        vad_stream, vad_disabled = None, False
        if self.vad is not None:
            try:
                vad_stream = self.vad.new_stream() if hasattr(self.vad, "new_stream") else self.vad
            except Exception as err:
                vad_disabled = True
                print(f"[PipeWireRecorder] VAD init failed ({err}); falling back to RMS {self.silence_rms:g}",
                      file=sys.stderr, flush=True)
        started = time.monotonic()
        while not stop_event.is_set() and time.monotonic() - started < self.max_s:
            if not heard_speech and self.no_speech_s is not None:
                if time.monotonic() - started >= self.no_speech_s:
                    return b""
            chunk = read(chunk_bytes)
            if chunk is None:  # no PCM within the poll window; re-check stop/max
                continue
            if not chunk:
                break
            captured.extend(chunk)
            seconds = len(chunk) / 2 / self.rate
            if vad_stream is not None and not vad_disabled:
                try:
                    is_speech = bool(vad_stream.is_speech(chunk, self.rate)
                                     if hasattr(vad_stream, "is_speech") else vad_stream(chunk))
                except Exception as err:
                    vad_disabled = True
                    print(f"[PipeWireRecorder] VAD failed ({err}); falling back to RMS {self.silence_rms:g}",
                          file=sys.stderr, flush=True)
                    is_speech = pcm_rms(chunk) >= self.silence_rms
            else:
                is_speech = pcm_rms(chunk) >= self.silence_rms
            if is_speech:
                heard_speech, silent_for, pause_checked = True, 0.0, False
                speech_s += seconds
                speech_end_idx = len(captured)
            elif heard_speech:
                silent_for += seconds
                if self.turn_detector is None or detector_disabled:
                    if silent_for >= self.silence_s - 1e-9:
                        break
                else:
                    if silent_for >= self.max_pause_s - 1e-9:
                        break
                    wait_s = (
                        self.min_silence_s
                        if (self.short_speech_s <= 0.0 or speech_s >= self.short_speech_s)
                        else min(self.max_pause_s, max(self.min_silence_s, self.short_silence_s))
                    )
                    if not pause_checked and silent_for >= wait_s - 1e-9:
                        pause_checked = True
                        eval_end = min(len(captured), speech_end_idx + max_tail_bytes)
                        eval_pcm = bytes(captured[: eval_end - (eval_end % 2)])
                        try:
                            pred = _eval_turn_detector(self.turn_detector, eval_pcm, self.rate)
                        except Exception as err:
                            detector_disabled = True
                            print(
                                f"[PipeWireRecorder] turn detector failed ({err}); "
                                f"falling back to {self.silence_s:g}s silence timer",
                                file=sys.stderr, flush=True,
                            )
                            if silent_for >= self.silence_s - 1e-9:
                                break
                        else:
                            if pred is None:
                                # Cold detector is loading asynchronously; use silence timer without stalling capture.
                                detector_disabled = True
                                if silent_for >= self.silence_s - 1e-9:
                                    break
                            else:
                                if self.on_turn_eval is not None:
                                    self.on_turn_eval(pred, silent_for)
                                complete = bool(pred.complete) if hasattr(pred, "complete") else bool(pred)
                                if complete:
                                    break
            elif self.no_speech_s is not None:
                pre_speech_s += seconds
                if pre_speech_s >= self.no_speech_s or time.monotonic() - started >= self.no_speech_s:
                    return b""
        return bytes(captured[: len(captured) - len(captured) % 2])

    def record(self, stop_event: threading.Event) -> bytes:
        proc = self.popen(self.command(), stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        try:
            pcm = self.record_stream(pipe_reader(proc.stdout), stop_event)
            if not pcm and not stop_event.is_set():
                try:
                    rc = proc.wait(timeout=0.05)
                except subprocess.TimeoutExpired:
                    rc = None
                if isinstance(rc, int) and rc != 0:
                    raise RuntimeError(f"{self.backend} exited with status {rc}")
            return pcm
        finally:
            stop_process(proc)
            if proc.stdout is not None:
                proc.stdout.close()


# --- faster-whisper transcriber (lazy, persistent) ---


def _preload_cuda_libs() -> None:
    """Preload PyPI nvidia-cublas/cudnn wheels when system CUDA 12 libs are absent."""
    import ctypes
    import glob
    import importlib.util

    for pkg in ("nvidia.cublas", "nvidia.cudnn"):
        try:
            spec = importlib.util.find_spec(pkg)
        except ModuleNotFoundError:
            continue
        for loc in (spec.submodule_search_locations or ()) if spec else ():
            for path in sorted(glob.glob(os.path.join(loc, "lib", "lib*.so*"))):
                try:
                    ctypes.CDLL(path, mode=ctypes.RTLD_GLOBAL)
                except OSError:
                    pass


class WhisperTranscriber:
    """Persistent CUDA faster-whisper model, loaded on first use (or ``preload``)."""

    def __init__(self, model: str = "large-v3-turbo", device: str = "cuda",
                 compute_type: str = "float16", language: str | None = "en"):
        self.model_name, self.device = model, device
        self.compute_type, self.language = compute_type, language
        self._model = None
        self._lock = threading.Lock()

    def preload(self):
        with self._lock:
            if self._model is None:
                if self.device != "cpu":
                    _preload_cuda_libs()
                from faster_whisper import WhisperModel  # lazy: optional dependency
                self._model = WhisperModel(self.model_name, device=self.device,
                                           compute_type=self.compute_type)
            return self._model

    def transcribe(self, pcm: bytes, rate: int = SAMPLE_RATE) -> str:
        if len(pcm) < rate * 2 // 4:  # < 250 ms of audio
            return ""
        import numpy as np  # lazy: optional dependency
        model = self.preload()
        audio = np.frombuffer(pcm, dtype=np.int16).astype(np.float32) / 32768.0
        segments, _ = model.transcribe(audio, language=self.language, beam_size=5,
                                       vad_filter=True, condition_on_previous_text=False)
        return " ".join(s.text.strip() for s in segments).strip()
