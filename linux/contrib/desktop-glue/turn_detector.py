#!/usr/bin/env python3
"""Local audio-native semantic turn detector (Pipecat Smart Turn v3 ONNX).

Stdlib-only at import time; ``numpy``, ``onnxruntime``, ``huggingface_hub``, and
``faster_whisper.feature_extractor`` load lazily on first inference or ``preload()``.

Designed for speakers who pause mid-thought or stutter: on a short pause
(default ``0.5s``), Smart Turn v3 evaluates acoustic cadence and linguistic
completeness on the trailing 8 seconds of 16 kHz PCM in ~20 ms on CPU.
Complete utterances stop promptly; incomplete pauses extend patience up to
``--max-pause-s`` (default ``3.5s``) and reset whenever speech resumes.

Live mic check against the RayNeo iO virtual mic (or default system mic)::

    uv run --no-project --with faster-whisper --with nvidia-cublas-cu12 --with nvidia-cudnn-cu12 \\
        python linux/contrib/desktop-glue/turn_detector.py --live-test
"""

from __future__ import annotations

import argparse
import dataclasses
import math
import os
import sys
import threading
import time
from typing import Callable

SMART_TURN_REPO_ID = "pipecat-ai/smart-turn-v3"
SMART_TURN_FILENAME = "smart-turn-v3.2-cpu.onnx"
SMART_TURN_WINDOW_S = 8
SMART_TURN_SAMPLE_RATE = 16000
SMART_TURN_SAMPLES = SMART_TURN_WINDOW_S * SMART_TURN_SAMPLE_RATE
SMART_TURN_FRAMES = 800

ENDPOINT_MODES = ("timer", "smart")
DEFAULT_TURN_THRESHOLD = 0.5
DEFAULT_MIN_SILENCE_S = 0.5
DEFAULT_MAX_PAUSE_S = 3.5
DEFAULT_RECHECK_S = 0.5


@dataclasses.dataclass(frozen=True)
class TurnPrediction:
    """Result of one semantic end-of-turn evaluation."""

    complete: bool
    probability: float
    elapsed_ms: float


class TurnDetectorError(RuntimeError):
    """Raised when Smart Turn model loading or ONNX inference fails."""


def prepare_smart_turn_audio(pcm: bytes, sample_rate: int = SMART_TURN_SAMPLE_RATE):
    """Decode s16le mono PCM, keep/left-pad to 8 s, and apply zero-mean/unit-var norm.

    Matches ``pipecat-ai/smart-turn`` (``truncate_audio_to_last_n_seconds`` +
    ``WhisperFeatureExtractor(chunk_length=8, do_normalize=True)``) exactly.
    """
    if sample_rate != SMART_TURN_SAMPLE_RATE:
        raise ValueError(f"Smart Turn requires {SMART_TURN_SAMPLE_RATE} Hz audio, got {sample_rate}")
    import numpy as np  # lazy: optional dependency

    even = len(pcm) - (len(pcm) % 2)
    if even < 2:
        return np.zeros(SMART_TURN_SAMPLES, dtype=np.float32)
    audio = np.frombuffer(pcm[:even], dtype="<i2").astype(np.float32) / 32768.0
    if len(audio) > SMART_TURN_SAMPLES:
        padded = audio[-SMART_TURN_SAMPLES:]
    elif len(audio) < SMART_TURN_SAMPLES:
        padded = np.pad(audio, (SMART_TURN_SAMPLES - len(audio), 0), mode="constant")
    else:
        padded = audio
    mean = float(padded.mean())
    var = float(padded.var())
    return ((padded - mean) / math.sqrt(var + 1e-7)).astype(np.float32, copy=False)


def _default_feature_extractor():
    from faster_whisper.feature_extractor import FeatureExtractor  # lazy

    extractor = FeatureExtractor(
        feature_size=80,
        sampling_rate=SMART_TURN_SAMPLE_RATE,
        hop_length=160,
        chunk_length=SMART_TURN_WINDOW_S,
        n_fft=400,
    )

    def _extract(normed_audio):
        feats = extractor(normed_audio, padding=0).astype("float32", copy=False)
        if feats.shape != (80, SMART_TURN_FRAMES):
            raise ValueError(f"unexpected Smart Turn feature shape {feats.shape}")
        return feats[None, :, :]

    return _extract


def _default_session_factory(model_path: str, intra_op_threads: int):
    import onnxruntime as ort  # lazy

    opts = ort.SessionOptions()
    opts.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    opts.inter_op_num_threads = 1
    opts.intra_op_num_threads = max(1, int(intra_op_threads))
    opts.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
    return ort.InferenceSession(model_path, sess_options=opts, providers=["CPUExecutionProvider"])


def _default_model_resolver(repo_id: str, filename: str) -> str:
    from huggingface_hub import hf_hub_download  # lazy

    return hf_hub_download(repo_id=repo_id, filename=filename)


class SmartTurnDetector:
    """Lazy, thread-safe local ONNX wrapper around Pipecat Smart Turn v3."""

    def __init__(
        self,
        threshold: float = DEFAULT_TURN_THRESHOLD,
        model_path: str | None = None,
        repo_id: str = SMART_TURN_REPO_ID,
        filename: str = SMART_TURN_FILENAME,
        intra_op_threads: int = 2,
        session_factory: Callable[[str, int], object] | None = None,
        feature_extractor: Callable[[object], object] | None = None,
        model_resolver: Callable[[str, str], str] | None = None,
    ):
        thresh = float(threshold)
        if not math.isfinite(thresh) or not (0.0 < thresh < 1.0):
            raise ValueError(f"threshold must be finite and in (0, 1), got {threshold!r}")
        self.threshold = thresh
        self.model_path = model_path
        self.repo_id = repo_id
        self.filename = filename
        self.intra_op_threads = max(1, int(intra_op_threads))
        self._session_factory = session_factory or _default_session_factory
        self._feature_extractor_factory = feature_extractor
        self._model_resolver = model_resolver or _default_model_resolver
        self._session = None
        self._extract = None
        self._resolved_path: str | None = None
        self._lock = threading.Lock()
        self._loading = False
        self._load_error: Exception | None = None

    @property
    def resolved_path(self) -> str | None:
        return self._resolved_path

    @property
    def ready(self) -> bool:
        return self._session is not None and self._extract is not None

    def _load_locked(self) -> None:
        try:
            if self._session is None:
                path = self.model_path or self._model_resolver(self.repo_id, self.filename)
                self._resolved_path = path
                self._session = self._session_factory(path, self.intra_op_threads)
            if self._extract is None:
                self._extract = (
                    self._feature_extractor_factory
                    if self._feature_extractor_factory is not None
                    else _default_feature_extractor()
                )
        except Exception as err:
            self._load_error = err
            raise TurnDetectorError(f"Smart Turn load failed: {err}") from err
        self._load_error = None

    def preload(self):
        """Download (if needed) and initialize the ONNX session and feature extractor."""
        with self._lock:
            self._load_locked()
            return self._session

    def start_preload_async(self) -> None:
        """Kick off background preload once so live capture never stalls on cold load."""
        with self._lock:
            if self.ready or self._loading:
                return
            self._loading = True

        def _worker() -> None:
            try:
                self.preload()
            except TurnDetectorError:
                pass
            finally:
                with self._lock:
                    self._loading = False

        threading.Thread(target=_worker, name="smart-turn-preload", daemon=True).start()

    def predict_pcm(
        self, pcm: bytes, sample_rate: int = SMART_TURN_SAMPLE_RATE, *, block_on_load: bool = True,
    ) -> TurnPrediction | None:
        """Score whether the speaker finished their turn on raw s16le mono PCM.

        When ``block_on_load=False`` and the ONNX session is not yet warm, kicks
        off a background preload and returns ``None`` so active audio capture
        never stalls waiting on a download or model init.
        """
        if sample_rate != SMART_TURN_SAMPLE_RATE:
            raise ValueError(f"Smart Turn requires {SMART_TURN_SAMPLE_RATE} Hz audio, got {sample_rate}")
        if len(pcm) < 2:
            return TurnPrediction(complete=False, probability=0.0, elapsed_ms=0.0)
        if not block_on_load and not self.ready:
            if self._load_error is not None:
                raise TurnDetectorError(f"Smart Turn load failed: {self._load_error}") from self._load_error
            self.start_preload_async()
            return None
        started = time.monotonic()
        with self._lock:
            if not self.ready:
                self._load_locked()
            try:
                normed = prepare_smart_turn_audio(pcm, sample_rate=sample_rate)
                features = self._extract(normed)
                outputs = self._session.run(None, {"input_features": features})
            except ValueError:
                raise
            except Exception as err:
                raise TurnDetectorError(f"Smart Turn inference failed: {err}") from err
        raw = outputs[0]
        while isinstance(raw, (list, tuple)):
            raw = raw[0]
        prob = float(raw.item() if hasattr(raw, "item") else raw)
        prob = max(0.0, min(1.0, prob))
        elapsed_ms = (time.monotonic() - started) * 1000.0
        return TurnPrediction(complete=prob >= self.threshold, probability=prob, elapsed_ms=elapsed_ms)

    def is_complete(self, pcm: bytes, sample_rate: int = SMART_TURN_SAMPLE_RATE) -> bool:
        pred = self.predict_pcm(pcm, sample_rate=sample_rate)
        return bool(pred and pred.complete)


def add_endpoint_flags(
    parser: argparse.ArgumentParser,
    *,
    env: dict | None = None,
    default_mode: str | None = None,
    default_min_silence_s: float = DEFAULT_MIN_SILENCE_S,
    default_max_pause_s: float = DEFAULT_MAX_PAUSE_S,
) -> None:
    """Attach shared adaptive-endpointing CLI flags to a voice/dictate parser."""
    env = os.environ if env is None else env
    env_mode = (env.get("OPENRAYNEO_ENDPOINT_MODE") or "").strip().lower()
    mode_default = env_mode or default_mode or "timer"
    parser.add_argument(
        "--endpoint-mode", choices=ENDPOINT_MODES, default=mode_default,
        help="end-of-speech mode: timer (fixed --silence-s) or smart (Smart Turn v3 ONNX)",
    )
    parser.add_argument(
        "--turn-threshold", type=float, default=DEFAULT_TURN_THRESHOLD,
        help=f"Smart Turn completion probability threshold in (0, 1) (default {DEFAULT_TURN_THRESHOLD})",
    )
    parser.add_argument(
        "--min-silence-s", type=float, default=default_min_silence_s,
        help=f"pause duration before first Smart Turn check (default {default_min_silence_s}s)",
    )
    parser.add_argument(
        "--max-pause-s", type=float, default=default_max_pause_s,
        help=f"hard patience ceiling while Smart Turn predicts incomplete (default {default_max_pause_s}s)",
    )
    parser.add_argument(
        "--turn-recheck-s", type=float, default=DEFAULT_RECHECK_S,
        help=f"interval between Smart Turn re-checks during a pause (default {DEFAULT_RECHECK_S}s)",
    )
    parser.add_argument(
        "--turn-model-path", default=env.get("OPENRAYNEO_SMART_TURN_MODEL"),
        help="optional local path to smart-turn-v3*.onnx (auto-downloads from HF when omitted)",
    )


def build_turn_detector(
    args: argparse.Namespace, parser: argparse.ArgumentParser | None = None,
) -> SmartTurnDetector | None:
    """Validate endpointing args and construct ``SmartTurnDetector`` for ``smart`` mode."""
    def _fail(msg: str) -> None:
        if parser is not None:
            parser.error(msg)
        raise ValueError(msg)

    mode = getattr(args, "endpoint_mode", "timer")
    if mode not in ENDPOINT_MODES:
        _fail(f"invalid --endpoint-mode {mode!r}; expected timer or smart")
    if mode != "smart":
        return None
    thresh = float(getattr(args, "turn_threshold", DEFAULT_TURN_THRESHOLD))
    min_s = float(getattr(args, "min_silence_s", DEFAULT_MIN_SILENCE_S))
    max_s = float(getattr(args, "max_pause_s", DEFAULT_MAX_PAUSE_S))
    recheck_s = float(getattr(args, "turn_recheck_s", DEFAULT_RECHECK_S))
    if not math.isfinite(thresh) or not (0.0 < thresh < 1.0):
        _fail("--turn-threshold must be finite and in (0, 1)")
    for name, val in (("--min-silence-s", min_s), ("--max-pause-s", max_s), ("--turn-recheck-s", recheck_s)):
        if not math.isfinite(val) or val <= 0:
            _fail(f"{name} must be finite and positive")
    if max_s < min_s:
        _fail("--max-pause-s must be >= --min-silence-s")
    return SmartTurnDetector(
        threshold=thresh,
        model_path=getattr(args, "turn_model_path", None),
    )


def _run_live_test(args: argparse.Namespace, detector: SmartTurnDetector | None) -> int:
    glue_dir = os.path.dirname(os.path.abspath(__file__))
    if glue_dir not in sys.path:
        sys.path.insert(0, glue_dir)
    from dictate_backends import CHANNEL1_NODE, PipeWireRecorder, WhisperTranscriber

    if detector is not None:
        print("Loading Smart Turn v3 ONNX...", flush=True)
        detector.preload()
        print(f"Smart Turn ready ({detector.resolved_path})", flush=True)
    else:
        print(f"Timer endpoint mode (silence_s={args.silence_s}s)", flush=True)

    transcriber = None
    if not args.no_whisper:
        transcriber = WhisperTranscriber(args.model, args.device, args.compute_type, args.whisper_language or None)
        print(f"Loading faster-whisper {args.model} ({args.device})...", flush=True)
        transcriber.preload()

    client = None
    if args.open_glasses_mic:
        from rayneo_dictate import BridgeClient, DEFAULT_BASE_URL, _read_token

        client = BridgeClient(args.base_url or DEFAULT_BASE_URL, _read_token())

    def _on_eval(pred: TurnPrediction, silent_for: float) -> None:
        tag = "COMPLETE -> stop" if pred.complete else "INCOMPLETE -> keep waiting"
        print(f"  [pause {silent_for:.1f}s] prob={pred.probability:.3f} ({pred.elapsed_ms:.1f}ms) {tag}", flush=True)

    target = CHANNEL1_NODE if args.open_glasses_mic else args.target
    recorder = PipeWireRecorder(
        target=target,
        silence_s=args.silence_s,
        max_s=115.0 if args.open_glasses_mic else 120.0,
        turn_detector=detector,
        min_silence_s=args.min_silence_s,
        max_pause_s=args.max_pause_s,
        recheck_s=args.turn_recheck_s,
        on_turn_eval=_on_eval,
    )
    print(f"Speak into {target} (try pausing/stuttering mid-sentence, then finish). Ctrl+C to quit.\n", flush=True)
    cleanup_failed = False
    try:
        while True:
            print(">>> Listening...", flush=True)
            if client is not None:
                client.start_virtual_mic(duration=120)
            try:
                pcm = recorder.record(threading.Event())
            finally:
                if client is not None:
                    try:
                        client.stop_virtual_mic()
                    except Exception as err:
                        cleanup_failed = True
                        print(f"[turn_detector] failed to stop glasses virtual mic: {err}", file=sys.stderr, flush=True)
            dur = len(pcm) / 2 / SMART_TURN_SAMPLE_RATE
            print(f"<<< Captured {dur:.2f}s of audio", flush=True)
            if transcriber is not None and pcm:
                text = transcriber.transcribe(pcm)
                print(f"    Whisper: {text!r}\n", flush=True)
            if cleanup_failed or args.once:
                break
    except KeyboardInterrupt:
        print("\nStopped.", flush=True)
    return 1 if cleanup_failed else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="turn_detector.py",
        description="Smart Turn v3 local semantic turn detector + live mic tuner.",
    )
    parser.add_argument("--live-test", action="store_true", help="interactive mic loop printing pause probabilities")
    parser.add_argument("--open-glasses-mic", action="store_true", help="open 0x17 virtual mic per turn on openrayneo-linux")
    parser.add_argument("--base-url", default=None, help="openrayneo-linux loopback URL")
    parser.add_argument("--target", default="openrayneo.channel1", help="PipeWire target node (default openrayneo.channel1)")
    parser.add_argument("--silence-s", type=float, default=1.2, help="silence timer for --endpoint-mode timer or fallback")
    parser.add_argument("--once", action="store_true", help="capture one turn and exit")
    parser.add_argument("--no-whisper", action="store_true", help="skip Whisper transcription in --live-test")
    parser.add_argument("--model", default="large-v3-turbo")
    parser.add_argument("--device", default="cuda")
    parser.add_argument("--compute-type", default="float16")
    parser.add_argument("--whisper-language", default="en")
    add_endpoint_flags(parser, default_mode="smart")
    args = parser.parse_args(argv)
    if args.live_test:
        if not math.isfinite(args.silence_s) or args.silence_s <= 0:
            parser.error("--silence-s must be finite and positive")
        detector = build_turn_detector(args, parser)
        return _run_live_test(args, detector)
    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
