# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Stdlib-only ``agy models`` & ``agy usage --json`` parsers and non-blocking metadata cache."""

from __future__ import annotations

import ctypes, json, math, os, re, shlex, signal, subprocess, sys, threading, time
from pathlib import Path
from typing import Any, Callable, Sequence

from voice_agent_responder import _child_env, _close_pipes, _stop_process_group

MODEL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$")
_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")
_WINDOW_ORDER = {"5h": 0, "five_hour": 0, "weekly": 1}
_DEFAULT_META_TIMEOUT_S = 8.0
_MODELS_TTL_S, _USAGE_TTL_S, _POST_TURN_DEBOUNCE_S = 600.0, 30.0, 5.0
_PR_SET_PDEATHSIG = 1
_PGID_WATCHDOG_SH = (
    'IFS= read -r m || true; [ "$m" = "ok" ] && exit 0; '
    'kill -TERM -"$1" 2>/dev/null || true; '
    'i=0; while [ "$i" -lt 6 ] && kill -0 -"$1" 2>/dev/null; do sleep 0.05; i=$((i+1)); done; '
    'kill -KILL -"$1" 2>/dev/null || true'
)

__all__ = [
    "MODEL_ID_RE", "AgyMetaCache", "empty_usage", "extract_turn_metrics", "fetch_agy_models", "fetch_agy_usage",
    "is_real_agy_cmd", "parse_agy_models", "parse_agy_usage", "shorten_home_path", "validate_model_id",
    "_disarm_watchdog", "_linux_pdeathsig_preexec", "_start_pgid_watchdog",
]


def _start_pgid_watchdog(pgid: int) -> tuple[Any, int] | None:
    if not sys.platform.startswith("linux") or pgid <= 0: return None
    r_fd, w_fd = os.pipe()
    try:
        wd = subprocess.Popen(["/bin/sh", "-c", _PGID_WATCHDOG_SH, "_", str(pgid)], stdin=r_fd,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True, start_new_session=True, env=_child_env())
    except OSError:
        os.close(r_fd); os.close(w_fd); return None
    os.close(r_fd)
    return wd, w_fd


def _disarm_watchdog(wd: tuple[Any, int] | None) -> None:
    if wd is None: return
    proc, w_fd = wd
    for op in (lambda: os.write(w_fd, b"ok\n"), lambda: os.close(w_fd)):
        try: op()
        except OSError: pass
    try: proc.wait(timeout=1.0)
    except (OSError, subprocess.TimeoutExpired):
        try: proc.kill(); proc.wait(timeout=0.5)
        except OSError: pass


def _linux_pdeathsig_preexec(parent_pid: int) -> Callable[[], None] | None:
    if not sys.platform.startswith("linux"): return None
    try:
        prctl = ctypes.CDLL(None).prctl
        prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong]
        prctl.restype = ctypes.c_int
    except (OSError, AttributeError):
        return None
    def _preexec() -> None:
        os.setsid()
        prctl(_PR_SET_PDEATHSIG, int(signal.SIGTERM), 0, 0, 0)
        if os.getppid() != parent_pid: os.kill(os.getpid(), signal.SIGTERM)
    return _preexec


def extract_turn_metrics(res: dict[str, Any]) -> dict[str, Any] | None:
    out: dict[str, Any] = {}
    if isinstance(u := res.get("usage"), dict):
        for k in ("input_tokens", "output_tokens", "thinking_tokens", "cache_read_tokens", "total_tokens"):
            if isinstance(v := u.get(k), int) and not isinstance(v, bool) and v >= 0: out[k] = v
    if isinstance(d := res.get("duration_seconds"), (int, float)) and not isinstance(d, bool) and math.isfinite(float(d)) and float(d) >= 0:
        out["duration_s"] = round(float(d), 2)
    return out or None


def empty_usage(*, loading: bool = False, error: str = "") -> dict[str, Any]:
    return {"available": False, "groups": [], "fetched_at": None, "loading": bool(loading), "error": error}


def validate_model_id(model: str | None) -> str | None:
    """Validate an ``agy --model`` identifier; empty string or ``None`` resets to CLI default."""
    if model is None:
        return None
    if not isinstance(model, str):
        raise ValueError("model must be a string")
    clean = model.strip()
    if not clean:
        return None
    if not MODEL_ID_RE.fullmatch(clean):
        raise ValueError(f"invalid model identifier: {model!r}")
    return clean


def shorten_home_path(path: str) -> str:
    """Shorten an absolute path under the current user's home directory to ``~/...``."""
    raw = (path or "").strip()
    if not raw:
        return ""
    try:
        home = str(Path.home())
    except RuntimeError:
        return raw
    if raw == home:
        return "~"
    sep = os.sep
    if home and raw.startswith(home.rstrip(sep) + sep):
        return "~" + raw[len(home.rstrip(sep)) :]
    return raw


def _split_cmd(agy_cmd: Sequence[str] | str | None) -> tuple[str, ...]:
    if isinstance(agy_cmd, str):
        return tuple(shlex.split(agy_cmd))
    if isinstance(agy_cmd, (list, tuple)):
        return tuple(str(p) for p in agy_cmd if isinstance(p, str) and p)
    return ()


def is_real_agy_cmd(agy_cmd: Sequence[str] | str | None) -> bool:
    """True only for a direct ``agy`` executable (not a ``python stub.py`` test harness)."""
    parts = _split_cmd(agy_cmd)
    return len(parts) == 1 and Path(parts[0]).name in ("agy", "agy.exe")


def _short_group_name(name: str) -> str:
    low = name.strip().lower()
    if "gemini" in low:
        return "Gemini"
    if "claude" in low or "gpt" in low:
        return "Claude / GPT"
    parts = name.strip().split()
    return " ".join(parts[:2])[:18] if parts else "Quota"


def _bucket_label(window: str, name: str) -> str:
    w = (window or "").strip().lower()
    if w in ("5h", "five_hour") or "five hour" in name.lower():
        return "5h"
    if w == "weekly" or "weekly" in name.lower():
        return "Weekly"
    return (window or name or "Quota").strip()[:16]


def _norm_pct(frac: Any) -> int | None:
    if isinstance(frac, bool) or not isinstance(frac, (int, float)) or not math.isfinite(float(frac)):
        return None
    val = float(frac)
    if val > 1.0 and val <= 100.0:
        return int(round(val))
    return int(round(max(0.0, min(1.0, val)) * 100.0))


def parse_agy_models(stdout: str) -> list[dict[str, str]]:
    """Parse ``agy models`` stdout (tab- or multi-space-delimited ``slug`` + display label)."""
    models: list[dict[str, str]] = []
    seen: set[str] = set()
    for raw_line in (stdout or "").splitlines():
        cleaned = _ANSI_RE.sub("", raw_line).rsplit("\r", 1)[-1].strip()
        if not cleaned:
            continue
        if "\t" in cleaned:
            slug, label = (p.strip() for p in cleaned.split("\t", 1))
        else:
            parts = re.split(r"\s{2,}", cleaned, maxsplit=1)
            if len(parts) != 2:
                continue
            slug, label = parts[0].strip(), parts[1].strip()
        if not slug or not MODEL_ID_RE.fullmatch(slug) or slug in seen:
            continue
        seen.add(slug)
        models.append({"id": slug, "label": label or slug})
    return models


def _parse_usage_groups(raw_groups: list[Any]) -> list[dict[str, Any]]:
    groups: list[dict[str, Any]] = []
    for grp in raw_groups:
        if not isinstance(grp, dict):
            continue
        gname = str(grp.get("name") or "").strip() or "Quota"
        buckets: list[dict[str, Any]] = []
        for idx, b in enumerate(grp.get("buckets") if isinstance(grp.get("buckets"), list) else []):
            if not isinstance(b, dict):
                continue
            window = str(b.get("window") or "").strip().lower()
            bname = str(b.get("name") or "").strip()
            disabled = bool(b.get("disabled"))
            pct = None if disabled else _norm_pct(b.get("remaining_fraction"))
            reset = str(b.get("reset_time") or "").strip()
            bid = str(b.get("id") or f"{gname}-{window or idx}").strip()
            buckets.append({
                "id": bid, "window": window or ("5h" if "five hour" in bname.lower() else ("weekly" if "weekly" in bname.lower() else "")),
                "label": _bucket_label(window, bname), "name": bname or _bucket_label(window, bname),
                "remaining_pct": pct, "disabled": disabled, "reset_time": reset,
            })
        buckets.sort(key=lambda item: (_WINDOW_ORDER.get(item["window"], 9), item["id"]))
        if buckets:
            groups.append({"name": gname, "short": _short_group_name(gname), "buckets": buckets})
    return groups


def _parse_usage_tsv(response_text: str) -> list[dict[str, Any]]:
    by_group: dict[str, list[dict[str, Any]]] = {}
    for line in (response_text or "").splitlines():
        cols = [c.strip() for c in line.split("\t")]
        if len(cols) < 3 or not cols[0]:
            continue
        gname, bname, val = cols[0], cols[1], cols[2]
        reset = cols[3] if len(cols) > 3 else ""
        disabled = val.lower() == "disabled"
        pct = None
        if not disabled and val.endswith("%"):
            try:
                pct = max(0, min(100, int(round(float(val[:-1])))))
            except ValueError:
                pct = None
        win = "5h" if "five hour" in bname.lower() else ("weekly" if "weekly" in bname.lower() else "")
        by_group.setdefault(gname, []).append({
            "id": f"{gname.lower().replace(' ', '-')}-{win or len(by_group.get(gname, []))}",
            "window": win, "label": _bucket_label(win, bname), "name": bname,
            "remaining_pct": pct, "disabled": disabled, "reset_time": reset,
        })
    groups: list[dict[str, Any]] = []
    for gname, buckets in by_group.items():
        buckets.sort(key=lambda item: (_WINDOW_ORDER.get(item["window"], 9), item["id"]))
        groups.append({"name": gname, "short": _short_group_name(gname), "buckets": buckets})
    return groups


def parse_agy_usage(stdout: str, *, fetched_at: float | None = None) -> dict[str, Any]:
    """Parse ``agy usage --json`` stdout into a normalized, UI-ready quota snapshot."""
    ts = float(time.time() if fetched_at is None else fetched_at)
    raw = (stdout or "").strip()
    if not raw:
        return empty_usage(error="empty agy usage response")
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError as err:
        return empty_usage(error=f"invalid agy usage JSON: {err}")
    if not isinstance(obj, dict):
        return empty_usage(error="unexpected agy usage payload")
    status = str(obj.get("status") or "").strip().upper()
    if status and status != "SUCCESS":
        err_msg = str(obj.get("error") or f"agy usage status {status}").strip()
        return empty_usage(error=err_msg)
    cmd_data = (obj.get("command") or {}).get("data") if isinstance(obj.get("command"), dict) else None
    groups = _parse_usage_groups(cmd_data.get("groups")) if isinstance(cmd_data, dict) and isinstance(cmd_data.get("groups"), list) else []
    if not groups and isinstance(obj.get("response"), str):
        groups = _parse_usage_tsv(obj["response"])
    return {"available": bool(groups), "groups": groups, "fetched_at": ts, "loading": False, "error": "" if groups else "no quota buckets returned"}


def _run_cancellable(
    argv: list[str], *, cwd: str | None, timeout_s: float, track: set[Any] | None, lock: threading.Lock | None,
    is_closed: Callable[[], bool] | None = None, popen=subprocess.Popen,
) -> tuple[int, str]:
    proc = popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, cwd=cwd, shell=False, start_new_session=True, env=_child_env())
    abort_now = False
    if track is not None and lock is not None:
        with lock:
            abort_now = bool(is_closed and is_closed())
            if not abort_now:
                track.add(proc)
    try:
        if abort_now:
            _stop_process_group(proc)
            return -1, ""
        out, _ = proc.communicate(timeout=timeout_s)
        return int(proc.returncode or 0), (out.decode("utf-8", "replace") if isinstance(out, (bytes, bytearray)) else str(out or ""))
    except subprocess.TimeoutExpired:
        _stop_process_group(proc)
        return -1, ""
    finally:
        if track is not None and lock is not None:
            with lock:
                track.discard(proc)
        _close_pipes(proc)


def fetch_agy_models(agy_cmd: Sequence[str] | str = ("agy",), *, cwd: str | None = None, timeout_s: float = _DEFAULT_META_TIMEOUT_S, popen=subprocess.Popen) -> list[dict[str, str]]:
    cmd = _split_cmd(agy_cmd)
    if not cmd:
        return []
    try:
        rc, out = _run_cancellable([*cmd, "models"], cwd=cwd, timeout_s=timeout_s, track=None, lock=None, popen=popen)
    except OSError:
        return []
    return parse_agy_models(out) if rc == 0 else []


def fetch_agy_usage(agy_cmd: Sequence[str] | str = ("agy",), *, cwd: str | None = None, timeout_s: float = _DEFAULT_META_TIMEOUT_S, popen=subprocess.Popen, now_fn: Callable[[], float] = time.time) -> dict[str, Any]:
    cmd = _split_cmd(agy_cmd)
    if not cmd:
        return empty_usage(error="agy command unavailable")
    try:
        rc, out = _run_cancellable([*cmd, "usage", "--json"], cwd=cwd, timeout_s=timeout_s, track=None, lock=None, popen=popen)
    except OSError as err:
        return empty_usage(error=f"failed to run agy usage: {err}")
    if rc != 0:
        return empty_usage(error="agy usage timed out" if rc < 0 else f"agy usage exited {rc}")
    return parse_agy_usage(out, fetched_at=now_fn())


class AgyMetaCache:
    """Thread-safe, cancellable TTL cache for ``agy models`` and ``agy usage --json``."""

    def __init__(
        self, agy_cmd: Sequence[str] | str, *, cwd: str | None = None, enabled: bool | None = None,
        timeout_s: float = _DEFAULT_META_TIMEOUT_S, on_update: Callable[[list[dict[str, str]], dict[str, Any]], None] | None = None,
        popen=subprocess.Popen, now_fn: Callable[[], float] = time.time, monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._cmd = _split_cmd(agy_cmd)
        self._cwd = cwd
        self.enabled = is_real_agy_cmd(self._cmd) if enabled is None else bool(enabled)
        self._timeout_s, self._on_update, self._popen = float(timeout_s), on_update, popen
        self._now_fn, self._monotonic = now_fn, monotonic
        self._lock = threading.Lock()
        self._models: list[dict[str, str]] = []
        self._usage: dict[str, Any] = empty_usage()
        self._models_ts = self._usage_ts = 0.0
        self._inflight = self._ever_requested = self._closed = False
        self._procs: set[Any] = set()
        self._done_ev = threading.Event()
        self._done_ev.set()

    def snapshot(self) -> tuple[list[dict[str, str]], dict[str, Any]]:
        with self._lock:
            return [dict(m) for m in self._models], json.loads(json.dumps(self._usage))

    def _run_fetch(self, need_models: bool, need_usage: bool) -> None:
        try:
            new_models: list[dict[str, str]] | None = None
            new_usage: dict[str, Any] | None = None
            if need_models and not self._closed:
                try:
                    rc, out = _run_cancellable([*self._cmd, "models"], cwd=self._cwd, timeout_s=self._timeout_s, track=self._procs, lock=self._lock, is_closed=lambda: self._closed, popen=self._popen)
                    if rc == 0 and (parsed := parse_agy_models(out)):
                        new_models = parsed
                except OSError:
                    pass
            if need_usage and not self._closed:
                try:
                    rc, out = _run_cancellable([*self._cmd, "usage", "--json"], cwd=self._cwd, timeout_s=self._timeout_s, track=self._procs, lock=self._lock, is_closed=lambda: self._closed, popen=self._popen)
                    if not self._closed:
                        new_usage = parse_agy_usage(out, fetched_at=self._now_fn()) if rc == 0 else empty_usage(error="agy usage timed out" if rc < 0 else f"agy usage exited {rc}")
                except OSError as err:
                    if not self._closed:
                        new_usage = empty_usage(error=f"failed to run agy usage: {err}")
            cb, models_copy, usage_copy = None, None, None
            with self._lock:
                now_m = self._monotonic()
                if new_models is not None:
                    self._models, self._models_ts = new_models, now_m
                if new_usage is not None:
                    self._usage, self._usage_ts = new_usage, now_m
                else:
                    self._usage = {**self._usage, "loading": False}
                self._inflight = False
                self._done_ev.set()
                if not self._closed and (new_models is not None or new_usage is not None) and callable(self._on_update):
                    cb, models_copy, usage_copy = self._on_update, [dict(m) for m in self._models], json.loads(json.dumps(self._usage))
            if cb is not None and models_copy is not None and usage_copy is not None:
                cb(models_copy, usage_copy)
        except Exception:
            with self._lock:
                self._usage = {**self._usage, "loading": False}
                self._inflight = False
                self._done_ev.set()

    def request_refresh(self, *, force: bool = False, block: bool = False, post_turn: bool = False) -> tuple[list[dict[str, str]], dict[str, Any]]:
        if not self.enabled or not self._cmd:
            return self.snapshot()
        start_args: tuple[bool, bool] | None = None
        wait_ev: threading.Event | None = None
        with self._lock:
            if self._closed:
                return [dict(m) for m in self._models], json.loads(json.dumps(self._usage))
            if post_turn and not self._ever_requested:
                return [dict(m) for m in self._models], json.loads(json.dumps(self._usage))
            self._ever_requested = True
            now_m = self._monotonic()
            need_models = (not self._models) or (force and (now_m - self._models_ts) >= _MODELS_TTL_S) or ((now_m - self._models_ts) >= _MODELS_TTL_S)
            usage_ttl = _POST_TURN_DEBOUNCE_S if post_turn else _USAGE_TTL_S
            need_usage = force or (not self._usage_ts) or ((now_m - self._usage_ts) >= usage_ttl)
            if self._inflight:
                wait_ev = self._done_ev
            elif need_models or need_usage:
                self._inflight = True
                self._done_ev.clear()
                if need_usage:
                    self._usage = {**self._usage, "loading": True}
                start_args = (need_models, need_usage)
                wait_ev = self._done_ev
        if start_args is not None:
            if block:
                self._run_fetch(*start_args)
            else:
                threading.Thread(target=self._run_fetch, args=start_args, name="agy-meta-refresh", daemon=True).start()
        elif block and wait_ev is not None:
            wait_ev.wait(timeout=self._timeout_s + 1.0)
        return self.snapshot()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            procs = list(self._procs)
        for proc in procs:
            _stop_process_group(proc)
            _close_pipes(proc)
