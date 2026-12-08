#!/usr/bin/env python3
"""On-demand 20x5 live captions HUD and agent watch board for RayNeo iO.

Modes:
  1. Pipe tailer: ``<cmd> | rayneo_hud.py [--title "..."] [--fps 2.5]``
  2. Agent watch board: ``rayneo_hud.py --watch-agents [--interval 2.0]``

Loopback-only HTTP (no proxy, no redirects, XDG bearer token). Always sends
SID-scoped ``POST /v1/captions/stop`` on EOF, SIGINT, SIGTERM, or dismiss.
"""

from __future__ import annotations

import argparse
from collections import deque
from datetime import datetime
import http.client
import json
import math
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import threading
import time
from typing import Callable, Sequence, TextIO
import urllib.error
import urllib.parse
import urllib.request
import uuid

_GLUE_DIR = os.path.dirname(os.path.abspath(__file__))
if _GLUE_DIR not in sys.path:
    sys.path.insert(0, _GLUE_DIR)

from hud_board import (  # noqa: E402
    GRID_ROWS, GRID_WIDTH, AgentSession, char_width, display_width,
    extract_battery, format_grid, format_row, parse_supervisor_status, render_agent_board,
)
from remote_state import DesktopHookEntry, RemoteState, read_desktop_hooks, read_remote_state  # noqa: E402

DEFAULT_BASE_URL = "http://127.0.0.1:8765"
MAX_FPS, MIN_FPS, DEFAULT_FPS = 3.0, 0.2, 2.5
DEFAULT_INTERVAL_S, MIN_INTERVAL_S = 2.0, 1.0 / MAX_FPS
DEFAULT_BATTERY_TTL_S, DEFAULT_STATUS_POLL_S = 30.0, 0.5
START_TIMEOUT_S, REQUEST_TIMEOUT_S, STATUS_TIMEOUT_S = 20.0, 5.0, 6.0
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class BridgeHTTPError(RuntimeError):
    """Non-2xx response from the local OpenRayneo bridge."""

    def __init__(self, status: int, payload: dict):
        super().__init__(f"HTTP {status}: {payload.get('error', payload)}")
        self.status = status
        self.payload = payload


BRIDGE_ERRORS = (OSError, BridgeHTTPError, ValueError, http.client.HTTPException)


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def build_loopback_opener() -> urllib.request.OpenerDirector:
    """Opener that ignores ``*_proxy`` env vars and refuses HTTP redirects."""
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())


_OPENER = build_loopback_opener()


def validate_loopback_url(base_url: str) -> str:
    """Ensure base_url targets localhost/loopback over HTTP with no credentials/query/path."""
    parsed = urllib.parse.urlsplit(base_url)
    if parsed.scheme != "http" or (parsed.hostname or "").lower() not in _LOOPBACK_HOSTS:
        raise ValueError(f"refusing non-loopback bridge URL: {base_url!r}")
    if (parsed.username is not None or parsed.password is not None
            or parsed.query or parsed.fragment or "?" in base_url or "#" in base_url):
        raise ValueError(f"refusing bridge URL with credentials/query/fragment: {base_url!r}")
    if parsed.path not in ("", "/") or parsed.port == 0:
        raise ValueError(f"refusing bridge URL with invalid path/port: {base_url!r}")
    return base_url.rstrip("/")


def config_dir(env: dict[str, str] | None = None) -> Path:
    """``$XDG_CONFIG_HOME/openrayneo``, else ``~/.config/openrayneo``."""
    env = os.environ if env is None else env
    xdg = env.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg) / "openrayneo"
    home = env.get("HOME")
    return (Path(home) if home else Path.home()) / ".config" / "openrayneo"


def read_token(explicit: str | None = None, env: dict[str, str] | None = None) -> str:
    """Resolve bearer token from CLI arg, ``OPENRAYNEO_TOKEN``, or XDG token file."""
    if explicit:
        return explicit.strip()
    env = os.environ if env is None else env
    if env.get("OPENRAYNEO_TOKEN"):
        return env["OPENRAYNEO_TOKEN"].strip()
    try:
        return (config_dir(env) / "token").read_text(encoding="utf-8").strip()
    except OSError:
        return ""


class HudClient:
    """Loopback-only stdlib HTTP client for `/v1/captions/*` and `/v1/glasses/status`."""

    def __init__(self, base_url: str = DEFAULT_BASE_URL, token: str = ""):
        self.base_url = validate_loopback_url(base_url)
        self.token = token

    def _request(self, method: str, path: str, payload: dict | None = None,
                 *, timeout_s: float = REQUEST_TIMEOUT_S) -> dict:
        headers = {"Accept": "application/json"}
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(self.base_url + path, data=data, method=method, headers=headers)
        try:
            with _OPENER.open(req, timeout=timeout_s) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as err:
            with err:
                raw = err.read()
            try:
                body = json.loads(raw) if raw else {}
            except ValueError:
                body = {"error": raw.decode("utf-8", "replace")}
            raise BridgeHTTPError(err.code, body if isinstance(body, dict) else {}) from None
        parsed = json.loads(raw) if raw else {}
        return parsed if isinstance(parsed, dict) else {}

    def start_captions(self, *, sid: str | None = None, crown_dismiss: bool = True) -> dict:
        body: dict[str, object] = {
            "font_size": 2, "content_width": 100, "max_lines": GRID_ROWS,
            "position": "center", "straight_view": "original", "crown_dismiss": crown_dismiss,
        }
        if sid is not None:
            body["sid"] = sid
        return self._request("POST", "/v1/captions/start", body, timeout_s=START_TIMEOUT_S)

    def send_text(self, sid: str, text: str, *, replace: bool = True, is_final: bool = True) -> dict:
        return self._request("POST", "/v1/captions/text",
                             {"sid": sid, "text": text, "replace": replace, "final": is_final})

    def stop_captions(self, sid: str) -> dict:
        return self._request("POST", "/v1/captions/stop", {"sid": sid})

    def captions_status(self) -> dict:
        return self._request("GET", "/v1/captions")

    def glasses_status(self) -> dict:
        return self._request("GET", "/v1/glasses/status", timeout_s=STATUS_TIMEOUT_S)


# ---------------------------------------------------------------------------
# Mode 1 (pipe tailer) & Mode 2 (agent watch board)
# ---------------------------------------------------------------------------


def _is_session_dismissed(client: HudClient, sid: str) -> bool:
    try:
        status = client.captions_status()
    except BRIDGE_ERRORS:
        return False
    if not status.get("active"):
        return True
    active_sid = status.get("sid")
    return bool(active_sid and active_sid != sid)


def _safe_stop(client: HudClient, sid: str | None) -> None:
    if sid:
        try:
            client.stop_captions(sid)
        except BRIDGE_ERRORS:
            pass


def _clamp_fps(fps: float) -> float:
    val = float(fps)
    if not math.isfinite(val):
        raise ValueError(f"fps must be finite, got {fps!r}")
    return min(max(val, MIN_FPS), MAX_FPS)


def run_pipe_mode(
    client: HudClient,
    stream: TextIO,
    *,
    title: str | None = None,
    fps: float = DEFAULT_FPS,
    crown_dismiss: bool = True,
    status_poll_s: float = DEFAULT_STATUS_POLL_S,
    stop_event: threading.Event | None = None,
    monotonic: Callable[[], float] = time.monotonic,
) -> int:
    """Stream `stream` lines to a `20x5` captions session until EOF, signal, or dismiss."""
    stop = stop_event or threading.Event()
    min_interval = 1.0 / _clamp_fps(fps)
    sid = uuid.uuid4().hex
    try:
        resp_sid = str(client.start_captions(sid=sid, crown_dismiss=crown_dismiss).get("sid") or "")
        if resp_sid:
            sid = resp_sid

        ring: deque[str] = deque(maxlen=GRID_ROWS - 1 if title is not None else GRID_ROWS)
        cond = threading.Condition()
        state = {"ver": 1 if title is not None else 0, "seen_ver": 0, "eof": False}

        def _reader() -> None:
            readline = getattr(stream, "readline", None)
            use_rl, it, skip = callable(readline), None if callable(readline) else iter(stream), False
            try:
                while not stop.is_set():
                    raw = readline(4096) if use_rl else next(it, "")
                    if not raw:
                        break
                    if skip:
                        skip = not raw.endswith("\n")
                        continue
                    skip = use_rl and not raw.endswith("\n")
                    with cond:
                        was_clean = state["ver"] == state["seen_ver"]
                        ring.append(raw[:4096].rstrip("\r\n"))
                        state["ver"] += 1
                        if was_clean:
                            cond.notify()
            except OSError:
                pass
            finally:
                with cond:
                    state["eof"] = True
                    cond.notify()

        threading.Thread(target=_reader, name="rayneo-hud-stdin", daemon=True).start()
        last_sent: str | None = None
        last_send_at: float | None = None
        last_poll_at = monotonic()

        while not stop.is_set():
            with cond:
                dirty = state["ver"] != state["seen_ver"]
                eof = state["eof"]
                if not dirty and not eof:
                    cond.wait(timeout=min(0.05, status_poll_s))
                    dirty = state["ver"] != state["seen_ver"]
                    eof = state["eof"]
                snap_ver = state["ver"]
                snapshot = list(ring) if dirty else None
            if stop.is_set():
                return 0

            now = monotonic()
            due_in = 0.0
            if dirty:
                lines = ([title] if title is not None else []) + (snapshot or [])
                frame = format_grid(lines, width=GRID_WIDTH, rows=GRID_ROWS)
                if frame == last_sent:
                    with cond:
                        state["seen_ver"] = snap_ver
                    dirty = False
                else:
                    due_in = 0.0 if last_send_at is None else (last_send_at + min_interval) - now
                    if due_in <= 0.0:
                        try:
                            client.send_text(sid, frame, replace=True, is_final=True)
                        except BridgeHTTPError as err:
                            if err.status == 409:
                                return 0
                            raise
                        last_sent = frame
                        last_send_at = monotonic()
                        with cond:
                            state["seen_ver"] = snap_ver
                        dirty = False

            if eof and not dirty:
                with cond:
                    if state["ver"] == state["seen_ver"]:
                        return 0
            if now - last_poll_at >= status_poll_s:
                last_poll_at = now
                if _is_session_dismissed(client, sid):
                    return 0
            if dirty and due_in > 0.0:
                stop.wait(min(0.05, status_poll_s, due_in))
        return 0
    finally:
        _safe_stop(client, sid)


def _default_supervisor_runner(cmd: list[str]) -> str | None:
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=3.0, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    return proc.stdout if proc.returncode == 0 else None


def run_watch_agents(
    client: HudClient, *, interval_s: float = DEFAULT_INTERVAL_S,
    battery_ttl_s: float = DEFAULT_BATTERY_TTL_S, crown_dismiss: bool = True,
    supervisor_cmd: list[str] | None = None,
    supervisor_runner: Callable[[list[str]], str | None] = _default_supervisor_runner,
    remote_state_path: str | os.PathLike[str] | None = None,
    hooks_state_path: str | os.PathLike[str] | None = None,
    remote_state_reader: Callable[[], RemoteState | None] | None = None,
    hooks_reader: Callable[[], Sequence[DesktopHookEntry]] | None = None,
    stop_event: threading.Event | None = None, monotonic: Callable[[], float] = time.monotonic,
    now_fn: Callable[[], datetime] = datetime.now, time_fn: Callable[[], float] = time.time,
    max_ticks: int | None = None,
) -> int:
    """Poll supervisor, live voice-remote state, desktop hooks, and battery into 20x5 HUD."""
    stop = stop_event or threading.Event()
    poll_s = max(float(interval_s), MIN_INTERVAL_S)
    cmd = supervisor_cmd or ["tui-agent-supervisor", "status"]
    read_remote = remote_state_reader or (lambda: read_remote_state(remote_state_path))
    read_hooks = hooks_reader or (lambda: read_desktop_hooks(hooks_state_path, now=time_fn()))
    sid, battery, last_battery_at, last_sent, ticks = uuid.uuid4().hex, None, -battery_ttl_s, None, 0

    try:
        if resp_sid := str(client.start_captions(sid=sid, crown_dismiss=crown_dismiss).get("sid") or ""):
            sid = resp_sid
        while not stop.is_set():
            now_mono = monotonic()
            if ticks > 0 and _is_session_dismissed(client, sid):
                return 0
            if now_mono - last_battery_at >= battery_ttl_s:
                last_battery_at = now_mono
                try:
                    fetched = extract_battery(client.glasses_status())
                    if fetched is not None:
                        battery = fetched
                except BRIDGE_ERRORS:
                    pass

            output = supervisor_runner(cmd)
            sessions = None if output is None else parse_supervisor_status(output)
            frame = render_agent_board(
                sessions, battery, remote_state=read_remote(), desktop_hooks=read_hooks(), now=now_fn(),
            )
            if frame != last_sent:
                try:
                    client.send_text(sid, frame, replace=True, is_final=True)
                except BridgeHTTPError as err:
                    if err.status == 409:
                        return 0
                    raise
                last_sent = frame

            ticks += 1
            if max_ticks is not None and ticks >= max_ticks:
                return 0
            stop.wait(poll_s)
        return 0
    finally:
        _safe_stop(client, sid)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="rayneo_hud.py",
        description="RayNeo iO 20x5 live captions HUD (stdin pipe tailer or --watch-agents board).",
    )
    default_url = os.environ.get("OPENRAYNEO_PRIMARY_URL") or os.environ.get("OPENRAYNEO_URL") or DEFAULT_BASE_URL
    parser.add_argument("--base-url", "--url", dest="base_url", default=default_url, help="loopback bridge URL")
    parser.add_argument("--token", default=None, help="bearer token (overrides env/XDG token file)")
    parser.add_argument("--title", default=None, help="optional pinned header row in pipe mode")
    parser.add_argument("--fps", type=float, default=DEFAULT_FPS, help="pipe refresh rate Hz (<= 3.0)")
    parser.add_argument("--watch-agents", action="store_true", help="poll agents + battery into 20x5 board")
    parser.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_S, help="watch polling interval s")
    parser.add_argument("--battery-ttl", type=float, default=DEFAULT_BATTERY_TTL_S, help="battery cache TTL s")
    parser.add_argument("--supervisor-cmd", default=os.environ.get("OPENRAYNEO_SUPERVISOR_CMD", "tui-agent-supervisor status"),
                        help="command used to query agent status in --watch-agents mode")
    parser.add_argument("--state-file", default=None, help="live voice-remote state JSON path")
    parser.add_argument("--hooks-file", default=None, help="recent desktop hooks JSON path")
    parser.add_argument("--no-crown-dismiss", action="store_true", help="disable Smart Crown dismissal")
    return parser


def main(argv: list[str] | None = None, *, stdin: TextIO | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        client = HudClient(args.base_url, read_token(args.token))
    except ValueError as err:
        print(f"rayneo_hud: {err}", file=sys.stderr)
        return 2

    stop_event, prev_handlers = threading.Event(), {}
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            prev_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, lambda _s, _f: stop_event.set())

    try:
        if args.watch_agents:
            return run_watch_agents(
                client, interval_s=args.interval, battery_ttl_s=args.battery_ttl,
                crown_dismiss=not args.no_crown_dismiss, supervisor_cmd=shlex.split(args.supervisor_cmd),
                remote_state_path=args.state_file, hooks_state_path=args.hooks_file, stop_event=stop_event,
            )
        return run_pipe_mode(
            client, stdin if stdin is not None else sys.stdin, title=args.title, fps=args.fps,
            crown_dismiss=not args.no_crown_dismiss, stop_event=stop_event,
        )
    except BRIDGE_ERRORS as err:
        print(f"rayneo_hud: {err}", file=sys.stderr)
        return 1
    finally:
        for sig, handler in prev_handlers.items():
            signal.signal(sig, handler)  # type: ignore[arg-type]


if __name__ == "__main__":
    sys.exit(main())
