#!/usr/bin/env python3
"""Control RayNeo iO glasses settings and home-screen declutter via localhost bridge.

Talks exclusively to the local OpenRayneo HTTP bridge (default
``http://127.0.0.1:8765``), ignores ``*_proxy`` environment variables, refuses
HTTP redirects, and validates that the configured URL targets a loopback host so
bearer tokens never leave the machine.

Commands::

    rayneoctl.py status
    rayneoctl.py brightness <0..10>
    rayneoctl.py auto-lock <5|10|15|25|40|60|120>
    rayneoctl.py crown --direction <0|1> [--double <int>] [--long-press <int>]
    rayneoctl.py focus on|off
    rayneoctl.py declutter [--simple-mode <0|1|2>]
    rayneoctl.py sync-time
"""

from __future__ import annotations

import argparse
import datetime
import http.client
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

DEFAULT_BASE_URL = "http://127.0.0.1:8765"
DEFAULT_TIMEOUT_S = 8.0
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
AUTO_LOCK_CHOICES = (5, 10, 15, 25, 40, 60, 120)
SIMPLE_MODE_CHOICES = (0, 1, 2)
CROWN_DIRECTION_CHOICES = (0, 1)


class BridgeHTTPError(RuntimeError):
    """Non-2xx HTTP response returned by the local OpenRayneo bridge."""

    def __init__(self, status: int, payload: dict):
        detail = payload.get("error", payload) if isinstance(payload, dict) else payload
        super().__init__(f"HTTP {status}: {detail}")
        self.status = status
        self.payload = payload


BRIDGE_ERRORS = (OSError, BridgeHTTPError, ValueError, http.client.HTTPException)


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse 3xx so the bearer token never follows a redirect off loopback."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def build_loopback_opener() -> urllib.request.OpenerDirector:
    """Opener that ignores ``*_proxy`` environment variables and refuses redirects."""
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())


_OPENER = build_loopback_opener()


def validate_loopback_url(url: str) -> str:
    """Validate that ``url`` is an ``http://`` loopback URL with no userinfo/query."""
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "http" or host not in LOOPBACK_HOSTS:
        raise ValueError(f"bridge URL must use http:// on a loopback host, got {url!r}")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError(f"bridge URL must not contain credentials, query, or fragment: {url!r}")
    if parsed.path not in ("", "/"):
        raise ValueError(f"bridge URL must not contain a base path: {url!r}")
    _ = parsed.port  # raises ValueError on malformed or out-of-range port
    return url.rstrip("/")


def config_dir(env: dict[str, str] | None = None) -> Path:
    """``$XDG_CONFIG_HOME/openrayneo``, else ``~/.config/openrayneo``."""
    env = os.environ if env is None else env
    xdg = env.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg) / "openrayneo"
    home = env.get("HOME")
    return (Path(home) if home else Path.home()) / ".config" / "openrayneo"


def read_token(env: dict[str, str] | None = None) -> str:
    """Read token from ``OPENRAYNEO_TOKEN`` or ``$XDG_CONFIG_HOME/openrayneo/token``."""
    env = os.environ if env is None else env
    if env.get("OPENRAYNEO_TOKEN"):
        return env["OPENRAYNEO_TOKEN"].strip()
    path = config_dir(env) / "token"
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def resolve_base_url(flag_url: str | None = None, env: dict[str, str] | None = None) -> str:
    env = os.environ if env is None else env
    raw = (
        flag_url
        or env.get("OPENRAYNEO_URL")
        or env.get("OPENRAYNEO_PRIMARY_URL")
        or DEFAULT_BASE_URL
    )
    return validate_loopback_url(raw)


class GlassesClient:
    """Minimal stdlib loopback HTTP client for ``/v1/glasses/*`` endpoints."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        token: str = "",
        timeout_s: float = DEFAULT_TIMEOUT_S,
        opener: urllib.request.OpenerDirector | None = None,
    ):
        self.base_url = validate_loopback_url(base_url)
        self.token = token
        self.timeout_s = timeout_s
        self._opener = _OPENER if opener is None else opener

    def request(self, method: str, path: str, payload: dict | None = None) -> dict:
        headers = {"Accept": "application/json"}
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(
            self.base_url + path, data=data, method=method, headers=headers
        )
        try:
            with self._opener.open(req, timeout=self.timeout_s) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as error:
            with error:
                raw = error.read()
            try:
                body = json.loads(raw) if raw else {}
            except ValueError:
                body = {"error": raw.decode("utf-8", "replace")}
            raise BridgeHTTPError(error.code, body if isinstance(body, dict) else {}) from None
        parsed = json.loads(raw) if raw else {}
        return parsed if isinstance(parsed, dict) else {}

    def get_status(self) -> dict:
        return self.request("GET", "/v1/glasses/status")

    def get_settings(self) -> dict:
        return self.request("GET", "/v1/glasses/settings")

    def set_brightness(self, value: int) -> dict:
        return self.request("PATCH", "/v1/glasses/brightness", {"value": int(value)})

    def patch_control(
        self,
        command: str,
        *,
        value: int = 0,
        mode: int = 0,
        data: dict | str | None = None,
    ) -> dict:
        body: dict = {"command": command, "value": int(value), "mode": int(mode)}
        if data is not None:
            body["data"] = data
        return self.request("PATCH", "/v1/glasses/control", body)

    def set_focus_enabled(self, enabled: bool) -> dict:
        return self.request("PATCH", "/v1/glasses/focus/enabled", {"enabled": bool(enabled)})

    def patch_dashboard(self, *, simple_mode: int = 0, widgets: list[int] | None = None) -> dict:
        body: dict = {"simple_mode": int(simple_mode), "widgets": list(widgets or [])}
        return self.request("PATCH", "/v1/glasses/dashboard", body)


def detect_timezone(
    local_dt: datetime.datetime | None = None,
    env: dict[str, str] | None = None,
) -> str:
    """Resolve an IANA timezone name (e.g. ``America/Los_Angeles``) using stdlib only."""
    env = os.environ if env is None else env
    tz_env = (env.get("TZ") or "").strip().lstrip(":")
    if tz_env and not tz_env.startswith("/"):
        return tz_env
    try:
        resolved = os.path.realpath("/etc/localtime")
        marker = "/zoneinfo/"
        if marker in resolved:
            candidate = resolved.split(marker, 1)[1].strip("/")
            if candidate:
                return candidate
    except OSError:
        pass
    try:
        text = Path("/etc/timezone").read_text(encoding="utf-8").strip()
        if text:
            return text
    except OSError:
        pass
    dt = datetime.datetime.now().astimezone() if local_dt is None else local_dt
    return dt.tzname() or "UTC"


def build_sync_time_payload(
    local_dt: datetime.datetime | None = None,
    tz_name: str | None = None,
) -> dict:
    """Build ``PATCH /v1/glasses/control`` payload for ``sync_time``."""
    dt = datetime.datetime.now().astimezone() if local_dt is None else local_dt
    offset = dt.utcoffset()
    offset_s = int(offset.total_seconds()) if offset is not None else 0
    return {
        "command": "sync_time",
        "value": 0,
        "mode": 0,
        "data": {
            "utc": str(int(dt.timestamp())),
            "offset": offset_s,
            "timezone": tz_name if tz_name is not None else detect_timezone(dt),
        },
    }


def _fmt_flag(value: object) -> str:
    if value is None:
        return "unknown"
    if isinstance(value, bool):
        return "on" if value else "off"
    if isinstance(value, int):
        return "on" if value != 0 else "off"
    return str(value)


def format_status(status_resp: dict, settings_resp: dict | None = None) -> str:
    """Format ``generalStatus`` + ``generalSettings`` into a compact terminal summary."""
    gs = status_resp.get("generalStatus") if isinstance(status_resp, dict) else None
    gs = gs if isinstance(gs, dict) else {}
    cfg = settings_resp.get("generalSettings") if isinstance(settings_resp, dict) else None
    cfg = cfg if isinstance(cfg, dict) else {}

    device = gs.get("deviceName") or cfg.get("deviceType") or "RayNeo iO"
    firmware = cfg.get("firmwareVersion") or "unknown"
    battery = gs.get("battery")
    charging = gs.get("isCharging")
    bat_str = f"{battery}%" if battery is not None else "unknown"
    if charging is True or charging == 1:
        bat_str += " (charging)"
    elif charging is False or charging == 0:
        bat_str += " (not charging)"
    if gs.get("batt_temp") is not None:
        bat_str += f", {gs['batt_temp']}C"

    bright = gs.get("brightness")
    bright_str = str(bright) if bright is not None else "unknown"
    if gs.get("automaticBrightness") is not None:
        bright_str += f" (auto={_fmt_flag(gs.get('automaticBrightness'))})"

    focus = gs.get("focusMode") if isinstance(gs.get("focusMode"), dict) else {}
    auto_lock = cfg.get("autoLockTime")
    lock_str = f"{auto_lock}s" if auto_lock is not None else "unknown"

    crown = cfg.get("crownConfig") if isinstance(cfg.get("crownConfig"), dict) else {}
    actions = (
        "ask-ai", "dashboard", "focus", "record", "captions",
        "teleprompter", "lifelog", "none", "todo", "prompt",
    )
    fmt_action = lambda v: (
        f"{v}({actions[v]})" if isinstance(v, int) and not isinstance(v, bool) and 0 <= v < len(actions)
        else str(v if v is not None else "?")
    )
    if crown:
        crown_str = (
            f"direction={crown.get('direction', '?')} "
            f"double={fmt_action(crown.get('double'))} "
            f"longPress={fmt_action(crown.get('longPress'))}"
        )
    else:
        crown_str = "unknown"

    lines = [
        f"Device:     {device} (firmware {firmware})",
        f"Battery:    {bat_str}",
        f"Brightness: {bright_str}",
        (
            f"State:      screen={_fmt_flag(gs.get('screenStatus'))} "
            f"hall={_fmt_flag(gs.get('hallStatus'))} "
            f"mic={_fmt_flag(gs.get('micStatus'))} "
            f"focus={_fmt_flag(focus.get('enable'))}"
        ),
        f"Auto-lock:  {lock_str}",
        f"Crown:      {crown_str}",
    ]
    return "\n".join(lines)


def format_command_result(result: dict) -> str:
    sent = result.get("sent", "command")
    if result.get("stateSynchronized"):
        return f"{sent}: state synchronized"
    ack = "acknowledged" if result.get("acknowledged") else "sent (unacknowledged)"
    return f"{sent}: {ack}"


def _parse_brightness(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid brightness value: {raw!r}") from exc
    if not 0 <= value <= 10:
        raise argparse.ArgumentTypeError("brightness must be between 0 and 10")
    return value


def _add_common_flags(parser: argparse.ArgumentParser, *, suppress_defaults: bool) -> None:
    d = argparse.SUPPRESS if suppress_defaults else None
    parser.add_argument(
        "--url",
        default=d,
        help="loopback bridge URL (default $OPENRAYNEO_URL or http://127.0.0.1:8765)",
    )
    parser.add_argument(
        "--token",
        default=d,
        help="bearer token (default $OPENRAYNEO_TOKEN or XDG config token file)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=argparse.SUPPRESS if suppress_defaults else DEFAULT_TIMEOUT_S,
        help=f"HTTP timeout in seconds (default {DEFAULT_TIMEOUT_S})",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        default=argparse.SUPPRESS if suppress_defaults else False,
        help="print raw JSON response",
    )


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    _add_common_flags(common, suppress_defaults=True)

    parser = argparse.ArgumentParser(
        prog="rayneoctl.py",
        description="Control RayNeo iO glasses via the local OpenRayneo bridge.",
    )
    _add_common_flags(parser, suppress_defaults=False)

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("status", parents=[common], help="show battery, brightness, state, and settings")

    p_bright = sub.add_parser("brightness", parents=[common], help="set display brightness (0..10)")
    p_bright.add_argument("value", type=_parse_brightness, help="brightness level (0..10)")

    p_lock = sub.add_parser("auto-lock", parents=[common], help="set auto-lock timeout in seconds")
    p_lock.add_argument("seconds", type=int, choices=AUTO_LOCK_CHOICES, help="timeout in seconds")

    p_crown = sub.add_parser("crown", parents=[common], help="configure Smart Crown actions")
    p_crown.add_argument(
        "--direction", type=int, required=True, choices=CROWN_DIRECTION_CHOICES,
        help="scroll direction (0 or 1)",
    )
    p_crown.add_argument(
        "--double",
        type=int,
        default=None,
        help="double-click action ID (0=ask-ai,1=dashboard,2=focus,3=record,4=captions,5=teleprompter,6=lifelog,7=none,8=todo,9=prompt)",
    )
    p_crown.add_argument(
        "--long-press",
        type=int,
        default=None,
        help="long-press action ID (0=ask-ai,1=dashboard,2=focus,3=record,4=captions,5=teleprompter,7=none,8=todo,9=prompt)",
    )

    p_focus = sub.add_parser("focus", parents=[common], help="toggle focus (DND) mode")
    p_focus.add_argument("state", choices=("on", "off"), help="on or off")

    p_declutter = sub.add_parser(
        "declutter", parents=[common], help="clear home-screen dashboard widgets"
    )
    p_declutter.add_argument(
        "--simple-mode", type=int, default=0, choices=SIMPLE_MODE_CHOICES,
        help="dashboard simple_mode (0, 1, or 2; default 0)",
    )

    sub.add_parser("sync-time", parents=[common], help="synchronize host clock and timezone")
    return parser


def dispatch(args: argparse.Namespace, client: GlassesClient) -> tuple[dict, str]:
    cmd = args.command
    if cmd == "status":
        status_resp = client.get_status()
        try:
            settings_resp = client.get_settings()
        except BridgeHTTPError as err:
            if err.status == 404:
                settings_resp = {}
            else:
                raise
        return {"status": status_resp, "settings": settings_resp}, format_status(
            status_resp, settings_resp
        )
    if cmd == "brightness":
        resp = client.set_brightness(args.value)
        return resp, format_command_result(resp)
    if cmd == "auto-lock":
        resp = client.patch_control("auto_lock_time", value=args.seconds)
        return resp, format_command_result(resp)
    if cmd == "crown":
        data: dict[str, int] = {}
        if args.double is not None:
            data["double"] = args.double
        if args.long_press is not None:
            data["longPress"] = args.long_press
        resp = client.patch_control(
            "crown_config", value=args.direction, data=data if data else None
        )
        return resp, format_command_result(resp)
    if cmd == "focus":
        resp = client.set_focus_enabled(args.state == "on")
        return resp, format_command_result(resp)
    if cmd == "declutter":
        resp = client.patch_dashboard(simple_mode=args.simple_mode, widgets=[])
        return resp, format_command_result(resp)
    if cmd == "sync-time":
        body = build_sync_time_payload()
        resp = client.request("PATCH", "/v1/glasses/control", body)
        return resp, format_command_result(resp)
    raise ValueError(f"unknown command: {cmd}")


def main(
    argv: list[str] | None = None,
    *,
    env: dict[str, str] | None = None,
    stdout=None,
    stderr=None,
) -> int:
    stdout = sys.stdout if stdout is None else stdout
    stderr = sys.stderr if stderr is None else stderr
    args = build_parser().parse_args(argv)
    try:
        base_url = resolve_base_url(getattr(args, "url", None), env)
    except ValueError as err:
        print(f"error: {err}", file=stderr)
        return 2
    token = getattr(args, "token", None) or read_token(env)
    timeout_s = float(getattr(args, "timeout", DEFAULT_TIMEOUT_S))
    client = GlassesClient(base_url=base_url, token=token, timeout_s=timeout_s)
    try:
        raw, summary = dispatch(args, client)
    except BRIDGE_ERRORS as err:
        print(f"error: {err}", file=stderr)
        return 1
    if getattr(args, "json", False):
        print(json.dumps(raw, indent=2, sort_keys=True), file=stdout)
    else:
        print(summary, file=stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main())
