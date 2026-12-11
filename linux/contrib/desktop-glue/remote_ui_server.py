# Copyright 2026 OpenRayneo Contributors
# SPDX-License-Identifier: Apache-2.0
"""Loopback HTTP + SSE companion chat server and CLI lifecycle helpers (stdlib-only)."""

from __future__ import annotations

import argparse, errno, hmac, inspect, ipaddress, json, math, os, queue, secrets, selectors, socket, socketserver, stat, sys, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.parse import parse_qsl, quote, urlsplit
from agy_session import AGY_MODES

DEFAULT_UI_HOST, DEFAULT_UI_PORT, MAX_BODY_BYTES, DEFAULT_SSE_KEEPALIVE_S = "127.0.0.1", 8766, 262_144, 15.0
_HTML_FILENAME, _NONCE_PLACEHOLDER, _CLOSING = "remote_ui.html", "__CSP_NONCE__", (503, "closing", "server shutting down")
_ASSETS = {"/remote_ui.css": ("remote_ui.css", "text/css; charset=utf-8"), "/remote_ui.js": ("remote_ui.js", "text/javascript; charset=utf-8")}
_ROUTES = {
    "/": ("GET",), "/remote_ui.css": ("GET",), "/remote_ui.js": ("GET",),
    "/api/state": ("GET",), "/api/events": ("GET",), "/api/message": ("POST",),
    "/api/cancel": ("POST",), "/api/reset": ("POST",), "/api/mode": ("POST",),
    "/api/model": ("POST",), "/api/usage/refresh": ("POST",),
}
_BASE_HDRS = (("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff"), ("Referrer-Policy", "no-referrer"))
_SSE_HDRS = (("Content-Type", "text/event-stream; charset=utf-8"), ("Cache-Control", "no-cache, no-store"), ("X-Accel-Buffering", "no"), ("X-Content-Type-Options", "nosniff"), ("Referrer-Policy", "no-referrer"))
__all__ = ["DEFAULT_SSE_KEEPALIVE_S", "DEFAULT_UI_HOST", "DEFAULT_UI_PORT", "MAX_BODY_BYTES", "RemoteUIServer", "StagedUI", "activate_companion_ui", "add_ui_flags", "prepare_companion_ui", "shutdown_companion_ui", "validate_loopback_host", "validate_ui_args", "validate_ui_token"]

def _accepts_kw(fn: Any, name: str) -> bool:
    try: ps = inspect.signature(fn).parameters
    except (TypeError, ValueError): return False
    return name in ps or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in ps.values())
def _default_log(msg: str) -> None: print(f"[remote_ui_server] {msg}", file=sys.stderr, flush=True)
def _remaining(deadline: float) -> float: return max(0.0, deadline - time.monotonic())
def _json_line(payload: Any) -> str: return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
def _safe_utf8(text: str) -> bytes: return text.encode("utf-8", "replace")
def _call_quiet(fn: Any, *args: Any, **kwargs: Any) -> None:
    if callable(fn):
        try: fn(*args, **kwargs)
        except Exception: pass
def _is_ipv6(host: str) -> bool:
    try: return ipaddress.ip_address(host).version == 6
    except ValueError: return False
def _hub_error_kind(exc: BaseException) -> str | None:
    names = {c.__name__ for c in type(exc).__mro__}
    return "closing" if "HubClosingError" in names else ("busy" if names & {"HubBusyError", "SessionBusyError"} else None)
def _wake_queue(q: queue.Queue[Any]) -> None:
    for _ in range(2):
        try: q.put_nowait(None); return
        except queue.Full:
            try: q.get_nowait()
            except queue.Empty: pass
def _validate_port(port: Any) -> int:
    if isinstance(port, bool) or not isinstance(port, int) or not (0 <= port <= 65535): raise ValueError(f"UI port must be an integer between 0 and 65535, got {port!r}")
    return port

def validate_loopback_host(host: str) -> str:
    """Validate and normalize a loopback host to a verified numeric loopback IP."""
    raw = host.strip() if isinstance(host, str) else ""
    bracketed = raw.startswith("[") and raw.endswith("]")
    inner = raw[1:-1] if bracketed else raw
    if not bracketed and inner.lower() == "localhost": return "127.0.0.1"
    if inner and "%" not in inner:
        try: addr = ipaddress.ip_address(inner)
        except ValueError: addr = None
        if addr is not None and addr.is_loopback and not getattr(addr, "ipv4_mapped", None) and (not bracketed or addr.version == 6):
            return str(addr)
    raise ValueError(f"UI host must be localhost or a loopback IP, got {host!r}")

def validate_ui_token(token: str) -> str:
    """Validate a Bearer token is non-empty printable ASCII without whitespace or control chars."""
    if not isinstance(token, str) or not token or any(not (0x21 <= ord(ch) <= 0x7E) for ch in token):
        raise ValueError("UI token must be non-empty printable ASCII without whitespace or control characters")
    return token

def _read_token_file(path: str) -> str:
    p = os.path.expanduser(path.strip()) if isinstance(path, str) else ""
    if not p: raise ValueError("--ui-token-file must not be empty")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        with os.fdopen(os.open(p, flags), "rb") as fh:
            if not stat.S_ISREG((st := os.fstat(fh.fileno())).st_mode): raise ValueError("--ui-token-file must be a regular file")
            if st.st_size > 4096: raise ValueError("--ui-token-file exceeds 4096 bytes")
            raw = fh.read(4097).decode("ascii").strip("\r\n")
    except (OSError, UnicodeDecodeError) as err:
        raise ValueError(f"failed to read --ui-token-file: {err}") from None
    return validate_ui_token(raw)

def _parse_authority(authority: str) -> tuple[str, int] | None:
    if not authority or authority.endswith(":") or any(ch <= " " or ch in "/?#@\\" for ch in authority): return None
    try: u = urlsplit(f"http://{authority}"); port = u.port
    except ValueError: return None
    if (not u.hostname or u.netloc != authority or u.username is not None or u.password is not None
            or u.path or u.query or u.fragment or "%" in u.hostname): return None
    host = u.hostname.lower()
    try: host = str(ipaddress.ip_address(host))
    except ValueError: pass
    resolved = 80 if port is None else port
    return (host, resolved) if 1 <= resolved <= 65535 else None

def _parse_origin(origin: str) -> tuple[str, int] | None:
    if not origin or any(ch <= " " or ch in "?#@" for ch in origin): return None
    try: u = urlsplit(origin)
    except ValueError: return None
    ok = u.scheme == "http" and not (u.path or u.query or u.fragment) and u.username is None and u.password is None
    return _parse_authority(u.netloc) if ok else None

class _TrackUIFlagAction(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        if (flags := getattr(namespace, "_explicit_ui_flags", None)) is None:
            flags = set(); setattr(namespace, "_explicit_ui_flags", flags)
        flags.add(self.option_strings[0])

def add_ui_flags(parser: argparse.ArgumentParser, env: Mapping[str, str] | None = None) -> None:
    """Register companion UI CLI flags on ``parser``."""
    raw_token = (os.environ if env is None else env).get("OPENRAYNEO_UI_TOKEN")
    parser.add_argument("--ui-host", default=DEFAULT_UI_HOST, action=_TrackUIFlagAction)
    parser.add_argument("--ui-port", type=int, default=DEFAULT_UI_PORT, action=_TrackUIFlagAction)
    parser.add_argument("--no-ui", action="store_true")
    parser.add_argument("--ui-token", default=(raw_token if raw_token else None), action=_TrackUIFlagAction)
    parser.add_argument("--ui-token-file", default=None, action=_TrackUIFlagAction)

def validate_ui_args(parser: argparse.ArgumentParser, args: argparse.Namespace, backend: str) -> None:
    """Validate companion UI CLI flags against the resolved ``backend``."""
    explicit = set(getattr(args, "_explicit_ui_flags", None) or ())
    if backend == "oneshot":
        if bad := [f for f in ("--ui-host", "--ui-port", "--ui-token", "--ui-token-file") if f in explicit]:
            parser.error(f"{', '.join(bad)} require --backend agy-stream (not supported with oneshot backend)")
        args.ui_token = None; return
    if "--ui-token" in explicit and "--ui-token-file" in explicit:
        parser.error("--ui-token and --ui-token-file are mutually exclusive")
    try:
        args.ui_host = validate_loopback_host(args.ui_host); _validate_port(args.ui_port)
        if getattr(args, "ui_token_file", None) is not None: args.ui_token = _read_token_file(args.ui_token_file)
        elif args.ui_token is not None: validate_ui_token(args.ui_token)
    except ValueError as err: parser.error(str(err))

class _CompanionUIHandler(BaseHTTPRequestHandler):
    server: RemoteUIServer
    def log_message(self, format: str, *args: Any) -> None: return  # noqa: A002
    def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
        self._send_err(code, "http_error", "request error")
    def _send_bytes(self, status: int, body: bytes, ctype: str, extra: Mapping[str, str] | None = None) -> None:
        self.close_connection = True; self.send_response(status)
        for k, v in (("Content-Type", ctype), ("Content-Length", str(len(body))), *_BASE_HDRS, *(extra or {}).items()):
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD" and body: self.wfile.write(body)
    def _send_json(self, status: int, payload: Mapping[str, Any], extra: Mapping[str, str] | None = None) -> None:
        self._send_bytes(status, _safe_utf8(_json_line(payload)), "application/json; charset=utf-8", extra)
    def _send_err(self, status: int, code: str, message: str, extra: Mapping[str, str] | None = None) -> None:
        self._send_json(status, {"error": code, "message": message}, extra)
    def _check_authority(self) -> bool:
        hosts, origins = self.headers.get_all("Host") or [], self.headers.get_all("Origin") or []
        req = _parse_authority(hosts[0].strip()) if len(hosts) == 1 else None
        if req is None or req[0] not in self.server._allowed_hosts or req[1] != self.server.port: return False
        return (not origins) or (len(origins) == 1 and _parse_origin(origins[0].strip()) == req)
    def _check_bearer(self) -> bool:
        headers = self.headers.get_all("Authorization") or []
        parts = headers[0].strip().split() if len(headers) == 1 else []
        if len(parts) != 2 or parts[0].lower() != "bearer": return False
        try: return hmac.compare_digest(parts[1].encode("ascii"), self.server._token_bytes)
        except UnicodeEncodeError: return False
    def _read_json_body(self, *, allow_empty: bool) -> tuple[dict[str, Any] | None, tuple[int, str, str] | None]:
        if (te := (self.headers.get("Transfer-Encoding") or "").strip()) and te.lower() != "identity":
            return None, (400, "invalid_request", "chunked transfer encoding is not supported")
        raw_lens = self.headers.get_all("Content-Length") or []
        if not raw_lens: return ({}, None) if allow_empty else (None, (400, "invalid_request", "missing JSON body"))
        s = raw_lens[0].strip() if len(raw_lens) == 1 else ""
        length = int(s) if s.isascii() and s.isdigit() else -1
        if length < 0: return None, (400, "invalid_request", "invalid Content-Length header")
        if length > MAX_BODY_BYTES: return None, (413, "payload_too_large", f"request body exceeds {MAX_BODY_BYTES} bytes")
        if length == 0: return ({}, None) if allow_empty else (None, (400, "invalid_json", "empty JSON body"))
        if len(raw := self.rfile.read(length)) != length: return None, (400, "invalid_json", "incomplete request body")
        try: text = raw.decode("utf-8"); data = {} if (allow_empty and not text.strip()) else json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError): return None, (400, "invalid_json", "invalid UTF-8 JSON payload")
        if not isinstance(data, dict): return None, (400, "invalid_request", "JSON body must be an object")
        try: _json_line(data).encode("utf-8")
        except UnicodeEncodeError: return None, (400, "invalid_json", "invalid unicode surrogate in JSON payload")
        return data, None

    def _dispatch(self) -> None:
        if not self._check_authority(): return self._send_err(403, "forbidden", "invalid Host or Origin")
        if self.server.closing: return self._send_err(*_CLOSING)
        path, has_q, query = self.path.partition("?")
        path, has_f, _ = path.partition("#")
        if has_q and any(k.lower() == "token" for k, _ in parse_qsl(query.split("#", 1)[0], keep_blank_values=True)):
            return self._send_err(401, "unauthorized", "query-string token is not allowed", {"WWW-Authenticate": "Bearer"})
        if (path == "/api" or path.startswith("/api/")) and not self._check_bearer():
            return self._send_err(401, "unauthorized", "missing or invalid bearer token", {"WWW-Authenticate": "Bearer"})
        if has_q or has_f: return self._send_err(400, "invalid_request", "query parameters are not allowed")
        if (allowed := _ROUTES.get(path)) is None: return self._send_err(404, "not_found", "endpoint not found")
        if self.command not in allowed: return self._send_err(405, "method_not_allowed", "method not allowed", {"Allow": ", ".join(allowed)})
        if path == "/": self._handle_index()
        elif path in _ASSETS: self._handle_asset(*_ASSETS[path])
        elif path == "/api/state": self._send_json(200, self.server.hub.snapshot())
        elif path == "/api/events": self._handle_events()
        else: self._handle_post(path)
    do_GET = do_POST = do_HEAD = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = _dispatch
    def _handle_asset(self, filename: str, ctype: str) -> None:
        try: data = self.server._html_path.with_name(filename).read_bytes()
        except OSError: return self._send_err(500, "ui_unavailable", "companion UI asset not found")
        self._send_bytes(200, data, ctype)
    def _handle_index(self) -> None:
        try: template = self.server._html_path.read_text(encoding="utf-8")
        except OSError: return self._send_err(500, "ui_unavailable", "companion UI asset not found")
        nonce = secrets.token_urlsafe(16)
        csp = f"default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
        self._send_bytes(200, template.replace(_NONCE_PLACEHOLDER, nonce).encode("utf-8"), "text/html; charset=utf-8", {"Content-Security-Policy": csp, "X-Frame-Options": "DENY"})
    def _handle_events(self) -> None:
        srv, thread, q = self.server, threading.current_thread(), None
        with srv._sse_lock:
            if srv._closing: return self._send_err(*_CLOSING)
            srv._sse_clients[self.connection] = None; srv._sse_threads.add(thread)
        try:
            try: q, snap = srv.hub.subscribe()
            except Exception as err:
                if _hub_error_kind(err) == "closing": return self._send_err(*_CLOSING)
                raise
            with srv._sse_lock:
                if srv._closing or self.connection not in srv._sse_clients: return self._send_err(*_CLOSING)
                srv._sse_clients[self.connection] = q
            self.close_connection = True; self.send_response(200)
            for k, v in _SSE_HDRS: self.send_header(k, v)
            self.end_headers()
            init_rev = snap.get("rev", 0) if isinstance(snap, dict) else 0
            self.wfile.write(_safe_utf8(f"retry: 2000\n\nevent: state\ndata: {_json_line(snap)}\n\n")); self.wfile.flush()
            while not srv.closing:
                try: item = q.get(timeout=srv._keepalive_s)
                except queue.Empty:
                    if srv.closing: break
                    self.wfile.write(b": keepalive\n\n"); self.wfile.flush(); continue
                if item is None: break
                ev, data = (item.get("event", "message"), item.get("data")) if isinstance(item, dict) else item
                if isinstance(ev_rev := (data.get("rev") if isinstance(data, dict) else None), int) and ev_rev <= init_rev: continue
                self.wfile.write(_safe_utf8(f"event: {str(ev).replace(chr(13), '').replace(chr(10), '')}\ndata: {_json_line(data)}\n\n")); self.wfile.flush()
        except OSError: pass
        finally:
            if q is not None: _call_quiet(srv.hub.unsubscribe, q)
            with srv._sse_lock: srv._sse_clients.pop(self.connection, None); srv._sse_threads.discard(thread)
    def _handle_post(self, path: str) -> None:
        body, err = self._read_json_body(allow_empty=path in ("/api/cancel", "/api/reset", "/api/usage/refresh"))
        if err is not None: return self._send_err(*err)
        assert body is not None
        try:
            if path == "/api/message":
                if not isinstance(content := body.get("content"), str) or not content.strip(): return self._send_err(400, "invalid_request", "content must be a non-empty string")
                turn = self.server.hub.submit_text(content); td = turn.to_dict() if hasattr(turn, "to_dict") else turn
                self._send_json(202, {"ok": True, "turn_id": td["id"], "turn": td})
            elif path == "/api/cancel":
                if (tid := body.get("target_id")) is not None and not isinstance(tid, str): return self._send_err(400, "invalid_request", "target_id must be a string")
                if not isinstance(only_listening := body.get("only_listening", False), bool): return self._send_err(400, "invalid_request", "only_listening must be a boolean")
                cancelled, res_tid = self.server.hub.cancel(target_id=tid, only_listening=only_listening); self._send_json(200, {"ok": True, "cancelled": bool(cancelled), "target_id": res_tid})
            elif path == "/api/reset": self._send_json(200, self.server.hub.reset())
            elif path == "/api/mode":
                if not isinstance(mode := body.get("mode"), str) or mode not in AGY_MODES: return self._send_err(400, "invalid_request", f"mode must be one of {', '.join(AGY_MODES)}")
                self._send_json(200, self.server.hub.set_mode(mode))
            elif path == "/api/model":
                if not isinstance(model := body.get("model"), str): return self._send_err(400, "invalid_request", "model must be a string")
                self._send_json(200, self.server.hub.set_model(model))
            elif path == "/api/usage/refresh":
                self._send_json(200, self.server.hub.refresh_usage(force=True))
        except ValueError as exc: self._send_err(400, "invalid_request", str(exc) or "invalid request")
        except Exception as exc:
            if (kind := _hub_error_kind(exc)) == "busy": self._send_err(409, "busy", str(exc) or "hub is busy")
            elif kind == "closing": self._send_err(*_CLOSING)
            else: self._send_err(500, "internal_error", "request failed")

class RemoteUIServer(ThreadingHTTPServer):
    """Loopback-only authenticated HTTP + SSE server with two-phase bind/start and bounded shutdown."""
    allow_reuse_address, daemon_threads, block_on_close = True, True, False
    def __init__(self, hub: Any, *, host: str = DEFAULT_UI_HOST, port: int = DEFAULT_UI_PORT, token: str | None = None,
                 html_path: str | os.PathLike[str] | None = None, keepalive_s: float = DEFAULT_SSE_KEEPALIVE_S,
                 log_fn: Callable[[str], None] = _default_log) -> None:
        self.hub, self.host, self.port = hub, validate_loopback_host(host), _validate_port(port)
        self.token = secrets.token_hex(16) if token is None else validate_ui_token(token)
        self._token_bytes = self.token.encode("ascii")
        if isinstance(keepalive_s, bool) or not math.isfinite(float(keepalive_s)) or float(keepalive_s) <= 0.0:
            raise ValueError(f"keepalive_s must be finite and positive, got {keepalive_s!r}")
        self._keepalive_s, self._log_fn = float(keepalive_s), log_fn
        self._html_path = Path(html_path) if html_path is not None else Path(__file__).resolve().with_name(_HTML_FILENAME)
        self._sse_lock, self._sse_clients, self._sse_threads = threading.Lock(), {}, set()
        self._closing = self._bound = self._started = self._closed = False
        self._allowed_hosts = frozenset({"127.0.0.1", "localhost", "::1", self.host.lower()})
        self.base_url, self.launch_url, self._thread, self._serve_stopped = "", "", None, threading.Event()
        self._serve_stopped.set()
        self.address_family = socket.AF_INET6 if _is_ipv6(self.host) else socket.AF_INET
        super().__init__((self.host, self.port), _CompanionUIHandler, bind_and_activate=False)
    @property
    def closing(self) -> bool: return self._closing
    def handle_error(self, request: Any, client_address: Any) -> None: return
    def server_bind(self) -> None:
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = str(self.server_address[0]), int(self.server_address[1])
    def bind(self) -> str:
        if self._bound: return self.launch_url
        if self._closed: raise RuntimeError("RemoteUIServer is already closed")
        try: self.server_bind(); self.server_activate()
        except Exception: self.server_close(); raise
        sock_addr = self.socket.getsockname()
        self.host, self.port = str(sock_addr[0]), int(sock_addr[1])
        self._allowed_hosts = frozenset({"127.0.0.1", "localhost", "::1", self.host.lower()})
        self.base_url = f"http://{f'[{self.host}]' if _is_ipv6(self.host) else self.host}:{self.port}"
        self.launch_url, self._bound = f"{self.base_url}/#token={quote(self.token, safe='')}", True
        return self.launch_url
    def serve_forever(self, poll_interval: float = 0.2) -> None:
        self._serve_stopped.clear(); step = min(max(0.01, float(poll_interval)), 0.05)
        try:
            with selectors.DefaultSelector() as sel:
                sel.register(self, selectors.EVENT_READ)
                while not self._closing:
                    if sel.select(step) and not self._closing: self._handle_request_noblock()
                    self.service_actions()
        except (OSError, ValueError): pass
        finally: self._serve_stopped.set()
    def shutdown(self) -> None: self.mark_closing(); self._serve_stopped.wait()
    def start(self) -> str:
        url = self.bind()
        if self._started: return url
        self._started = True; self._serve_stopped.clear()
        self._thread = threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.2}, name="openrayneo-ui-http", daemon=True)
        self._thread.start(); self._log_fn(f"companion UI ready: {url}"); return url
    def mark_closing(self) -> None:
        with self._sse_lock: self._closing = True
    def interrupt_and_stop(self, deadline: float) -> None:
        with self._sse_lock: self._closing = True; clients, threads = list(self._sse_clients.items()), list(self._sse_threads)
        for sock, q in clients:
            if q is not None: _wake_queue(q)
            try: sock.shutdown(socket.SHUT_RDWR)
            except OSError: pass
        for t in (self._thread, *threads):
            if t is not None and t is not threading.current_thread() and t.is_alive(): t.join(timeout=_remaining(deadline))
        self.server_close()
    def server_close(self) -> None:
        if not self._closed: self._closed = True; super().server_close()
    def close(self, timeout_s: float = 2.0) -> None: self.interrupt_and_stop(time.monotonic() + max(0.0, float(timeout_s)))
    def __enter__(self) -> RemoteUIServer: return self
    def __exit__(self, *_exc: object) -> None: self.close()

class StagedUI:
    def __init__(self, *, hub: Any, server: RemoteUIServer) -> None: self.hub, self.server = hub, server
    @property
    def launch_url(self) -> str: return self.server.launch_url
    def close(self, timeout_s: float = 2.0) -> None: self.server.mark_closing(); _call_quiet(getattr(self.hub, "begin_close", None)); self.server.close(timeout_s=timeout_s)
    def __enter__(self) -> StagedUI: return self
    def __exit__(self, *_exc: object) -> None: self.close()

def prepare_companion_ui(args: argparse.Namespace, *, backend: str, responder: object, cwd: str, mode: str,
                         hydrate_mode: str = "none", endpoint_status: dict[str, Any] | None = None,
                         log_fn: Callable[[str], None] = _default_log) -> tuple[StagedUI | None, bool]:
    if backend != "agy-stream" or bool(getattr(args, "no_ui", False)): return None, False
    ui_host, ui_port = validate_loopback_host(getattr(args, "ui_host", DEFAULT_UI_HOST)), _validate_port(getattr(args, "ui_port", DEFAULT_UI_PORT))
    ef = getattr(args, "_explicit_ui_flags", None)
    explicit = bool({"--ui-host", "--ui-port"} & set(ef)) if ef is not None else (ui_host != DEFAULT_UI_HOST or ui_port != DEFAULT_UI_PORT)
    from remote_chat_hub import RemoteChatHub
    hub = RemoteChatHub(responder, cwd=cwd, mode=mode, hydrate_mode=hydrate_mode, endpoint=endpoint_status, log_fn=log_fn)
    server = RemoteUIServer(hub, host=ui_host, port=ui_port, token=getattr(args, "ui_token", None), log_fn=log_fn)
    try: server.bind()
    except OSError as err:
        server.server_close(); _call_quiet(getattr(hub, "begin_close", None))
        if err.errno == errno.EADDRINUSE and not explicit: log_fn(f"companion UI disabled: {ui_host}:{ui_port} already in use (pass --ui-port to pick another port)"); return None, True
        raise
    return StagedUI(hub=hub, server=server), False

def activate_companion_ui(staged: StagedUI | None, *, agent: object, state_tracker: object | None = None,
                          log_fn: Callable[[str], None] | None = None) -> tuple[Any, RemoteUIServer | None]:
    if staged is None: return None, None
    from remote_chat_hub import StateHooks
    hub, server = staged.hub, staged.server
    if log_fn is not None: server._log_fn = log_fn
    noop = lambda *_a, **_k: False
    hooks = tuple(getattr(agent, n, None) or noop for n in ("_claim_state_owner", "_publish_state", "_release_state_owner"))
    def _publish_idle_meta(**kwargs: Any) -> bool:
        if callable(fn := getattr(agent, "_publish_idle_meta", None)): return bool(fn(**kwargs))
        if (tracker := state_tracker if state_tracker is not None else getattr(agent, "state_tracker", None)) is None: return False
        kw = {"active_tool": "", "subagents": (), **kwargs}
        if (lock := getattr(agent, "_state_lock", None)) is not None:
            with lock: return False if getattr(agent, "_state_owner", None) is not None else bool(tracker.update("idle", **kw))
        return bool(tracker.update("idle", **kw))
    def _cancel_voice(target_id: str | None = None) -> bool:
        return bool(fn(target_id)) if callable(fn := getattr(agent, "cancel_voice_turn", None)) else (bool(fn()) if callable(fn := getattr(agent, "_cancel_primary_and_wait", None)) else False)
    def _on_mode_change(m: str) -> None:
        if callable(fn := getattr(agent, "on_mode_change", None)): fn(m)
        else: setattr(agent, "mode", m)
    setattr(agent, "chat_hub", hub)
    if callable(attach_fn := getattr(hub, "attach_voice_hooks", None)):
        attach_fn(state_hooks=StateHooks(*hooks, _publish_idle_meta), cancel_voice_fn=_cancel_voice, on_mode_change=_on_mode_change)
    server.start(); return hub, server

def shutdown_companion_ui(staged_or_server: StagedUI | RemoteUIServer | None, hub: Any, agent: Any, responder: Any,
                          state_tracker: Any, *, timeout_s: float = 6.0) -> None:
    deadline = time.monotonic() + max(0.0, float(timeout_s))
    server = staged_or_server.server if isinstance(staged_or_server, StagedUI) else staged_or_server
    if hub is None and isinstance(staged_or_server, StagedUI): hub = staged_or_server.hub
    for fn in (getattr(server, "mark_closing", None), getattr(hub, "begin_close", None), getattr(hub, "signal_cancel", None)): _call_quiet(fn)
    if agent is not None and callable(stop_fn := getattr(agent, "stop", None)):
        if _accepts_kw(stop_fn, "close_resources"): _call_quiet(stop_fn, wait=False, close_resources=False)
        else: _call_quiet(stop_fn, wait=False) if _accepts_kw(stop_fn, "wait") else _call_quiet(stop_fn)
    if server is not None:
        if callable(fn := getattr(server, "interrupt_and_stop", None)): _call_quiet(fn, deadline)
        else: _call_quiet(getattr(server, "close", None), timeout_s=_remaining(deadline))
    _call_quiet(getattr(hub, "join_workers", None), deadline)
    if agent is not None:
        if hasattr(agent, "_overlay_thread") or hasattr(agent, "_thread"):
            for attr in ("_overlay_thread", "_thread"):
                if (t := getattr(agent, attr, None)) is not None and t is not threading.current_thread() and t.is_alive(): t.join(timeout=_remaining(deadline))
        else: _call_quiet(getattr(agent, "wait", None), timeout=_remaining(deadline))
    if responder is not None: _call_quiet(getattr(responder, "cancel", None)); _call_quiet(getattr(responder, "close", None))
    if state_tracker is not None and callable(close_fn := getattr(state_tracker, "close", None)):
        close_kw = lambda rem: _call_quiet(close_fn, timeout_s=rem) if _accepts_kw(close_fn, "timeout_s") else _call_quiet(close_fn)
        if (lock := getattr(agent, "_state_lock", None) if agent is not None else None) is not None:
            if lock.acquire(timeout=_remaining(deadline)):
                try: setattr(agent, "_state_owner", None); close_kw(_remaining(deadline))
                finally: lock.release()
        else: close_kw(_remaining(deadline))
    _call_quiet(getattr(server, "server_close", None))
