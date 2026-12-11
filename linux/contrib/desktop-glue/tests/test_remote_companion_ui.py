"""Hermetic tests for shared companion UI: security, SSE, coexistence, hydration, and staging."""
from __future__ import annotations
import contextlib, io, json, os, re, shutil, signal, socket, subprocess, sys, tempfile, threading, time, unittest
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, quote, unquote, urlsplit
TESTS_DIR = Path(__file__).resolve().parent
GLUE_DIR, LINUX_DIR = TESTS_DIR.parent, TESTS_DIR.parent.parent.parent
for _p in (str(TESTS_DIR), str(GLUE_DIR)):
    if _p not in sys.path: sys.path.insert(0, _p)
from test_crown_cancel import _exit_event, _native_click  # noqa: E402
from test_desktop_glue import event  # noqa: E402
from test_voice_agent_ux import StreamVoiceClient  # noqa: E402
from test_voice_remote import _PCM, _ev_delta, _ev_init, _ev_res, _ev_tool, _isolated_env, _make_voice_bridge, _read_jsonl, _wait_dead, _wait_for  # noqa: E402
import agy_session as agy, rayneo_dictate, rayneo_voice_agent as va, remote_chat_hub as hub_mod  # noqa: E402
import remote_state as rs, remote_ui_server as ui, voice_agent_responder as var  # noqa: E402

_PERSIST_STUB = r"""
import json, os, sys, time
from pathlib import Path
plan = json.loads(Path(os.environ["AGY_STUB_PLAN"]).read_text(encoding="utf-8"))
lp, ip = Path(os.environ["AGY_STUB_LOG"]), Path(os.environ["AGY_STUB_IDX"])
lp.open("a", encoding="utf-8").write(json.dumps({"kind": "spawn", "pid": os.getpid(), "argv": sys.argv[1:]}) + "\n")
for raw in sys.stdin:
    if not raw.strip(): continue
    idx = int(ip.read_text()) if ip.exists() else 0; ip.write_text(str(idx + 1))
    lp.open("a", encoding="utf-8").write(json.dumps({"kind": "turn", "pid": os.getpid(), "turn": idx, "content": json.loads(raw).get("message", {}).get("content", "")}) + "\n")
    for ev in plan["turns"][min(idx, len(plan["turns"]) - 1)].get("events", []):
        if gate := ev.get("_wait_file"):
            if sig := ev.get("_signal_file"): Path(sig).write_text(str(os.getpid()))
            end = time.monotonic() + float(ev.get("_timeout_s", 8.0))
            while time.monotonic() < end and not Path(gate).exists(): time.sleep(0.01)
        else: sys.stdout.write(json.dumps(ev) + "\n"); sys.stdout.flush()
"""


def _raw_http(host: str, port: int, method: str, path: str, headers: dict[str, str] | None = None,
              body: bytes = b"", *, ipv6: bool = False, include_host: bool = True, timeout: float = 4.0) -> tuple[int, dict[str, str], bytes]:
    hdrs = dict(headers or {})
    if include_host and not any(k.lower() == "host" for k in hdrs): hdrs["Host"] = f"[{host}]:{port}" if ipv6 else f"{host}:{port}"
    if body and not any(k.lower() == "content-length" for k in hdrs): hdrs["Content-Length"] = str(len(body))
    req = (f"{method} {path} HTTP/1.0\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items()) + "\r\n").encode("ascii") + body
    with socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(timeout); s.connect((host, port, 0, 0) if ipv6 else (host, port)); s.sendall(req)
        chunks = []
        while d := s.recv(65536): chunks.append(d)
    head, _, payload = b"".join(chunks).partition(b"\r\n\r\n")
    lines = head.decode("iso-8859-1", "replace").split("\r\n")
    return int(lines[0].split(" ", 2)[1]), {k.strip().lower(): v.strip() for ln in lines[1:] if ":" in ln for k, v in (ln.split(":", 1),)}, payload

def _req(srv: ui.RemoteUIServer, method: str, path: str, payload: dict | None = None,
         *, token: str | None = None, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], dict]:
    hdrs, tok = dict(headers or {}), (srv.token if token is None else token)
    if tok: hdrs.setdefault("Authorization", f"Bearer {tok}")
    body = b"" if payload is None else json.dumps(payload).encode("utf-8")
    if payload is not None: hdrs.setdefault("Content-Type", "application/json")
    st, rh, raw = _raw_http(srv.host, srv.port, method, path, hdrs, body, ipv6=":" in srv.host)
    return st, rh, json.loads(raw.decode("utf-8")) if raw else {}

class _SseStream:
    def __init__(self, srv: ui.RemoteUIServer) -> None:
        ipv6 = ":" in srv.host
        self.sock = socket.socket(socket.AF_INET6 if ipv6 else socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(4.0); self.sock.connect((srv.host, srv.port, 0, 0) if ipv6 else (srv.host, srv.port))
        hh = f"[{srv.host}]:{srv.port}" if ipv6 else f"{srv.host}:{srv.port}"
        self.sock.sendall(f"GET /api/events HTTP/1.0\r\nHost: {hh}\r\nAuthorization: Bearer {srv.token}\r\n\r\n".encode("ascii"))
        self.fh = self.sock.makefile("rb"); self.status = int(self.fh.readline().decode("iso-8859-1").split(" ", 2)[1])
        while self.fh.readline() not in (b"\r\n", b"\n", b""): pass
        self.events, self.keepalives, self.retry_ms, self._lock = [], 0, None, threading.Lock()
        self._t = threading.Thread(target=self._run, daemon=True); self._t.start()
    def _run(self) -> None:
        ev, data = "", []
        try:
            while raw := self.fh.readline():
                ln = raw.decode("utf-8", "replace").rstrip("\r\n")
                if not ln:
                    if data:
                        with self._lock: self.events.append((ev or "message", json.loads("\n".join(data))))
                    ev, data = "", []
                elif ln.startswith(":") and "keepalive" in ln:
                    with self._lock: self.keepalives += 1
                elif ln.startswith("retry:"): self.retry_ms = int(ln.split(":", 1)[1].strip())
                elif ln.startswith("event:"): ev = ln.split(":", 1)[1].strip()
                elif ln.startswith("data:"): data.append(ln.split(":", 1)[1].lstrip(" "))
        except (OSError, ValueError): pass
    def snap(self) -> list[tuple[str, dict]]:
        with self._lock: return list(self.events)
    def __enter__(self) -> _SseStream: return self
    def __exit__(self, *_a) -> None:
        for op in (lambda: self.sock.shutdown(socket.SHUT_RDWR), self.fh.close, self.sock.close):
            try: op()
            except OSError: pass
        self._t.join(timeout=2.0)

def _drain(q) -> list[dict]:
    out = []
    while not q.empty(): out.append(q.get_nowait())
    return out

def _fold_sse(items: list[dict]) -> dict:
    st: dict = {"busy": None, "turns": [], "active_turn": None, "rev": -1, "conversation_id": ""}
    for it in items:
        ev, d = it["event"], it["data"]
        if isinstance(d.get("rev"), int): st["rev"] = d["rev"]
        if ev == "state":
            for k in ("busy", "conversation_id", "turns", "active_turn"):
                if k in d: st[k] = list(d[k]) if k == "turns" else d[k]
        elif ev == "turn_end":
            st["active_turn"], st["busy"] = None, False
            st["turns"] = [*[t for t in st["turns"] if t["id"] != d["turn"]["id"]], d["turn"]]
        elif ev == "reset": st["turns"], st["active_turn"], st["conversation_id"], st["busy"] = [], None, "", False
    return st

def _write_transcript(brain: Path, cid: str, rows: list[dict | str]) -> None:
    p = brain / cid / ".system_generated" / "logs" / "transcript.jsonl"; p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text("\n".join(r if isinstance(r, str) else json.dumps(r) for r in rows) + "\n", encoding="utf-8")

def _make_persist_session(tmp: Path, plan: dict, name: str, **kw) -> tuple[agy.AgySession, Path]:
    stub, pp, lp, ip = tmp / f"{name}.py", tmp / f"{name}_p.json", tmp / f"{name}_l.jsonl", tmp / f"{name}_i.txt"
    stub.write_text(_PERSIST_STUB, encoding="utf-8"); pp.write_text(json.dumps(plan), encoding="utf-8"); rp = subprocess.Popen
    def _popen(argv, **pkw):
        pkw["env"] = {**(pkw.get("env") or os.environ), "AGY_STUB_PLAN": str(pp), "AGY_STUB_LOG": str(lp), "AGY_STUB_IDX": str(ip)}
        return rp(argv, **pkw)
    return agy.AgySession(agy_cmd=f"{sys.executable} {stub}", cwd=tmp, timeout_s=kw.pop("timeout_s", 8.0), popen=_popen, **kw), lp

@contextlib.contextmanager
def _wired_stack(tmp: Path, plan: dict, name: str, *, transcripts=(), recorder=None, client=None, system_prompt: str = "",
                 stream_replies: bool = True, max_reply_chars: int = var.MAX_REPLY_CHARS, keepalive_s: float = 15.0,
                 mode: str = "accept-edits", resume_id: str | None = None, continue_last: bool = False,
                 hydrate_mode: str = "none", brain_root: Path | None = None, now_fn=time.time, monotonic=time.monotonic):
    sess, lp = _make_persist_session(tmp, plan, name, mode=mode, resume_id=resume_id, continue_last=continue_last)
    tr, cli, tx_it = rs.RemoteStateTracker(path=tmp / f"{name}_remote.json", cwd=str(tmp), mode=mode), (client or StreamVoiceClient()), iter(transcripts)
    ag = va.VoiceAgent(cli, recorder or (lambda _s: _PCM), lambda _p: next(tx_it, ""), sess, show_thinking=True,
                       stream_replies=stream_replies, max_reply_chars=max_reply_chars, system_prompt=system_prompt, dismiss_on_empty=True,
                       enable_voice_dismiss=True, enable_meta_commands=True, state_tracker=tr, cwd=str(tmp), mode=mode, monotonic=monotonic)
    hub = hub_mod.RemoteChatHub(sess, cwd=str(tmp), mode=mode, hydrate_mode=hydrate_mode, brain_root=brain_root, now_fn=now_fn)
    srv = ui.RemoteUIServer(hub, host="127.0.0.1", port=0, keepalive_s=keepalive_s, log_fn=lambda _m: None)
    srv.bind(); ui.activate_companion_ui(ui.StagedUI(hub=hub, server=srv), agent=ag, state_tracker=tr, log_fn=lambda _m: None)
    try: yield sess, tr, cli, ag, hub, srv, lp
    finally: ui.shutdown_companion_ui(srv, hub, ag, sess, tr, timeout_s=3.0)

def _wait_idle(hub: hub_mod.RemoteChatHub, n: int | None = None, ag: va.VoiceAgent | None = None, t: float = 4.0) -> bool:
    return _wait_for(lambda: (ag is None or not ag.busy) and not hub.snapshot()["busy"] and (n is None or len(hub.snapshot()["turns"]) == n), t)


class SecurityAuthorityAndHygieneTests(unittest.TestCase):
    def test_cli_validation_rejects_bad_host_token_oneshot_and_strips_env(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ, _isolated_env(Path(tmp)), clear=True), \
             mock.patch.object(rayneo_dictate._OPENER, "open") as op, mock.patch.object(subprocess, "Popen") as pm, \
             contextlib.redirect_stderr(io.StringIO()):
            bad = [
                *(["--ui-host", h, "--no-preload"] for h in ("0.0.0.0", "::", "192.168.1.5", "evil.example", "::ffff:127.0.0.1")),
                *(["--ui-token", t, "--no-preload"] for t in ("", "has space", "tok\ttab", "tok\n", "toké")),
                *(["--backend", "oneshot", "--preset", "agy", f, v, "--no-preload"]
                  for f, v in (("--ui-port", "8766"), ("--ui-host", "127.0.0.1"), ("--ui-token", "abc"))),
            ]
            for argv in bad:
                with self.assertRaises(SystemExit, msg=str(argv)) as ctx: va.run_voice_agent_cli(argv)
                self.assertEqual(ctx.exception.code, 2, argv)
            op.assert_not_called(); pm.assert_not_called()
        with mock.patch.dict(os.environ, {"OPENRAYNEO_UI_TOKEN": "secret-tok", "KEEP_ME": "yes"}, clear=True):
            env = var._child_env()
            self.assertNotIn("OPENRAYNEO_UI_TOKEN", env); self.assertEqual((env["OPENRAYNEO_VOICE_AGENT"], env["KEEP_ME"]), ("1", "yes"))

    def test_ipv4_ipv6_token_roundtrip_authority_csp_and_log_hygiene(self):
        tok, enc = "s3cr+et%20#val/1=2", quote("s3cr+et%20#val/1=2", safe="")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); sess, _ = _make_persist_session(root, {"turns": [{"events": [_ev_res("ok")]}]}, "sec")
            hub, extra_logs, err_buf = hub_mod.RemoteChatHub(sess, cwd=str(root), mode="accept-edits"), [], io.StringIO()
            for bind_host, ipv6 in (("127.0.0.1", False), ("[::1]", True)):
                logs: list[str] = []
                with ui.RemoteUIServer(hub, host=bind_host, port=0, token=tok, log_fn=logs.append) as srv, contextlib.redirect_stderr(err_buf):
                    url = srv.start(); self.assertEqual(len(logs), 1); self.assertIn(f"/#token={enc}", url)
                    frag = urlsplit(url).fragment; dec = unquote(frag.split("=", 1)[1])
                    self.assertEqual((dec, parse_qs(frag)["token"][0]), (tok, tok))
                    self.assertEqual(_req(srv, "GET", "/api/state", token=dec)[0::2], (200, hub.snapshot()))
                    if not ipv6:
                        p = srv.port
                        for h_h, o_h, inc_h in (
                            (f"evil.example:{p}", None, True), (f"127.0.0.1:{p + 1 if p < 65535 else p - 1}", None, True),
                            (None, None, False), (f"127.0.0.1:{p}", f"http://localhost:{p}", True),
                            (f"127.0.0.1:{p}", "http://evil.example", True), (f"127.0.0.1:{p}", f"https://127.0.0.1:{p}", True),
                        ):
                            hdrs = {k: v for k, v in (("Host", h_h), ("Origin", o_h)) if v is not None}
                            s403, _, b403 = _raw_http(srv.host, p, "GET", "/api/state", hdrs, include_host=inc_h)
                            self.assertEqual(s403, 403, (h_h, o_h)); self.assertNotIn(tok, b403.decode()); self.assertNotIn(enc, b403.decode())
                        self.assertEqual(_req(srv, "GET", "/api/state", headers={"Origin": f"http://127.0.0.1:{p}"})[0], 200)
                        for qp, auth in (("/api/state", ""), ("/api/state", "Bearer wrong"), (f"/api/state?token={tok}", ""), (f"/api/state?token={enc}", "")):
                            s401, h401, b401 = _raw_http(srv.host, p, "GET", qp, {"Authorization": auth} if auth else {})
                            self.assertEqual((s401, h401.get("www-authenticate")), (401, "Bearer"))
                            self.assertNotIn(tok, b401.decode()); self.assertNotIn(enc, b401.decode())
                        self.assertEqual(_req(srv, "POST", "/api/message", headers={"Content-Length": str(ui.MAX_BODY_BYTES + 1)})[0], 413)
                        self.assertEqual(_req(srv, "GET", "/api/nope")[0], 404)
                        s405a, h405a, _ = _req(srv, "POST", "/api/state"); s405b, h405b, _ = _req(srv, "GET", "/api/message")
                        self.assertEqual((s405a, h405a.get("allow"), s405b, h405b.get("allow")), (405, "GET", 405, "POST"))
                        nonces = []
                        for _ in range(2):
                            si, hi, bi = _raw_http(srv.host, p, "GET", "/"); html = bi.decode("utf-8")
                            m = re.search(r"script-src 'nonce-([^']+)'", hi.get("content-security-policy", ""))
                            self.assertEqual((si, hi.get("x-frame-options"), hi.get("x-content-type-options"), hi.get("referrer-policy"), hi.get("cache-control")),
                                             (200, "DENY", "nosniff", "no-referrer", "no-store"))
                            self.assertIsNotNone(m); nonce = m.group(1)
                            self.assertIn(f"style-src 'nonce-{nonce}'", hi["content-security-policy"])
                            self.assertIn(f'href="/remote_ui.css" nonce="{nonce}"', html); self.assertIn(f'src="/remote_ui.js" nonce="{nonce}"', html); self.assertNotIn("__CSP_NONCE__", html)
                            self.assertNotIn(tok, html); self.assertNotIn(enc, html); nonces.append(nonce)
                        self.assertNotEqual(nonces[0], nonces[1])
                    extra_logs.extend(logs[1:])
            sess.close(); leaked = "\n".join(extra_logs) + "\n" + err_buf.getvalue()
            self.assertNotIn(tok, leaked); self.assertNotIn(enc, leaked)


class StartupModesAndPortCollisionTests(unittest.TestCase):
    def _run_cli(self, argv: list[str], env: dict[str, str]):
        stop, ready, rc_box, logs = threading.Event(), threading.Event(), [], []
        def _t():
            with mock.patch.dict(os.environ, env, clear=True), mock.patch.object(va, "_log", side_effect=logs.append):
                rc_box.append(va.run_voice_agent_cli(argv, recorder_factory=lambda: (lambda _s: _PCM), transcriber_factory=lambda: (lambda _p: ""), stop_event=stop, on_ready=ready.set))
        t = threading.Thread(target=_t, daemon=True); t.start()
        self.assertTrue(ready.wait(5.0), f"CLI not ready: {logs}"); return t, stop, rc_box, logs

    def test_startup_modes_and_port_collisions_preserve_remote_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, ws = Path(tmp), Path(tmp) / "ws"; ws.mkdir()
            bridge = _make_voice_bridge("w-mode"); self.addCleanup(bridge.close); env = _isolated_env(root)
            t, stop, rc_box, logs = self._run_cli(["--base-url", bridge.url, "--no-preload", "--poll-interval-s", "0.02", "--cwd", str(ws), "--state-file", str(root / "s1.json"), "--ui-port", "0"], env)
            try:
                u = urlsplit(next(ln for ln in logs if "companion UI ready:" in ln).split("companion UI ready:", 1)[1].strip()); tok = unquote(u.fragment.split("=", 1)[1])
                self.assertEqual(_raw_http(u.hostname, u.port, "GET", "/")[0], 200)
                st, _, b = _raw_http(u.hostname, u.port, "GET", "/api/state", {"Authorization": f"Bearer {tok}"}); self.assertEqual((st, json.loads(b)["state"]), (200, "idle"))
            finally: stop.set(); t.join(4.0)
            self.assertEqual(rc_box, [0])
            for extra in (["--no-ui", "--cwd", str(ws), "--state-file", str(root / "s2.json")], ["--backend", "oneshot", "--preset", "agy"]):
                t2, stop2, rc2, logs2 = self._run_cli(["--base-url", bridge.url, "--no-preload", "--poll-interval-s", "0.02", *extra], env)
                stop2.set(); t2.join(4.0); self.assertEqual(rc2, [0]); self.assertFalse(any("companion UI ready:" in ln for ln in logs2), extra)
            state_path = root / "remote.json"
            sock_a = socket.socket(socket.AF_INET, socket.SOCK_STREAM); sock_a.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock_a.bind(("127.0.0.1", 0)); sock_a.listen(5); busy_port = sock_a.getsockname()[1]; self.addCleanup(sock_a.close)
            tr_a = rs.RemoteStateTracker(path=state_path, cwd=str(ws), mode="accept-edits", conversation_id="cid-a"); self.addCleanup(tr_a.close)
            owner_a = rs.read_remote_state(state_path).owner_token
            with mock.patch.object(ui, "DEFAULT_UI_PORT", busy_port):
                tb, stop_b, rc_b, logs_b = self._run_cli(["--base-url", bridge.url, "--no-preload", "--poll-interval-s", "0.02", "--cwd", str(ws), "--state-file", str(state_path)], env)
                self.assertTrue(any("already in use" in ln for ln in logs_b)); self.assertEqual(rs.read_remote_state(state_path).owner_token, owner_a)
                stop_b.set(); tb.join(4.0); self.assertEqual(rc_b, [0])
            self.assertTrue(tr_a.update("thinking", active_tool="grep"))
            self.assertEqual((rs.read_remote_state(state_path).owner_token, rs.read_remote_state(state_path).active_tool), (owner_a, "grep"))
            with mock.patch.dict(os.environ, env, clear=True), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ctx:
                va.run_voice_agent_cli(["--base-url", bridge.url, "--no-preload", "--cwd", str(ws), "--state-file", str(state_path), "--ui-port", str(busy_port)], recorder_factory=lambda: (lambda _s: _PCM), transcriber_factory=lambda: (lambda _p: ""))
            self.assertEqual(ctx.exception.code, 2)
            self.assertEqual((rs.read_remote_state(state_path).owner_token, rs.read_remote_state(state_path).active_tool), (owner_a, "grep"))
            self.assertTrue(tr_a.update("idle", active_tool=""))


class SseStreamingOverflowAndShutdownTests(unittest.TestCase):
    def test_sse_live_ordering_keepalive_reset_overflow_and_monotonic_shutdown(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            plan = {"turns": [{"events": [
                _ev_init("cid-sse-1"), _ev_tool(1, "run_command", "running", tool_args={"command": "pytest"}),
                _ev_tool(1, "run_command", "done", tool_args={"command": "pytest"}),
                _ev_delta(2, "Hello "), _ev_delta(2, "world!"), _ev_res("Hello world!"),
            ]}]}
            with _wired_stack(root, plan, "sse", keepalive_s=0.12) as (_, _, _, _, _, srv, _), _SseStream(srv) as sse:
                self.assertEqual(sse.status, 200); self.assertTrue(_wait_for(lambda: len(sse.snap()) >= 1 and sse.keepalives >= 1, 2.5))
                self.assertEqual((sse.retry_ms, sse.snap()[0][0]), (2000, "state"))
                self.assertEqual(_req(srv, "POST", "/api/message", {"content": "check tests"})[0], 202)
                self.assertTrue(_wait_for(lambda: any(e == "turn_end" for e, _ in sse.snap()), 4.0))
                snap1 = _req(srv, "GET", "/api/state")[2]
                self.assertEqual((snap1["busy"], len(snap1["turns"]), snap1["turns"][0]["reply"]), (False, 1, "Hello world!"))
                st_r, _, res_r = _req(srv, "POST", "/api/reset", {})
                self.assertEqual((st_r, res_r.get("ok"), res_r.get("conversation_id")), (200, True, ""), res_r)
                self.assertTrue(_wait_for(lambda: any(e == "reset" for e, _ in sse.snap()) and sse.snap()[-1][0] == "state" and sse.snap()[-1][1].get("busy") is False, 3.0))
                evs = sse.snap(); revs = [d["rev"] for _, d in evs]; self.assertEqual(revs, sorted(set(revs)))
                self.assertTrue({"state", "turn_start", "tool", "delta", "turn_end", "reset"}.issubset({e for e, _ in evs}))
                self.assertEqual([(d["reply"], d["delta"]) for e, d in evs if e == "delta"], [("Hello", "Hello"), ("Hello world!", " world!")])
                snap2 = _req(srv, "GET", "/api/state")[2]
                self.assertEqual((snap2["turns"], snap2["conversation_id"], snap2["busy"]), ([], "", False))

            deltas = [_ev_delta(1, f"c{i} ") for i in range(280)]
            full_text = "".join(f"c{i} " for i in range(280)).strip()
            with _wired_stack(root, {"turns": [{"events": [_ev_init("cid-ov"), *deltas, _ev_res(full_text)]}]}, "ovf") as (_, _, _, _, h2, sv2, _):
                q, _ = h2.subscribe()
                try:
                    self.assertEqual(_req(sv2, "POST", "/api/message", {"content": "flood"})[0], 202); self.assertTrue(_wait_idle(h2, 1, t=5.0))
                    drained = _drain(q); self.assertTrue(any(it["event"] == "state" and "turns" in it["data"] for it in drained))
                    f1, a1 = _fold_sse(drained), _req(sv2, "GET", "/api/state")[2]
                    self.assertEqual((f1["rev"], f1["busy"], f1["active_turn"], len(f1["turns"]), f1["turns"][0]["reply"]), (a1["rev"], False, None, 1, full_text))
                    for i in range(260):
                        with h2._lock: h2._push_event_locked("delta", {"turn_id": "t-x", "reply": str(i), "delta": str(i)})
                    self.assertEqual(_req(sv2, "POST", "/api/reset", {})[0], 200)
                    f2, a2 = _fold_sse(_drain(q)), _req(sv2, "GET", "/api/state")[2]
                    self.assertEqual((f2["rev"], f2["busy"], f2["turns"], f2["conversation_id"]), (a2["rev"], False, [], ""))
                finally: h2.unsubscribe(q)

            gate, sig = root / "g_sd", root / "s_sd"
            with _wired_stack(root, {"turns": [{"events": [_ev_init("cid-sd"), {"_signal_file": str(sig), "_wait_file": str(gate), "_timeout_s": 10.0}, _ev_res("x")]}]}, "sd") as (s3, tr3, _, ag3, h3, sv3, _):
                raw_sse = socket.socket(socket.AF_INET, socket.SOCK_STREAM); raw_sse.settimeout(3.0); raw_sse.connect((sv3.host, sv3.port))
                raw_sse.sendall(f"GET /api/events HTTP/1.0\r\nHost: {sv3.host}:{sv3.port}\r\nAuthorization: Bearer {sv3.token}\r\n\r\n".encode("ascii"))
                self.assertTrue(raw_sse.recv(16).startswith(b"HTTP/1."))
                try:
                    self.assertEqual(_req(sv3, "POST", "/api/message", {"content": "hang"})[0], 202); self.assertTrue(_wait_for(sig.exists, 4.0))
                    stub_pid, t0 = int(sig.read_text().strip()), time.monotonic()
                    ui.shutdown_companion_ui(sv3, h3, ag3, s3, tr3, timeout_s=2.0)
                    self.assertLess(time.monotonic() - t0, 2.5); self.assertTrue(_wait_dead(stub_pid))
                    self.assertEqual((len(sv3._sse_threads), len(h3._active_workers)), (0, 0))
                    raw_sse.settimeout(1.0)
                    try:
                        while raw_sse.recv(65536): pass
                    except OSError: pass
                finally: raw_sse.close()


class CoexistenceCancelAndToolsTests(unittest.TestCase):
    def test_busy_409_overlay_status_stop_stale_handoff_and_voice_takeover(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gv1, sv1, gt1, st1, gt2, st2, gt3, st3 = [root / n for n in ("gv1", "sv1", "gt1", "st1", "gt2", "st2", "gt3", "st3")]
            plan = {"turns": [
                {"events": [_ev_init("cid-coex"), {"_signal_file": str(sv1), "_wait_file": str(gv1)}, _ev_res("v1 ok")]},
                {"events": [_ev_tool(1, "run_command", "running", tool_args={"command": "cargo test"}), {"_signal_file": str(st1), "_wait_file": str(gt1)}, _ev_res("c")]},
                {"events": [{"_signal_file": str(st2), "_wait_file": str(gt2)}, _ev_res("t2 done")]}, {"events": [_ev_res("tB done")]},
                {"events": [{"_signal_file": str(st3), "_wait_file": str(gt3)}, _ev_res("c")]},
                {"events": [_ev_delta(1, "voice "), _ev_delta(1, "takeover!"), _ev_res("voice takeover!")]},
            ]}
            cap_g, cap_e, ov_g, ov_e, modes = threading.Event(), threading.Event(), threading.Event(), threading.Event(), iter(["cap", "f", "f", "f", "ov", "f"])
            def _rec(_s):
                m = next(modes, "f")
                if m == "cap": cap_e.set(); cap_g.wait(4.0)
                elif m == "ov": ov_e.set(); ov_g.wait(4.0)
                return _PCM
            with _wired_stack(root, plan, "coex", recorder=_rec, transcripts=["", "voice held", "status", "stop", "new chat", "explain diff"]) as (_, _, cli, ag, hub, srv, _):
                try:
                    self.assertTrue(ag.start_turn(event(1, "wake", "w-cap", rc=1))); self.assertTrue(cap_e.wait(3.0))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "b1"})[0], 409)
                    cap_g.set(); self.assertTrue(_wait_idle(hub, 0, ag))

                    self.assertTrue(ag.start_turn(event(2, "wake", "w-vinf", rc=1))); self.assertTrue(_wait_for(sv1.exists, 4.0))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "b2"})[0], 409)
                    gv1.write_text("go"); self.assertTrue(_wait_idle(hub, 1, ag))

                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed-1"})[0], 202)
                    self.assertTrue(_wait_for(lambda: st1.exists() and hub.snapshot()["active_tool"] == "run_command: cargo test", 4.0))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed-dup"})[0], 409)
                    self.assertTrue(ag.start_turn(event(3, "wake", "w-st", rc=1)))
                    self.assertTrue(_wait_for(lambda: any(w == "w-st" for w, _, _ in cli.reply_events) and not ag._overlay_busy, 4.0))
                    self.assertIn("run_command: cargo test", next(t for w, t, _ in cli.reply_events if w == "w-st")); self.assertTrue(hub.snapshot()["busy"])
                    self.assertTrue(ag.start_turn(event(4, "wake", "w-stop", rc=1)))
                    self.assertTrue(_wait_for(lambda: not hub.snapshot()["busy"] and len(hub.snapshot()["turns"]) == 2 and not ag._overlay_busy, 4.0))
                    self.assertEqual((hub.snapshot()["turns"][-1]["status"], hub.snapshot()["conversation_id"]), ("cancelled", "cid-coex"))

                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed-A2"})[0], 202); self.assertTrue(_wait_for(st2.exists, 4.0))
                    self.assertTrue(ag.start_turn(event(5, "wake", "w-stale", rc=1))); self.assertTrue(ov_e.wait(3.0))
                    gt2.write_text("go"); self.assertTrue(_wait_idle(hub, 3))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed-B"})[0], 202); self.assertTrue(_wait_idle(hub, 4))
                    ov_g.set(); self.assertTrue(_wait_for(lambda: "w-stale" in cli.exit_calls and not ag._overlay_busy, 4.0))
                    self.assertEqual((len(hub.snapshot()["turns"]), hub.snapshot()["turns"][-1]["reply"], hub.snapshot()["conversation_id"]), (4, "tB done", "cid-coex"))

                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed-C"})[0], 202); self.assertTrue(_wait_for(st3.exists, 4.0))
                    self.assertTrue(ag.start_turn(event(6, "wake", "w-take", rc=1))); self.assertTrue(_wait_idle(hub, 6, ag, t=5.0))
                    turns = hub.snapshot()["turns"]
                    self.assertEqual((turns[-2]["source"], turns[-2]["status"], turns[-1]["source"], turns[-1]["status"], turns[-1]["reply"]),
                                     ("text", "cancelled", "voice", "done", "voice takeover!"))
                    self.assertIn("voice takeover!", "".join(t for w, t, _ in cli.reply_events if w == "w-take"))
                finally: cap_g.set(); ov_g.set()

    def test_crown_delayed_cancel_targeted_browser_cancel_unclipped_and_tools(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); g1, s1, g2, s2, g3, s3, g4, s4 = [root / n for n in ("g1", "s1", "g2", "s2", "g3", "s3", "g4", "s4")]
            long_reply = "A" * 120
            plan = {"turns": [
                {"events": [_ev_init("cid-ct"), {"_signal_file": str(s1), "_wait_file": str(g1)}, _ev_res("v-aborted")]},
                {"events": [{"_signal_file": str(s2), "_wait_file": str(g2)}, _ev_res("typed-safe")]},
                {"events": [{"_signal_file": str(s3), "_wait_file": str(g3)}, _ev_res("v-inf-cancel")]},
                {"events": [_ev_res("turnA")]}, {"events": [{"_signal_file": str(s4), "_wait_file": str(g4)}, _ev_res("turnB")]},
                {"events": [_ev_res(long_reply)]}, {"events": [_ev_res(long_reply)]},
            ]}
            clk, cap_e, rec_i, cli = [100.0], threading.Event(), [0], StreamVoiceClient()
            def _rec(stop_ev):
                rec_i[0] += 1
                if rec_i[0] == 2: cap_e.set(); stop_ev.wait(4.0); return b""
                return _PCM
            with _wired_stack(root, plan, "ct", recorder=_rec, client=cli, monotonic=lambda: clk[0],
                              stream_replies=False, max_reply_chars=24, transcripts=["v-abort", "v-inf", "long-1", "long-409"]) as (sess, _, _, ag, hub, srv, _):
                self.assertTrue(ag.start_turn(event(1, "wake", "w-v1", rc=1))); self.assertTrue(_wait_for(s1.exists, 4.0))
                ag.on_exit(_exit_event(2, "w-v1", {"rc": 15, "text": "Rewakeup abort"}, received_at=100.5)); self.assertTrue(_wait_idle(hub, None, ag))
                self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed-safe"})[0], 202); self.assertTrue(_wait_for(s2.exists, 4.0))
                pid_t1 = int(s2.read_text().strip()); clk[0] = 101.0
                ag.start_turn(event(3, "wake", "w-btn-late", rc=3))
                ag.sync_snapshot(_native_click(4, [], active=False, click_seq=2, click_ts=101.2))
                ag.sync_snapshot(_native_click(5, [], active=True, wake_id="w-v1", click_seq=3, click_ts=101.5))
                os.kill(pid_t1, 0); g2.write_text("go")
                self.assertTrue(_wait_for(lambda: not hub.snapshot()["busy"] and hub.snapshot()["turns"][-1]["reply"] == "typed-safe", 4.0))
                warm_pid = sess.pid; self.assertEqual(warm_pid, pid_t1)
                self.assertTrue(ag.start_turn(event(6, "wake", "w-cap2", rc=1))); self.assertTrue(cap_e.wait(3.0))
                self.assertTrue(_wait_for(lambda: hub.snapshot()["state"] == "listening", 3.0))
                self.assertTrue(_req(srv, "POST", "/api/cancel", {"target_id": hub.snapshot()["active_target_id"]})[2]["cancelled"])
                self.assertTrue(_wait_idle(hub, None, ag)); self.assertEqual(sess.pid, warm_pid)
                self.assertTrue(ag.start_turn(event(7, "wake", "w-inf2", rc=1))); self.assertTrue(_wait_for(s3.exists, 4.0))
                self.assertTrue(_req(srv, "POST", "/api/cancel", {"target_id": hub.snapshot()["active_target_id"]})[2]["cancelled"])
                self.assertTrue(_wait_idle(hub, None, ag))
                self.assertEqual((hub.snapshot()["turns"][-1]["status"], hub.snapshot()["conversation_id"]), ("cancelled", "cid-ct"))
                turn_a_id = _req(srv, "POST", "/api/message", {"content": "A"})[2]["turn_id"]
                self.assertTrue(_wait_for(lambda: not hub.snapshot()["busy"] and hub.snapshot()["turns"][-1]["reply"] == "turnA", 4.0))
                reused_pid = sess.pid
                self.assertEqual(_req(srv, "POST", "/api/message", {"content": "B"})[0], 202); self.assertTrue(_wait_for(s4.exists, 4.0))
                self.assertFalse(_req(srv, "POST", "/api/cancel", {"target_id": turn_a_id})[2]["cancelled"])
                self.assertFalse(sess.cancel(cancel_event=threading.Event())); g4.write_text("go")
                self.assertTrue(_wait_for(lambda: not hub.snapshot()["busy"] and hub.snapshot()["turns"][-1]["reply"] == "turnB", 4.0))
                self.assertEqual(sess.pid, reused_pid)
                self.assertTrue(ag.start_turn(event(8, "wake", "w-long1", rc=1)))
                self.assertTrue(_wait_for(lambda: not ag.busy and not hub.snapshot()["busy"] and hub.snapshot()["turns"][-1]["prompt"] == "long-1", 4.0))
                self.assertEqual(hub.snapshot()["turns"][-1]["reply"], long_reply); self.assertLessEqual(len(next(t for w, t, _ in cli.reply_events if w == "w-long1")), 24)
                orig_post = cli.post_native_reply; cli.post_native_reply = mock.Mock(side_effect=rayneo_dictate.BridgeHTTPError(409, {"error": "conflict"}))
                try:
                    self.assertTrue(ag.start_turn(event(9, "wake", "w-long2", rc=1)))
                    self.assertTrue(_wait_for(lambda: not ag.busy and not hub.snapshot()["busy"] and hub.snapshot()["turns"][-1]["prompt"] == "long-409", 4.0))
                    self.assertEqual((hub.snapshot()["turns"][-1]["status"], hub.snapshot()["turns"][-1]["reply"]), ("done", long_reply))
                finally: cli.post_native_reply = orig_post
            gov, sov, gcan, scan = root / "gov", root / "sov", root / "gcan", root / "scan"
            tplan = {"turns": [
                {"events": [_ev_init("cid-tools"), _ev_tool(1, "grep", "running", tool_args={"pattern": "foo"}),
                            _ev_tool(2, "run_command", "running", tool_args={"command": "cargo test"}),
                            _ev_tool(1, "grep", "error", tool_args={"pattern": "foo"}), {"_signal_file": str(sov), "_wait_file": str(gov)},
                            _ev_tool(2, "run_command", "done", tool_args={"command": "cargo test"}),
                            {"event": "step_update", "step_update": {"step_index": 3, "step_type": "subagent", "status": "error", "subagent_info": {"subagents": []}}},
                            _ev_res("tools ok")]},
                {"events": [_ev_tool(1, "read_file", "running", tool_args={"path": "a.py"}), _ev_tool(2, "run_command", "running", tool_args={"command": "sleep 9"}),
                            {"_signal_file": str(scan), "_wait_file": str(gcan)}, _ev_res("never")]},
            ]}
            with _wired_stack(root, tplan, "tools") as (_, _, _, _, h_t, sv_t, _):
                q, _ = h_t.subscribe()
                try:
                    self.assertEqual(_req(sv_t, "POST", "/api/message", {"content": "overlap"})[0], 202); self.assertTrue(_wait_for(sov.exists, 4.0))
                    self.assertEqual((h_t.snapshot()["state"], h_t.snapshot()["active_tool"]), ("tool", "run_command: cargo test"))
                    gov.write_text("go"); self.assertTrue(_wait_idle(h_t, 1))
                    self.assertEqual([(t["step_index"], t["state"]) for t in h_t.snapshot()["turns"][0]["tools"]], [(1, "error"), (2, "done"), (3, "error")])
                    _drain(q); self.assertEqual(_req(sv_t, "POST", "/api/message", {"content": "cancel2"})[0], 202)
                    self.assertTrue(_wait_for(lambda: scan.exists() and len((h_t.snapshot()["active_turn"] or {}).get("tools", [])) == 2, 4.0))
                    self.assertEqual(_req(sv_t, "POST", "/api/cancel", {})[0], 200); self.assertTrue(_wait_idle(h_t, 2))
                    evs = _drain(q); end_i = [i for i, e in enumerate(evs) if e["event"] == "turn_end"]
                    can_i = {e["data"]["tool"]["step_index"]: i for i, e in enumerate(evs) if e["event"] == "tool" and e["data"]["tool"]["state"] == "cancelled"}
                    self.assertEqual((len(end_i), set(can_i)), (1, {1, 2})); self.assertTrue(all(i < end_i[0] for i in can_i.values()))
                finally: h_t.unsubscribe(q)


class FormattingModeResetHydrationAndStagingTests(unittest.TestCase):
    def test_per_turn_voice_formatting_mode_switch_and_reset(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); g_b, s_b = root / "g_mb", root / "s_mb"
            plan = {"turns": [{"events": [_ev_init("cid-fmt"), _ev_res("r1")]}, {"events": [_ev_res("r2")]}, {"events": [_ev_res("r3")]},
                              {"events": [_ev_res("r4")]}, {"events": [{"_signal_file": str(s_b), "_wait_file": str(g_b)}, _ev_res("r5")]},
                              {"events": [_ev_res("r6")]}]}
            with _wired_stack(root, plan, "fmt", system_prompt=var.DEFAULT_HUD_SYSTEM_PROMPT,
                              transcripts=["voice one", "voice after typed", "/plan foo", "new chat", "end conversation"]) as (sess, _, cli, ag, hub, srv, lp):
                q, _ = hub.subscribe()
                try:
                    self.assertTrue(ag.start_turn(event(1, "wake", "w1", rc=1))); self.assertTrue(_wait_idle(hub, 1, ag))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "typed raw"})[0], 202); self.assertTrue(_wait_idle(hub, 2))
                    for idx, wid in ((3, "w2"), (4, "w3")):
                        self.assertTrue(ag.start_turn(event(idx, "wake", wid, rc=1))); self.assertTrue(_wait_idle(hub, idx, ag))
                    self.assertEqual([e["content"] for e in _read_jsonl(lp) if e["kind"] == "turn"],
                                     [f"{var.VOICE_TURN_HINT}\n\nvoice one", "typed raw", f"{var.VOICE_TURN_HINT}\n\nvoice after typed", "/plan foo"])
                    self.assertEqual([t["prompt"] for t in hub.snapshot()["turns"]], ["voice one", "typed raw", "voice after typed", "/plan foo"])

                    self.assertEqual(_req(srv, "POST", "/api/mode", {"mode": "bogus"})[0], 400)
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "hold"})[0], 202); self.assertTrue(_wait_for(s_b.exists, 4.0))
                    self.assertEqual((_req(srv, "POST", "/api/mode", {"mode": "plan"})[0], _req(srv, "POST", "/api/reset", {})[0]), (409, 409))
                    g_b.write_text("go"); self.assertTrue(_wait_idle(hub, 5)); old_pid = sess.pid; _drain(q)
                    st_m, _, res_m = _req(srv, "POST", "/api/mode", {"mode": "plan"})
                    self.assertEqual((st_m, res_m["mode"], res_m["conversation_id"]), (200, "plan", "cid-fmt")); self.assertTrue(_wait_dead(old_pid))
                    mev = q.get(timeout=1.0); self.assertEqual((mev["event"], mev["data"]["busy"], mev["data"]["mode"]), ("state", False, "plan"))
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "after mode"})[0], 202); self.assertTrue(_wait_idle(hub, 6))
                    spawns = [e for e in _read_jsonl(lp) if e["kind"] == "spawn"]
                    self.assertNotEqual(spawns[-1]["pid"], old_pid)
                    self.assertTrue({"--mode", "plan", "--resume", "cid-fmt"}.issubset(set(spawns[-1]["argv"])))

                    self.assertTrue(ag.start_turn(event(5, "wake", "w4", rc=1))); self.assertTrue(_wait_idle(hub, 0, ag))
                    self.assertEqual(hub.snapshot()["conversation_id"], "")
                    self.assertEqual(_req(srv, "POST", "/api/message", {"content": "seed-end"})[0], 202); self.assertTrue(_wait_idle(hub, 1))
                    self.assertTrue(ag.start_turn(event(6, "wake", "w5", rc=1))); self.assertTrue(_wait_idle(hub, 0, ag))
                    self.assertEqual(hub.snapshot()["conversation_id"], ""); self.assertIn("w5", cli.exit_calls)
                finally: hub.unsubscribe(q)

            for name, sys_p, res_id, txs, exp in (
                ("res", var.DEFAULT_HUD_SYSTEM_PROMPT, "cid-r", ["hello resumed"], [f"{var.VOICE_TURN_HINT}\n\nhello resumed"]),
                ("empty", "", None, ["no hint"], ["no hint"]),
                ("custom", "SYS_CUSTOM", None, ["first", "second"], ["SYS_CUSTOM\n\nfirst", "second"]),
            ):
                p2 = {"turns": [{"events": [_ev_init(f"cid-{name}"), _ev_res("ok")]}, {"events": [_ev_res("ok2")]}]}
                with _wired_stack(root, p2, name, system_prompt=sys_p, resume_id=res_id, transcripts=txs) as (_, _, _, ag2, h2, _, lp2):
                    for i in range(len(txs)):
                        self.assertTrue(ag2.start_turn(event(i + 1, "wake", f"w-{name}-{i}", rc=1))); self.assertTrue(_wait_idle(h2, i + 1, ag2))
                    self.assertEqual([e["content"] for e in _read_jsonl(lp2) if e["kind"] == "turn"], exp)

    def test_transcript_hydration_staging_install_and_html_static_safety(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, brain = Path(tmp), Path(tmp) / "brain"; brain.mkdir(); cid = "cid-hyd-1"
            _write_transcript(brain, cid, [
                {"type": "USER_INPUT", "content": f"{var.VOICE_TURN_HINT}\n\nspoken q", "created_at": 100.0},
                {"type": "PLANNER_RESPONSE", "content": "spoken a", "created_at": 101.0},
                {"type": "USER_INPUT", "content": "repeat me", "created_at": 110.0},
                {"type": "PLANNER_RESPONSE", "content": "older reply", "created_at": 111.0}, '{"type": "USER_INPUT", "content": "trunc',
            ])
            with _wired_stack(root, {"turns": [{"events": [_ev_res("x")]}]}, "hyd_r", resume_id=cid, hydrate_mode="resume", brain_root=brain) as (_, _, _, _, h_r, _, _):
                self.assertEqual([(t["source"], t["prompt"], t["reply"]) for t in h_r.snapshot()["turns"]],
                                 [("voice", "spoken q", "spoken a"), ("text", "repeat me", "older reply")])
                self.assertEqual(hub_mod.hydrate_transcript("missing-cid", brain_root=brain), [])
            cid_i, cid_ro = "cid-cont-init", "cid-cont-ro"
            _write_transcript(brain, cid_i, [{"type": "USER_INPUT", "content": "repeat me", "created_at": 100.0},
                                             {"type": "PLANNER_RESPONSE", "content": "old ans", "created_at": 101.0}, {"type": "USER_INPUT", "content": "repeat me"}])
            _write_transcript(brain, cid_ro, [{"type": "USER_INPUT", "content": "repeat me", "created_at": 100.0}, {"type": "PLANNER_RESPONSE", "content": "old ans", "created_at": 101.0},
                                              {"type": "USER_INPUT", "content": "repeat me", "created_at": 200.5}, {"type": "PLANNER_RESPONSE", "content": "live ans", "created_at": 201.0}])
            with _wired_stack(root, {"turns": [{"events": [_ev_init(cid_i), _ev_res("new ans")]}]}, "hyd_ci",
                              continue_last=True, hydrate_mode="continue", brain_root=brain, now_fn=lambda: 200.0) as (_, _, _, _, h_ci, sv_ci, _):
                self.assertEqual(_req(sv_ci, "POST", "/api/message", {"content": "repeat me"})[0], 202); self.assertTrue(_wait_idle(h_ci, 2))
                self.assertEqual([(t["prompt"], t["reply"]) for t in h_ci.snapshot()["turns"]], [("repeat me", "old ans"), ("repeat me", "new ans")])
            with _wired_stack(root, {"turns": [{"events": [_ev_res("live ans", conversation_id=cid_ro)]}]}, "hyd_ro",
                              continue_last=True, hydrate_mode="continue", brain_root=brain, transcripts=["repeat me"], now_fn=lambda: 200.0) as (_, _, _, ag_ro, h_ro, _, _):
                self.assertTrue(ag_ro.start_turn(event(1, "wake", "w-ro", rc=1))); self.assertTrue(_wait_idle(h_ro, 2, ag_ro))
                self.assertEqual([(t["prompt"], t["reply"]) for t in h_ro.snapshot()["turns"]], [("repeat me", "old ans"), ("repeat me", "live ans")])
            h_f = hub_mod.RemoteChatHub(mock.Mock(snapshot=lambda: None, conversation_id=""), cwd=str(root), hydrate_mode="continue", brain_root=brain)
            ent, rel, orig_h = threading.Event(), threading.Event(), hub_mod.hydrate_transcript
            with mock.patch.object(hub_mod, "hydrate_transcript", side_effect=lambda c, **kw: (ent.set(), rel.wait(4.0), orig_h(c, **kw))[2]):
                with h_f._lock: h_f._conversation_id = cid
                th = threading.Thread(target=h_f._hydrate_continue, args=(cid,), kwargs={"from_result": False}, daemon=True); th.start()
                self.assertTrue(ent.wait(2.0)); h_f.reset(); rel.set(); th.join(2.0)
            self.assertEqual(h_f.snapshot()["turns"], [])
            for bad in ("../escape", "a/b", ".", "..", "bad cid"): self.assertEqual(hub_mod.hydrate_transcript(bad, brain_root=brain), [], bad)
            out_dir = root / "outside"; out_dir.mkdir()
            (out_dir / "transcript.jsonl").write_text(json.dumps({"type": "USER_INPUT", "content": "leak"}) + "\n", encoding="utf-8")
            sp = brain / "cid-sym" / ".system_generated"; sp.mkdir(parents=True); (sp / "logs").symlink_to(out_dir)
            self.assertEqual(hub_mod.hydrate_transcript("cid-sym", brain_root=brain), [])
            ui_assets = ("remote_ui.html", "remote_ui.css", "remote_ui.js")
            for fn in ui_assets:
                txt = (GLUE_DIR / fn).read_text(encoding="utf-8"); self.assertLessEqual(len(txt.splitlines()), 600, fn)
                for bad_tok in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "http://", "https://"): self.assertNotIn(bad_tok, txt, (fn, bad_tok))
            html = (GLUE_DIR / "remote_ui.html").read_text(encoding="utf-8")
            self.assertIn('href="/remote_ui.css" nonce="__CSP_NONCE__"', html); self.assertIn('src="/remote_ui.js" nonce="__CSP_NONCE__"', html)
            unit = (LINUX_DIR / "systemd" / "openrayneo-voice-agent.service").read_text(encoding="utf-8")
            m = re.search(r"linux/contrib/desktop-glue/\{([^}]+)\}\.py", unit); self.assertIsNotNone(m)
            py_mods = [f"{n.strip()}.py" for n in m.group(1).split(",") if n.strip()]
            self.assertEqual(len(py_mods), 13); self.assertIn("linux/contrib/desktop-glue/remote_ui.{html,css,js}", unit)
            stage, ws = root / "staged_glue", root / "ws"; stage.mkdir(); ws.mkdir()
            for fn in (*py_mods, *ui_assets): shutil.copy2(GLUE_DIR / fn, stage / fn)
            bridge = _make_voice_bridge("w-stage"); self.addCleanup(bridge.close)
            env = _isolated_env(root); env.pop("PYTHONPATH", None); tok = "stage+tok%23ok"
            proc = subprocess.Popen(
                [sys.executable, str(stage / "rayneo_voice_agent.py"), "--base-url", bridge.url, "--no-preload", "--endpoint-mode", "timer",
                 "--ui-port", "0", "--ui-token", tok, "--cwd", str(ws), "--state-file", str(root / "stage_remote.json"), "--poll-interval-s", "0.05"],
                cwd=str(root), env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            lines, ready_url = [], []
            dt = threading.Thread(target=lambda: [lines.append(ln.rstrip()) or ("companion UI ready:" in ln and ready_url.append(ln.split("companion UI ready:", 1)[1].strip())) for ln in proc.stderr], daemon=True); dt.start()
            try:
                self.assertTrue(_wait_for(lambda: bool(ready_url) or proc.poll() is not None, 8.0), "\n".join(lines)); self.assertIsNone(proc.poll(), "\n".join(lines))
                u = urlsplit(ready_url[0]); dec = unquote(u.fragment.split("=", 1)[1]); self.assertEqual(dec, tok)
                si, hi, bi = _raw_http(u.hostname, u.port, "GET", "/"); sc, _, _ = _raw_http(u.hostname, u.port, "GET", "/remote_ui.css"); sj, _, _ = _raw_http(u.hostname, u.port, "GET", "/remote_ui.js")
                ss, _, bs = _raw_http(u.hostname, u.port, "GET", "/api/state", {"Authorization": f"Bearer {dec}"})
                self.assertEqual((si, sc, sj, hi.get("x-frame-options"), ss, json.loads(bs)["state"]), (200, 200, 200, "DENY", 200, "idle")); self.assertNotIn("__CSP_NONCE__", bi.decode("utf-8"))
            finally:
                proc.send_signal(signal.SIGTERM)
                try: rc = proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired: proc.kill(); rc = proc.wait(timeout=2.0)
                dt.join(timeout=2.0); proc.stdout.close(); proc.stderr.close()
            self.assertEqual(rc, 0, "\n".join(lines))

    def test_audit_r1_and_arbiter_hardening_regressions(self):
        self.assertEqual(ui.validate_loopback_host("localhost"), "127.0.0.1")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); tf = root / "tok.txt"; tf.write_text("file-tok-99\n", encoding="utf-8"); tf.chmod(0o600)
            p = va.build_parser(env={}); a = p.parse_args(["--ui-token-file", str(tf)]); ui.validate_ui_args(p, a, "agy-stream"); self.assertEqual(a.ui_token, "file-tok-99")
            plan = {"turns": [
                {"events": [_ev_init("cid-u"), {"event": "step_update", "step_update": {"step_type": "tool_call", "tool_call_id": "g1", "tool_name": "grep", "status": "running"}}, {"event": "step_update", "step_update": {"step_type": "tool_call", "tool_name": "grep", "status": "running"}}, {"event": "step_update", "step_update": {"step_type": "tool_call", "tool_name": "read", "status": "running"}}, {"event": "step_update", "step_update": {"step_type": "tool_call", "tool_name": "grep", "status": "error"}}, {"event": "step_update", "step_update": {"step_type": "tool_call", "tool_name": "read", "status": "done"}}, _ev_res("ok")]},
                {"events": [_ev_delta(1, "part"), _ev_res("part full")]},
            ]}
            with _wired_stack(root, plan, "r1", transcripts=["voice stop race"]) as (_, _, cli, ag, hub, srv, _):
                auth = {"Authorization": f"Bearer {srv.token}"}; q, _ = hub.subscribe()
                self.assertEqual((hub.active_reservation_ref()[0], hub.snapshot()["busy"]), (None, False))
                self.assertEqual(_raw_http("127.0.0.1", srv.port, "GET", f"/api/state?token={srv.token}", auth)[0], 401)
                self.assertEqual(_raw_http("127.0.0.1", srv.port, "GET", "/api/state?x=1", auth)[0], 400)
                self.assertEqual(_raw_http("127.0.0.1", srv.port, "POST", "/api/message", {**auth, "Content-Type": "application/json"}, b'{"content":"\\ud800"}')[0], 400)
                st_m, _, dm = _req(srv, "POST", "/api/message", {"content": "ok"}); self.assertEqual(st_m, 202); self.assertTrue(dm["turn_id"].startswith(hub.snapshot()["server_id"] + "-t-"))
                self.assertTrue(_wait_idle(hub, 1)); self.assertEqual([(t["tool_name"], t["state"]) for t in hub.snapshot()["turns"][-1]["tools"]], [("grep", "error"), ("read", "done")])
                evs = _drain(q); te_i = next(i for i, e in enumerate(evs) if e["event"] == "turn_end")
                self.assertEqual(set(evs[te_i]["data"].keys()), {"rev", "turn"}); self.assertEqual((evs[te_i + 1]["event"], evs[te_i + 1]["data"]["busy"]), ("state", False))
                with hub._lock: ctok = hub._acquire_control_locked()
                self.assertEqual(hub.active_reservation_ref(), (None, -1)); self.assertIsNone(hub.claim_overlay_handoff(ctok, 0)); hub.release_reservation(ctok)
                orig_sf = va.AppendStreamSender.send_final
                def _race_sf(s_self, raw): hub.cancel(target_id=hub.snapshot()["active_target_id"]); return orig_sf(s_self, raw)
                with mock.patch.object(va.AppendStreamSender, "send_final", _race_sf):
                    self.assertTrue(ag.start_turn(event(1, "wake", "w-s5", rc=1))); self.assertTrue(_wait_idle(hub, 2, ag))
                self.assertEqual(hub.snapshot()["turns"][-1]["status"], "cancelled"); self.assertTrue(any(c[0] == "post_native_reply" and "Cancelled." in str(c[2]) and c[4] for c in cli.calls))
                hub.unsubscribe(q)
            fifo_dir = root / "brain" / "cid-fifo" / ".system_generated" / "logs"; fifo_dir.mkdir(parents=True); os.mkfifo(fifo_dir / "transcript.jsonl")
            t0 = time.monotonic(); self.assertEqual(hub_mod.hydrate_transcript("cid-fifo", brain_root=root / "brain"), []); self.assertLess(time.monotonic() - t0, 1.0)
            sp = root / "r.json"; tr1 = rs.RemoteStateTracker(path=sp, cwd=str(root)); tr2 = rs.RemoteStateTracker(path=sp, cwd=str(root), claim_if_live=False)
            self.assertTrue(tr2.displaced); self.assertEqual(rs.read_remote_state(sp).owner_token, tr1.owner_token); tr2.close(); self.assertIsNotNone(rs.read_remote_state(sp))
            with rs._file_lock(sp): t1 = time.monotonic(); self.assertFalse(tr1.close(timeout_s=0.05)); self.assertLess(time.monotonic() - t1, 0.5)
            self.assertTrue(tr1.close()); self.assertFalse(sp.exists())
if __name__ == "__main__": unittest.main()
