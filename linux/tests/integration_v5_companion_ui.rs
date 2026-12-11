// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end Linux v5 companion chat UI integration test wiring the real Rust bridge,
//! `rayneo_voice_agent.py` (companion HTTP/SSE server + fake `agy` subprocess stub),
//! loopback HTTP/SSE client, `openrayneo-remote.json`, and `rayneo_hud.py --watch-agents`.

use openrayneo_linux::{
    audio::FakeAudioEngine, http::server::{bind_and_serve, ServerHandle},
    protocol::{
        captions::{CAPTIONS_BLANK, CAPTIONS_TYPE_LAYOUT, CAPTIONS_TYPE_LAYOUT_RESULT, CAPTIONS_TYPE_START, CAPTIONS_TYPE_START_RESULT, CAPTIONS_TYPE_TEXT},
        codec::StreamParser, messages::{NATIVE_TYPE_WAKE, PROMPT_TYPE_START},
        native::{NATIVE_TYPE_REPLY, NATIVE_TYPE_REPLY_DONE},
        PROTO_CAPTIONS, PROTO_LAUNCHER, PROTO_NATIVE_ASSISTANT, PROTO_NOTIFICATION, PROTO_PROMPT,
    },
    session::SessionCoordinator, transport::FakeTransport, types::{now_unix_ms, RemoteMessage},
};
use serde_json::{json, Value};
use std::{
    io::Read, net::{IpAddr, Ipv4Addr, SocketAddr}, os::unix::{fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf}, process::{Child, Command, ExitStatus, Stdio},
    sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex}, thread::JoinHandle as StdJoinHandle,
    time::{Duration, Instant},
};
use tokio::{io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader}, net::TcpStream, task::JoinHandle};

const STRIP_ENV: &[&str] = &[
    "OPENRAYNEO_REMOTE_STATE", "OPENRAYNEO_HOOKS_STATE", "OPENRAYNEO_FALLBACK_URL", "OPENRAYNEO_FALLBACK_TOKEN",
    "OPENRAYNEO_AGY_CWD", "OPENRAYNEO_AGY_MODE", "OPENRAYNEO_AGY_MODEL", "OPENRAYNEO_AGY_CMD",
    "OPENRAYNEO_SUPERVISOR_CMD", "OPENRAYNEO_VOICE_AGENT", "OPENRAYNEO_URL", "OPENRAYNEO_NOTIFY_MODE",
    "OPENRAYNEO_NOTIFY_DURATION_MS", "OPENRAYNEO_UI_TOKEN",
];

const VOICE_TURN_HINT: &str = concat!(
    "[Voice turn: reply concisely in 1-3 short plain-text sentences for smart glasses HUD ",
    "(no markdown tables, headings, or code fences) for this reply only; ",
    "full markdown is welcome on later typed turns.]"
);

const AGY_STUB_PY: &str = r#"import json, os, queue, sys, threading, time
from pathlib import Path
q = queue.Queue()
def _rd():
    while True:
        if not (ln := sys.stdin.buffer.readline()): os._exit(0)
        q.put(ln.decode("utf-8", "replace"))
threading.Thread(target=_rd, daemon=True).start()
plan, logp = json.loads(Path(os.environ["V5_PLAN"]).read_text("utf-8")), Path(os.environ["V5_LOG"])
def rec(o):
    with logp.open("a", encoding="utf-8") as f: f.write(json.dumps(o) + "\n")
rec({"k": "spawn", "pid": os.getpid(), "argv": sys.argv[1:], "cwd": os.getcwd()})
while True:
    if not (raw := q.get()).strip(): continue
    idx = sum(1 for l in logp.read_text("utf-8").splitlines() if l.strip() and json.loads(l).get("k") == "turn")
    rec({"k": "turn", "pid": os.getpid(), "turn": idx, "content": json.loads(raw).get("message", {}).get("content", "")})
    for ev in plan["turns"][min(idx, len(plan["turns"]) - 1)].get("events", []):
        if gate := ev.get("_wait"):
            if sig := ev.get("_sig"):
                t = Path(sig + ".tmp"); t.write_text(str(os.getpid()), "utf-8"); os.replace(t, sig)
            while not Path(gate).exists(): time.sleep(0.01)
        else:
            sys.stdout.write(json.dumps(ev) + "\n"); sys.stdout.flush()
"#;

const VOICE_DRIVER_PY: &str = r#"import json, os, shlex, sys, threading, time
from pathlib import Path
cfg = json.loads(Path(os.environ["V5_CFG"]).read_text("utf-8"))
sys.path.insert(0, cfg["glue"])
import rayneo_voice_agent as va
it, stop_ev = iter(cfg["transcripts"]), threading.Event()
def _aw(p, s): t = Path(p + ".tmp"); t.write_text(s, "utf-8"); os.replace(t, p)
def _ws():
    sp = Path(cfg["stop_file"])
    while not stop_ev.is_set():
        if sp.exists(): stop_ev.set(); break
        time.sleep(0.02)
threading.Thread(target=_ws, daemon=True).start()
sc = f"{shlex.quote(sys.executable)} {shlex.quote(cfg['stub'])}"
sys.exit(va.run_voice_agent_cli([x.replace("{stub_cmd}", sc) for x in cfg["argv"]],
    recorder_factory=lambda: (lambda _s: b"\x00\x00" * 320),
    transcriber_factory=lambda: (lambda _p: next(it, "")),
    stop_event=stop_ev, on_ready=lambda: _aw(cfg["ready_file"], str(os.getpid()))))
"#;

struct V5Harness {
    transport: Arc<FakeTransport>, coordinator: Arc<SessionCoordinator>,
    handle: ServerHandle, inbound_task: JoinHandle<()>, token: String,
}
impl V5Harness {
    async fn start(token: &str) -> Self {
        let transport = Arc::new(FakeTransport::new());
        transport.set_connected(true);
        let coordinator = Arc::new(SessionCoordinator::new(transport.clone(), Arc::new(FakeAudioEngine::new()), Duration::from_millis(800)));
        let inbound_task = coordinator.spawn_inbound_loop();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let handle = bind_and_serve(addr, coordinator.clone(), token.to_string()).await.expect("bind");
        Self { transport, coordinator, handle, inbound_task, token: token.to_string() }
    }
    fn base_url(&self) -> String { format!("http://{}", self.handle.addr) }
    fn decode_sent_frames(&self) -> Vec<RemoteMessage> {
        let mut p = StreamParser::new();
        self.transport.sent_frames().iter().flat_map(|f| p.feed(f)).collect()
    }
    fn emit_wake(&self) {
        self.transport.emit_inbound(inbound_msg(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_WAKE, Some(json!({"rc": 1}))));
    }
    async fn shutdown(self) {
        self.coordinator.shutdown().await;
        let _ = self.handle.shutdown.send(());
        let _ = self.handle.task.await;
        self.inbound_task.abort();
    }
}

fn inbound_msg(protocol_id: u8, message_type: u64, json: Option<Value>) -> RemoteMessage {
    RemoteMessage {
        is_ack: false, protocol_id, sequence: 1, flags: 0, received_at_ms: now_unix_ms(), received_order: 0,
        raw_payload: Vec::new(), version: Some(1), message_type: Some(message_type), json, audio_data: None,
    }
}
fn glue_dir() -> PathBuf { PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("contrib/desktop-glue") }
fn resolve_uv() -> PathBuf {
    let ok = |p: &Path| std::fs::metadata(p).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0));
    if let Some(f) = std::env::var_os("PATH").and_then(|p| std::env::split_paths(&p).map(|d| d.join("uv")).find(|p| ok(p))) { return f; }
    let home = std::env::var_os("HOME").map(PathBuf::from);
    [Some(PathBuf::from("/home/linuxbrew/.linuxbrew/bin/uv")), home.as_ref().map(|h| h.join(".local/bin/uv")),
     home.as_ref().map(|h| h.join(".cargo/bin/uv")), Some(PathBuf::from("/usr/local/bin/uv")), Some(PathBuf::from("/usr/bin/uv"))]
        .into_iter().flatten().find(|p| ok(p)).expect("uv binary not found")
}

struct TempEnv { root: PathBuf, home: PathBuf, cfg: PathBuf, rt: PathBuf, ws: PathBuf, launch: PathBuf }
impl TempEnv {
    fn new(ws_name: &str) -> Self {
        let root = std::env::temp_dir().join(format!("openrayneo-v5-{}", uuid::Uuid::new_v4()));
        let (home, cfg, rt, ws, launch) = (root.join("home"), root.join("cfg"), root.join("rt"), root.join(ws_name), root.join("launch"));
        for d in [&home, &cfg, &rt, &ws, &launch] { std::fs::create_dir_all(d).expect("mkdir"); }
        Self { root, home, cfg, rt, ws, launch }
    }
    fn uv_python(&self, base_url: &str, token: &str, run_id: &str) -> Command {
        let mut cmd = Command::new(resolve_uv());
        cmd.args(["run", "--no-project", "python"]);
        for k in STRIP_ENV { cmd.env_remove(k); }
        cmd.env("HOME", &self.home).env("XDG_CONFIG_HOME", &self.cfg).env("XDG_RUNTIME_DIR", &self.rt)
            .env("OPENRAYNEO_PRIMARY_URL", base_url).env("OPENRAYNEO_TOKEN", token).env("OPENRAYNEO_TEST_RUN_ID", run_id);
        cmd
    }
    fn empty_sup() -> String {
        format!("'{}' run --no-project python -c \"print('No supervised agent sessions.')\"",
                resolve_uv().to_string_lossy().replace('\'', "'\"'\"'"))
    }
}
impl Drop for TempEnv { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.root); } }

struct ChildGuard { child: Option<Child>, stderr_buf: Arc<Mutex<String>>, stderr_reader: Option<StdJoinHandle<()>> }
impl ChildGuard {
    fn spawn(mut cmd: Command) -> Self {
        cmd.process_group(0).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::piped());
        let mut child = cmd.spawn().expect("spawn");
        let (stderr_buf, mut err_pipe) = (Arc::new(Mutex::new(String::new())), child.stderr.take().expect("stderr"));
        let buf_clone = stderr_buf.clone();
        let stderr_reader = std::thread::spawn(move || {
            let mut chunk = [0u8; 4096];
            while let Ok(n) = err_pipe.read(&mut chunk) {
                if n == 0 { break; }
                buf_clone.lock().expect("stderr lock").push_str(&String::from_utf8_lossy(&chunk[..n]));
            }
        });
        Self { child: Some(child), stderr_buf, stderr_reader: Some(stderr_reader) }
    }
    fn stderr_text(&self) -> String { self.stderr_buf.lock().expect("stderr lock").clone() }
    async fn wait_exit(&mut self, timeout: Duration) -> (ExitStatus, String) {
        let dl = tokio::time::Instant::now() + timeout;
        let status = loop {
            if let Some(st) = self.child.as_mut().expect("child").try_wait().expect("poll") { self.child.take(); break st; }
            assert!(tokio::time::Instant::now() < dl, "child timeout {timeout:?}\nstderr:\n{}", self.stderr_text());
            tokio::time::sleep(Duration::from_millis(15)).await;
        };
        if let Some(h) = self.stderr_reader.take() { let _ = h.join(); }
        (status, self.stderr_text())
    }
    fn sigkill_group(&mut self) {
        if let Some(mut c) = self.child.take() {
            if let Ok(pid) = libc::pid_t::try_from(c.id()) { if pid > 0 { unsafe { libc::kill(-pid, libc::SIGKILL); } } }
            let _ = c.kill(); let _ = c.wait();
        }
        if let Some(h) = self.stderr_reader.take() { let _ = h.join(); }
    }
}
impl Drop for ChildGuard { fn drop(&mut self) { self.sigkill_group(); } }

fn proc_live_identity(pid: u32) -> Option<(String, u64)> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?.trim().to_string();
    let raw = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let f: Vec<&str> = raw[raw.rfind(')')? + 1..].split_whitespace().collect();
    (!matches!(*f.first()?, "Z" | "X" | "x")).then_some((boot, f.get(19)?.parse().ok()?))
}
fn scan_proc_run_id(run_id: &str) -> Vec<u32> {
    let needle = format!("OPENRAYNEO_TEST_RUN_ID={run_id}");
    let Ok(rd) = std::fs::read_dir("/proc") else { return Vec::new(); };
    rd.flatten().filter_map(|e| e.file_name().to_string_lossy().parse::<u32>().ok()).filter(|&pid| {
        proc_live_identity(pid).is_some()
            && std::fs::read(format!("/proc/{pid}/environ")).is_ok_and(|b| b.split(|&x| x == 0).any(|e| e == needle.as_bytes()))
    }).collect()
}
async fn wait_until<T, F: FnMut() -> Option<T>>(timeout: Duration, mut pred: F) -> Option<T> {
    let dl = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(v) = pred() { return Some(v); }
        if tokio::time::Instant::now() >= dl { return None; }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}
fn read_json(p: &Path) -> Value { serde_json::from_str(&std::fs::read_to_string(p).expect("read json")).expect("json") }
fn read_jsonl(p: &Path) -> Vec<Value> {
    std::fs::read_to_string(p).unwrap_or_default().lines().filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("jsonl")).collect()
}
fn assert_5x20(grid: &str, expect_replace_prefix: bool) {
    if expect_replace_prefix { assert!(grid.starts_with(CAPTIONS_BLANK), "missing replace prefix:\n{grid}"); }
    let body = grid.strip_prefix(CAPTIONS_BLANK).unwrap_or(grid);
    let lines: Vec<&str> = body.split('\n').collect();
    assert_eq!(lines.len(), 5, "expected 5 rows:\n{body}");
    for (i, ln) in lines.iter().enumerate() { assert_eq!(ln.chars().count(), 20, "row {i} != 20 ({ln:?}):\n{body}"); }
}
fn reply_chunks(frames: &[RemoteMessage], sid: &str) -> Vec<(String, bool)> {
    frames.iter().filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY))
        .filter_map(|m| m.json.as_ref()).filter(|j| j["sid"].as_str() == Some(sid))
        .map(|j| (j["answer"]["text"].as_str().unwrap_or("").into(), j["answer"]["isFinal"].as_bool().unwrap_or(false))).collect()
}
fn reply_done_count(frames: &[RemoteMessage]) -> usize {
    frames.iter().filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY_DONE)).count()
}
async fn wait_reply_done(h: &V5Harness, count: usize) -> String {
    wait_until(Duration::from_secs(8), || (reply_done_count(&h.decode_sent_frames()) == count).then_some(()))
        .await.unwrap_or_else(|| panic!("timeout waiting for reply_done #{count}"));
    h.coordinator.native_snapshot()["lastReplySID"].as_str().expect("lastReplySID").into()
}
fn ev_init(cid: &str) -> Value { json!({"event": "init", "init": {"conversation_id": cid}}) }
fn ev_delta(i: u64, t: &str) -> Value { json!({"event": "step_update", "step_update": {"step_index": i, "step_type": "agent_response", "text_delta": t}}) }
fn ev_res(r: &str) -> Value { json!({"event": "result", "result": {"status": "SUCCESS", "response": r}}) }
fn ev_tool(i: u64, name: &str, st: &str, cmd: Option<&str>) -> Value {
    let mut info = json!({"name": name});
    if let Some(c) = cmd { info["parameters"] = json!({"CommandLine": c}); }
    json!({"event": "step_update", "step_update": {"step_index": i, "step_type": "tool_call", "tool_info": info, "status": st}})
}
fn ev_sub(i: u64, name: &str, st: &str) -> Value {
    json!({"event": "step_update", "step_update": {"step_index": i, "step_type": "subagent", "subagent_info": {"subagents": [{"name": name, "status": st}]}, "status": st}})
}

fn spawn_hud_prompt_responder(transport: Arc<FakeTransport>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen = 0usize;
        for _ in 0..1600 {
            let frames = transport.sent_frames();
            if frames.len() > seen {
                let mut p = StreamParser::new();
                for msg in frames[seen..].iter().flat_map(|f| p.feed(f)) {
                    let Some(b) = msg.json.as_ref() else { continue; };
                    let reply = match (msg.protocol_id, msg.message_type) {
                        (PROTO_CAPTIONS, Some(CAPTIONS_TYPE_START)) => Some((PROTO_CAPTIONS, CAPTIONS_TYPE_START_RESULT, json!({"sid": b["sid"], "code": 1}))),
                        (PROTO_CAPTIONS, Some(CAPTIONS_TYPE_LAYOUT)) => Some((PROTO_CAPTIONS, CAPTIONS_TYPE_LAYOUT_RESULT, json!({"sid": b["sid"], "code": 1, "effective_config": b["config"]}))),
                        (PROTO_PROMPT, Some(PROMPT_TYPE_START)) => Some((PROTO_PROMPT, 2, json!({"sid": b["sid"], "code": 1}))),
                        (PROTO_LAUNCHER, Some(1)) => Some((PROTO_LAUNCHER, 1, json!({"generalStatus": {"battery": 84}}))),
                        _ => None,
                    };
                    if let Some((pr, ty, j)) = reply { transport.emit_inbound(inbound_msg(pr, ty, Some(j))); }
                }
                seen = frames.len();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
}

async fn http_req(port: u16, method: &str, path: &str, host: &str, bearer: Option<&str>, body: Option<&str>) -> (u16, Vec<(String, String)>, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.expect("connect ui");
    let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n");
    if let Some(tok) = bearer { raw.push_str(&format!("Authorization: Bearer {tok}\r\n")); }
    if let Some(b) = body { raw.push_str(&format!("Content-Type: application/json\r\nContent-Length: {}\r\n", b.len())); }
    raw.push_str("\r\n");
    if let Some(b) = body { raw.push_str(b); }
    stream.write_all(raw.as_bytes()).await.expect("write req");
    stream.flush().await.expect("flush req");
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut buf)).await.expect("http timeout").expect("read resp");
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, resp_body) = text.split_once("\r\n\r\n").or_else(|| text.split_once("\n\n")).expect("http split");
    let mut lines = head.lines();
    let status = lines.next().expect("status line").split_whitespace().nth(1).expect("status code").parse::<u16>().expect("u16");
    let headers = lines.filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))).collect();
    (status, headers, resp_body.to_string())
}

struct SseClient { events: Arc<Mutex<Vec<(String, Value)>>>, closed: Arc<AtomicBool>, task: JoinHandle<()> }
impl SseClient {
    async fn connect(port: u16, token: &str) -> Self {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.expect("connect sse");
        let req = format!("GET /api/events HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {token}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).await.expect("write sse");
        stream.flush().await.expect("flush sse");
        let (mut reader, mut status, mut saw_sse) = (BufReader::new(stream), String::new(), false);
        tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut status)).await.expect("sse status timeout").expect("sse status");
        assert!(status.contains(" 200 "), "expected 200 SSE, got {status:?}");
        loop {
            let mut hline = String::new();
            reader.read_line(&mut hline).await.expect("sse hdr");
            let trimmed = hline.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() { break; }
            if let Some((k, v)) = trimmed.split_once(':') {
                if k.trim().eq_ignore_ascii_case("content-type") && v.to_ascii_lowercase().contains("text/event-stream") { saw_sse = true; }
            }
        }
        assert!(saw_sse, "missing text/event-stream Content-Type");
        let (events, closed) = (Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicBool::new(false)));
        let (ev_clone, cl_clone) = (events.clone(), closed.clone());
        let task = tokio::spawn(async move {
            let (mut cur_ev, mut cur_data, mut line) = (String::new(), Vec::<String>::new(), String::new());
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        let t = line.trim_end_matches(['\r', '\n']);
                        if t.is_empty() {
                            if !cur_data.is_empty() {
                                if let Ok(v) = serde_json::from_str::<Value>(&cur_data.join("\n")) {
                                    let name = if cur_ev.is_empty() { "message".to_string() } else { cur_ev.clone() };
                                    ev_clone.lock().expect("sse lock").push((name, v));
                                }
                            }
                            cur_ev.clear(); cur_data.clear();
                        } else if let Some(rest) = t.strip_prefix("event:") { cur_ev = rest.trim().to_string(); }
                        else if let Some(rest) = t.strip_prefix("data:") { cur_data.push(rest.trim_start().to_string()); }
                    }
                }
            }
            cl_clone.store(true, Ordering::SeqCst);
        });
        Self { events, closed, task }
    }
    fn snapshot(&self) -> Vec<(String, Value)> { self.events.lock().expect("sse lock").clone() }
    fn is_closed(&self) -> bool { self.closed.load(Ordering::SeqCst) }
    async fn wait_closed(&self, timeout: Duration) {
        assert!(wait_until(timeout, || self.is_closed().then_some(())).await.is_some(), "SSE client did not close on daemon shutdown");
    }
}
impl Drop for SseClient { fn drop(&mut self) { self.task.abort(); } }

fn parse_companion_url(stderr: &str) -> Option<(u16, String)> {
    for line in stderr.lines() {
        let Some((_, tail)) = line.split_once("companion UI ready: ") else { continue; };
        let url = tail.trim();
        assert!(!url.contains('?'), "companion URL must use fragment-only token, not query string: {url}");
        let (port_s, tok) = url.strip_prefix("http://127.0.0.1:").expect("loopback IPv4 URL").split_once("/#token=").expect("fragment /#token=");
        let port: u16 = port_s.parse().expect("valid port");
        assert!(port > 0 && !tok.is_empty(), "invalid port/token in {url}");
        return Some((port, tok.to_string()));
    }
    None
}

#[tokio::test]
async fn v5_companion_ui_coexistence_hud_and_lifecycle() {
    let (h, env, run_id) = (V5Harness::start("v5-bridge-tok").await, TempEnv::new("CompProj"), format!("v5-{}", uuid::Uuid::new_v4()));
    let responder = spawn_hud_prompt_responder(h.transport.clone());
    let (stub_py, drv_py, plan_p, stub_log) = (env.root.join("agy_stub.py"), env.root.join("driver.py"), env.root.join("plan.json"), env.root.join("stub.jsonl"));
    let (cfg_p, ready_file, stop_file) = (env.root.join("cfg.json"), env.root.join("ready.pid"), env.root.join("stop.flag"));
    let (gate2, sig2) = (env.root.join("t2.gate"), env.root.join("t2.sig"));
    let plan = json!({"turns": [
        {"events": [ev_init("cid-v5-1"), ev_tool(1, "run_command", "running", Some("git status")), ev_tool(1, "run_command", "done", None),
                    ev_delta(2, "Voice "), ev_delta(2, "reply ok."), ev_res("Voice reply ok.")]},
        {"events": [ev_tool(1, "run_command", "running", Some("cargo check")), ev_sub(2, "verifier", "RUNNING"),
                    {"_wait": gate2.to_string_lossy(), "_sig": sig2.to_string_lossy()}]},
        {"events": [ev_init("cid-v5-1"), ev_delta(0, "Plan reply."), ev_res("Plan reply.")]}
    ]});
    std::fs::write(&stub_py, AGY_STUB_PY).expect("stub");
    std::fs::write(&drv_py, VOICE_DRIVER_PY).expect("driver");
    std::fs::write(&plan_p, serde_json::to_string(&plan).unwrap()).expect("plan");
    let argv = vec!["--backend", "agy-stream", "--cwd", env.ws.to_str().unwrap(), "--agy-cmd", "{stub_cmd}",
                    "--poll-interval-s", "0.05", "--ui-port", "0", "--no-preload"];
    let cfg = json!({
        "glue": glue_dir().to_string_lossy(), "stub": stub_py.to_string_lossy(), "argv": argv,
        "transcripts": ["first voice task", "status", "stop"],
        "ready_file": ready_file.to_string_lossy(), "stop_file": stop_file.to_string_lossy(),
    });
    std::fs::write(&cfg_p, serde_json::to_string(&cfg).unwrap()).expect("cfg");
    let mut cmd = env.uv_python(&h.base_url(), &h.token, &run_id);
    cmd.arg(&drv_py).current_dir(&env.launch).env("V5_CFG", &cfg_p).env("V5_PLAN", &plan_p).env("V5_LOG", &stub_log);
    let mut daemon = ChildGuard::spawn(cmd);
    let daemon_pid = wait_until(Duration::from_secs(10), || std::fs::read_to_string(&ready_file).ok()?.trim().parse::<u32>().ok())
        .await.unwrap_or_else(|| panic!("voice daemon not ready\nstderr:\n{}", daemon.stderr_text()));
    let state_path = env.rt.join("openrayneo-remote.json");

    // 1. Startup, fragment URL & auth / authority / CSP nonce / initial SSE state.
    let (ui_port, ui_tok) = wait_until(Duration::from_secs(8), || parse_companion_url(&daemon.stderr_text()))
        .await.unwrap_or_else(|| panic!("missing companion UI ready URL\nstderr:\n{}", daemon.stderr_text()));
    let host_ok = format!("127.0.0.1:{ui_port}");
    assert_eq!(http_req(ui_port, "GET", "/api/state", &host_ok, None, None).await.0, 401);
    assert_eq!(http_req(ui_port, "GET", &format!("/api/state?token={ui_tok}"), &host_ok, None, None).await.0, 401);
    assert_eq!(http_req(ui_port, "GET", "/api/state", "evil.example:8766", Some(&ui_tok), None).await.0, 403);
    let (st_idx, hdrs_idx, html) = http_req(ui_port, "GET", "/", &host_ok, Some(&ui_tok), None).await;
    assert_eq!(st_idx, 200);
    let csp = hdrs_idx.iter().find(|(k, _)| k == "content-security-policy").map(|(_, v)| v.as_str()).expect("CSP header");
    let nonce = csp.split("script-src 'nonce-").nth(1).and_then(|s| s.split('\'').next()).expect("CSP nonce");
    assert!(!nonce.is_empty() && csp.contains(&format!("style-src 'nonce-{nonce}'")) && html.contains(&format!("nonce=\"{nonce}\"")) && !html.contains("__CSP_NONCE__"));
    let (st_init, _, body_init) = http_req(ui_port, "GET", "/api/state", &host_ok, Some(&ui_tok), None).await;
    assert_eq!(st_init, 200);
    let init_snap: Value = serde_json::from_str(&body_init).expect("init state json");
    assert_eq!((&init_snap["state"], &init_snap["busy"], &init_snap["turns"], &init_snap["active_turn"]), (&json!("idle"), &json!(false), &json!([]), &json!(null)));
    let sse = SseClient::connect(ui_port, &ui_tok).await;
    wait_until(Duration::from_secs(5), || {
        sse.snapshot().into_iter().find(|(ev, d)| ev == "state" && d["state"] == "idle" && d["busy"] == false && d["turns"] == json!([]))
    }).await.expect("initial SSE state event");

    // 2. Voice turn coexistence (glasses 0x0d + companion SSE/state + per-turn VOICE_TURN_HINT).
    let sse_v0 = sse.snapshot().len();
    h.emit_wake();
    let sid1 = wait_reply_done(&h, 1).await;
    let chunks1 = reply_chunks(&h.decode_sent_frames(), &sid1);
    let full1: String = chunks1.iter().map(|(t, _)| t.as_str()).collect();
    assert!(chunks1.first().is_some_and(|(t, f)| t == "Thinking...\n" && !f) && chunks1.last().is_some_and(|(_, f)| *f));
    assert_eq!(full1, "Thinking...\n[run_command: git status]\nVoice reply ok.");
    let voice_tid = wait_until(Duration::from_secs(6), || {
        let evs = sse.snapshot();
        let slice = evs.get(sse_v0..)?;
        let tid = slice.iter().find_map(|(e, d)| (e == "turn_start" && d["turn"]["source"] == "voice").then(|| d["turn"]["id"].as_str()).flatten())?.to_string();
        let has_tool = slice.iter().any(|(e, d)| e == "tool" && d["turn_id"] == tid && d["tool"]["label"] == "run_command: git status");
        let has_delta = slice.iter().any(|(e, d)| e == "delta" && d["turn_id"] == tid && d["reply"].as_str().is_some_and(|r| r.contains("Voice")));
        let has_end = slice.iter().any(|(e, d)| e == "turn_end" && d["turn"]["id"] == tid && d["turn"]["status"] == "done");
        let idle_ev = slice.iter().any(|(e, d)| e == "state" && d["busy"] == false && d["state"] == "idle" && d["conversation_id"] == "cid-v5-1");
        (has_tool && has_delta && has_end && idle_ev).then_some(tid)
    }).await.expect("voice SSE turn_start/tool/delta/turn_end/idle");
    let (st_v, _, body_v) = http_req(ui_port, "GET", "/api/state", &host_ok, Some(&ui_tok), None).await;
    assert_eq!(st_v, 200);
    let snap_v: Value = serde_json::from_str(&body_v).expect("state after voice");
    assert_eq!((&snap_v["busy"], &snap_v["conversation_id"]), (&json!(false), &json!("cid-v5-1")));
    let vt = &snap_v["turns"][0];
    assert_eq!((&vt["id"], &vt["source"], &vt["prompt"], &vt["reply"], &vt["status"]),
               (&json!(voice_tid), &json!("voice"), &json!("first voice task"), &json!("Voice reply ok."), &json!("done")));
    let t0 = read_jsonl(&stub_log).into_iter().find(|e| e["k"] == "turn" && e["turn"] == 0).expect("stub turn 0");
    assert_eq!(t0["content"], json!(format!("{VOICE_TURN_HINT}\n\nfirst voice task")));
    let pid1 = t0["pid"].as_u64().expect("pid1") as u32;

    // 3. Typed turn coexistence, quiet lenses & live 20x5 HUD correlation.
    let mut hud_cmd = env.uv_python(&h.base_url(), &h.token, &run_id);
    hud_cmd.arg(glue_dir().join("rayneo_hud.py")).args(["--watch-agents", "--interval", "0.15", "--supervisor-cmd", &TempEnv::empty_sup()]);
    let mut hud = ChildGuard::spawn(hud_cmd);
    let cap_frames = || -> Vec<String> {
        h.decode_sent_frames().into_iter().filter(|m| m.protocol_id == PROTO_CAPTIONS && m.message_type == Some(CAPTIONS_TYPE_TEXT))
            .filter_map(|m| m.json?.get("content")?.get("source_transcript")?.as_str().map(str::to_string)).collect()
    };
    let pre_hud_idx = wait_until(Duration::from_secs(8), || {
        let fs = cap_frames();
        fs.last().filter(|t| t.contains("CompProj") && t.contains("voice")).map(|t| { assert_5x20(t, false); fs.len() })
    }).await.expect("initial idle 20x5 HUD frame");

    let (pre_typed_idx, sse_t0) = (h.decode_sent_frames().len(), sse.snapshot().len());
    let (st_msg, _, body_msg) = http_req(ui_port, "POST", "/api/message", &host_ok, Some(&ui_tok), Some(r#"{"content":"run typed diagnostics"}"#)).await;
    assert_eq!(st_msg, 202, "POST /api/message failed: {body_msg}");
    let typed_tid = serde_json::from_str::<Value>(&body_msg).unwrap()["turn_id"].as_str().expect("turn_id").to_string();

    let hud_tool_frame = wait_until(Duration::from_secs(8), || {
        if !sig2.exists() { return None; }
        let evs = sse.snapshot();
        let slice = evs.get(sse_t0..)?;
        let has_start = slice.iter().any(|(e, d)| e == "turn_start" && d["turn"]["id"] == typed_tid && d["turn"]["source"] == "text");
        let has_tool = slice.iter().any(|(e, d)| e == "tool" && d["turn_id"] == typed_tid && d["tool"]["label"] == "run_command: cargo check");
        let has_sub = slice.iter().any(|(e, d)| e == "tool" && d["turn_id"] == typed_tid && d["tool"]["label"] == "subagent: verifier");
        let rj: Value = serde_json::from_str(&std::fs::read_to_string(&state_path).ok()?).ok()?;
        let rj_ok = rj["state"] == "tool" && rj["active_tool"] == "run_command: cargo check" && rj["subagents"] == json!(["verifier"]);
        let hud_txt = cap_frames().get(pre_hud_idx..)?.iter().rfind(|t| t.contains("CompProj") && t.contains("[run+1]") && t.contains("cargo chec"))?.clone();
        (has_start && has_tool && has_sub && rj_ok).then_some(hud_txt)
    }).await.expect("correlated held typed turn: SSE + remote.json + 20x5 HUD");
    assert_5x20(&hud_tool_frame, true);
    let t1 = read_jsonl(&stub_log).into_iter().find(|e| e["k"] == "turn" && e["turn"] == 1).expect("stub turn 1");
    assert_eq!((&t1["content"], t1["pid"].as_u64().unwrap() as u32), (&json!("run typed diagnostics"), pid1));

    let frames_now = h.decode_sent_frames();
    let pre_overlay_idx = frames_now.len();
    let forbidden: Vec<u8> = frames_now[pre_typed_idx..pre_overlay_idx].iter()
        .map(|m| m.protocol_id).filter(|&p| matches!(p, PROTO_NATIVE_ASSISTANT | PROTO_NOTIFICATION | PROTO_PROMPT)).collect();
    assert!(forbidden.is_empty(), "glasses lenses not quiet during typed turn; saw protocols {forbidden:?}");

    // 4. Concurrent busy 409, non-disruptive overlay "status", and clean cancel via overlay "stop".
    assert_eq!(http_req(ui_port, "POST", "/api/message", &host_ok, Some(&ui_tok), Some(r#"{"content":"competing"}"#)).await.0, 409);
    assert_eq!(http_req(ui_port, "POST", "/api/mode", &host_ok, Some(&ui_tok), Some(r#"{"mode":"plan"}"#)).await.0, 409);
    assert_eq!(http_req(ui_port, "POST", "/api/reset", &host_ok, Some(&ui_tok), Some("{}")).await.0, 409);

    h.emit_wake(); // overlay "status"
    let sid_st = wait_reply_done(&h, 2).await;
    let st_reply: String = reply_chunks(&h.decode_sent_frames(), &sid_st).into_iter().map(|(t, _)| t).collect();
    assert!(st_reply.contains("Status: tool") && st_reply.contains("cargo check") && st_reply.contains("cid-v5-1"), "status reply: {st_reply}");
    assert!(proc_live_identity(pid1).is_some() && read_json(&state_path)["state"] == "tool", "overlay status disrupted held turn");
    wait_until(Duration::from_secs(5), || daemon.stderr_text().contains("meta status:").then_some(())).await.expect("meta status log");
    assert!(hud.wait_exit(Duration::from_secs(5)).await.0.success(), "HUD did not exit cleanly on native wake preemption");
    tokio::time::sleep(Duration::from_millis(60)).await;

    h.emit_wake(); // overlay "stop"
    let sid_stop = wait_reply_done(&h, 3).await;
    assert_eq!(reply_chunks(&h.decode_sent_frames(), &sid_stop).into_iter().map(|(t, _)| t).collect::<String>(), "Cancelled.");
    assert!(wait_until(Duration::from_secs(5), || proc_live_identity(pid1).is_none().then_some(())).await.is_some(), "pid1 still alive after stop");
    wait_until(Duration::from_secs(5), || {
        let evs = sse.snapshot();
        let slice = evs.get(sse_t0..)?;
        let ended = slice.iter().any(|(e, d)| e == "turn_end" && d["turn"]["id"] == typed_tid && d["turn"]["status"] == "cancelled");
        let rj: Value = serde_json::from_str(&std::fs::read_to_string(&state_path).ok()?).ok()?;
        let idle_rj = rj["state"] == "idle" && rj["conversation_id"] == "cid-v5-1";
        let idle_sse = slice.iter().rev().find(|(e, _)| e == "state").is_some_and(|(_, d)| d["busy"] == false && d["state"] == "idle");
        (ended && idle_rj && idle_sse).then_some(())
    }).await.expect("cancelled turn_end + idle remote.json + idle SSE");

    // 5. Mode switch, replacement PID with --mode plan --resume <cid>, reset, and clean shutdown with SSE open.
    let (st_mode, _, body_mode) = http_req(ui_port, "POST", "/api/mode", &host_ok, Some(&ui_tok), Some(r#"{"mode":"plan"}"#)).await;
    assert_eq!(st_mode, 200, "POST /api/mode: {body_mode}");
    assert_eq!((&read_json(&state_path)["mode"], &read_json(&state_path)["conversation_id"]), (&json!("plan"), &json!("cid-v5-1")));

    let sse_p0 = sse.snapshot().len();
    let (st_fup, _, body_fup) = http_req(ui_port, "POST", "/api/message", &host_ok, Some(&ui_tok), Some(r#"{"content":"plan follow up"}"#)).await;
    assert_eq!(st_fup, 202, "follow-up /api/message: {body_fup}");
    let fup_tid = serde_json::from_str::<Value>(&body_fup).unwrap()["turn_id"].as_str().expect("fup turn_id").to_string();
    wait_until(Duration::from_secs(6), || {
        let evs = sse.snapshot();
        let slice = evs.get(sse_p0..)?;
        let done = slice.iter().any(|(e, d)| e == "turn_end" && d["turn"]["id"] == fup_tid && d["turn"]["status"] == "done" && d["turn"]["reply"] == "Plan reply.");
        let idle = slice.iter().rev().find(|(e, _)| e == "state").is_some_and(|(_, d)| d["busy"] == false);
        (done && idle).then_some(())
    }).await.expect("plan follow-up turn_end");
    let evs_all = read_jsonl(&stub_log);
    let spawns: Vec<&Value> = evs_all.iter().filter(|e| e["k"] == "spawn").collect();
    assert_eq!(spawns.len(), 2, "expected replacement agy spawn: {spawns:?}");
    let pid2 = spawns[1]["pid"].as_u64().expect("pid2") as u32;
    assert_ne!(pid2, pid1);
    let argv2: Vec<&str> = spawns[1]["argv"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(argv2.windows(2).any(|w| w == ["--mode", "plan"]) && argv2.windows(2).any(|w| w == ["--resume", "cid-v5-1"]), "argv2: {argv2:?}");
    assert_eq!(evs_all.iter().find(|e| e["k"] == "turn" && e["turn"] == 2).expect("turn 2")["content"], json!("plan follow up"));

    let sse_r0 = sse.snapshot().len();
    let (st_rst, _, body_rst) = http_req(ui_port, "POST", "/api/reset", &host_ok, Some(&ui_tok), Some("{}")).await;
    assert_eq!(st_rst, 200, "POST /api/reset: {body_rst}");
    wait_until(Duration::from_secs(5), || {
        sse.snapshot().get(sse_r0..)?.iter().any(|(e, d)| e == "reset" && d["conversation_id"] == "").then_some(())
    }).await.expect("SSE reset event");
    let (st_after_r, _, body_after_r) = http_req(ui_port, "GET", "/api/state", &host_ok, Some(&ui_tok), None).await;
    assert_eq!(st_after_r, 200);
    let snap_r: Value = serde_json::from_str(&body_after_r).expect("state after reset");
    assert_eq!((&snap_r["conversation_id"], &snap_r["turns"], &snap_r["active_turn"], &snap_r["busy"]),
               (&json!(""), &json!([]), &json!(null), &json!(false)));
    assert_eq!(read_json(&state_path)["conversation_id"], json!(""));
    assert!(wait_until(Duration::from_secs(4), || proc_live_identity(pid2).is_none().then_some(())).await.is_some());

    // Clean daemon stop while SSE client is STILL connected!
    assert!(!sse.is_closed() && state_path.exists() && scan_proc_run_id(&run_id).contains(&daemon_pid));
    let t_stop = Instant::now();
    std::fs::write(&stop_file, "1").expect("stop_file");
    let (exit_st, stderr_all) = daemon.wait_exit(Duration::from_secs(5)).await;
    assert!(exit_st.success(), "daemon clean stop failed ({exit_st}):\n{stderr_all}");
    assert!(t_stop.elapsed() < Duration::from_secs(4), "clean stop too slow: {:?}", t_stop.elapsed());
    sse.wait_closed(Duration::from_secs(3)).await;
    assert!(!state_path.exists(), "remote.json not removed on clean shutdown");
    assert!(wait_until(Duration::from_secs(2), || scan_proc_run_id(&run_id).is_empty().then_some(())).await.is_some(),
            "orphan processes left after clean shutdown: {:?}", scan_proc_run_id(&run_id));
    responder.abort();
    h.shutdown().await;
}
