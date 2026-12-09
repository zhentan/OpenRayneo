// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end Linux v3 remote-control loopback tests wiring the real Rust bridge
//! with production `run_voice_agent_cli`, `rayneo_notify.py`, and `rayneo_hud.py`.

use openrayneo_linux::{
    audio::FakeAudioEngine, http::server::{bind_and_serve, ServerHandle},
    protocol::{
        captions::{CAPTIONS_BLANK, CAPTIONS_TYPE_LAYOUT, CAPTIONS_TYPE_LAYOUT_RESULT, CAPTIONS_TYPE_START, CAPTIONS_TYPE_START_RESULT, CAPTIONS_TYPE_TEXT},
        codec::StreamParser,
        messages::{LAUNCHER_TYPE_ANALYTICS, NATIVE_TYPE_NEXT_ROUND, NATIVE_TYPE_WAKE, PROMPT_TYPE_START, PROMPT_TYPE_TEXT},
        native::{NATIVE_TYPE_HOST_EXIT, NATIVE_TYPE_REPLY, NATIVE_TYPE_REPLY_DONE},
        PROTO_CAPTIONS, PROTO_LAUNCHER, PROTO_NATIVE_ASSISTANT, PROTO_NOTIFICATION, PROTO_PROMPT,
    },
    session::{SessionCoordinator, SessionState}, transport::FakeTransport, types::{now_unix_ms, RemoteMessage},
};
use serde_json::{json, Value};
use std::{
    io::Write, net::{IpAddr, Ipv4Addr, SocketAddr}, os::unix::{fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf}, process::{Child, Command, Output, Stdio}, sync::Arc, time::{Duration, Instant},
};

const STRIP_ENV: &[&str] = &[
    "OPENRAYNEO_REMOTE_STATE", "OPENRAYNEO_HOOKS_STATE", "OPENRAYNEO_FALLBACK_URL", "OPENRAYNEO_FALLBACK_TOKEN",
    "OPENRAYNEO_AGY_CWD", "OPENRAYNEO_AGY_MODE", "OPENRAYNEO_AGY_MODEL", "OPENRAYNEO_AGY_CMD",
    "OPENRAYNEO_SUPERVISOR_CMD", "OPENRAYNEO_VOICE_AGENT", "OPENRAYNEO_URL", "OPENRAYNEO_NOTIFY_MODE", "OPENRAYNEO_NOTIFY_DURATION_MS", "OPENRAYNEO_UI_TOKEN",
];

const AGY_STUB_PY: &str = r#"import json, os, queue, subprocess, sys, threading, time
from pathlib import Path
q, no_eof = queue.Queue(), os.environ.get("V3_NO_EOF_EXIT") == "1"
def _rd():
    while True:
        if not (ln := sys.stdin.buffer.readline()):
            if no_eof: return
            os._exit(0)
        q.put(ln.decode("utf-8", "replace"))
threading.Thread(target=_rd, daemon=True).start()
plan, logp = json.loads(Path(os.environ["V3_PLAN"]).read_text("utf-8")), Path(os.environ["V3_LOG"])
def rec(o):
    with logp.open("a", encoding="utf-8") as f: f.write(json.dumps(o) + "\n")
rec({"k": "spawn", "pid": os.getpid(), "argv": sys.argv[1:], "cwd": os.getcwd(), "va": os.environ.get("OPENRAYNEO_VOICE_AGENT", "")})
while True:
    if not (raw := q.get()).strip(): continue
    idx = sum(1 for l in logp.read_text("utf-8").splitlines() if l.strip() and json.loads(l).get("k") == "turn")
    rec({"k": "turn", "pid": os.getpid(), "turn": idx, "content": json.loads(raw).get("message", {}).get("content", "")})
    for ev in plan["turns"][min(idx, len(plan["turns"]) - 1)].get("events", []):
        if ev.get("_spawn_worker"):
            wp = subprocess.Popen([sys.executable, "-c", "import os, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); os.write(1, b'1\\n'); os.close(1); time.sleep(60)"],
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            wp.stdout.readline(); wp.stdout.close()
        elif gate := ev.get("_wait"):
            if sig := ev.get("_sig"): t = Path(sig + ".tmp"); t.write_text(str(os.getpid()), "utf-8"); os.replace(t, sig)
            while not Path(gate).exists(): time.sleep(0.01)
        else: sys.stdout.write(json.dumps(ev) + "\n"); sys.stdout.flush()
"#;

const VOICE_DRIVER_PY: &str = r#"import json, os, shlex, subprocess, sys, threading, time
from pathlib import Path
cfg = json.loads(Path(os.environ["V3_CFG"]).read_text("utf-8"))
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
if cfg.get("reg_file"):
    rp, oa = subprocess.Popen, va.AgySession
    def _tp(*a, **kw):
        p = rp(*a, **kw)
        if m := cfg.get("spawned_marker"): _aw(m, str(p.pid))
        if cfg.get("pause_before_reg"): time.sleep(30.0)
        with open(cfg["reg_file"], "a", encoding="utf-8") as fh: fh.write(f"{os.getpgid(p.pid)}\n"); fh.flush()
        return p
    va.AgySession = lambda *a, **kw: oa(*a, popen=_tp, **kw)
cfac = None
if hp := cfg.get("http_log"):
    hl = threading.Lock()
    class Spy(va.VoiceBridgeClient):
        def _request(self, m, p, b=None):
            with hl, open(hp, "a", encoding="utf-8") as fh: fh.write(json.dumps({"m": m, "p": p, "b": b}) + "\n")
            return super()._request(m, p, b)
    cfac = lambda u, t: Spy(u, t)
sc = f"{shlex.quote(sys.executable)} {shlex.quote(cfg['stub'])}"
sys.exit(va.run_voice_agent_cli([x.replace("{stub_cmd}", sc) for x in cfg["argv"]],
    recorder_factory=lambda: (lambda _s: b"\x00\x00" * 320), transcriber_factory=lambda: (lambda _p: next(it, "")),
    client_factory=cfac, stop_event=stop_ev, on_ready=lambda: _aw(cfg["ready_file"], str(os.getpid()))))
"#;

struct V3Harness {
    transport: Arc<FakeTransport>, coordinator: Arc<SessionCoordinator>,
    handle: ServerHandle, inbound_task: tokio::task::JoinHandle<()>, token: String,
}
impl V3Harness {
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
    fn emit(&self, proto: u8, ty: u64, body: Value) { self.transport.emit_inbound(inbound_msg(proto, ty, Some(body))); }
    fn emit_wake(&self) { self.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_WAKE, json!({"rc": 1})); }
    fn emit_next_round(&self, sid: &str) { self.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_NEXT_ROUND, json!({"sid": sid})); }
    fn emit_crown_key(&self) {
        self.emit(PROTO_LAUNCHER, LAUNCHER_TYPE_ANALYTICS, json!({"cmd": "analytics_log", "payload": {"data": {"extras": {"event_name": "KEY_PRESS"}}}}));
    }
    async fn shutdown(self) {
        self.coordinator.shutdown().await;
        let _ = self.handle.shutdown.send(());
        let _ = self.handle.task.await;
        self.inbound_task.abort();
    }
}
fn inbound_msg(protocol_id: u8, message_type: u64, json: Option<Value>) -> RemoteMessage {
    RemoteMessage { is_ack: false, protocol_id, sequence: 1, flags: 0, received_at_ms: now_unix_ms(),
        received_order: 0, raw_payload: Vec::new(), version: Some(1), message_type: Some(message_type), json, audio_data: None }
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
        let root = std::env::temp_dir().join(format!("openrayneo-v3-{}", uuid::Uuid::new_v4()));
        let (home, cfg, rt, ws, launch) = (root.join("home"), root.join("cfg"), root.join("rt"), root.join(ws_name), root.join("launch"));
        for d in [&home, &cfg, &rt, &ws, &launch] { std::fs::create_dir_all(d).expect("mkdir"); }
        Self { root, home, cfg, rt, ws, launch }
    }
    fn uv_python(&self, base_url: &str, token: &str, with_xdg_rt: bool) -> Command {
        let mut cmd = Command::new(resolve_uv());
        cmd.args(["run", "--no-project", "python"]);
        for k in STRIP_ENV { cmd.env_remove(k); }
        cmd.env("HOME", &self.home).env("XDG_CONFIG_HOME", &self.cfg).env("OPENRAYNEO_PRIMARY_URL", base_url).env("OPENRAYNEO_TOKEN", token);
        if with_xdg_rt { cmd.env("XDG_RUNTIME_DIR", &self.rt); } else { cmd.env_remove("XDG_RUNTIME_DIR"); }
        cmd
    }
    fn empty_sup() -> String {
        format!("'{}' run --no-project python -c \"print('No supervised agent sessions.')\"", resolve_uv().to_string_lossy().replace('\'', "'\"'\"'"))
    }
}
impl Drop for TempEnv { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.root); } }

struct ChildGuard { child: Option<Child>, reg_file: Option<PathBuf> }
impl ChildGuard {
    fn spawn(mut cmd: Command, reg_file: Option<PathBuf>) -> Self { cmd.process_group(0); Self { child: Some(cmd.spawn().expect("spawn")), reg_file } }
    async fn wait_output(&mut self, timeout: Duration) -> Output {
        let dl = tokio::time::Instant::now() + timeout;
        while self.child.as_mut().expect("child").try_wait().expect("poll").is_none() {
            assert!(tokio::time::Instant::now() < dl, "child timeout {timeout:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.child.take().expect("child").wait_with_output().expect("wait_with_output")
    }
    fn sigkill_group(&mut self) {
        if let Some(mut c) = self.child.take() {
            if let Ok(pid) = libc::pid_t::try_from(c.id()) { if pid > 0 { unsafe { libc::kill(-pid, libc::SIGKILL); } } }
            let _ = c.kill(); let _ = c.wait();
        }
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let had = self.child.is_some();
        self.sigkill_group();
        if had {
            for pg in self.reg_file.as_ref().and_then(|p| std::fs::read_to_string(p).ok()).into_iter()
                .flat_map(|t| t.lines().filter_map(|l| l.trim().parse::<libc::pid_t>().ok()).collect::<Vec<_>>()).filter(|&p| p > 0)
            { unsafe { libc::kill(-pg, libc::SIGKILL); } }
        }
    }
}

fn proc_stat_raw(pid: u32) -> Option<(String, String, u64)> {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?.trim().to_string();
    let raw = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let f: Vec<&str> = raw[raw.rfind(')')? + 1..].split_whitespace().collect();
    Some((boot, f.first()?.to_string(), f.get(19)?.parse().ok()?))
}
fn proc_live_identity(pid: u32) -> Option<(String, u64)> {
    let (b, st, t) = proc_stat_raw(pid)?;
    (!matches!(st.as_str(), "Z" | "X" | "x")).then_some((b, t))
}
fn scan_proc_run_id(run_id: &str, require_va: bool) -> Vec<u32> {
    let needle = format!("OPENRAYNEO_TEST_RUN_ID={run_id}");
    let Ok(rd) = std::fs::read_dir("/proc") else { return Vec::new(); };
    rd.flatten().filter_map(|e| e.file_name().to_string_lossy().parse::<u32>().ok()).filter(|&pid| {
        if proc_live_identity(pid).is_none() { return false; }
        let Ok(b) = std::fs::read(format!("/proc/{pid}/environ")) else { return false; };
        b.split(|&x| x == 0).any(|e| e == needle.as_bytes())
            && (!require_va || b.split(|&x| x == 0).any(|e| e == b"OPENRAYNEO_VOICE_AGENT=1"))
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
    std::fs::read_to_string(p).unwrap_or_default().lines().filter(|l| !l.trim().is_empty()).map(|l| serde_json::from_str(l).expect("jsonl")).collect()
}
fn write_atomic_0600(p: &Path, b: &[u8]) {
    let tmp = p.with_extension("tmp");
    std::fs::write(&tmp, b).expect("write tmp");
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600)).expect("chmod");
    std::fs::rename(&tmp, p).expect("rename");
}
fn assert_5x20(grid: &str, expect_replace_prefix: bool) {
    if expect_replace_prefix { assert!(grid.starts_with(CAPTIONS_BLANK), "missing replace prefix:\n{grid}"); }
    let body = grid.strip_prefix(CAPTIONS_BLANK).unwrap_or(grid);
    let lines: Vec<&str> = body.split('\n').collect();
    assert_eq!(lines.len(), 5, "expected 5 rows:\n{body}");
    for (i, ln) in lines.iter().enumerate() { assert_eq!(ln.chars().count(), 20, "row {i} width != 20 ({ln:?}):\n{body}"); }
}

fn reply_chunks(frames: &[RemoteMessage], sid: &str) -> Vec<(String, bool)> {
    frames.iter().filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY))
        .filter_map(|m| m.json.as_ref()).filter(|j| j["sid"].as_str() == Some(sid))
        .map(|j| (j["answer"]["text"].as_str().unwrap_or("").into(), j["answer"]["isFinal"].as_bool().unwrap_or(false))).collect()
}
fn reply_done_count(frames: &[RemoteMessage]) -> usize {
    frames.iter().filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY_DONE)).count()
}
async fn wait_reply_done(h: &V3Harness, count: usize) -> String {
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

fn spawn_hud_prompt_responder(transport: Arc<FakeTransport>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen = 0usize;
        for _ in 0..1200 {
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

struct DriverSpec<'a> {
    with_xdg_rt: bool, extra_argv: &'a [&'a str], transcripts: Vec<&'a str>,
    plan: Value, extra_cfg: Value, extra_env: &'a [(&'a str, &'a str)], reg_file: Option<PathBuf>,
}
struct VoiceRun { child: ChildGuard, daemon_pid: u32, stop_file: PathBuf, stub_log: PathBuf }

async fn launch_voice_driver(env: &TempEnv, h: &V3Harness, spec: DriverSpec<'_>) -> VoiceRun {
    let (stub_py, drv_py, plan_p, stub_log) = (env.root.join("agy_stub.py"), env.root.join("driver.py"), env.root.join("plan.json"), env.root.join("stub.jsonl"));
    let (cfg_p, ready_file, stop_file) = (env.root.join("cfg.json"), env.root.join("ready.pid"), env.root.join("stop.flag"));
    std::fs::write(&stub_py, AGY_STUB_PY).expect("stub");
    std::fs::write(&drv_py, VOICE_DRIVER_PY).expect("driver");
    std::fs::write(&plan_p, serde_json::to_string(&spec.plan).unwrap()).expect("plan");
    let mut argv: Vec<String> = vec!["--backend".into(), "agy-stream".into(), "--cwd".into(), env.ws.to_string_lossy().into_owned(),
        "--agy-cmd".into(), "{stub_cmd}".into(), "--poll-interval-s".into(), "0.05".into(), "--no-preload".into(), "--no-ui".into()];
    argv.extend(spec.extra_argv.iter().map(|s| (*s).to_string()));
    let mut cfg = json!({
        "glue": glue_dir().to_string_lossy(), "stub": stub_py.to_string_lossy(), "argv": argv,
        "transcripts": spec.transcripts, "ready_file": ready_file.to_string_lossy(), "stop_file": stop_file.to_string_lossy(),
    });
    if let (Some(d), Some(s)) = (cfg.as_object_mut(), spec.extra_cfg.as_object()) { for (k, v) in s { d.insert(k.clone(), v.clone()); } }
    std::fs::write(&cfg_p, serde_json::to_string(&cfg).unwrap()).expect("cfg");
    let mut cmd = env.uv_python(&h.base_url(), &h.token, spec.with_xdg_rt);
    cmd.arg(&drv_py).current_dir(&env.launch).env("V3_CFG", &cfg_p).env("V3_PLAN", &plan_p).env("V3_LOG", &stub_log)
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    for (k, v) in spec.extra_env { cmd.env(k, v); }
    let child = ChildGuard::spawn(cmd, spec.reg_file);
    let daemon_pid = wait_until(Duration::from_secs(10), || std::fs::read_to_string(&ready_file).ok()?.trim().parse::<u32>().ok())
        .await.expect("voice driver did not signal on_ready");
    VoiceRun { child, daemon_pid, stop_file, stub_log }
}
async fn stop_voice_driver(mut run: VoiceRun) {
    std::fs::write(&run.stop_file, "1").expect("stop_file");
    let out = run.child.wait_output(Duration::from_secs(8)).await;
    assert!(out.status.success(), "voice driver failed: {}", String::from_utf8_lossy(&out.stderr));
}

#[tokio::test]
async fn v3_warm_multiturn_streaming_and_workspace_propagation() {
    let (h, env) = (V3Harness::start("v3-tok-1").await, TempEnv::new("PlanWork"));
    let (gate, tool_sig) = (env.root.join("t1.gate"), env.root.join("t1.sig"));
    let sub = |st: &str| json!({"event": "step_update", "step_update": {"step_index": 2, "step_type": "subagent", "subagent_info": {"subagents": [{"name": "reviewer", "status": st}]}, "status": st}});
    let plan = json!({"turns": [
        {"events": [ev_init("cid-v3-1"), ev_delta(0, "ab  "), ev_tool(1, "run_command", "running", Some("cargo test")), sub("RUNNING"),
                    {"_wait": gate.to_string_lossy(), "_sig": tool_sig.to_string_lossy()}, sub("COMPLETED"), ev_tool(1, "run_command", "done", None), ev_delta(3, "cd"), ev_res("ab\ncd")]},
        {"events": [ev_delta(0, "x"), ev_tool(1, "read_file", "running", None), ev_tool(1, "read_file", "done", None), ev_delta(2, "x\ny"), ev_res("x\nx\ny")]}
    ]});
    let run = launch_voice_driver(&env, &h, DriverSpec {
        with_xdg_rt: true, extra_argv: &["--mode", "plan", "--project", "custom-proj", "--agy-model", "custom-llm"],
        transcripts: vec!["first task", "follow up"], plan, extra_cfg: json!({}), extra_env: &[], reg_file: None,
    }).await;
    let state_path = env.rt.join("openrayneo-remote.json");

    h.emit_wake();
    let sid1 = wait_until(Duration::from_secs(8), || {
        if !tool_sig.exists() { return None; }
        let frames = h.decode_sent_frames();
        let sid = frames.iter().find(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY))?.json.as_ref()?["sid"].as_str()?.to_string();
        let st: Value = serde_json::from_str(&std::fs::read_to_string(&state_path).ok()?).ok()?;
        let has_sub = reply_chunks(&frames, &sid).iter().any(|(t, f)| !f && t.contains("[subagent: reviewer]"));
        (has_sub && st["state"] == json!("tool") && st["subagents"] == json!(["reviewer"])).then_some(sid)
    }).await.expect("pre-gate chunks and tool state");

    let pre = h.decode_sent_frames();
    assert_eq!(reply_chunks(&pre, &sid1), vec![
        ("Thinking...\n".into(), false), ("a".into(), false), ("b".into(), false),
        ("\n[run_command: cargo test]\n".into(), false), ("[subagent: reviewer]\n".into(), false),
    ]);
    assert_eq!((reply_done_count(&pre), std::fs::metadata(&state_path).unwrap().permissions().mode() & 0o777), (0, 0o600));
    let (st, (boot, ticks)) = (read_json(&state_path), proc_live_identity(run.daemon_pid).expect("daemon /proc"));
    assert_eq!((&st["pid"], &st["boot_id"], &st["start_ticks"]), (&json!(run.daemon_pid), &json!(boot), &json!(ticks)));
    assert_eq!((&st["conversation_id"], &st["mode"], &st["cwd"]), (&json!("cid-v3-1"), &json!("plan"), &json!(env.ws.to_string_lossy())));
    assert_eq!((&st["state"], &st["active_tool"], &st["subagents"]), (&json!("tool"), &json!("run_command: cargo test"), &json!(["reviewer"])));

    std::fs::write(&gate, "go").expect("release gate");
    assert_eq!(wait_reply_done(&h, 1).await, sid1);
    let assert_reply = |frames: &[RemoteMessage], sid: &str, expected: &str, done_idx: usize| {
        let c = reply_chunks(frames, sid);
        assert_eq!((c.iter().filter(|(t, _)| t == "Thinking...\n").count(), c.iter().filter(|(_, f)| *f).count()), (1, 1));
        assert!(c.last().is_some_and(|(t, f)| *f && !t.is_empty()));
        assert_eq!(c.iter().map(|(t, _)| t.as_str()).collect::<String>(), expected);
        let last_r = frames.iter().rposition(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY) && m.json.as_ref().is_some_and(|j| j["sid"] == sid)).unwrap();
        let done_pos = frames.iter().enumerate().filter(|(_, m)| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY_DONE)).nth(done_idx).unwrap().0;
        assert!(done_pos > last_r, "type=12 must follow final type=32");
    };
    assert_reply(&h.decode_sent_frames(), &sid1, "Thinking...\nab\n[run_command: cargo test]\n[subagent: reviewer]\ncd", 0);

    h.emit_next_round(&sid1);
    let sid2 = wait_reply_done(&h, 2).await;
    assert_ne!(sid2, sid1);
    assert_reply(&h.decode_sent_frames(), &sid2, "Thinking...\nx\n[read_file]\nx\ny", 1);

    let evs = read_jsonl(&run.stub_log);
    let (spawns, turns): (Vec<&Value>, Vec<&Value>) = (evs.iter().filter(|e| e["k"] == "spawn").collect(), evs.iter().filter(|e| e["k"] == "turn").collect());
    assert_eq!((spawns.len(), turns.len()), (1, 2));
    assert_eq!((&turns[0]["pid"], &turns[1]["pid"]), (&spawns[0]["pid"], &spawns[0]["pid"]));
    assert_eq!((&spawns[0]["va"], &spawns[0]["cwd"]), (&json!("1"), &json!(env.ws.to_string_lossy())));
    assert_ne!(env.launch, env.ws);
    let sargv: Vec<&str> = spawns[0]["argv"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    for pair in [["--mode", "plan"], ["--project", "custom-proj"], ["--model", "custom-llm"]] {
        assert!(sargv.windows(2).any(|w| w == pair), "missing {pair:?} in {sargv:?}");
    }
    assert!(!sargv.contains(&"--disable-slash-commands"));
    assert_eq!(read_json(&state_path)["conversation_id"], json!("cid-v3-1"));
    stop_voice_driver(run).await;
    assert!(!state_path.exists());
    h.shutdown().await;
}

#[tokio::test]
async fn v3_meta_commands_and_bye_http_contract() {
    let (h, env) = (V3Harness::start("v3-tok-2").await, TempEnv::new("MetaWork"));
    let http_log = env.root.join("http.jsonl");
    let plan = json!({"turns": [
        {"events": [ev_init("cid-meta-1"), ev_res("reply one")]},
        {"events": [ev_res("reply two")]},
        {"events": [ev_init("cid-meta-2"), ev_res("reply fresh")]}
    ]});
    let run = launch_voice_driver(&env, &h, DriverSpec {
        with_xdg_rt: true, extra_argv: &["--system-prompt", "SYS_TAG"],
        transcripts: vec!["hello one", "bye", "after bye", "status", "stop", "new chat", "fresh topic"],
        plan, extra_cfg: json!({"http_log": http_log.to_string_lossy()}), extra_env: &[], reg_file: None,
    }).await;
    let state_path = env.rt.join("openrayneo-remote.json");

    h.emit_wake();
    let sid1 = wait_reply_done(&h, 1).await;
    let pid1 = read_jsonl(&run.stub_log).iter().find(|e| e["k"] == "spawn").unwrap()["pid"].as_u64().unwrap() as u32;

    let seq_pre = h.coordinator.native_snapshot()["sequence"].as_u64().unwrap();
    h.emit_next_round(&sid1);
    wait_until(Duration::from_secs(8), || {
        (h.coordinator.state() == SessionState::Idle && h.decode_sent_frames().iter().any(|m| {
            m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_HOST_EXIT)
        })).then_some(())
    }).await.expect("bye did not return to Idle");
    let bye_wid = h.coordinator.native_snapshot()["events"].as_array().unwrap().iter()
        .find(|e| e["sequence"].as_u64().unwrap_or(0) > seq_pre && e["kind"] == "next_round")
        .unwrap()["wakeID"].as_str().unwrap().to_string();
    let reqs = read_jsonl(&http_log);
    assert!(reqs.iter().any(|r| r["m"] == "POST" && r["p"] == "/v1/assistant/native/exit" && r["b"]["wakeID"] == bye_wid));
    assert!(!reqs.iter().any(|r| r["m"] == "POST" && r["p"] == "/v1/assistant/native/stop" && r["b"]["wakeID"] == bye_wid));

    h.emit_wake();
    let sid3 = wait_reply_done(&h, 2).await;
    let evs3 = read_jsonl(&run.stub_log);
    assert_eq!(evs3.iter().filter(|e| e["k"] == "spawn").count(), 1);
    assert_eq!(evs3.iter().rfind(|e| e["k"] == "turn").unwrap()["content"], json!("after bye"));

    h.emit_next_round(&sid3);
    let sid4 = wait_reply_done(&h, 3).await;
    let st_reply: String = reply_chunks(&h.decode_sent_frames(), &sid4).into_iter().map(|(t, _)| t).collect();
    assert!(st_reply.contains("Status:") && st_reply.contains("cid-meta-1"), "status: {st_reply}");

    assert!(proc_live_identity(pid1).is_some(), "pid1 must be live before stop");
    h.emit_next_round(&sid4);
    let sid5 = wait_reply_done(&h, 4).await;
    assert_eq!(reply_chunks(&h.decode_sent_frames(), &sid5).into_iter().map(|(t, _)| t).collect::<String>(), "Cancelled.");
    assert!(wait_until(Duration::from_secs(4), || proc_live_identity(pid1).is_none().then_some(())).await.is_some());
    assert_eq!(read_json(&state_path)["conversation_id"], json!("cid-meta-1"));

    h.emit_next_round(&sid5);
    let sid6 = wait_reply_done(&h, 5).await;
    assert_eq!(reply_chunks(&h.decode_sent_frames(), &sid6).into_iter().map(|(t, _)| t).collect::<String>(), "Started new chat.");
    assert_eq!((read_json(&state_path)["conversation_id"].clone(), read_jsonl(&run.stub_log).iter().filter(|e| e["k"] == "turn").count()), (json!(""), 2));

    h.emit_wake();
    let _ = wait_reply_done(&h, 6).await;
    assert_eq!(read_json(&state_path)["conversation_id"], json!("cid-meta-2"));
    let evs = read_jsonl(&run.stub_log);
    let (spawns, turns): (Vec<&Value>, Vec<&Value>) = (evs.iter().filter(|e| e["k"] == "spawn").collect(), evs.iter().filter(|e| e["k"] == "turn").collect());
    assert_eq!((spawns.len(), turns.len()), (2, 3));
    assert_ne!(spawns[0]["pid"], spawns[1]["pid"]);
    assert!(!spawns[1]["argv"].as_array().unwrap().iter().any(|v| v == "--resume"));
    assert_eq!((&turns[0]["content"], &turns[2]["content"]), (&json!("SYS_TAG\n\nhello one"), &json!("SYS_TAG\n\nfresh topic")));
    stop_voice_driver(run).await;
    h.shutdown().await;
}

#[tokio::test]
async fn v3_hybrid_hud_liveness_hook_delivery_and_cache_fallback() {
    let (h, env) = (V3Harness::start("v3-tok-3").await, TempEnv::new("VoiceProj"));
    let responder = spawn_hud_prompt_responder(h.transport.clone());
    let (notify_py, hud_py, gate, sig) = (glue_dir().join("rayneo_notify.py"), glue_dir().join("rayneo_hud.py"), env.root.join("hud.gate"), env.root.join("hud.sig"));
    let tool_turn = json!({"events": [ev_init("cid-hud-1"), ev_tool(1, "run_command", "running", Some("cargo test")), {"_wait": gate.to_string_lossy(), "_sig": sig.to_string_lossy()}, ev_tool(1, "run_command", "done", None), ev_res("ok")]});
    let run = launch_voice_driver(&env, &h, DriverSpec {
        with_xdg_rt: true, extra_argv: &[], transcripts: vec!["run tests", "status", "run tests 2"],
        plan: json!({"turns": [tool_turn.clone(), tool_turn]}), extra_cfg: json!({}), extra_env: &[], reg_file: None,
    }).await;
    let state_path = env.rt.join("openrayneo-remote.json");
    let wait_tool_pid = || async {
        wait_until(Duration::from_secs(8), || {
            let p = std::fs::read_to_string(&sig).ok()?.trim().parse::<u32>().ok()?;
            (serde_json::from_str::<Value>(&std::fs::read_to_string(&state_path).ok()?).ok()?["state"] == json!("tool")).then_some(p)
        }).await.expect("tool state active")
    };
    h.emit_wake();
    let stub_pid = wait_tool_pid().await;
    // Live "status" overlay wake while tool is running reports active tool WITHOUT killing agy (#2)!
    h.emit_wake();
    let sid_st = wait_reply_done(&h, 1).await;
    let st_txt: String = reply_chunks(&h.decode_sent_frames(), &sid_st).into_iter().map(|(t, _)| t).collect();
    assert!(st_txt.contains("Status: tool") && st_txt.contains("cargo test") && proc_live_identity(stub_pid).is_some(), "live status: {st_txt}");
    std::fs::write(&gate, "go").expect("release turn 1");
    wait_until(Duration::from_secs(8), || (read_json(&state_path)["state"] == json!("idle")).then_some(())).await.expect("turn 1 idle");
    let _ = std::fs::remove_file(&gate); let _ = std::fs::remove_file(&sig);

    let run_hook = |suppress: bool, payload: &'static str| {
        let mut cmd = env.uv_python(&h.base_url(), &h.token, true);
        cmd.arg(&notify_py).args(["--hook", "antigravity"]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
        if suppress { cmd.env("OPENRAYNEO_VOICE_AGENT", "1"); }
        tokio::task::spawn_blocking(move || { let mut c = cmd.spawn().expect("notify"); c.stdin.take().unwrap().write_all(payload.as_bytes()).unwrap(); c.wait_with_output().expect("notify out") })
    };
    let sup = run_hook(true, r#"{"workspacePaths":["/tmp/DeskSupp"],"lastUserInput":"skip"}"#).await.unwrap();
    assert!(sup.status.success() && String::from_utf8_lossy(&sup.stdout) == "{}");
    tokio::time::sleep(Duration::from_millis(120)).await;
    let hooks_path = env.rt.join("openrayneo-hooks.json");
    assert!(!hooks_path.exists() && !h.decode_sent_frames().iter().any(|m| m.protocol_id == PROTO_NOTIFICATION || m.protocol_id == PROTO_PROMPT));
    let ok = run_hook(false, r#"{"workspacePaths":["/tmp/DeskProj"],"lastUserInput":"build green"}"#).await.unwrap();
    assert!(ok.status.success() && String::from_utf8_lossy(&ok.stdout) == "{}");
    wait_until(Duration::from_secs(8), || {
        let frame = h.decode_sent_frames().iter().any(|m| m.protocol_id == PROTO_NOTIFICATION || (m.protocol_id == PROTO_PROMPT && m.message_type == Some(PROMPT_TYPE_TEXT)));
        let hooks: Value = serde_json::from_str(&std::fs::read_to_string(&hooks_path).ok()?).ok()?;
        (frame && hooks["entries"].as_array()?.iter().any(|e| e["agent"] == "agy" && e["project"] == "DeskProj")).then_some(())
    }).await.expect("detached hook delivery + canonical agy");

    let spawn_hud = |e: &TempEnv, with_rt: bool| {
        let mut c = e.uv_python(&h.base_url(), &h.token, with_rt);
        c.arg(&hud_py).args(["--watch-agents", "--interval", "0.15", "--supervisor-cmd", &TempEnv::empty_sup()]).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        ChildGuard::spawn(c, None)
    };
    let cap_frames = || -> Vec<(String, String)> {
        h.decode_sent_frames().into_iter().filter(|m| m.protocol_id == PROTO_CAPTIONS && m.message_type == Some(CAPTIONS_TYPE_TEXT))
            .filter_map(|m| { let j = m.json?; Some((j["sid"].as_str()?.into(), j["content"]["source_transcript"].as_str()?.into())) }).collect()
    };
    // Fresh attached wake into tool state (NO prior overlay/detach!) -> direct --watch-agents 0x13 takeover must NOT cancel agy (#1)!
    h.emit_wake();
    assert_eq!(wait_tool_pid().await, stub_pid);
    let mut hud = spawn_hud(&env, true);
    let (hud_sid, idx_a) = wait_until(Duration::from_secs(8), || {
        let fs = cap_frames(); let (sid, txt) = fs.last()?;
        (txt.contains("VoiceProj") && txt.contains("voice") && txt.contains("cargo test") && txt.contains("DeskProj") && txt.contains("agy"))
            .then(|| { assert_5x20(txt, false); (sid.clone(), fs.len()) })
    }).await.expect("Frame A live tool + desk");
    assert!(proc_live_identity(stub_pid).is_some() && read_json(&state_path)["state"] == json!("tool"));
    std::fs::write(&gate, "go").expect("release hud gate");
    wait_until(Duration::from_secs(8), || (read_json(&state_path)["state"] == json!("idle")).then_some(())).await.expect("background agy finished idle");
    let live_bytes = std::fs::read(&state_path).expect("live state");
    let mut zombie = Command::new("sh").args(["-c", "exit 0"]).spawn().expect("zombie");
    let zpid = zombie.id();
    let (zboot, zticks) = wait_until(Duration::from_secs(4), || { let (b, st, t) = proc_stat_raw(zpid)?; (st == "Z").then_some((b, t)) }).await.expect("Z");
    let mk_state = |proj: &str| serde_json::to_vec(&json!({
        "pid": zpid, "conversation_id": "cid-z", "cwd": format!("/tmp/{proj}"), "mode": "accept-edits",
        "state": "idle", "active_tool": "", "subagents": [], "updated_at": 1_700_000_000.0, "owner_token": "tok-z", "boot_id": zboot, "start_ticks": zticks,
    })).unwrap();
    write_atomic_0600(&state_path, &mk_state("ZombieProj"));
    let idx_b = wait_until(Duration::from_secs(8), || { let fs = cap_frames(); fs.get(idx_a..)?.iter().any(|(s, t)| s == &hud_sid && t.contains("DeskProj") && !t.contains("VoiceProj") && !t.contains("ZombieProj") && !t.contains("voice") && { assert_5x20(t, true); true }).then_some(fs.len()) }).await.expect("Frame B");
    write_atomic_0600(&state_path, &live_bytes);
    let idx_c = wait_until(Duration::from_secs(8), || { let fs = cap_frames(); fs.get(idx_b..)?.iter().any(|(s, t)| s == &hud_sid && t.contains("VoiceProj") && t.contains("voice") && t.contains("DeskProj") && { assert_5x20(t, true); true }).then_some(fs.len()) }).await.expect("Frame C");
    let _ = zombie.wait(); assert!(proc_stat_raw(zpid).is_none());
    write_atomic_0600(&state_path, &mk_state("DeadProj"));
    wait_until(Duration::from_secs(8), || cap_frames().get(idx_c..)?.iter().any(|(s, t)| s == &hud_sid && t.contains("DeskProj") && !t.contains("VoiceProj") && !t.contains("DeadProj") && !t.contains("voice") && { assert_5x20(t, true); true }).then_some(())).await.expect("Frame D");
    tokio::time::sleep(Duration::from_millis(350)).await; h.emit_crown_key();
    assert!(hud.wait_output(Duration::from_secs(5)).await.status.success() && h.coordinator.state() == SessionState::Idle);
    stop_voice_driver(run).await;

    // Dedicated cache-fallback launch (private HOME, XDG_RUNTIME_DIR explicitly removed).
    let env_fb = TempEnv::new("CacheProj");
    let fb_run = launch_voice_driver(&env_fb, &h, DriverSpec { with_xdg_rt: false, extra_argv: &[], transcripts: vec![], plan: json!({"turns": []}), extra_cfg: json!({}), extra_env: &[], reg_file: None }).await;
    let (cache_dir, cache_file) = (env_fb.home.join(".cache/openrayneo"), env_fb.home.join(".cache/openrayneo/remote.json"));
    assert_eq!((std::fs::metadata(&cache_dir).unwrap().permissions().mode() & 0o777, std::fs::metadata(&cache_file).unwrap().permissions().mode() & 0o777), (0o700, 0o600));
    let (fb_st, (fb_b, fb_t)) = (read_json(&cache_file), proc_live_identity(fb_run.daemon_pid).expect("fb /proc"));
    assert_eq!((&fb_st["pid"], &fb_st["boot_id"], &fb_st["start_ticks"]), (&json!(fb_run.daemon_pid), &json!(fb_b), &json!(fb_t)));
    let (pre_fb, mut fb_hud) = (cap_frames().len(), spawn_hud(&env_fb, false));
    wait_until(Duration::from_secs(8), || cap_frames().get(pre_fb..)?.iter().any(|(_, t)| t.contains("CacheProj") && t.contains("voice") && { assert_5x20(t, false); true }).then_some(())).await.expect("cache-fallback HUD");
    tokio::time::sleep(Duration::from_millis(350)).await; h.emit_crown_key();
    assert!(fb_hud.wait_output(Duration::from_secs(5)).await.status.success() && h.coordinator.state() == SessionState::Idle);
    stop_voice_driver(fb_run).await; responder.abort(); h.shutdown().await;
}

async fn assert_sigkill_zero_survivors(h: &V3Harness, tag: &str, pre_reg_pause: bool) {
    let (env, run_id) = (TempEnv::new(tag), format!("v3-{tag}-{}", uuid::Uuid::new_v4()));
    let (reg, marker, gate) = (env.root.join("reg.txt"), env.root.join("marker.sig"), env.root.join("never.gate"));
    std::fs::write(&reg, "").expect("empty reg");
    let plan = if pre_reg_pause { json!({"turns": [{"events": []}]}) } else {
        json!({"turns": [{"events": [ev_init("cid-4b"), ev_tool(0, "run_command", "running", Some("sleep 60")), {"_spawn_worker": true}, {"_wait": gate.to_string_lossy(), "_sig": marker.to_string_lossy()}]}]})
    };
    let mut extra = json!({"reg_file": reg.to_string_lossy(), "pause_before_reg": pre_reg_pause});
    if pre_reg_pause { extra["spawned_marker"] = json!(marker.to_string_lossy()); }
    let env_4b: Vec<(&str, &str)> = if pre_reg_pause { vec![("OPENRAYNEO_TEST_RUN_ID", &run_id)] } else { vec![("OPENRAYNEO_TEST_RUN_ID", &run_id), ("V3_NO_EOF_EXIT", "1")] };
    let mut drv = launch_voice_driver(&env, h, DriverSpec { with_xdg_rt: true, extra_argv: &[], transcripts: vec!["go"], plan, extra_cfg: extra, extra_env: &env_4b, reg_file: Some(reg.clone()) }).await;
    h.emit_wake();
    wait_until(Duration::from_secs(8), || {
        if !marker.exists() { return None; }
        if pre_reg_pause { return Some(()); }
        (serde_json::from_str::<Value>(&std::fs::read_to_string(env.rt.join("openrayneo-remote.json")).ok()?).ok()?["state"] == json!("tool")).then_some(())
    }).await.expect("marker not reached");
    assert_eq!(std::fs::read_to_string(&reg).unwrap().trim().is_empty(), pre_reg_pause, "reg_file emptiness mismatch");
    let min_live = if pre_reg_pause { 1 } else { 2 }; // 4b requires BOTH stub AND SIGTERM-ignoring grandchild worker!
    let live = wait_until(Duration::from_secs(4), || { let p = scan_proc_run_id(&run_id, true); (p.len() >= min_live).then_some(p) }).await.expect("positive /proc control");
    assert!(live.len() >= min_live);
    let t0 = Instant::now();
    drv.child.sigkill_group();
    assert!(wait_until(Duration::from_secs(2), || scan_proc_run_id(&run_id, false).is_empty().then_some(())).await.is_some(),
        "{tag} survivors remained after {:?}: {:?}", t0.elapsed(), scan_proc_run_id(&run_id, false));
}

#[tokio::test]
async fn v3_deterministic_pre_registration_and_held_tool_cleanup() {
    let h = V3Harness::start("v3-tok-4").await;
    assert_sigkill_zero_survivors(&h, "4a", true).await;
    assert_sigkill_zero_survivors(&h, "4b", false).await;
    h.shutdown().await;
}
