// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end loopback tests for Smart Crown short-press cancellation (Path A & Path B)
//! wiring the real Rust bridge (`SessionCoordinator` + HTTP) with `run_voice_agent_cli`.

use openrayneo_linux::{
    audio::FakeAudioEngine,
    http::server::{bind_and_serve, ServerHandle},
    protocol::{
        codec::StreamParser,
        messages::{LAUNCHER_TYPE_ANALYTICS, NATIVE_TYPE_EXIT, NATIVE_TYPE_NEXT_ROUND, NATIVE_TYPE_WAKE},
        native::{
            NATIVE_TYPE_ASR, NATIVE_TYPE_HOST_EXIT, NATIVE_TYPE_REPLY, NATIVE_TYPE_REPLY_DONE,
            NATIVE_TYPE_VAD,
        },
        PROTO_LAUNCHER, PROTO_NATIVE_ASSISTANT,
    },
    session::SessionCoordinator,
    transport::FakeTransport,
    types::{now_unix_ms, RemoteMessage},
};
use serde_json::{json, Value};
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::Arc,
    time::Duration,
};

const STRIP_ENV: &[&str] = &[
    "OPENRAYNEO_REMOTE_STATE", "OPENRAYNEO_HOOKS_STATE", "OPENRAYNEO_FALLBACK_URL",
    "OPENRAYNEO_FALLBACK_TOKEN", "OPENRAYNEO_AGY_CWD", "OPENRAYNEO_AGY_MODE",
    "OPENRAYNEO_AGY_MODEL", "OPENRAYNEO_AGY_CMD", "OPENRAYNEO_VOICE_AGENT", "OPENRAYNEO_UI_TOKEN",
];

const AGY_STUB_PY: &str = r#"import json, os, sys, time
from pathlib import Path
plan = json.loads(Path(os.environ["CC_PLAN"]).read_text("utf-8"))
logp = Path(os.environ["CC_LOG"])
def rec(o):
    with logp.open("a", encoding="utf-8") as f: f.write(json.dumps(o) + "\n")
rec({"k": "spawn", "pid": os.getpid(), "argv": sys.argv[1:]})
for raw in sys.stdin:
    if not raw.strip(): continue
    idx = sum(1 for l in logp.read_text("utf-8").splitlines() if l.strip() and json.loads(l).get("k") == "turn")
    rec({"k": "turn", "pid": os.getpid(), "turn": idx})
    spec = plan["turns"][min(idx, len(plan["turns"]) - 1)]
    for ev in spec.get("events", []):
        if gate := ev.get("_wait"):
            if sig := ev.get("_sig"):
                tmp = Path(sig + ".tmp"); tmp.write_text(str(os.getpid()), "utf-8"); os.replace(tmp, sig)
            while not Path(gate).exists(): time.sleep(0.01)
        else:
            sys.stdout.write(json.dumps(ev) + "\n"); sys.stdout.flush()
"#;

const VOICE_DRIVER_PY: &str = r#"import json, os, shlex, sys, threading, time
from pathlib import Path
cfg = json.loads(Path(os.environ["CC_CFG"]).read_text("utf-8"))
sys.path.insert(0, cfg["glue"])
import rayneo_voice_agent as va
it, stop_ev, hl = iter(cfg["transcripts"]), threading.Event(), threading.Lock()
def _aw(p, s): t = Path(p + ".tmp"); t.write_text(s, "utf-8"); os.replace(t, p)
def _ws():
    sp = Path(cfg["stop_file"])
    while not stop_ev.is_set():
        if sp.exists(): stop_ev.set(); break
        time.sleep(0.02)
threading.Thread(target=_ws, daemon=True).start()
class Spy(va.VoiceBridgeClient):
    def _request(self, m, p, b=None):
        with hl, open(cfg["http_log"], "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"m": m, "p": p, "b": b}) + "\n")
        return super()._request(m, p, b)
sc = f"{shlex.quote(sys.executable)} {shlex.quote(cfg['stub'])}"
sys.exit(va.run_voice_agent_cli(
    ["--backend", "agy-stream", "--cwd", cfg["ws"], "--agy-cmd", sc,
     "--poll-interval-s", "0.05", "--no-preload", "--no-ui"],
    recorder_factory=lambda: (lambda _s: b"\x00\x00" * 320),
    transcriber_factory=lambda: (lambda _p: next(it, "")),
    client_factory=lambda u, t: Spy(u, t),
    stop_event=stop_ev, on_ready=lambda: _aw(cfg["ready_file"], str(os.getpid())),
))
"#;

struct Harness {
    transport: Arc<FakeTransport>,
    coordinator: Arc<SessionCoordinator>,
    handle: ServerHandle,
    inbound_task: tokio::task::JoinHandle<()>,
    token: String,
}

impl Harness {
    async fn start(token: &str) -> Self {
        let transport = Arc::new(FakeTransport::new());
        transport.set_connected(true);
        let coordinator = Arc::new(SessionCoordinator::new(
            transport.clone(), Arc::new(FakeAudioEngine::new()), Duration::from_millis(800),
        ));
        let inbound_task = coordinator.spawn_inbound_loop();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let handle = bind_and_serve(addr, coordinator.clone(), token.to_string()).await.expect("bind");
        Self { transport, coordinator, handle, inbound_task, token: token.to_string() }
    }
    fn base_url(&self) -> String { format!("http://{}", self.handle.addr) }
    fn emit(&self, proto: u8, ty: u64, body: Value) {
        self.transport.emit_inbound(RemoteMessage {
            is_ack: false, protocol_id: proto, sequence: 1, flags: 0, received_at_ms: now_unix_ms(),
            received_order: 0, raw_payload: Vec::new(), version: Some(1), message_type: Some(ty),
            json: Some(body), audio_data: None,
        });
    }
    fn emit_analytics(&self, cmd: &str, data: Value) {
        self.emit(PROTO_LAUNCHER, LAUNCHER_TYPE_ANALYTICS, json!({"cmd": cmd, "payload": {"data": data.to_string()}}));
    }
    fn sent_frames(&self) -> Vec<RemoteMessage> {
        let mut p = StreamParser::new();
        self.transport.sent_frames().iter().flat_map(|f| p.feed(f)).collect()
    }
    async fn shutdown(self) {
        self.coordinator.shutdown().await;
        let _ = self.handle.shutdown.send(());
        let _ = self.handle.task.await;
        self.inbound_task.abort();
    }
}

struct TempEnv { root: PathBuf, home: PathBuf, cfg: PathBuf, rt: PathBuf, ws: PathBuf }
impl TempEnv {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!("openrayneo-cc-{}", uuid::Uuid::new_v4()));
        let (home, cfg, rt, ws) = (root.join("home"), root.join("cfg"), root.join("rt"), root.join(name));
        for d in [&home, &cfg, &rt, &ws] { std::fs::create_dir_all(d).expect("mkdir"); }
        Self { root, home, cfg, rt, ws }
    }
}
impl Drop for TempEnv { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.root); } }

struct ChildGuard(Option<Child>);
impl ChildGuard {
    fn spawn(mut cmd: Command) -> Self { cmd.process_group(0); Self(Some(cmd.spawn().expect("spawn"))) }
    async fn wait_output(&mut self, timeout: Duration) -> Output {
        let dl = tokio::time::Instant::now() + timeout;
        while self.0.as_mut().expect("child").try_wait().expect("poll").is_none() {
            assert!(tokio::time::Instant::now() < dl, "child timeout");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.0.take().expect("child").wait_with_output().expect("wait")
    }
}
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            if let Ok(pid) = libc::pid_t::try_from(c.id()) { if pid > 0 { unsafe { libc::kill(-pid, libc::SIGKILL); } } }
            let _ = c.kill(); let _ = c.wait();
        }
    }
}

fn resolve_uv() -> PathBuf {
    let ok = |p: &Path| std::fs::metadata(p).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0));
    if let Some(f) = std::env::var_os("PATH").and_then(|p| std::env::split_paths(&p).map(|d| d.join("uv")).find(|p| ok(p))) { return f; }
    let home = std::env::var_os("HOME").map(PathBuf::from);
    [Some(PathBuf::from("/home/linuxbrew/.linuxbrew/bin/uv")), home.as_ref().map(|h| h.join(".local/bin/uv")),
     Some(PathBuf::from("/usr/local/bin/uv")), Some(PathBuf::from("/usr/bin/uv"))]
        .into_iter().flatten().find(|p| ok(p)).expect("uv binary not found")
}

fn pid_alive(pid: u32) -> bool {
    let Ok(raw) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else { return false; };
    let Some(pos) = raw.rfind(')') else { return false; };
    let st = raw[pos + 1..].split_whitespace().next().unwrap_or("");
    !matches!(st, "Z" | "X" | "x")
}

async fn wait_until<T, F: FnMut() -> Option<T>>(timeout: Duration, mut pred: F) -> Option<T> {
    let dl = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(v) = pred() { return Some(v); }
        if tokio::time::Instant::now() >= dl { return None; }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

fn read_json(p: &Path) -> Value { serde_json::from_str(&std::fs::read_to_string(p).expect("read")).expect("json") }
fn read_jsonl(p: &Path) -> Vec<Value> {
    std::fs::read_to_string(p).unwrap_or_default().lines().filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("jsonl")).collect()
}
fn reply_chunks(frames: &[RemoteMessage], sid: &str) -> Vec<(String, bool)> {
    frames.iter().filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY))
        .filter_map(|m| m.json.as_ref()).filter(|j| j["sid"].as_str() == Some(sid))
        .map(|j| (j["answer"]["text"].as_str().unwrap_or("").into(), j["answer"]["isFinal"].as_bool().unwrap_or(false))).collect()
}
fn reply_done_count(frames: &[RemoteMessage]) -> usize {
    frames.iter().filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY_DONE)).count()
}

struct Driver { child: ChildGuard, stop_file: PathBuf, stub_log: PathBuf, http_log: PathBuf }
async fn launch_driver(env: &TempEnv, h: &Harness, plan: Value, transcripts: &[&str]) -> Driver {
    let (stub_py, drv_py, plan_p) = (env.root.join("stub.py"), env.root.join("drv.py"), env.root.join("plan.json"));
    let (cfg_p, ready_f, stop_f) = (env.root.join("cfg.json"), env.root.join("ready"), env.root.join("stop"));
    let (stub_log, http_log) = (env.root.join("stub.jsonl"), env.root.join("http.jsonl"));
    std::fs::write(&stub_py, AGY_STUB_PY).expect("stub");
    std::fs::write(&drv_py, VOICE_DRIVER_PY).expect("drv");
    std::fs::write(&plan_p, serde_json::to_string(&plan).unwrap()).expect("plan");
    let glue = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("contrib/desktop-glue");
    let cfg = json!({
        "glue": glue.to_string_lossy(), "stub": stub_py.to_string_lossy(), "ws": env.ws.to_string_lossy(),
        "transcripts": transcripts, "ready_file": ready_f.to_string_lossy(),
        "stop_file": stop_f.to_string_lossy(), "http_log": http_log.to_string_lossy(),
    });
    std::fs::write(&cfg_p, serde_json::to_string(&cfg).unwrap()).expect("cfg");
    let mut cmd = Command::new(resolve_uv());
    cmd.args(["run", "--no-project", "python"]).arg(&drv_py);
    for k in STRIP_ENV { cmd.env_remove(k); }
    cmd.env("HOME", &env.home).env("XDG_CONFIG_HOME", &env.cfg).env("XDG_RUNTIME_DIR", &env.rt)
        .env("OPENRAYNEO_PRIMARY_URL", h.base_url()).env("OPENRAYNEO_TOKEN", &h.token)
        .env("CC_CFG", &cfg_p).env("CC_PLAN", &plan_p).env("CC_LOG", &stub_log)
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = ChildGuard::spawn(cmd);
    wait_until(Duration::from_secs(10), || ready_f.exists().then_some(())).await.expect("driver ready");
    Driver { child, stop_file: stop_f, stub_log, http_log }
}
async fn stop_driver(mut drv: Driver) {
    std::fs::write(&drv.stop_file, "1").expect("stop");
    let out = drv.child.wait_output(Duration::from_secs(8)).await;
    assert!(out.status.success(), "driver failed: {}", String::from_utf8_lossy(&out.stderr));
}

#[tokio::test]
async fn crown_cancel_path_a_rewakeup_abort_and_button_wake_end_to_end() {
    let (h, env) = (Harness::start("cc-tok-a").await, TempEnv::new("CrownA"));
    let (gate, sig, state_p) = (env.root.join("g"), env.root.join("s"), env.rt.join("openrayneo-remote.json"));
    let plan = json!({"turns": [
        {"events": [
            {"event": "init", "init": {"conversation_id": "cid-e2e-a"}},
            {"event": "step_update", "step_update": {"step_index": 1, "step_type": "tool_call", "tool_info": {"name": "run_command", "parameters": {"CommandLine": "cargo test"}}, "status": "running"}},
            {"_wait": gate.to_string_lossy(), "_sig": sig.to_string_lossy()},
            {"event": "result", "result": {"status": "SUCCESS", "response": "never"}}
        ]},
        {"events": [{"event": "result", "result": {"status": "SUCCESS", "response": "resumed after path a"}}]}
    ]});
    let drv = launch_driver(&env, &h, plan, &["run tests", "follow up"]).await;

    h.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_WAKE, json!({"rc": 1}));
    let stub_pid = wait_until(Duration::from_secs(8), || {
        let p = std::fs::read_to_string(&sig).ok()?.trim().parse::<u32>().ok()?;
        let st: Value = serde_json::from_str(&std::fs::read_to_string(&state_p).ok()?).ok()?;
        (st["state"] == json!("tool") && st["conversation_id"] == json!("cid-e2e-a")).then_some(p)
    }).await.expect("tool active");

    // Observed Strix OS live sequence: exit rc=15 -> +35ms button wake rc=3 -> +65ms KEY_PRESS.
    let turn1_wake_id = h.coordinator.native_snapshot()["wakeID"].as_str().unwrap().to_string();
    h.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_EXIT, json!({"rc": 15, "text": "Rewakeup abort"}));
    tokio::time::sleep(Duration::from_millis(35)).await;
    h.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_WAKE, json!({"rc": 3, "linkType": 3}));
    let btn_wake_id = wait_until(Duration::from_secs(2), || {
        let wid = h.coordinator.native_snapshot()["wakeID"].as_str()?.to_string();
        (wid != turn1_wake_id).then_some(wid)
    }).await.expect("button wakeID");
    tokio::time::sleep(Duration::from_millis(65)).await;
    h.emit_analytics("analytics_log", json!({"extras": {"event_name": "KEY_PRESS"}}));

    wait_until(Duration::from_secs(6), || {
        (reply_done_count(&h.sent_frames()) == 1
            && !pid_alive(stub_pid)
            && h.coordinator.native_snapshot()["crownClickSequence"] == json!(1))
            .then_some(())
    }).await.expect("path A cancelled");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(reply_done_count(&h.sent_frames()), 1);
    let snap = h.coordinator.native_snapshot();
    assert_eq!(snap["crownClickSequence"], json!(1));
    assert!(snap["crownClickReceivedAt"].as_f64().is_some_and(|t| t > 0.0));
    let cancel_sid = snap["lastReplySID"].as_str().expect("lastReplySID").to_string();
    assert_eq!(reply_chunks(&h.sent_frames(), &cancel_sid), vec![("Cancelled.".into(), true)]);
    assert!(!h.sent_frames().iter().any(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_HOST_EXIT)));
    let http_reqs = read_jsonl(&drv.http_log);
    let btn_posts: Vec<&str> = http_reqs
        .iter()
        .filter(|r| r["m"] == "POST" && r["b"]["wakeID"] == btn_wake_id)
        .filter_map(|r| r["p"].as_str())
        .collect();
    assert_eq!(
        btn_posts,
        vec![
            "/v1/assistant/native/start",
            "/v1/assistant/native/stop",
            "/v1/assistant/native/asr",
            "/v1/assistant/native/reply",
        ],
        "Path A must drive full Strix OS start->stop->asr->reply handshake",
    );
    let frames = h.sent_frames();
    assert!(frames.iter().any(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT
        && m.message_type == Some(NATIVE_TYPE_VAD)
        && m.json.as_ref().is_some_and(|j| j["rc"] == json!(1))));
    assert!(frames.iter().any(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT
        && m.message_type == Some(NATIVE_TYPE_ASR)
        && m.json.as_ref().is_some_and(|j| j["text"] == json!("Stop") && j["final"] == json!(true))));
    assert!(frames.iter().any(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT
        && m.message_type == Some(NATIVE_TYPE_REPLY)
        && m.json.as_ref().is_some_and(|j| j["sid"] == json!(cancel_sid) && j["query"] == json!("Stop"))));

    wait_until(Duration::from_secs(4), || (read_json(&state_p)["state"] == json!("idle")).then_some(())).await.expect("idle");
    let st = read_json(&state_p);
    assert_eq!((&st["conversation_id"], &st["active_tool"], &st["subagents"]), (&json!("cid-e2e-a"), &json!(""), &json!([])));

    // Follow-up next_round resumes the preserved conversation_id cleanly.
    h.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_NEXT_ROUND, json!({"sid": cancel_sid}));
    wait_until(Duration::from_secs(8), || (reply_done_count(&h.sent_frames()) == 2).then_some(())).await.expect("resumed turn");
    let sid2 = h.coordinator.native_snapshot()["lastReplySID"].as_str().unwrap().to_string();
    let txt2: String = reply_chunks(&h.sent_frames(), &sid2).into_iter().map(|(t, _)| t).collect();
    assert!(txt2.contains("resumed after path a"), "got {txt2}");
    let spawns: Vec<_> = read_jsonl(&drv.stub_log).into_iter().filter(|e| e["k"] == "spawn").collect();
    assert_eq!(spawns.len(), 2);
    let argv2: Vec<&str> = spawns[1]["argv"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(argv2.windows(2).any(|w| w == ["--resume", "cid-e2e-a"]), "missing --resume: {argv2:?}");
    stop_driver(drv).await;
    h.shutdown().await;
}

#[tokio::test]
async fn crown_cancel_path_b_standalone_key_press_and_scroll_end_to_end() {
    let (h, env) = (Harness::start("cc-tok-b").await, TempEnv::new("CrownB"));
    let (gate, sig, state_p) = (env.root.join("g"), env.root.join("s"), env.rt.join("openrayneo-remote.json"));
    let plan = json!({"turns": [
        {"events": [
            {"event": "init", "init": {"conversation_id": "cid-e2e-b"}},
            {"event": "step_update", "step_update": {"step_index": 1, "step_type": "tool_call", "tool_info": {"name": "run_command", "parameters": {"CommandLine": "pytest"}}, "status": "running"}},
            {"_wait": gate.to_string_lossy(), "_sig": sig.to_string_lossy()},
            {"event": "result", "result": {"status": "SUCCESS", "response": "never"}}
        ]},
        {"events": [{"event": "result", "result": {"status": "SUCCESS", "response": "resumed after path b"}}]}
    ]});
    let drv = launch_driver(&env, &h, plan, &["run pytest", "next"]).await;

    h.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_WAKE, json!({"rc": 1}));
    let (stub_pid, turn_sid) = wait_until(Duration::from_secs(8), || {
        let p = std::fs::read_to_string(&sig).ok()?.trim().parse::<u32>().ok()?;
        let frames = h.sent_frames();
        let sid = frames.iter().find(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY))?.json.as_ref()?["sid"].as_str()?.to_string();
        let has_tool = reply_chunks(&frames, &sid).iter().any(|(t, f)| !f && t.contains("[run_command: pytest]"));
        let st: Value = serde_json::from_str(&std::fs::read_to_string(&state_p).ok()?).ok()?;
        (has_tool && st["state"] == json!("tool")).then_some((p, sid))
    }).await.expect("tool streamed");

    // Wait past 0.35s post-inference-start grace window.
    tokio::time::sleep(Duration::from_millis(420)).await;
    // Scroll & bulk KEY_PRESS must NOT increment crownClickSequence or cancel!
    h.emit_analytics("analytics_log", json!({"extras": {"action_type": "scroll"}}));
    h.emit_analytics("analytics_log_bulk", json!([{"extras": {"event_name": "KEY_PRESS"}}]));
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(h.coordinator.native_snapshot()["crownClickSequence"], json!(0));
    assert!(pid_alive(stub_pid) && reply_done_count(&h.sent_frames()) == 0);

    // Live KEY_PRESS (and rapid double-click) cancels cleanly and appends ONE "\nCancelled." (isFinal=true)!
    h.emit_analytics("analytics_log", json!({"extras": {"event_name": "KEY_PRESS"}}));
    tokio::time::sleep(Duration::from_millis(30)).await;
    h.emit_analytics("analytics_log", json!({"extras": {"event_name": "KEY_PRESS"}}));

    wait_until(Duration::from_secs(6), || (reply_done_count(&h.sent_frames()) == 1 && !pid_alive(stub_pid)).then_some(()))
        .await.expect("path B cancelled");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(h.coordinator.native_snapshot()["crownClickSequence"], json!(2));
    assert_eq!(reply_done_count(&h.sent_frames()), 1);
    let finals: Vec<_> = reply_chunks(&h.sent_frames(), &turn_sid).into_iter().filter(|(_, f)| *f).collect();
    assert_eq!(finals, vec![("\nCancelled.".into(), true)]);
    wait_until(Duration::from_secs(4), || (read_json(&state_p)["state"] == json!("idle")).then_some(())).await.expect("idle");
    let st = read_json(&state_p);
    assert_eq!((&st["conversation_id"], &st["active_tool"], &st["subagents"]), (&json!("cid-e2e-b"), &json!(""), &json!([])));

    h.emit(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_NEXT_ROUND, json!({"sid": turn_sid}));
    wait_until(Duration::from_secs(8), || (reply_done_count(&h.sent_frames()) == 2).then_some(())).await.expect("resumed turn");
    let spawns: Vec<_> = read_jsonl(&drv.stub_log).into_iter().filter(|e| e["k"] == "spawn").collect();
    let argv2: Vec<&str> = spawns[1]["argv"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    assert!(argv2.windows(2).any(|w| w == ["--resume", "cid-e2e-b"]), "missing --resume: {argv2:?}");
    stop_driver(drv).await;
    h.shutdown().await;
}
