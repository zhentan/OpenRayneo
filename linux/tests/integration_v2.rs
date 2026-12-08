// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end Linux v2 loopback integration tests wiring real `SessionCoordinator`,
//! localhost HTTP server (`127.0.0.1:0`), simulated glasses frames (`FakeTransport`),
//! and real Python desktop-glue scripts (`rayneoctl.py`, `rayneo_voice_agent.py`,
//! `rayneo_hud.py`).

use openrayneo_linux::audio::FakeAudioEngine;
use openrayneo_linux::http::server::{bind_and_serve, ServerHandle};
use openrayneo_linux::protocol::captions::{
    CAPTIONS_TYPE_EXIT, CAPTIONS_TYPE_LAYOUT, CAPTIONS_TYPE_LAYOUT_RESULT, CAPTIONS_TYPE_START,
    CAPTIONS_TYPE_START_RESULT, CAPTIONS_TYPE_TEXT,
};
use openrayneo_linux::protocol::codec::StreamParser;
use openrayneo_linux::protocol::messages::{LAUNCHER_TYPE_ANALYTICS, NATIVE_TYPE_WAKE};
use openrayneo_linux::protocol::native::{
    NATIVE_TYPE_ASR, NATIVE_TYPE_REPLY, NATIVE_TYPE_REPLY_DONE, NATIVE_TYPE_STATE, NATIVE_TYPE_VAD,
};
use openrayneo_linux::protocol::{
    PROTO_CAPTIONS, PROTO_LAUNCHER, PROTO_NATIVE_ASSISTANT,
};
use openrayneo_linux::session::{SessionCoordinator, SessionState};
use openrayneo_linux::transport::FakeTransport;
use openrayneo_linux::types::{now_unix_ms, RemoteMessage};
use serde_json::{json, Value};
use std::io::Write;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

struct V2Harness {
    transport: Arc<FakeTransport>,
    coordinator: Arc<SessionCoordinator>,
    handle: ServerHandle,
    inbound_task: tokio::task::JoinHandle<()>,
    token: String,
}

impl V2Harness {
    async fn start(token: &str) -> Self {
        let transport = Arc::new(FakeTransport::new());
        transport.set_connected(true);
        let audio = Arc::new(FakeAudioEngine::new());
        let coordinator = Arc::new(SessionCoordinator::new(
            transport.clone(),
            audio,
            Duration::from_millis(800),
        ));
        let inbound_task = coordinator.spawn_inbound_loop();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let handle = bind_and_serve(addr, coordinator.clone(), token.to_string())
            .await
            .expect("bind loopback server");
        Self {
            transport,
            coordinator,
            handle,
            inbound_task,
            token: token.to_string(),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.handle.addr)
    }

    fn decode_sent_frames(&self) -> Vec<RemoteMessage> {
        let mut parser = StreamParser::new();
        let mut decoded = Vec::new();
        for frame in self.transport.sent_frames() {
            decoded.extend(parser.feed(&frame));
        }
        decoded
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
        is_ack: false, protocol_id, sequence: 1, flags: 0,
        received_at_ms: now_unix_ms(), received_order: 0, raw_payload: Vec::new(),
        version: Some(1), message_type: Some(message_type), json, audio_data: None,
    }
}

fn glue_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("contrib/desktop-glue")
}

fn resolve_uv() -> PathBuf {
    let is_exec = |p: &Path| {
        std::fs::metadata(p).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
    };
    if let Some(paths) = std::env::var_os("PATH") {
        if let Some(found) = std::env::split_paths(&paths).map(|d| d.join("uv")).find(|p| is_exec(p)) {
            return found;
        }
    }
    let home = std::env::var_os("HOME").map(PathBuf::from);
    [
        Some(PathBuf::from("/home/linuxbrew/.linuxbrew/bin/uv")),
        home.as_ref().map(|h| h.join(".local/bin/uv")),
        home.as_ref().map(|h| h.join(".cargo/bin/uv")),
        Some(PathBuf::from("/usr/local/bin/uv")),
        Some(PathBuf::from("/usr/bin/uv")),
    ]
    .into_iter()
    .flatten()
    .find(|p| is_exec(p))
    .expect("uv binary not found in PATH or standard Linux locations")
}

fn uv_python() -> Command {
    let mut cmd = Command::new(resolve_uv());
    cmd.args(["run", "--no-project", "python"]);
    cmd
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn spawn(mut cmd: Command) -> Self {
        cmd.process_group(0);
        Self(Some(cmd.spawn().expect("spawn child process")))
    }

    async fn wait_output(&mut self, timeout: Duration) -> Output {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let child = self.0.as_mut().expect("child active");
            if child.try_wait().expect("poll child exit").is_some() {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "child did not exit within {timeout:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.0
            .take()
            .expect("child active")
            .wait_with_output()
            .expect("collect child output")
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            if let Ok(pid) = libc::pid_t::try_from(child.id()) {
                if pid > 0 {
                    // SAFETY: child was spawned with process_group(0) and has not been reaped yet.
                    unsafe { libc::kill(-pid, libc::SIGKILL); }
                }
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// Simulates glasses `0x0f` launcher replies for `status`, `settings`, `brightness`,
/// `dashboard`, and `focus_mode` requests.
fn spawn_launcher_responder(transport: Arc<FakeTransport>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen = 0usize;
        for _ in 0..400 {
            let frames = transport.sent_frames();
            if frames.len() > seen {
                let mut parser = StreamParser::new();
                for frame in &frames[seen..] {
                    for msg in parser.feed(frame) {
                        if msg.protocol_id != PROTO_LAUNCHER {
                            continue;
                        }
                        let Some(body) = msg.json.as_ref() else { continue };
                        let cmd = body.get("cmd").and_then(Value::as_str).unwrap_or("");
                        match (msg.message_type, cmd) {
                            (Some(1), "request_general_status") => transport.emit_inbound(inbound_msg(
                                PROTO_LAUNCHER, 1, Some(json!({
                                    "generalStatus": {
                                        "battery": 78, "brightness": 5, "screenStatus": 1,
                                        "focusMode": {
                                            "enabled": 0, "enableGlassClose": 1,
                                            "policy": { "type": 2, "auto": 0, "begin": "09:00", "end": "18:00", "weekday": [0, 1, 2, 3, 4, 5, 6] }
                                        }
                                    }
                                })),
                            )),
                            (Some(4), "request_general_settings") => transport.emit_inbound(inbound_msg(
                                PROTO_LAUNCHER, 4,
                                Some(json!({"generalSettings": {"autoLockTime": 60, "firmwareVersion": "1.0.5.12"}})),
                            )),
                            (Some(2), "brightness_change") => transport.emit_inbound(inbound_msg(
                                PROTO_LAUNCHER, 3, Some(json!({"cmd": "brightness_change", "code": 0})),
                            )),
                            (Some(18), "dashboard_update") => transport.emit_inbound(inbound_msg(
                                PROTO_LAUNCHER, 19, Some(json!({"cmd": "dashboard_update", "code": 0})),
                            )),
                            (Some(2), "focus_mode") => transport.emit_inbound(inbound_msg(
                                PROTO_LAUNCHER, 3, Some(json!({"cmd": "focus_mode", "code": 0})),
                            )),
                            _ => {}
                        }
                    }
                }
                seen = frames.len();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
}

/// Simulates glasses `0x13` 2-step captions handshake (`type=1 -> type=2`, `type=7 -> type=8`)
/// plus `0x0f` status reads for `--watch-agents` battery polling.
fn spawn_captions_and_status_responder(
    transport: Arc<FakeTransport>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen = 0usize;
        for _ in 0..600 {
            let frames = transport.sent_frames();
            if frames.len() > seen {
                let mut parser = StreamParser::new();
                for frame in &frames[seen..] {
                    for msg in parser.feed(frame) {
                        let Some(body) = msg.json.as_ref() else { continue };
                        match (msg.protocol_id, msg.message_type) {
                            (PROTO_CAPTIONS, Some(CAPTIONS_TYPE_START)) => {
                                let sid = body["sid"].as_str().unwrap().to_string();
                                transport.emit_inbound(inbound_msg(
                                    PROTO_CAPTIONS, CAPTIONS_TYPE_START_RESULT, Some(json!({"sid": sid, "code": 1})),
                                ));
                            }
                            (PROTO_CAPTIONS, Some(CAPTIONS_TYPE_LAYOUT)) => {
                                let sid = body["sid"].as_str().unwrap().to_string();
                                transport.emit_inbound(inbound_msg(
                                    PROTO_CAPTIONS, CAPTIONS_TYPE_LAYOUT_RESULT,
                                    Some(json!({"sid": sid, "code": 1, "effective_config": body["config"].clone()})),
                                ));
                            }
                            (PROTO_LAUNCHER, Some(1)) => transport.emit_inbound(inbound_msg(
                                PROTO_LAUNCHER, 1, Some(json!({"generalStatus": {"battery": 84}})),
                            )),
                            _ => {}
                        }
                    }
                }
                seen = frames.len();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
}

#[tokio::test]
async fn v2_loopback_rayneoctl_status_brightness_declutter_and_focus() {
    let h = V2Harness::start("v2-launcher-token").await;
    let responder = spawn_launcher_responder(h.transport.clone());
    let script = glue_dir().join("rayneoctl.py");
    let url = h.base_url();
    let token = h.token.clone();

    let run_cli = |args: Vec<String>| {
        let script = script.clone();
        let url = url.clone();
        let token = token.clone();
        tokio::task::spawn_blocking(move || {
            uv_python()
                .arg(&script)
                .args(["--url", &url, "--token", &token])
                .args(&args)
                .output()
                .expect("spawn rayneoctl.py")
        })
    };

    let status_out = run_cli(vec!["status".into(), "--json".into()]).await.unwrap();
    assert!(
        status_out.status.success(),
        "rayneoctl status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: Value = serde_json::from_slice(&status_out.stdout).expect("status json");
    assert_eq!(status_json["status"]["generalStatus"]["battery"], json!(78));
    assert_eq!(
        status_json["settings"]["generalSettings"]["firmwareVersion"],
        json!("1.0.5.12")
    );

    for cmd in [
        vec!["brightness".into(), "6".into()],
        vec!["declutter".into()],
        vec!["focus".into(), "on".into()],
    ] {
        let out = run_cli(cmd.clone()).await.unwrap();
        assert!(
            out.status.success(),
            "rayneoctl {:?} failed: stderr={}",
            cmd,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    let sent = h.decode_sent_frames();
    let dash = sent
        .iter()
        .find(|m| {
            m.protocol_id == PROTO_LAUNCHER
                && m.message_type == Some(18)
                && m.json.as_ref().and_then(|j| j.get("cmd")) == Some(&json!("dashboard_update"))
        })
        .expect("dashboard_update frame");
    let dash_data_str = dash.json.as_ref().unwrap()["payload"]["data"]
        .as_str()
        .expect("payload.data must be a JSON string");
    let dash_data: Value = serde_json::from_str(dash_data_str).expect("valid dashboard json");
    assert_eq!(dash_data["widgets"], json!([]));
    assert!(dash_data.get("widgets_data").is_none());

    let focus = sent
        .iter()
        .find(|m| {
            m.protocol_id == PROTO_LAUNCHER
                && m.message_type == Some(2)
                && m.json.as_ref().and_then(|j| j.get("cmd")) == Some(&json!("focus_mode"))
        })
        .expect("focus_mode frame");
    assert_eq!(focus.json.as_ref().unwrap()["payload"]["value"], json!(1));
    assert_eq!(focus.json.as_ref().unwrap()["payload"]["mode"], json!(1));
    let focus_policy: Value = serde_json::from_str(
        focus.json.as_ref().unwrap()["payload"]["data"]
            .as_str()
            .expect("focus policy string"),
    )
    .unwrap();
    assert_eq!(focus_policy["type"], json!(1));

    responder.abort();
    h.shutdown().await;
}

#[tokio::test]
async fn v2_loopback_voice_agent_asr_reply_and_next_round() {
    let h = V2Harness::start("v2-voice-token").await;
    h.transport.emit_inbound(inbound_msg(
        PROTO_NATIVE_ASSISTANT,
        NATIVE_TYPE_WAKE,
        Some(json!({"rc": 1})),
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(matches!(h.coordinator.state(), SessionState::NativeWakeReady(_)));

    let dir = glue_dir();
    let url = h.base_url();
    let token = h.token.clone();
    let py_code = r#"
import sys
import rayneo_voice_agent as va

class FakeRecorder:
    def record(self, stop_event):
        return b"\x00\x00" * 320

class FakeTranscriber:
    def transcribe(self, pcm):
        return "check build status"

client = va.VoiceBridgeClient(sys.argv[1], sys.argv[2])
responder = va.AgentResponder(
    [sys.executable, "-c", "import sys; q = sys.stdin.read().strip(); print('HUD_OK:' + q.splitlines()[-1])"],
    timeout_s=10.0,
)
agent = va.VoiceAgent(client, FakeRecorder(), FakeTranscriber(), responder, native_duration=30)
snap = client.get_native_assistant()
assert snap["active"] and snap["wakeID"] and snap["events"], f"expected active wake: {snap}"
assert agent.start_turn(snap["events"][-1]), "start_turn should accept wake event"
agent.wait(timeout=10.0)
print("VOICE_TURN_OK:" + snap["wakeID"])
"#;

    let out = tokio::task::spawn_blocking(move || {
        uv_python()
            .arg("-c")
            .arg(py_code)
            .arg(&url)
            .arg(&token)
            .env("PYTHONPATH", &dir)
            .output()
            .expect("run voice agent loopback driver")
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "voice agent loopback failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("VOICE_TURN_OK:"));

    let sent = h.decode_sent_frames();
    let native_types: Vec<u64> = sent
        .iter()
        .filter(|m| m.protocol_id == PROTO_NATIVE_ASSISTANT)
        .filter_map(|m| m.message_type)
        .collect();
    assert!(native_types.contains(&NATIVE_TYPE_VAD));
    assert!(native_types.contains(&NATIVE_TYPE_ASR));
    assert!(native_types.contains(&NATIVE_TYPE_STATE));
    assert!(native_types.contains(&NATIVE_TYPE_REPLY));
    assert!(native_types.contains(&NATIVE_TYPE_REPLY_DONE));

    let reply = sent
        .iter()
        .find(|m| {
            m.protocol_id == PROTO_NATIVE_ASSISTANT && m.message_type == Some(NATIVE_TYPE_REPLY)
        })
        .expect("0x0d type=32 reply frame");
    let rj = reply.json.as_ref().unwrap();
    let sid = rj["sid"].as_str().unwrap();
    let uuid = rj["uuid"].as_str().unwrap();
    assert_eq!(sid.len(), 32);
    assert_eq!(uuid.len(), 32);
    assert!(uuid.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
    assert_eq!(rj["query"], json!("check build status"));
    assert!(rj["answer"]["text"].as_str().unwrap().contains("HUD_OK:"));
    assert_eq!(rj["answer"]["isFinal"], json!(true));

    // Stale next_round with wrong SID is ignored; matching SID advances once.
    let before = h.coordinator.native_snapshot();
    h.transport.emit_inbound(inbound_msg(
        PROTO_NATIVE_ASSISTANT,
        11,
        Some(json!({"sid": "00000000000000000000000000000000"})),
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(h.coordinator.native_snapshot()["wakeID"], before["wakeID"]);

    h.transport.emit_inbound(inbound_msg(
        PROTO_NATIVE_ASSISTANT,
        11,
        Some(json!({"sid": sid})),
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_ne!(h.coordinator.native_snapshot()["wakeID"], before["wakeID"]);

    h.shutdown().await;
}

#[tokio::test]
async fn v2_loopback_hud_pipe_and_watch_agents_with_crown_dismiss() {
    let h = V2Harness::start("v2-hud-token").await;
    let responder = spawn_captions_and_status_responder(h.transport.clone());
    let script = glue_dir().join("rayneo_hud.py");

    // Part 1: pipe mode sends 2-step start, 20x5 frame, and SID-scoped stop on EOF.
    let url1 = h.base_url();
    let token1 = h.token.clone();
    let script1 = script.clone();
    let pipe_out = tokio::task::spawn_blocking(move || {
        let mut child = uv_python()
            .arg(&script1)
            .args(["--base-url", &url1, "--token", &token1, "--title", "BUILD", "--fps", "3"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rayneo_hud pipe");
        {
            let mut stdin = child.stdin.take().unwrap();
            writeln!(stdin, "step 1 compiling").unwrap();
            std::thread::sleep(Duration::from_millis(450));
            writeln!(stdin, "step 2 tests ok").unwrap();
        }
        child.wait_with_output().unwrap()
    })
    .await
    .unwrap();
    assert!(
        pipe_out.status.success(),
        "rayneo_hud pipe failed: {}",
        String::from_utf8_lossy(&pipe_out.stderr)
    );

    let sent_after_pipe = h.decode_sent_frames();
    let pipe_texts: Vec<&RemoteMessage> = sent_after_pipe
        .iter()
        .filter(|m| m.protocol_id == PROTO_CAPTIONS && m.message_type == Some(CAPTIONS_TYPE_TEXT))
        .collect();
    assert!(!pipe_texts.is_empty(), "expected at least one 0x13 type=5 text frame");
    assert!(sent_after_pipe.iter().any(|m| {
        m.protocol_id == PROTO_CAPTIONS
            && m.message_type == Some(CAPTIONS_TYPE_EXIT)
            && m.json.as_ref().is_some_and(|j| j["reason_code"] == json!(10))
    }));
    assert_eq!(h.coordinator.state(), SessionState::Idle);

    // Part 2: --watch-agents parses mock supervisor + battery, then exits cleanly on Crown click.
    let uv = resolve_uv();
    let uv_quoted = format!("'{}'", uv.to_string_lossy().replace('\'', "'\"'\"'"));
    let mock_sup = format!(
        "{uv_quoted} run --no-project python -c \"print('claude    pid=1234    working generation=2 cwd=/tmp/OpenRayneo')\""
    );
    struct TempDirGuard(PathBuf);
    impl Drop for TempDirGuard { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }
    let watch_rt = TempDirGuard(std::env::temp_dir().join(format!("openrayneo-v2-hud-{}", uuid::Uuid::new_v4())));
    std::fs::create_dir_all(&watch_rt.0).expect("create isolated XDG_RUNTIME_DIR");
    let mut watch_cmd = uv_python();
    watch_cmd
        .arg(&script)
        .args([
            "--base-url", &h.base_url(), "--token", &h.token,
            "--watch-agents", "--interval", "0.15", "--supervisor-cmd", &mock_sup,
        ])
        .env("XDG_RUNTIME_DIR", &watch_rt.0)
        .env_remove("OPENRAYNEO_REMOTE_STATE")
        .env_remove("OPENRAYNEO_HOOKS_STATE")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut watch_child = ChildGuard::spawn(watch_cmd);

    // Wait until the watch-agents board renders onto 0x13 type=5.
    let mut rendered_watch = false;
    for _ in 0..120 {
        let frames = h.decode_sent_frames();
        if frames.iter().any(|m| {
            m.protocol_id == PROTO_CAPTIONS
                && m.message_type == Some(CAPTIONS_TYPE_TEXT)
                && m.json.as_ref().is_some_and(|j| {
                    j["content"]["source_transcript"]
                        .as_str()
                        .is_some_and(|s| s.contains("AGENTS") && s.contains("84%"))
                })
        }) {
            rendered_watch = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(rendered_watch, "watch-agents board with battery 84% did not render");

    // Wait past 300 ms Smart Crown grace, then inject live 0x0f type=76 KEY_PRESS.
    tokio::time::sleep(Duration::from_millis(350)).await;
    h.transport.emit_inbound(inbound_msg(
        PROTO_LAUNCHER,
        LAUNCHER_TYPE_ANALYTICS,
        Some(json!({
            "cmd": "analytics_log",
            "payload": {"data": {"extras": {"event_name": "KEY_PRESS"}}}
        })),
    ));

    let watch_out = watch_child.wait_output(Duration::from_secs(5)).await;
    assert!(
        watch_out.status.success(),
        "rayneo_hud --watch-agents failed: {}",
        String::from_utf8_lossy(&watch_out.stderr)
    );
    assert_eq!(h.coordinator.state(), SessionState::Idle);

    responder.abort();
    h.shutdown().await;
}
