// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! End-to-end integration tests wiring real protocol, FakeTransport,
//! FakeAudioEngine, SessionCoordinator, localhost HTTP server, and
//! Python desktop-glue scripts over live loopback TCP (`127.0.0.1:0`).

use openrayneo_linux::audio::FakeAudioEngine;
use openrayneo_linux::http::server::{bind_and_serve, ServerHandle};
use openrayneo_linux::protocol::codec::StreamParser;
use openrayneo_linux::protocol::messages::{
    LAUNCHER_TYPE_ANALYTICS, PROMPT_TYPE_EXIT, PROMPT_TYPE_START, PROMPT_TYPE_TEXT,
};
use openrayneo_linux::protocol::{
    PROTO_LAUNCHER, PROTO_NATIVE_ASSISTANT, PROTO_NOTIFICATION, PROTO_PROMPT,
};
use openrayneo_linux::session::{SessionCoordinator, SessionState};
use openrayneo_linux::transport::FakeTransport;
use openrayneo_linux::types::{now_unix_ms, AudioEngine, AudioMode, RemoteMessage};
use serde_json::{json, Value};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct TestHarness {
    transport: Arc<FakeTransport>,
    audio: Arc<FakeAudioEngine>,
    coordinator: Arc<SessionCoordinator>,
    handle: ServerHandle,
    inbound_task: tokio::task::JoinHandle<()>,
    token: String,
}

impl TestHarness {
    async fn start(token: &str, connected: bool) -> Self {
        let transport = Arc::new(FakeTransport::new());
        transport.set_connected(connected);
        let audio = Arc::new(FakeAudioEngine::new());
        let coordinator = Arc::new(SessionCoordinator::new(
            transport.clone(),
            audio.clone(),
            Duration::from_millis(800),
        ));
        let inbound_task = coordinator.spawn_inbound_loop();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let handle = bind_and_serve(addr, coordinator.clone(), token.to_string())
            .await
            .expect("bind loopback server");
        Self {
            transport,
            audio,
            coordinator,
            handle,
            inbound_task,
            token: token.to_string(),
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.handle.addr)
    }

    async fn http(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
        with_auth: bool,
    ) -> (u16, Value) {
        let mut stream = TcpStream::connect(self.handle.addr)
            .await
            .expect("connect loopback");
        let payload = body
            .map(|v| serde_json::to_vec(&v).unwrap())
            .unwrap_or_default();
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n",
            self.handle.addr
        );
        if with_auth {
            req.push_str(&format!("Authorization: Bearer {}\r\n", self.token));
        }
        if !payload.is_empty() {
            req.push_str("Content-Type: application/json\r\n");
            req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        if !payload.is_empty() {
            stream.write_all(&payload).await.unwrap();
        }
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("HTTP header separator");
        let head = std::str::from_utf8(&raw[..split]).unwrap();
        let status = head
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let json: Value = serde_json::from_slice(&raw[split + 4..]).unwrap();
        (status, json)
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
        let _ = self.handle.shutdown.send(());
        let _ = self.handle.task.await;
        self.inbound_task.abort();
    }
}

fn inbound_msg(
    protocol_id: u8,
    message_type: u64,
    json: Option<Value>,
    audio: Option<Vec<u8>>,
) -> RemoteMessage {
    RemoteMessage {
        is_ack: false,
        protocol_id,
        sequence: 1,
        flags: 0,
        received_at_ms: now_unix_ms(),
        received_order: 0,
        raw_payload: Vec::new(),
        version: Some(1),
        message_type: Some(message_type),
        json,
        audio_data: audio,
    }
}

fn resolve_uv() -> PathBuf {
    let is_exec = |p: &Path| std::fs::metadata(p).is_ok_and(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0));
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
    .into_iter().flatten().find(|p| is_exec(p))
    .expect("uv binary not found in PATH or standard Linux locations")
}

fn uv_python() -> Command {
    let mut cmd = Command::new(resolve_uv());
    cmd.args(["run", "--no-project", "python"]);
    cmd
}

#[tokio::test]
async fn composed_notification_and_virtual_mic_lifecycle() {
    let h = TestHarness::start("int-token-1", true).await;

    let (status, health) = h.http("GET", "/health", None, false).await;
    assert_eq!(status, 200);
    assert_eq!(health["ok"], json!(true));
    assert_eq!(health["dataChannelReady"], json!(true));
    assert_eq!(health["rfcommConnected"], json!(false));
    assert_eq!(health["transport"], json!("ble"));

    // Spawn auto-responder that reads the outbound 0x17 type=1 sid and replies type=2 code=1.
    let responder_transport = h.transport.clone();
    let responder = tokio::spawn(async move {
        for _ in 0..50 {
            let mut parser = StreamParser::new();
            for frame in responder_transport.sent_frames() {
                for msg in parser.feed(&frame) {
                    if msg.protocol_id == PROTO_PROMPT && msg.message_type == Some(1) {
                        let sid = msg.json.unwrap()["sid"].as_str().unwrap().to_string();
                        responder_transport.emit_inbound(inbound_msg(
                            PROTO_PROMPT,
                            2,
                            Some(json!({"sid": sid, "code": 1})),
                            None,
                        ));
                        return sid;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("did not observe outbound 0x17 type=1 start frame");
    });

    let (status, started) = h
        .http(
            "POST",
            "/v1/virtual-mic/start",
            Some(json!({"duration": 60})),
            true,
        )
        .await;
    let sid = responder.await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(started["running"], json!(true));
    assert_eq!(started["sid"], json!(sid));
    assert_eq!(h.audio.active_mode(), Some(AudioMode::Dual48k));

    // Stream two Opus packets and fire a mid-capture 0x15 notification.
    h.transport.emit_inbound(inbound_msg(
        PROTO_PROMPT,
        4,
        Some(json!({"sid": sid, "seq": 1})),
        Some(vec![0xAA; 240]),
    ));
    h.transport.emit_inbound(inbound_msg(
        PROTO_PROMPT,
        4,
        Some(json!({"sid": sid, "seq": 2})),
        Some(vec![0xBB; 240]),
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(h.audio.pushed_packets().len(), 2);

    let (status, notif) = h
        .http(
            "POST",
            "/v1/notifications",
            Some(json!({"title": "Build", "body": "All green"})),
            true,
        )
        .await;
    assert_eq!(status, 202);
    assert_eq!(notif, json!({"ok": true, "sent": "notification"}));

    let (status, stopped) = h.http("POST", "/v1/virtual-mic/stop", Some(json!({})), true).await;
    assert_eq!(status, 200);
    assert_eq!(stopped["running"], json!(false));
    assert_eq!(h.audio.active_mode(), None);

    let sent = h.decode_sent_frames();
    assert!(sent
        .iter()
        .any(|m| m.protocol_id == PROTO_NOTIFICATION && m.message_type == Some(2)));
    assert!(sent
        .iter()
        .any(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(3)));

    h.shutdown().await;
}

#[tokio::test]
async fn composed_native_crown_and_connection_lost_reset() {
    let h = TestHarness::start("int-token-2", true).await;

    h.transport.emit_inbound(inbound_msg(
        PROTO_NATIVE_ASSISTANT,
        1,
        Some(json!({"rc": 3, "mode": 1, "linkType": 1})),
        None,
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;

    let (status, snap) = h.http("GET", "/v1/assistant/native", None, true).await;
    assert_eq!(status, 200);
    assert_eq!(snap["active"], json!(true));
    assert_eq!(snap["sequence"], json!(1));
    let wake_id = snap["wakeID"].as_str().expect("wakeID present").to_string();

    let (status, cap) = h
        .http(
            "POST",
            "/v1/assistant/native/start",
            Some(json!({"wakeID": wake_id, "duration": 60})),
            true,
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(cap["capturing"], json!(true));
    assert_eq!(h.audio.active_mode(), Some(AudioMode::Mono48k));

    h.transport.emit_inbound(inbound_msg(
        PROTO_NATIVE_ASSISTANT,
        3,
        None,
        Some(vec![0xCC; 80]),
    ));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(h.audio.pushed_packets().len(), 1);

    // Drop link -> coordinator immediately stops audio, resets native state, and rejects 0x15 with 503.
    h.transport.set_connected(false);
    h.transport.emit_connection_lost("ble link dropped");
    tokio::time::sleep(Duration::from_millis(40)).await;

    assert!(h.audio.stop_count() >= 1);
    assert_eq!(h.audio.active_mode(), None);
    let (status, after) = h.http("GET", "/v1/assistant/native", None, true).await;
    assert_eq!(status, 200);
    assert_eq!(after["active"], json!(false));
    assert_eq!(after["capturing"], json!(false));

    let (status, _) = h
        .http(
            "POST",
            "/v1/notifications",
            Some(json!({"title": "Ping", "body": "Offline"})),
            true,
        )
        .await;
    assert_eq!(status, 503);

    h.shutdown().await;
}

#[tokio::test]
async fn composed_rust_to_python_desktop_glue_loopback() {
    let primary = TestHarness::start("primary-secret", true).await;
    let fallback = TestHarness::start("fallback-secret", true).await;

    // Auto-accept 0x17 virtual-mic start on primary so Python BridgeClient.start_virtual_mic succeeds.
    let p_transport = primary.transport.clone();
    let auto_accept = tokio::spawn(async move {
        let mut replied = false;
        for _ in 0..200 {
            if !replied {
                let mut parser = StreamParser::new();
                for frame in p_transport.sent_frames() {
                    for msg in parser.feed(&frame) {
                        if msg.protocol_id == PROTO_PROMPT && msg.message_type == Some(1) {
                            let sid = msg.json.unwrap()["sid"].as_str().unwrap().to_string();
                            p_transport.emit_inbound(inbound_msg(
                                PROTO_PROMPT,
                                2,
                                Some(json!({"sid": sid, "code": 1})),
                                None,
                            ));
                            replied = true;
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    // Inject a Crown wake deterministically once Python signals CrownPoller's baseline poll_once().
    let ready_file = std::env::temp_dir().join(format!(
        "openrayneo-bridge-ready-{}-{}", std::process::id(), now_unix_ms()
    ));
    let _ = std::fs::remove_file(&ready_file);
    let (wake_transport, ready_wake) = (primary.transport.clone(), ready_file.clone());
    let wake_injector = tokio::spawn(async move {
        for _ in 0..1500 {
            if ready_wake.exists() {
                wake_transport.emit_inbound(inbound_msg(
                    PROTO_NATIVE_ASSISTANT, 1, Some(json!({"rc": 3, "mode": 1, "linkType": 1})), None,
                ));
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    let glue_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("contrib/desktop-glue");
    let primary_url = primary.base_url();
    let fallback_url = fallback.base_url();

    // Step 1: test local notify, virtual-mic start/stop, and CrownPoller against live Rust server.
    let script_online = r#"
import sys, time
sys.path.insert(0, sys.argv[1])
import rayneo_notify as rn
import rayneo_dictate as rd

p_url, p_tok, f_url, f_tok, ready_path = sys.argv[2:7]
route = rn.route_notification(
    "Rust-Py", "Local route OK",
    mode="toast",
    primary_url=p_url, primary_token=p_tok,
    fallback_url=f_url, fallback_token=f_tok,
)
assert route == "local", f"expected local, got {route}"

client = rd.BridgeClient(base_url=p_url, token=p_tok, timeout_s=3.0)
started = client.start_virtual_mic(duration=60, sid="e2e-vm-sid-1")
assert started["running"] is True and started["sid"] == "e2e-vm-sid-1", started
try:
    client.stop_virtual_mic("stale-sid")
    raise AssertionError("stale sid stop should have returned 409")
except rd.BridgeHTTPError as err:
    assert err.status == 409, err
stopped = client.stop_virtual_mic("e2e-vm-sid-1")
assert stopped["running"] is False, stopped

wakes = []
poller = rd.CrownPoller(client, on_wake=lambda snap: wakes.append(snap))
poller.poll_once()  # baseline
open(ready_path, "w", encoding="utf-8").close()
deadline = time.monotonic() + 3.0
while not wakes and time.monotonic() < deadline:
    time.sleep(0.05)
    poller.poll_once()
assert len(wakes) == 1, f"expected 1 wake, got {wakes}"
wid = wakes[0]["wakeID"]
cap = client.start_native_assistant(wid, duration=60)
assert cap["capturing"] is True and cap["captureID"] == wid, cap
end = client.stop_native_assistant(wid)
assert end["capturing"] is False, end
print("ONLINE_OK")
"#;

    let (glue_dir_1, p_url_1, f_url_1, ready_py) =
        (glue_dir.clone(), primary_url.clone(), fallback_url.clone(), ready_file.clone());
    let out1 = tokio::task::spawn_blocking(move || {
        uv_python()
            .args(["-c", script_online]).arg(&glue_dir_1)
            .args([&p_url_1, "primary-secret", &f_url_1, "fallback-secret"]).arg(&ready_py)
            .output().expect("spawn uv python online")
    })
    .await.unwrap();
    wake_injector.abort();
    let _ = std::fs::remove_file(&ready_file);
    assert!(
        out1.status.success(),
        "Python online glue test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out1.stdout), String::from_utf8_lossy(&out1.stderr)
    );
    assert!(String::from_utf8_lossy(&out1.stdout).contains("ONLINE_OK"));

    // Step 2: disconnect primary and confirm rayneo_notify falls back to fallback bridge.
    primary.transport.set_connected(false);
    let script_fallback = r#"
import sys
sys.path.insert(0, sys.argv[1])
import rayneo_notify as rn

p_url, p_tok, f_url, f_tok = sys.argv[2:6]
route = rn.route_notification(
    "Rust-Py", "Mac tunnel fallback OK",
    mode="toast",
    primary_url=p_url, primary_token=p_tok,
    fallback_url=f_url, fallback_token=f_tok,
)
assert route == "fallback", f"expected fallback, got {route}"
print("FALLBACK_OK")
"#;

    let out2 = tokio::task::spawn_blocking(move || {
        uv_python()
            .args(["-c", script_fallback]).arg(&glue_dir)
            .args([&primary_url, "primary-secret", &fallback_url, "fallback-secret"])
            .output().expect("spawn uv python fallback")
    })
    .await.unwrap();
    assert!(
        out2.status.success(),
        "Python fallback glue test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out2.stdout), String::from_utf8_lossy(&out2.stderr)
    );
    assert!(String::from_utf8_lossy(&out2.stdout).contains("FALLBACK_OK"));

    assert!(fallback
        .decode_sent_frames()
        .iter()
        .any(|m| m.protocol_id == PROTO_NOTIFICATION && m.message_type == Some(2)));
    assert!(!primary.audio.status().running);

    auto_accept.abort();
    let _ = wake_injector.await;
    primary.shutdown().await;
    fallback.shutdown().await;
}

#[tokio::test]
async fn composed_prompt_alert_crown_dismiss_and_loopback_notify() {
    let h = TestHarness::start("prompt-secret", true).await;
    let transport = h.transport.clone();
    let auto_accept = tokio::spawn(async move {
        let mut replied = false;
        for _ in 0..300 {
            if !replied {
                let mut parser = StreamParser::new();
                for frame in transport.sent_frames() {
                    for msg in parser.feed(&frame) {
                        if msg.protocol_id == PROTO_PROMPT
                            && msg.message_type == Some(PROMPT_TYPE_START)
                        {
                            let sid = msg.json.unwrap()["sid"].as_str().unwrap().to_string();
                            transport.emit_inbound(inbound_msg(
                                PROTO_PROMPT,
                                2,
                                Some(json!({"sid": sid, "code": 1})),
                                None,
                            ));
                            replied = true;
                        }
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    });

    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("contrib/desktop-glue/rayneo_notify.py");
    let url = h.base_url();
    let out = tokio::task::spawn_blocking(move || {
        uv_python()
            .arg(&script)
            .args(["--primary-url", &url, "--primary-token", "prompt-secret", "PromptTitle", "PromptBody"])
            .env_remove("OPENRAYNEO_FALLBACK_URL")
            .env_remove("OPENRAYNEO_NOTIFY_MODE")
            .env_remove("OPENRAYNEO_NOTIFY_DURATION_MS")
            .output()
            .expect("spawn rayneo_notify.py")
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "rayneo_notify.py failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).starts_with("local"),
        "expected local route, got: {}",
        String::from_utf8_lossy(&out.stdout)
    );

    let sent = h.decode_sent_frames();
    let text_msg = sent
        .iter()
        .find(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(PROMPT_TYPE_TEXT))
        .expect("expected 0x17 type=5 text frame");
    let text_json = text_msg.json.as_ref().unwrap();
    let sid = text_json["sid"].as_str().unwrap().to_string();
    assert_eq!(text_json["content"]["source_transcript"], json!("PromptTitle"));
    assert_eq!(text_json["content"]["target_translation"], json!("PromptBody"));
    assert_eq!(h.coordinator.state(), SessionState::PromptAlert(sid.clone()));

    tokio::time::sleep(Duration::from_millis(350)).await;
    h.transport.emit_inbound(inbound_msg(
        PROTO_LAUNCHER,
        LAUNCHER_TYPE_ANALYTICS,
        Some(json!({
            "cmd": "analytics_log",
            "payload": {"data": {"extras": {"event_name": "KEY_PRESS"}}}
        })),
        None,
    ));

    let mut dismissed = false;
    for _ in 0..50 {
        let frames = h.decode_sent_frames();
        let has_exit = frames.iter().any(|m| {
            m.protocol_id == PROTO_PROMPT
                && m.message_type == Some(PROMPT_TYPE_EXIT)
                && m.json.as_ref().is_some_and(|j| {
                    j["sid"] == json!(sid) && j["reason_code"] == json!(2)
                })
        });
        if has_exit && h.coordinator.state() == SessionState::Idle {
            dismissed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(dismissed, "prompt alert was not dismissed back to Idle after KEY_PRESS");

    auto_accept.abort();
    h.shutdown().await;
}
