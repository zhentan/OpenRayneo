// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `PromptAlert` lifecycle, crown dismissal, preemption, and `0x17` text routes.

use super::tests::{start_vm, wake};
use super::*;
use crate::http::test_support::{inbound, TestAudio, TestTransport};
use crate::protocol::{
    PROTO_LAUNCHER as LN, PROTO_NATIVE_ASSISTANT as NA, PROTO_NOTIFICATION as NT,
    PROTO_PROMPT as PR,
};
use crate::types::{AudioMode, InboundEvent};
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;

fn alert_harness(
    accept_ms: u64,
    grace_ms: u64,
    scale_ms: u64,
) -> (Arc<SessionCoordinator>, Arc<TestTransport>, Arc<TestAudio>) {
    let t = TestTransport::new(true);
    let a = TestAudio::new();
    let c = SessionCoordinator::new(t.clone(), a.clone(), Duration::from_millis(accept_ms))
        .with_duration_unit(Duration::from_millis(10))
        .with_crown_grace(Duration::from_millis(grace_ms))
        .with_prompt_duration_scale(Duration::from_millis(scale_ms));
    (Arc::new(c), t, a)
}

async fn open_alert(
    c: &Arc<SessionCoordinator>,
    t: &TestTransport,
    title: &str,
    body: &str,
    duration_ms: Option<u64>,
) -> String {
    let task = tokio::spawn({
        let c = c.clone();
        let title = title.to_string();
        let body = body.to_string();
        async move {
            c.post_prompt_notification(&title, &body, duration_ms, &Map::new())
                .await
        }
    });
    let start = t.wait_frame(PR, 1).await;
    let sid = start.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": sid, "code": 1})), None));
    let outcome = task.await.unwrap().unwrap();
    assert_eq!(
        outcome,
        NotificationOutcome::Prompt {
            sid: sid.clone(),
            duration_ms: duration_ms.unwrap_or(DEFAULT_PROMPT_ALERT_MS),
            updated: false,
        }
    );
    sid
}

fn crown_event(cmd: &str, data: Value) -> InboundEvent {
    inbound(
        LN,
        76,
        Some(json!({
            "cmd": cmd,
            "payload": { "data": data.to_string() },
        })),
        None,
    )
}

async fn wait_for_idle(c: &SessionCoordinator) {
    for _ in 0..200 {
        if c.state() == SessionState::Idle {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("session stayed in {:?}", c.state());
}

#[tokio::test]
async fn prompt_alert_opens_displays_text_and_auto_closes_after_duration() {
    let (c, t, a) = alert_harness(1000, 40, 10);
    let sid = open_alert(&c, &t, "Build", "All tests passed", None).await;
    assert_eq!(c.state(), SessionState::PromptAlert(sid.clone()));
    assert_eq!((a.mode(), a.stops()), (None, 0));

    let text = t.wait_frame(PR, 5).await.json.unwrap();
    assert_eq!(text["sid"], json!(sid));
    assert_eq!(text["mode"], json!(4));
    assert_eq!(text["status"], json!(1));
    assert_eq!(text["content"]["source_transcript"], json!("Build"));
    assert_eq!(
        text["content"]["target_translation"],
        json!("All tests passed")
    );

    // Inbound 0x17 type=4 Opus packets must be discarded without touching PipeWire.
    c.handle_inbound(inbound(PR, 4, None, Some(vec![0xfc, 1, 2])));
    assert!(a.packets().is_empty());
    assert_eq!((a.mode(), a.stops()), (None, 0));

    // Auto-closes after scaled 15_000 ms (150 ms) with 0x17 type=3 reason_code=2.
    let exit = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!((exit["sid"].clone(), exit["reason_code"].clone()), (json!(sid), json!(2)));
    wait_for_idle(&c).await;
}

#[tokio::test]
async fn prompt_alert_updates_in_place_and_resets_timer_without_reopen() {
    // Scale 50 ms / sec: 2_000 ms = 100 ms, 3_000 ms = 150 ms.
    let (c, t, _a) = alert_harness(1000, 20, 50);
    let sid = open_alert(&c, &t, "First", "Original", Some(2_000)).await;
    tokio::time::sleep(Duration::from_millis(60)).await;

    let outcome = c
        .post_prompt_notification("Second", "Updated", Some(3_000), &Map::new())
        .await
        .unwrap();
    assert_eq!(
        outcome,
        NotificationOutcome::Prompt {
            sid: sid.clone(),
            duration_ms: 3_000,
            updated: true,
        }
    );

    let frames = t.frames();
    let starts: Vec<_> = frames
        .iter()
        .filter(|m| m.protocol_id == PR && m.message_type == Some(1))
        .collect();
    let texts: Vec<_> = frames
        .iter()
        .filter(|m| m.protocol_id == PR && m.message_type == Some(5))
        .collect();
    assert_eq!(starts.len(), 1, "in-place update must not reopen 0x17");
    assert_eq!(texts.len(), 2);
    assert_eq!(
        texts[1].json.as_ref().unwrap()["content"]["source_transcript"],
        json!("Second")
    );

    // Past original 100 ms lifetime (60 + 70 = 130 ms), still open because timer reset to 150 ms.
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(c.state(), SessionState::PromptAlert(sid.clone()));

    let exit = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!((exit["sid"].clone(), exit["reason_code"].clone()), (json!(sid), json!(2)));
    wait_for_idle(&c).await;
}

#[tokio::test]
async fn prompt_alert_dismisses_on_crown_click_and_scroll_after_grace_and_ignores_bulk() {
    let (c, t, _a) = alert_harness(1000, 80, 100);
    let sid1 = open_alert(&c, &t, "Alert 1", "Click me", Some(10_000)).await;

    // During 80 ms grace: KEY_PRESS is ignored.
    c.handle_inbound(crown_event(
        "analytics_log",
        json!({"extras": {"event_name": "KEY_PRESS"}}),
    ));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(c.state(), SessionState::PromptAlert(sid1.clone()));

    // Wait past grace; historical analytics_log_bulk must still be ignored.
    tokio::time::sleep(Duration::from_millis(80)).await;
    c.handle_inbound(crown_event(
        "analytics_log_bulk",
        json!([
            {"extras": {"event_name": "KEY_PRESS"}},
            {"extras": {"action_type": "scroll"}}
        ]),
    ));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(c.state(), SessionState::PromptAlert(sid1.clone()));

    // Live KEY_PRESS after grace dismisses immediately.
    c.handle_inbound(crown_event(
        "analytics_log",
        json!({"extras": {"event_name": "KEY_PRESS"}}),
    ));
    let exit1 = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!((exit1["sid"].clone(), exit1["reason_code"].clone()), (json!(sid1), json!(2)));
    wait_for_idle(&c).await;

    // Second alert dismissed by live scroll after grace.
    t.clear();
    let sid2 = open_alert(&c, &t, "Alert 2", "Scroll me", Some(10_000)).await;
    tokio::time::sleep(Duration::from_millis(95)).await;
    c.handle_inbound(crown_event(
        "analytics_log",
        json!({"extras": {"action_type": "scroll"}}),
    ));
    let exit2 = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!((exit2["sid"].clone(), exit2["reason_code"].clone()), (json!(sid2), json!(2)));
    wait_for_idle(&c).await;

    // Third alert: in-place update must NOT re-arm the grace window.
    t.clear();
    let sid3 = open_alert(&c, &t, "Alert 3", "First", Some(10_000)).await;
    tokio::time::sleep(Duration::from_millis(95)).await;
    let updated = c
        .post_prompt_notification("Alert 3", "Updated", Some(10_000), &Map::new())
        .await
        .unwrap();
    assert!(matches!(updated, NotificationOutcome::Prompt { updated: true, .. }));
    c.handle_inbound(crown_event(
        "analytics_log",
        json!({"extras": {"event_name": "KEY_PRESS"}}),
    ));
    let exit3 = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!((exit3["sid"].clone(), exit3["reason_code"].clone()), (json!(sid3), json!(2)));
    wait_for_idle(&c).await;
}

#[tokio::test]
async fn prompt_alert_handles_glasses_exit_disconnect_and_shutdown() {
    let (c, t, _a) = alert_harness(1000, 40, 100);
    let sid1 = open_alert(&c, &t, "A", "B", Some(10_000)).await;
    c.handle_inbound(inbound(PR, 3, Some(json!({"sid": "other"})), None));
    assert_eq!(c.state(), SessionState::PromptAlert(sid1.clone()));
    c.handle_inbound(inbound(PR, 3, Some(json!({"sid": sid1})), None));
    assert_eq!(c.state(), SessionState::Idle);
    assert!(
        !t.frames().iter().any(|m| m.protocol_id == PR && m.message_type == Some(3)),
        "glasses-side exit must not echo type=3"
    );

    t.clear();
    let sid2 = open_alert(&c, &t, "A", "B", Some(10_000)).await;
    assert_eq!(c.state(), SessionState::PromptAlert(sid2));
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "ble dropped".into() });
    assert_eq!(c.state(), SessionState::Idle);
    assert!(!t.frames().iter().any(|m| m.protocol_id == PR && m.message_type == Some(3)));
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });

    t.clear();
    let sid3 = open_alert(&c, &t, "A", "B", Some(10_000)).await;
    c.shutdown().await;
    assert_eq!(c.state(), SessionState::Idle);
    let exit = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!((exit["sid"].clone(), exit["reason_code"].clone()), (json!(sid3), json!(2)));
}

#[tokio::test]
async fn prompt_alert_falls_back_to_0x15_when_busy_rejected_timed_out_or_mid_open() {
    let (c, t, _a) = alert_harness(60, 40, 100);

    // 1. Busy in VirtualMic.
    let vm_sid = start_vm(&c, &t).await;
    t.clear();
    let res = c
        .post_prompt_notification("VM", "Busy", None, &Map::new())
        .await
        .unwrap();
    assert!(matches!(res, NotificationOutcome::ToastFallback { .. }));
    assert!(t.frames().iter().any(|m| m.protocol_id == NT && m.message_type == Some(2)));
    assert_eq!(c.state(), SessionState::VirtualMic(vm_sid));
    c.stop_virtual_mic().await;

    // 2. Busy in NativeWakeReady & NativeCapturing.
    let wid = wake(&c, 1);
    t.clear();
    let res = c
        .post_prompt_notification("Wake", "Busy", None, &Map::new())
        .await
        .unwrap();
    assert!(matches!(res, NotificationOutcome::ToastFallback { .. }));
    assert_eq!(c.state(), SessionState::NativeWakeReady(wid.clone()));
    c.start_native(Some(&wid), None).await.unwrap();
    t.clear();
    let res = c
        .post_prompt_notification("Cap", "Busy", None, &Map::new())
        .await
        .unwrap();
    assert!(matches!(res, NotificationOutcome::ToastFallback { .. }));
    assert_eq!(c.state(), SessionState::NativeCapturing(wid));
    c.stop_native(None).await.unwrap();
    c.handle_inbound(inbound(NA, 8, None, None));
    assert_eq!(c.state(), SessionState::Idle);

    // 3. Mid-handshake PromptAlert (accepted == false) -> second falls back to 0x15.
    let (c_slow, t_slow, _a_slow) = alert_harness(1000, 40, 100);
    let first = tokio::spawn({
        let c = c_slow.clone();
        async move {
            c.post_prompt_notification("First", "Opening", None, &Map::new())
                .await
        }
    });
    let first_sid = t_slow.wait_frame(PR, 1).await.json.unwrap()["sid"]
        .as_str()
        .unwrap()
        .to_string();
    let second = c_slow
        .post_prompt_notification("Second", "Mid-open", None, &Map::new())
        .await
        .unwrap();
    assert!(matches!(second, NotificationOutcome::ToastFallback { .. }));
    assert!(t_slow.frames().iter().any(|m| m.protocol_id == NT && m.message_type == Some(2)));
    c_slow.handle_inbound(inbound(PR, 2, Some(json!({"sid": first_sid, "code": 1})), None));
    assert!(matches!(
        first.await.unwrap().unwrap(),
        NotificationOutcome::Prompt { .. }
    ));
    assert!(c_slow.stop_prompt_alert().await);

    // 4. Glasses reject type=2 code=2 -> fallback 0x15 + Idle.
    t_slow.clear();
    let mut src = Map::new();
    src.insert("appName".into(), json!("CustomApp"));
    let rej_task = tokio::spawn({
        let c = c_slow.clone();
        async move {
            c.post_prompt_notification("Rej", "Body", None, &src).await
        }
    });
    let rej_sid = t_slow.wait_frame(PR, 1).await.json.unwrap()["sid"]
        .as_str()
        .unwrap()
        .to_string();
    c_slow.handle_inbound(inbound(PR, 2, Some(json!({"sid": rej_sid, "code": 2})), None));
    assert!(matches!(
        rej_task.await.unwrap().unwrap(),
        NotificationOutcome::ToastFallback { .. }
    ));
    let toast = t_slow.wait_frame(NT, 2).await.json.unwrap();
    assert_eq!((toast["appName"].clone(), toast["content"].clone()), (json!("CustomApp"), json!("Body")));
    assert_eq!(c_slow.state(), SessionState::Idle);

    // 5. Accept wait timeout (capped at prompt_accept_timeout.min(2500ms)) -> cleanup type=3 + 0x15 + Idle.
    t.clear();
    let res = c
        .post_prompt_notification("Timeout", "Fallback", None, &Map::new())
        .await
        .unwrap();
    assert!(matches!(res, NotificationOutcome::ToastFallback { .. }));
    let timed_sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].clone();
    assert_eq!(t.wait_frame(PR, 3).await.json.unwrap()["sid"], timed_sid);
    assert_eq!(t.wait_frame(NT, 2).await.json.unwrap()["title"], json!("Timeout"));
    assert_eq!(c.state(), SessionState::Idle);

    let capped = SessionCoordinator::new(t.clone(), TestAudio::new(), Duration::from_secs(10));
    assert_eq!(capped.prompt_accept_wait(), Duration::from_millis(2500));
}

#[tokio::test]
async fn virtual_mic_and_native_wake_preempt_active_prompt_alert() {
    let (c, t, a) = alert_harness(1000, 40, 50);

    // 1. start_virtual_mic preempts active PromptAlert (sends 0x17 type=3, never 409).
    let alert_sid = open_alert(&c, &t, "Alert", "Preempt me", Some(10_000)).await;
    t.clear();
    let vm_task = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(None, None).await }
    });
    let exit = t.wait_frame(PR, 3).await.json.unwrap();
    assert_eq!(exit["sid"], json!(alert_sid));
    let start = t.wait_frame(PR, 1).await.json.unwrap();
    let vm_sid = start["sid"].as_str().unwrap().to_string();
    assert_ne!(vm_sid, alert_sid);
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": vm_sid, "code": 1})), None));
    let vm = vm_task.await.unwrap().unwrap();
    assert_eq!((vm["running"].clone(), vm["sid"].clone()), (json!(true), json!(vm_sid)));
    assert_eq!(
        (c.state(), a.mode()),
        (SessionState::VirtualMic(vm_sid), Some(AudioMode::Dual48k))
    );
    c.stop_virtual_mic().await;

    // 2. Inbound 0x0d wake cancels PromptAlert timer locally (no stray type=3) & enters NativeWakeReady.
    t.clear();
    let _alert_sid2 = open_alert(&c, &t, "Alert 2", "Short", Some(1_000)).await;
    t.clear();
    let wid = wake(&c, 1);
    assert_eq!(c.state(), SessionState::NativeWakeReady(wid.clone()));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(c.state(), SessionState::NativeWakeReady(wid));
    assert!(
        !t.frames().iter().any(|m| m.protocol_id == PR && m.message_type == Some(3)),
        "0x0d wake preemption must not send stray 0x17 type=3"
    );
}

#[tokio::test]
async fn prompt_alert_validates_duration_bounds() {
    let (c, t, _a) = alert_harness(1000, 40, 100);
    for invalid in [0, 999, 60_001] {
        let err = c
            .post_prompt_notification("T", "B", Some(invalid), &Map::new())
            .await
            .unwrap_err();
        assert_eq!(err.status, 400);
    }
    assert!(t.raw_frames().is_empty());
    assert_eq!(c.state(), SessionState::Idle);
}

#[tokio::test]
async fn direct_prompt_text_and_clear_work_on_active_0x17_session() {
    let (c, t, _a) = alert_harness(1000, 40, 50);

    // Rejected when Idle or NativeWakeReady.
    assert_eq!(
        c.send_prompt_text(None, "hi", None, true, None)
            .await
            .unwrap_err()
            .status,
        409
    );
    assert_eq!(c.clear_prompt_text(None).await.unwrap_err().status, 409);
    let _wid = wake(&c, 1);
    assert_eq!(
        c.send_prompt_text(None, "hi", None, true, None)
            .await
            .unwrap_err()
            .status,
        409
    );
    c.handle_inbound(inbound(NA, 8, None, None));

    // Works on active VirtualMic and honors clear_after_ms.
    let vm_sid = start_vm(&c, &t).await;
    t.clear();
    assert_eq!(
        c.send_prompt_text(Some("wrong"), "hi", None, true, None)
            .await
            .unwrap_err()
            .status,
        409
    );
    assert_eq!(
        c.clear_prompt_text(Some("wrong")).await.unwrap_err().status,
        409
    );
    assert_eq!(
        c.send_prompt_text(None, "", None, true, None)
            .await
            .unwrap_err()
            .status,
        400
    );
    assert_eq!(
        c.send_prompt_text(None, "hi", None, true, Some(600_001))
            .await
            .unwrap_err()
            .status,
        400
    );

    let sent = c
        .send_prompt_text(Some(&vm_sid), "Hello", Some("World"), false, Some(1_000))
        .await
        .unwrap();
    assert_eq!(
        (sent["sid"].clone(), sent["sent"].clone(), sent["clear_after_ms"].clone()),
        (json!(vm_sid), json!("text"), json!(1_000))
    );
    let text_msg = t.wait_frame(PR, 5).await.json.unwrap();
    assert_eq!(
        (
            text_msg["status"].clone(),
            text_msg["content"]["source_transcript"].clone(),
            text_msg["content"]["target_translation"].clone(),
        ),
        (json!(0), json!("Hello"), json!("World"))
    );

    t.clear();
    let clear_msg = t.wait_frame(PR, 5).await.json.unwrap();
    assert_eq!(clear_msg["content"]["source_transcript"], json!("\u{3000}"));
    assert_eq!(c.state(), SessionState::VirtualMic(vm_sid.clone()));

    t.clear();
    let cleared = c.clear_prompt_text(None).await.unwrap();
    assert_eq!(
        (cleared["sid"].clone(), cleared["sent"].clone(), cleared["session_kept"].clone()),
        (json!(vm_sid), json!("clear"), json!(true))
    );
    assert_eq!(t.wait_frame(PR, 5).await.json.unwrap()["content"]["source_transcript"], json!("\u{3000}"));
    assert_eq!(c.state(), SessionState::VirtualMic(vm_sid));

    // Replacing a pending clear_after_ms timer with clear_after_ms=0 cancels the prior timer.
    c.send_prompt_text(None, "First", None, false, Some(1_000))
        .await
        .unwrap();
    c.send_prompt_text(None, "Keep", None, true, Some(0))
        .await
        .unwrap();
    t.clear();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !t.frames().iter().any(|m| m.protocol_id == PR && m.message_type == Some(5)),
        "cancelled clear timer must not emit clear frame"
    );
    c.stop_virtual_mic().await;

    // Works on active PromptAlert as well, and stop cancels pending clear_after_ms timer.
    let alert_sid = open_alert(&c, &t, "Initial", "Body", Some(20_000)).await;
    t.clear();
    let updated = c
        .send_prompt_text(None, "Direct", None, true, Some(1_000))
        .await
        .unwrap();
    assert_eq!((updated["sid"].clone(), updated["clear_after_ms"].clone()), (json!(alert_sid), json!(1_000)));
    let direct_msg = t.wait_frame(PR, 5).await.json.unwrap();
    assert_eq!(direct_msg["status"], json!(1));
    assert_eq!(direct_msg["content"]["source_transcript"], json!("Direct"));

    let cleared = c.clear_prompt_text(Some(&alert_sid)).await.unwrap();
    assert_eq!(cleared["session_kept"], json!(true));
    assert!(c.stop_prompt_alert().await);
    assert!(!c.stop_prompt_alert().await);
    assert_eq!(c.state(), SessionState::Idle);
    t.clear();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!t.frames().iter().any(|m| m.protocol_id == PR && m.message_type == Some(5)));
}

#[tokio::test]
async fn oversized_prompt_text_413_never_wedges_state_or_drops_clear_timer() {
    let (c, t, _a) = alert_harness(1000, 40, 50);
    let huge = "x".repeat(70_000);
    assert_eq!(
        c.post_prompt_notification(&huge, "b", None, &Map::new()).await.unwrap_err().status,
        413
    );
    assert_eq!(c.state(), SessionState::Idle);
    assert!(t.raw_frames().is_empty());

    // Direct `send_alert_display` failure on initial open must send `0x17 type=3` and reset Idle.
    let gen = {
        let mut inner = c.lock();
        inner.state = SessionState::PromptAlert("oversize-sid".into());
        inner.alert.sid = Some("oversize-sid".into());
        inner.alert.start_sent = true;
        inner.alert.gen += 1;
        inner.alert.gen
    };
    let err = c
        .send_alert_display(Some(("oversize-sid", gen)), &huge, "b", 15_000, &Map::new())
        .await
        .unwrap_err();
    assert_eq!((err.status, c.state()), (413, SessionState::Idle));
    assert_eq!(t.wait_frame(PR, 3).await.json.unwrap()["sid"], json!("oversize-sid"));

    // Oversized in-place update keeps active alert and preserves scheduled `clear_after_ms`.
    t.clear();
    let sid = open_alert(&c, &t, "Init", "Body", Some(20_000)).await;
    c.send_prompt_text(None, "Timed", None, true, Some(1_000)).await.unwrap();
    t.clear();
    assert_eq!(
        c.post_prompt_notification("T", &huge, None, &Map::new()).await.unwrap_err().status,
        413
    );
    assert_eq!(c.state(), SessionState::PromptAlert(sid));
    let clear_msg = t.wait_frame(PR, 5).await.json.unwrap();
    assert_eq!(clear_msg["content"]["source_transcript"], json!("\u{3000}"));
    assert!(c.stop_prompt_alert().await);
}

#[tokio::test]
async fn virtual_mic_preemption_loop_handles_stopping_and_concurrent_prompt_alert() {
    let (c, t, _a) = alert_harness(1000, 40, 50);
    open_alert(&c, &t, "Alert", "Body", Some(10_000)).await;
    t.clear();

    // Stopping `PromptAlert` holds `Stopping` behind gated `0x17 type=3`; `start_virtual_mic`
    // must wait & loop into `VirtualMic` instead of returning `409 Conflict`.
    let gate = t.gate_protocol(PR);
    let stop_task = tokio::spawn({ let c = c.clone(); async move { c.stop_prompt_alert().await } });
    t.wait_frame(PR, 3).await;
    assert_eq!(c.state(), SessionState::Stopping);
    let vm_task = tokio::spawn({ let c = c.clone(); async move { c.start_virtual_mic(None, None).await } });
    tokio::time::sleep(Duration::from_millis(20)).await;
    t.clear_gate();
    gate.add_permits(1);
    assert!(stop_task.await.unwrap());
    let vm_start = t.wait_frame(PR, 1).await.json.unwrap();
    let vm_sid = vm_start["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": vm_sid, "code": 1})), None));
    assert_eq!(vm_task.await.unwrap().unwrap()["sid"], json!(vm_sid));
    c.stop_virtual_mic().await;
}
