// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `0x0f` launcher session RPCs, receive-order barrier,
//! single-flight serialization, unsettled late-reply grace, and shutdown.

use super::*;
use crate::http::test_support::{inbound, TestAudio, TestTransport};
use crate::protocol::launcher::{
    LAUNCHER_TYPE_ASSISTANT_REPLY, LAUNCHER_TYPE_ASSISTANT_SET, LAUNCHER_TYPE_CONFIG_REPLY,
    LAUNCHER_TYPE_CONFIG_SET, LAUNCHER_TYPE_DASHBOARD_REPLY, LAUNCHER_TYPE_DASHBOARD_SET,
    LAUNCHER_TYPE_SETTINGS, LAUNCHER_TYPE_STATE_REPLY, LAUNCHER_TYPE_STATE_SET,
    LAUNCHER_TYPE_STATUS,
};
use crate::protocol::messages::LAUNCHER_TYPE_ANALYTICS;
use crate::protocol::PROTO_LAUNCHER as LN;
use crate::types::{next_receive_order, InboundEvent, RemoteMessage};
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;

fn launcher_harness(
    read_ms: u64,
    cmd_ms: u64,
    grace_ms: u64,
) -> (Arc<SessionCoordinator>, Arc<TestTransport>) {
    let t = TestTransport::new(true);
    let a = TestAudio::new();
    let c = SessionCoordinator::new(t.clone(), a, Duration::from_millis(200))
        .with_launcher_timeouts(Duration::from_millis(read_ms), Duration::from_millis(cmd_ms))
        .with_launcher_stale_grace(Duration::from_millis(grace_ms));
    (Arc::new(c), t)
}

fn launcher_msg(msg_type: u64, body: Value, received_order: u64) -> InboundEvent {
    InboundEvent::RemoteMessage {
        generation: 1,
        message: RemoteMessage {
            is_ack: false,
            protocol_id: LN,
            sequence: 9,
            flags: 1,
            received_at_ms: 1_700_000_000_500,
            received_order,
            raw_payload: Vec::new(),
            version: Some(1),
            message_type: Some(msg_type),
            json: Some(body),
            audio_data: None,
        },
    }
}

async fn wait_frame_count(t: &TestTransport, expected: usize) {
    for _ in 0..400 {
        if t.frames().len() >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("expected {expected} frames, saw {}", t.frames().len());
}

#[tokio::test]
async fn status_and_settings_reads_succeed_update_caches_and_skip_changes() {
    let (c, t) = launcher_harness(500, 300, 300);

    // Must not block on wire_op_lock (0x0f uses launcher_op_lock only).
    let _wire_guard = c.hold_wire_ops().await;

    let status_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    let req = t.wait_frame(LN, LAUNCHER_TYPE_STATUS).await;
    assert_eq!(req.json.unwrap()["cmd"], "request_general_status");
    let status_body = json!({"generalStatus": {"battery": 88, "brightness": 5}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_STATUS, Some(status_body.clone()), None));
    assert_eq!(status_task.await.unwrap().unwrap(), status_body);
    assert_eq!(c.lock().launcher.latest_status, Some(status_body));

    let settings_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_settings().await }
    });
    let req = t.wait_frame(LN, LAUNCHER_TYPE_SETTINGS).await;
    assert_eq!(req.json.unwrap()["cmd"], "request_general_settings");
    let settings_body = json!({"generalSettings": {"autoLockTime": 40, "firmwareVersion": "1.0.5"}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_SETTINGS, Some(settings_body.clone()), None));
    assert_eq!(settings_task.await.unwrap().unwrap(), settings_body);
    assert_eq!(c.lock().launcher.latest_settings, Some(settings_body));

    // Consumed replies must not also be buffered in /v1/glasses/changes.
    assert_eq!(c.glasses_changes()["changes"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn status_read_times_out_with_504_and_disconnected_returns_503() {
    let (c, t) = launcher_harness(40, 40, 200);
    let err = c.glasses_status().await.unwrap_err();
    assert_eq!(err.status, 504);

    t.set_ready(false);
    let err = c.glasses_settings().await.unwrap_err();
    assert_eq!(err.status, 503);
}

#[tokio::test]
async fn queued_same_millisecond_push_rejected_by_get_and_buffered_in_changes() {
    let (c, t) = launcher_harness(500, 300, 300);

    // Pre-request push stamped BEFORE glasses_status() registers its waiter.
    let stale_order = next_receive_order();
    let stale_push = json!({"generalStatus": {"battery": 12}});

    let task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    t.wait_frame(LN, LAUNCHER_TYPE_STATUS).await;

    // Deliver the pre-request push with identical received_at_ms but lower received_order.
    c.handle_inbound(launcher_msg(LAUNCHER_TYPE_STATUS, stale_push.clone(), stale_order));

    // Now deliver the fresh reply stamped AFTER the waiter registered.
    let fresh_order = next_receive_order();
    let fresh_reply = json!({"generalStatus": {"battery": 95}});
    c.handle_inbound(launcher_msg(LAUNCHER_TYPE_STATUS, fresh_reply.clone(), fresh_order));

    assert_eq!(task.await.unwrap().unwrap(), fresh_reply);

    // The rejected stale push must have been buffered in /v1/glasses/changes.
    let drained = c.glasses_changes();
    let changes = drained["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0]["type"], LAUNCHER_TYPE_STATUS);
    assert_eq!(changes[0]["body"], stale_push);
    assert_eq!(c.glasses_changes()["changes"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn concurrent_requests_serialize_single_flight() {
    let (c, t) = launcher_harness(500, 500, 300);

    let t1 = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    t.wait_frame(LN, LAUNCHER_TYPE_STATUS).await;

    let t2 = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_set_brightness(6).await }
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    // Second request must still be waiting on launcher_op_lock; only 1 frame sent so far.
    assert_eq!(t.frames().len(), 1);

    let status_reply = json!({"generalStatus": {"battery": 77}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_STATUS, Some(status_reply.clone()), None));
    assert_eq!(t1.await.unwrap().unwrap(), status_reply);

    // Now the brightness command should go out.
    let bright_req = t.wait_frame(LN, LAUNCHER_TYPE_STATE_SET).await;
    assert_eq!(bright_req.json.unwrap()["payload"]["value"], 6);
    let bright_reply = json!({"cmd": "brightness_change", "payload": {"value": 6}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_STATE_REPLY, Some(bright_reply.clone()), None));
    let res = t2.await.unwrap().unwrap();
    assert_eq!(res["sent"], "brightness_change");
    assert_eq!(res["acknowledged"], true);
    assert_eq!(res["reply"], bright_reply);
}

#[tokio::test]
async fn unsettled_reply_blocks_overlap_even_after_push_until_grace_expires() {
    let (c, t) = launcher_harness(30, 30, 120);

    // Status read times out -> records UnsettledLauncherReply for type=1.
    assert_eq!(c.glasses_status().await.unwrap_err().status, 504);
    assert_eq!(t.frames().len(), 1);

    // An ambiguous inbound type=1 push arrives; must buffer in changes and NOT clear unsettled.
    let push = json!({"generalStatus": {"battery": 50}});
    c.handle_inbound(launcher_msg(LAUNCHER_TYPE_STATUS, push.clone(), next_receive_order()));
    assert_eq!(c.glasses_changes()["changes"].as_array().unwrap().len(), 1);

    // Overlapping status retry STILL fails fast with 409 and sends no frame.
    assert_eq!(c.glasses_status().await.unwrap_err().status, 409);
    assert_eq!(t.frames().len(), 1);

    // Non-overlapping settings read (type=4) is allowed during status grace window.
    let settings_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_settings().await }
    });
    t.wait_frame(LN, LAUNCHER_TYPE_SETTINGS).await;
    let settings_reply = json!({"generalSettings": {"autoLockTime": 60}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_SETTINGS, Some(settings_reply.clone()), None));
    assert_eq!(settings_task.await.unwrap().unwrap(), settings_reply);

    // After launcher_stale_grace expires, status succeeds again.
    tokio::time::sleep(Duration::from_millis(140)).await;
    let retry = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    wait_frame_count(&t, 3).await;
    let fresh = json!({"generalStatus": {"battery": 91}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_STATUS, Some(fresh.clone()), None));
    assert_eq!(retry.await.unwrap().unwrap(), fresh);
}

#[tokio::test]
async fn command_timeout_and_drop_cancellation_record_unsettled_cleared_by_disconnect() {
    let (c, t) = launcher_harness(40, 35, 500);

    // Command timeout returns acknowledged:false AND records UnsettledLauncherReply.
    let res = c.glasses_set_brightness(4).await.unwrap();
    assert_eq!(res, json!({"sent": "brightness_change", "acknowledged": false}));
    assert_eq!(c.glasses_set_brightness(5).await.unwrap_err().status, 409);

    // Non-overlapping type=3 command (focus_mode) is not blocked by brightness_change.
    let focus_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_patch_focus(&Map::new()).await }
    });
    wait_frame_count(&t, 2).await;
    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_STATE_REPLY,
        Some(json!({"cmd": "focus_mode", "payload": {"value": 0}})),
        None,
    ));
    assert_eq!(focus_task.await.unwrap().unwrap()["acknowledged"], true);

    // ConnectionLost clears unsettled entries so retries succeed after reconnect.
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "link drop".into() });
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });
    let retry = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_set_brightness(5).await }
    });
    wait_frame_count(&t, 3).await;
    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_STATE_REPLY,
        Some(json!({"cmd": "brightness_change", "payload": {"value": 5}})),
        None,
    ));
    assert_eq!(retry.await.unwrap().unwrap()["acknowledged"], true);

    // Future dropped while send_frame is still in flight still records UnsettledLauncherReply.
    let gate = t.gate_protocol(LN);
    let dropped = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    wait_frame_count(&t, 4).await;
    dropped.abort();
    let _ = dropped.await;
    t.clear_gate();
    gate.add_permits(1);
    assert_eq!(c.glasses_status().await.unwrap_err().status, 409);
}

#[tokio::test]
async fn assistant_sync_ai_settings_and_unsettled_overlap() {
    let (c, t) = launcher_harness(40, 40, 300);

    let task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_patch_assistant("set_ai_wakeup_word", 2, None).await }
    });
    let sent = t.wait_frame(LN, LAUNCHER_TYPE_ASSISTANT_SET).await.json.unwrap();
    assert_eq!(sent["cmd"], "set_ai_wakeup_word");
    assert_eq!(sent["payload"], json!({"value": 0, "mode": 2, "data": ""}));

    let sync_reply = json!({"cmd": "sync_ai_settings", "payload": {"data": r#"{"ai_wakeup_word":2}"#}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_ASSISTANT_REPLY, Some(sync_reply.clone()), None));
    let out = task.await.unwrap().unwrap();
    assert_eq!(out["sent"], "set_ai_wakeup_word");
    assert_eq!(out["acknowledged"], false);
    assert_eq!(out["stateSynchronized"], true);
    assert_eq!(out["reply"], sync_reply);
    assert_eq!(c.glasses_changes()["changes"].as_array().unwrap().len(), 0);

    // Timeout on one assistant command blocks another assistant command during grace
    // because both accept type=17 sync_ai_settings.
    let timed_out = c.glasses_patch_assistant("set_ai_lang", 3, None).await.unwrap();
    assert_eq!(timed_out, json!({"sent": "set_ai_lang", "acknowledged": false}));
    assert_eq!(
        c.glasses_patch_assistant("set_ai_state", 1, None).await.unwrap_err().status,
        409
    );
}

#[tokio::test]
async fn focus_enabled_reads_fresh_policy_and_returns_502_when_missing() {
    let (c, t) = launcher_harness(500, 500, 300);

    let task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_patch_focus_enabled(true).await }
    });
    t.wait_frame(LN, LAUNCHER_TYPE_STATUS).await;
    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_STATUS,
        Some(json!({
            "generalStatus": {
                "focusMode": {
                    "enable": 0,
                    "enableGlassClose": 0,
                    "policy": {"type": 2, "auto": 1, "begin": "22:00", "end": "07:00", "weekday": [1, 3, 5]}
                }
            }
        })),
        None,
    ));

    let write = t.wait_frame(LN, LAUNCHER_TYPE_STATE_SET).await.json.unwrap();
    assert_eq!(write["cmd"], "focus_mode");
    assert_eq!(write["payload"]["value"], 1);
    assert_eq!(write["payload"]["mode"], 0);
    let pol: Value = serde_json::from_str(write["payload"]["data"].as_str().unwrap()).unwrap();
    assert_eq!(pol["type"], 1);
    assert_eq!(pol["auto"], 1);
    assert_eq!(pol["begin"], "22:00");
    assert_eq!(pol["weekday"], json!([1, 3, 5]));

    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_STATE_REPLY,
        Some(json!({"cmd": "focus_mode", "payload": {"value": 1, "mode": 0}})),
        None,
    ));
    let out = task.await.unwrap().unwrap();
    assert_eq!(out["sent"], "focus_mode");
    assert_eq!(out["acknowledged"], true);

    // Missing focusMode.policy returns 502 and sends no type=2 write.
    t.clear();
    let bad_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_patch_focus_enabled(false).await }
    });
    t.wait_frame(LN, LAUNCHER_TYPE_STATUS).await;
    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_STATUS,
        Some(json!({"generalStatus": {"battery": 80}})),
        None,
    ));
    assert_eq!(bad_task.await.unwrap().unwrap_err().status, 502);
    assert_eq!(t.frames().len(), 1);
}

#[tokio::test]
async fn dashboard_named_config_control_and_changes_ring_cap() {
    let (c, t) = launcher_harness(500, 500, 300);

    // Dashboard update: unix ts string + no widgets_data.
    let mut dash = Map::new();
    dash.insert("simple_mode".into(), json!(0));
    dash.insert("widgets".into(), json!([]));
    let dash_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_patch_dashboard(&dash).await }
    });
    let frame = t.wait_frame(LN, LAUNCHER_TYPE_DASHBOARD_SET).await.json.unwrap();
    assert_eq!(frame["cmd"], "dashboard_update");
    assert!(frame["payload"]["ts"].as_str().unwrap().parse::<u64>().is_ok());
    let data: Value = serde_json::from_str(frame["payload"]["data"].as_str().unwrap()).unwrap();
    assert_eq!(data, json!({"simple_mode": 0, "widgets": []}));
    assert!(data.get("widgets_data").is_none());
    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_DASHBOARD_REPLY,
        Some(json!({"cmd": "dashboard_update", "payload": {"value": 0}})),
        None,
    ));
    assert_eq!(dash_task.await.unwrap().unwrap()["acknowledged"], true);

    // Control command with object data serialized as JSON string.
    let ctrl_task = tokio::spawn({
        let c = c.clone();
        async move {
            c.glasses_patch_control("crown_config", 1, 0, Some(&json!({"double": 0, "longPress": 1})))
                .await
        }
    });
    let frame = t.wait_frame(LN, LAUNCHER_TYPE_CONFIG_SET).await.json.unwrap();
    assert_eq!(frame["cmd"], "crown_config");
    assert_eq!(frame["payload"]["data"], r#"{"double":0,"longPress":1}"#);
    c.handle_inbound(inbound(
        LN,
        LAUNCHER_TYPE_CONFIG_REPLY,
        Some(json!({"cmd": "crown_config", "payload": {"value": 1}})),
        None,
    ));
    assert_eq!(ctrl_task.await.unwrap().unwrap()["acknowledged"], true);

    // Changes ring ignores type=76 analytics & type=19 dashboard, and caps at 64.
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_ANALYTICS, Some(json!({"cmd": "analytics_log"})), None));
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_DASHBOARD_REPLY, Some(json!({"cmd": "dashboard_update"})), None));
    for i in 0..70u64 {
        c.handle_inbound(inbound(
            LN,
            LAUNCHER_TYPE_STATE_REPLY,
            Some(json!({"cmd": "battery_change", "payload": {"value": i}})),
            None,
        ));
    }
    let drained = c.glasses_changes();
    let changes = drained["changes"].as_array().unwrap();
    assert_eq!(changes.len(), MAX_LAUNCHER_CHANGES);
    assert_eq!(changes[0]["body"]["payload"]["value"], 6);
    assert_eq!(changes[63]["body"]["payload"]["value"], 69);
}

#[tokio::test]
async fn shutdown_cancels_pending_waiters_with_503_and_rejects_new_requests() {
    let (c, t) = launcher_harness(2_000, 2_000, 500);

    let pending = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    t.wait_frame(LN, LAUNCHER_TYPE_STATUS).await;

    c.shutdown().await;
    assert_eq!(pending.await.unwrap().unwrap_err().status, 503);
    assert_eq!(c.glasses_status().await.unwrap_err().status, 503);
    assert!(c.lock().launcher.unsettled.is_empty());
}

#[tokio::test]
async fn drop_after_push_removed_waiter_during_send_still_quarantines() {
    let (c, t) = launcher_harness(200, 200, 500);

    let gate = t.gate_protocol(LN);
    let task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    wait_frame_count(&t, 1).await;

    // Matching push arrives and removes the waiter while send_frame is still pending.
    let push = json!({"generalStatus": {"battery": 42}});
    c.handle_inbound(launcher_msg(LAUNCHER_TYPE_STATUS, push, next_receive_order()));
    assert!(c.lock().launcher.waiters.is_empty());

    // Caller is cancelled before rx is polled (resolved stays false) -> must still quarantine.
    task.abort();
    let _ = task.await;
    t.clear_gate();
    gate.add_permits(1);

    assert_eq!(c.glasses_status().await.unwrap_err().status, 409);
    assert_eq!(t.frames().len(), 1);
}

#[tokio::test]
async fn stalled_send_frame_honors_deadline_interrupts_channel_and_releases_lock() {
    use std::sync::atomic::Ordering;

    let (c, t) = launcher_harness(45, 45, 200);
    let gate = t.gate_protocol(LN);

    // Read stalled in send_frame times out with 504 at deadline and interrupts data channel.
    let read_res = tokio::time::timeout(Duration::from_millis(400), c.glasses_status())
        .await
        .expect("stalled send_frame must not exceed deadline");
    assert_eq!(read_res.unwrap_err().status, 504);
    assert_eq!(t.interrupts.load(Ordering::SeqCst), 1);

    // Simulate teardown from interrupt_data_channel, then verify command write timeout also returns 504.
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "interrupted".into() });
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });
    let cmd_res = tokio::time::timeout(Duration::from_millis(400), c.glasses_set_brightness(5))
        .await
        .expect("stalled command send_frame must not exceed deadline");
    assert_eq!(cmd_res.unwrap_err().status, 504);
    assert_eq!(t.interrupts.load(Ordering::SeqCst), 2);

    // Clear gate and unsettled state: launcher_op_lock must be free for subsequent calls.
    t.clear_gate();
    gate.add_permits(2);
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "recovered".into() });
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });
    let ok_task = tokio::spawn({
        let c = c.clone();
        async move { c.glasses_status().await }
    });
    wait_frame_count(&t, 3).await;
    let fresh = json!({"generalStatus": {"battery": 99}});
    c.handle_inbound(inbound(LN, LAUNCHER_TYPE_STATUS, Some(fresh.clone()), None));
    assert_eq!(ok_task.await.unwrap().unwrap(), fresh);
}
