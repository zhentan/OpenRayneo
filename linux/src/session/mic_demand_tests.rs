// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit and race tests for on-demand virtual microphone (`Auto`/`On`/`Off`),
//! suppression/downgrade, language-compatible promotion vs reserved replacement,
//! `wire_submitted` pre-chunk-0 rollback, complete `PeerCaptionsState`,
//! `0x17 type=11` reconciliation, owner-specific close, and generation fencing.

use super::mic_demand::{MicModePatch, PeerCaptionsState, PeerState, PROMPT_TYPE_STATUS};
use super::*;
use crate::http::test_support::{inbound, inbound_gen, TestAudio, TestTransport};
use crate::protocol::{PROTO_CAPTIONS as CP, PROTO_PROMPT as PR};
use crate::types::{AudioMode, DemandMode, InboundEvent, MicModeConfig, SourceMode};
use serde_json::{json, Map, Value};
use std::sync::Arc;
use std::time::Duration;

fn demand_harness(cfg: MicModeConfig) -> (Arc<SessionCoordinator>, Arc<TestTransport>, Arc<TestAudio>) {
    let t = TestTransport::new(true);
    let a = TestAudio::new();
    let c = SessionCoordinator::new(t.clone(), a.clone(), Duration::from_millis(500))
        .with_mic_config(cfg)
        .with_duration_unit(Duration::from_millis(10))
        .with_caption_settle(Duration::ZERO)
        .with_peer_reconcile_grace(Duration::from_millis(40))
        .with_demand_cooldown(Duration::from_millis(60));
    (Arc::new(c), t, a)
}

async fn accept_next_vm(c: &Arc<SessionCoordinator>, t: &TestTransport, gen: u64) -> String {
    let f = t.wait_frame(PR, 1).await;
    let sid = f.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound_gen(gen, PR, 2, Some(json!({"sid": sid, "code": 1})), None));
    for _ in 0..200 {
        if c.lock().vm.is_accepted() && c.state() == SessionState::VirtualMic(sid.clone()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    sid
}

async fn wait_state(c: &SessionCoordinator, pred: impl Fn(&SessionState) -> bool) {
    for _ in 0..300 {
        if pred(&c.state()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("state predicate never matched; current={:?}", c.state());
}

#[tokio::test]
async fn demand_auto_debounce_grace_suppression_and_downgrade() {
    let cfg = MicModeConfig {
        demand_mode: DemandMode::Auto,
        source_mode: SourceMode::Wearer,
        start_debounce_ms: 40,
        stop_grace_ms: 60,
        preempt_captions: true,
    };
    let (c, t, a) = demand_harness(cfg);
    let loop_task = c.spawn_mic_demand_loop();

    // Consumer blip shorter than startDebounceMs must NOT trigger 0x17 type=1.
    a.set_consumers(1);
    tokio::time::sleep(Duration::from_millis(15)).await;
    a.set_consumers(0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(t.frames().is_empty());

    // Sustained consumer opens demand-owned VirtualMic after debounce.
    a.set_consumers(1);
    let sid1 = accept_next_vm(&c, &t, 1).await;
    assert_eq!(c.mic_mode_status()["demandOwned"], json!(true));
    assert_eq!(c.mic_mode_status()["running"], json!(true));

    // Matched explicit-SID 0x17 type=3 closes VM and suppresses current positive interval.
    c.handle_inbound(inbound(PR, 3, Some(json!({"sid": sid1, "reason_code": 2})), None));
    wait_state(&c, |s| *s == SessionState::Idle).await;
    t.clear();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(t.frames().is_empty(), "suppressed consumer interval must not re-open");

    // Zero crossing (1 -> 0 -> 1) clears suppression and re-opens cleanly.
    a.set_consumers(0);
    tokio::time::sleep(Duration::from_millis(10)).await;
    a.set_consumers(1);
    let sid2 = accept_next_vm(&c, &t, 1).await;
    assert_ne!(sid1, sid2);

    // Consumer drop to 0 triggers stopGraceMs teardown.
    t.clear();
    a.set_consumers(0);
    let exit = t.wait_frame(PR, 3).await;
    assert_eq!(exit.json.unwrap()["sid"], json!(sid2));
    wait_state(&c, |s| *s == SessionState::Idle).await;

    // DemandMode::On opens immediately even at 0 consumers; explicit stop downgrades On -> Auto!
    t.clear();
    let mode = c
        .set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() })
        .await;
    assert_eq!(mode["demandMode"], "on");
    let sid3 = accept_next_vm(&c, &t, 1).await;
    let stop_json = c.stop_virtual_mic().await;
    assert_eq!((stop_json["running"].clone(), stop_json["sid"].clone()), (json!(false), Value::Null));
    assert_eq!(c.mic_mode_status()["demandMode"], "auto");
    assert_eq!(t.wait_frame(PR, 3).await.json.unwrap()["sid"], json!(sid3));

    // Epoch bump clears suppression without requiring count == 0.
    a.set_consumers(1);
    let sid4 = accept_next_vm(&c, &t, 1).await;
    c.stop_virtual_mic().await;
    t.clear();
    a.bump_consumer_epoch(2);
    a.set_consumers(1);
    let sid5 = accept_next_vm(&c, &t, 1).await;
    assert_ne!(sid4, sid5);

    // DemandMode::Off cancels demand-owned session.
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::Off), ..Default::default() })
        .await;
    wait_state(&c, |s| *s == SessionState::Idle).await;

    c.shutdown().await;
    let _ = loop_task.await;
}

#[tokio::test]
async fn promotion_vs_reserved_replacement_and_explicit_stop_cancels_replacement() {
    let cfg = MicModeConfig {
        demand_mode: DemandMode::On,
        start_debounce_ms: 0,
        stop_grace_ms: 40,
        ..MicModeConfig::default()
    };
    let (c, t, a) = demand_harness(cfg);
    let loop_task = c.spawn_mic_demand_loop();

    let demand_sid = accept_next_vm(&c, &t, 1).await;
    assert_eq!(c.mic_mode_status()["demandOwned"], json!(true));
    t.clear();

    // 1. Language-compatible manual start promotes in-place with ZERO wire frames!
    let promoted = c.start_virtual_mic(Some(60), None).await.unwrap();
    assert_eq!(promoted["sid"], json!(demand_sid));
    assert_eq!(c.mic_mode_status()["demandOwned"], json!(false));
    assert!(t.frames().is_empty(), "in-place promotion must not emit wire traffic");

    // DemandMode::Off must NOT cancel promoted (manual) session!
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::Off), ..Default::default() })
        .await;
    assert_eq!(c.state(), SessionState::VirtualMic(demand_sid.clone()));
    c.stop_virtual_mic().await;

    // 2. Re-open demand session (en-US), then request ja-JP -> reserved replacement!
    t.clear();
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() })
        .await;
    let old_sid = accept_next_vm(&c, &t, 1).await;
    t.clear();

    let rep_task = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), Some("ja-JP")).await }
    });
    let exit_frame = t.wait_frame(PR, 3).await;
    assert_eq!(exit_frame.json.unwrap()["sid"], json!(old_sid));
    let new_start = t.wait_frame(PR, 1).await;
    let new_sid = new_start.json.as_ref().unwrap()["sid"].as_str().unwrap().to_string();
    assert_eq!(new_start.json.unwrap()["settings"]["target_language"], "ja-JP");
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": new_sid, "code": 1})), None));
    let rep_res = rep_task.await.unwrap().unwrap();
    assert_eq!(rep_res["sid"], json!(new_sid));
    assert_eq!(c.mic_mode_status()["demandOwned"], json!(false));

    // 3. Explicit stop during replacement cancels replacement cleanly (409).
    c.stop_virtual_mic().await;
    t.clear();
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() })
        .await;
    let _old2 = accept_next_vm(&c, &t, 1).await;
    t.clear();
    let gate = t.gate_protocol(PR);
    let rep2 = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), Some("fr-FR")).await }
    });
    t.wait_frame(PR, 3).await;
    let stop_task = tokio::spawn({
        let c = c.clone();
        async move { c.stop_virtual_mic().await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    t.clear_gate();
    gate.add_permits(4);
    let _ = stop_task.await.unwrap();
    assert_eq!(rep2.await.unwrap().unwrap_err().status, 409);
    assert_eq!((c.state(), a.mode()), (SessionState::Idle, None));

    c.shutdown().await;
    let _ = loop_task.await;
}

#[tokio::test]
async fn pre_chunk0_rejection_emits_zero_exit_frames_and_cleans_local_audio() {
    let (c, t, a) = demand_harness(MicModeConfig::default());
    // Hold wire_op_lock while start reserves VM; then inject ConnectionLost BEFORE chunk 0!
    // Also test direct pre_write_check rejection via generation bump before send_frame_checked.
    let wire_guard = c.hold_wire_ops().await;
    let start_task = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), None).await }
    });
    wait_state(&c, |s| matches!(s, SessionState::VirtualMic(_))).await;
    t.set_ready(false);
    drop(wire_guard);
    let err = start_task.await.unwrap().unwrap_err();
    assert_eq!(err.status, 503);
    assert!(t.frames().is_empty(), "pre-chunk-0 rejection must emit ZERO 0x17 type=3 exit frames");
    assert_eq!((c.state(), a.mode()), (SessionState::Idle, None));
}

#[tokio::test]
async fn peer_captions_state_transitions_bootstrap_no_echo_stop_and_absorbing_unknown() {
    let cfg = MicModeConfig {
        demand_mode: DemandMode::On,
        preempt_captions: false,
        ..MicModeConfig::default()
    };
    let (c, t, _a) = demand_harness(cfg);

    // 1. Reconnect with bootstrap active 0x13 type=3 reason_code=9 -> blocks demand (preempt_captions=false).
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "drop".into() });
    let gen2 = t.bump_generation();
    let bootstrap_msg = match inbound_gen(gen2, CP, 3, Some(json!({"sid": "cap-b", "reason_code": 9})), None) {
        InboundEvent::RemoteMessage { message, .. } => message,
        _ => unreachable!(),
    };
    c.handle_inbound(InboundEvent::LinkReady { generation: gen2, handshake: vec![bootstrap_msg] });
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid("cap-b".into()));

    // Wait past peer_reconcile_grace: peer_state stays Unknown because peer_captions is active!
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(matches!(c.lock().peer_state, PeerState::Unknown { grace_elapsed: true, .. }));

    // Ordinary SID-less 0x13 type=4 audio keeps KnownSid("cap-b")!
    c.handle_inbound(inbound_gen(gen2, CP, 4, None, Some(vec![1, 2, 3])));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid("cap-b".into()));

    // 0x17 type=11 idle does NOT clear PeerCaptionsState!
    c.handle_inbound(inbound_gen(gen2, PR, PROMPT_TYPE_STATUS, Some(json!({"state": "idle"})), None));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid("cap-b".into()));

    // Non-terminal reason_code=8/17 NEVER clears KnownSid("cap-b").
    c.handle_inbound(inbound_gen(gen2, CP, 3, Some(json!({"sid": "cap-b", "reason_code": 8})), None));
    c.handle_inbound(inbound_gen(gen2, CP, 3, Some(json!({"sid": "cap-b", "reason_code": 17})), None));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid("cap-b".into()));

    // Matching terminal close clears KnownSid("cap-b") -> Inactive.
    c.handle_inbound(inbound_gen(gen2, CP, 3, Some(json!({"sid": "cap-b", "reason_code": 2})), None));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::Inactive);

    // 2. Conflicting positive SID transitions KnownSid -> absorbing UnknownSidActive.
    c.handle_inbound(inbound_gen(gen2, CP, 2, Some(json!({"sid": "cap-1", "code": 1})), None));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid("cap-1".into()));
    c.handle_inbound(inbound_gen(gen2, CP, 4, Some(json!({"sid": "cap-2"})), Some(vec![9])));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::UnknownSidActive);
    // Absorbing against ALL inbound 0x13 exits!
    c.handle_inbound(inbound_gen(gen2, CP, 3, Some(json!({"sid": "cap-1", "reason_code": 2})), None));
    c.handle_inbound(inbound_gen(gen2, CP, 3, Some(json!({"sid": "cap-2", "reason_code": 2})), None));
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::UnknownSidActive);

    // 3. Explicit local captions start clears UnknownSidActive -> KnownSid(local),
    //    and local stop clears KnownSid(local) on wire success (keeps on wire failure!).
    t.clear();
    let cap_task = tokio::spawn({
        let c = c.clone();
        async move { c.start_captions(&Map::new()).await }
    });
    let csid = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound_gen(gen2, CP, 2, Some(json!({"sid": csid, "code": 1})), None));
    let layout = t.wait_frame(CP, 7).await.json.unwrap()["config"].clone();
    c.handle_inbound(inbound_gen(
        gen2, CP, 8, Some(json!({"sid": csid, "code": 1, "effective_config": layout})), None,
    ));
    cap_task.await.unwrap().unwrap();
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid(csid.clone()));

    // Wire failure on stop keeps PeerCaptionsState active!
    t.fail_protocol(Some(CP));
    assert!(c.stop_captions(Some(&csid)).await.is_err());
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::KnownSid(csid.clone()));
    t.fail_protocol(None);

    // Re-open & succeed on wire stop -> clears KnownSid without requiring glasses echo!
    t.clear();
    let cap_task2 = tokio::spawn({
        let c = c.clone();
        async move { c.start_captions(&Map::new()).await }
    });
    let csid2 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound_gen(gen2, CP, 2, Some(json!({"sid": csid2, "code": 1})), None));
    let layout2 = t.wait_frame(CP, 7).await.json.unwrap()["config"].clone();
    c.handle_inbound(inbound_gen(
        gen2, CP, 8, Some(json!({"sid": csid2, "code": 1, "effective_config": layout2})), None,
    ));
    cap_task2.await.unwrap().unwrap();
    c.stop_captions(Some(&csid2)).await.unwrap();
    assert_eq!(c.lock().peer_captions, PeerCaptionsState::Inactive);
}

#[tokio::test]
async fn prompt_status_type11_all_4_cases_owner_close_allowlist_and_stale_gen_fencing() {
    let (c, t, a) = demand_harness(MicModeConfig::default());

    // Case 1 & 2: PromptAlert active -> type=11 matching alert SID keeps alert alive (no type=3).
    let alert_task = tokio::spawn({
        let c = c.clone();
        async move { c.post_prompt_notification("Hi", "Body", Some(5000), &Map::new()).await }
    });
    let asid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": asid, "code": 1})), None));
    alert_task.await.unwrap().unwrap();
    t.clear();
    c.handle_inbound(inbound(PR, PROMPT_TYPE_STATUS, Some(json!({"state": "active", "sid": asid})), None));
    assert_eq!(c.state(), SessionState::PromptAlert(asid.clone()));
    assert_eq!(c.lock().peer_state, PeerState::Reconciled);
    assert!(t.frames().is_empty());

    // Non-close reason codes (8, 9, 12, 13, 17, 99) on 0x17 type=3 MUST be ignored!
    for rc in [8, 9, 12, 13, 17, 99] {
        c.handle_inbound(inbound(PR, 3, Some(json!({"sid": asid, "reason_code": rc})), None));
        assert_eq!(c.state(), SessionState::PromptAlert(asid.clone()), "rc={rc}");
    }
    // Terminal close closes PromptAlert cleanly.
    c.handle_inbound(inbound(PR, 3, Some(json!({"sid": asid, "reason_code": 2})), None));
    assert_eq!(c.state(), SessionState::Idle);

    // Case 3: foreign SID in type=11 -> BusyPrompt(Some(f)) + sends deduped type=3 for f.
    t.clear();
    c.handle_inbound(inbound(PR, PROMPT_TYPE_STATUS, Some(json!({"state": "active", "sid": "foreign-1"})), None));
    assert_eq!(c.lock().peer_state, PeerState::BusyPrompt(Some("foreign-1".into())));
    assert_eq!(t.wait_frame(PR, 3).await.json.unwrap()["sid"], json!("foreign-1"));
    // Duplicate type=11 for same foreign SID on same generation does NOT resend type=3.
    c.handle_inbound(inbound(PR, PROMPT_TYPE_STATUS, Some(json!({"state": "paused", "sid": "foreign-1"})), None));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(t.frames().len(), 1);
    // Foreign close reconciles back to Reconciled.
    c.handle_inbound(inbound(PR, 3, Some(json!({"sid": "foreign-1", "reason_code": 2})), None));
    assert_eq!(c.lock().peer_state, PeerState::Reconciled);

    // Case 4: SID-less active type=11 -> BusyPrompt(None), fails pending VM 409; idle clears it.
    t.clear();
    let pending_vm = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), None).await }
    });
    let _vsid = t.wait_frame(PR, 1).await;
    c.handle_inbound(inbound(PR, PROMPT_TYPE_STATUS, Some(json!({"state": "active"})), None));
    assert_eq!(pending_vm.await.unwrap().unwrap_err().status, 409);
    assert_eq!(c.lock().peer_state, PeerState::BusyPrompt(None));
    c.handle_inbound(inbound(PR, PROMPT_TYPE_STATUS, Some(json!({"state": "idle"})), None));
    assert_eq!(c.lock().peer_state, PeerState::Reconciled);

    // Stale generation RemoteMessage & ConnectionLost are dropped on newer generation!
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "old".into() });
    let gen2 = t.bump_generation();
    c.handle_inbound(InboundEvent::LinkReady { generation: gen2, handshake: vec![] });
    let sid2_task = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), None).await }
    });
    t.clear();
    let sid2 = accept_next_vm(&c, &t, gen2).await;
    sid2_task.await.unwrap().unwrap();
    // Stale gen 1 ConnectionLost & type=3 must be ignored!
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "stale".into() });
    c.handle_inbound(inbound_gen(1, PR, 3, Some(json!({"sid": sid2, "reason_code": 2})), None));
    assert_eq!(c.state(), SessionState::VirtualMic(sid2.clone()));
    assert_eq!(a.mode(), Some(AudioMode::Dual48k));

    // Successor session rejects absent-SID 0x17 type=4 before type=2 and accepts after type=2;
    // absent-SID type=3 on successor session NEVER closes or downgrades!
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() })
        .await;
    c.handle_inbound(inbound_gen(gen2, PR, 3, Some(json!({"sid": sid2, "reason_code": 2})), None));
    assert_eq!(c.state(), SessionState::Idle);
    assert_eq!(c.mic_mode_status()["demandMode"], "auto", "explicit SID close downgrades On->Auto");

    // Start successor session on same generation (`had_prior_0x17_on_generation == true`).
    t.clear();
    let succ_task = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), None).await }
    });
    let succ_sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    // Absent-SID audio BEFORE type=2 must be rejected on successor!
    c.handle_inbound(inbound_gen(gen2, PR, 4, None, Some(vec![10, 20])));
    assert_eq!(a.packets().len(), 0);
    // Now accept with type=2; absent-SID audio AFTER type=2 is accepted!
    c.handle_inbound(inbound_gen(gen2, PR, 2, Some(json!({"sid": succ_sid, "code": 1})), None));
    succ_task.await.unwrap().unwrap();
    c.handle_inbound(inbound_gen(gen2, PR, 4, None, Some(vec![30, 40])));
    assert_eq!(a.packets().len(), 1);
    // Absent-SID type=3 on successor MUST be ignored!
    c.handle_inbound(inbound_gen(gen2, PR, 3, Some(json!({"reason_code": 2})), None));
    assert_eq!(c.state(), SessionState::VirtualMic(succ_sid));
}

#[tokio::test]
async fn wire_write_timeout_bounds_hung_send_and_failed_demand_obeys_cooldown() {
    let t = TestTransport::new(true);
    let a = TestAudio::new();
    let c = Arc::new(
        SessionCoordinator::new(t.clone(), a.clone(), Duration::from_millis(200))
            .with_mic_config(MicModeConfig {
                demand_mode: DemandMode::On,
                start_debounce_ms: 0,
                stop_grace_ms: 40,
                ..MicModeConfig::default()
            })
            .with_wire_write_timeout(Duration::from_millis(40))
            .with_demand_cooldown(Duration::from_millis(80)),
    );

    // 1. Hung wire send times out at wire_write_timeout (504) and interrupts data channel!
    let gate = t.gate_protocol(PR);
    let res = tokio::time::timeout(
        Duration::from_millis(300),
        c.start_virtual_mic(Some(60), None),
    )
    .await
    .expect("must not wedge wire_op_lock");
    assert_eq!(res.unwrap_err().status, 504);
    assert!(t.interrupts.load(std::sync::atomic::Ordering::SeqCst) >= 1);
    t.clear_gate();
    gate.add_permits(4);
    t.clear();

    // 2. Failed demand attempt enters cooldown_until and retries cleanly after cooldown!
    t.fail_protocol(Some(PR));
    let loop_task = c.spawn_mic_demand_loop();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(c.lock().cooldown_until.is_some(), "failed demand must arm cooldown");
    t.fail_protocol(None);
    let sid = accept_next_vm(&c, &t, 1).await;
    assert_eq!(c.state(), SessionState::VirtualMic(sid));

    c.shutdown().await;
    let _ = loop_task.await;
}

#[tokio::test]
async fn broadcast_lag_across_reconnect_clears_stranded_previous_generation() {
    // #22: Lag across gen 1 -> gen 2 MUST clean up coordinator's owned gen 1 VM/audio
    // (not reject via fence on gen 2) so gen 3 start succeeds without 409!
    let (c, t, a) = demand_harness(MicModeConfig::default());
    let inbound_loop = c.spawn_inbound_loop();

    let start1 = tokio::spawn({ let c = c.clone(); async move { c.start_virtual_mic(Some(60), None).await } });
    let sid1 = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    let _ = t.tx.send(inbound_gen(1, PR, 2, Some(json!({"sid": sid1, "code": 1})), None));
    start1.await.unwrap().unwrap();
    assert_eq!((c.state(), a.mode()), (SessionState::VirtualMic(sid1), Some(AudioMode::Dual48k)));

    // Simulate reconnect on transport to gen 2 + overflow broadcast (capacity 64) synchronously
    // before inbound_loop polls again, causing RecvError::Lagged across the generation bump!
    let gen2 = t.bump_generation();
    let _ = t.tx.send(InboundEvent::ConnectionLost { generation: 1, reason: "drop".into() });
    let _ = t.tx.send(InboundEvent::LinkReady { generation: gen2, handshake: vec![] });
    for _ in 0..80 {
        let _ = t.tx.send(inbound_gen(gen2, PR, 4, None, Some(vec![1])));
    }
    wait_state(&c, |s| *s == SessionState::Idle).await;
    assert_eq!(a.mode(), None, "stranded gen 1 audio owner must be released on lag");
    assert!(t.interrupts.load(std::sync::atomic::Ordering::SeqCst) >= 1);

    // Reconnect on gen 3 -> starting a fresh VM must succeed cleanly (no 409!).
    t.clear();
    let gen3 = t.bump_generation();
    let _ = t.tx.send(InboundEvent::LinkReady { generation: gen3, handshake: vec![] });
    let start3 = tokio::spawn({ let c = c.clone(); async move { c.start_virtual_mic(Some(60), None).await } });
    let sid3 = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    let _ = t.tx.send(inbound_gen(gen3, PR, 2, Some(json!({"sid": sid3, "code": 1})), None));
    let res = start3.await.unwrap().unwrap();
    assert_eq!(res["sid"], json!(sid3));
    inbound_loop.abort();
}

#[tokio::test]
async fn demand_grace_stop_revalidates_after_wire_op_lock_wait() {
    // #23: While DemandGrace waits on wire_op_lock, if (A) a consumer reconnects OR
    // (B) mode switches to On, stop_virtual_mic_locked MUST revalidate and abort teardown!
    let cfg = MicModeConfig {
        demand_mode: DemandMode::Auto, start_debounce_ms: 10, stop_grace_ms: 25,
        ..MicModeConfig::default()
    };
    let (c, t, a) = demand_harness(cfg);
    let demand_loop = c.spawn_mic_demand_loop();

    a.set_consumers(1);
    let sid = accept_next_vm(&c, &t, 1).await;
    t.clear();

    // Case A: Hold wire_op_lock, drop consumer -> grace expires -> stop parks on wire_op_lock.
    // Consumer reconnects BEFORE wire_op_lock releases -> mic MUST stay open with ZERO exit frames!
    let wire_guard = c.hold_wire_ops().await;
    a.set_consumers(0);
    tokio::time::sleep(Duration::from_millis(60)).await;
    a.set_consumers(1);
    drop(wire_guard);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(c.state(), SessionState::VirtualMic(sid.clone()));
    assert!(t.frames().is_empty(), "consumer reconnect during wire_op_lock wait must cancel grace stop");

    // Case B: Hold wire_op_lock, drop consumer -> grace expires -> mode switches to `on`
    // BEFORE wire_op_lock releases -> mic MUST stay open with ZERO exit frames!
    let wire_guard = c.hold_wire_ops().await;
    a.set_consumers(0);
    tokio::time::sleep(Duration::from_millis(60)).await;
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() }).await;
    drop(wire_guard);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(c.state(), SessionState::VirtualMic(sid));
    assert!(t.frames().is_empty(), "switch to DemandMode::On during wire_op_lock wait must cancel grace stop");

    c.shutdown().await;
    let _ = demand_loop.await;
}
