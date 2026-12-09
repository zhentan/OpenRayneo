// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Targeted regression tests for post-arbiter transport blockers (#9, #10, M2).

use super::ble::{ByteStream, FrameSink};
use super::gatt::{run_post_gatt_guarded, DeviceRetirement, DisconnectProbe};
use super::tests::{fake_established, install_fake_link, next_event, wait_until, RecordingSink};
use super::*;
use crate::audio::FakeAudioEngine;
use crate::protocol::codec::decode_data_frame;
use crate::protocol::messages::{build_display_frame, PROMPT_TYPE_START};
use crate::protocol::{PROTO_CAPTIONS, PROTO_PROMPT};
use crate::session::SessionCoordinator;
use crate::types::{DemandMode, MicModeConfig, RemoteMessage};
use serde_json::json;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::sync::{mpsc, watch};

struct CountProbe(AtomicU32);

#[async_trait]
impl DisconnectProbe for CountProbe {
    async fn disconnect_and_check(&self) -> Result<bool, bluer::Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(false)
    }
}

#[derive(Default)]
struct GatedProbe {
    gate: Notify,
}

#[async_trait]
impl DisconnectProbe for GatedProbe {
    async fn disconnect_and_check(&self) -> Result<bool, bluer::Error> {
        self.gate.notified().await;
        Ok(false)
    }
}

fn captions_active_msg(sid: &str) -> RemoteMessage {
    let raw = build_display_frame(PROTO_CAPTIONS, 1, 3, &json!({ "sid": sid, "reason_code": 9 }))
        .expect("build captions active frame");
    decode_data_frame(&raw).expect("decode captions active frame")
}

#[tokio::test]
async fn post_gatt_auth_timeout_returns_503_on_retirement_expiry_and_preserves_504_in_budget() {
    // 1. Provisional retirement completes within budget -> preserves original 504 auth timeout!
    let probe_ok = Arc::new(CountProbe(AtomicU32::new(0)));
    let retire_fast = |r: DeviceRetirement| {
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            r.release().await;
            let _ = tx.send(true);
        });
        rx
    };
    let dl_ok = tokio::time::Instant::now() + Duration::from_secs(1);
    let err = run_post_gatt_guarded::<(), _, _>(probe_ok.clone(), &retire_fast, dl_ok, |slot| async move {
        *slot.lock().unwrap() = Some(Arc::new(RecordingSink::default()));
        Err(BridgeError::gateway_timeout("Timed out after 20s waiting for cmd=17/cmd=25 auth response"))
    })
    .await
    .unwrap_err();
    assert_eq!(err.status, 504, "in-budget provisional retirement must preserve auth 504");
    assert_eq!(probe_ok.0.load(Ordering::SeqCst), 1);

    // 2. Provisional retirement exhausts deadline -> MUST return 503 even on auth 504 timeout!
    let probe_slow = Arc::new(GatedProbe::default());
    let started = std::time::Instant::now();
    let dl_short = tokio::time::Instant::now() + Duration::from_millis(45);
    let err = run_post_gatt_guarded::<(), _, _>(probe_slow.clone(), &retire_fast, dl_short, |slot| async move {
        *slot.lock().unwrap() = Some(Arc::new(RecordingSink::default()));
        Err(BridgeError::gateway_timeout("Timed out after 20s waiting for cmd=17/cmd=25 auth response"))
    })
    .await
    .unwrap_err();
    assert_eq!(err.status, 503, "expired provisional retirement must return 503 over auth 504");
    assert!(started.elapsed() < Duration::from_millis(250));
    probe_slow.gate.notify_one();
}

#[tokio::test]
async fn stale_generation_send_frame_checked_never_retires_poisoned_successor() {
    let t = BleTransport::new(BleTransportConfig::default());
    t.suspend_recovery().await;

    let sink1 = Arc::new(RecordingSink::default());
    let _feed1 = install_fake_link(&t, sink1);
    assert_eq!(t.diagnostics().connection_generation, 1);
    let _ = t.inner.retire_active_link(Some(1), "gen1 done", false);

    let sink2 = Arc::new(RecordingSink::default());
    let _feed2 = install_fake_link(&t, sink2.clone());
    assert_eq!(t.diagnostics().connection_generation, 2);
    sink2.poison();

    let mut rx = t.subscribe_inbound();
    // Stale caller targeting gen 1 must NOT retire poisoned successor gen 2!
    let err = t.send_frame_checked(1, vec![0xaa, 0x55], Box::new(|| Ok(()))).await.unwrap_err();
    assert_eq!(err.status, 503);
    assert!(err.message.contains("generation changed"), "got: {}", err.message);
    assert_eq!(t.inner.active.lock().unwrap().as_ref().map(|a| a.generation), Some(2));
    assert!(t.diagnostics().data_channel_ready);
    assert!(!sink2.released.load(Ordering::SeqCst));
    assert!(rx.try_recv().is_err(), "stale gen-1 caller must not emit ConnectionLost for gen 2");

    // Matching caller targeting gen 2 retires the poisoned gen 2 link as expected.
    let err2 = t.send_frame_checked(2, vec![0xaa, 0x55], Box::new(|| Ok(()))).await.unwrap_err();
    assert_eq!(err2.status, 503);
    assert!(err2.message.contains("poisoned"), "got: {}", err2.message);
    assert!(matches!(next_event(&mut rx).await, InboundEvent::ConnectionLost { generation: 2, .. }));
    wait_until("gen 2 released", || sink2.released.load(Ordering::SeqCst)).await;
    assert!(!t.diagnostics().data_channel_ready);
}

/// Wrapper that installs a successor generation with buffered captions on `BleTransport`
/// synchronously inside `retire_active_for_lag` so `LinkReady` precedes `subscribe_inbound_synced`.
struct LagReconnectBle {
    inner: Arc<BleTransport>,
    successor_sink: Arc<RecordingSink>,
    successor_feed: Mutex<Option<mpsc::UnboundedSender<Vec<u8>>>>,
    captions_sid: String,
}

#[async_trait]
impl GlassesTransport for LagReconnectBle {
    async fn connect(&self) -> Result<TransportDiagnostics, BridgeError> { self.inner.connect().await }
    async fn prepare_pairing(&self) -> Result<TransportDiagnostics, BridgeError> { self.inner.prepare_pairing().await }
    async fn send_frame(&self, frame: Vec<u8>) -> Result<(), BridgeError> { self.inner.send_frame(frame).await }
    async fn send_frame_checked(
        &self, expected_gen: u64, frame: Vec<u8>, pre_write_check: PreWriteCheck,
    ) -> Result<(), BridgeError> {
        self.inner.send_frame_checked(expected_gen, frame, pre_write_check).await
    }
    fn is_generation_live(&self, expected_gen: u64) -> bool { self.inner.is_generation_live(expected_gen) }
    fn subscribe_inbound(&self) -> broadcast::Receiver<InboundEvent> { self.inner.subscribe_inbound() }
    fn subscribe_inbound_synced(
        &self,
    ) -> (TransportDiagnostics, Vec<RemoteMessage>, broadcast::Receiver<InboundEvent>) {
        self.inner.subscribe_inbound_synced()
    }
    async fn interrupt_data_channel(&self) { self.inner.interrupt_data_channel().await }
    async fn interrupt_data_channel_if_generation(&self, expected_gen: u64) {
        self.inner.interrupt_data_channel_if_generation(expected_gen).await
    }
    async fn retire_active_for_lag(&self) -> Option<u64> {
        let prev = self.inner.retire_active_for_lag().await;
        // Install successor generation WITH buffered active captions BEFORE returning so
        // `LinkReady` has already fired before the coordinator calls `subscribe_inbound_synced`!
        let (feed, rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let notify: ByteStream = Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|chunk| (chunk, rx))
        }));
        let mut est = fake_established(self.successor_sink.clone(), notify);
        est.early_inbound.push(captions_active_msg(&self.captions_sid));
        self.inner.inner.try_install(est, ConnectMode::Explicit).expect("install successor");
        *self.successor_feed.lock().unwrap() = Some(feed);
        prev
    }
    async fn suspend_recovery(&self) { self.inner.suspend_recovery().await }
    fn diagnostics(&self) -> TransportDiagnostics { self.inner.diagnostics() }
}

#[tokio::test]
async fn lag_recovery_across_reconnect_with_buffered_captions_preserves_preempt_false() {
    let bt = Arc::new(BleTransport::new(BleTransportConfig::default()));
    bt.suspend_recovery().await;
    let sink1 = Arc::new(RecordingSink::default());
    let _feed1 = install_fake_link(&bt, sink1);
    assert_eq!(bt.diagnostics().connection_generation, 1);

    let sink2 = Arc::new(RecordingSink::default());
    let transport = Arc::new(LagReconnectBle {
        inner: bt.clone(),
        successor_sink: sink2.clone(),
        successor_feed: Mutex::new(None),
        captions_sid: "cap-lag-1".into(),
    });
    let audio = Arc::new(FakeAudioEngine::new());
    let coord = Arc::new(
        SessionCoordinator::new(transport.clone(), audio, Duration::from_millis(500))
            .with_mic_config(MicModeConfig {
                demand_mode: DemandMode::On,
                start_debounce_ms: 0,
                stop_grace_ms: 40,
                preempt_captions: false,
                ..MicModeConfig::default()
            })
            .with_peer_reconcile_grace(Duration::from_millis(40)),
    );
    let inbound_task = coord.spawn_inbound_loop();

    // Overflow broadcast channel (> INBOUND_CAPACITY = 256) to force RecvError::Lagged.
    for i in 0..300u16 {
        let msg = decode_data_frame(
            &build_display_frame(PROTO_PROMPT, i, 4, &json!({})).unwrap(),
        )
        .unwrap();
        let _ = bt.inner.tx.send(InboundEvent::RemoteMessage { generation: 1, message: msg });
    }

    // Wait for lag recovery to install gen 2 and for coordinator to sync it.
    wait_until("gen 2 installed", || bt.diagnostics().connection_generation == 2).await;
    let demand_task = coord.spawn_mic_demand_loop();

    // Wait well past peer_reconcile_grace (40ms): buffered captions MUST keep demand blocked!
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        sink2.frames.lock().unwrap().is_empty(),
        "lag recovery with buffered captions must preserve preemptCaptions=false protection"
    );

    // Once matching terminal captions exit arrives on gen 2, demand capture opens cleanly!
    let exit_cap = build_display_frame(
        PROTO_CAPTIONS, 2, 3, &json!({ "sid": "cap-lag-1", "reason_code": 2 }),
    )
    .unwrap();
    transport.successor_feed.lock().unwrap().as_ref().unwrap().send(exit_cap).unwrap();
    wait_until("demand opens 0x17 type=1 after captions close", || {
        sink2.frames.lock().unwrap().iter().any(|f| {
            decode_data_frame(f)
                .is_some_and(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(PROMPT_TYPE_START))
        })
    })
    .await;

    coord.shutdown().await;
    let _ = demand_task.await;
    inbound_task.abort();
}

/// Regression #10: post-install `0x13` caption start and terminal close emitted
/// BEFORE `subscribe_inbound_synced()` are replayed in order so resubscription
/// neither allows auto-capture over active captions nor stays stuck after close.
#[tokio::test]
async fn post_install_captions_start_and_close_survive_subscribe_inbound_synced() {
    let bt = Arc::new(BleTransport::new(BleTransportConfig::default()));
    bt.suspend_recovery().await;
    let sink = Arc::new(RecordingSink::default());
    let feed = install_fake_link(&bt, sink.clone());
    let mut probe_rx = bt.subscribe_inbound();

    let cap_start = build_display_frame(PROTO_CAPTIONS, 1, 2, &json!({ "sid": "cap-post-1", "code": 1 })).unwrap();
    feed.send(cap_start).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), probe_rx.recv()).await.unwrap().unwrap();

    // Resubscribing AFTER post-install caption-start MUST replay it and keep demand blocked.
    let (diag1, hs1, _rx1) = bt.subscribe_inbound_synced();
    assert!(diag1.data_channel_ready);
    assert!(hs1.iter().any(|m| m.protocol_id == PROTO_CAPTIONS && m.message_type == Some(2)));
    let c1 = Arc::new(
        SessionCoordinator::new(bt.clone(), Arc::new(FakeAudioEngine::new()), Duration::from_millis(500))
            .with_mic_config(MicModeConfig { demand_mode: DemandMode::On, start_debounce_ms: 0, preempt_captions: false, ..MicModeConfig::default() })
            .with_peer_reconcile_grace(Duration::from_millis(30)),
    );
    let inb1 = c1.spawn_inbound_loop();
    let d1 = c1.spawn_mic_demand_loop();
    let has_prompt_start = || {
        sink.frames.lock().unwrap().iter().any(|f| {
            decode_data_frame(f).is_some_and(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(PROMPT_TYPE_START))
        })
    };
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!has_prompt_start(), "post-install caption-start must block demand");
    d1.abort();
    inb1.abort();

    // Now emit post-install caption-close BEFORE another resubscription: replay must settle & unblock!
    let cap_close = build_display_frame(PROTO_CAPTIONS, 2, 3, &json!({ "sid": "cap-post-1", "reason_code": 2 })).unwrap();
    feed.send(cap_close).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), probe_rx.recv()).await.unwrap().unwrap();
    let c2 = Arc::new(
        SessionCoordinator::new(bt.clone(), Arc::new(FakeAudioEngine::new()), Duration::from_millis(500))
            .with_mic_config(MicModeConfig { demand_mode: DemandMode::On, start_debounce_ms: 0, preempt_captions: false, ..MicModeConfig::default() })
            .with_peer_reconcile_grace(Duration::from_millis(30)),
    );
    let inb2 = c2.spawn_inbound_loop();
    let d2 = c2.spawn_mic_demand_loop();
    wait_until("post-install caption-close replay unblocks demand", has_prompt_start).await;
    c2.shutdown().await;
    let _ = d2.await;
    inb2.abort();
}

/// Regression #14: when a deadline-bounded HTTP stop hits its exit timeout on an
/// active generation whose retirement stalls, the caller gets 504 at its deadline
/// without waiting a fresh 5-second retirement timeout.
#[tokio::test]
async fn stop_write_timeout_does_not_block_past_deadline_on_stalled_retirement() {
    struct StallOnWriteSink;
    #[async_trait]
    impl ble::FrameSink for StallOnWriteSink {
        async fn write_frame(&self, _frame: &[u8]) -> Result<(), BridgeError> {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        }
        async fn release(&self) { tokio::time::sleep(Duration::from_secs(2)).await; }
    }
    let bt = Arc::new(BleTransport::new(BleTransportConfig::default()));
    bt.suspend_recovery().await;
    let _feed = install_fake_link(&bt, Arc::new(StallOnWriteSink));
    let coord = SessionCoordinator::new(bt.clone(), Arc::new(FakeAudioEngine::new()), Duration::from_millis(500))
        .with_wire_write_timeout(Duration::from_millis(60))
        .with_stop_admission_timeout(Duration::from_millis(60));
    let deadline = tokio::time::Instant::now() + Duration::from_millis(60);
    let started = std::time::Instant::now();
    let err = coord.send_prompt_exit_for_gen_until(1, "stall-sid", Some(deadline)).await.unwrap_err();
    let elapsed = started.elapsed();
    assert_eq!(err.status, 504);
    assert!(elapsed < Duration::from_millis(300), "stalled retirement added extra wait past deadline: {elapsed:?}");
    assert!(!bt.is_generation_live(1), "timed-out generation must be detached synchronously before 504 returns");
}

/// Regression #10 (type=8 layout) & non-eviction: a type=8 layout with
/// `code=1 && effective_config.is_display=true` survives `subscribe_inbound_synced`,
/// and 20 subsequent rejected starts (`code=0`) never evict an active caption.
#[tokio::test]
async fn captions_layout_type8_and_rejected_starts_preserve_active_replay() {
    let bt = Arc::new(BleTransport::new(BleTransportConfig::default()));
    bt.suspend_recovery().await;
    let sink = Arc::new(RecordingSink::default());
    let feed = install_fake_link(&bt, sink.clone());
    let mut probe_rx = bt.subscribe_inbound();

    let layout = build_display_frame(
        PROTO_CAPTIONS, 1, 8, &json!({ "sid": "cap-layout-1", "code": 1, "effective_config": { "is_display": true } }),
    ).unwrap();
    feed.send(layout).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), probe_rx.recv()).await.unwrap().unwrap();

    // Flood 20 rejected caption starts (code=0): none may evict `cap-layout-1`.
    for seq in 2..22u16 {
        let rej = build_display_frame(PROTO_CAPTIONS, seq, 2, &json!({ "sid": format!("rej-{seq}"), "code": 0 })).unwrap();
        feed.send(rej).unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(1), probe_rx.recv()).await.unwrap().unwrap();
    }
    let (_diag, hs, _rx) = bt.subscribe_inbound_synced();
    assert!(hs.iter().any(|m| m.protocol_id == PROTO_CAPTIONS && m.message_type == Some(8)),
        "type=8 active layout must remain in replay after rejected starts");

    let c = Arc::new(
        SessionCoordinator::new(bt.clone(), Arc::new(FakeAudioEngine::new()), Duration::from_millis(500))
            .with_mic_config(MicModeConfig { demand_mode: DemandMode::On, start_debounce_ms: 0, preempt_captions: false, ..MicModeConfig::default() })
            .with_peer_reconcile_grace(Duration::from_millis(30)),
    );
    let inb = c.spawn_inbound_loop();
    let dem = c.spawn_mic_demand_loop();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!sink.frames.lock().unwrap().iter().any(|f| {
        decode_data_frame(f).is_some_and(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(PROMPT_TYPE_START))
    }), "replayed type=8 layout must keep demand blocked");
    c.shutdown().await;
    let _ = dem.await;
    inb.abort();
}
