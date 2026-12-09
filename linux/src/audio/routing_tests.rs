// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Real-PCM Opus decode, live `sourceMode` routing, single-mic defaults,
//! owner-checked audio push, and async withdrawal-before-respawn tests.

use super::opus::rms;
use super::opus::test_encoder::{sine_frame, TestOpusEncoder, FRAME};
use super::pipewire_source::fill_f32le;
use super::*;
use std::time::Duration;

const FRAME_BYTES: usize = std::mem::size_of::<f32>();

type CapturedChannels = Arc<Mutex<Vec<SourceChannel>>>;

#[derive(Default)]
struct Faults {
    core_error: Option<String>,
    fail_next_spawn: Option<String>,
    spawns: usize,
    drops: usize,
    hold_withdrawal: bool,
    release_withdrawal: Option<watch::Sender<bool>>,
    backend_failed: Option<Arc<Notify>>,
}

type CaptureFaults = Arc<Mutex<Faults>>;

struct CaptureOutput {
    faults: CaptureFaults,
    withdrawn_tx: watch::Sender<bool>,
    withdrawn_rx: watch::Receiver<bool>,
}

impl Drop for CaptureOutput {
    fn drop(&mut self) {
        let _ = self.withdrawn_tx.send(true);
        self.faults.lock().unwrap().drops += 1;
    }
}

impl SourceOutput for CaptureOutput {
    fn error(&self) -> Option<String> {
        self.faults.lock().unwrap().core_error.clone()
    }
    fn request_quit(&self) {
        if !self.faults.lock().unwrap().hold_withdrawal {
            let _ = self.withdrawn_tx.send(true);
        }
    }
    fn withdrawn_rx(&self) -> watch::Receiver<bool> {
        self.withdrawn_rx.clone()
    }
}

fn factory(sink: CapturedChannels, faults: CaptureFaults) -> AsyncOutputFactory {
    Arc::new(move |channels, _epoch, _pub, _shut_rx, _shut_cancel, failed| {
        let (sink, faults) = (sink.clone(), faults.clone());
        Box::pin(async move {
            let mut f = faults.lock().unwrap();
            assert_eq!(f.drops, f.spawns, "previous output must be dropped before respawning");
            if let Some(err) = f.fail_next_spawn.take() {
                return Err(BridgeError::service_unavailable(err));
            }
            f.core_error = None;
            f.spawns += 1;
            f.backend_failed = Some(failed);
            *sink.lock().unwrap() = channels;
            let (withdrawn_tx, withdrawn_rx) = watch::channel(false);
            f.release_withdrawal = Some(withdrawn_tx.clone());
            Ok(Box::new(CaptureOutput {
                faults: faults.clone(),
                withdrawn_tx,
                withdrawn_rx,
            }) as Box<dyn SourceOutput>)
        })
    })
}

fn render_bytes(sink: &CapturedChannels, index: usize, frames: usize) -> Vec<f32> {
    let mut guard = sink.lock().unwrap();
    let mut scratch = vec![0.0f32; 256];
    let mut bytes = vec![0xAAu8; frames * FRAME_BYTES];
    fill_f32le(&mut guard[index].consumer, &mut scratch, &mut bytes);
    bytes.as_chunks::<FRAME_BYTES>().0.iter().map(|b| f32::from_le_bytes(*b)).collect()
}

async fn engine(
    enable_ch2: bool,
) -> (
    PipeWireAudioEngine,
    CapturedChannels,
    CaptureFaults,
    watch::Sender<bool>,
) {
    let sink: CapturedChannels = Arc::new(Mutex::new(Vec::new()));
    let faults = CaptureFaults::default();
    let config = PipeWireAudioConfig {
        enable_ch2,
        opus_library_path: None,
    };
    let (shut_tx, shut_rx) = watch::channel(false);
    let shut_cancel = Arc::new(AtomicBool::new(false));
    let engine = PipeWireAudioEngine::with_async_output(
        config,
        factory(sink.clone(), faults.clone()),
        shut_rx,
        shut_cancel,
    )
    .await
    .expect("engine");
    (engine, sink, faults, shut_tx)
}

#[test]
fn route_dual_primary_supports_wearer_ambient_mix_clamp_and_1lane_fallback() {
    let mut scratch = Vec::new();
    let ch1 = [0.8_f32, -0.8, 1.5, -1.5];
    let ch2 = [0.2_f32, 0.4, 1.5, -1.5];

    assert_eq!(route_dual_primary(SourceMode::Wearer, &ch1, Some(&ch2), &mut scratch), &ch1);
    assert_eq!(route_dual_primary(SourceMode::Ambient, &ch1, Some(&ch2), &mut scratch), &ch2);
    assert_eq!(route_dual_primary(SourceMode::Ambient, &ch1, None, &mut scratch), &ch1);
    assert_eq!(route_dual_primary(SourceMode::Mix, &ch1, None, &mut scratch), &ch1);
    let mixed = route_dual_primary(SourceMode::Mix, &ch1, Some(&ch2), &mut scratch);
    assert!((mixed[0] - 0.5).abs() < 1e-6);
    assert!((mixed[1] - (-0.2)).abs() < 1e-6);
    assert_eq!(mixed[2], 1.0);
    assert_eq!(mixed[3], -1.0);
}

#[tokio::test]
async fn default_single_mic_identity_and_live_source_mode_routing_with_real_opus() {
    assert!(!PipeWireAudioConfig::default().enable_ch2);
    assert_eq!(CHANNEL1_UID, "openrayneo.channel1");
    assert_eq!(CHANNEL1_NAME, "OpenRayneo iO Microphone");

    // Default single-mic mode exposes ONLY channel1 named "OpenRayneo iO Microphone".
    let (engine, sink, _, _shut) = engine(false).await;
    let devices = engine.devices();
    assert_eq!(devices.len(), 1);
    assert_eq!(
        (devices[0].uid.as_str(), devices[0].name.as_str()),
        (CHANNEL1_UID, "OpenRayneo iO Microphone")
    );
    assert_eq!(sink.lock().unwrap().len(), 1);

    engine.start_stream_owned(AudioMode::Dual48k, 1).expect("start");
    let mut enc = TestOpusEncoder::new(2);

    // 1. Default `wearer`: Ch1 carries tone (440 Hz), Ch2 silent -> primary carries tone.
    for i in 0..10 {
        let pkt = enc.encode(&sine_frame(i, &[Some(440.0), None]));
        engine.push_opus_packet_owned(&pkt, 1).expect("push wearer");
    }
    assert!(engine.status().audio_rms > 0.25);
    let pcm_wearer = render_bytes(&sink, 0, 10 * FRAME);
    assert!(rms(&pcm_wearer[4 * FRAME..]) > 0.25);

    // 2. Live switch to `ambient` (NO stream restart): Ch1 loud, Ch2 silent -> primary becomes silent.
    engine.set_source_mode(SourceMode::Ambient);
    for i in 10..20 {
        let pkt = enc.encode(&sine_frame(i, &[Some(440.0), None]));
        engine.push_opus_packet_owned(&pkt, 1).expect("push ambient silent");
    }
    assert!(engine.status().audio_rms < 0.02, "ambient RMS must follow Ch2");
    let pcm_amb_silent = render_bytes(&sink, 0, 10 * FRAME);
    assert!(rms(&pcm_amb_silent[4 * FRAME..]) < 0.02);

    // Now Ch1 silent, Ch2 carries tone -> primary carries Ch2 tone!
    for i in 20..30 {
        let pkt = enc.encode(&sine_frame(i, &[None, Some(880.0)]));
        engine.push_opus_packet_owned(&pkt, 1).expect("push ambient tone");
    }
    assert!(engine.status().audio_rms > 0.25);
    let pcm_amb_tone = render_bytes(&sink, 0, 10 * FRAME);
    assert!(rms(&pcm_amb_tone[4 * FRAME..]) > 0.25);

    // 3. Live switch to `mix`: Ch1 silent, Ch2 carries tone -> half-amplitude (~0.5 * Ch2).
    engine.set_source_mode(SourceMode::Mix);
    for i in 30..40 {
        let pkt = enc.encode(&sine_frame(i, &[None, Some(880.0)]));
        engine.push_opus_packet_owned(&pkt, 1).expect("push mix");
    }
    let mix_rms = engine.status().audio_rms;
    assert!(mix_rms > 0.10 && mix_rms < 0.25, "mix RMS expected ~half of single-tone, got {mix_rms}");
    let pcm_mix = render_bytes(&sink, 0, 10 * FRAME);
    let rendered_mix_rms = rms(&pcm_mix[4 * FRAME..]);
    assert!(rendered_mix_rms > 0.10 && rendered_mix_rms < 0.25, "rendered mix rms {rendered_mix_rms}");

    // 4. Stale owner rejected inside EngineState mutex without decoding or incrementing counters.
    let before = engine.status().audio_packets;
    let pkt = enc.encode(&sine_frame(40, &[Some(440.0), None]));
    assert_eq!(engine.push_opus_packet_owned(&pkt, 999).unwrap_err().status, 409);
    assert_eq!(engine.status().audio_packets, before);
}

#[tokio::test]
async fn mono48k_ignores_source_mode_and_enable_ch2_keeps_raw_ch2() {
    let (engine, sink, _, _shut) = engine(true).await;
    assert_eq!(engine.devices().len(), 2);
    assert_eq!(engine.devices()[1].uid, CHANNEL2_UID);

    // Mono48k (`0x0d`) MUST NOT be altered by `sourceMode = Ambient | Mix`.
    engine.set_source_mode(SourceMode::Ambient);
    engine.start_stream(AudioMode::Mono48k).expect("start mono");
    let mut mono_enc = TestOpusEncoder::new(1);
    for i in 0..10 {
        engine.push_opus_packet(&mono_enc.encode(&sine_frame(i, &[Some(440.0)]))).expect("mono push");
    }
    assert!(engine.status().audio_rms > 0.25);
    let pcm_mono = render_bytes(&sink, 0, 10 * FRAME);
    assert!(rms(&pcm_mono[4 * FRAME..]) > 0.25);
    assert!(render_bytes(&sink, 1, FRAME).iter().all(|s| *s == 0.0));

    // Dual48k with `--enable-ch2`: primary follows `wearer` (Ch1), channel2 still gets raw Ch2.
    engine.stop_stream();
    engine.set_source_mode(SourceMode::Wearer);
    engine.start_stream(AudioMode::Dual48k).expect("start dual");
    let mut dual_enc = TestOpusEncoder::new(2);
    for i in 0..10 {
        engine
            .push_opus_packet(&dual_enc.encode(&sine_frame(i, &[None, Some(880.0)])))
            .expect("dual push");
    }
    let st = engine.status();
    assert!(st.channels[0].rms < 0.02, "ch1 wearer silent");
    assert!(st.channels[1].rms > 0.25, "ch2 receives raw ambient");
    let pcm1 = render_bytes(&sink, 0, 10 * FRAME);
    let pcm2 = render_bytes(&sink, 1, 10 * FRAME);
    assert!(rms(&pcm1[4 * FRAME..]) < 0.02);
    assert!(rms(&pcm2[4 * FRAME..]) > 0.25);
}

#[tokio::test]
async fn engine_recovers_after_pipewire_error_and_awaits_withdrawal_before_respawn() {
    let (mut engine, sink, faults, _shut) = engine(true).await;
    engine = engine.with_withdraw_timeout(Duration::from_millis(60));
    engine.start_stream(AudioMode::Mono48k).expect("start");
    let mut enc = TestOpusEncoder::new(1);
    for i in 0..5 {
        engine.push_opus_packet(&enc.encode(&sine_frame(i, &[Some(440.0)]))).expect("push");
    }

    // Hold old backend withdrawal: prepare_output enters Retiring and returns 503 on timeout
    // WITHOUT registering duplicate replacement nodes.
    {
        let mut f = faults.lock().unwrap();
        f.hold_withdrawal = true;
        f.core_error = Some("PipeWire core error id=0 res=-32".into());
    }
    assert!(engine.status().error.is_some());
    assert_eq!(engine.prepare_output().await.unwrap_err().status, 503);
    assert_eq!(faults.lock().unwrap().spawns, 1, "must not respawn before old node withdraws");

    // Complete server-visible withdrawal -> background task drops old output and transitions Down.
    let release = faults.lock().unwrap().release_withdrawal.clone().unwrap();
    let _ = release.send(true);
    for _ in 0..100 {
        if faults.lock().unwrap().drops == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(faults.lock().unwrap().drops, 1);

    // PipeWire still down on next attempt -> 503, backend stays retryable.
    faults.lock().unwrap().fail_next_spawn = Some("connect to PipeWire daemon: refused".into());
    assert_eq!(engine.prepare_output().await.unwrap_err().status, 503);
    assert!(engine.status().error.unwrap().contains("refused"));

    // PipeWire is back -> prepare_output respawns cleanly and advances epoch.
    engine.prepare_output().await.expect("recovered prepare");
    let started = engine.start_stream(AudioMode::Mono48k).expect("recovered start");
    assert!(started.running && started.error.is_none());
    assert_eq!(faults.lock().unwrap().spawns, 2);
    assert!(engine.consumer_snapshot().epoch >= 2);
    for i in 0..10 {
        engine.push_opus_packet(&enc.encode(&sine_frame(i, &[Some(440.0)]))).expect("push");
    }
    let pcm = render_bytes(&sink, 0, 10 * FRAME);
    assert!(rms(&pcm[5 * FRAME..]) > 0.25);
}

#[test]
fn pipewire_stream_failure_defers_withdrawal_and_setup_cleanup_breaks_cycle() {
    use super::pipewire_source::{Control, LoopState, LoopStateCleanup, RetirePhase, StreamReadiness};
    use pipewire as pw;
    use std::cell::RefCell;
    use std::rc::Rc;

    // #16: schedule_stream_failure MUST NOT drop stored listeners/captures inline;
    // withdrawal executes only when Control::WithdrawStreams runs on the mainloop.
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None).expect("pw mainloop");
    let (ctrl_tx, ctrl_rx) = pw::channel::channel::<Control>();
    let (ready_tx, mut ready_rx) = tokio::sync::oneshot::channel();
    let dropped_inline = Arc::new(AtomicBool::new(false));
    struct FlagOnDrop(Arc<AtomicBool>);
    impl Drop for FlagOnDrop {
        fn drop(&mut self) { self.0.store(true, Ordering::SeqCst); }
    }
    let error = Arc::new(Mutex::new(None));
    let failed = Arc::new(Notify::new());
    let state = Rc::new(RefCell::new(LoopState {
        stream_states: vec![StreamReadiness::Ready],
        ready_tx: Some(ready_tx),
        barrier_released: false,
        intentional_quit: false,
        retire_phase: RetirePhase::Running,
        retire_sync_seq: None,
        streams: Vec::new(),
        stream_listeners: Vec::new(),
        watcher: None,
        test_refs: vec![Box::new(FlagOnDrop(dropped_inline.clone()))],
        error: error.clone(),
        backend_failed: failed.clone(),
    }));
    {
        let mut st = state.borrow_mut();
        st.schedule_stream_failure(0, "ch1 stream error: died".into(), &ctrl_tx);
        assert_eq!(st.retire_phase, RetirePhase::PendingWithdraw);
        assert_eq!(st.stream_states[0], StreamReadiness::Failed);
    }
    assert!(!dropped_inline.load(Ordering::SeqCst), "must NOT drop listener storage inline");
    assert!(ready_rx.try_recv().unwrap().unwrap_err().contains("died"));

    let (st_ctrl, ml_ctrl) = (state.clone(), mainloop.clone());
    let withdrew = Arc::new(AtomicBool::new(false));
    let w2 = withdrew.clone();
    let _attach = ctrl_rx.attach(mainloop.loop_(), move |msg| {
        if matches!(msg, Control::WithdrawStreams) {
            let res = {
                let mut st = st_ctrl.borrow_mut();
                st.retire_phase = RetirePhase::Withdrawing;
                st.take_resources()
            };
            drop(res);
            w2.store(true, Ordering::SeqCst);
            ml_ctrl.quit();
        }
    });
    mainloop.run();
    assert!(withdrew.load(Ordering::SeqCst) && dropped_inline.load(Ordering::SeqCst));

    // #25: LoopStateCleanup breaks strong Rc<RefCell<LoopState>> cycle on partial setup error
    // and restoring ready_slot delivers immediate Err without hanging on STARTUP_TIMEOUT.
    let (rtx, _rrx) = tokio::sync::oneshot::channel();
    let mut ready_slot = Some(rtx);
    let weak = {
        let st = Rc::new(RefCell::new(LoopState {
            stream_states: vec![StreamReadiness::Connecting; 2],
            ready_tx: ready_slot.take(),
            barrier_released: false,
            intentional_quit: false,
            retire_phase: RetirePhase::Running,
            retire_sync_seq: None,
            streams: Vec::new(),
            stream_listeners: Vec::new(),
            watcher: None,
            test_refs: Vec::new(),
            error: Arc::new(Mutex::new(None)),
            backend_failed: Arc::new(Notify::new()),
        }));
        let _cleanup = LoopStateCleanup(st.clone());
        // Simulate Ch1 listener capturing a strong Rc<RefCell<LoopState>> cycle, then Ch2 failing.
        st.borrow_mut().test_refs.push(Box::new(st.clone()));
        let weak = Rc::downgrade(&st);
        ready_slot = st.borrow_mut().ready_tx.take();
        weak
    };
    assert!(weak.upgrade().is_none(), "Ch1 LoopState cycle must be broken on Ch2 setup error");
    assert!(ready_slot.is_some(), "ready_tx must be restored for immediate error delivery");
}

#[tokio::test]
async fn idle_auto_mode_recovers_public_mic_after_pipewire_failure_without_manual_prepare() {
    use crate::session::SessionCoordinator;
    use crate::transport::FakeTransport;
    use crate::types::{DemandMode, MicModeConfig};

    let (engine, _sink, faults, _shut) = engine(false).await;
    let engine = Arc::new(engine.with_withdraw_timeout(Duration::from_millis(80)));
    let transport = Arc::new(FakeTransport::new());
    let coordinator = Arc::new(
        SessionCoordinator::new(transport, engine.clone(), Duration::from_millis(500))
            .with_mic_config(MicModeConfig { demand_mode: DemandMode::Auto, ..MicModeConfig::default() })
            .with_audio_recovery_retry(Duration::from_millis(40)),
    );
    let demand_loop = coordinator.spawn_mic_demand_loop();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(engine.consumer_snapshot().count, 0);
    assert_eq!(faults.lock().unwrap().spawns, 1);

    // Inject PipeWire runtime failure + fail first respawn attempt (proves retry timer works too!),
    // with ZERO consumers and ZERO HTTP start calls and ZERO manual prepare_output() calls!
    let notify = {
        let mut f = faults.lock().unwrap();
        f.fail_next_spawn = Some("pipewire still restarting".into());
        f.core_error = Some("PipeWire daemon restarted".into());
        f.backend_failed.clone().expect("backend_failed")
    };
    notify.notify_one();

    for _ in 0..100 {
        if faults.lock().unwrap().spawns >= 2 && engine.status().error.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(faults.lock().unwrap().spawns, 2, "idle auto mode must auto-respawn PipeWire node");
    assert!(engine.status().error.is_none());
    assert!(engine.consumer_snapshot().epoch >= 2);
    coordinator.shutdown().await;
    let _ = demand_loop.await;
}
