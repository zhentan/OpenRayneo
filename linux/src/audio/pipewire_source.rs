// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Persistent PipeWire `Audio/Source` nodes on a dedicated `std::thread`.
//!
//! Uses `MainLoopRc`/`ContextRc`/`CoreRc`/`StreamRc` with a current-state
//! `StreamReadiness` barrier, live-loop `core.sync(0) -> done` withdrawal before
//! `mainloop.quit()`, bounded non-blocking `Drop` (polling `done_rx` <= 500 ms
//! pre-shutdown and <= 25 ms once `shutdown_cancel` is set), and primary-only
//! [`RegistryWatcher`] consumer tracking.

use super::demand::{ConsumerPublisher, RegistryWatcher};
use super::ring::{AudioRingConsumer, SAMPLE_RATE};
use crate::types::BridgeError;
use futures::future::BoxFuture;
use pipewire as pw;
use pw::spa;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch, Notify};

const FRAME_BYTES: usize = std::mem::size_of::<f32>();
const SCRATCH_FRAMES: usize = 8_192;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
const DROP_POLL_SLICE: Duration = Duration::from_millis(25);
const DROP_BUDGET_NORMAL: Duration = Duration::from_millis(500);
const DROP_BUDGET_SHUTDOWN: Duration = Duration::from_millis(25);

/// One virtual microphone channel handed to an output backend.
pub(crate) struct SourceChannel {
    pub uid: &'static str,
    pub name: &'static str,
    pub consumer: AudioRingConsumer,
}

/// Owner of the RT side of every channel ring.
pub(crate) trait SourceOutput: Send + Sync {
    /// Asynchronous backend failure (PipeWire core/stream error or exited loop), if any.
    fn error(&self) -> Option<String>;
    /// Requests server-visible stream withdrawal + `core.sync(0) -> done` + loop exit.
    fn request_quit(&self);
    /// Signals `true` once the PipeWire backend has confirmed server-visible withdrawal.
    fn withdrawn_rx(&self) -> watch::Receiver<bool>;
}

/// Async factory building an output backend around fresh ring consumers.
pub(crate) type AsyncOutputFactory = Arc<
    dyn Fn(
            Vec<SourceChannel>,
            u64,
            Arc<ConsumerPublisher>,
            watch::Receiver<bool>,
            Arc<AtomicBool>,
            Arc<Notify>,
        ) -> BoxFuture<'static, Result<Box<dyn SourceOutput>, BridgeError>>
        + Send
        + Sync,
>;

/// Control messages for the PipeWire loop thread.
pub(super) enum Control {
    Quit,
    WithdrawStreams,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RetirePhase {
    Running,
    PendingWithdraw,
    Withdrawing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamReadiness {
    Connecting,
    Ready,
    Failed,
}

/// Running PipeWire thread with its persistent `Audio/Source` nodes.
pub(crate) struct PipeWireSourceThread {
    control: Arc<pw::channel::Sender<Control>>,
    done_rx: Mutex<mpsc::Receiver<()>>,
    join: Mutex<Option<JoinHandle<()>>>,
    error: Arc<Mutex<Option<String>>>,
    withdrawn_rx: watch::Receiver<bool>,
    shutdown_cancel: Arc<AtomicBool>,
}

impl SourceOutput for PipeWireSourceThread {
    fn error(&self) -> Option<String> {
        let error = self.error.lock().expect("pipewire error lock").clone();
        error.or_else(|| {
            self.join
                .lock()
                .expect("pipewire join lock")
                .as_ref()
                .is_some_and(JoinHandle::is_finished)
                .then(|| "PipeWire loop thread exited".to_string())
        })
    }

    fn request_quit(&self) {
        let _ = self.control.send(Control::Quit);
    }

    fn withdrawn_rx(&self) -> watch::Receiver<bool> {
        self.withdrawn_rx.clone()
    }
}

fn bounded_wait_thread_exit(
    done_rx: &mpsc::Receiver<()>,
    join: JoinHandle<()>,
    shutdown_cancel: &AtomicBool,
) {
    let started = Instant::now();
    loop {
        let budget = if shutdown_cancel.load(Ordering::SeqCst) {
            DROP_BUDGET_SHUTDOWN
        } else {
            DROP_BUDGET_NORMAL
        };
        let Some(remaining) = budget.checked_sub(started.elapsed()) else {
            tracing::warn!("PipeWire thread wedged during Drop; detaching to non-blocking reaper");
            drop(join);
            return;
        };
        match done_rx.recv_timeout(remaining.min(DROP_POLL_SLICE)) {
            Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                let _ = join.join();
                return;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

impl Drop for PipeWireSourceThread {
    fn drop(&mut self) {
        let _ = self.control.send(Control::Quit);
        if let Some(join) = self.join.get_mut().expect("pipewire join lock").take() {
            let rx = self.done_rx.get_mut().expect("pipewire done_rx lock");
            bounded_wait_thread_exit(rx, join, &self.shutdown_cancel);
        }
    }
}

struct ThreadExitSignal {
    withdrawn_tx: watch::Sender<bool>,
    done_tx: mpsc::Sender<()>,
}

impl Drop for ThreadExitSignal {
    fn drop(&mut self) {
        let _ = self.withdrawn_tx.send(true);
        let _ = self.done_tx.send(());
    }
}

/// Async spawn of the PipeWire thread: races readiness against `shutdown_rx` and `STARTUP_TIMEOUT`.
pub(crate) async fn spawn_pipewire_sources_async(
    channels: Vec<SourceChannel>,
    epoch: u64,
    publisher: Arc<ConsumerPublisher>,
    mut shutdown_rx: watch::Receiver<bool>,
    shutdown_cancel: Arc<AtomicBool>,
    backend_failed: Arc<Notify>,
) -> Result<PipeWireSourceThread, BridgeError> {
    if *shutdown_rx.borrow() || shutdown_cancel.load(Ordering::SeqCst) {
        return Err(BridgeError::service_unavailable("daemon is shutting down"));
    }
    let (control_tx, control_rx) = pw::channel::channel::<Control>();
    let control_tx = Arc::new(control_tx);
    let thread_control = control_tx.clone();
    let (ready_tx, ready_rx) = oneshot::channel::<Result<(), String>>();
    let (withdrawn_tx, withdrawn_rx) = watch::channel(false);
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let error = Arc::new(Mutex::new(None));
    let thread_error = error.clone();
    let thread_failed = backend_failed.clone();
    let join = std::thread::Builder::new()
        .name("openrayneo-pipewire".to_string())
        .spawn(move || {
            let _exit = ThreadExitSignal { withdrawn_tx, done_tx };
            let mut ready_slot = Some(ready_tx);
            if let Err(err) = run_loop(
                channels, epoch, publisher, thread_control, control_rx,
                &mut ready_slot, thread_error.clone(), thread_failed.clone(),
            ) {
                *thread_error.lock().expect("pipewire error lock") = Some(err.clone());
                if let Some(tx) = ready_slot.take() {
                    let _ = tx.send(Err(err));
                } else {
                    thread_failed.notify_one();
                }
            }
        })
        .map_err(|e| BridgeError::internal(format!("spawn PipeWire thread: {e}")))?;

    let thread = PipeWireSourceThread {
        control: control_tx, done_rx: Mutex::new(done_rx), join: Mutex::new(Some(join)),
        error, withdrawn_rx, shutdown_cancel,
    };

    tokio::select! {
        biased;
        _ = shutdown_rx.wait_for(|&s| s) => {
            thread.request_quit(); drop(thread);
            Err(BridgeError::service_unavailable("daemon is shutting down"))
        }
        res = ready_rx => match res {
            Ok(Ok(())) => Ok(thread),
            Ok(Err(err)) => { drop(thread); Err(BridgeError::service_unavailable(format!("PipeWire virtual microphone setup failed: {err}"))) }
            Err(_) => { drop(thread); Err(BridgeError::service_unavailable("PipeWire virtual microphone thread exited before ready")) }
        },
        _ = tokio::time::sleep(STARTUP_TIMEOUT) => {
            thread.request_quit(); drop(thread);
            Err(BridgeError::service_unavailable("PipeWire virtual microphone setup timed out"))
        }
    }
}

pub(super) struct RenderState {
    consumer: AudioRingConsumer,
    scratch: Vec<f32>,
}

pub(super) struct LoopState {
    pub(super) stream_states: Vec<StreamReadiness>,
    pub(super) ready_tx: Option<oneshot::Sender<Result<(), String>>>,
    pub(super) barrier_released: bool,
    pub(super) intentional_quit: bool,
    pub(super) retire_phase: RetirePhase,
    pub(super) retire_sync_seq: Option<spa::utils::result::AsyncSeq>,
    pub(super) streams: Vec<pw::stream::StreamRc>,
    pub(super) stream_listeners: Vec<pw::stream::StreamListener<RenderState>>,
    pub(super) watcher: Option<RegistryWatcher>,
    #[cfg(test)]
    pub(super) test_refs: Vec<Box<dyn std::any::Any>>,
    pub(super) error: Arc<Mutex<Option<String>>>,
    pub(super) backend_failed: Arc<Notify>,
}

pub(super) type LoopResources = (
    Vec<pw::stream::StreamListener<RenderState>>,
    Vec<pw::stream::StreamRc>,
    Option<RegistryWatcher>,
    Vec<Box<dyn std::any::Any>>,
);

impl LoopState {
    fn record_error_and_signal(&mut self, msg: String) {
        let mut lock = self.error.lock().expect("pipewire error lock");
        if lock.is_none() {
            *lock = Some(msg.clone());
        }
        drop(lock);
        if let Some(tx) = self.ready_tx.take() {
            let _ = tx.send(Err(msg));
        } else {
            self.backend_failed.notify_one();
        }
    }

    pub(super) fn take_resources(&mut self) -> LoopResources {
        #[cfg(test)]
        let extra = std::mem::take(&mut self.test_refs);
        #[cfg(not(test))]
        let extra = Vec::new();
        (
            std::mem::take(&mut self.stream_listeners),
            std::mem::take(&mut self.streams),
            self.watcher.take(),
            extra,
        )
    }

    /// Records stream failure and defers withdrawal to the loop channel so the
    /// executing stream callback never drops its own listener/captures inline.
    pub(super) fn schedule_stream_failure(
        &mut self,
        idx: usize,
        msg: String,
        control_tx: &pw::channel::Sender<Control>,
    ) {
        self.stream_states[idx] = StreamReadiness::Failed;
        self.record_error_and_signal(msg);
        if self.retire_phase == RetirePhase::Running {
            self.retire_phase = RetirePhase::PendingWithdraw;
            let _ = control_tx.send(Control::WithdrawStreams);
        }
    }
}

/// Breaks any `LoopState -> stream_listeners -> Rc<RefCell<LoopState>>` cycle on
/// every exit path (including partial stream-setup errors).
pub(super) struct LoopStateCleanup(pub(super) Rc<RefCell<LoopState>>);

impl Drop for LoopStateCleanup {
    fn drop(&mut self) {
        let resources = self.0.borrow_mut().take_resources();
        drop(resources);
    }
}

/// Destroys streams & registry watcher outside any stream callback and issues
/// `core.sync(0) -> done` before quitting so node withdrawal is server-visible.
fn withdraw_streams(
    state: &Rc<RefCell<LoopState>>,
    core: &pw::core::CoreRc,
    mainloop: &pw::main_loop::MainLoopRc,
) {
    let resources = {
        let mut st = state.borrow_mut();
        if st.retire_phase == RetirePhase::Withdrawing {
            return;
        }
        st.retire_phase = RetirePhase::Withdrawing;
        st.take_resources()
    };
    drop(resources);
    match core.sync(0) {
        Ok(seq) => state.borrow_mut().retire_sync_seq = Some(seq),
        Err(_) => mainloop.quit(),
    }
}

#[allow(clippy::too_many_arguments)]
fn run_loop(
    channels: Vec<SourceChannel>,
    epoch: u64,
    publisher: Arc<ConsumerPublisher>,
    control_tx: Arc<pw::channel::Sender<Control>>,
    control_rx: pw::channel::Receiver<Control>,
    ready_slot: &mut Option<oneshot::Sender<Result<(), String>>>,
    error: Arc<Mutex<Option<String>>>,
    backend_failed: Arc<Notify>,
) -> Result<(), String> {
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None).map_err(|e| format!("main loop: {e}"))?;
    let context =
        pw::context::ContextRc::new(&mainloop, None).map_err(|e| format!("context: {e}"))?;
    let core = context
        .connect_rc(None)
        .map_err(|e| format!("connect to PipeWire daemon: {e}"))?;

    let count = channels.len();
    let state = Rc::new(RefCell::new(LoopState {
        stream_states: vec![StreamReadiness::Connecting; count],
        ready_tx: ready_slot.take(),
        barrier_released: false,
        intentional_quit: false,
        retire_phase: RetirePhase::Running,
        retire_sync_seq: None,
        streams: Vec::with_capacity(count),
        stream_listeners: Vec::with_capacity(count),
        watcher: None,
        #[cfg(test)]
        test_refs: Vec::new(),
        error,
        backend_failed,
    }));
    let _cleanup = LoopStateCleanup(state.clone());

    let (st_done, ml_done, st_err, ml_err) =
        (state.clone(), mainloop.clone(), state.clone(), mainloop.clone());
    let _core_listener = core
        .add_listener_local()
        .done(move |id, seq| {
            let mut st = st_done.borrow_mut();
            if id == pw::core::PW_ID_CORE && st.retire_sync_seq == Some(seq) {
                st.retire_sync_seq = None;
                ml_done.quit();
            }
        })
        .error(move |id, seq, res, message| {
            if id != pw::core::PW_ID_CORE {
                tracing::debug!(id, seq, res, message, "ignoring non-core PipeWire proxy error");
                return;
            }
            let resources = {
                let mut st = st_err.borrow_mut();
                st.record_error_and_signal(format!("PipeWire core error id={id} res={res}: {message}"));
                st.retire_phase = RetirePhase::Withdrawing;
                st.take_resources()
            };
            drop(resources);
            ml_err.quit();
        })
        .register();

    let (st_ctrl, core_ctrl, ml_ctrl) = (state.clone(), core.clone(), mainloop.clone());
    let _control = control_rx.attach(mainloop.loop_(), move |msg| match msg {
        Control::Quit => {
            st_ctrl.borrow_mut().intentional_quit = true;
            withdraw_streams(&st_ctrl, &core_ctrl, &ml_ctrl);
        }
        Control::WithdrawStreams => withdraw_streams(&st_ctrl, &core_ctrl, &ml_ctrl),
    });

    let setup = (|| -> Result<(), String> {
        for (idx, channel) in channels.into_iter().enumerate() {
            let stream = pw::stream::StreamRc::new(core.clone(), channel.uid, node_properties(&channel))
                .map_err(|e| format!("create stream {}: {e}", channel.uid))?;
            let (st_cb, core_cb, ctrl_cb, pub_cb, uid) =
                (state.clone(), core.clone(), control_tx.clone(), publisher.clone(), channel.uid);
            let listener = stream
                .add_local_listener_with_user_data(RenderState {
                    consumer: channel.consumer,
                    scratch: vec![0.0; SCRATCH_FRAMES],
                })
                .state_changed(move |stream_ref, _, old, new| {
                    let mut st = st_cb.borrow_mut();
                    if st.retire_phase != RetirePhase::Running {
                        return;
                    }
                    match new {
                        pw::stream::StreamState::Paused | pw::stream::StreamState::Streaming => {
                            st.stream_states[idx] = StreamReadiness::Ready;
                            if idx == 0 && st.watcher.is_none() {
                                let nid = stream_ref.node_id();
                                if nid != pw::constants::ID_ANY {
                                    match RegistryWatcher::attach(&core_cb, nid, epoch, pub_cb.clone()) {
                                        Ok(w) => st.watcher = Some(w),
                                        Err(err) => tracing::warn!("{err}"),
                                    }
                                }
                            }
                            if !st.barrier_released
                                && st.stream_states.iter().all(|s| *s == StreamReadiness::Ready)
                            {
                                st.barrier_released = true;
                                if let Some(tx) = st.ready_tx.take() {
                                    let _ = tx.send(Ok(()));
                                }
                            }
                        }
                        pw::stream::StreamState::Connecting => {
                            st.stream_states[idx] = StreamReadiness::Connecting;
                        }
                        pw::stream::StreamState::Error(msg) => {
                            st.schedule_stream_failure(
                                idx,
                                format!("{uid} stream error: {msg}"),
                                &ctrl_cb,
                            );
                        }
                        pw::stream::StreamState::Unconnected => {
                            if !st.intentional_quit && old != pw::stream::StreamState::Unconnected {
                                st.schedule_stream_failure(
                                    idx,
                                    format!("{uid} stream unexpectedly unconnected"),
                                    &ctrl_cb,
                                );
                            } else {
                                st.stream_states[idx] = StreamReadiness::Connecting;
                            }
                        }
                    }
                })
                .process(render_quantum)
                .register()
                .map_err(|e| format!("register stream listener {}: {e}", channel.uid))?;
            let format = mono_f32_format()?;
            let mut params = [spa::pod::Pod::from_bytes(&format).ok_or("invalid format pod")?];
            stream
                .connect(
                    spa::utils::Direction::Output,
                    None,
                    pw::stream::StreamFlags::MAP_BUFFERS | pw::stream::StreamFlags::RT_PROCESS,
                    &mut params,
                )
                .map_err(|e| format!("connect stream {}: {e}", channel.uid))?;
            let mut st = state.borrow_mut();
            st.streams.push(stream);
            st.stream_listeners.push(listener);
        }
        Ok(())
    })();
    if let Err(err) = setup {
        *ready_slot = state.borrow_mut().ready_tx.take();
        return Err(err);
    }
    mainloop.run();
    Ok(())
}

fn node_properties(channel: &SourceChannel) -> pw::properties::PropertiesBox {
    let mut props = pw::properties::PropertiesBox::new();
    for (k, v) in [
        (*pw::keys::MEDIA_TYPE, "Audio"), (*pw::keys::MEDIA_CATEGORY, "Capture"),
        (*pw::keys::MEDIA_ROLE, "Communication"), (*pw::keys::MEDIA_CLASS, "Audio/Source"),
        (*pw::keys::NODE_NAME, channel.uid), (*pw::keys::NODE_DESCRIPTION, channel.name),
        (*pw::keys::AUDIO_CHANNELS, "1"), (*pw::keys::AUDIO_FORMAT, "F32LE"),
        ("audio.position", "MONO"),
    ] { props.insert(k, v); }
    props.insert(*pw::keys::AUDIO_RATE, SAMPLE_RATE.to_string());
    props.insert(*pw::keys::NODE_LATENCY, format!("1024/{SAMPLE_RATE}"));
    props
}

fn mono_f32_format() -> Result<Vec<u8>, String> {
    let mut info = spa::param::audio::AudioInfoRaw::new();
    info.set_format(spa::param::audio::AudioFormat::F32LE);
    info.set_rate(SAMPLE_RATE);
    info.set_channels(1);
    let mut position = [0; spa::param::audio::MAX_CHANNELS];
    position[0] = spa::sys::SPA_AUDIO_CHANNEL_MONO;
    info.set_position(position);
    let object = spa::pod::Value::Object(spa::pod::Object {
        type_: spa::sys::SPA_TYPE_OBJECT_Format,
        id: spa::sys::SPA_PARAM_EnumFormat,
        properties: info.into(),
    });
    spa::pod::serialize::PodSerializer::serialize(std::io::Cursor::new(Vec::new()), &object)
        .map(|(cursor, _)| cursor.into_inner())
        .map_err(|e| format!("serialize format pod: {e:?}"))
}

/// RT process callback: fill one dequeued buffer from the ring. No locks, no allocation.
fn render_quantum(stream: &pw::stream::Stream, state: &mut RenderState) {
    let Some(mut buffer) = stream.dequeue_buffer() else {
        return;
    };
    let requested = buffer.requested() as usize;
    let datas = buffer.datas_mut();
    let Some(data) = datas.first_mut() else {
        return;
    };
    let frames = match data.data() {
        Some(bytes) => {
            let capacity = bytes.len() / FRAME_BYTES;
            let frames = if requested > 0 { requested.min(capacity) } else { capacity };
            fill_f32le(&mut state.consumer, &mut state.scratch, &mut bytes[..frames * FRAME_BYTES]);
            frames
        }
        None => 0,
    };
    let chunk = data.chunk_mut();
    *chunk.offset_mut() = 0;
    *chunk.stride_mut() = FRAME_BYTES as i32;
    *chunk.size_mut() = (frames * FRAME_BYTES) as u32;
}

pub(crate) fn fill_f32le(consumer: &mut AudioRingConsumer, scratch: &mut [f32], bytes: &mut [u8]) {
    for out in bytes.chunks_mut(scratch.len() * FRAME_BYTES) {
        let block = &mut scratch[..out.len() / FRAME_BYTES];
        consumer.render(block);
        for (dst, sample) in out.as_chunks_mut::<FRAME_BYTES>().0.iter_mut().zip(block.iter()) {
            dst.copy_from_slice(&sample.to_le_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::ring::{audio_ring_pair, RING_PRIME_SAMPLES};
    use super::*;

    #[test]
    fn pipewire_fill_f32le_renders_in_scratch_pieces_and_bounded_drop_detaches() {
        let (mut tx, mut rx) = audio_ring_pair();
        let samples: Vec<f32> = (0..(RING_PRIME_SAMPLES + 1_000))
            .map(|i| i as f32 * 0.25)
            .collect();
        tx.push(&samples);
        let mut scratch = vec![0.0f32; 512];
        let mut bytes = vec![0u8; 2_500 * FRAME_BYTES];
        fill_f32le(&mut rx, &mut scratch, &mut bytes);
        let decoded: Vec<f32> = bytes.as_chunks::<FRAME_BYTES>().0.iter().map(|b| f32::from_le_bytes(*b)).collect();
        assert_eq!(decoded, samples[..2_500]);
        let format = mono_f32_format().expect("format pod");
        assert!(spa::pod::Pod::from_bytes(&format).is_some());

        // Bounded drop under shutdown_cancel=true returns in <= 75 ms even on a wedged thread.
        let (_done_tx, done_rx) = mpsc::channel::<()>();
        let gate = Arc::new(AtomicBool::new(false));
        let g2 = gate.clone();
        let wedged = std::thread::spawn(move || {
            while !g2.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
        });
        let shutdown_cancel = AtomicBool::new(true);
        let started = Instant::now();
        bounded_wait_thread_exit(&done_rx, wedged, &shutdown_cancel);
        assert!(started.elapsed() < Duration::from_millis(100));
        gate.store(true, Ordering::SeqCst);
    }
}
