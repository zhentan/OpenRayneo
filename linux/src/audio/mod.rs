// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Opus decode + PipeWire virtual microphone engine.
//!
//! Creates persistent `openrayneo.channel1` ("OpenRayneo iO Microphone") and
//! opt-in `openrayneo.channel2` `Audio/Source` nodes asynchronously. Live
//! `sourceMode` routing (`wearer` / `ambient` / `mix`) applies on `Dual48k`
//! (`0x17`) packets without altering `Mono48k` (`0x0d`).

pub mod demand;
mod fake;
pub mod opus;
pub mod pipewire_source;
pub mod ring;
mod snapshot;
#[cfg(test)]
mod routing_tests;

pub use fake::FakeAudioEngine;

use crate::types::{
    AudioEngine, AudioMode, AudioStatus, BridgeError, ConsumerSnapshot, PipeWireAudioConfig,
    SourceMode, VirtualAudioDeviceInfo, VirtualMicChannelStatus,
};
use demand::ConsumerPublisher;
use futures::future::BoxFuture;
use opus::{rms, OpusDecoder48k, OpusLibrary};
use pipewire_source::{
    spawn_pipewire_sources_async, AsyncOutputFactory, SourceChannel, SourceOutput,
};
use ring::{audio_ring_pair, AudioRingProducer, SAMPLE_RATE};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{watch, Notify};

pub const CHANNEL1_UID: &str = "openrayneo.channel1";
pub const CHANNEL1_NAME: &str = "OpenRayneo iO Microphone";
pub const CHANNEL2_UID: &str = "openrayneo.channel2";
pub const CHANNEL2_NAME: &str = "OpenRayneo iO Ch2 (Ambient)";

const DEFAULT_WITHDRAW_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn channel_specs(enable_ch2: bool) -> Vec<(&'static str, &'static str)> {
    let mut specs = vec![(CHANNEL1_UID, CHANNEL1_NAME)];
    if enable_ch2 {
        specs.push((CHANNEL2_UID, CHANNEL2_NAME));
    }
    specs
}

pub(crate) fn device_info(specs: &[(&'static str, &'static str)]) -> Vec<VirtualAudioDeviceInfo> {
    specs
        .iter()
        .map(|(uid, name)| VirtualAudioDeviceInfo {
            uid: uid.to_string(),
            name: name.to_string(),
            input_channels: 1,
            output_channels: 0,
        })
        .collect()
}

/// Pure helper mixing two lanes (`0.5 * ch1 + 0.5 * ch2`, clamped to `[-1.0, 1.0]`).
pub fn route_dual_primary<'a>(
    mode: SourceMode,
    ch1: &'a [f32],
    ch2: Option<&'a [f32]>,
    scratch: &'a mut Vec<f32>,
) -> &'a [f32] {
    match (mode, ch2) {
        (SourceMode::Wearer, _) | (_, None) => ch1,
        (SourceMode::Ambient, Some(c2)) => c2,
        (SourceMode::Mix, Some(c2)) => {
            let len = ch1.len().min(c2.len());
            scratch.clear();
            scratch.reserve(len);
            for (&a, &b) in ch1[..len].iter().zip(&c2[..len]) {
                scratch.push((0.5 * a + 0.5 * b).clamp(-1.0, 1.0));
            }
            scratch.as_slice()
        }
    }
}

struct ChannelSlot {
    uid: &'static str,
    name: &'static str,
    producer: AudioRingProducer,
    rms: f32,
}

fn ring_channels(specs: &[(&'static str, &'static str)]) -> (Vec<ChannelSlot>, Vec<SourceChannel>) {
    specs
        .iter()
        .map(|&(uid, name)| {
            let (producer, consumer) = audio_ring_pair();
            (
                ChannelSlot {
                    uid,
                    name,
                    producer,
                    rms: 0.0,
                },
                SourceChannel {
                    uid,
                    name,
                    consumer,
                },
            )
        })
        .unzip()
}

enum RespawnState {
    Live(Box<dyn SourceOutput>),
    Retiring {
        id: u64,
        done: Arc<Notify>,
        reason: String,
    },
    Down(String),
}

struct EngineState {
    owner: Option<u64>,
    mode: Option<AudioMode>,
    decoder: Option<OpusDecoder48k>,
    audio_packets: u64,
    decoded_frames: u64,
    decode_errors: u64,
    audio_rms: f32,
    channels: Vec<ChannelSlot>,
    mix_scratch: Vec<f32>,
}

impl EngineState {
    fn clear_rings(&mut self) {
        for slot in &mut self.channels {
            slot.producer.clear();
            slot.rms = 0.0;
        }
        self.audio_rms = 0.0;
    }
}

/// Real engine: libopus decode -> `rtrb` rings -> persistent PipeWire `Audio/Source` nodes.
pub struct PipeWireAudioEngine {
    opus: Arc<OpusLibrary>,
    state: Mutex<EngineState>,
    output: Arc<Mutex<RespawnState>>,
    respawn_lock: tokio::sync::Mutex<()>,
    output_factory: AsyncOutputFactory,
    source_mode: AtomicU8,
    backend_epoch: AtomicU64,
    next_retire_id: AtomicU64,
    publisher: Arc<ConsumerPublisher>,
    shutdown_rx: watch::Receiver<bool>,
    shutdown_cancel: Arc<AtomicBool>,
    backend_failed: Arc<Notify>,
    withdraw_timeout: Duration,
}

impl PipeWireAudioEngine {
    /// Load libopus and create the persistent PipeWire nodes asynchronously.
    pub async fn new_async(
        config: PipeWireAudioConfig,
        shutdown_rx: watch::Receiver<bool>,
        shutdown_cancel: Arc<AtomicBool>,
    ) -> Result<Self, BridgeError> {
        let factory: AsyncOutputFactory = Arc::new(
            |channels, epoch, publisher, shut_rx, shut_cancel, failed| {
                Box::pin(async move {
                    let thread = spawn_pipewire_sources_async(
                        channels,
                        epoch,
                        publisher,
                        shut_rx,
                        shut_cancel,
                        failed,
                    )
                    .await?;
                    Ok(Box::new(thread) as Box<dyn SourceOutput>)
                })
            },
        );
        Self::with_async_output(config, factory, shutdown_rx, shutdown_cancel).await
    }

    /// Build the engine around any async output factory (used by hermetic tests).
    pub(crate) async fn with_async_output(
        config: PipeWireAudioConfig,
        factory: AsyncOutputFactory,
        shutdown_rx: watch::Receiver<bool>,
        shutdown_cancel: Arc<AtomicBool>,
    ) -> Result<Self, BridgeError> {
        let opus = OpusLibrary::load(config.opus_library_path.as_deref())?;
        let (slots, sources) = ring_channels(&channel_specs(config.enable_ch2));
        let publisher = ConsumerPublisher::new();
        let backend_failed = Arc::new(Notify::new());
        let epoch = 1u64;
        publisher.reset_epoch(epoch);
        let output = (factory)(
            sources,
            epoch,
            publisher.clone(),
            shutdown_rx.clone(),
            shutdown_cancel.clone(),
            backend_failed.clone(),
        )
        .await?;
        Ok(Self {
            opus,
            state: Mutex::new(EngineState {
                owner: None,
                mode: None,
                decoder: None,
                audio_packets: 0,
                decoded_frames: 0,
                decode_errors: 0,
                audio_rms: 0.0,
                channels: slots,
                mix_scratch: Vec::new(),
            }),
            output: Arc::new(Mutex::new(RespawnState::Live(output))),
            respawn_lock: tokio::sync::Mutex::new(()),
            output_factory: factory,
            source_mode: AtomicU8::new(SourceMode::Wearer.to_u8()),
            backend_epoch: AtomicU64::new(epoch),
            next_retire_id: AtomicU64::new(0),
            publisher,
            shutdown_rx,
            shutdown_cancel,
            backend_failed,
            withdraw_timeout: DEFAULT_WITHDRAW_TIMEOUT,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_withdraw_timeout(mut self, timeout: Duration) -> Self {
        self.withdraw_timeout = timeout;
        self
    }

    fn lock(&self) -> MutexGuard<'_, EngineState> {
        self.state.lock().expect("audio engine state lock")
    }

    fn is_shutting_down(&self) -> bool {
        *self.shutdown_rx.borrow() || self.shutdown_cancel.load(Ordering::SeqCst)
    }

    fn backend_error(&self) -> Option<String> {
        match &*self.output.lock().expect("audio output lock") {
            RespawnState::Live(output) => output.error(),
            RespawnState::Retiring { reason, .. } => Some(reason.clone()),
            RespawnState::Down(err) => Some(err.clone()),
        }
    }

    fn snapshot(&self, st: &EngineState, backend_error: Option<String>) -> AudioStatus {
        let running = st.mode.is_some();
        let channels = st
            .channels
            .iter()
            .enumerate()
            .map(|(i, slot)| {
                let stats = slot.producer.stats();
                let routed = i == 0 || st.mode == Some(AudioMode::Dual48k);
                VirtualMicChannelStatus {
                    device_uid: slot.uid.to_string(),
                    device_name: slot.name.to_string(),
                    channel: (i + 1) as u8,
                    sample_rate: SAMPLE_RATE,
                    running: running && routed && backend_error.is_none(),
                    buffered_seconds: stats.buffered_seconds(),
                    dropped_frames: stats.dropped_frames,
                    underrun_frames: stats.underrun_frames,
                    rms: slot.rms,
                    error: backend_error.clone(),
                }
            })
            .collect();
        AudioStatus {
            running,
            mode: st.mode,
            sample_rate: SAMPLE_RATE,
            audio_packets: st.audio_packets,
            decoded_seconds: st.decoded_frames as f64 / SAMPLE_RATE as f64,
            decode_errors: st.decode_errors,
            audio_rms: st.audio_rms,
            channels,
            error: backend_error,
        }
    }

    /// Awaits old backend withdrawal (`RespawnState::Retiring`) and respawns
    /// asynchronously before registering replacement PipeWire nodes.
    pub async fn ensure_output_async(&self) -> Result<(), BridgeError> {
        if self.is_shutting_down() {
            return Err(BridgeError::service_unavailable("daemon is shutting down"));
        }
        let mut shut_rx = self.shutdown_rx.clone();
        let _guard = tokio::select! {
            biased;
            _ = shut_rx.wait_for(|&s| s) => {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            guard = self.respawn_lock.lock() => guard,
        };
        if self.is_shutting_down() {
            return Err(BridgeError::service_unavailable("daemon is shutting down"));
        }

        let retiring_wait: Option<Arc<Notify>> = {
            let mut slot = self.output.lock().expect("audio output lock");
            match std::mem::replace(&mut *slot, RespawnState::Down(String::new())) {
                RespawnState::Live(out) => {
                    if let Some(reason) = out.error() {
                        out.request_quit();
                        let mut withdrawn_rx = out.withdrawn_rx();
                        let retire_id = self.next_retire_id.fetch_add(1, Ordering::SeqCst) + 1;
                        let done = Arc::new(Notify::new());
                        *slot = RespawnState::Retiring {
                            id: retire_id,
                            done: done.clone(),
                            reason: reason.clone(),
                        };
                        let output_arc = self.output.clone();
                        let mut bg_shut = self.shutdown_rx.clone();
                        let bg_done = done.clone();
                        tokio::spawn(async move {
                            tokio::select! {
                                biased;
                                _ = bg_shut.wait_for(|&s| s) => {}
                                _ = withdrawn_rx.wait_for(|&w| w) => {}
                            }
                            drop(out);
                            {
                                let mut s = output_arc.lock().expect("audio output lock");
                                if matches!(&*s, RespawnState::Retiring { id, .. } if *id == retire_id) {
                                    *s = RespawnState::Down(reason);
                                }
                            }
                            bg_done.notify_waiters();
                        });
                        Some(done)
                    } else {
                        *slot = RespawnState::Live(out);
                        return Ok(());
                    }
                }
                RespawnState::Retiring { id, done, reason } => {
                    *slot = RespawnState::Retiring {
                        id,
                        done: done.clone(),
                        reason,
                    };
                    Some(done)
                }
                RespawnState::Down(err) => {
                    *slot = RespawnState::Down(err);
                    None
                }
            }
        };

        if let Some(done) = retiring_wait {
            let notified = done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let still_retiring = matches!(
                *self.output.lock().expect("audio output lock"),
                RespawnState::Retiring { .. }
            );
            if still_retiring {
                let mut wait_shut = self.shutdown_rx.clone();
                tokio::select! {
                    biased;
                    _ = wait_shut.wait_for(|&s| s) => {
                        return Err(BridgeError::service_unavailable("daemon is shutting down"));
                    }
                    _ = notified => {}
                    _ = tokio::time::sleep(self.withdraw_timeout) => {
                        return Err(BridgeError::service_unavailable(
                            "PipeWire previous node withdrawal timed out",
                        ));
                    }
                }
            }
        }

        if self.is_shutting_down() {
            return Err(BridgeError::service_unavailable("daemon is shutting down"));
        }
        if matches!(
            *self.output.lock().expect("audio output lock"),
            RespawnState::Retiring { .. }
        ) {
            return Err(BridgeError::service_unavailable(
                "PipeWire previous node still withdrawing",
            ));
        }

        let specs: Vec<_> = self.lock().channels.iter().map(|s| (s.uid, s.name)).collect();
        let (slots, sources) = ring_channels(&specs);
        let new_epoch = self.backend_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        self.publisher.reset_epoch(new_epoch);
        match (self.output_factory)(
            sources,
            new_epoch,
            self.publisher.clone(),
            self.shutdown_rx.clone(),
            self.shutdown_cancel.clone(),
            self.backend_failed.clone(),
        )
        .await
        {
            Ok(new_out) => {
                self.lock().channels = slots;
                *self.output.lock().expect("audio output lock") = RespawnState::Live(new_out);
                Ok(())
            }
            Err(err) => {
                *self.output.lock().expect("audio output lock") =
                    RespawnState::Down(err.message.clone());
                Err(BridgeError::service_unavailable(err.message))
            }
        }
    }

    fn start_stream_inner(
        &self,
        mode: AudioMode,
        owner: Option<u64>,
    ) -> Result<AudioStatus, BridgeError> {
        if let Some(err) = self.backend_error() {
            return Err(BridgeError::service_unavailable(err));
        }
        let channels = match mode {
            AudioMode::Dual48k => 2,
            AudioMode::Mono48k => 1,
        };
        let decoder = OpusDecoder48k::new(self.opus.clone(), channels)?;
        let mut st = self.lock();
        st.clear_rings();
        st.owner = owner;
        st.mode = Some(mode);
        st.decoder = Some(decoder);
        st.audio_packets = 0;
        st.decoded_frames = 0;
        st.decode_errors = 0;
        Ok(self.snapshot(&st, None))
    }

    fn push_opus_inner(&self, opus: &[u8], expected_owner: Option<u64>) -> Result<(), BridgeError> {
        let mut guard = self.lock();
        let st = &mut *guard;
        if let Some(expected) = expected_owner {
            if st.owner != Some(expected) {
                return Err(BridgeError::conflict("audio stream owner changed"));
            }
        }
        let (Some(mode), Some(decoder)) = (st.mode, st.decoder.as_mut()) else {
            return Err(BridgeError::conflict("audio stream is not running"));
        };
        let pcm = match decoder.decode_deinterleaved_f32(opus) {
            Ok(pcm) => pcm,
            Err(err) => {
                st.decode_errors += 1;
                return Err(err);
            }
        };
        match mode {
            AudioMode::Mono48k => {
                st.channels[0].producer.push(&pcm[0]);
                st.channels[0].rms = rms(&pcm[0]);
                st.audio_rms = st.channels[0].rms;
            }
            AudioMode::Dual48k => {
                let source_mode = self.source_mode();
                let ch2 = pcm.get(1).map(Vec::as_slice);
                let primary = route_dual_primary(source_mode, &pcm[0], ch2, &mut st.mix_scratch);
                st.channels[0].producer.push(primary);
                st.channels[0].rms = rms(primary);
                st.audio_rms = st.channels[0].rms;
                if let (Some(slot2), Some(c2)) = (st.channels.get_mut(1), ch2) {
                    slot2.producer.push(c2);
                    slot2.rms = rms(c2);
                }
            }
        }
        st.audio_packets += 1;
        st.decoded_frames += pcm[0].len() as u64;
        Ok(())
    }
}

impl AudioEngine for PipeWireAudioEngine {
    fn prepare_output(&self) -> BoxFuture<'_, Result<(), BridgeError>> {
        Box::pin(self.ensure_output_async())
    }

    fn start_stream(&self, mode: AudioMode) -> Result<AudioStatus, BridgeError> {
        self.start_stream_inner(mode, None)
    }

    fn start_stream_owned(&self, mode: AudioMode, owner: u64) -> Result<AudioStatus, BridgeError> {
        self.start_stream_inner(mode, Some(owner))
    }

    fn push_opus_packet(&self, opus: &[u8]) -> Result<(), BridgeError> {
        self.push_opus_inner(opus, None)
    }

    fn push_opus_packet_owned(&self, opus: &[u8], expected_owner: u64) -> Result<(), BridgeError> {
        self.push_opus_inner(opus, Some(expected_owner))
    }

    fn stop_stream(&self) {
        let mut st = self.lock();
        st.owner = None;
        st.mode = None;
        st.decoder = None;
        st.clear_rings();
    }

    fn stop_stream_owned(&self, expected_owner: u64) {
        let mut st = self.lock();
        if st.owner == Some(expected_owner) {
            st.owner = None;
            st.mode = None;
            st.decoder = None;
            st.clear_rings();
        }
    }

    fn set_source_mode(&self, mode: SourceMode) {
        self.source_mode.store(mode.to_u8(), Ordering::SeqCst);
    }

    fn source_mode(&self) -> SourceMode {
        SourceMode::from_u8(self.source_mode.load(Ordering::SeqCst))
    }

    fn subscribe_consumers(&self) -> Option<watch::Receiver<ConsumerSnapshot>> {
        Some(self.publisher.subscribe())
    }

    fn consumer_snapshot(&self) -> ConsumerSnapshot {
        self.publisher.snapshot()
    }

    fn backend_failed_notify(&self) -> Option<Arc<Notify>> {
        Some(self.backend_failed.clone())
    }

    fn is_backend_down(&self) -> bool {
        self.backend_error().is_some()
    }

    fn begin_shutdown(&self) {
        self.shutdown_cancel.store(true, Ordering::SeqCst);
        if let RespawnState::Live(out) = &*self.output.lock().expect("audio output lock") {
            out.request_quit();
        }
    }

    fn devices(&self) -> Vec<VirtualAudioDeviceInfo> {
        let st = self.lock();
        let specs: Vec<_> = st.channels.iter().map(|s| (s.uid, s.name)).collect();
        device_info(&specs)
    }

    fn status(&self) -> AudioStatus {
        let backend_error = self.backend_error();
        let st = self.lock();
        self.snapshot(&st, backend_error)
    }
}
