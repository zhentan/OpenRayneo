// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! In-memory `AudioEngine` for session/HTTP/integration tests (no libopus, no PipeWire).

use super::demand::ConsumerPublisher;
use super::{channel_specs, device_info};
use crate::types::{
    AudioEngine, AudioMode, AudioStatus, BridgeError, ConsumerSnapshot, SourceMode,
    VirtualAudioDeviceInfo, VirtualMicChannelStatus,
};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;

struct FakeState {
    fail_next_start: Option<BridgeError>,
    packets: Vec<Vec<u8>>,
    owner: Option<u64>,
    mode: Option<AudioMode>,
    source_mode: SourceMode,
    enable_ch2: bool,
    stop_count: u64,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            fail_next_start: None,
            packets: Vec::new(),
            owner: None,
            mode: None,
            source_mode: SourceMode::Wearer,
            enable_ch2: false,
            stop_count: 0,
        }
    }
}

/// In-memory `AudioEngine` for session/HTTP/integration tests (no libopus, no PipeWire).
pub struct FakeAudioEngine {
    state: Mutex<FakeState>,
    publisher: Arc<ConsumerPublisher>,
}

impl Default for FakeAudioEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeAudioEngine {
    pub fn new() -> Self {
        let publisher = ConsumerPublisher::new();
        publisher.reset_epoch(1);
        Self {
            state: Mutex::new(FakeState::default()),
            publisher,
        }
    }

    pub fn with_ch2(enable_ch2: bool) -> Self {
        let engine = Self::new();
        engine.lock().enable_ch2 = enable_ch2;
        engine
    }

    fn lock(&self) -> MutexGuard<'_, FakeState> {
        self.state.lock().expect("fake audio state lock")
    }

    /// Make the next `start_stream` call fail with `err` (one-shot); `None` disarms.
    pub fn set_fail_next_start(&self, err: Option<BridgeError>) {
        self.lock().fail_next_start = err;
    }

    /// Publishes a simulated PipeWire consumer count on the current epoch.
    pub fn set_consumer_count(&self, count: usize) {
        let epoch = self.publisher.snapshot().epoch;
        self.publisher.publish_count(epoch, count);
    }

    /// Advances the simulated PipeWire backend epoch (resetting count to 0).
    pub fn reset_consumer_epoch(&self, epoch: u64) {
        self.publisher.reset_epoch(epoch);
    }

    /// Packets accepted by `push_opus_packet` while a stream was active.
    pub fn pushed_packets(&self) -> Vec<Vec<u8>> {
        self.lock().packets.clone()
    }

    pub fn active_mode(&self) -> Option<AudioMode> {
        self.lock().mode
    }

    /// Number of `stop_stream` calls (including idempotent ones).
    pub fn stop_count(&self) -> u64 {
        self.lock().stop_count
    }

    fn snapshot(st: &FakeState) -> AudioStatus {
        let running = st.mode.is_some();
        let channels = channel_specs(st.enable_ch2)
            .into_iter()
            .enumerate()
            .map(|(i, (uid, name))| {
                let routed = i == 0 || st.mode == Some(AudioMode::Dual48k);
                VirtualMicChannelStatus {
                    device_uid: uid.to_string(),
                    device_name: name.to_string(),
                    channel: (i + 1) as u8,
                    sample_rate: 48_000,
                    running: running && routed,
                    buffered_seconds: 0.0,
                    dropped_frames: 0,
                    underrun_frames: 0,
                    rms: 0.0,
                    error: None,
                }
            })
            .collect();
        AudioStatus {
            running,
            mode: st.mode,
            audio_packets: st.packets.len() as u64,
            decoded_seconds: st.packets.len() as f64 * 0.02,
            channels,
            ..AudioStatus::default()
        }
    }
}

impl AudioEngine for FakeAudioEngine {
    fn start_stream(&self, mode: AudioMode) -> Result<AudioStatus, BridgeError> {
        let mut st = self.lock();
        if let Some(err) = st.fail_next_start.take() {
            return Err(err);
        }
        st.owner = None;
        st.mode = Some(mode);
        Ok(Self::snapshot(&st))
    }

    fn start_stream_owned(&self, mode: AudioMode, owner: u64) -> Result<AudioStatus, BridgeError> {
        let mut st = self.lock();
        if let Some(err) = st.fail_next_start.take() {
            return Err(err);
        }
        st.owner = Some(owner);
        st.mode = Some(mode);
        Ok(Self::snapshot(&st))
    }

    fn push_opus_packet(&self, opus: &[u8]) -> Result<(), BridgeError> {
        let mut st = self.lock();
        if st.mode.is_none() {
            return Err(BridgeError::conflict("audio stream is not running"));
        }
        st.packets.push(opus.to_vec());
        Ok(())
    }

    fn push_opus_packet_owned(&self, opus: &[u8], expected_owner: u64) -> Result<(), BridgeError> {
        let mut st = self.lock();
        if st.owner != Some(expected_owner) {
            return Err(BridgeError::conflict("audio stream owner changed"));
        }
        if st.mode.is_none() {
            return Err(BridgeError::conflict("audio stream is not running"));
        }
        st.packets.push(opus.to_vec());
        Ok(())
    }

    fn stop_stream(&self) {
        let mut st = self.lock();
        st.owner = None;
        st.mode = None;
        st.stop_count += 1;
    }

    fn stop_stream_owned(&self, expected_owner: u64) {
        let mut st = self.lock();
        if st.owner == Some(expected_owner) {
            st.owner = None;
            st.mode = None;
            st.stop_count += 1;
        }
    }

    fn set_source_mode(&self, mode: SourceMode) {
        self.lock().source_mode = mode;
    }

    fn source_mode(&self) -> SourceMode {
        self.lock().source_mode
    }

    fn subscribe_consumers(&self) -> Option<watch::Receiver<ConsumerSnapshot>> {
        Some(self.publisher.subscribe())
    }

    fn consumer_snapshot(&self) -> ConsumerSnapshot {
        self.publisher.snapshot()
    }

    fn devices(&self) -> Vec<VirtualAudioDeviceInfo> {
        device_info(&channel_specs(self.lock().enable_ch2))
    }

    fn status(&self) -> AudioStatus {
        Self::snapshot(&self.lock())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fake_audio_engine_records_packets_owners_and_consumers() {
        let fake = FakeAudioEngine::new();
        assert_eq!(fake.active_mode(), None);
        assert_eq!(fake.devices().len(), 1);
        assert_eq!(fake.devices()[0].name, "OpenRayneo iO Microphone");
        assert_eq!(fake.push_opus_packet(&[1]).unwrap_err().status, 409);

        fake.set_fail_next_start(Some(BridgeError::service_unavailable("no pipewire")));
        assert_eq!(fake.start_stream(AudioMode::Dual48k).unwrap_err().status, 503);
        assert_eq!(fake.active_mode(), None);

        let status = fake.start_stream_owned(AudioMode::Mono48k, 7).expect("start");
        assert!(status.running);
        assert_eq!(fake.push_opus_packet_owned(&[9], 6).unwrap_err().status, 409);
        fake.push_opus_packet_owned(&[1, 2, 3], 7).unwrap();
        fake.push_opus_packet_owned(&[4], 7).unwrap();
        assert_eq!(fake.pushed_packets(), vec![vec![1, 2, 3], vec![4]]);
        assert_eq!(fake.status().audio_packets, 2);

        fake.stop_stream_owned(6);
        assert_eq!(fake.active_mode(), Some(AudioMode::Mono48k));
        fake.stop_stream_owned(7);
        assert_eq!(fake.active_mode(), None);

        fake.set_consumer_count(2);
        assert_eq!(fake.consumer_snapshot().count, 2);
        fake.set_consumer_count(0);
        assert_eq!(fake.consumer_snapshot().zero_crossings, 1);
    }
}
