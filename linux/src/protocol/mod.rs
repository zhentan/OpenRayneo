// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Pure RayNeo iO wire protocol (zero I/O, zero async): framing + CRC
//! ([`codec`]), protobuf/JSON envelopes ([`protobuf`]), `0x10` pairing TLV +
//! SHA-256 auth ([`tlv`]), and v1 business messages ([`messages`]).

pub mod captions;
pub mod codec;
pub mod launcher;
pub mod messages;
pub mod native;
pub mod protobuf;
pub mod tlv;

/// RayNeo BLE GATT service.
pub const BLE_SERVICE_UUID: &str = "0000b81d-0000-1000-8000-00805f9b34fb";
/// Host → glasses write-without-response characteristic (chunk to `MTU - 3`).
pub const BLE_SEND_UUID: &str = "ea8b70d5-2bd3-49ab-9c31-9c38b2c3c4f9";
/// Glasses → host notify characteristic.
pub const BLE_RECV_UUID: &str = "7db3e235-3608-41f3-a03c-955fcbd2ea4b";
/// PairInfo read characteristic (`>= 13` bytes).
pub const BLE_PAIR_INFO_UUID: &str = "ea8b60c5-2bd3-49ab-9c31-9d38b1c5c5f9";

/// 16-byte constant appended to the cmd 24/25 SHA-256 input.
pub const AUTH_CONSTANT: [u8; 16] = [
    0x07, 0x12, 0xC8, 0xAD, 0x27, 0x74, 0x41, 0x95, 0xDE, 0x5F, 0xA1, 0xEA, 0x6D, 0x02, 0x5F, 0xB8,
];

/// Maximum payload after the 4-byte body header (`u16::MAX - 4`).
pub const MAX_FRAME_PAYLOAD: usize = 65_531;

/// Capability query / raw JSON reply.
pub const PROTO_CAPABILITIES: u8 = 0x06;
/// Native assistant (Smart Crown wake + mono Opus).
pub const PROTO_NATIVE_ASSISTANT: u8 = 0x0d;
/// Launcher, settings, dashboard, and analytics telemetry.
pub const PROTO_LAUNCHER: u8 = 0x0f;
/// Connection pairing / authentication.
pub const PROTO_PAIRING: u8 = 0x10;
/// Live captions / fixed-width `20x5` display.
pub const PROTO_CAPTIONS: u8 = 0x13;
/// HUD notification.
pub const PROTO_NOTIFICATION: u8 = 0x15;
/// Live prompt (stereo Opus audio capture).
pub const PROTO_PROMPT: u8 = 0x17;
