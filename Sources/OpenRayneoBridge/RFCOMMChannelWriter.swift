// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation
import IOBluetooth

enum WritePhase: Equatable {
    case notAdmitted, writing(UUID), completed, aborted
}

final class TrackedWriteState {
    var phase: WritePhase = .notAdmitted
}

final class ExitOpState {
    var phase: WritePhase = .notAdmitted
    let deadline: Date
    init(timeout: TimeInterval = 4.0) { self.deadline = Date().addingTimeInterval(timeout) }
}

/// Per-generation RFCOMM writer owning its own writeLock, ackQueue, and coalesced visibility loop.
final class RFCOMMChannelWriter {
    let channel: IOBluetoothRFCOMMChannel
    let generation: Int
    let writeLock = NSLock()
    let ackQueue: DispatchQueue
    let writerStateLock = NSLock()

    private var retired = false
    private var activeWriteOpID: UUID?
    private var writeInFlightStartedAt: Date?
    private var desiredVisibilityRev = 0
    private var desiredForeground = true
    private var lastSentVisibilityRev = 0
    private var visibilityLoopRunning = false

    init(channel: IOBluetoothRFCOMMChannel, generation: Int) {
        self.channel = channel
        self.generation = generation
        self.ackQueue = DispatchQueue(label: "openrayneo.transport-ack.\(generation)", qos: .userInitiated)
    }

    var isRetired: Bool { writerStateLock.lock(); defer { writerStateLock.unlock() }; return retired }
    var isUsable: Bool { !isRetired && channel.isOpen() }

    func markRetired(expectedOpID: UUID? = nil) -> Bool {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        if let expectedOpID, activeWriteOpID != expectedOpID { return false }
        guard !retired else { return false }
        retired = true
        return true
    }

    func stalledBlockerOpID(threshold: TimeInterval = 2.0) -> UUID? {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        guard let opID = activeWriteOpID, let started = writeInFlightStartedAt,
              Date().timeIntervalSince(started) >= threshold else { return nil }
        return opID
    }

    /// Atomically inspects `phase` on timeout; transitions `.notAdmitted -> .aborted` and returns (priorPhase, stalledBlocker).
    func handleTimeout(for state: TrackedWriteState, blockerThreshold: TimeInterval = 2.0) -> (WritePhase, UUID?) {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        let prior = state.phase
        if prior == .notAdmitted { state.phase = .aborted }
        let stalled: UUID? = activeWriteOpID.flatMap { id in
            guard let started = writeInFlightStartedAt, Date().timeIntervalSince(started) >= blockerThreshold else { return nil }
            return id
        }
        return (prior, stalled)
    }

    func handleExitTimeout(for exitState: ExitOpState, blockerThreshold: TimeInterval = 2.0) -> (WritePhase, UUID?) {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        let prior = exitState.phase
        if prior == .notAdmitted { exitState.phase = .aborted }
        let stalled: UUID? = activeWriteOpID.flatMap { id in
            guard let started = writeInFlightStartedAt, Date().timeIntervalSince(started) >= blockerThreshold else { return nil }
            return id
        }
        return (prior, stalled)
    }

    /// Writes a frame across MTU chunks. Sets `tracked.phase = .completed` ONLY after the LAST chunk succeeds.
    func write(
        _ bytes: Data,
        tracked: TrackedWriteState? = nil,
        exitState: ExitOpState? = nil,
        preWriteCheck: (() -> Bool)? = nil
    ) throws {
        guard !bytes.isEmpty else { throw BridgeError(status: 503, message: "RFCOMM frame is empty") }
        guard bytes.count <= Int(UInt16.max) else { throw BridgeError(status: 413, message: "Frame is too large") }

        writeLock.lock(); defer { writeLock.unlock() }
        let opID = UUID()
        writerStateLock.lock()
        if retired { writerStateLock.unlock(); throw BridgeError(status: 503, message: "RFCOMM writer retired before write") }
        if tracked?.phase == .aborted || exitState?.phase == .aborted {
            writerStateLock.unlock(); throw BridgeError(status: 504, message: "Write aborted before admission")
        }
        if let preWriteCheck, !preWriteCheck() {
            tracked?.phase = .aborted; exitState?.phase = .aborted
            writerStateLock.unlock(); throw BridgeError(status: 409, message: "Write cancelled before admission")
        }
        activeWriteOpID = opID; writeInFlightStartedAt = Date()
        tracked?.phase = .writing(opID); exitState?.phase = .writing(opID)
        writerStateLock.unlock()

        defer {
            writerStateLock.lock()
            if activeWriteOpID == opID { activeWriteOpID = nil; writeInFlightStartedAt = nil }
            writerStateLock.unlock()
        }

        guard channel.isOpen() else { throw BridgeError(status: 503, message: "RFCOMM channel is not open") }
        let mtu = Int(channel.getMTU())
        guard mtu > 0 else { throw BridgeError(status: 503, message: "RFCOMM channel has no usable MTU") }

        var offset = 0
        while offset < bytes.count {
            if isRetired { throw BridgeError(status: 503, message: "RFCOMM writer retired during write") }
            let count = min(mtu, bytes.count - offset)
            let result = bytes.withUnsafeBytes { raw -> IOReturn in
                guard let base = raw.baseAddress else { return kIOReturnBadArgument }
                return channel.writeSync(UnsafeMutableRawPointer(mutating: base.advanced(by: offset)), length: UInt16(count))
            }
            guard result == kIOReturnSuccess else {
                throw BridgeError(status: 503, message: "RFCOMM write failed at byte \(offset): \(result)")
            }
            offset += count
        }

        writerStateLock.lock()
        tracked?.phase = .completed; exitState?.phase = .completed
        writerStateLock.unlock()
    }

    func requestVisibility(
        foreground: Bool,
        sequenceProvider: @escaping () -> UInt16,
        onResult: @escaping (_ foreground: Bool, _ generation: Int, _ error: String?) -> Void,
        onWriteFailure: @escaping (_ writer: RFCOMMChannelWriter, _ reason: String) -> Void
    ) {
        writerStateLock.lock()
        guard !retired else { writerStateLock.unlock(); return }
        desiredForeground = foreground; desiredVisibilityRev += 1
        guard !visibilityLoopRunning else { writerStateLock.unlock(); return }
        visibilityLoopRunning = true
        writerStateLock.unlock()

        ackQueue.async { [weak self] in
            guard let self else { return }
            while true {
                self.writerStateLock.lock()
                if self.retired || self.lastSentVisibilityRev == self.desiredVisibilityRev {
                    self.visibilityLoopRunning = false; self.writerStateLock.unlock(); return
                }
                let rev = self.desiredVisibilityRev, target = self.desiredForeground
                self.writerStateLock.unlock()
                do {
                    try self.write(ProtocolCodec.appVisibilityFrame(sequence: sequenceProvider(), foreground: target))
                    self.writerStateLock.lock(); self.lastSentVisibilityRev = rev; self.writerStateLock.unlock()
                    onResult(target, self.generation, nil)
                } catch {
                    let msg = (error as? BridgeError)?.message ?? error.localizedDescription
                    onResult(target, self.generation, msg); onWriteFailure(self, msg)
                    self.writerStateLock.lock(); self.visibilityLoopRunning = false; self.writerStateLock.unlock()
                    return
                }
            }
        }
    }
}
