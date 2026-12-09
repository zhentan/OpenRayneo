// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation
import IOBluetooth

enum WritePhase: Equatable { case notAdmitted, writing(UUID), completed, aborted }

enum WriteTimeoutAction: Equatable {
    case abortedNotSent(retiredBlocker: Bool), retiredWedged(didRetire: Bool), completedNeedsExit, alreadyAborted
}

class TrackedWriteState {
    var phase: WritePhase = .notAdmitted
    func abortIfNotAdmitted() { if phase == .notAdmitted { phase = .aborted } }
}

final class ExitOpState: TrackedWriteState {
    let deadline: Date
    init(timeout: TimeInterval = 4.0) { self.deadline = Date().addingTimeInterval(timeout); super.init() }
}

/// Per-generation RFCOMM writer owning its own writeLock, ackQueue, and coalesced visibility loop.
final class RFCOMMChannelWriter {
    let channel: IOBluetoothRFCOMMChannel; let generation: Int
    let writeLock = NSLock(); let ackQueue: DispatchQueue; let writerStateLock = NSLock()
    private var retired = false, activeWriteOpID: UUID?, writeInFlightStartedAt: Date?
    private var desiredVisibilityRev = 0, desiredForeground = true, lastSentVisibilityRev = 0, visibilityLoopRunning = false

    init(channel: IOBluetoothRFCOMMChannel, generation: Int) {
        self.channel = channel; self.generation = generation
        self.ackQueue = DispatchQueue(label: "openrayneo.transport-ack.\(generation)", qos: .userInitiated)
    }

    var isRetired: Bool { writerStateLock.lock(); defer { writerStateLock.unlock() }; return retired }
    var isUsable: Bool { !isRetired && channel.isOpen() }

    /// Pure leaf-lock state access passing raw `retired` so callers never re-enter `writerStateLock`.
    func withStateLock<T>(_ body: (_ isRetired: Bool) throws -> T) rethrows -> T {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        return try body(retired)
    }

    func markRetired(expectedOpID: UUID? = nil) -> Bool {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        if let expectedOpID, activeWriteOpID != expectedOpID { return false }
        guard !retired else { return false }
        retired = true; return true
    }

    /// Atomically inspects `phase` and conditionally retires wedged/blocking writes under ONE `writerStateLock`.
    func timeoutAction(for state: TrackedWriteState, blockerThreshold: TimeInterval = 2.0) -> WriteTimeoutAction {
        writerStateLock.lock(); defer { writerStateLock.unlock() }
        switch state.phase {
        case .notAdmitted:
            state.phase = .aborted
            if activeWriteOpID != nil, let started = writeInFlightStartedAt,
               Date().timeIntervalSince(started) >= blockerThreshold, !retired {
                retired = true; return .abortedNotSent(retiredBlocker: true)
            }
            return .abortedNotSent(retiredBlocker: false)
        case .writing(let opID):
            guard activeWriteOpID == opID else { return .alreadyAborted }
            let didRetire = !retired; retired = true
            return .retiredWedged(didRetire: didRetire)
        case .completed: return .completedNeedsExit
        case .aborted: return .alreadyAborted
        }
    }

    private func verifyAdmittableLocked(tracked: TrackedWriteState?, exitState: ExitOpState?) throws {
        if retired { throw BridgeError(status: 503, message: "RFCOMM writer retired before write") }
        if tracked?.phase == .aborted || exitState?.phase == .aborted {
            throw BridgeError(status: 504, message: "Write aborted before admission")
        }
    }

    /// Writes a frame across MTU chunks. Sets `tracked.phase = .completed` ONLY after the LAST chunk succeeds.
    func write(
        _ bytes: Data, tracked: TrackedWriteState? = nil, exitState: ExitOpState? = nil, preWriteCheck: (() -> Bool)? = nil
    ) throws {
        guard !bytes.isEmpty else { throw BridgeError(status: 503, message: "RFCOMM frame is empty") }
        guard bytes.count <= Int(UInt16.max) else { throw BridgeError(status: 413, message: "Frame is too large") }

        writeLock.lock(); defer { writeLock.unlock() }
        let opID = UUID()
        // Leaf-lock pre-check BEFORE releasing writerStateLock so preWriteCheck never nests under it.
        try withStateLock { _ in try verifyAdmittableLocked(tracked: tracked, exitState: exitState) }
        if let preWriteCheck, !preWriteCheck() {
            withStateLock { _ in tracked?.abortIfNotAdmitted(); exitState?.abortIfNotAdmitted() }
            throw BridgeError(status: 409, message: "Write cancelled before admission")
        }
        try withStateLock { _ in
            try verifyAdmittableLocked(tracked: tracked, exitState: exitState)
            activeWriteOpID = opID; writeInFlightStartedAt = Date()
            tracked?.phase = .writing(opID); exitState?.phase = .writing(opID)
        }
        defer { withStateLock { _ in if activeWriteOpID == opID { activeWriteOpID = nil; writeInFlightStartedAt = nil } } }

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

        let committed = withStateLock { retiredFlag -> Bool in
            guard !retiredFlag && activeWriteOpID == opID else { return false }
            tracked?.phase = .completed; exitState?.phase = .completed
            activeWriteOpID = nil; writeInFlightStartedAt = nil
            return true
        }
        if !committed { throw BridgeError(status: 503, message: "RFCOMM writer retired during write") }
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
