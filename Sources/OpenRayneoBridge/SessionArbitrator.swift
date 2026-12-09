// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation

enum SessionOwner: Equatable {
    case idle
    case virtualMicStarting(UUID)
    case virtualMicActive(UUID)
    case asr(UUID)
    case wavRecording(UUID)
    case assistantAudio(UUID)
    case nativeAssistantStarting(UUID, generation: Int)
    case nativeAssistantCapturing(UUID, generation: Int)
    case nativeAssistantUncertain(generation: Int)
    case lifeLogObserving
    case lifeLogFinalizing
    case nativeRecording
    case teleprompter
    case promptText
    case captions

    var isVirtualMic: Bool { if case .virtualMicStarting = self { return true }; if case .virtualMicActive = self { return true }; return false }
    var isNativeAssistant: Bool { switch self { case .nativeAssistantStarting, .nativeAssistantCapturing, .nativeAssistantUncertain: return true; default: return false } }
    var isAudioSpeech: Bool { switch self { case .virtualMicStarting, .virtualMicActive, .asr, .wavRecording, .assistantAudio: return true; default: return false } }
    var cancellationScope: String {
        switch self {
        case .idle: return ""
        case .virtualMicStarting, .virtualMicActive: return "virtualMic"
        case .asr, .wavRecording: return "asrOrRecording"
        case .assistantAudio: return "assistant"
        case .nativeAssistantStarting, .nativeAssistantCapturing, .nativeAssistantUncertain: return "nativeAssistant"
        case .lifeLogObserving, .lifeLogFinalizing: return "lifeLog"
        case .nativeRecording: return "nativeRecording"
        case .teleprompter: return "teleprompter"
        case .promptText: return "promptText"
        case .captions: return "captions"
        }
    }
}

/// Leaf-lock arbitrator coordinating mutually exclusive glasses audio & display owners across controllers,
/// plus bounded clientOperationID cancellation tombstones for race-free DesktopBridge shutdown/cleanup.
final class SessionArbitrator {
    private static let maxCancelledTombstones = 64

    private let arbitratorLock = NSLock()
    private var owner: SessionOwner = .idle
    private var peerBusy: Set<String> = []
    private var replacementToken: UUID?
    private var replacementCancelled = false
    private var cancelledOperations: [String] = []
    private var changeHandler: (() -> Void)?

    func setChangeHandler(_ handler: (() -> Void)?) { arbitratorLock.lock(); changeHandler = handler; arbitratorLock.unlock() }
    var currentOwner: SessionOwner { arbitratorLock.lock(); defer { arbitratorLock.unlock() }; return owner }
    var hasActiveReplacement: Bool { arbitratorLock.lock(); defer { arbitratorLock.unlock() }; return replacementToken != nil }

    func setPeerBusy(_ activity: String, active: Bool) {
        var notify: (() -> Void)?
        arbitratorLock.lock()
        let changed = active ? peerBusy.insert(activity).inserted : (peerBusy.remove(activity) != nil)
        if changed { notify = changeHandler }
        arbitratorLock.unlock()
        notify?()
    }

    func recordCancelledClientOperation(_ clientOperationID: String, scope: String = "") {
        guard !clientOperationID.isEmpty else { return }
        let key = "\(scope):\(clientOperationID)"
        arbitratorLock.lock()
        if !cancelledOperations.contains(key) {
            cancelledOperations.append(key)
            if cancelledOperations.count > Self.maxCancelledTombstones {
                cancelledOperations.removeFirst(cancelledOperations.count - Self.maxCancelledTombstones)
            }
        }
        arbitratorLock.unlock()
    }

    func isClientOperationCancelled(_ clientOperationID: String?, scope: String = "") -> Bool {
        guard let id = clientOperationID, !id.isEmpty else { return false }
        arbitratorLock.lock(); defer { arbitratorLock.unlock() }
        return cancelledOperations.contains("\(scope):\(id)") || (!scope.isEmpty && cancelledOperations.contains(":\(id)"))
    }

    @discardableResult
    func acquire(
        _ next: SessionOwner,
        clientOperationID: String? = nil,
        replacementToken requiredToken: UUID? = nil,
        allowCurrent: (SessionOwner) -> Bool = { $0 == .idle },
        allowPeerBusy: String? = nil
    ) throws -> SessionOwner {
        var notify: (() -> Void)?
        arbitratorLock.lock()
        let scope = next.cancellationScope
        if let id = clientOperationID, !id.isEmpty,
           (cancelledOperations.contains("\(scope):\(id)") || cancelledOperations.contains(":\(id)")) {
            arbitratorLock.unlock()
            throw BridgeError(status: 409, message: "Request was cancelled before activation")
        }
        if let requiredToken {
            guard replacementToken == requiredToken, !replacementCancelled else {
                arbitratorLock.unlock()
                throw BridgeError(status: 409, message: "Replacement session was cancelled or superseded")
            }
        } else if replacementToken != nil {
            arbitratorLock.unlock()
            throw BridgeError(status: 409, message: "A virtual microphone replacement is already in progress")
        }
        if let blocking = peerBusy.first(where: { $0 != allowPeerBusy }) {
            arbitratorLock.unlock()
            throw BridgeError(status: 409, message: blocking == "nativeRecording" ? "Native recording is active" : "Stop the teleprompter session first")
        }
        guard allowCurrent(owner) else {
            let current = owner
            arbitratorLock.unlock()
            throw BridgeError(status: 409, message: Self.conflictMessage(for: current))
        }
        let prior = owner
        owner = next
        if let allowPeerBusy { peerBusy.remove(allowPeerBusy) }
        notify = changeHandler
        arbitratorLock.unlock()
        notify?()
        return prior
    }

    @discardableResult
    func transition(from expected: SessionOwner, to next: SessionOwner) -> Bool {
        var notify: (() -> Void)?
        arbitratorLock.lock()
        guard owner == expected else { arbitratorLock.unlock(); return false }
        owner = next
        notify = changeHandler
        arbitratorLock.unlock()
        notify?()
        return true
    }

    func transitionIfMatching(_ predicate: (SessionOwner) -> Bool, to next: SessionOwner) {
        var notify: (() -> Void)?
        arbitratorLock.lock()
        if predicate(owner) {
            owner = next
            notify = changeHandler
        }
        arbitratorLock.unlock()
        notify?()
    }

    func release(ifMatching predicate: (SessionOwner) -> Bool) { transitionIfMatching(predicate, to: .idle) }
    func release(exact expected: SessionOwner) { _ = transition(from: expected, to: .idle) }

    func beginReplacementReservation() -> UUID? {
        arbitratorLock.lock(); defer { arbitratorLock.unlock() }
        guard replacementToken == nil else { return nil }
        let token = UUID(); replacementToken = token; replacementCancelled = false
        return token
    }

    func cancelActiveReplacement() {
        arbitratorLock.lock(); if replacementToken != nil { replacementCancelled = true }; arbitratorLock.unlock()
    }

    func isReplacementValid(_ token: UUID) -> Bool {
        arbitratorLock.lock(); defer { arbitratorLock.unlock() }
        return replacementToken == token && !replacementCancelled
    }

    func endReplacementReservation(_ token: UUID) {
        var notify: (() -> Void)?
        arbitratorLock.lock()
        if replacementToken == token {
            replacementToken = nil
            replacementCancelled = false
            notify = changeHandler
        }
        arbitratorLock.unlock()
        notify?()
    }

    func connectionLost(generation: Int) {
        var notify: (() -> Void)?
        arbitratorLock.lock()
        switch owner {
        case .nativeAssistantStarting(_, let gen) where gen == generation,
             .nativeAssistantCapturing(_, let gen) where gen == generation,
             .nativeAssistantUncertain(let gen) where gen == generation:
            owner = .idle
            notify = changeHandler
        default: break
        }
        arbitratorLock.unlock()
        notify?()
    }

    private static func conflictMessage(for owner: SessionOwner) -> String {
        switch owner {
        case .idle: return "Session conflict"
        case .virtualMicStarting, .virtualMicActive: return "Virtual microphone session is active or starting"
        case .asr, .wavRecording, .assistantAudio: return "An audio session is running or its page is still closing"
        case .nativeAssistantStarting, .nativeAssistantCapturing, .nativeAssistantUncertain:
            return "请先停止当前原生助手收音。"
        case .lifeLogObserving, .lifeLogFinalizing: return "Stop the active LifeLog session first"
        case .nativeRecording: return "Native recording is active"
        case .teleprompter: return "Stop the teleprompter session first"
        case .promptText, .captions: return "Stop the current display session first"
        }
    }
}
