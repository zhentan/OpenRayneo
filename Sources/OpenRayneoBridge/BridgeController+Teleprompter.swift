// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation

extension BridgeController {
    func receiveTeleprompterControl(_ message: RemoteMessage) {
        guard let type = message.messageType, let json = message.json else { return }
        operationLock.lock(); defer { operationLock.unlock() }
        if json["action"] as? Int == 1, [UInt64(1), 2, 3].contains(type) {
            do {
                switch type {
                case 1:
                    if json["type"] as? Int == 4, json["chunkid"] == nil, json["chunkId"] == nil,
                       let code = json["code"] as? Int, [20, 21, 26, 28].contains(code) {
                        throw BridgeError(status: 409, message: "眼镜提词快捷操作发生冲突，code=\(code)")
                    }
                    let items = try teleprompterRepository.listMetadata()
                    try sendTeleprompter(type: 1, action: 2, body: ["action": 2, "type": 1, "total": items.count,
                        "chunkinfo": ["chunkid": 1, "total_items": items.count, "islast": true], "items": items])
                case 2: try prepareGlassesTeleprompter(json)
                case 3: try playGlassesTeleprompter(json)
                default: break
                }
            } catch {
                teleprompterError = (error as? BridgeError)?.message ?? error.localizedDescription
                if type == 1 { try? sendTeleprompter(type: 1, action: 2, body: ["action": 2, "type": 1, "code": 2, "total": 0, "items": []]) }
            }
            return
        }
        if [UInt64(7), 8].contains(type), json["action"] as? Int == 1, let did = json["did"] as? String {
            do {
                try sendTeleprompter(type: type, action: 2, body: ["action": 2, "did": did, "code": 1])
                guard did == activeDocumentID || did == pendingDocumentID else { return }
                if type == 8 {
                    cacheFollowPosition()
                    let total = activeDocumentText.utf8.count
                    let page = min(total, max(0, json["pageOffset"] as? Int ?? teleprompterPageOffset))
                    let highlight = min(total, max(page, json["highLightOffset"] as? Int ?? teleprompterHighlightOffset))
                    guard page != teleprompterPageOffset || highlight != teleprompterHighlightOffset else { return }
                    teleprompterPageOffset = page; teleprompterHighlightOffset = highlight
                    if activeTeleprompterSettings["scroll"] as? Int == 1 { teleprompterFollow.seek(byteOffset: highlight) }
                } else {
                    guard did == activeDocumentID else { return }
                    var next = activeTeleprompterSettings
                    for key in ["countdown", "scroll", "speed", "gear", "depth", "size", "width", "leading"] {
                        if let value = json[key] { next[key] = value }
                    }
                    guard !NSDictionary(dictionary: next).isEqual(to: activeTeleprompterSettings) else { return }
                    cacheFollowPosition(); activeTeleprompterSettings = next
                    if next["scroll"] as? Int == 1 {
                        try teleprompterFollow.start(did: did, text: activeDocumentText, settings: next)
                        teleprompterFollow.seek(byteOffset: teleprompterHighlightOffset)
                        teleprompterFollow.setPaused(teleprompterPaused)
                    } else { teleprompterFollow.stop() }
                }
            } catch { teleprompterError = (error as? BridgeError)?.message ?? error.localizedDescription }
            return
        }
        guard [UInt64(4), 5, 6].contains(type) else { return }
        guard let documentID = activeDocumentID, json["did"] as? String == documentID,
              let action = json["action"] as? Int, action == 1 || action == 2 else { return }
        if action == 2, let code = json["code"] as? Int, code != 1 {
            teleprompterError = "眼镜拒绝提词控制 type=\(type)，code=\(code)"; return
        }
        cacheFollowPosition()
        switch type {
        case 4: teleprompterPaused = true; teleprompterFollow.setPaused(true)
        case 5: teleprompterPaused = false; teleprompterFollow.setPaused(false)
        case 6:
            teleprompterFollow.stop(); activeDocumentID = nil; pendingDocumentID = nil; activeTeleprompterClientOperationID = nil
            arbitrator.release(exact: .teleprompter); arbitrator.setPeerBusy("teleprompter", active: false)
        default: break
        }
        if action == 1 {
            do { try sendTeleprompter(type: type, action: 2, body: ["action": 2, "did": documentID, "code": 1]) }
            catch { teleprompterError = error.localizedDescription }
        }
    }

    func prepareGlassesTeleprompter(_ body: [String: Any]) throws {
        let did = body["did"] as? String ?? ""
        guard !did.isEmpty, let document = try teleprompterRepository.load(did: did) else {
            try sendTeleprompter(type: 2, action: 2, body: ["action": 2, "did": did, "code": 5])
            throw BridgeError(status: 404, message: "眼镜选择的稿件未保存在这台 Mac")
        }
        if activeDocumentID == did || pendingDocumentID == did { return }
        teleprompterFollow.stop()
        if activeDocumentID != nil { arbitrator.release(exact: .teleprompter); arbitrator.setPeerBusy("teleprompter", active: false) }
        activeDocumentID = nil; pendingDocumentID = did; lastDocumentID = did; activeTeleprompterClientOperationID = nil
        activeDocumentText = document.text; activeTeleprompterSettings = document.settings.wireBody
        teleprompterPageOffset = 0; teleprompterHighlightOffset = 0; teleprompterPaused = false; teleprompterError = nil
        var response = document.settings.wireBody
        response.merge(["action": 2, "did": did, "code": 1, "pageOffset": 0, "highLightOffset": 0]) { _, new in new }
        let started = Date()
        do {
            try sendTeleprompter(type: 2, action: 2, body: response)
            try sendScriptTransfer(taskID: "task_2_\(Int64(Date().timeIntervalSince1970 * 1000))", documentID: did, content: Data(document.text.utf8))
            try waitForTeleprompterAcceptance(type: 2, documentID: did, since: started, timeout: 30, transferFinishedAt: Date())
        } catch { pendingDocumentID = nil; throw error }
    }

    func playGlassesTeleprompter(_ body: [String: Any]) throws {
        let did = body["did"] as? String ?? ""
        guard !did.isEmpty, did == pendingDocumentID || did == activeDocumentID else {
            try sendTeleprompter(type: 3, action: 2, body: ["action": 2, "did": did, "code": 2])
            throw BridgeError(status: 409, message: "眼镜请求播放的稿件与已准备稿件不一致")
        }
        let wasActive = did == activeDocumentID
        var acquired = false, priorOwner: SessionOwner = .idle
        do {
            priorOwner = try arbitrator.acquire(.teleprompter, allowCurrent: { $0 == .idle || $0 == .teleprompter }, allowPeerBusy: "teleprompter")
            acquired = true
            if activeTeleprompterSettings["scroll"] as? Int == 1 {
                try teleprompterFollow.start(did: did, text: activeDocumentText, settings: activeTeleprompterSettings)
                teleprompterFollow.seek(byteOffset: teleprompterHighlightOffset)
            }
            var response = activeTeleprompterSettings
            response.merge(["action": 2, "did": did, "code": 1,
                "checksum": ProtocolCodec.fnv1a32(Data(activeDocumentText.utf8)),
                "pageOffset": teleprompterPageOffset, "highLightOffset": teleprompterHighlightOffset]) { _, new in new }
            try sendTeleprompter(type: 3, action: 2, body: response)
            activeDocumentID = did; pendingDocumentID = nil; activeTeleprompterClientOperationID = nil; teleprompterPaused = false; teleprompterError = nil
        } catch {
            teleprompterFollow.stop()
            if acquired {
                if wasActive {
                    if priorOwner != .teleprompter { arbitrator.setPeerBusy("teleprompter", active: true); arbitrator.release(exact: .teleprompter) }
                } else { arbitrator.release(exact: .teleprompter) }
            }
            try? sendTeleprompter(type: 3, action: 2, body: ["action": 2, "did": did, "code": 2])
            throw error
        }
    }

    func updateTeleprompterSettings(_ settings: [String: Any]) throws {
        operationLock.lock(); defer { operationLock.unlock() }
        guard let documentID = activeDocumentID else { throw BridgeError(status: 409, message: "No teleprompter script is active") }
        var body = settings; body["action"] = 1; body["did"] = documentID
        var nextSettings = activeTeleprompterSettings
        for (key, value) in settings { nextSettings[key] = value }
        if nextSettings["scroll"] as? Int == 1 {
            cacheFollowPosition()
            try teleprompterFollow.start(did: documentID, text: activeDocumentText, settings: nextSettings)
            teleprompterFollow.seek(byteOffset: teleprompterHighlightOffset); teleprompterFollow.setPaused(teleprompterPaused)
        } else { teleprompterFollow.stop() }
        try sendTeleprompter(type: 7, action: 1, body: body)
        activeTeleprompterSettings = nextSettings
    }

    func updateTeleprompterProgress(_ position: [String: Any]) throws {
        operationLock.lock(); defer { operationLock.unlock() }
        guard let documentID = activeDocumentID else { throw BridgeError(status: 409, message: "No teleprompter script is active") }
        var body = position; body["action"] = 1; body["did"] = documentID
        try sendTeleprompter(type: 8, action: 1, body: body)
        if let offset = position["pageOffset"] as? Int { teleprompterPageOffset = offset }
        if let offset = position["highLightOffset"] as? Int {
            teleprompterHighlightOffset = offset; teleprompterFollow.seek(byteOffset: offset)
        }
    }

    func updateTeleprompterLibrary(_ body: [String: Any]) throws {
        operationLock.lock(); defer { operationLock.unlock() }
        try transport.ensureConnected()
        let items = body["items"] as? [[String: Any]] ?? []
        try sendTeleprompter(type: 1, action: 2, body: ["action": 2, "type": body["type"] as? Int ?? 3,
            "total": body["total"] as? Int ?? items.count, "items": items,
            "chunkinfo": ["chunkid": 1, "total_items": items.count, "islast": true]])
    }

    func synchronizeTeleprompterState() throws -> [String: Any] {
        operationLock.lock(); defer { operationLock.unlock() }
        let started = Date()
        try sendTeleprompter(type: 10, action: 1, body: ["action": 1, "checksum": "", "state": NSNull(), "pageOffset": 0, "highLightOffset": 0])
        guard let reply = transport.waitForMessage(timeout: 10, matching: {
            $0.protocolID == 0x14 && $0.messageType == 10 && $0.receivedAt >= started && $0.json?["action"] as? Int == 2
        })?.json else { throw BridgeError(status: 504, message: "眼镜未返回提词状态") }
        if let code = reply["code"] as? Int, code != 1 { throw BridgeError(status: 503, message: "眼镜拒绝提词状态查询，code=\(code)") }
        guard let state = reply["state"] as? Int, (1...4).contains(state) else { throw BridgeError(status: 502, message: "眼镜返回了无法识别的提词状态") }
        cacheFollowPosition()
        if state == 3 {
            teleprompterFollow.stop(); activeDocumentID = nil; pendingDocumentID = nil; activeTeleprompterClientOperationID = nil
            teleprompterPaused = false; teleprompterError = nil
            arbitrator.release(exact: .teleprompter); arbitrator.setPeerBusy("teleprompter", active: false)
            return teleprompterStatus
        }
        guard let did = reply["did"] as? String, !did.isEmpty, let document = try teleprompterRepository.load(did: did) else {
            throw BridgeError(status: 404, message: "眼镜当前稿件不在本地稿件库，无法恢复播放状态")
        }
        let checksum = ProtocolCodec.fnv1a32(Data(document.text.utf8))
        if let remoteChecksum = reply["checksum"] as? String, !remoteChecksum.isEmpty, remoteChecksum != checksum {
            throw BridgeError(status: 409, message: "眼镜稿件与本地正文校验值不同，请重新传输后播放")
        }
        var restoredSettings = document.settings.wireBody
        for key in ["countdown", "scroll", "speed", "gear", "depth", "size", "width", "leading"] {
            if let value = reply[key] { restoredSettings[key] = value }
        }
        let total = document.text.utf8.count
        teleprompterPageOffset = min(total, max(0, reply["pageOffset"] as? Int ?? 0))
        teleprompterHighlightOffset = min(total, max(teleprompterPageOffset, reply["highLightOffset"] as? Int ?? teleprompterPageOffset))
        teleprompterFollow.stop()
        lastDocumentID = did; activeDocumentText = document.text; activeTeleprompterSettings = restoredSettings
        activeDocumentID = state == 4 ? nil : did; pendingDocumentID = state == 4 ? did : nil
        activeTeleprompterClientOperationID = nil
        if state == 4 { arbitrator.release(exact: .teleprompter); arbitrator.setPeerBusy("teleprompter", active: false) }
        else if arbitrator.currentOwner != .teleprompter { arbitrator.setPeerBusy("teleprompter", active: true) }
        teleprompterPaused = state == 2; teleprompterError = nil
        if state != 4, restoredSettings["scroll"] as? Int == 1 {
            do {
                try teleprompterFollow.start(did: did, text: document.text, settings: restoredSettings)
                teleprompterFollow.seek(byteOffset: teleprompterHighlightOffset); teleprompterFollow.setPaused(teleprompterPaused)
            } catch { teleprompterError = (error as? BridgeError)?.message ?? error.localizedDescription }
        }
        return teleprompterStatus
    }
}
