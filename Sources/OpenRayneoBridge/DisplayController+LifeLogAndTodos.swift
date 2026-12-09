// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation

extension DisplayController {
    func lifeLogRoute(method: String, path: String, body: [String: Any]) throws -> (Int, [String: Any])? {
        if method == "POST", path == "/v1/lifelog/stop" {
            let clientOpID = (body["clientOperationID"] as? String).flatMap { $0.isEmpty ? nil : $0 }
            if let clientOpID { arbitrator.recordCancelledClientOperation(clientOpID) }
            let completion: DispatchGroup? = try lock.syncIfNeeded {
                if let clientOpID, (lifeLogObservationID != nil || lifeLogFinalizing), lifeLogClientOperationID != clientOpID {
                    throw BridgeError(status: 409, message: "LifeLog session changed; successor session was preserved")
                }
                stopLifeLogProbe(); return lifeLogStopCompletion
            }
            let finished = completion?.wait(timeout: .now() + 10) != .timedOut
            lock.lock(); defer { lock.unlock() }
            return (finished ? 200 : 202, lifeLogStatus())
        }
        guard path == "/v1/lifelog" || path.hasPrefix("/v1/lifelog/") else { return nil }
        lock.lock(); defer { lock.unlock() }
        switch (method, path) {
        case ("GET", "/v1/lifelog"): return (200, lifeLogStatus())
        case ("POST", "/v1/lifelog/assistant-audio"):
            guard let assistantFeed else { throw BridgeError(status: 409, message: "Start LifeLog with assistant_capture first") }
            var response = assistantFeed.read(after: body["after"] as? Int ?? 0)
            response["audioStatus"] = lifeLogAudioProbe?.status
            return (200, response)
        case ("POST", "/v1/lifelog/observe"):
            guard session == nil, !speechReserved, lifeLogObservationID == nil, !lifeLogFinalizing else {
                throw BridgeError(status: 409, message: "Stop the active audio/display session first")
            }
            let duration = body["duration"] as? Int ?? 300
            guard duration == 0 || (10...86_400).contains(duration) else { throw BridgeError(status: 400, message: "duration must be 0 (manual stop), or 10 to 86400 seconds") }
            let delay = body["vad_start_delay_sec"] as? Int ?? 2
            guard (1...60).contains(delay) else { throw BridgeError(status: 400, message: "vad_start_delay_sec must be 1 to 60") }
            let idle = body["idle_timeout_sec"] as? Int ?? (duration == 0 ? 300 : 30)
            guard idle > 0 else { throw BridgeError(status: 400, message: "idle_timeout_sec must be positive") }
            _ = try arbitrator.acquire(.lifeLogObserving, clientOperationID: body["clientOperationID"] as? String)
            do {
                try transport.ensureConnected()
                let record = body["record"] as? Bool ?? false, preserve = body["preserve_audio"] as? Bool ?? record
                let feed = body["assistant_capture"] as? Bool == true ? AssistantAudioFeed(inputMode: .buffered) : nil
                let id = UUID().uuidString, store = preserve ? try LifeLogCaptureStore(observationID: id) : nil
                let probe = body["inspect_audio"] as? Bool == true || record || preserve || feed != nil
                    ? try LifeLogAudioProbe(record: record, assistantFeed: feed, captureStore: store) : nil
                assistantFeed = feed; lifeLogAudioProbe = probe
                transport.setLifeLogAudioHandler { [weak self, weak probe] msg in self?.lifeLogEventsQueue.async { probe?.consume(msg) } }
                lifeLogObservationID = id; lifeLogClientOperationID = body["clientOperationID"] as? String
                lifeLogIdleTimeout = idle; lifeLogVADDelay = delay
                lifeLogObservationDeadline = duration == 0 ? nil : Date().addingTimeInterval(Double(duration)); lifeLogProbeError = nil
                transport.observeLifeLog { [weak self] message in
                    self?.lifeLogEventsQueue.async {
                        guard let self else { return }
                        self.lock.lock(); defer { self.lock.unlock() }
                        guard self.lifeLogObservationID == id else { return }
                        if message.messageType == 165 {
                            let remoteTask = (message.json?["taskId"] as? String ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
                            if remoteTask.isEmpty || remoteTask == self.lifeLogTaskID {
                                self.lifeLogAudioProbe?.endAssistantRound(reason: "glasses_exit_rc\(message.json?["rc"] as? Int ?? 0)")
                                self.lifeLogTaskID = nil
                            }
                            return
                        }
                        guard self.lifeLogTaskID == nil else { return }
                        do { try self.startLifeLogAudio() }
                        catch { self.lifeLogProbeError = (error as? BridgeError)?.message ?? error.localizedDescription }
                    }
                }
                if duration > 0 {
                    DispatchQueue.global().asyncAfter(deadline: .now() + .seconds(duration)) { [weak self] in
                        guard let self else { return }
                        self.lock.lock(); defer { self.lock.unlock() }
                        if self.lifeLogObservationID == id { self.stopLifeLogProbe() }
                    }
                }
                return (200, lifeLogStatus())
            } catch { arbitrator.release(exact: .lifeLogObserving); throw error }
        case ("POST", "/v1/lifelog/switch"):
            guard lifeLogObservationID != nil, let enabled = body["enabled"] as? Bool else {
                throw BridgeError(status: 409, message: "Start a LifeLog observation and provide enabled")
            }
            _ = try setLifeLogSwitch(enabled)
            return (202, lifeLogStatus().merging(lifeLogSwitchResult) { _, r in r })
        case ("POST", "/v1/lifelog/record"):
            guard lifeLogObservationID != nil, lifeLogTaskID == nil else {
                throw BridgeError(status: 409, message: "Start a LifeLog observation with no active task first")
            }
            try startLifeLogAudio(); return (202, lifeLogStatus())
        default: return nil
        }
    }

    func weatherAndTodoRoute(method: String, path: String, body: [String: Any]) throws -> (Int, [String: Any])? {
        if method == "GET", path == "/v1/display/events" {
            return (200, ["events": transport.displayEvents, "discardedAudioPackets": transport.displayAudioPacketCount])
        }
        if method == "GET", path == "/v1/dashboard/preview" { return (200, dashboardPreview.snapshot(connected: transport.isConnected)) }
        if method == "GET", path == "/v1/dashboard" {
            lock.lock(); defer { lock.unlock() }
            let requestedAt = Date(); var response = try launcherCommand("dashboard_config", data: "", timestamp: "0")
            if let data = ((response["reply"] as? [String: Any])?["payload"] as? [String: Any])?["data"] as? String,
               let bytes = data.data(using: .utf8), let config = try? JSONSerialization.jsonObject(with: bytes) as? [String: Any] {
                response["config"] = config; dashboardPreview.recordConfiguration(config, requestedAt: requestedAt, readAt: Date())
            }
            return (response["acknowledged"] as? Bool == true ? 200 : 504, response)
        }
        if method == "POST", path == "/v1/weather/current" || path == "/v1/weather/cities" {
            lock.lock(); defer { lock.unlock() }
            let command: String, encoded: String
            if path == "/v1/weather/current" {
                try validateWeatherLocation(body); command = "current_weather_update"; encoded = try jsonString(body)
            } else {
                guard let cities = body["cities"] as? [[String: Any]], !cities.isEmpty else { throw BridgeError(status: 400, message: "cities must be a nonempty array") }
                for city in cities {
                    try validateWeatherLocation(city)
                    guard let id = city["location_id"] as? String, !id.isEmpty else { throw BridgeError(status: 400, message: "Each city requires a location_id string") }
                }
                command = "weather_update"; encoded = "[" + (try cities.map(encodeWeatherCity)).joined(separator: ",") + "]"
            }
            var response = try launcherCommand(command, data: encoded, timestamp: String(Int64(Date().timeIntervalSince1970)))
            response["visible"] = "unverified"; return (202, response)
        }
        if method == "GET", path == "/v1/todos/local" {
            let items = todoSync.localTodoItems(); return (200, ["items": items, "ownedEventIDs": ownedTodoIDs(items)])
        }
        if method == "GET", path == "/v1/todos" {
            lock.lock(); defer { lock.unlock() }
            let reply = try queryTodos(), items = try todoItems(reply), localItems = todoSync.localTodoItems()
            return (200, ["reply": reply, "localItems": localItems,
                "ownedEventIDs": Array(Set(ownedTodoIDs(items) + ownedTodoIDs(localItems))).sorted(),
                "localOwnedEventIDs": ownedTodoIDs(localItems)])
        }
        if method == "POST", path == "/v1/todos" { lock.lock(); defer { lock.unlock() }; return (202, try mutateTodo(action: "add", id: nil, body: body)) }
        if (method == "PATCH" || method == "DELETE"), path.hasPrefix("/v1/todos/") {
            lock.lock(); defer { lock.unlock() }
            guard let id = Int64(path.dropFirst("/v1/todos/".count)) else { throw BridgeError(status: 400, message: "Invalid todo ID") }
            return (202, try mutateTodo(action: method == "PATCH" ? "update" : "delete", id: id, body: body))
        }
        return nil
    }

    func lifeLogStatus() -> [String: Any] {
        while let report = transport.waitForMessage(timeout: 0, matching: {
            guard $0.protocolID == 0x0f, $0.messageType == 21, $0.receivedAt > self.lifeLogObservedAt,
                  $0.json?["cmd"] as? String == "life_log_switch",
                  let value = ($0.json?["payload"] as? [String: Any])?["value"] as? Int else { return false }
            return value == 0 || value == 1
        }) {
            lifeLogObservedAt = report.receivedAt
            if let value = (report.json?["payload"] as? [String: Any])?["value"] as? Int, value == 0 || value == 1 {
                lifeLogObservedEnabled = value == 1
                if value == 0, report.receivedAt >= lifeLogSwitchRequestedAt { lifeLogEnabledByProbe = false; lifeLogSwitchNeedsCleanup = false }
            }
        }
        var result = transport.lifeLogDiagnostics
        result["observing"] = lifeLogObservationID != nil; result["finalizing"] = lifeLogFinalizing
        result["taskID"] = lifeLogTaskID as Any? ?? NSNull(); result["observationID"] = lifeLogObservationID as Any? ?? NSNull()
        result["deadline"] = lifeLogObservationDeadline?.timeIntervalSince1970 as Any? ?? NSNull()
        result["idleTimeoutSec"] = lifeLogIdleTimeout; result["vadStartDelaySec"] = lifeLogVADDelay
        result["enabledByProbe"] = lifeLogEnabledByProbe; result["switchCleanupRequired"] = lifeLogSwitchNeedsCleanup
        result["requestedEnabled"] = lifeLogRequestedEnabled as Any? ?? NSNull()
        result["observedEnabled"] = lifeLogObservedEnabled as Any? ?? NSNull()
        result["observedEnabledAt"] = lifeLogObservedEnabled == nil ? NSNull() : lifeLogObservedAt.timeIntervalSince1970 as Any
        result["switchResult"] = lifeLogSwitchResult; result["error"] = (lifeLogProbeError ?? lifeLogSwitchError) as Any? ?? NSNull()
        result["audioInspection"] = lifeLogAudioProbe?.status as Any? ?? NSNull()
        return result
    }

    func startLifeLogAudio() throws {
        let id = UUID().uuidString.lowercased()
        lifeLogAudioProbe?.beginAssistantRound(id)
        do { try send(0x0d, type: 162, body: ["taskId": id, "idleTimeoutSec": lifeLogIdleTimeout]) }
        catch { lifeLogAudioProbe?.endAssistantRound(); throw error }
        lifeLogTaskID = id
        try send(0x0d, type: 168, body: ["inRealtimePage": false])
    }

    func setLifeLogSwitch(_ enabled: Bool) throws -> [String: Any]? {
        let started = Date(), previousCleanup = lifeLogSwitchNeedsCleanup
        lifeLogRequestedEnabled = enabled; lifeLogSwitchRequestedAt = started
        if enabled { lifeLogSwitchNeedsCleanup = true }
        do {
            try send(0x0f, type: 20, body: ["cmd": "life_log_switch", "payload": ["value": enabled ? 1 : 0, "mode": 0, "data": enabled ? "{\"delay\":\(lifeLogVADDelay)}" : ""]])
        } catch {
            let msg = "LifeLog 开关发送失败；设备状态未确认，仍需检查或重试关闭。"
            lifeLogSwitchError = msg
            lifeLogSwitchResult = ["sent": false, "requestedEnabled": enabled, "acknowledged": false, "accepted": NSNull(), "error": msg]
            throw error
        }
        let reply = transport.waitForMessage(timeout: 5) {
            $0.protocolID == 0x0f && $0.messageType == 21 && $0.receivedAt >= started && $0.json?["cmd"] as? String == "life_log_switch_result"
        }?.json
        let code = (reply?["payload"] as? [String: Any])?["value"] as? Int
        let meaning = code.map { [0: "success", 1: "noMicPermission", 2: "hallFolded", 3: "deviceLowBattery"][$0] ?? "unknown" }
        if code == 0 {
            lifeLogEnabledByProbe = enabled; lifeLogSwitchNeedsCleanup = enabled; lifeLogSwitchError = nil
        } else {
            if enabled, code != nil { lifeLogSwitchNeedsCleanup = previousCleanup }
            lifeLogSwitchError = code.map { "LifeLog 开关被拒绝：\(meaning ?? "unknown")（\($0)）。" }
                ?? (reply == nil ? "LifeLog 开关结果超时，设备状态未确认。" : "LifeLog 开关回复缺少结果码，设备状态未确认。")
        }
        lifeLogSwitchResult = ["sent": "life_log_switch", "requestedEnabled": enabled, "acknowledged": reply != nil,
            "accepted": code.map { $0 == 0 } as Any? ?? NSNull(), "code": code as Any? ?? NSNull(),
            "meaning": meaning as Any? ?? NSNull(), "reply": reply as Any? ?? NSNull()]
        if let lifeLogSwitchError { lifeLogSwitchResult["error"] = lifeLogSwitchError }
        return reply
    }

    func stopLifeLogProbe() {
        if lifeLogEnabledByProbe || lifeLogSwitchNeedsCleanup {
            do { _ = try setLifeLogSwitch(false) }
            catch { lifeLogProbeError = "Could not send LifeLog switch-off; disable it on the glasses" }
        }
        lifeLogObservationID = nil; lifeLogObservationDeadline = nil; lifeLogClientOperationID = nil
        transport.observeLifeLog(nil); transport.setLifeLogAudioHandler(nil); lifeLogTaskID = nil
        let probe = lifeLogAudioProbe, feed = assistantFeed
        if !lifeLogFinalizing, let probe {
            let completion = DispatchGroup(); completion.enter()
            lifeLogStopCompletion = completion; lifeLogFinalizing = true
            _ = arbitrator.transition(from: .lifeLogObserving, to: .lifeLogFinalizing)
            lifeLogEventsQueue.async { [weak self] in
                var failure: String?
                do { try probe.finish() } catch { failure = error.localizedDescription }
                feed?.finish()
                if let self {
                    self.lock.lock()
                    if let failure { self.lifeLogProbeError = failure }
                    self.lifeLogFinalizing = false; self.lock.unlock()
                    self.arbitrator.release(exact: .lifeLogFinalizing)
                }
                completion.leave()
            }
        } else if probe == nil { feed?.finish(); arbitrator.release(exact: .lifeLogObserving) }
    }

    private func validateWeatherLocation(_ body: [String: Any]) throws {
        guard let location = body["location"] as? String, !location.isEmpty, body["temp"] is Int, body["icon"] is Int else {
            throw BridgeError(status: 400, message: "Weather requires location (string), temp (integer), and icon (integer)")
        }
    }
    private func jsonString(_ value: Any) throws -> String { String(decoding: try JSONSerialization.data(withJSONObject: value, options: [.fragmentsAllowed]), as: UTF8.self) }
    private func encodeWeatherCity(_ city: [String: Any]) throws -> String {
        guard let hourly = city["hourly"] else { return try jsonString(city) }
        guard let entries = hourly as? [[String: Any]] else { throw BridgeError(status: 400, message: "hourly must be an ordered array of {time, temp, icon} objects") }
        let members = try entries.map { e -> String in
            guard let t = e["time"] as? String, !t.isEmpty, let temp = e["temp"] as? Int, let icon = e["icon"] as? Int else {
                throw BridgeError(status: 400, message: "Each hourly entry requires time (string), temp (integer), and icon (integer)")
            }
            return try jsonString(t) + ":" + jsonString([temp, icon])
        }
        var rem = city; rem.removeValue(forKey: "hourly")
        return String((try jsonString(rem)).dropLast()) + ",\"hourly\":{" + members.joined(separator: ",") + "}}"
    }
    private func launcherCommand(_ command: String, data: String, timestamp: String) throws -> [String: Any] {
        try transport.ensureConnected(); let started = Date()
        try send(0x0f, type: 18, body: ["cmd": command, "payload": ["value": 0, "mode": 0, "data": data, "ts": timestamp]])
        let reply = transport.waitForMessage(timeout: 5) {
            $0.protocolID == 0x0f && $0.messageType == 19 && $0.receivedAt >= started && $0.json?["cmd"] as? String == command
        }
        var result: [String: Any] = ["sent": command, "acknowledged": reply != nil]
        if let json = reply?.json { result["reply"] = json }
        return result
    }
    private func queryTodos() throws -> [String: Any] { try todoSync.query(eventType: 1) }
    private func ownedTodoIDs(_ items: [[String: Any]]) -> [String] { items.filter(todoStore.owns).compactMap { ($0["eventID"] as? NSNumber)?.stringValue } }
    private func todoItems(_ reply: [String: Any]) throws -> [[String: Any]] {
        guard reply["needFullData"] as? Bool == true, let expected = (reply["todoTotal"] as? NSNumber)?.intValue,
              let records = reply["dataList"] as? [[String: Any]] else { throw BridgeError(status: 409, message: "A complete task snapshot is required before writing") }
        let todos = records.filter { ($0["eventType"] as? NSNumber)?.intValue == 1 }
        guard todos.count == expected, todos.allSatisfy({ $0["eventID"] is NSNumber && $0["title"] is String }) else {
            throw BridgeError(status: 409, message: "Task snapshot is incomplete or uses an unrecognized item format")
        }
        return todos
    }
    private func synchronizeTodos(_ items: [[String: Any]]) throws { try todoSync.sendTodos(items, total: items.count) }
    private func todoWireItem(_ item: [String: Any]) -> [String: Any] {
        ["eventType": 1, "eventID": item["eventID"] ?? 0, "createTime": item["createTime"] ?? 0, "title": item["title"] ?? "",
         "isImportant": item["isImportant"] ?? false, "status": item["status"] ?? 0, "lastModifiedTime": item["lastModifiedTime"] ?? 0, "eventSource": item["eventSource"] ?? 0]
    }
    private func mutateTodo(action: String, id requestedID: Int64?, body: [String: Any]) throws -> [String: Any] {
        let requestID = body["requestID"] as? String ?? UUID().uuidString
        var arguments = body; arguments.removeValue(forKey: "requestID")
        if let requestedID { arguments["eventID"] = String(requestedID) }
        let canonical = String(decoding: try JSONSerialization.data(withJSONObject: arguments, options: [.sortedKeys]), as: UTF8.self)
        if let old = todoStore.mutation(requestID) {
            guard old.action == action, old.arguments == canonical else { throw BridgeError(status: 409, message: "A requestID cannot be reused for a different todo mutation") }
            if let cached = old.result, let bytes = cached.data(using: .utf8),
               var result = try JSONSerialization.jsonObject(with: bytes) as? [String: Any], result["readBack"] as? Bool == true {
                result["duplicate"] = true; return result
            }
            return try confirmTodoMutation(action: action, id: old.eventID, arguments: arguments, requestID: requestID, duplicate: true, wasVisibleBeforeMutation: old.wasVisibleBeforeMutation ?? true)
        }
        if action != "delete" {
            if arguments["important"] != nil, !(arguments["important"] is Bool) { throw BridgeError(status: 400, message: "important must be a boolean") }
            if arguments["completed"] != nil, !(arguments["completed"] is Bool) { throw BridgeError(status: 400, message: "completed must be a boolean") }
            if action == "add" || arguments["title"] != nil {
                guard let title = arguments["title"] as? String, !title.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else { throw BridgeError(status: 400, message: "title must not be empty") }
            }
            if action == "update", arguments["title"] == nil, arguments["important"] == nil, arguments["completed"] == nil { throw BridgeError(status: 400, message: "Provide title, important or completed") }
        }
        var items = try todoItems(queryTodos()); let localItems = todoSync.localTodoItems()
        let id: Int64; var target: [String: Any]; let wasCompleted: Bool; let wasVisibleBeforeMutation: Bool
        if action == "add" {
            let existing = Set((items + localItems).compactMap { ($0["eventID"] as? NSNumber)?.int64Value })
            guard let free = (Int64(90_000)..<100_000).first(where: { !existing.contains($0) }) else { throw BridgeError(status: 409, message: "No free local todo ID") }
            id = free; let now = Date().timeIntervalSince1970, created = Int64(now * 1000)
            target = ["eventType": 1, "eventID": id, "createTime": created, "title": arguments["title"] as! String,
                "isImportant": arguments["important"] as? Bool ?? false, "status": 0, "lastModifiedTime": Int64(now), "eventSource": 0]
            wasCompleted = false; wasVisibleBeforeMutation = false; items.append(target)
            try todoStore.claim(id: id, createdMilliseconds: created)
        } else {
            guard let requestedID else { throw BridgeError(status: 404, message: "Todo not found") }
            let index = items.firstIndex { ($0["eventID"] as? NSNumber)?.int64Value == requestedID }
            let deviceItem = index.map { items[$0] }, cachedItem = localItems.first { ($0["eventID"] as? NSNumber)?.int64Value == requestedID }
            let pendingItem = cachedItem.flatMap { c -> [String: Any]? in
                guard c["syncState"] as? String == "outcome_unknown", deviceItem == nil || (deviceItem?["createTime"] as? NSNumber) == (c["createTime"] as? NSNumber) else { return nil }
                return c
            }
            guard let existing = pendingItem ?? deviceItem ?? cachedItem.flatMap({ ($0["status"] as? NSNumber)?.intValue == 1 ? $0 : nil }) else { throw BridgeError(status: 404, message: "Todo not found") }
            id = requestedID; target = todoWireItem(existing); wasCompleted = (existing["status"] as? NSNumber)?.intValue == 1; wasVisibleBeforeMutation = index != nil
            if action == "delete" { if let index { items.remove(at: index) } }
            else {
                if let title = arguments["title"] as? String { target["title"] = title }
                if let important = arguments["important"] as? Bool { target["isImportant"] = important }
                if let completed = arguments["completed"] as? Bool { target["status"] = completed ? 1 : 0 }
                target["lastModifiedTime"] = Int64(Date().timeIntervalSince1970)
                if let index { items[index] = target } else if arguments["completed"] as? Bool == false { items.append(target) }
            }
        }
        try todoStore.begin(requestID, action: action, arguments: canonical, id: id, wasVisibleBeforeMutation: wasVisibleBeforeMutation, item: todoWireItem(target))
        if action == "delete" {
            try send(0x16, type: 7, body: ["eventType": 1, "todoTotal": 1, "eventIDList": [id.magnitude]]); try todoStore.markSent(requestID)
        } else {
            try send(0x16, type: 2, body: todoWireItem(target)); try todoStore.markSent(requestID)
            let pending = items.filter { ($0["status"] as? NSNumber)?.intValue != 1 }
            if action == "update", !wasCompleted, arguments["completed"] as? Bool == true, pending.isEmpty { try synchronizeTodos([]) }
            else if action == "update", wasCompleted || !wasVisibleBeforeMutation, arguments["completed"] as? Bool == false { try synchronizeTodos(pending) }
        }
        return try confirmTodoMutation(action: action, id: id, arguments: arguments, requestID: requestID, duplicate: false, wasVisibleBeforeMutation: wasVisibleBeforeMutation)
    }
    private func confirmTodoMutation(action: String, id: Int64, arguments: [String: Any], requestID: String, duplicate: Bool, wasVisibleBeforeMutation: Bool) throws -> [String: Any] {
        let items = try todoItems(queryTodos()), item = items.first { ($0["eventID"] as? NSNumber)?.int64Value == id }
        let matches = action == "delete" ? (wasVisibleBeforeMutation && item == nil) : (
            item != nil && (arguments["title"] == nil || item?["title"] as? String == arguments["title"] as? String)
                && (arguments["important"] == nil || item?["isImportant"] as? Bool == arguments["important"] as? Bool)
                && (arguments["completed"] == nil || item?["status"] as? Int == ((arguments["completed"] as? Bool == true) ? 1 : 0)))
        var result: [String: Any] = ["eventID": id, "requestID": requestID, "action": action,
            "status": matches ? "confirmed_by_readback" : "outcome_unknown", "readBack": matches, "duplicate": duplicate, "visible": "unverified"]
        if action == "update", arguments["completed"] as? Bool == true { result["pendingRemoved"] = wasVisibleBeforeMutation && item == nil }
        if matches, action == "delete" { try todoStore.release(id: id) }
        try todoStore.complete(requestID, result: result)
        return result
    }
}
