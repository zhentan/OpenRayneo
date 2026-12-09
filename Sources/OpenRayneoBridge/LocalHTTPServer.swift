// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Darwin
import Foundation

struct HTTPRequest {
    let method: String
    let path: String
    let headers: [String: String]
    let body: Data
    let rawBody: Data
    let hasQuery: Bool
}

final class LocalHTTPServer {
    private static let maxHeaderBytes = 32_768
    private static let maxBodyBytes = 1_000_000

    private let port: UInt16
    private let token: String
    private let deviceController: BridgeController?
    private let recordSync = RecordSyncController()
    private let agentInput = AgentInputController()
    private let connectionSlots = DispatchSemaphore(value: 16)

    init(port: UInt16, token: String, controller: BridgeController?) {
        self.port = port
        self.token = token
        self.deviceController = controller
    }

    func run() throws -> Never {
        let serverFD = Darwin.socket(AF_INET, SOCK_STREAM, 0)
        guard serverFD >= 0 else { throw BridgeError(status: 500, message: "Could not create HTTP socket") }
        var reuse: Int32 = 1
        _ = withUnsafePointer(to: &reuse) {
            setsockopt(serverFD, SOL_SOCKET, SO_REUSEADDR, $0, socklen_t(MemoryLayout<Int32>.size))
        }
        var address = sockaddr_in()
        address.sin_len = UInt8(MemoryLayout<sockaddr_in>.size)
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = port.bigEndian
        address.sin_addr = in_addr(s_addr: inet_addr("127.0.0.1"))
        let bindResult = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) {
                Darwin.bind(serverFD, $0, socklen_t(MemoryLayout<sockaddr_in>.size))
            }
        }
        guard bindResult == 0, Darwin.listen(serverFD, 16) == 0 else {
            Darwin.close(serverFD)
            throw BridgeError(status: 500, message: "Could not bind HTTP API to 127.0.0.1:\(port)")
        }

        print("OpenRayneo Bridge listening at http://127.0.0.1:\(port)")
        DispatchQueue.global(qos: .utility).async { [weak self] in
            guard let self else { return }
            while true {
                let clientFD = Darwin.accept(serverFD, nil, nil)
                guard clientFD >= 0 else { continue }
                guard self.connectionSlots.wait(timeout: .now()) == .success else {
                    self.configureClientSocket(clientFD, timeoutSeconds: 2)
                    self.writeError(clientFD, status: 503, message: "server busy")
                    Darwin.close(clientFD)
                    continue
                }
                DispatchQueue.global().async { [weak self] in
                    guard let self else { Darwin.close(clientFD); return }
                    defer { self.connectionSlots.signal() }
                    self.handle(clientFD)
                }
            }
        }
        while true { RunLoop.current.run(until: Date(timeIntervalSinceNow: 1)) }
    }

    private func configureClientSocket(_ clientFD: Int32, timeoutSeconds: Int = 15) {
        var noSignal: Int32 = 1
        _ = withUnsafePointer(to: &noSignal) {
            setsockopt(clientFD, SOL_SOCKET, SO_NOSIGPIPE, $0, socklen_t(MemoryLayout<Int32>.size))
        }
        var timeout = timeval(tv_sec: timeoutSeconds, tv_usec: 0)
        _ = withUnsafePointer(to: &timeout) {
            setsockopt(clientFD, SOL_SOCKET, SO_RCVTIMEO, $0, socklen_t(MemoryLayout<timeval>.size))
        }
        _ = withUnsafePointer(to: &timeout) {
            setsockopt(clientFD, SOL_SOCKET, SO_SNDTIMEO, $0, socklen_t(MemoryLayout<timeval>.size))
        }
    }

    private func handle(_ clientFD: Int32) {
        defer { Darwin.close(clientFD) }
        configureClientSocket(clientFD)
        do {
            let request = try readRequest(clientFD)
            let (status, response) = route(request)
            let body = (try? JSONSerialization.data(withJSONObject: response, options: [.sortedKeys])) ?? Data("{}".utf8)
            let reason = Self.reasonPhrase(for: status)
            var payload = Data("HTTP/1.1 \(status) \(reason)\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: \(body.count)\r\n\r\n".utf8)
            payload.append(body)
            sendAll(clientFD, payload)
        } catch let error as BridgeError {
            writeError(clientFD, status: error.status, message: error.message)
        } catch {
            writeError(clientFD, status: 400, message: error.localizedDescription)
        }
    }

    private func route(_ request: HTTPRequest) -> (Int, [String: Any]) {
        guard Self.isAllowedHostHeader(request.headers["host"]) else {
            return (403, ["error": "forbidden host header"])
        }
        if request.method == "GET", request.path == "/health" {
            return (200, ["ok": true, "bleReady": deviceController?.isBLEReady ?? false, "rfcommConnected": deviceController?.isConnected ?? false])
        }
        guard Self.isValidBearerHeader(request.headers["authorization"], expectedToken: token) else {
            return (401, ["error": "missing or invalid bearer token"])
        }
        do {
            let object = request.body.isEmpty ? [:] : (try JSONSerialization.jsonObject(with: request.body) as? [String: Any] ?? [:])
            if let response = try recordSync.route(method: request.method, path: request.path, body: object) { return response }
            if let response = try agentInput.route(method: request.method, path: request.path, body: object) { return response }
        } catch let error as BridgeError { return (error.status, ["error": error.message]) }
        catch { return (400, ["error": error.localizedDescription]) }
        guard let controller = deviceController else {
            if request.method == "GET", request.path == "/v1/device" {
                return (200, ["mode": "local-services-only", "rfcommConnected": false, "ble": ["ready": false]])
            }
            return (409, ["error": "当前为本机记录服务模式；请连接眼镜后使用设备接口"])
        }
        if request.method == "GET", request.path == "/v1/device" {
            return (200, controller.diagnostics)
        }
        if request.method == "GET", request.path == "/v1/device/visibility" {
            return (200, controller.visibilityStatus)
        }
        if request.method == "GET", request.path == "/v1/device/synchronization" {
            return (200, controller.synchronizationStatus)
        }
        do {
            if request.path == "/v1/virtual-mic/mode" {
                if let response = try controller.speech.route(method: request.method, path: request.path, body: [:], rawBody: request.rawBody, hasQuery: request.hasQuery) {
                    return response
                }
            }
            let object = request.body.isEmpty ? [:] : (try JSONSerialization.jsonObject(with: request.body) as? [String: Any] ?? [:])
            if let response = try controller.settings.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.schedules.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.nativeRecording.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.files.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.networkRelay.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.capabilities.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.maintenance.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.ota.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.nativeAssistant.route(method: request.method, path: request.path, body: object) { return response }
            if let response = try controller.assistantRuntime.route(method: request.method, path: request.path, body: object) {
                return response
            }
            if let response = try controller.speech.route(method: request.method, path: request.path, body: object, rawBody: request.rawBody, hasQuery: request.hasQuery) {
                return response
            }
            if let response = try controller.displays.route(method: request.method, path: request.path, body: object) {
                return response
            }
            switch (request.method, request.path) {
            case ("POST", "/v1/device/visibility"):
                guard let foreground = object["isAppForeground"] as? Bool else {
                    throw BridgeError(status: 400, message: "isAppForeground must be Boolean")
                }
                try controller.synchronizeAppVisibility(foreground)
                return (202, controller.visibilityStatus)
            case ("POST", "/v1/device/connect"):
                try controller.connect()
                return (200, controller.diagnostics)
            case ("POST", "/v1/device/pairing/prepare"):
                try controller.prepareSystemPairing()
                return (200, controller.diagnostics)
            case ("POST", "/v1/device/synchronize"):
                return (200, try controller.synchronizeDeviceState())
            case ("POST", "/v1/device/recover-data-channel"):
                controller.interruptDataChannel()
                return (202, controller.diagnostics)
            case ("POST", "/v1/device/recovery/suspend"):
                controller.suspendConnectionRecovery()
                return (200, controller.diagnostics)
            case ("POST", "/v1/notifications"):
                guard let title = object["title"] as? String, let body = object["body"] as? String else {
                    throw BridgeError(status: 400, message: "title and body are required")
                }
                try controller.postNotification(title: title, body: body, source: object)
                return (202, ["ok": true, "sent": "notification"])
            case ("POST", "/v1/teleprompter"):
                guard let text = object["text"] as? String else {
                    throw BridgeError(status: 400, message: "text is required")
                }
                let title = object["title"] as? String ?? "OpenRayneo"
                let speed = object["speed"] as? Int ?? 120
                let documentID = try controller.startTeleprompter(title: title, text: text, speed: speed, documentID: object["did"] as? String, options: object["settings"] as? [String: Any] ?? [:], clientOperationID: object["clientOperationID"] as? String)
                return (202, ["ok": true, "sent": "teleprompter", "did": documentID])
            case ("GET", "/v1/teleprompter"):
                return (200, controller.teleprompterStatus)
            case ("POST", "/v1/teleprompter/check-state"):
                return (200, try controller.synchronizeTeleprompterState())
            case ("POST", "/v1/teleprompter/library"):
                try controller.updateTeleprompterLibrary(object)
                return (202, ["ok": true, "sent": "library_update"])
            case ("POST", "/v1/teleprompter/settings"):
                try controller.updateTeleprompterSettings(object)
                return (202, ["ok": true, "sent": "settings_update"])
            case ("POST", "/v1/teleprompter/progress"):
                try controller.updateTeleprompterProgress(object)
                return (202, ["ok": true, "sent": "progress_update"])
            case ("POST", "/v1/teleprompter/pause"), ("POST", "/v1/teleprompter/resume"), ("POST", "/v1/teleprompter/stop"):
                let action = String(request.path.split(separator: "/").last ?? "")
                try controller.controlTeleprompter(action, clientOperationID: object["clientOperationID"] as? String)
                return (202, ["ok": true, "sent": action])
            default:
                return (404, ["error": "route not found"])
            }
        } catch let error as BridgeError {
            return (error.status, ["error": error.message])
        } catch {
            return (400, ["error": error.localizedDescription])
        }
    }

    private static func parseRequestBuffer(_ data: Data) throws -> HTTPRequest? {
        guard let boundary = data.range(of: Data("\r\n\r\n".utf8)) else {
            if data.count > maxHeaderBytes {
                throw BridgeError(status: 431, message: "request headers too large")
            }
            return nil
        }
        let headerBytesCount = data.distance(from: data.startIndex, to: boundary.lowerBound)
        guard headerBytesCount <= maxHeaderBytes else {
            throw BridgeError(status: 431, message: "request headers too large")
        }
        let headerText = String(decoding: data[data.startIndex..<boundary.lowerBound], as: UTF8.self)
        let lines = headerText.components(separatedBy: "\r\n")
        guard let firstLine = lines.first else { throw BridgeError(status: 400, message: "malformed request line") }
        let requestParts = firstLine.split(separator: " ")
        guard requestParts.count >= 2 else { throw BridgeError(status: 400, message: "malformed request line") }
        let rawTarget = String(requestParts[1])
        let components = URLComponents(string: rawTarget)
        let path = components?.path ?? String(rawTarget.split(separator: "?", maxSplits: 1, omittingEmptySubsequences: false).first ?? "")
        guard !path.isEmpty, path.hasPrefix("/") else { throw BridgeError(status: 400, message: "malformed request line") }

        var headers: [String: String] = [:]
        for line in lines.dropFirst() where !line.isEmpty {
            let parts = line.split(separator: ":", maxSplits: 1, omittingEmptySubsequences: false)
            guard parts.count == 2 else { throw BridgeError(status: 400, message: "malformed header line") }
            headers[parts[0].trimmingCharacters(in: .whitespaces).lowercased()] = parts[1].trimmingCharacters(in: .whitespaces)
        }
        let contentLength: Int
        if let rawLength = headers["content-length"] {
            guard let parsed = Int(rawLength), parsed >= 0 else { throw BridgeError(status: 400, message: "invalid content-length") }
            guard parsed <= maxBodyBytes else { throw BridgeError(status: 413, message: "request body too large") }
            contentLength = parsed
        } else {
            contentLength = 0
        }

        let bodyOffset = data.distance(from: data.startIndex, to: boundary.upperBound)
        let requiredBytes = bodyOffset + contentLength
        guard data.count >= requiredBytes else { return nil }

        let bodyStart = data.index(data.startIndex, offsetBy: bodyOffset)
        let bodyEnd = data.index(bodyStart, offsetBy: contentLength)
        let rawBody = data.subdata(in: bodyStart..<bodyEnd)
        let hasQuery = rawTarget.contains("?")
        var query: [String: Any] = [:]
        for item in components?.queryItems ?? [] {
            if let value = item.value { query[item.name] = Int(value).map { $0 as Any } ?? value }
        }
        return HTTPRequest(
            method: String(requestParts[0]),
            path: path,
            headers: headers,
            body: contentLength == 0 && !query.isEmpty ? try JSONSerialization.data(withJSONObject: query) : rawBody,
            rawBody: rawBody,
            hasQuery: hasQuery
        )
    }

    private static func isAllowedHostHeader(_ rawHost: String?) -> Bool {
        guard let rawHost = rawHost?.trimmingCharacters(in: .whitespaces), !rawHost.isEmpty else { return true }
        let lower = rawHost.lowercased()
        if lower.hasPrefix("[::1]") {
            let rest = lower.dropFirst(5)
            return rest.isEmpty || (rest.first == ":" && UInt16(rest.dropFirst()) != nil)
        }
        let parts = lower.split(separator: ":", maxSplits: 1, omittingEmptySubsequences: false)
        if parts.count == 2 {
            guard UInt16(parts[1]) != nil else { return false }
        }
        let host = String(parts[0])
        return host == "127.0.0.1" || host == "localhost"
    }

    private static func isValidBearerHeader(_ header: String?, expectedToken: String) -> Bool {
        guard let header, header.hasPrefix("Bearer ") else { return false }
        let candidate = Array(header.dropFirst("Bearer ".count).utf8)
        let expected = Array(expectedToken.utf8)
        guard !expected.isEmpty else { return false }
        var diff = candidate.count ^ expected.count
        let count = max(candidate.count, expected.count)
        for index in 0..<count {
            let lhs = index < candidate.count ? candidate[index] : 0
            let rhs = index < expected.count ? expected[index] : 0
            diff |= Int(lhs ^ rhs)
        }
        return diff == 0
    }

    private func readRequest(_ fd: Int32) throws -> HTTPRequest {
        let maxReadLimit = Self.maxHeaderBytes + Self.maxBodyBytes + 4096
        let deadline = Date().addingTimeInterval(15)
        var data = Data()
        var buffer = [UInt8](repeating: 0, count: 8192)
        while data.count <= maxReadLimit {
            if Date() >= deadline {
                throw BridgeError(status: 408, message: "request timed out")
            }
            let received = buffer.withUnsafeMutableBytes { Darwin.recv(fd, $0.baseAddress, $0.count, 0) }
            if received < 0 {
                if errno == EINTR { continue }
                if errno == EAGAIN || errno == EWOULDBLOCK {
                    throw BridgeError(status: 408, message: "request timed out")
                }
                throw BridgeError(status: 400, message: "socket read failed")
            }
            if received == 0 { break }
            data.append(contentsOf: buffer.prefix(received))
            if let request = try Self.parseRequestBuffer(data) { return request }
        }
        if let request = try Self.parseRequestBuffer(data) { return request }
        throw BridgeError(status: 400, message: data.isEmpty ? "empty request" : "incomplete HTTP request")
    }

    private func sendAll(_ fd: Int32, _ data: Data) {
        let deadline = Date().addingTimeInterval(15)
        data.withUnsafeBytes { rawBuffer in
            guard let base = rawBuffer.baseAddress else { return }
            var totalSent = 0
            while totalSent < rawBuffer.count {
                if Date() >= deadline { break }
                let sent = Darwin.send(fd, base.advanced(by: totalSent), rawBuffer.count - totalSent, 0)
                if sent > 0 {
                    totalSent += sent
                } else if sent < 0 && errno == EINTR {
                    continue
                } else {
                    break
                }
            }
        }
    }

    private func writeError(_ fd: Int32, status: Int, message: String) {
        let response = (try? JSONSerialization.data(withJSONObject: ["error": message], options: [.sortedKeys])) ?? Data("{}".utf8)
        let reason = Self.reasonPhrase(for: status)
        var bytes = Data("HTTP/1.1 \(status) \(reason)\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: \(response.count)\r\n\r\n".utf8)
        bytes.append(response)
        sendAll(fd, bytes)
    }

    private static func reasonPhrase(for status: Int) -> String {
        switch status {
        case 200: return "OK"
        case 202: return "Accepted"
        case 400: return "Bad Request"
        case 401: return "Unauthorized"
        case 403: return "Forbidden"
        case 404: return "Not Found"
        case 408: return "Request Timeout"
        case 409: return "Conflict"
        case 413: return "Payload Too Large"
        case 431: return "Request Header Fields Too Large"
        case 502: return "Bad Gateway"
        case 503: return "Service Unavailable"
        case 504: return "Gateway Timeout"
        default: return "Internal Server Error"
        }
    }
}

/// Strict RFC-8259 JSON parser distinguishing exact integers from floats/exponents, booleans, and null.
enum StrictJSONValue {
    case object([String: StrictJSONValue]), array([StrictJSONValue]), string(String)
    case integer(Int), floating(Double), bool(Bool), null

    static func parse(_ data: Data) throws -> StrictJSONValue {
        var parser = StrictJSONParser(bytes: Array(data))
        let value = try parser.parseValue()
        parser.skipWS()
        guard parser.i == parser.bytes.count else { throw BridgeError(status: 400, message: "Trailing characters in JSON body") }
        return value
    }
}

private struct StrictJSONParser {
    let bytes: [UInt8]; var i = 0
    mutating func skipWS() { while i < bytes.count && [0x20, 0x09, 0x0a, 0x0d].contains(bytes[i]) { i += 1 } }

    mutating func parseValue() throws -> StrictJSONValue {
        skipWS()
        guard i < bytes.count else { throw BridgeError(status: 400, message: "Unexpected end of JSON body") }
        switch bytes[i] {
        case 0x7b: return try parseObject()
        case 0x5b: return try parseArray()
        case 0x22: return .string(try parseString())
        case 0x74: try expect("true"); return .bool(true)
        case 0x66: try expect("false"); return .bool(false)
        case 0x6e: try expect("null"); return .null
        case 0x2d, 0x30...0x39: return try parseNumber()
        default: throw BridgeError(status: 400, message: "Invalid JSON token")
        }
    }

    private mutating func expect(_ lit: String) throws {
        let exp = Array(lit.utf8)
        guard i + exp.count <= bytes.count, Array(bytes[i..<(i + exp.count)]) == exp else {
            throw BridgeError(status: 400, message: "Invalid JSON literal")
        }
        i += exp.count
    }

    private mutating func parseObject() throws -> StrictJSONValue {
        i += 1; skipWS()
        var obj: [String: StrictJSONValue] = [:]
        if i < bytes.count, bytes[i] == 0x7d { i += 1; return .object(obj) }
        while true {
            skipWS()
            guard i < bytes.count, bytes[i] == 0x22 else { throw BridgeError(status: 400, message: "Expected JSON key") }
            let key = try parseString(); skipWS()
            guard i < bytes.count, bytes[i] == 0x3a else { throw BridgeError(status: 400, message: "Expected ':'") }
            i += 1; obj[key] = try parseValue(); skipWS()
            guard i < bytes.count else { throw BridgeError(status: 400, message: "Unterminated JSON object") }
            if bytes[i] == 0x7d { i += 1; return .object(obj) }
            guard bytes[i] == 0x2c else { throw BridgeError(status: 400, message: "Expected ',' or '}'") }
            i += 1
        }
    }

    private mutating func parseArray() throws -> StrictJSONValue {
        i += 1; skipWS()
        var arr: [StrictJSONValue] = []
        if i < bytes.count, bytes[i] == 0x5d { i += 1; return .array(arr) }
        while true {
            arr.append(try parseValue()); skipWS()
            guard i < bytes.count else { throw BridgeError(status: 400, message: "Unterminated JSON array") }
            if bytes[i] == 0x5d { i += 1; return .array(arr) }
            guard bytes[i] == 0x2c else { throw BridgeError(status: 400, message: "Expected ',' or ']'") }
            i += 1
        }
    }

    private mutating func parseString() throws -> String {
        let start = i; i += 1
        while i < bytes.count {
            let b = bytes[i]
            if b == 0x5c { i += 2; continue }
            if b == 0x22 {
                i += 1
                guard let s = try? JSONSerialization.jsonObject(with: Data(bytes[start..<i]), options: [.fragmentsAllowed]) as? String else {
                    throw BridgeError(status: 400, message: "Invalid JSON string")
                }
                return s
            }
            if b < 0x20 { throw BridgeError(status: 400, message: "Unescaped control char in JSON string") }
            i += 1
        }
        throw BridgeError(status: 400, message: "Unterminated JSON string")
    }

    private mutating func parseNumber() throws -> StrictJSONValue {
        let start = i; var isFloat = false
        if bytes[i] == 0x2d { i += 1 }
        guard i < bytes.count else { throw BridgeError(status: 400, message: "Invalid JSON number") }
        if bytes[i] == 0x30 { i += 1 }
        else if (0x31...0x39).contains(bytes[i]) { while i < bytes.count, (0x30...0x39).contains(bytes[i]) { i += 1 } }
        else { throw BridgeError(status: 400, message: "Invalid JSON number") }
        if i < bytes.count, bytes[i] == 0x2e {
            isFloat = true; i += 1; let frac = i
            while i < bytes.count, (0x30...0x39).contains(bytes[i]) { i += 1 }
            guard i > frac else { throw BridgeError(status: 400, message: "Invalid JSON fraction") }
        }
        if i < bytes.count, bytes[i] == 0x65 || bytes[i] == 0x45 {
            isFloat = true; i += 1
            if i < bytes.count, bytes[i] == 0x2b || bytes[i] == 0x2d { i += 1 }
            let exp = i
            while i < bytes.count, (0x30...0x39).contains(bytes[i]) { i += 1 }
            guard i > exp else { throw BridgeError(status: 400, message: "Invalid JSON exponent") }
        }
        let text = String(decoding: bytes[start..<i], as: UTF8.self)
        if isFloat {
            guard let dbl = Double(text) else { throw BridgeError(status: 400, message: "Invalid JSON float") }
            return .floating(dbl)
        }
        guard let intVal = Int(text) else { throw BridgeError(status: 400, message: "Integer out of range") }
        return .integer(intVal)
    }
}

