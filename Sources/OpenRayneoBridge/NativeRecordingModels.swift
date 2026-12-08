// Copyright 2026 Tobi1chi
// SPDX-License-Identifier: Apache-2.0

import Foundation

struct NativeAudioRange: Codable {
    var offset: Int
    var length: Int
    var end: Int { offset + length }
}

struct NativeRecordingEntry: Codable {
    var uuid: String
    var sid: String?
    var state: String
    var mode: Int
    var rawPath: String
    var wavPath: String?
    var seconds: Double
    var finalized: Bool
    var completed: Bool
    var expectedBytes: Int?
    var ranges: [NativeAudioRange]
    var receivedBytes: Int
    var updatedAt: Date
    var error: String?
    var markers: [RecordingMarker]?
    var timelineSeconds: Double?
    var timelineUpdatedAt: Date?
    var timelineSource: String?
    var localUUID: String?
    var origin: String?
    var recordingStartedAtMilliseconds: Int64?
    var recordingStartTimeSource: String?
}

struct NativeOfflineImportBatch {
    let generation: Int
    let uuids: Set<String>
    let importedUUIDs: Set<String>
    var pendingUUIDs: Set<String>
}

final class NativeRecordingCapture {
    var entry: NativeRecordingEntry
    let metadataURL: URL
    private var source: FileHandle?
    private var wav: WAVRecording?
    private var decoder: OpusDecoder?
    private var decodedOffset = 0
    private var lastCheckpoint = Date.distantPast

    init(entry: NativeRecordingEntry, metadataURL: URL) {
        self.entry = entry; self.metadataURL = metadataURL
    }

    deinit { try? source?.close() }

    func elapsed(at date: Date = Date()) -> Double {
        let base = entry.timelineSeconds ?? entry.seconds
        return base + (entry.state == "recording" ? max(0, date.timeIntervalSince(entry.timelineUpdatedAt ?? date)) : 0)
    }

    func setState(_ state: String, at date: Date = Date()) {
        entry.timelineSeconds = elapsed(at: date); entry.timelineUpdatedAt = date; entry.state = state
    }

    func alignTimeline(seconds: Double, source: String, at date: Date = Date()) {
        entry.timelineSeconds = seconds; entry.timelineUpdatedAt = date; entry.timelineSource = source
    }

    func establishLiveStart(observedAt date: Date? = nil, requestedByMac: Bool = false) {
        guard entry.origin == "live", entry.recordingStartedAtMilliseconds == nil else { return }
        if let date {
            entry.recordingStartedAtMilliseconds = Int64(date.timeIntervalSince1970 * 1000)
            entry.recordingStartTimeSource = requestedByMac ? "host_requested_start" : "host_observed_start"
        } else if let sid = entry.sid, sid.utf8.count == 13,
                  sid.utf8.allSatisfy({ $0 >= 48 && $0 <= 57 }), let milliseconds = Int64(sid),
                  milliseconds >= 946_684_800_000,
                  milliseconds <= Int64((Date().timeIntervalSince1970 + 300) * 1000) {
            entry.recordingStartedAtMilliseconds = milliseconds
            entry.recordingStartTimeSource = "live_sid_milliseconds"
        }
    }

    func addMarker(source: String, content: String = "", at date: Date = Date()) throws -> Int {
        let position = floor(elapsed(at: date))
        if let last = entry.markers?.last, position - last.positionSeconds < 5 { return 2 }
        let marker = RecordingMarker(positionSeconds: position, content: content, source: source,
                                     timeBasis: entry.timelineSource ?? "host_recording_clock")
        let previous = entry.markers
        entry.markers = (previous ?? []) + [marker]
        do { try save(force: true) }
        catch { entry.markers = previous; throw error }
        return 1
    }

    func save(force: Bool = false) throws {
        guard force || Date().timeIntervalSince(lastCheckpoint) >= 1 else { return }
        entry.updatedAt = Date()
        try source?.synchronize()
        let encoder = JSONEncoder(); encoder.dateEncodingStrategy = .iso8601
        try encoder.encode(entry).write(to: metadataURL, options: .atomic)
        lastCheckpoint = Date()
    }

    private func openAudio(rebuild: Bool = false) throws {
        if source == nil { source = try FileHandle(forUpdating: URL(fileURLWithPath: entry.rawPath)) }
        if wav == nil || rebuild {
            if let old = wav, !old.finalized { try old.finish() }
            let next = try WAVRecording(sampleRate: 48_000, channels: 2)
            wav = next; decoder = try OpusDecoder(sampleRate: 48_000, channels: 2)
            decodedOffset = 0; entry.wavPath = next.url.path; entry.finalized = false
        }
    }

    func append(_ data: Data, offset: Int) throws {
        let end = offset + data.count
        let alreadyCovered = entry.ranges.contains { $0.offset <= offset && $0.end >= end }
        if entry.finalized && alreadyCovered { return }
        let restart = entry.finalized
        try openAudio(rebuild: restart)
        guard let source else { return }
        try source.seek(toOffset: UInt64(offset)); try source.write(contentsOf: data)
        entry.receivedBytes += data.count
        entry.ranges.append(NativeAudioRange(offset: offset, length: data.count))
        entry.ranges.sort { $0.offset < $1.offset }
        var merged: [NativeAudioRange] = []
        for range in entry.ranges {
            if let last = merged.last, range.offset <= last.end {
                merged[merged.count - 1].length = max(last.end, range.end) - last.offset
            } else { merged.append(range) }
        }
        entry.ranges = merged
        if let end = merged.last?.end, !entry.finalized {
            let position = Double(end / 240) * 0.02
            alignTimeline(seconds: max(elapsed(), position), source: "audio_offset_and_host_clock")
        }
        try drain()
        if entry.completed { try finishIfCovered() }
        else if !["paused", "stopping", "pausing", "resuming", "syncing"].contains(entry.state) { entry.state = "recording" }
        try save()
    }

    private func drain() throws {
        guard let first = entry.ranges.first, first.offset == 0, let source, let decoder, let wav, !wav.finalized else { return }
        while decodedOffset + 240 <= first.end {
            try source.seek(toOffset: UInt64(decodedOffset))
            guard let packet = try source.read(upToCount: 240), packet.count == 240 else { break }
            try wav.append(decoder.decode(packet)); decodedOffset += 240
        }
        entry.seconds = Double(decodedOffset / 240) * 0.02
    }

    func finishIfCovered() throws {
        guard entry.completed, entry.ranges.count == 1, let first = entry.ranges.first,
              first.offset == 0, first.end > 0, first.end % 240 == 0,
              entry.expectedBytes.map({ first.end >= $0 }) ?? true else {
            entry.state = "waitingForData"; try save(force: true); return
        }
        if !entry.finalized {
            try openAudio(); try drain(); try wav?.finish()
            entry.finalized = true
        }
        entry.state = "completed"; entry.error = nil
        try save(force: true)
    }

    func export() throws {
        if entry.finalized { return }
        try openAudio(); try drain()
        if entry.completed { try finishIfCovered() }
        try save(force: true)
    }

    var status: [String: Any] {
        var recording: [String: Any] = ["sampleRate": 48_000, "channels": 2, "seconds": entry.seconds, "finalized": entry.finalized]
        if let path = entry.wavPath { recording["path"] = path }
        return ["uuid": entry.uuid, "sid": entry.sid as Any? ?? NSNull(), "state": entry.state,
                "localUUID": entry.localUUID ?? metadataURL.deletingPathExtension().lastPathComponent,
                "origin": entry.origin ?? "unknown",
                "recordingStartedAtMilliseconds": entry.recordingStartedAtMilliseconds as Any? ?? NSNull(),
                "recordingStartTimeSource": entry.recordingStartTimeSource as Any? ?? NSNull(),
                "elapsedSeconds": elapsed(), "markers": (entry.markers ?? []).map(\.json),
                "mode": entry.mode, "recording": recording, "sourcePath": entry.rawPath,
                "receivedBytes": entry.receivedBytes, "decodedBytes": Int(entry.seconds * 48_000 / 960) * 240,
                "coveredRanges": entry.ranges.map { ["offset": $0.offset, "length": $0.length] },
                "expectedBytes": entry.expectedBytes as Any? ?? NSNull(), "error": entry.error as Any? ?? NSNull()]
    }
}
