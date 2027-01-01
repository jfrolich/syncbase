#if os(Linux)
// What the client uses of Apple's systems and Linux lacks. Only the package's tests run there, so this
// is as little as they need: apps run on Apple's systems.
import Foundation
@_exported import FoundationNetworking
import Glibc

struct CFTypeID: Equatable { let isBoolean: Bool }
func CFGetTypeID(_ number: NSNumber) -> CFTypeID { CFTypeID(isBoolean: String(cString: number.objCType) == "c") }
func CFBooleanGetTypeID() -> CFTypeID { CFTypeID(isBoolean: true) }
func CFNumberIsFloatType(_ number: NSNumber) -> Bool { ["d", "f"].contains(String(cString: number.objCType)) }

/// Not SHA-256: it only names the folders of a test's scopes, so four short hashes of the same size do.
enum SHA256 {
    static func hash(data: Data) -> [UInt8] {
        (UInt64(0) ..< 4).flatMap { part in
            let hash = data.reduce(0xCBF2_9CE4_8422_2325 &+ part) { ($0 ^ UInt64($1)) &* 0x100_0000_01B3 }
            return (0 ..< 8).map { UInt8(truncatingIfNeeded: hash >> ($0 * 8)) }
        }
    }
}

/// In place of Foundation's, which on Linux hands over a message in pieces (swift-corelibs-foundation#5671),
/// loses close codes like 4403 and allows six connections to a server. Only `ws://`, to a server on this machine.
final class URLSessionWebSocketTask: @unchecked Sendable {
    enum Message: Sendable { case data(Data), string(String) }
    struct CloseCode: RawRepresentable, Sendable {
        let rawValue: Int
        static let normalClosure = CloseCode(rawValue: 1000), goingAway = CloseCode(rawValue: 1001)
    }

    var maximumMessageSize = 0
    private let url: URL
    private let file = socket(AF_INET, Int32(SOCK_STREAM.rawValue), 0)
    private let reading = DispatchQueue(label: "websocket.read"), writing = DispatchQueue(label: "websocket.write")
    private let (messages, arrived) = AsyncThrowingStream<Message, any Error>.makeStream()
    private let lock = NSLock()
    private var closed: (code: Int, reason: Data?) = (0, nil)
    private var status: Int?
    /// Who waits for a pong. `nil`: it ended, so none comes.
    private var pinging: [@Sendable ((any Error)?) -> Void]? = []

    init(_ url: URL) { self.url = url }
    deinit { close(file) }

    var closeCode: CloseCode { CloseCode(rawValue: lock.withLock { closed.code }) }
    var closeReason: Data? { lock.withLock { closed.reason } }
    var response: URLResponse? { lock.withLock { status }.flatMap { HTTPURLResponse(url: url, statusCode: $0, httpVersion: nil, headerFields: nil) } }

    func resume() {
        // What is sent waits for the handshake.
        writing.suspend()
        reading.async { [self] in
            let opened = Result { try open() }
            writing.resume()
            do {
                try opened.get()
                while let message = try next() { arrived.yield(message) }
                throw URLError(.networkConnectionLost)
            } catch {
                shutdown(file, Int32(SHUT_RDWR))
                arrived.finish(throwing: error)
                ponged(error)
            }
        }
    }

    func receive() async throws -> Message {
        for try await message in messages { return message }
        throw URLError(.networkConnectionLost)
    }

    func send(_ message: Message) async throws {
        try await withCheckedThrowingContinuation { done in
            writing.async { [self] in
                done.resume(with: Result {
                    switch message {
                    case let .data(data): try write(2, data)
                    case let .string(text): try write(1, Data(text.utf8))
                    }
                })
            }
        }
    }

    func sendPing(pongReceiveHandler: @escaping @Sendable ((any Error)?) -> Void) {
        let waits = lock.withLock { pinging?.append(pongReceiveHandler) != nil }
        guard waits else { return pongReceiveHandler(URLError(.networkConnectionLost)) }
        writing.async { [self] in try? write(9, Data()) }
    }

    private func ponged(_ error: (any Error)?) {
        let all = lock.withLock { () -> [@Sendable ((any Error)?) -> Void] in
            defer { pinging = error == nil ? [] : nil }
            return pinging ?? []
        }
        for done in all { done(error) }
    }

    func cancel(with closeCode: CloseCode, reason: Data?) {
        shutdown(file, Int32(SHUT_RD))
        writing.async { [self] in
            try? write(8, Data([UInt8(closeCode.rawValue >> 8), UInt8(closeCode.rawValue & 255)]) + (reason ?? Data()))
            shutdown(file, Int32(SHUT_RDWR))
        }
    }

    private func open() throws {
        var address = sockaddr_in()
        address.sin_family = sa_family_t(AF_INET)
        address.sin_port = in_port_t(url.port ?? 80).bigEndian
        address.sin_addr.s_addr = inet_addr("127.0.0.1")
        let connected = withUnsafePointer(to: &address) {
            $0.withMemoryRebound(to: sockaddr.self, capacity: 1) { connect(file, $0, socklen_t(MemoryLayout<sockaddr_in>.size)) }
        }
        guard connected == 0 else { throw URLError(.cannotConnectToHost) }
        let parts = URLComponents(url: url, resolvingAgainstBaseURL: false)!
        try write(Data("""
        GET \(parts.percentEncodedPath)?\(parts.percentEncodedQuery ?? "") HTTP/1.1\r
        Host: 127.0.0.1:\(url.port ?? 80)\r
        Upgrade: websocket\r
        Connection: Upgrade\r
        Sec-WebSocket-Version: 13\r
        Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r
        \r

        """.utf8))
        var head = Data()
        while !head.suffix(4).elementsEqual("\r\n\r\n".utf8) { head += try read(1) }
        let status = Int(String(decoding: head, as: UTF8.self).split(separator: " ")[1])
        lock.withLock { self.status = status }
        guard status == 101 else { throw URLError(.badServerResponse) }
    }

    /// The next whole message: `nil` once the server closed.
    private func next() throws -> Message? {
        var message = Data(), kind: UInt8 = 0
        while true {
            let head = try read(2)
            var size = Int(head[1] & 127)
            if size > 125 { size = try read(size == 126 ? 2 : 8).reduce(0) { $0 << 8 | Int($1) } }
            let body = try read(size)
            switch head[0] & 15 {
            case 8:
                lock.withLock { closed = body.count < 2 ? (1005, nil) : (Int(body[0]) << 8 | Int(body[1]), Data(body.dropFirst(2))) }
                return nil
            case 9: writing.async { [self] in try? write(10, body) }
            case 10: ponged(nil)
            case let part:
                if part != 0 { kind = part }
                message += body
                if head[0] & 128 != 0 { return kind == 1 ? .string(String(decoding: message, as: UTF8.self)) : .data(message) }
            }
        }
    }

    private func read(_ count: Int) throws -> Data {
        var data = Data(count: count), done = 0
        while done < count {
            let n = data.withUnsafeMutableBytes { recv(file, $0.baseAddress! + done, count - done, 0) }
            guard n > 0 else { throw URLError(.networkConnectionLost) }
            done += n
        }
        return data
    }

    /// A frame. The mask is zero, so the bytes stay as they are.
    private func write(_ kind: UInt8, _ body: Data) throws {
        var frame = Data([128 | kind])
        switch body.count {
        case ...125: frame.append(128 | UInt8(body.count))
        case ...0xFFFF: frame += [128 | 126, UInt8(body.count >> 8), UInt8(body.count & 255)]
        default: frame += [128 | 127] + (0 ..< 8).reversed().map { UInt8(body.count >> ($0 * 8) & 255) }
        }
        try write(frame + [0, 0, 0, 0] + body)
    }

    private func write(_ data: Data) throws {
        var done = 0
        while done < data.count {
            let n = data.withUnsafeBytes { Glibc.send(file, $0.baseAddress! + done, data.count - done, Int32(MSG_NOSIGNAL)) }
            guard n > 0 else { throw URLError(.networkConnectionLost) }
            done += n
        }
    }
}

extension URLSession {
    func webSocketTask(with url: URL) -> Syncbase.URLSessionWebSocketTask { Syncbase.URLSessionWebSocketTask(url) }
}
#endif
