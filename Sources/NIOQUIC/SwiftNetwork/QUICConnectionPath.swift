//===----------------------------------------------------------------------===//
//
// This source file is part of the SwiftNIO open source project
//
// Copyright (c) 2026 Apple Inc. and the SwiftNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of SwiftNIO project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

public import Logging
public import NIOCore
@_spi(Essentials) @_spi(ProtocolProvider) public import SwiftNetwork

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Android)
import Android
#elseif canImport(Musl)
import Musl
#endif

/// One network path for a connection.
///
/// The path is the bridge between SwiftNetwork and our code on the network-side. It is attached to
/// the SwiftNetwork `QUICConnection` as the lower datagram protocol of this path and deals with
/// both getting bytes in and out of it.
@available(anyAppleOS 27, *)
@usableFromInline
final class QUICConnectionPath<Consumer: QUICStreamConsumer & ~Copyable>: ExternalOutboundDatagramLinkage {

    @usableFromInline
    typealias UpperProtocol = BaseInboundDatagramLinkage

    /// The endpoint information (IP, port) for this path.
    @usableFromInline
    let remoteAddress: SocketAddress
    /// The address and port the way SwiftNetwork tells paths apart and names them in its events.
    @usableFromInline
    let addressEndpointType: AddressEndpoint.AddressEndpointType
    /// QUIC path validation status.
    @usableFromInline
    var isValidated: Bool
    /// After detaching the path SwiftNetwork, swift-nio-quic should keep the path until draining its outgoing packets.
    @usableFromInline
    internal var isDetachedBySwiftNetwork = false

    @usableFromInline
    internal let logger: Logger
    @usableFromInline
    internal var logPrefix: String

    // SwiftNetwork requirements for protocol conformance
    @usableFromInline
    internal var identifier: InstanceIdentifier
    @usableFromInline
    internal var eventManager = ProtocolEventManager()
    @usableFromInline
    internal var context: SwiftNetwork.NetworkContext
    @usableFromInline
    internal var upperProtocol: UpperProtocol = .init()

    @usableFromInline
    internal enum State {
        /// Not attached to a connection yet.
        case idle
        /// Attached to the related connection.
        case attached(SwiftNetworkQUICConnection<Consumer>.PathView)
        /// Detached from its connection on teardown.
        case detached
    }

    @usableFromInline
    internal var state: State = .idle

    @usableFromInline
    internal let framePool: FramePool
    @usableFromInline
    internal var coalescer: GSOCoalescer
    @usableFromInline
    internal var inputPacketQueue: FrameArray

    /// Registers the path with `context`, which acquires the event context: must be called with none held.
    @inlinable
    init(
        role: Role,
        remoteAddress: SocketAddress,
        context: NetworkContext,
        framePool: FramePool,
        isValidated: Bool,
        maxSegments: Int,
        bufferPoolCapacity: Int,
        logger: Logger
    ) {
        self.remoteAddress = remoteAddress
        self.addressEndpointType = remoteAddress.addressEndpointType
        self.isValidated = isValidated
        self.logPrefix = "[\(role.description)][Path]"
        self.logger = logger
        self.context = context
        self.framePool = framePool
        self.coalescer = GSOCoalescer(
            remoteAddress: remoteAddress,
            framePool: framePool,
            maxSegments: maxSegments,
            bufferPoolCapacity: bufferPoolCapacity
        )
        self.inputPacketQueue = FrameArray(capacity: 10)
        self.identifier = InstanceIdentifier(context: context, eventManager: &self.eventManager)
    }

    deinit {
        self.inputPacketQueue.finalizeAllFramesAsFailed()
        self.coalescer.finalizeAllFramesAsFailed()
    }

    /// Attaches the path to the connection behind `view`, which it reports to.
    ///
    /// Precondition: The current state must be idle.
    @inlinable
    func attach(_ view: SwiftNetworkQUICConnection<Consumer>.PathView) {
        switch self.state {
        case .idle:
            self.state = .attached(view)
        case .attached, .detached:
            preconditionFailure("A path can only be attached from an idle state.")
        }
    }

    /// Log a message. Disabled in DEBUG builds.
    @inlinable
    func log(_ logMessage: @autoclosure () -> String) {
        #if DEBUG
        let message = logMessage()
        self.logger.trace("\(self.logPrefix) \(message)")
        #endif
    }

    // Called from SwiftNetworkQUICConnection to notify the stack that there are inbound packets available.
    // This function is important for getting data into the stack
    @inlinable
    func invokeInputAvailable(in eventContext: inout NetworkContext.EventContext) {
        self.upperProtocol.deliverInboundDataAvailableEvent(from: self.identifier, in: &eventContext)
    }

    /// Notify SwiftNetwork that the path is gone.
    @inlinable
    func invokeDisconnected(in eventContext: inout NetworkContext.EventContext) {
        self.upperProtocol.deliverDisconnectedEvent(error: nil, from: self.identifier, in: &eventContext)
    }

    // MARK: - Inbound

    @inlinable
    var hasQueuedInboundPackets: Bool {
        !self.inputPacketQueue.isEmpty
    }

    @inlinable
    func enqueueInboundPacket(_ packet: NIOCore.ByteBuffer) {
        switch self.state {
        case .idle, .attached:
            var packet = packet
            packet.withUnsafeMutableReadableBytesWithStorageManagement2 { buffer, owner in
                self.inputPacketQueue.add(frame: Frame(customBuffer: buffer, owner: owner))
            }
        case .detached:
            // A late packet for a torn-down connection: drop it instead of holding it until deinit.
            return
        }
    }

    @inlinable
    func drainInboundFrames(maximumDatagramCount: Int) -> FrameArray? {
        if self.inputPacketQueue.count == 0 {
            return nil
        }
        return self.inputPacketQueue.drainArray(maximumFrameCount: maximumDatagramCount)
    }

    @inlinable
    func finalizeQueuedInboundFramesAsFailed() {
        self.inputPacketQueue.finalizeAllFramesAsFailed()
    }

    // MARK: - Outbound

    @inlinable
    var hasQueuedOutboundData: Bool {
        !self.coalescer.isEmpty
    }

    @inlinable
    func appendOutboundFrames(_ frames: consuming FrameArray) {
        self.coalescer.append(frames: frames)
    }

    @inlinable
    func finalizeQueuedOutboundFramesAsFailed() {
        self.coalescer.finalizeAllFramesAsFailed()
    }

    /// Writes every packet queued for sending on this path to `transport`.
    @inlinable
    func drainPacketsToSend(to transport: some QUICTransport) {
        while let packet = self.coalescer.next() {
            transport.writeDatagram(packet, promise: nil)
        }
    }

    // MARK: - Teardown

    /// Detaches the path from its connection and from SwiftNetwork, breaking the cycles with both. A detached path
    /// drops inbound packets and outbound datagrams.
    ///
    /// The framework releases the path itself from above, through `teardown(in:)`, when the QUIC
    /// instance destroys its path for it.
    @inlinable
    func detach() {
        self.state = .detached
        // SwiftNetwork's path holds this path as its lower protocol, so drop the reference back to it.
        self.upperProtocol = .init()
    }
}

@available(anyAppleOS 27, *)
extension QUICConnectionPath: ProtocolInstance where Consumer: ~Copyable {}

@available(anyAppleOS 27, *)
extension QUICConnectionPath where Consumer: ~Copyable {
    // The framework's answer for its own lower protocols: connected once this path delivered its
    // connected event, and no longer once it delivered its disconnected event or was released.
    @usableFromInline
    func protocolIsConnected(in eventContext: inout NetworkContext.EventContext) -> Bool {
        self.identifier.isConnected(in: &eventContext)
    }

    @usableFromInline
    func getMetrics(
        requestedNetworkMetric: SwiftNetwork.RequestedNetworkMetrics,
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) -> SwiftNetwork.NetworkMetrics? {
        nil
    }

    @usableFromInline
    func getMetadata<P>(
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) -> ProtocolMetadata<P>? where P: NetworkProtocol {
        nil
    }

    @inlinable
    func disconnect(
        error: SwiftNetwork.NetworkError?,
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) {
        log("received disconnect")
        self.upperProtocol.deliverDisconnectedEvent(error: error, from: self.identifier, in: &eventContext)
    }

    @inlinable
    func handleApplicationEvent(
        event: SwiftNetwork.ApplicationEvent,
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) {
        log("application event: \(event)")
    }

    @inlinable
    func connect(for instance: InstanceIdentifier, in eventContext: inout NetworkContext.EventContext) {
        log("received connect")
        self.upperProtocol.deliverConnectedEvent(from: self.identifier, in: &eventContext)
    }

    @usableFromInline
    func invokeAttachUpperProtocol(
        _ upperProtocol: BaseInboundDatagramLinkage,
        remote: SwiftNetwork.Endpoint?,
        local: SwiftNetwork.Endpoint?,
        parameters: SwiftNetwork.Parameters?,
        path: SwiftNetwork.PathProperties?
    ) throws(SwiftNetwork.NetworkError) {
        log("received attach upper protocol")
        self.upperProtocol = upperProtocol
    }

    @inlinable
    func detach(
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) throws(SwiftNetwork.NetworkError) {
        log("received detach")
        // Do not reset the upper linkage here so the last packets can get out the door, e.g.,
        // APPLICATION_CLOSE or CONNECTION_CLOSE frames.
        self.isDetachedBySwiftNetwork = true
        switch self.state {
        case .attached(let connectionView):
            // The connection decides whether the path is still needed.
            connectionView.upperProtocolDetached(from: self)
        case .idle, .detached:
            break
        }
    }

    @usableFromInline
    func teardown(in eventContext: inout NetworkContext.EventContext) {
        // Nothing to release beyond what `detach` deliberately keeps.
        // Just unregister the event manager as it traps when it's released.
        self.unregisterEventManager(in: &eventContext)
    }

    // Gets the inbound packets queued by `enqueueInboundPacket(_:)`.
    @inlinable
    func receiveDatagrams(
        maximumDatagramCount: Int,
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) throws(SwiftNetwork.NetworkError) -> SwiftNetwork.FrameArray? {
        self.drainInboundFrames(maximumDatagramCount: maximumDatagramCount)
    }

    // Allocates storage for a default frame array to be filled with data
    @inlinable
    func getDatagramsToSend(
        maximumDatagramCount: Int,
        minimumDatagramSize: Int,
        for instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) throws(SwiftNetwork.NetworkError) -> SwiftNetwork.FrameArray? {
        var array = FrameArray(capacity: maximumDatagramCount)

        for _ in 0..<maximumDatagramCount {
            let frame = self.framePool.takeOrCreateFrame(minimumSize: minimumDatagramSize)
            array.add(frame: frame)
        }

        return array
    }

    // Queues the datagram frames for sending and tells the connection about them.
    @inlinable
    func sendDatagrams(
        _ datagrams: consuming SwiftNetwork.FrameArray,
        from instance: InstanceIdentifier,
        in eventContext: inout NetworkContext.EventContext
    ) throws(SwiftNetwork.NetworkError) {
        log("received finalize output frames")
        switch self.state {
        case .attached(let connectionView):
            let count = datagrams.count
            self.appendOutboundFrames(datagrams)
            connectionView.outboundDatagramsQueued(on: self, count: count)
        case .idle, .detached:
            self.logger.error("path is not attached: dropping frame array with \(datagrams.count) frames")
            datagrams.finalizeAllFramesAsFailed()
        }
    }
}
