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

public import DequeModule
public import NIOCore
public import NIOQUICHelpers
public import Synchronization

import struct NIOConcurrencyHelpers.NIOLockedValueBox

/// A channel for a QUIC connection.
@available(anyAppleOS 27, *)
@usableFromInline
final class QUICConnectionChannel<Consumer: QUICStreamConsumer & ~Copyable>: @unchecked Sendable {
    // @unchecked because of the IUO ChannelPipeline, which is never mutated after `init`.
    // The `ChannelPipeline` breaks the retain cycle between it and this channel.
    //
    // IMPORTANT:
    //
    // Because this `Channel` must use `@unchecked Sendable` (see note above), by convention,
    // all state and functions that MUST be accessed from the channel's event-loop have a
    // leading underscore.
    //
    // Note also that some immutable state also has methods prefixed with an underscore: this
    // is to avoid ambiguity with properties of the same name required by the `Channel`
    // protocol.

    /// The pipeline associated with this channel.
    ///
    /// See the note above about the `!`.
    @usableFromInline
    internal var _pipeline: ChannelPipeline!

    /// Completed when the channel is closed. Provides `closeFuture` for the `Channel` API.
    @usableFromInline
    internal let closePromise: EventLoopPromise<Void>

    /// The address of the local peer.
    @usableFromInline
    internal let _localAddress: SocketAddress

    /// The address of the remote peer, which follows the connection's active path.
    @usableFromInline
    internal let _remoteAddress: SendableAddress

    /// Whether the `Channel` is currently writable.
    @usableFromInline
    internal let _isWritable: Atomic<Bool>

    /// Whether the `Channel` is currently active.
    @usableFromInline
    internal let _isActive: Atomic<Bool>

    /// Whether this connection is for a server.
    @usableFromInline
    internal let isServer: Bool

    // MARK: - Event-loop local state

    // **IMPORTANT:** see note at the top of this class about these fields.

    /// The underlying SwiftNetwork-backed QUIC connection.
    @usableFromInline
    internal let _connection: Connection

    /// A registrar for connection IDs.
    @usableFromInline
    internal let _registrar: ConnectionIDRegistrar

    /// A view into the QUIC handler in the UDP channel, for outbound operations.
    @usableFromInline
    internal let _transport: Transport

    /// The lifecycle state machine for the channel.
    @usableFromInline
    internal var _lifecycle: QUICConnectionChannelLifecycle

    /// Initializer for inbound streams.
    @usableFromInline
    internal var _streamInitializer: QUICInboundStreamInitializer?

    /// The consumer servicing this connection's streams, or nil is stream channels are used.
    @usableFromInline
    internal var _consumer: Consumer?

    /// The connection's stream table, or nil if stream channels are used.
    @usableFromInline
    internal var _table: QUICStreamTable<Consumer>?

    /// Promise to complete when the channel becomes active (or closed if never active).
    @usableFromInline
    internal var _readyPromise: EventLoopPromise<Void>?

    /// Promise to complete when the connection is established (or closed if never connected).
    @usableFromInline
    internal var _handshakePromise: EventLoopPromise<Void>?

    /// Whether auto-read is enabled on this channel.
    @usableFromInline
    internal var _autoRead: Bool

    /// Whether the channel is allowed to drain the output from the connection.
    @usableFromInline
    internal var _isAllowedToDrain: Bool

    /// Whether the channel is currently in a read loop.
    @usableFromInline
    internal var _inReadLoop: Bool

    /// A queue of streams pushed to the channel by the underlying connection. These are dequeued
    /// at the end of the parent channel's read loop (in `_parentChannelReadComplete`).
    @usableFromInline
    internal var _pendingStreams: Deque<(QUICStreamID, QUICChannelStreamHandler)>

    /// This flag tracks if QUIC datagrams were forwarded inbound on the connection channel during
    /// this tick. Part of the responsibility of the `QUICConnectionChannel` is accepting datagrams
    /// from SwiftNetwork and sending them on the connection channel. At the end of a tick, it should
    /// only fire `channelReadComplete` after sending datagrams.
    @usableFromInline
    internal var _readDatagramsInThisTick: Bool

    /// The negotiation state of the QUIC datagram extension (RFC 9221) for the connection.
    @usableFromInline
    enum DatagramNegotiation {
        /// The peer's `max_datagram_frame_size` transport parameter is not yet known.
        /// Early writes are buffered until the peer's advertisement is received.
        case waitingForPeerAdvertisement(earlyWrites: TinyArray<(ByteBuffer, EventLoopPromise<Void>?)>)
        /// The peer advertised a `max_datagram_frame_size` of 0: it does not support datagrams.
        case peerDoesNotAcceptDatagrams
        /// The peer accepts datagrams up to `maximumSize` bytes.
        case peerAcceptsDatagrams(maximumSize: Int)
    }

    /// The negotiation state of the QUIC datagram extension (RFC 9221).
    @usableFromInline
    internal var _datagramNegotiation: DatagramNegotiation

    // MARK: - Channel API

    /// The parent `Channel` (i.e. the UDP channel).
    @usableFromInline
    let parent: (any Channel)?

    /// The `EventLoop` the channel is bound to (identical to `parent.eventLoop`).
    @usableFromInline
    let eventLoop: any EventLoop

    /// A `ByteBuffer` allocator.
    @usableFromInline
    let allocator: ByteBufferAllocator

    @inlinable
    init(
        udpChannel: any Channel,
        connection: Connection,
        registrar: ConnectionIDRegistrar,
        transport: Transport,
        isServer: Bool,
        table: QUICStreamTable<Consumer>?
    ) {
        self.parent = udpChannel

        self.eventLoop = udpChannel.eventLoop
        self.allocator = udpChannel.allocator
        self.closePromise = udpChannel.eventLoop.makePromise()

        self._localAddress = connection.localAddress
        self._remoteAddress = connection.remoteAddress
        self._isWritable = Atomic(true)
        self._isActive = Atomic(false)
        self.isServer = isServer

        self._connection = connection
        self._registrar = registrar
        self._transport = transport
        self._table = table
        self._lifecycle = QUICConnectionChannelLifecycle()
        self._autoRead = true
        self._streamInitializer = nil
        self._readyPromise = nil
        self._isAllowedToDrain = true
        self._inReadLoop = false
        self._pendingStreams = []
        self._datagramNegotiation = .waitingForPeerAdvertisement(earlyWrites: TinyArray())
        self._readDatagramsInThisTick = false

        self._pipeline = ChannelPipeline(channel: self)

        switch connection {
        case .live(let connection):
            connection.setDriver(self)
        case .test:
            ()
        }
    }
}

@available(anyAppleOS 27, *)
@usableFromInline
enum QUICInboundStreamInitializer {
    /// Hand new streams to a multiplexer continuation. Used by the typed-output
    /// `QUICConnection<Output>` path.
    case multiplexer(any StreamMultiplexerContinuation)
    /// Initialize new streams via the supplied closure.
    case closure(@Sendable (any Channel) -> EventLoopFuture<Void>)
}

// MARK: Channel conformance

@available(anyAppleOS 27, *)
extension QUICConnectionChannel: Channel where Consumer: ~Copyable {
    @inlinable
    var closeFuture: EventLoopFuture<Void> {
        self.closePromise.futureResult
    }

    @inlinable
    var pipeline: ChannelPipeline {
        self._pipeline
    }

    @inlinable
    var localAddress: SocketAddress? {
        self._localAddress
    }

    @inlinable
    var remoteAddress: SocketAddress? {
        self._remoteAddress.value
    }

    @inlinable
    var isWritable: Bool {
        self._isWritable.load(ordering: .acquiring)
    }

    @inlinable
    var isActive: Bool {
        self._isActive.load(ordering: .acquiring)
    }

    @inlinable
    var _channelCore: any ChannelCore {
        self
    }

    @usableFromInline
    func setOption<Option: ChannelOption>(
        _ option: Option,
        value: Option.Value
    ) -> EventLoopFuture<Void> {
        if self.eventLoop.inEventLoop {
            return self.eventLoop.makeCompletedFuture {
                try self._syncOptions.setOption(option, value: value)
            }
        } else {
            return self.eventLoop.submit {
                try self._syncOptions.setOption(option, value: value)
            }
        }
    }

    @usableFromInline
    func getOption<Option: ChannelOption>(_ option: Option) -> EventLoopFuture<Option.Value> {
        if self.eventLoop.inEventLoop {
            return self.eventLoop.makeCompletedFuture {
                try self._syncOptions.getOption(option)
            }
        } else {
            return self.eventLoop.submit {
                try self._syncOptions.getOption(option)
            }
        }
    }

    @usableFromInline
    struct SyncOptions: NIOSynchronousChannelOptions {
        fileprivate let channel: QUICConnectionChannel

        @usableFromInline
        internal init(_ channel: QUICConnectionChannel) {
            channel.eventLoop.assertInEventLoop()
            self.channel = channel
        }

        @usableFromInline
        func getOption<Option: ChannelOption>(_ option: Option) throws -> Option.Value {
            switch option {
            case is ChannelOptions.Types.AutoReadOption:
                return self.channel._autoRead as! Option.Value
            default:
                throw ChannelError.operationUnsupported
            }
        }

        @usableFromInline
        func setOption<Option: ChannelOption>(_ option: Option, value: Option.Value) throws {
            switch option {
            case is ChannelOptions.Types.AutoReadOption:
                self.channel._autoRead = value as! Bool
            default:
                throw ChannelError.operationUnsupported
            }
        }
    }

    @inlinable
    var syncOptions: (any NIOSynchronousChannelOptions)? {
        self._syncOptions
    }

    // Typed version of `syncOptions`, used within the channel. The erased version above
    // is a `Channel` protocol requirement.
    @usableFromInline
    internal var _syncOptions: SyncOptions {
        SyncOptions(self)
    }
}

// MARK: ChannelCore conformance

@available(anyAppleOS 27, *)
extension QUICConnectionChannel: ChannelCore where Consumer: ~Copyable {
    @inlinable
    func localAddress0() throws -> SocketAddress {
        self.eventLoop.assertInEventLoop()
        return self._localAddress
    }

    @inlinable
    func remoteAddress0() throws -> SocketAddress {
        self.eventLoop.assertInEventLoop()
        return self._remoteAddress.value
    }

    @inlinable
    func register0(promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()
        promise?.succeed()
    }

    @inlinable
    func bind0(to: SocketAddress, promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()
        promise?.fail(ChannelError.operationUnsupported)
    }

    @inlinable
    func connect0(to: SocketAddress, promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()
        promise?.fail(ChannelError.operationUnsupported)
    }

    @inlinable
    func write0(_ data: NIOAny, promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()
        self._writeDatagram(self.unwrapData(data, as: ByteBuffer.self), promise: promise)
    }

    @inlinable
    func flush0() {
        self.eventLoop.assertInEventLoop()
        self._flushDatagrams()
    }

    @inlinable
    func read0() {
        self.eventLoop.assertInEventLoop()
        self._transport.read()
    }

    @usableFromInline
    func close0(error: any Error, mode: CloseMode, promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()

        self.closeConnection(
            promise: promise,
            isApplicationClose: false,
            errorCode: QUICTransportErrorCode.noError.rawValue,
            reasonPhrase: ""
        )
    }

    @usableFromInline
    func triggerUserOutboundEvent0(_ event: Any, promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()

        switch event {
        case let event as QUICCloseConnectionEvent:
            self.closeConnection(
                promise: promise,
                isApplicationClose: true,
                errorCode: Int64(event.code.rawValue),
                reasonPhrase: event.reasonPhrase ?? ""
            )

        case let event as QUICRequestAssociateSCIDEvent:
            self._connection.withLiveOnly(promise: promise) { connection in
                try connection.requestAssociationOfConnectionID(event.scid)
            }

        case let event as QUICRequestRetireDCIDEvent:
            self._connection.withLiveOnly(promise: promise) { connection in
                try connection.requestRetirementOfConnectionID(event.dcid)
            }

        #if DEBUG
        case let event as _QUICForTestingPoisonRetiredSCIDEvent:
            self._connection.withLiveOnly(promise: promise) { connection in
                connection._forTesting_addRetiredSCID(event.scid)
            }

        case let event as _QUICForTestingGetActiveSCIDsEvent:
            self._connection.withLiveOnly(promise: promise) { connection in
                let scids = connection._forTesting_getActiveSCIDs()
                event.result.withLockedValue { $0 = scids }
            }

        case let event as _QUICForTestingRemoveActiveSCIDEvent:
            self._connection.withLiveOnly(promise: promise) { connection in
                connection._forTesting_removeFromActiveSCIDs(event.scid)
            }
        #endif

        default:
            promise?.fail(ChannelError.operationUnsupported)
        }
    }

    @inlinable
    func channelRead0(_ data: NIOAny) {
        // Unhandled read, drop it.
    }

    @inlinable
    func errorCaught0(error: any Error) {
        // Unhandled error, drop it.
    }
}

// MARK: - Connection view

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    /// A view of the channel used by the underlying connection.
    ///
    /// The channel acts as the connections delegate and is notified of various lifecycle events
    /// such as becoming connected and disconeccted, in addition to new streams being openened
    /// and needing the channel to callback to drain new output.
    @usableFromInline
    struct ConnectionView {
        @usableFromInline
        internal let _channel: QUICConnectionChannel

        @inlinable
        var channel: any Channel {
            self._channel
        }

        @inlinable
        init(_ channel: QUICConnectionChannel) {
            channel.eventLoop.assertInEventLoop()
            self._channel = channel
        }
    }

    @inlinable
    var connectionView: ConnectionView {
        ConnectionView(self)
    }
}

@available(anyAppleOS 27, *)
@available(*, unavailable)
extension QUICConnectionChannel.ConnectionView: Sendable where Consumer: ~Copyable {}

@available(anyAppleOS 27, *)
extension QUICConnectionChannel.ConnectionView where Consumer: ~Copyable {
    /// The connection associated a new ID with itself, update the routing table so that the new
    /// ID is routed to this connection.
    ///
    /// Called with the event context held, so it must only update the routing table. The
    /// connection then reports a successful association with ``connectionIDAssociated(_:)``.
    @inlinable
    func associate(_ newID: QUICConnectionID) -> Bool {
        self._channel._registrar.associate(newID)
    }

    /// The connection retired the given ID, update the routing table to drop the retired ID.
    ///
    /// Called with the event context held, so it must only update the routing table. The
    /// connection then reports a successful retirement with ``connectionIDRetired(_:)``.
    @inlinable
    func retire(_ id: QUICConnectionID) -> Bool {
        self._channel._registrar.retire(id)
    }

    /// The connection associated `newID` with itself.
    func connectionIDAssociated(_ newID: QUICConnectionID) {
        self._channel.pipeline.fireUserInboundEventTriggered(QUICSCIDAssociatedEvent(scid: newID))
    }

    /// The connection retired `id`.
    func connectionIDRetired(_ id: QUICConnectionID) {
        self._channel.pipeline.fireUserInboundEventTriggered(QUICSCIDRetiredEvent(scid: id))
    }

    /// Generate a new connection ID for the connection.
    @inlinable
    func generateID() -> QUICConnectionID {
        self._channel._registrar.generateID()
    }

    /// Notifies the connection that it should call back into the connection and drain its output
    /// buffer. This is used for tests.
    @inlinable
    func drainOutboundAndReconcileLifecycle() {
        self._channel.drainAndReconcileLifecycle()
    }

    /// Notifies the connection that it should call back into the connection and drain its output
    /// buffer. Runs on the next event loop tick to avoid reentrancy. This is used for out-of-band
    /// writes.
    @inlinable
    func drainOutbound() {
        self._channel.eventLoop.assumeIsolated().execute {
            self._channel.drainAndReconcileLifecycle()
        }
    }

    /// Drains the stream table from outside of a read-loop (waiting until the next read might not
    /// happen for some time.)
    @inlinable
    func drainStreams() {
        // Runs on the next loop tick to avoid re-entering SwiftNetwork.
        self._channel.eventLoop.assumeIsolated().execute {
            self._channel.drainStreamTable()
        }
    }

    /// Notifies the connection that the handshake completed.
    ///
    /// - Parameter peerMaxDatagramFrameSize: The peer's advertised `max_datagram_frame_size`
    ///   or `0` if the peer does not accept datagrams.
    @inlinable
    func handshakeCompleted(peerMaxDatagramFrameSize: Int) {
        self._channel._connectionActivated(peerMaxDatagramFrameSize: peerMaxDatagramFrameSize)
    }

    /// A datagram was received from the peer; fire it as a `channelRead`.
    @inlinable
    func datagramRead(_ datagram: ByteBuffer) {
        self._channel._readDatagramsInThisTick = true
        self._channel.pipeline.syncOperations.fireChannelRead(NIOAny(datagram))
    }

    /// The connection's datagram flow failed; fire the error into the pipeline.
    @inlinable
    func datagramError(_ error: any Error) {
        self._channel.pipeline.syncOperations.fireErrorCaught(error)
    }

    /// The connection closed spontaneously.
    ///
    /// Locally-requested closes do not arrive here, they go via
    /// ``QUICConnectionProtocol/close(isApplicationClose:errorCode:reason:)`` instead.
    ///
    /// - Parameter error: The close error, or `nil` for a clean close.
    @inlinable
    func connectionClosed(error: (any Error)?) {
        self._channel._connectionClosed(error: error)
    }

    /// Notify the channel that a peer-initiated inbound stream was created.
    ///
    /// - Parameters:
    ///   - id: The stream's ID.
    ///   - channel: The stream's handler.
    func newInboundStream(id: QUICStreamID, channel: QUICChannelStreamHandler) {
        self._channel._newInboundStream(streamID: id, channel: channel)
    }
}

// MARK: - Transport view

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    /// A view of the channel used by the transport (i.e. UDP channel).
    @usableFromInline
    struct TransportView {
        @usableFromInline
        internal let channel: QUICConnectionChannel

        @inlinable
        init(_ channel: QUICConnectionChannel) {
            channel.eventLoop.assertInEventLoop()
            self.channel = channel
        }
    }

    @inlinable
    var transportView: TransportView {
        TransportView(self)
    }
}

@available(anyAppleOS 27, *)
@available(*, unavailable)
extension QUICConnectionChannel.TransportView: Sendable where Consumer: ~Copyable {}

@available(anyAppleOS 27, *)
extension QUICConnectionChannel.TransportView: QUICConnectionRegistryView
where Consumer: ~Copyable {}

@available(anyAppleOS 27, *)
extension QUICConnectionChannel.TransportView where Consumer: ~Copyable {
    /// Configure the pipeline, then complete `promise`.
    ///
    /// For a **server** connection the `readyPromise` is completed when the channel
    /// is initialized, for a **client** connection the `readyPromise` is completed when
    /// the channel is initialized and the handshake has completed.
    ///
    /// The `handshakePromise` is only completed when the handshake has completed.
    /// on both sides.
    @inlinable
    func initialize(
        readyPromise: EventLoopPromise<Void>?,
        handshakePromise: EventLoopPromise<Void>?,
        initializer: (QUICConnectionChannel) -> EventLoopFuture<Void>
    ) {
        guard self.channel._lifecycle.initialize() else {
            readyPromise?.fail(ChannelError.operationUnsupported)
            handshakePromise?.fail(ChannelError.operationUnsupported)
            return
        }

        // Store the handshake promise before the initializer runs, so closing the channel fails it
        // even if the initializer never completes.
        self.channel._handshakePromise = handshakePromise

        // Inherit autoRead from the parent UDP channel; default if unreadable.
        let autoRead = (try? self.channel.parent?.syncOptions?.getOption(.autoRead)) ?? true
        self.channel._autoRead = autoRead

        initializer(self.channel)
            .hop(to: self.channel.eventLoop)
            .assumeIsolated()
            .whenComplete { result in
                self._initializerCompleted(result: result, readyPromise: readyPromise)
            }
    }

    @inlinable
    internal func _initializerCompleted(
        result: Result<Void, any Error>,
        readyPromise: EventLoopPromise<Void>?
    ) {
        switch result {
        case .success:
            switch self.channel._lifecycle.initialized() {
            case .awaitingActivation:
                if self.channel.isServer {
                    self.channel.drainAndReconcileLifecycle()
                    readyPromise?.succeed()
                } else {
                    self.channel._readyPromise = readyPromise
                    self.channel.drainAndReconcileLifecycle()
                }

            case .closedDuringInit:
                // Closed completed before init; fail the promise now.
                self.channel.drainAndReconcileLifecycle()
                readyPromise?.fail(ChannelError.alreadyClosed)
                self.channel._handshakePromise.take()?.fail(ChannelError.alreadyClosed)
            }

        case .failure(let error):
            self.channel.failInitialization(error: error)
            readyPromise?.fail(error)
            self.channel._handshakePromise.take()?.fail(error)
        }
    }

    /// Returns whether the read caused the channel to enter a read loop.
    @discardableResult
    @inlinable
    func parentChannelRead(_ envelope: AddressedEnvelope<ByteBuffer>) -> Bool {
        self.channel._parentChannelRead(envelope)
    }

    @inlinable
    func parentChannelReadComplete() {
        self.channel._parentChannelReadComplete()
    }

    @usableFromInline
    func parentChannelInactive() {
        self.channel._parentChannelBecameInactive()
    }

    @inlinable
    func parentChannelWritabilityChanged(to isWritable: Bool) {
        self.channel._parentChannelWritabilityChanged(to: isWritable)
    }

    @usableFromInline
    func parentChannelUserInboundEventTriggered(_ event: Any) {
        self.channel._parentChannelUserInboundEvent(event)
    }

    @usableFromInline
    func shutdown(promise: EventLoopPromise<Void>?) {
        self.channel._parentInvokedShutdown(promise: promise)
    }

    /// Tear the channel down immediately.
    ///
    /// Skips waiting for the QUIC close handshake or for per-stream close futures; used when
    /// a graceful shutdown overran its deadline.
    @usableFromInline
    func forceClose() {
        self.channel._forceClose()
    }
}

// MARK: - Close & inactive

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    @inlinable
    internal func _connectionActivated(peerMaxDatagramFrameSize: Int) {
        self.eventLoop.assertInEventLoop()
        self._lifecycle.connectionActivated()
        self._setPeerMaxDatagramFrameSize(peerMaxDatagramFrameSize)
    }

    @inlinable
    internal func _connectionClosed(error: (any Error)?) {
        self.eventLoop.assertInEventLoop()
        self._lifecycle.connectionClosed(error: error)
        self.drainAndReconcileLifecycle()
    }

    /// Ask the lifecycle whether to initiate a new close, cascade onto an existing close, or
    /// succeed immediately, then perform the corresponding side effects.
    func closeConnection(
        promise: EventLoopPromise<Void>?,
        isApplicationClose: Bool,
        errorCode: Int64,
        reasonPhrase: String
    ) {
        self.eventLoop.assertInEventLoop()

        let continueClosing: Bool
        switch self._lifecycle.beginClosing(error: nil) {
        case .beganClosing:
            continueClosing = true
        case .alreadyClosing:
            self.closePromise.futureResult.cascade(to: promise)
            continueClosing = false
        case .alreadyClosed:
            // The close promise has already been completed; cascading it completes 'promise'
            // immediately rather than leaving the caller waiting forever.
            self.closePromise.futureResult.cascade(to: promise)
            continueClosing = false
        }

        guard continueClosing else { return }

        if let promise {
            self.closePromise.futureResult.cascade(to: promise)
        }

        // Notify streams of imminent close so handlers can flush final frames during the
        // QUIC close handshake. Only on graceful closes — abrupt error closes don't allow
        // time to wind down.
        if errorCode == QUICTransportErrorCode.noError.rawValue {
            self._connection.quiesceStreams()
        }

        // Close may re-enter the channel and result in a drain; stop the re-entrancy and
        // explicitly drain after this.
        self.withoutEnteringDrainOutput {
            _ = self._connection.close(
                isApplicationClose: isApplicationClose,
                errorCode: errorCode,
                reason: reasonPhrase
            )
        }

        self.drainAndReconcileLifecycle()
    }

    /// Flush finalized output to the UDP side, then apply any pending lifecycle transition.
    ///
    /// Bails if drains are suppressed (`!_isAllowedToDrain`): a re-entrant `drainOutbound()`
    /// fired from inside `withoutEnteringDrainOutput { … }` must not run
    /// `reconcileLifecycle()` here — that would fire `channelActive`/`channelInactive`
    /// mid-batch. The enclosing operation re-drives once its suppressed block returns.
    ///
    /// This is the only way to pair a drain with a lifecycle reconcile: calling `drainOutput()`
    /// and `reconcileLifecycle()` separately takes the drain's suppression but not the
    /// reconcile's, which fires lifecycle events mid-batch when re-entered.
    ///
    /// Note this does not *set* `_isAllowedToDrain`: its own work (pop finalized packets, read
    /// the state machine) never re-enters SwiftNetwork, so there is nothing new to suppress.
    @inlinable
    internal func drainAndReconcileLifecycle() {
        self.eventLoop.assertInEventLoop()

        guard self._isAllowedToDrain else { return }

        self.drainOutput()
        self.reconcileLifecycle()
    }

    /// Tear the channel down after the user's initializer threw. Emits CONNECTION\_CLOSE to the
    /// peer, then drives normal pipeline teardown (errorCaught + channelInactive) carrying the
    /// initializer error.
    @inlinable
    internal func failInitialization(error: any Error) {
        self.eventLoop.assertInEventLoop()
        self._lifecycle.beginClosing(error: error)

        // Close may re-enter the channel and result in a drain; stop the re-entrancy and
        // explicitly drain after this.
        self.withoutEnteringDrainOutput {
            _ = self._connection.close(
                isApplicationClose: false,
                errorCode: QUICTransportErrorCode.internalError.rawValue,
                reason: ""
            )
        }

        self.drainAndReconcileLifecycle()
    }

    /// Run `body` with the drain guard held, dropping any re-entrant `drainOutbound()`
    /// SwiftNetwork fires while `body` runs (e.g. from `receivePacketsComplete()` finalizing
    /// frames, or `close()` stopping the flow handler).
    ///
    /// The explicit drain after flushes whatever `body` finalized. Without this
    /// the re-entrant wake would run a nested `drainAndReconcileLifecycle()`
    /// mid-batch, firing `channelActive`/`Inactive` before the batch completes.
    @inlinable
    internal func withoutEnteringDrainOutput<Result>(_ body: () -> Result) -> Result {
        let wasAllowedToDrain = self._isAllowedToDrain
        self._isAllowedToDrain = false
        defer { self._isAllowedToDrain = wasAllowedToDrain }
        return body()
    }

    @inlinable
    internal func drainOutput() {
        self.eventLoop.assertInEventLoop()

        guard self._isAllowedToDrain else { return }

        // Avoid re-entering this function.
        self.withoutEnteringDrainOutput {
            // Unwrap the transport once so the connection writes every packet to the concrete view.
            switch self._transport {
            case .live(let transport):
                self._connection.drainPacketsToSend(to: transport)
            case .test(let transport):
                self._connection.drainPacketsToSend(to: transport)
            }

            // The view discards unnecessary flushes; no need to track them per-write in the loop.
            self._transport.flush()
        }
    }

    /// Apply any lifecycle transition pushed by the connection since the last
    /// drain. Runs at the post-drain boundary so `channelActive` fires only after
    /// the handshake's final bytes have flushed. The lifecycle owns the decision;
    /// this only performs the side effects it hands back.
    @inlinable
    internal func reconcileLifecycle() {
        self.eventLoop.assertInEventLoop()

        while let action = self._lifecycle.reconcile() {
            switch action {
            case .fireActive:
                self._isActive.store(true, ordering: .releasing)
                self.pipeline.fireChannelActive()
                self._readyPromise.take()?.succeed()
                self._handshakePromise.take()?.succeed()

                if self._autoRead {
                    self._transport.read()
                }

            case .fireInactive(let error):
                self.fireChannelInactiveNow(error: error)
            }
        }
    }

    @usableFromInline
    internal func fireChannelInactiveNow(error: (any Error)? = nil) {
        self.eventLoop.assertInEventLoop()

        // Stop accepting more inbound streams.
        switch self._streamInitializer.take() {
        case .multiplexer(let continuation):
            continuation.finish()
        case .closure, .none:
            ()
        }

        // Surface the close error to before tearing the streams down: a handler may rely on
        // connection level errors to fail streams.
        if let error {
            self.pipeline.fireErrorCaught(error)
        }

        if let table = self._table {
            table.closeAll(error: error, disconnect: nil, into: &self._consumer!)
            // Drop the opener so new streams can't be created.
            table.opener = nil
            self.completeChannelInactive(error: error)
            return
        }

        // Wait for all streams to close before firing inactive.
        let streamCloseFutures = self._connection.closeAllStreams()

        if streamCloseFutures.isEmpty {
            self.completeChannelInactive(error: error)
        } else {
            EventLoopFuture
                .andAllComplete(streamCloseFutures, on: self.eventLoop)
                .assumeIsolated()
                .whenComplete { _ in
                    self.completeChannelInactive(error: error)
                }
        }
    }

    private func completeChannelInactive(error: (any Error)?) {
        self.eventLoop.assertInEventLoop()
        self._lifecycle.closed()
        self._isActive.store(false, ordering: .releasing)

        // Datagram writes buffered while waiting for the peer's advertisement will never be sent.
        self._failBufferedDatagramWrites()

        self.pipeline.fireChannelInactive()

        if let readyPromise = self._readyPromise.take() {
            readyPromise.fail(error ?? ChannelError.alreadyClosed)
        }

        if let connectedPromise = self._handshakePromise.take() {
            connectedPromise.fail(error ?? ChannelError.alreadyClosed)
        }

        // Tear down on the next loop tick.
        self.eventLoop.assumeIsolated().execute {
            self.removeHandlers(pipeline: self.pipeline)
            self._connection.dropChannelReferences()
            self.closePromise.succeed()
        }
    }
}

// MARK: - Parent channel events

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    @inlinable
    func setConsumer(_ consumer: consuming Consumer) {
        self.eventLoop.assertInEventLoop()
        assert(self._table != nil)
        self._consumer = consume consumer
    }

    @inlinable
    func withStreams<Result: ~Copyable, Failure: Error>(
        _ body: (inout QUICStreams<Consumer>) throws(Failure) -> Result
    ) throws(Failure) -> Result? {
        self.eventLoop.assertInEventLoop()
        guard let table = self._table else { return nil }

        var streams = QUICStreams(table: table)
        return try body(&streams)
    }
}

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    @inlinable
    internal func drainStreamTable() {
        self.eventLoop.assertInEventLoop()

        if let table = self._table {
            table.drain(into: &self._consumer!)
        }
    }

    fileprivate func _parentChannelBecameInactive() {
        self.eventLoop.assertInEventLoop()

        let shouldClose: Bool
        switch self._lifecycle.beginClosing(error: nil) {
        case .beganClosing:
            shouldClose = true
        case .alreadyClosing, .alreadyClosed:
            shouldClose = false
        }

        guard shouldClose else { return }

        // No drain before the close: the parent channel is already inactive so nothing can
        // be written. The close is only here to drive the connection's state machine so streams
        // tear down.
        self.withoutEnteringDrainOutput {
            _ = self._connection.close(
                isApplicationClose: false,
                errorCode: QUICTransportErrorCode.noError.rawValue,
                reason: ""
            )
        }

        self.drainAndReconcileLifecycle()
    }

    /// Force the channel closed without waiting for QUIC peer ack or per-stream close futures.
    /// Used by the registry when graceful shutdown overran its deadline.
    fileprivate func _forceClose() {
        self.eventLoop.assertInEventLoop()

        switch self._lifecycle.forceClosing() {
        case .alreadyClosed:
            return
        case .alreadyCommitted:
            // Another path already committed to firing channelInactive and may be mid-flight
            // (e.g. waiting on closeAllStreams() futures). Only hurry the streams along; let
            // that path's own completeChannelInactive finish the job.
            _ = self._connection.closeAllStreams()
        case .forceThroughNow:
            // Stop the stream handlers aggressively (sets each to disconnected and detaches from
            // the lower protocol). Their own closeFutures may resolve on a later tick, but we
            // don't wait — that's the whole point of force-close.
            _ = self._connection.closeAllStreams()
            // If there is a stream table, close its streams as well.
            if let table = self._table {
                table.closeAll(error: nil, disconnect: nil, into: &self._consumer!)
                // Drop the opener so new streams can't be created.
                table.opener = nil
            }
            self.completeChannelInactive(error: nil)
        }
    }

    fileprivate func _parentChannelUserInboundEvent(_ event: Any) {
        self.eventLoop.assertInEventLoop()
        self.pipeline.syncOperations.fireUserInboundEventTriggered(event)
    }

    @inlinable
    internal func _parentChannelRead(_ envelope: AddressedEnvelope<ByteBuffer>) -> Bool {
        self.eventLoop.assertInEventLoop()
        // Feed packets in, '_parentChannelReadComplete' signals to the connection that
        // it should then consume those packets.
        self._connection.receivePacket(envelope)

        let didEnterReadLoop = !self._inReadLoop
        self._inReadLoop = true
        return didEnterReadLoop
    }

    @inlinable
    internal func _parentChannelReadComplete() {
        self.eventLoop.assertInEventLoop()
        self._inReadLoop = false

        // Avoid entering 'drainOutput'; wait for all events to be delivered and then
        // deal with them in 'drainAndReconcileLifecycle' below.
        self.withoutEnteringDrainOutput {
            self._connection.receivePacketsComplete()
        }

        self.drainAndReconcileLifecycle()
        self.drainStreamTable()
        self.processPendingInboundStreams()

        // Only fire channelReadComplete after reading a datagram.
        if self._readDatagramsInThisTick {
            self._readDatagramsInThisTick = false
            self.pipeline.syncOperations.fireChannelReadComplete()
        }

        // Done producing data: exit read loop (which also flushes outbound data.)
        self._connection.withLiveOnly { $0.exitReadLoop() }
        // Stream initializers may produce output; reconcile any pending events again.
        self.drainAndReconcileLifecycle()
    }

    @inlinable
    internal func _parentChannelWritabilityChanged(to isWritable: Bool) {
        let (exchanged, _) = self._isWritable.compareExchange(
            expected: !isWritable,
            desired: isWritable,
            ordering: .acquiringAndReleasing
        )

        // Only fire a notification when the value changed.
        if exchanged {
            self.pipeline.fireChannelWritabilityChanged()
        }
    }

    fileprivate func _parentInvokedShutdown(promise: EventLoopPromise<Void>?) {
        self.closeConnection(
            promise: promise,
            isApplicationClose: false,
            errorCode: QUICTransportErrorCode.noError.rawValue,
            reasonPhrase: ""
        )
    }
}

// MARK: - Outbound streams

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    fileprivate func _createOutboundStream(
        type: QUICStreamType,
        promise: EventLoopPromise<any Channel>,
        initializer: @escaping (any Channel, QUICStreamID) -> EventLoopFuture<Void>
    ) {
        self.eventLoop.assertInEventLoop()

        switch self._connection {
        case .live(let connection):
            do {
                try connection.addNewOutboundStreamInputHandler(
                    streamType: type,
                    connectionChannel: self
                ) { result in
                    switch result {
                    case .success(let (streamID, stream)):
                        stream.initializeOutbound(
                            streamID: streamID,
                            initializer: initializer,
                            promise: promise
                        )
                    case .failure(let error):
                        promise.fail(error)
                    }
                }
            } catch {
                // Invalid stream type.
                promise.fail(error)
            }

        case .test:
            promise.fail(ChannelError.operationUnsupported)
        }

    }

    @inlinable
    func makeStreamCreator(role: Role) -> QUICStreamCreator {
        QUICStreamCreator(
            eventLoop: self.eventLoop,
            role: role,
            createOutboundStream: NIOLoopBound(
                self.createOutboundStreamForCreator,
                eventLoop: self.eventLoop
            )
        )
    }

    @usableFromInline
    internal func createOutboundStreamForCreator(
        _ promise: EventLoopPromise<any Channel>,
        _ streamType: QUICStreamType,
        _ streamChannelInitializer: @escaping (any Channel, QUICStreamID) -> EventLoopFuture<Void>
    ) {
        self.eventLoop.assertInEventLoop()
        self._createOutboundStream(
            type: streamType,
            promise: promise,
            initializer: streamChannelInitializer
        )
    }
}

// MARK: - Streams

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    @usableFromInline
    func setInboundStreamInitializer(_ initializer: QUICInboundStreamInitializer) {
        self.eventLoop.assertInEventLoop()
        self._streamInitializer = initializer
    }

    private func _newInboundStream(streamID: QUICStreamID, channel: QUICChannelStreamHandler) {
        self.eventLoop.assertInEventLoop()
        self._pendingStreams.append((streamID, channel))
    }

    /// Initialize inbound streams pushed during the current read batch, skipping any not yet
    /// connected.
    @inlinable
    internal func processPendingInboundStreams() {
        self.eventLoop.assertInEventLoop()

        while let (streamID, stream) = self._pendingStreams.popFirst() {
            if stream.streamStateMachine.isConnected {
                self.runInboundStreamInitializer(streamID: streamID, stream: stream)
            }
        }
    }

    @inlinable
    internal func runInboundStreamInitializer(
        streamID: QUICStreamID,
        stream: QUICChannelStreamHandler
    ) {
        self.eventLoop.assertInEventLoop()

        self._lifecycle.willInitializeStream()

        let initialized = stream.initializeInbound(
            streamID: streamID,
            initializer: self._streamInitializer
        )

        if let initialized {
            initialized.assumeIsolated().whenComplete { _ in
                self._streamInitializerDidComplete()
            }
        } else {
            self._streamInitializerDidComplete()
        }
    }

    @inlinable
    internal func _streamInitializerDidComplete() {
        self.eventLoop.assertInEventLoop()

        self._lifecycle.streamInitializerFinished()
        self.reconcileLifecycle()
    }
}

// MARK: - Datagrams

@available(anyAppleOS 27, *)
extension QUICConnectionChannel where Consumer: ~Copyable {
    /// Writes a datagram, applying the current negotiation state.
    @inlinable
    func _writeDatagram(_ datagram: ByteBuffer, promise: EventLoopPromise<Void>?) {
        self.eventLoop.assertInEventLoop()

        switch self._datagramNegotiation {
        case .waitingForPeerAdvertisement(var earlyWrites):
            // The handshake has not finished and the peer's advertised size is yet unknown.
            // Temporarily switch state to avoid CoW-ign earlyWrites.
            self._datagramNegotiation = .peerDoesNotAcceptDatagrams
            earlyWrites.append((datagram, promise))
            self._datagramNegotiation = .waitingForPeerAdvertisement(earlyWrites: earlyWrites)

        case .peerDoesNotAcceptDatagrams:
            // Nope. Drop it.
            promise?.fail(QUICError.peerDoesNotAcceptDatagrams)

        case .peerAcceptsDatagrams(let maximumSize):
            self.sendDatagram(datagram, maximumSize: maximumSize, promise: promise)
        }
    }

    /// Flushes datagrams buffered in the connection since the last flush.
    @inlinable
    func _flushDatagrams() {
        self.eventLoop.assertInEventLoop()

        self.withoutEnteringDrainOutput {
            self._connection.flushDatagrams()
        }

        self.drainAndReconcileLifecycle()
    }

    /// Applies the peer's advertised `max_datagram_frame_size` setting.
    ///
    /// - Precondition: Must only be called once per connection; the peer only advertises this once.
    @inlinable
    internal func _setPeerMaxDatagramFrameSize(_ size: Int) {
        self.eventLoop.assertInEventLoop()

        switch self._datagramNegotiation {
        case .waitingForPeerAdvertisement(let earlyWrites):
            if size == 0 {
                self._datagramNegotiation = .peerDoesNotAcceptDatagrams
                for (_, promise) in earlyWrites {
                    promise?.fail(QUICError.peerDoesNotAcceptDatagrams)
                }
            } else {
                self._datagramNegotiation = .peerAcceptsDatagrams(maximumSize: size)
                for (datagram, promise) in earlyWrites {
                    self.sendDatagram(datagram, maximumSize: size, promise: promise)
                }

                if !earlyWrites.isEmpty {
                    self._flushDatagrams()
                }
            }

        case .peerDoesNotAcceptDatagrams, .peerAcceptsDatagrams:
            assertionFailure("peer max datagram size must not be updated more than once")
        }
    }

    /// Fails any writes buffered while waiting for the peer's advertisement. Called as the channel
    /// tears down: nothing will arrive to resolve them otherwise.
    @inlinable
    internal func _failBufferedDatagramWrites() {
        self.eventLoop.assertInEventLoop()

        switch self._datagramNegotiation {
        case .waitingForPeerAdvertisement(let earlyWrites):
            self._datagramNegotiation = .peerDoesNotAcceptDatagrams
            for (_, promise) in earlyWrites {
                promise?.fail(ChannelError.ioOnClosedChannel)
            }
        case .peerDoesNotAcceptDatagrams, .peerAcceptsDatagrams:
            ()  // Nothing is buffered here, writes are handed straight to the connection.
        }
    }

    /// Rejects the datagram if it exceeds the peer's advertised limit, then hands it to the
    /// connection (which may still refuse the write, e.g. because it has no datagram flow).
    ///
    /// The size check is payload-only, see `QUICError.datagramTooLarge`.
    @inlinable
    internal func sendDatagram(
        _ datagram: ByteBuffer,
        maximumSize: Int,
        promise: EventLoopPromise<Void>?
    ) {
        guard datagram.readableBytes <= maximumSize else {
            promise?.fail(QUICError.datagramTooLarge)
            return
        }

        if self._connection.writeDatagram(datagram) {
            promise?.succeed()
        } else {
            promise?.fail(QUICError.datagramWriteFailed)
        }
    }
}
