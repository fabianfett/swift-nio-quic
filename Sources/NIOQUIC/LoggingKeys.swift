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

/// Keys used for logging to ensure consistent naming.
@usableFromInline
enum LoggingKeys {
    @usableFromInline static let channelWritability = "channel.writability"
    @usableFromInline static let channelOutboundBytes = "channel.outboundBytes"
    @usableFromInline static let addressLocal = "quic.localAddress"
    @usableFromInline static let addressRemote = "quic.remoteAddress"
    @usableFromInline static let previousRemoteAddress = "quic.previousRemoteAddress"
    @usableFromInline static let connectionSCID = "quic.connection.scid"
    @usableFromInline static let connectionOriginalSCID = "quic.connection.originalSCID"
    @usableFromInline static let connectionDCID = "quic.connection.dcid"
    @usableFromInline static let packetType = "quic.packet.type"
    @usableFromInline static let packetVersion = "quic.packet.version"
    @usableFromInline static let packetRemoteAddress = "quic.packet.remoteAddress"
    @usableFromInline static let packetBytes = "quic.packet.bytes"
    @usableFromInline static let pathRemoteEndpoint = "quic.path.remoteEndpoint"
    @usableFromInline static let role = "quic.role"
    @usableFromInline static let connectionDropReason = "quic.connectionLimit.dropReason"
    @usableFromInline static let connectionLimitActive = "quic.connectionLimit.active"
    @usableFromInline static let connectionLimitHandshake = "quic.connectionLimit.handshake"
    @usableFromInline static let connectionLimitNewConnectionRate = "quic.connectionLimit.newConnectionRate"
}
