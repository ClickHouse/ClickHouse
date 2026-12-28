#pragma once

#include <string_view>

/// Checks on raw bytes whether a whole Keeper request (or a whole compressed block) is already buffered,
/// so `KeeperTCPHandler` can read the next request of a pipelined connection without waiting for the socket.
///
/// "Ready" means that a read now makes progress: the bytes hold a whole request (or block), or they are invalid,
/// so that the reader raises the error at once. No bytes, or a part of a request (or block), is not ready.
namespace DB::KeeperTCPFraming
{

/// A request is a big-endian `int32` length, then that many bytes. With `expect_tracing_context`, one flag byte follows,
/// and if it is not zero, a `TracingContext` in text form (`TracingContext::serialize`), which ends with its 4th `'\n'`.
/// A negative length is ready, so that `KeeperTCPHandler::receiveRequest` reads it and raises the error.
bool isRequestReady(std::string_view data, bool expect_tracing_context);

/// A compressed block is a 16-byte checksum, then the 9-byte header (method byte, `size_compressed` as little-endian
/// `UInt32` that includes the header, `size_decompressed`), then the rest of the compressed data.
/// A `size_compressed` smaller than the header is ready, so that the decoder raises the error.
///
/// A whole block is not always a whole request: a request larger than one compressed block spans several blocks.
/// `KeeperTCPHandler::receiveRequest` can then wait for the next block, as the first read of a wake-up already can.
/// This only delays the same session.
bool isCompressedBlockReady(std::string_view data);

}
