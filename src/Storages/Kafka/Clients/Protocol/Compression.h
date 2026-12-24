#pragma once

/// Compression codecs for record batches (attributes bits 0-2). Thin wrappers
/// over the contrib libraries: zlib-ng (gzip), lz4 (LZ4 Frame), zstd, and
/// optionally snappy with the xerial stream framing Kafka's Java client uses.

#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/Records.h>
#include <Storages/Kafka/Clients/Types.h>

#include <Common/StringWithMemoryTracking.h>

#include <string_view>

namespace DB::Kafka::Protocol
{

/// True when the codec is available in this build (snappy is optional).
bool compressionSupported(CompressionType type);

/// Compress a record-batch payload. level -1 = the codec's default level.
Bytes compress(CompressionType type, std::string_view data, int level = -1);

/// Malformed batches must not OOM the server: a few compressed bytes can claim gigabytes of output.
inline constexpr size_t default_max_decompressed_size = 1 << 30;

/// The payload can be valid, but it is larger than the caller accepts.
class DecompressedSizeException : public Exception
{
public:
    DecompressedSizeException(CompressionType type, size_t max_size);
};

/// Decompress a record-batch payload. Throws ErrorKind::NotSupported for
/// codecs disabled at build time and ErrorKind::Protocol for corrupt data.
/// The result is many times larger than the payload when the producer wanted it so, and the memory limit
/// applies to it: a batch that does not fit is refused with `MEMORY_LIMIT_EXCEEDED`.
StringWithMemoryTracking decompress(CompressionType type, std::string_view data, size_t max_size = default_max_decompressed_size);

}
