#pragma once

#include <IO/ByteRange.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

#include <functional>
#include <optional>

namespace DB
{

/// Whole records that are read and parsed on their own.
struct MCAPPart
{
    enum class Kind : UInt8
    {
        /// Records outside of chunks and then chunks.
        Records,
        /// The message indexes instead of the chunks, a range for each chunk.
        MessageIndexes,
    };

    Kind kind = Kind::Records;
    /// One read each.
    VectorWithMemoryTracking<ByteRange> ranges;
    UInt64 size = 0;
    UInt64 uncompressed_size = 0;
    /// As the index says, to check it against the file.
    size_t num_chunks = 0;

    /// Both are in memory at once.
    [[nodiscard]] UInt64 getMemorySize() const { return size + uncompressed_size; }
};

struct MCAPReadPlan
{
    VectorWithMemoryTracking<MCAPPart> parts;
    size_t num_pruned_chunks = 0;
};

using MCAPChunkPredicate = std::function<bool(const MCAPChunkIndex &)>;

bool hasAllMCAPChannels(const MCAPSummary & summary);
bool hasAllMCAPChunksAndChannels(const MCAPSummary & summary);

struct MCAPReadOptions
{
    /// The query needs only what the message indexes have.
    bool can_use_message_index = false;
    /// For the bytes in the file and, separately, after decompression. A larger chunk is a part on its own.
    UInt64 max_part_size = 0;
    bool is_remote = false;
};

/// Splits a file with a complete index into parts. `is_chunk_needed` also gets the bounds of the messages outside of chunks.
/// Returns nothing if the file has to be read from its start.
std::optional<MCAPReadPlan>
planMCAPRead(const MCAPSummary & summary, const MCAPChunkPredicate & is_chunk_needed, const MCAPReadOptions & options);

}
