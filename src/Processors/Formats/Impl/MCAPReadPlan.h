#pragma once

#include <Processors/Formats/Impl/MCAPSummary.h>

#include <functional>
#include <optional>

namespace DB
{

/// A part of a file that is read and parsed on its own. It is made of whole records.
struct MCAPPart
{
    enum class Kind : UInt8
    {
        /// Records outside of chunks. The chunks that the index of chunks does not have are an error.
        Records,
        /// Chunks, and also the message indexes that are between them.
        Chunks,
        /// Each range has the message indexes of one chunk, which are read instead of the chunk.
        MessageIndexes,
    };

    struct Range
    {
        UInt64 offset = 0;
        UInt64 size = 0;
    };

    Kind kind = Kind::Records;
    /// One read of the file for each.
    VectorWithMemoryTracking<Range> ranges;
    /// The bytes of all the ranges.
    UInt64 size = 0;
    /// The bytes of the records of the chunks.
    UInt64 uncompressed_size = 0;
};

struct MCAPReadPlan
{
    /// In the order of the file.
    VectorWithMemoryTracking<MCAPPart> parts;
    size_t num_pruned_chunks = 0;
};

using MCAPChunkPredicate = std::function<bool(const MCAPChunkIndex &)>;

/// Whether the summary section has the index of every chunk, and the channel with its schema of every message.
bool hasAllMCAPChunksAndChannels(const MCAPSummary & summary);

/// Splits the messages of a file into parts by its index of chunks, which has to be complete. The chunks for which `is_chunk_needed`
/// returns false are left out. Returns nothing if the file has to be read from its start to its end.
std::optional<MCAPReadPlan>
planMCAPRead(const MCAPSummary & summary, const MCAPChunkPredicate & is_chunk_needed, bool can_use_message_index, bool is_remote);

}
