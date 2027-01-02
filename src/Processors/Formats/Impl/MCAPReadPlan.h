#pragma once

#include <IO/ByteRange.h>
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
        /// Records outside of chunks and then chunks. Between the chunks there are also records without messages.
        Records,
        /// Each range has the message indexes of one chunk, which are read instead of the chunk.
        MessageIndexes,
    };

    Kind kind = Kind::Records;
    /// One read of the file for each.
    VectorWithMemoryTracking<ByteRange> ranges;
    /// The bytes of all the ranges.
    UInt64 size = 0;
    /// The bytes of the records of the chunks.
    UInt64 uncompressed_size = 0;
    /// By the index of chunks, which does not match the file if the ranges have another number of them.
    size_t num_chunks = 0;

    /// Both are in memory at once.
    [[nodiscard]] UInt64 getMemorySize() const { return size + uncompressed_size; }
};

struct MCAPReadPlan
{
    /// In the order of the file.
    VectorWithMemoryTracking<MCAPPart> parts;
    size_t num_pruned_chunks = 0;
};

using MCAPChunkPredicate = std::function<bool(const MCAPChunkIndex &)>;

/// Whether the summary section has the channel with its schema of every message.
bool hasAllMCAPChannels(const MCAPSummary & summary);
/// Whether it also has the index of every chunk.
bool hasAllMCAPChunksAndChannels(const MCAPSummary & summary);

struct MCAPReadOptions
{
    /// The query needs only what the message indexes have.
    bool can_use_message_index = false;
    /// The limit for the bytes of a part in the file, and the same again for its records after decompression. A larger chunk is a part on
    /// its own.
    UInt64 max_part_size = 0;
    bool is_remote = false;
};

/// Splits the messages of a file into parts by its index of chunks, which has to be complete. The chunks for which `is_chunk_needed`
/// returns false are left out, and so are the messages outside of chunks, whose bounds it also gets. Returns nothing if the file has to
/// be read from its start to its end.
std::optional<MCAPReadPlan>
planMCAPRead(const MCAPSummary & summary, const MCAPChunkPredicate & is_chunk_needed, const MCAPReadOptions & options);

}
