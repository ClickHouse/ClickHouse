#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUMemory.h>
#include <GPU/GPUTypes.cuh>

#include <base/types.h>

#include <optional>
#include <string_view>
#include <vector>

namespace DB::GPU
{

class DecompressionBatch;

/// The compressed blocks of a stream of a column in pinned memory, as MergeTree stores them, which the device expands.
/// A run of rows starts and ends at marks, not at blocks: of what the blocks expand to, the column takes `keptBytes`
/// after `skippedBytes`.
class CompressedHostColumn
{
public:
    /// Appends a compressed block as it is stored, its header and then its payload, which expands to `decompressed_bytes`,
    /// of which the column takes `kept_bytes` after `skipped_bytes`. Only the first block skips bytes, and no block follows
    /// one cut short. A block of a codec the device does not expand is expanded here, as the read on the CPU does. The device
    /// expands `ALP` and `T64`, alone or with a general-purpose codec after it, see `isExpandedByTensorEngine`.
    void append(std::string_view block, size_t decompressed_bytes, size_t skipped_bytes, size_t kept_bytes);

    bool empty() const { return chunks.empty() && encoded_blocks.empty(); }

    /// What the blocks expand to, and what the column takes of it.
    size_t expandedBytes() const { return expanded_bytes; }
    size_t skippedBytes() const { return skipped_bytes; }
    size_t keptBytes() const { return kept_bytes; }

    void clear();

private:
    friend class DecompressionBatch;

    /// Bytes in the pinned memory of `segments`.
    struct Position
    {
        size_t segment;
        size_t offset;
    };

    /// What one call of nvcomp expands: a block, or a chunk of a `GDeflate` one, to `destination` in what the blocks expand
    /// to, or in the intermediate memory, if it is a block for Tensor Engine that is compressed.
    struct Chunk
    {
        GPUCodec codec;
        Position from;
        size_t compressed_bytes;
        size_t decompressed_bytes;
        size_t destination;
        bool is_intermediate;
    };

    /// A block for Tensor Engine, with its header: as it was stored, or at `intermediate` in the intermediate memory.
    struct EncodedBlock
    {
        std::optional<Position> stored;
        size_t intermediate;
        size_t bytes;
        size_t destination;
        size_t decompressed_bytes;
    };

    bool isCut() const { return skipped_bytes + kept_bytes != expanded_bytes; }

    /// Copies `data` to the pinned memory, from a multiple of 8 bytes, as nvcomp reads it.
    Position store(std::string_view data);
    /// Adds the chunks of `payload`, of a block of `codec`.
    void addChunks(GPUCodec codec, std::string_view payload, size_t decompressed_bytes, size_t destination, bool is_intermediate);

    /// Memory that grows by a segment more, as moving to a larger buffer would copy all of it, and pin twice as much. The
    /// segments are kept by `clear`; those from `used_segments` on are empty.
    std::vector<PinnedBuffer> segments;
    size_t used_segments = 0;
    size_t stored_bytes = 0;
    std::vector<Chunk> chunks;
    std::vector<EncodedBlock> encoded_blocks;
    size_t intermediate_bytes = 0;
    size_t expanded_bytes = 0;
    size_t skipped_bytes = 0;
    size_t kept_bytes = 0;
};

}

#endif
