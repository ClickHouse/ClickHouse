#pragma once

#include <IO/ZstdContext.h>

#include <cstddef>


namespace DB
{

/// Decompresses one ZSTD frame block by block into a contiguous destination, so that a reader that needs only the beginning
/// of a large compressed block does not decompress the rest. It creates its own context at the first frame and keeps it for the next ones.
class ZstdIncrementalDecompressor
{
public:
    /// The maximum decompressed size of one block of a frame.
    static constexpr size_t max_block_size = 128 * 1024;

    /// Nothing is decompressed yet. Returns false, with no frame in progress, if the data should be decompressed at once instead.
    /// `source_` must stay valid while the frame is in progress, until `relocateSource`.
    bool start(const char * source_, size_t source_size_, char * dest_, size_t dest_size_);

    /// Until at least `min_bytes` bytes and one more block, or the whole frame, are decompressed. Returns the total decompressed.
    size_t decompressAtLeast(size_t min_bytes);

    [[nodiscard]] bool inProgress() const { return in_progress; }
    [[nodiscard]] size_t decompressedBytes() const { return decompressed; }
    /// The bytes of the frame in progress that are not decompressed yet.
    [[nodiscard]] size_t remainingDecompressedSize() const { return dest_size - decompressed; }

    /// The part of the source of the frame in progress that is not decompressed yet.
    [[nodiscard]] const char * remainingSource() const { return source + source_pos; }
    [[nodiscard]] size_t remainingSourceSize() const { return source_size - source_pos; }

    /// Continues the frame from `new_source`, a copy of `remainingSource`.
    void relocateSource(const char * new_source);

    void reset();

private:
    ZstdDCtxPtr context;
    bool in_progress = false;
    const char * source = nullptr;
    size_t source_size = 0;
    size_t source_pos = 0;
    char * dest = nullptr;
    size_t dest_size = 0;
    size_t decompressed = 0;

    /// Block by block costs more per byte, so after a frame read to the end this many next frames are decompressed at once.
    size_t frames_to_decompress_at_once = 0;
    size_t next_frames_to_decompress_at_once = 1;
};

}
