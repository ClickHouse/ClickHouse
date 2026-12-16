#pragma once

#include <cstddef>
#include <memory>


namespace DB
{

/// Decompresses one ZSTD frame block by block into a contiguous destination, so that a reader that needs only the beginning
/// of a large compressed block does not decompress the rest. It creates its own context at the first frame and keeps it for the next ones.
class ZstdIncrementalDecompressor
{
public:
    ZstdIncrementalDecompressor();
    ~ZstdIncrementalDecompressor();

    /// The maximum decompressed size of one block of a frame.
    static constexpr size_t max_block_size = 128 * 1024;

    /// Nothing is decompressed yet. Returns false, with no frame in progress, if the data should be decompressed at once instead.
    /// `source` must stay valid while the frame is in progress, until `relocateSource`.
    bool start(const char * source, size_t source_size, char * dest, size_t dest_size);

    /// Until at least `min_bytes` bytes and one more block, or the whole frame, are decompressed. Returns the total decompressed.
    size_t decompressAtLeast(size_t min_bytes);

    [[nodiscard]] bool inProgress() const;
    [[nodiscard]] size_t decompressedBytes() const;

    /// The part of the source of the frame in progress that is not decompressed yet.
    [[nodiscard]] const char * remainingSource() const;
    [[nodiscard]] size_t remainingSourceSize() const;

    /// Continues the frame from `new_source`, a copy of `remainingSource`.
    void relocateSource(const char * new_source);

    void reset();

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
