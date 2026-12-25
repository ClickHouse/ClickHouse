#pragma once

#include <Common/PODArray.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

struct ZSTD_DCtx_s;
struct LZ4F_dctx_s;

namespace DB
{

/// Gives the records that Chunk records hold. It keeps the decompression contexts, so it is for one thread at a time.
class MCAPChunkReader
{
public:
    explicit MCAPChunkReader(bool verify_checksums_);
    ~MCAPChunkReader();

    MCAPChunkReader(const MCAPChunkReader &) = delete;
    MCAPChunkReader & operator=(const MCAPChunkReader &) = delete;

    /// Appends the records of the chunk to `records`.
    void append(std::string_view chunk, PaddedPODArray<char> & records);

    /// Returns the records of all the chunks one after another. They stay in place if it is one chunk without compression,
    /// otherwise they are in `buffer`.
    std::string_view read(const VectorWithMemoryTracking<std::string_view> & chunks, PaddedPODArray<char> & buffer);

private:
    const bool verify_checksums;
    ZSTD_DCtx_s * zstd_context = nullptr;
    LZ4F_dctx_s * lz4_context = nullptr;

    void verifyChecksum(UInt32 expected, std::string_view records) const;

    /// Both return the number of bytes written to `to`.
    size_t decompressZSTD(std::string_view from, char * to, size_t to_size);
    size_t decompressLZ4(std::string_view from, char * to, size_t to_size);
};

}
