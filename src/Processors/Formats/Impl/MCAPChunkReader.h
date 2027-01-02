#pragma once

#include <Common/PODArray.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

struct ZSTD_DCtx_s;
struct LZ4F_dctx_s;

namespace DB
{

/// Keeps the decompression contexts between chunks, so it is not thread-safe.
class MCAPChunkReader
{
public:
    explicit MCAPChunkReader(bool verify_checksums_);
    ~MCAPChunkReader();

    MCAPChunkReader(const MCAPChunkReader &) = delete;
    MCAPChunkReader & operator=(const MCAPChunkReader &) = delete;

    void append(std::string_view chunk, PaddedPODArray<char> & records);

    /// One chunk without compression is returned in place, otherwise the records are in `buffer`.
    std::string_view read(const VectorWithMemoryTracking<std::string_view> & chunks, PaddedPODArray<char> & buffer);

private:
    const bool verify_checksums;
    ZSTD_DCtx_s * zstd_context = nullptr;
    LZ4F_dctx_s * lz4_context = nullptr;

    void verifyChecksum(UInt32 expected, std::string_view records) const;

    size_t decompressZSTD(std::string_view from, char * to, size_t to_size);
    size_t decompressLZ4(std::string_view from, char * to, size_t to_size);
};

}
