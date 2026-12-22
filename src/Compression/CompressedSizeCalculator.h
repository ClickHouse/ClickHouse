#pragma once

#include <Compression/ICompressionCodec.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/WriteBuffer.h>
#include <base/defines.h>
#include <Common/PODArray.h>

#include <atomic>


namespace DB
{

/// A write buffer that reports the on-disk size its input would compress to, without writing anything.
/// Uses `codec->tryGetCompressedSize` when codec can cheaply calculate size.
/// Otherwise compresses into a scratch buffer, discarding the output.
class CompressedSizeCalculator : public BufferWithOwnMemory<WriteBuffer>
{
public:
    explicit CompressedSizeCalculator(CompressionCodecPtr codec_ = nullptr, size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE);

    /// Total on-disk size of the streamed input, the open block included without flushing it.
    /// Per block: 16-byte checksum + block header + compressed payload.
    UInt64 getCompressedBytes() const;

    /// Size of the uncompressed input passed in via this buffer's `write`/streaming interface.
    UInt64 getUncompressedBytes() const { return count(); }

private:
    void nextImpl() override;

    CompressionCodecPtr codec;
    PODArray<char> scratch;
    UInt64 compressed_total = 0;

    /// The size of the open block when `count` was `open_block_count` (see `getCompressedBytes`).
    mutable std::atomic<UInt64> open_block_count = 0;
    mutable std::atomic<UInt64> open_block_size = 0;
};

}
