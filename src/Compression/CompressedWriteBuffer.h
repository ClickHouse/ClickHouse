#pragma once

#include <Common/PODArray.h>

#include <IO/WriteBuffer.h>
#include <IO/BufferWithOwnMemory.h>
#include <Compression/CompressedBlockSizes.h>
#include <Compression/ICompressionCodec.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class CompressedWriteBuffer : public BufferWithOwnMemory<WriteBuffer>
{
public:
    explicit CompressedWriteBuffer(
        WriteBuffer & out_,
        CompressionCodecPtr codec_ = nullptr,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        bool use_adaptive_buffer_size_ = false,
        size_t adaptive_buffer_initial_size = DBMS_DEFAULT_INITIAL_ADAPTIVE_BUFFER_SIZE);

    /// The amount of compressed data
    size_t getCompressedBytes()
    {
        nextIfAtEnd();
        return out.count();
    }

    /// How many uncompressed bytes were written to the buffer
    size_t getUncompressedBytes()
    {
        return count();
    }

    /// How many bytes are in the buffer (not yet compressed)
    size_t getRemainingBytes()
    {
        nextIfAtEnd();
        return offset();
    }

    CompressionCodecPtr getCodec() const { return codec; }

    void setCodec(CompressionCodecPtr codec_);

    /// Blocks that the codec does not compress well are written with codec `NONE`,
    /// so reading them does not pay for decompression. Must not be used with an encrypting codec.
    void storeIncompressibleBlocksUncompressed();

    /// Returns the buffer that compressed data is written into.
    WriteBuffer * getNestedBuffer() const { return &out; }

    /// Makes the buffer remember the sizes of the blocks that it writes after this call. With them a reader finds
    /// a block of the output without reading the blocks before it.
    void rememberBlockSizes() { remember_block_sizes = true; }
    const VectorWithMemoryTracking<CompressedBlockSizes> & getBlockSizes() const { return block_sizes; }

private:
    void nextImpl() override;
    /// finalize call does not affect the out buffer.
    /// That is made in order to handle the use case when several CompressedWriteBuffers write to the one file.
    /// Usually the CompressedWriteBuffer does not own the out buffer.
    void finalizeImpl() override;
    /// cancel call cancels the out buffer.
    void cancelImpl() noexcept override;

    WriteBuffer & out;
    CompressionCodecPtr codec;
    CompressionStatePtr codec_state;
    /// Codec `NONE` if `storeIncompressibleBlocksUncompressed` was called.
    CompressionCodecPtr uncompressed_codec;
    /// The block size requested at construction; `setCodec` limits it again for the new codec.
    size_t requested_buf_size;

    PODArray<char> compressed_buffer;

    bool remember_block_sizes = false;
    VectorWithMemoryTracking<CompressedBlockSizes> block_sizes;
};

}
