#pragma once

#include <IO/BufferWithOwnMemory.h>
#include <IO/LZMA/LZMA.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferDecorator.h>


namespace DB
{

/// Compresses the data to the `.xz` format (see `IO/LZMA/LZMA.h`) and writes it to out_ WriteBuffer.
class LZMADeflatingWriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    template<typename WriteBufferT>
    LZMADeflatingWriteBuffer(
        WriteBufferT && out_,
        int compression_level,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr, /// NOLINT(readability-non-const-parameter)
        size_t alignment = 0,
        bool compress_empty_ = true)
    : WriteBufferWithOwnMemoryDecorator(std::move(out_), buf_size, existing_memory, alignment), compress_empty(compress_empty_) /// NOLINT(bugprone-move-forwarding-reference)
    {
        initialize(compression_level);
    }

    ~LZMADeflatingWriteBuffer() override;

private:
    void initialize(int compression_level);

    /// Runs the encoder once, writing to the nested buffer. Returns true when the stream is finished.
    bool encode(const UInt8 *& input_pos, const UInt8 * input_end, LZMA::Action action);

    void nextImpl() override;

    void finalFlushBefore() override;
    void finalFlushAfter() override;

    LZMA::CoderPtr encoder;
    /// Whether anything was written to the nested buffer.
    bool has_output = false;
    /// Whether the last call of the encoder has filled the nested buffer completely.
    bool output_is_full = false;

    bool compress_empty = true;
};

}
