#pragma once

#include <IO/BufferWithOwnMemory.h>
#include <IO/Bzip2/Bzip2.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferDecorator.h>


namespace DB
{

/// Compresses the data to the bzip2 format (see `IO/Bzip2/Bzip2.h`) and writes it to out_ WriteBuffer.
class Bzip2WriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    template<typename WriteBufferT>
    Bzip2WriteBuffer(
        WriteBufferT && out_,
        int compression_level,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr, /// NOLINT(readability-non-const-parameter)
        size_t alignment = 0,
        bool compress_empty_ = true)
    : WriteBufferWithOwnMemoryDecorator(std::move(out_), buf_size, existing_memory, alignment) /// NOLINT(bugprone-move-forwarding-reference)
    , compress_empty(compress_empty_)
    {
        initialize(compression_level);
    }

    ~Bzip2WriteBuffer() override;

private:
    void initialize(int compression_level);

    /// Runs the encoder once, writing to the nested buffer. Returns true when the stream is finished.
    bool encode(const UInt8 *& input_pos, const UInt8 * input_end, Bzip2::Action action);

    void nextImpl() override;

    void finalFlushBefore() override;
    void finalFlushAfter() override;

    std::unique_ptr<Bzip2::Encoder> encoder;
    /// Whether the last call of the encoder has filled the nested buffer completely.
    bool output_is_full = false;

    bool compress_empty = true;
    UInt64 total_in = 0;
};

}
