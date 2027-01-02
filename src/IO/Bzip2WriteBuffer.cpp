#include <IO/Bzip2WriteBuffer.h>
#include <IO/CodecMemoryTracking.h>
#include <IO/CompressionLibraryErrors.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BZIP2_STREAM_ENCODER_FAILED;
}

void Bzip2WriteBuffer::initialize(int compression_level)
{
    if (compression_level < Bzip2::MIN_LEVEL || compression_level > Bzip2::MAX_LEVEL)
        throw Exception(ErrorCodes::BZIP2_STREAM_ENCODER_FAILED, "Compression level {} is out of range for bzip2", compression_level);

    encoder = std::make_unique<Bzip2::Encoder>(compression_level, codecMemoryWithTracking());
}

Bzip2WriteBuffer::~Bzip2WriteBuffer() = default;

bool Bzip2WriteBuffer::encode(const UInt8 *& input_pos, const UInt8 * input_end, Bzip2::Action action)
{
    out->nextIfAtEnd();

    UInt8 * const output_end = reinterpret_cast<UInt8 *>(out->buffer().end());
    UInt8 * output_pos = reinterpret_cast<UInt8 *>(out->position());

    const Bzip2::Status status = encoder->encode(input_pos, input_end, output_pos, output_end, action);

    out->position() = reinterpret_cast<char *>(output_pos);
    output_is_full = output_pos == output_end;

    if (status == Bzip2::Status::StreamEnd)
        return true;

    if (status != Bzip2::Status::Ok)
        throw Exception(ErrorCodes::BZIP2_STREAM_ENCODER_FAILED, "bzip2 stream encoder failed: {}", bzip2ErrorToString(status));

    return false;
}

void Bzip2WriteBuffer::nextImpl()
{
    if (!offset())
        return;

    const UInt8 * input_pos = reinterpret_cast<const UInt8 *>(working_buffer.begin());
    const UInt8 * const input_end = input_pos + offset();

    try
    {
        do
        {
            encode(input_pos, input_end, Bzip2::Action::Run);
        } while (input_pos != input_end || output_is_full);

        total_in += offset();
    }
    catch (...)
    {
        /// Do not try to write next time after exception.
        out->position() = out->buffer().begin();
        throw;
    }
}

void Bzip2WriteBuffer::finalFlushBefore()
{
    next();

    /// Don't write out if no data was ever compressed
    if (!compress_empty && total_in == 0)
        return;

    /// There is no more input, but the pointer has to be valid.
    static constexpr UInt8 no_input = 0;
    const UInt8 * input_pos = &no_input;
    while (!encode(input_pos, input_pos, Bzip2::Action::Finish))
        ;
}

void Bzip2WriteBuffer::finalFlushAfter()
{
    encoder.reset();
}

}
