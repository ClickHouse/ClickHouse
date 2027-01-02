#include <IO/CodecMemoryTracking.h>
#include <IO/CompressionLibraryErrors.h>
#include <IO/LZMADeflatingWriteBuffer.h>
#include <Common/Exception.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LZMA_STREAM_ENCODER_FAILED;
}

void LZMADeflatingWriteBuffer::initialize(int compression_level)
{
    /// The options of the compression.
    LZMA::Filter lzma2;
    lzma2.id = LZMA::FilterID::LZMA2;
    if (compression_level < 0 || !lzma2.lzma.setPreset(static_cast<UInt32>(compression_level)))
        throw Exception(ErrorCodes::LZMA_STREAM_ENCODER_FAILED, "Compression level {} is out of range for xz", compression_level);

    /// The filter for x86 machine code goes first: it does not change other data,
    /// and LZMA2 is the codec of the `.xz` format.
    LZMA::Filter x86;
    x86.id = LZMA::FilterID::X86;

    LZMA::FilterChain filters;
    filters.add(x86);
    filters.add(lzma2);

    LZMA::Status status = LZMA::Status::Ok;
    encoder = LZMA::createStreamEncoder(filters, LZMA::CheckType::CRC64, status, codecMemoryWithTracking());
    if (!encoder)
        throw Exception(
            ErrorCodes::LZMA_STREAM_ENCODER_FAILED,
            "lzma stream encoder init failed: {}",
            lzmaErrorToString(status, /* is_encoder= */ true));
}

LZMADeflatingWriteBuffer::~LZMADeflatingWriteBuffer() = default;

bool LZMADeflatingWriteBuffer::encode(const UInt8 *& input_pos, const UInt8 * input_end, LZMA::Action action)
{
    out->nextIfAtEnd();

    UInt8 * const output_begin = reinterpret_cast<UInt8 *>(out->position());
    UInt8 * const output_end = reinterpret_cast<UInt8 *>(out->buffer().end());
    UInt8 * output_pos = output_begin;

    LZMA::Status status = encoder->code(input_pos, input_end, output_pos, output_end, action);

    out->position() = reinterpret_cast<char *>(output_pos);
    has_output |= output_pos != output_begin;
    output_is_full = output_pos == output_end;

    if (status == LZMA::Status::StreamEnd)
        return true;

    if (status != LZMA::Status::Ok)
        throw Exception(
            ErrorCodes::LZMA_STREAM_ENCODER_FAILED,
            "lzma stream encoding failed: {}",
            lzmaErrorToString(status, /* is_encoder= */ true));

    return false;
}

void LZMADeflatingWriteBuffer::nextImpl()
{
    if (!offset())
        return;

    const UInt8 * input_pos = reinterpret_cast<const UInt8 *>(working_buffer.begin());
    const UInt8 * const input_end = input_pos + offset();

    try
    {
        do
        {
            if (encode(input_pos, input_end, LZMA::Action::Run))
                return;
        } while (input_pos != input_end || output_is_full);
    }
    catch (...)
    {
        /// Do not try to write next time after exception.
        out->position() = out->buffer().begin();
        throw;
    }
}

void LZMADeflatingWriteBuffer::finalFlushBefore()
{
    next();

    /// Don't write out if no data was ever compressed
    if (!compress_empty && !has_output)
        return;

    /// There is no more input, but the pointer has to be valid.
    static constexpr UInt8 no_input = 0;
    const UInt8 * input_pos = &no_input;
    do
    {
        if (encode(input_pos, input_pos, LZMA::Action::Finish))
            return;
    } while (output_is_full);
}

void LZMADeflatingWriteBuffer::finalFlushAfter()
{
    encoder.reset();
}

}
