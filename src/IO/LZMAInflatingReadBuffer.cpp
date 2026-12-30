#include <IO/CodecMemoryTracking.h>
#include <IO/CompressionLibraryErrors.h>
#include <IO/LZMAInflatingReadBuffer.h>
#include <IO/WithFileName.h>
#include <Common/Exception.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LZMA_STREAM_DECODER_FAILED;
}

LZMAInflatingReadBuffer::LZMAInflatingReadBuffer(std::unique_ptr<ReadBuffer> in_, size_t buf_size, char * existing_memory, size_t alignment)
    : CompressedReadBufferWrapper(std::move(in_), buf_size, existing_memory, alignment)
{
    /// The dictionary of the decoder can be large, this is the limit for it: 500 MiB.
    UInt64 memory_limit = 500ULL << 20;

    LZMA::Status status = LZMA::Status::Ok;
    decoder = LZMA::createStreamDecoder(memory_limit, LZMA::DECODER_CONCATENATED, status, codecMemoryWithTracking());
    if (!decoder)
        throw Exception(
            ErrorCodes::LZMA_STREAM_DECODER_FAILED,
            "lzma_stream_decoder initialization failed: {}",
            lzmaErrorToString(status, /* is_encoder= */ false));
}

LZMAInflatingReadBuffer::~LZMAInflatingReadBuffer() = default;

bool LZMAInflatingReadBuffer::nextImpl()
{
    if (eof_flag)
        return false;

    LZMA::Action action = LZMA::Action::Run;
    LZMA::Status status = LZMA::Status::Ok;

    UInt8 * const output_begin = reinterpret_cast<UInt8 *>(internal_buffer.begin());
    UInt8 * const output_end = output_begin + internal_buffer.size();
    UInt8 * output_pos = nullptr;

    do
    {
        if (input_pos == input_end)
        {
            in->nextIfAtEnd();
            input_pos = reinterpret_cast<const UInt8 *>(in->position());
            input_end = reinterpret_cast<const UInt8 *>(in->buffer().end());

            /// If the inner stream is completely empty (e.g. a URL returned 404
            /// and http_skip_not_found_url_for_globs is set), there is nothing to decompress.
            if (input_pos == input_end && in->eof() && !has_read_input)
            {
                eof_flag = true;
                return false;
            }
        }

        if (in->eof())
            action = LZMA::Action::Finish;

        if (input_pos != input_end)
            has_read_input = true;

        output_pos = output_begin;
        status = decoder->code(input_pos, input_end, output_pos, output_end, action);
        in->position() = const_cast<char *>(reinterpret_cast<const char *>(input_pos));
    }
    while (status == LZMA::Status::Ok && output_pos == output_begin);

    working_buffer.resize(output_pos - output_begin);

    if (status == LZMA::Status::StreamEnd)
    {
        if (in->eof())
        {
            eof_flag = true;
            return !working_buffer.empty();
        }

        throw Exception(
            ErrorCodes::LZMA_STREAM_DECODER_FAILED,
            "Trailing data after the end of the xz stream{}",
            getExceptionEntryWithFileName(*in));
    }

    if (status != LZMA::Status::Ok)
        throw Exception(
            ErrorCodes::LZMA_STREAM_DECODER_FAILED,
            "lzma_stream_decoder failed: {}{}",
            lzmaErrorToString(status, /* is_encoder= */ false),
            getExceptionEntryWithFileName(*in));

    return true;
}
}
