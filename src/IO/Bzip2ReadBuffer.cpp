#include <IO/Bzip2ReadBuffer.h>
#include <IO/CodecMemoryTracking.h>
#include <IO/CompressionLibraryErrors.h>
#include <IO/WithFileName.h>
#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BZIP2_STREAM_DECODER_FAILED;
    extern const int UNEXPECTED_END_OF_FILE;
}

Bzip2ReadBuffer::Bzip2ReadBuffer(std::unique_ptr<ReadBuffer> in_, size_t buf_size, char * existing_memory, size_t alignment)
    : CompressedReadBufferWrapper(std::move(in_), buf_size, existing_memory, alignment)
    , decoder(codecMemoryWithTracking())
{
}

Bzip2ReadBuffer::~Bzip2ReadBuffer() = default;

bool Bzip2ReadBuffer::nextImpl()
{
    if (eof_flag)
        return false;

    UInt8 * const output_begin = reinterpret_cast<UInt8 *>(internal_buffer.begin());
    UInt8 * const output_end = output_begin + internal_buffer.size();
    UInt8 * output_pos = nullptr;
    Bzip2::Status status = Bzip2::Status::Ok;

    do
    {
        if (!in->available())
        {
            in->nextIfAtEnd();

            /// If the inner stream is completely empty (e.g. a URL returned 404
            /// and http_skip_not_found_url_for_globs is set), there is nothing to decompress.
            if (!in->available() && in->eof() && !has_read_input)
            {
                eof_flag = true;
                return false;
            }
        }

        const UInt8 * input_pos = reinterpret_cast<const UInt8 *>(in->position());
        const UInt8 * const input_end = reinterpret_cast<const UInt8 *>(in->buffer().end());
        if (input_pos != input_end)
            has_read_input = true;

        output_pos = output_begin;
        status = decoder.decode(input_pos, input_end, output_pos, output_end);
        in->position() = const_cast<char *>(reinterpret_cast<const char *>(input_pos));

        /// Another stream follows.
        if (status == Bzip2::Status::StreamEnd && !in->eof())
        {
            decoder.reset();
            status = Bzip2::Status::Ok;
        }
    }
    while (output_pos == output_begin && status == Bzip2::Status::Ok && !in->eof());

    working_buffer.resize(output_pos - output_begin);

    if (status == Bzip2::Status::StreamEnd && in->eof())
    {
        eof_flag = true;
        return !working_buffer.empty();
    }

    if (status != Bzip2::Status::Ok)
        throw Exception(
            ErrorCodes::BZIP2_STREAM_DECODER_FAILED,
            "bzip2 stream decoder failed: {}{}",
            bzip2ErrorToString(status),
            getExceptionEntryWithFileName(*in));

    if (in->eof())
    {
        eof_flag = true;
        throw Exception(
            ErrorCodes::UNEXPECTED_END_OF_FILE,
            "Unexpected end of bzip2 archive{}",
            getExceptionEntryWithFileName(*in));
    }

    return true;
}

}
