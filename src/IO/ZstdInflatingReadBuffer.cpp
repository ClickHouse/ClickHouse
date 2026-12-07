#include <IO/ZstdInflatingReadBuffer.h>
#include <IO/WithFileName.h>
#include <zstd_errors.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ZSTD_DECODER_FAILED;
}

ZstdInflatingReadBuffer::ZstdInflatingReadBuffer(
    std::unique_ptr<ReadBuffer> in_, size_t buf_size, char * existing_memory, size_t alignment, int zstd_window_log_max, bool throw_on_truncated_input_)
    : CompressedReadBufferWrapper(std::move(in_), buf_size, existing_memory, alignment)
    , throw_on_truncated_input(throw_on_truncated_input_)
{
    dctx.reset(ZSTD_createDCtx());
    input = {nullptr, 0, 0};
    output = {nullptr, 0, 0};

    if (dctx == nullptr)
    {
        throw Exception(ErrorCodes::ZSTD_DECODER_FAILED, "zstd_stream_decoder init failed: zstd version: {}", ZSTD_VERSION_STRING);
    }

    size_t ret = ZSTD_DCtx_setParameter(dctx.get(), ZSTD_d_windowLogMax, zstd_window_log_max);
    if (ZSTD_isError(ret))
    {
        throw Exception(
            ErrorCodes::ZSTD_DECODER_FAILED,
            "zstd_stream_decoder init failed for zstd_window_log_max = {}: {}",
            zstd_window_log_max,
            ZSTD_getErrorName(ret));
    }
}

bool ZstdInflatingReadBuffer::nextImpl()
{
    do
    {
        // If it is known that end of file was reached, return false
        if (eof_flag)
            return false;

        /// If end was reached, get next part
        if (input.pos >= input.size)
        {
            in->nextIfAtEnd();
            input.src = reinterpret_cast<unsigned char *>(in->position());
            input.pos = 0;
            input.size = in->buffer().end() - in->position();
        }

        /// fill output
        output.dst = reinterpret_cast<unsigned char *>(internal_buffer.begin());
        output.size = internal_buffer.size();
        output.pos = 0;

        /// Decompress data and check errors.
        size_t ret = ZSTD_decompressStream(dctx.get(), &output, &input);
        if (ZSTD_getErrorCode(ret))
        {
            throw Exception(
                ErrorCodes::ZSTD_DECODER_FAILED,
                "ZSTD stream decoding failed: error '{}'{}; ZSTD version: {}{}",
                ZSTD_getErrorName(ret),
                ZSTD_error_frameParameter_windowTooLarge == ret
                    ? ". You can increase the maximum window size with the 'zstd_window_log_max' setting in ClickHouse. Example: 'SET zstd_window_log_max = 31'"
                    : "",
                ZSTD_VERSION_STRING,
                getExceptionEntryWithFileName(*in));
        }

        /// `ZSTD_decompressStream` can return a positive header-size hint for empty input.
        /// Preserve a known boundary when no input is supplied, including the initial boundary for an empty file.
        at_frame_boundary = ret == 0 || (input.size == 0 && at_frame_boundary);

        /// Check that something has changed after decompress (input or output position)
        chassert(output.pos > 0 || in->position() < in->buffer().begin() + input.pos || in->available() == 0);

        /// move position to the end of read data
        in->position() = in->buffer().begin() + input.pos;
        working_buffer.resize(output.pos);

        /// If end of file is reached, fill eof variable and return true if there is some data in buffer, otherwise return false
        if (in->eof())
        {
            /// Return all decoded bytes before reporting an unfinished frame on the next refill.
            if (throw_on_truncated_input && !at_frame_boundary && output.pos == 0)
            {
                throw Exception(
                    ErrorCodes::ZSTD_DECODER_FAILED,
                    "ZSTD stream is truncated: unexpected end of input inside of a frame{}",
                    getExceptionEntryWithFileName(*in));
            }
            /// Keep draining buffered output even when unfinished frames are allowed.
            eof_flag = at_frame_boundary || (!throw_on_truncated_input && output.pos == 0);
            return !working_buffer.empty();
        }
        /// It is possible, that input buffer is not at eof yet, but nothing was decompressed in current iteration.
        /// But there are cases, when such behaviour is not allowed - i.e. if input buffer is not eof, then
        /// it has to be guaranteed that working_buffer is not empty. So if it is empty, continue.
    } while (output.pos == 0);

    return true;
}

}
