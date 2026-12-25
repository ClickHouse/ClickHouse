#include <IO/HTTPChunkedReadBuffer.h>

#include <IO/ReadHelpers.h>
#include <Common/StringUtils.h>
#include <Common/Hex.h>
#include <base/arithmeticOverflow.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int BAD_REQUEST_PARAMETER;
}

namespace
{
    constexpr size_t chunk_footer_size = 2;

    /// Like `skipToCarriageReturnOrEOF`, but only whitespace and `;` extensions may follow the chunk size (RFC 9112, section 7.1.1),
    /// and a bare LF throws: a proxy in front of the server may read another size or end the line there.
    void skipChunkExtension(ReadBuffer & in)
    {
        bool in_extension = false;
        char c = 0;
        while (in.read(c) && c != '\r')
        {
            if (c == '\n')
                throw Exception(ErrorCodes::BAD_REQUEST_PARAMETER, "Bare LF in HTTP chunk header");
            if (c == ';')
                in_extension = true;
            else if (!in_extension && c != ' ' && c != '\t')
                throw Exception(ErrorCodes::BAD_REQUEST_PARAMETER, "Unexpected data after HTTP chunk size");
        }
    }
}

size_t HTTPChunkedReadBuffer::readChunkHeader()
{
    if (in->eof())
        throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected end of file while reading chunk header of HTTP chunked data");

    if (!isHexDigit(*in->position()))
        throw Exception(ErrorCodes::BAD_REQUEST_PARAMETER, "Unexpected data instead of HTTP chunk header");

    size_t res = 0;
    do
    {
        if (common::mulOverflow(res, 16ul, res) || common::addOverflow<size_t>(res, unhex(*in->position()), res))
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Chunk size is out of bounds");
        ++in->position();
    } while (!in->eof() && isHexDigit(*in->position()));

    if (res > max_chunk_size)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Chunk size exceeded the limit (max size: {})", max_chunk_size);

    /// NOTE: If we want to read any chunk extensions, it should be done here.

    skipChunkExtension(*in);

    if (in->eof())
        throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE, "Unexpected end of file while reading chunk header of HTTP chunked data");

    assertString("\n", *in);
    return res;
}

void HTTPChunkedReadBuffer::readChunkFooter()
{
    assertString("\r\n", *in);
}

bool HTTPChunkedReadBuffer::nextImpl()
{
    if (!in)
        return false;

    if (need_read_chunk_footer)
    {
        readChunkFooter();
        need_read_chunk_footer = false;
    }

    size_t chunk_size = readChunkHeader();
    if (0 == chunk_size)
    {
        readChunkFooter();
        in.reset();  // prevent double-eof situation.
        return false;
    }

    if (in->available() >= chunk_size)
    {
        /// Zero-copy read from input.
        working_buffer = in->buffer().subrange(in->position(), in->position() + chunk_size);
        in->position() += chunk_size;
    }
    else
    {
        /// Chunk is not completely in buffer, copy it to scratch space.
        memory.resize(chunk_size);
        in->readStrict(memory.data(), chunk_size);
        working_buffer = WorkingBuffer::fromPaddedStorage(memory, 0, chunk_size);
    }

    /// Avoid leaving only the current chunk footer buffered. Otherwise a readiness check would see the footer
    /// and the following read could still block while waiting for the next chunk header.
    if (in->available() >= chunk_footer_size)
        readChunkFooter();
    else
        need_read_chunk_footer = true;

    return true;
}

bool HTTPChunkedReadBuffer::poll(size_t timeout_microseconds)
{
    if (hasPendingData())
        return true;

    if (!in)
        return true;

    if (need_read_chunk_footer)
    {
        if (in->available() < chunk_footer_size)
        {
            if (in->available() == 0 && !in->poll(timeout_microseconds))
                return false;

            if (in->available() < chunk_footer_size)
                return false;
        }

        readChunkFooter();
        need_read_chunk_footer = false;
    }

    return in->poll(timeout_microseconds);
}

}
