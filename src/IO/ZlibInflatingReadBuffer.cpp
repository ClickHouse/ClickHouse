#include <IO/ZlibInflatingReadBuffer.h>

#include <Common/Exception.h>
#include <IO/Deflate/Checksums.h>
#include <IO/WithFileName.h>
#include <base/unaligned.h>

#include <algorithm>
#include <cstring>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
}

namespace
{
    constexpr size_t DEFLATE_WINDOW = 32768;
    /// How much of the compressed data is taken into `in_buf` at once, at most: it bounds the memory
    /// regardless of the size of the nested buffer.
    constexpr size_t INPUT_CHUNK = 1U << 20;

    /// The flags of the header of gzip (RFC 1952).
    constexpr UInt8 GZIP_FHCRC = 1 << 1;
    constexpr UInt8 GZIP_FEXTRA = 1 << 2;
    constexpr UInt8 GZIP_FNAME = 1 << 3;
    constexpr UInt8 GZIP_FCOMMENT = 1 << 4;
    /// The bits from 5 to 7 are reserved and must be zero (RFC 1952, section 2.3.1).
    constexpr UInt8 GZIP_FRESERVED = 0xE0;
}

ZlibInflatingReadBuffer::ZlibInflatingReadBuffer(
    std::unique_ptr<ReadBuffer> in_,
    CompressionMethod compression_method,
    size_t buf_size,
    char * /*existing_memory*/,
    size_t alignment)
    /// The memory has the window before the place for the output, so the memory of the caller cannot be used.
    : CompressedReadBufferWrapper(std::move(in_), DEFLATE_WINDOW + buf_size, nullptr, alignment)
    , gzip(compression_method == CompressionMethod::Gzip)
    , out_capacity(buf_size)
{
    if (compression_method != CompressionMethod::Gzip && compression_method != CompressionMethod::Zlib)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "ZlibInflatingReadBuffer supports only the gzip and zlib formats");

    in_buf.resize(std::max<size_t>(buf_size, 16384));
}

bool ZlibInflatingReadBuffer::fillInput()
{
    /// Move the unconsumed bytes to the beginning.
    if (in_pos > 0)
    {
        memmove(in_buf.data(), in_buf.data() + in_pos, in_end - in_pos);
        in_end -= in_pos;
        in_pos = 0;
    }

    in->nextIfAtEnd();
    /// A bounded amount is copied at once, so `in_buf` stays small even if the nested buffer has a lot of data
    /// (a memory-mapped file): the rest stays in the nested buffer. The decoder consumes the input up to the last
    /// decoded symbol, so what has to be kept is a few bytes, or the header of one block at most.
    const size_t avail = std::min<size_t>(in->buffer().end() - in->position(), INPUT_CHUNK);
    if (avail == 0)
    {
        input_eof = true;
        return false;
    }

    if (in_end + avail > in_buf.size())
        in_buf.resize(in_end + avail);
    memcpy(in_buf.data() + in_end, in->position(), avail);
    in->position() += avail;
    in_end += avail;
    return true;
}

bool ZlibInflatingReadBuffer::ensureInput(size_t need)
{
    while (in_end - in_pos < need)
        if (!fillInput())
            return false;
    return true;
}

bool ZlibInflatingReadBuffer::parseHeader()
{
    if (gzip)
    {
        if (!ensureInput(10))
        {
            /// The clean end: no more streams.
            if (in_end == in_pos)
                return false;
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated gzip header");
        }
        const UInt8 * p = reinterpret_cast<const UInt8 *>(in_buf.data() + in_pos);
        if (p[0] != 0x1f || p[1] != 0x8b)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Not a gzip stream");
        if (p[2] != 8)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Unsupported gzip compression method");
        const UInt8 flags = p[3];
        if (flags & GZIP_FRESERVED)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Reserved gzip header flag bits are set");

        /// CRC-32 of the header up to the optional field FHCRC, which is its lower 16 bits (RFC 1952).
        /// It is accumulated while the bytes are consumed, because `fillInput` may discard the bytes that were read.
        UInt32 header_crc = Deflate::crc32(0, in_buf.data() + in_pos, 10);
        in_pos += 10;

        if (flags & GZIP_FEXTRA)
        {
            if (!ensureInput(2))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated gzip header (FEXTRA)");
            header_crc = Deflate::crc32(header_crc, in_buf.data() + in_pos, 2);
            const size_t extra_size = unalignedLoadLittleEndian<UInt16>(in_buf.data() + in_pos);
            in_pos += 2;
            if (!ensureInput(extra_size))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated gzip header (extra)");
            header_crc = Deflate::crc32(header_crc, in_buf.data() + in_pos, extra_size);
            in_pos += extra_size;
        }

        /// The name of the file and the comment end with a zero byte.
        auto skip_string = [&](const char * what)
        {
            while (true)
            {
                if (!ensureInput(1))
                    throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated gzip header ({})", what);
                const char * begin = in_buf.data() + in_pos;
                const size_t available = in_end - in_pos;
                const void * zero = memchr(begin, 0, available);
                const size_t size = zero ? static_cast<const char *>(zero) - begin + 1 : available;
                header_crc = Deflate::crc32(header_crc, begin, size);
                in_pos += size;
                if (zero)
                    break;
            }
        };

        if (flags & GZIP_FNAME)
            skip_string("name");
        if (flags & GZIP_FCOMMENT)
            skip_string("comment");

        if (flags & GZIP_FHCRC)
        {
            if (!ensureInput(2))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated gzip header (hcrc)");
            const UInt16 stored_crc = unalignedLoadLittleEndian<UInt16>(in_buf.data() + in_pos);
            if (stored_crc != static_cast<UInt16>(header_crc & 0xFFFF))
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "gzip header CRC16 mismatch");
            in_pos += 2;
        }

        /// The initial value of CRC-32.
        checksum = 0;
    }
    else
    {
        if (!ensureInput(2))
        {
            if (in_end == in_pos)
                return false;
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated zlib header");
        }
        const UInt8 cmf = static_cast<UInt8>(in_buf[in_pos]);
        const UInt8 flags = static_cast<UInt8>(in_buf[in_pos + 1]);
        if ((cmf & 0x0f) != 8)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Unsupported zlib compression method");
        if ((cmf >> 4) > 7)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Invalid zlib window size (CINFO > 7)");
        if (((static_cast<UInt32>(cmf) << 8) | flags) % 31 != 0)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Bad zlib header check bits");
        if (flags & 0x20)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "zlib preset dictionary is not supported");
        in_pos += 2;

        /// The initial value of Adler-32.
        checksum = 1;
    }
    return true;
}

void ZlibInflatingReadBuffer::parseTrailer()
{
    if (gzip)
    {
        if (!ensureInput(8))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated gzip trailer");
        const UInt32 crc = unalignedLoadLittleEndian<UInt32>(in_buf.data() + in_pos);
        const UInt32 size = unalignedLoadLittleEndian<UInt32>(in_buf.data() + in_pos + 4);
        in_pos += 8;
        if (crc != checksum)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "gzip CRC32 mismatch");
        if (size != static_cast<UInt32>(member_out))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "gzip ISIZE mismatch");
    }
    else
    {
        if (!ensureInput(4))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Truncated zlib trailer");
        const UInt32 adler = unalignedLoadBigEndian<UInt32>(in_buf.data() + in_pos);
        in_pos += 4;
        if (adler != checksum)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "zlib Adler32 mismatch");
    }
}

bool ZlibInflatingReadBuffer::nextImpl()
{
    try
    {
        return decompressImpl();
    }
    catch (Exception & e)
    {
        /// Add the name of the source file to the failures of decompression and of reading from the nested buffer,
        /// so that a corrupted file reports "While reading from: <file>" as with every other method of compression.
        const auto file_name = getFileNameFromReadBuffer(*in);
        if (!file_name.empty())
            e.addMessage("While reading from: {}", file_name);
        throw;
    }
}

bool ZlibInflatingReadBuffer::decompressImpl()
{
    while (true)
    {
        switch (state)
        {
            case State::Eof:
                return false;

            case State::Header:
            {
                if (!parseHeader())
                {
                    state = State::Eof;
                    return false;
                }
                decompressor.reset();
                window_nbytes = 0;
                member_out = 0;
                produced_end = 0;
                state = State::Body;
                [[fallthrough]];
            }

            case State::Body:
            {
                /// Move the last 32 KiB (or less) of the window and of the previous output to the beginning.
                const size_t recent = produced_end;
                const size_t new_window = std::min(recent, DEFLATE_WINDOW);
                if (new_window)
                    memmove(memory.data(), memory.data() + recent - new_window, new_window);
                window_nbytes = new_window;

                /** Decompress to the place after the window, with as many calls of the decoder as needed.
                  * The output that was produced when the input ran out is not returned yet: the stream may end
                  * very soon after it, and the trailer must be checked before the last bytes get to the caller.
                  * The accumulated output is returned only when the buffer is full in the middle of the stream
                  * (something did not fit, so more output follows for sure), or when the last block is decoded
                  * and the trailer is verified. So a reader that reads exactly the size of the data, and never calls
                  * `nextImpl` again, cannot skip the check of integrity.
                  */
                size_t produced = 0;
                while (true)
                {
                    if (in_pos == in_end && !input_eof)
                        fillInput();

                    char * out = memory.data() + window_nbytes + produced;
                    const size_t out_avail = memory.size() - window_nbytes - produced;
                    /// The history right before `out` is the window and everything produced in this call so far.
                    const size_t history_size = std::min(window_nbytes + produced, DEFLATE_WINDOW);
                    size_t in_used = 0;
                    size_t out_used = 0;
                    const Deflate::DecompressStatus status = decompressor.decompress(
                        reinterpret_cast<const UInt8 *>(in_buf.data() + in_pos), in_end - in_pos, input_eof,
                        reinterpret_cast<UInt8 *>(out), out_avail, history_size, in_used, out_used);
                    in_pos += in_used;

                    if (out_used)
                        checksum = gzip ? Deflate::crc32(checksum, out, out_used) : Deflate::adler32(checksum, out, out_used);
                    member_out += out_used;
                    produced += out_used;

                    if (status == Deflate::DecompressStatus::BadData)
                    {
                        /// With the end of the input, the decoder cannot ask for more of it.
                        if (input_eof && in_pos == in_end)
                            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Unexpected end of {} stream", gzip ? "gzip" : "zlib");
                        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Malformed {} stream", gzip ? "gzip" : "zlib");
                    }

                    if (status == Deflate::DecompressStatus::Success)
                    {
                        /// The last block is decoded: verify the trailer and find what is next
                        /// before the bytes are returned below.
                        finishMember();
                        break;
                    }

                    if (status == Deflate::DecompressStatus::NeedInput)
                    {
                        /// Everything up to the last decoded symbol is consumed, so only a bounded amount is decoded again.
                        if (input_eof)
                            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Unexpected end of {} stream", gzip ? "gzip" : "zlib");
                        fillInput();
                        continue;
                    }

                    /// The output is full.
                    if (produced == 0)
                    {
                        /// It is possible only if the caller asked for an empty buffer: make room for the output.
                        /// The window at the beginning is preserved.
                        memory.resize(std::max(memory.size() + out_capacity, memory.size() * 2));
                        continue;
                    }

                    /// More output follows for sure, so it is safe to return what was produced without the check
                    /// of the trailer. The window is carried to the next call.
                    produced_end = window_nbytes + produced;
                    break;
                }

                if (produced)
                {
                    working_buffer = WorkingBuffer::fromPaddedStorage(memory, window_nbytes, produced);
                    return true;
                }

                /// No output (an empty stream): go to the next state.
                continue;
            }
        }
    }
}

void ZlibInflatingReadBuffer::finishMember()
{
    parseTrailer();

    /// Find out whether another stream follows.
    if (in_pos == in_end && !input_eof)
        fillInput();

    if (in_pos == in_end && input_eof)
    {
        state = State::Eof;
    }
    else
    {
        state = State::Header;
        produced_end = 0;
    }
}

}
