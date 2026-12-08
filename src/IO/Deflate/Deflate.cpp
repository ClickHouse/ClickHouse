#include <IO/Deflate/Deflate.h>

#include <IO/Deflate/Checksums.h>

#include <IO/Deflate/FormatConstants.h>


namespace DB::Deflate
{

const char * toString(Result result)
{
    switch (result)
    {
        case Result::Success:
            return "success";
        case Result::BadData:
            return "the compressed data is invalid";
        case Result::ShortOutput:
            return "the decompressed data is shorter than expected";
        case Result::InsufficientSpace:
            return "the decompressed data is longer than expected";
    }
    return "unknown";
}

size_t compressBound(Format format, size_t in_size)
{
    switch (format)
    {
        case Format::Raw:
            return Compressor::compressBound(in_size);
        case Format::Zlib:
            return ZLIB_MIN_OVERHEAD + Compressor::compressBound(in_size);
        case Format::Gzip:
            return GZIP_MIN_OVERHEAD + Compressor::compressBound(in_size);
    }
    return 0;
}

size_t compress(Compressor & compressor, Format format, const void * in, size_t in_size, void * out, size_t out_capacity)
{
    UInt8 * out_next = static_cast<UInt8 *>(out);
    const int level = compressor.getLevel();

    if (format == Format::Raw)
        return compressor.compress(in, in_size, out, out_capacity);

    if (format == Format::Zlib)
    {
        if (out_capacity <= ZLIB_MIN_OVERHEAD)
            return 0;

        storeBE16(out_next, makeZlibHeader(level));
        out_next += ZLIB_HEADER_SIZE;

        const size_t deflate_size = compressor.compress(in, in_size, out_next, out_capacity - ZLIB_MIN_OVERHEAD);
        if (deflate_size == 0)
            return 0;
        out_next += deflate_size;

        storeBE32(out_next, adler32(1, in, in_size));
        out_next += ZLIB_FOOTER_SIZE;
        return out_next - static_cast<UInt8 *>(out);
    }

    if (out_capacity <= GZIP_MIN_OVERHEAD)
        return 0;

    writeGzipHeader(out_next, level);
    out_next += GZIP_MIN_HEADER_SIZE;

    const size_t deflate_size = compressor.compress(in, in_size, out_next, out_capacity - GZIP_MIN_OVERHEAD);
    if (deflate_size == 0)
        return 0;
    out_next += deflate_size;

    storeLE32(out_next, crc32(0, in, in_size));
    storeLE32(out_next + 4, static_cast<UInt32>(in_size));
    out_next += GZIP_FOOTER_SIZE;
    return out_next - static_cast<UInt8 *>(out);
}

Result decompress(
    Decompressor & decompressor, Format format, const void * in, size_t in_size, void * out, size_t out_capacity,
    size_t * in_used, size_t * out_used)
{
    const UInt8 * const in_begin = static_cast<const UInt8 *>(in);
    const UInt8 * in_next = in_begin;
    const UInt8 * const in_end = in_begin + in_size;
    size_t footer_size = 0;

    if (format == Format::Zlib)
    {
        if (in_size < ZLIB_MIN_OVERHEAD)
            return Result::BadData;

        const UInt32 header = loadBE16(in_next);
        in_next += ZLIB_HEADER_SIZE;

        /// The check bits, the compression method, the size of the window, and no preset dictionary.
        if (header % 31 != 0 || ((header >> 8) & 0xF) != ZLIB_CM_DEFLATE || (header >> 12) > ZLIB_CINFO_32K_WINDOW || ((header >> 5) & 1))
            return Result::BadData;

        footer_size = ZLIB_FOOTER_SIZE;
    }
    else if (format == Format::Gzip)
    {
        if (in_size < GZIP_MIN_OVERHEAD)
            return Result::BadData;

        if (in_next[0] != GZIP_ID1 || in_next[1] != GZIP_ID2 || in_next[2] != GZIP_CM_DEFLATE)
            return Result::BadData;
        const UInt8 flags = in_next[3];
        in_next += GZIP_MIN_HEADER_SIZE;

        if (flags & GZIP_FRESERVED)
            return Result::BadData;

        /// The optional fields: every one of them must leave room for the footer.
        if (flags & GZIP_FEXTRA)
        {
            const UInt32 extra_len = loadLE16(in_next);
            in_next += 2;
            if (static_cast<size_t>(in_end - in_next) < extra_len + GZIP_FOOTER_SIZE)
                return Result::BadData;
            in_next += extra_len;
        }
        if (flags & GZIP_FNAME)
        {
            /// The string ends with a zero byte. There are at least the bytes of the footer here.
            while (in_next != in_end)
            {
                const UInt8 byte = *in_next;
                ++in_next;
                if (byte == 0)
                    break;
            }
            if (static_cast<size_t>(in_end - in_next) < GZIP_FOOTER_SIZE)
                return Result::BadData;
        }
        if (flags & GZIP_FCOMMENT)
        {
            /// The string ends with a zero byte. There are at least the bytes of the footer here.
            while (in_next != in_end)
            {
                const UInt8 byte = *in_next;
                ++in_next;
                if (byte == 0)
                    break;
            }
            if (static_cast<size_t>(in_end - in_next) < GZIP_FOOTER_SIZE)
                return Result::BadData;
        }
        if (flags & GZIP_FHCRC)
        {
            /// The lower 16 bits of CRC-32 of the header up to this field. zlib checks it as well.
            if (loadLE16(in_next) != (crc32(0, in_begin, in_next - in_begin) & 0xFFFF))
                return Result::BadData;
            in_next += 2;
            if (static_cast<size_t>(in_end - in_next) < GZIP_FOOTER_SIZE)
                return Result::BadData;
        }

        footer_size = GZIP_FOOTER_SIZE;
    }

    size_t deflate_in_used = 0;
    size_t deflate_out_used = 0;
    decompressor.reset();
    const DecompressStatus status = decompressor.decompress(
        in_next, in_end - in_next - footer_size, true, static_cast<UInt8 *>(out), out_capacity, 0, deflate_in_used, deflate_out_used);

    if (status == DecompressStatus::NeedOutput)
        return Result::InsufficientSpace;
    if (status != DecompressStatus::Success)
        return Result::BadData;

    if (out_used)
        *out_used = deflate_out_used;
    else if (deflate_out_used != out_capacity)
        return Result::ShortOutput;

    in_next += deflate_in_used;

    if (format == Format::Zlib)
    {
        if (adler32(1, out, deflate_out_used) != loadBE32(in_next))
            return Result::BadData;
    }
    else if (format == Format::Gzip)
    {
        if (crc32(0, out, deflate_out_used) != loadLE32(in_next) || static_cast<UInt32>(deflate_out_used) != loadLE32(in_next + 4))
            return Result::BadData;
    }
    in_next += footer_size;

    if (in_used)
        *in_used = in_next - in_begin;
    return Result::Success;
}

}
