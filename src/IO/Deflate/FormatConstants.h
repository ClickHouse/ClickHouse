#pragma once

#include <IO/Deflate/DeflateCommon.h>


/// The constants of the zlib (RFC 1950) and gzip (RFC 1952) containers.
namespace DB::Deflate
{

inline constexpr UInt32 ZLIB_HEADER_SIZE = 2;
inline constexpr UInt32 ZLIB_FOOTER_SIZE = 4;
inline constexpr UInt32 ZLIB_MIN_OVERHEAD = ZLIB_HEADER_SIZE + ZLIB_FOOTER_SIZE;
/// The size of a preset dictionary identifier (Adler-32 of the dictionary) after the header.
inline constexpr UInt32 ZLIB_DICTID_SIZE = 4;

inline constexpr UInt32 ZLIB_CM_DEFLATE = 8;
inline constexpr UInt32 ZLIB_CINFO_32K_WINDOW = 7;
inline constexpr UInt32 ZLIB_PRESET_DICT_FLAG = 0x20;

inline constexpr UInt8 GZIP_ID1 = 0x1F;
inline constexpr UInt8 GZIP_ID2 = 0x8B;
inline constexpr UInt8 GZIP_CM_DEFLATE = 8;

inline constexpr UInt8 GZIP_FTEXT = 0x01;
inline constexpr UInt8 GZIP_FHCRC = 0x02;
inline constexpr UInt8 GZIP_FEXTRA = 0x04;
inline constexpr UInt8 GZIP_FNAME = 0x08;
inline constexpr UInt8 GZIP_FCOMMENT = 0x10;
inline constexpr UInt8 GZIP_FRESERVED = 0xE0;

inline constexpr UInt8 GZIP_XFL_SLOWEST_COMPRESSION = 0x02;
inline constexpr UInt8 GZIP_XFL_FASTEST_COMPRESSION = 0x04;
inline constexpr UInt8 GZIP_OS_UNKNOWN = 255;

inline constexpr UInt32 GZIP_MIN_HEADER_SIZE = 10;
inline constexpr UInt32 GZIP_FOOTER_SIZE = 8;
inline constexpr UInt32 GZIP_MIN_OVERHEAD = GZIP_MIN_HEADER_SIZE + GZIP_FOOTER_SIZE;

ALWAYS_INLINE inline UInt16 loadBE16(const void * p) { return unalignedLoadBigEndian<UInt16>(p); }
ALWAYS_INLINE inline UInt32 loadBE32(const void * p) { return unalignedLoadBigEndian<UInt32>(p); }
ALWAYS_INLINE inline void storeBE16(void * p, UInt16 v) { unalignedStoreBigEndian<UInt16>(p, v); }
ALWAYS_INLINE inline void storeBE32(void * p, UInt32 v) { unalignedStoreBigEndian<UInt32>(p, v); }

/// The two bytes of the zlib header for a window of 32 KiB, with a hint about the compression level
/// (the levels are from 0 to 12, as in `Compressor`).
constexpr UInt16 makeZlibHeader(int level)
{
    UInt32 level_hint = 0;
    if (level < 2)
        level_hint = 0;
    else if (level < 6)
        level_hint = 1;
    else if (level < 8)
        level_hint = 2;
    else
        level_hint = 3;

    UInt32 header = (ZLIB_CM_DEFLATE << 8) | (ZLIB_CINFO_32K_WINDOW << 12) | (level_hint << 6);
    header |= 31 - (header % 31);
    return static_cast<UInt16>(header);
}

/// The minimal gzip header (ten bytes): no optional fields, no modification time, unknown operating system.
inline void writeGzipHeader(UInt8 * out, int level)
{
    out[0] = GZIP_ID1;
    out[1] = GZIP_ID2;
    out[2] = GZIP_CM_DEFLATE;
    out[3] = 0;
    storeLE32(out + 4, 0);
    out[8] = level < 2 ? GZIP_XFL_FASTEST_COMPRESSION : (level >= 8 ? GZIP_XFL_SLOWEST_COMPRESSION : 0);
    out[9] = GZIP_OS_UNKNOWN;
}

}
