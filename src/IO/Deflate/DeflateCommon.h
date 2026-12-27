#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <bit>


/// Definitions of the DEFLATE format (RFC 1951) that are common to the compressor and the decompressor.
namespace DB::Deflate
{

inline constexpr UInt32 BLOCKTYPE_UNCOMPRESSED = 0;
inline constexpr UInt32 BLOCKTYPE_STATIC_HUFFMAN = 1;
inline constexpr UInt32 BLOCKTYPE_DYNAMIC_HUFFMAN = 2;

inline constexpr UInt32 MIN_MATCH_LEN = 3;
inline constexpr UInt32 MAX_MATCH_LEN = 258;
inline constexpr UInt32 MAX_MATCH_OFFSET = 32768;
inline constexpr UInt32 WINDOW_ORDER = 15;

/// The three alphabets: the code lengths of the other two ("precode"), literals with match lengths, and match offsets.
inline constexpr UInt32 NUM_PRECODE_SYMS = 19;
inline constexpr UInt32 NUM_LITLEN_SYMS = 288;
inline constexpr UInt32 NUM_OFFSET_SYMS = 32;
inline constexpr UInt32 MAX_NUM_SYMS = 288;

/// The number of symbols that a valid stream can actually use: the last two of each alphabet are reserved.
inline constexpr UInt32 NUM_VALID_LITLEN_SYMS = 286;
inline constexpr UInt32 NUM_VALID_OFFSET_SYMS = 30;

inline constexpr UInt32 NUM_LITERALS = 256;
inline constexpr UInt32 END_OF_BLOCK = 256;
inline constexpr UInt32 FIRST_LEN_SYM = 257;
inline constexpr UInt32 NUM_LEN_SYMS = 29;

inline constexpr UInt32 MAX_PRE_CODEWORD_LEN = 7;
inline constexpr UInt32 MAX_LITLEN_CODEWORD_LEN = 15;
inline constexpr UInt32 MAX_OFFSET_CODEWORD_LEN = 15;
inline constexpr UInt32 MAX_CODEWORD_LEN = 15;

/// The run-length codes of the code lengths may overrun the end of the array by this many elements.
inline constexpr UInt32 MAX_LENS_OVERRUN = 137;

inline constexpr UInt32 MAX_EXTRA_LENGTH_BITS = 5;
inline constexpr UInt32 MAX_EXTRA_OFFSET_BITS = 13;

/// The largest size of an uncompressed ("stored") block.
inline constexpr UInt32 MAX_STORED_BLOCK_SIZE = 65535;

/// The order in which the code lengths of the precode are stored.
inline constexpr UInt8 PRECODE_LENS_PERMUTATION[NUM_PRECODE_SYMS] = {16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15};

/// The first match length of every length symbol, and the number of the extra bits that follow its codeword.
inline constexpr UInt16 LENGTH_BASE[NUM_LEN_SYMS] =
{
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131, 163, 195, 227, 258,
};

inline constexpr UInt8 LENGTH_EXTRA_BITS[NUM_LEN_SYMS] =
{
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
};

/// The same for the offset symbols.
inline constexpr UInt16 OFFSET_BASE[NUM_VALID_OFFSET_SYMS] =
{
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
};

inline constexpr UInt8 OFFSET_EXTRA_BITS[NUM_VALID_OFFSET_SYMS] =
{
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13, 13,
};

/// The code lengths of the static Huffman codes (RFC 1951, section 3.2.6).
constexpr UInt8 staticLitlenCodewordLength(UInt32 sym)
{
    return sym < 144 ? 8 : (sym < 256 ? 9 : (sym < 280 ? 7 : 8));
}

inline constexpr UInt8 STATIC_OFFSET_CODEWORD_LEN = 5;

ALWAYS_INLINE inline UInt64 loadLE64(const void * p) { return unalignedLoadLittleEndian<UInt64>(p); }
ALWAYS_INLINE inline UInt32 loadLE32(const void * p) { return unalignedLoadLittleEndian<UInt32>(p); }
ALWAYS_INLINE inline UInt16 loadLE16(const void * p) { return unalignedLoadLittleEndian<UInt16>(p); }
ALWAYS_INLINE inline void storeLE64(void * p, UInt64 v) { unalignedStoreLittleEndian<UInt64>(p, v); }
ALWAYS_INLINE inline void storeLE32(void * p, UInt32 v) { unalignedStoreLittleEndian<UInt32>(p, v); }
ALWAYS_INLINE inline void storeLE16(void * p, UInt16 v) { unalignedStoreLittleEndian<UInt16>(p, v); }

}
