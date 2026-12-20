#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <bit>
#include <cstddef>

/// The vector code can be switched off to test the portable code on the platforms that have the vector code.
#if !defined(BZIP2_DISABLE_VECTOR_CODE)
#    if defined(__SSSE3__)
#        include <tmmintrin.h>
#        define BZIP2_USE_SSSE3 1
#    elif defined(__aarch64__) && defined(__ARM_NEON)
#        include <arm_neon.h>
#        define BZIP2_USE_NEON 1
#    endif
#endif


/// Definitions of the bzip2 format that are common to the encoder and the decoder.
namespace DB::Bzip2
{

/// The size of a block before the BWT is at most `level * BLOCK_SIZE_UNIT`.
inline constexpr UInt32 BLOCK_SIZE_UNIT = 100000;
inline constexpr UInt32 MAX_BLOCK_SIZE = 9 * BLOCK_SIZE_UNIT;

/// The encoder ends a block when it has this many bytes less than the limit:
/// a run of equal bytes that is being collected adds up to five bytes, and libbzip2 has a margin on top of that.
inline constexpr UInt32 BLOCK_SIZE_MARGIN = 19;

/// The symbols of the Huffman codes: two symbols for the lengths of the runs of zeros,
/// the positions from 1 to 255 in the move-to-front list, and the end of the block.
inline constexpr UInt32 MAX_ALPHABET_SIZE = 258;
inline constexpr UInt32 RUN_A = 0;
inline constexpr UInt32 RUN_B = 1;

/// The decoder accepts the codes of up to 20 bits. The encoder writes the codes of up to 17 bits, as libbzip2 does since 1.0.3.
inline constexpr UInt32 MAX_CODE_LENGTH = 20;
inline constexpr UInt32 MAX_ENCODED_CODE_LENGTH = 17;

/// The symbols are split into groups of 50, every group has its own choice of one of up to six code tables.
inline constexpr UInt32 MIN_TABLES = 2;
inline constexpr UInt32 MAX_TABLES = 6;
inline constexpr UInt32 GROUP_SIZE = 50;
inline constexpr UInt32 MAX_SELECTORS = 2 + MAX_BLOCK_SIZE / GROUP_SIZE;

/// The numbers that start a block and the end of a stream: the digits of pi and of the square root of pi.
inline constexpr UInt8 BLOCK_MAGIC[6] = {0x31, 0x41, 0x59, 0x26, 0x53, 0x59};
inline constexpr UInt8 STREAM_END_MAGIC[6] = {0x17, 0x72, 0x45, 0x38, 0x50, 0x90};

/// After four equal bytes, the next byte of a block is the number of the repetitions that follow, up to 251.
inline constexpr UInt32 RUN_THRESHOLD = 4;
inline constexpr UInt32 MAX_RUN_LENGTH = 255;

ALWAYS_INLINE inline UInt64 loadBE64(const void * p) { return unalignedLoadBigEndian<UInt64>(p); }
ALWAYS_INLINE inline void storeBE64(void * p, UInt64 v) { unalignedStoreBigEndian<UInt64>(p, v); }

/** The checksum of bzip2 is CRC-32 with the same polynomial as in zlib, but it takes the bits of every byte
  * starting from the highest one. So it is the checksum of zlib of the data with the reversed order of bits in every byte,
  * with the reversed order of bits in the result, and this is how it is calculated: see `IO/Deflate/Checksums.h`.
  *
  * The state starts with zero and is the checksum of zlib of the reversed data.
  */
UInt32 updateCRC(UInt32 state, const UInt8 * data, size_t size);

/// The checksum as it is written to the stream.
ALWAYS_INLINE inline UInt32 finalizeCRC(UInt32 state) { return __builtin_bitreverse32(state); }

/// The checksum of a stream is made of the checksums of its blocks.
ALWAYS_INLINE inline UInt32 combineCRC(UInt32 combined, UInt32 block_crc) { return ((combined << 1) | (combined >> 31)) ^ block_crc; }

/// The masks for the instruction that shuffles the first 16 bytes of the move-to-front list to move a byte to the front.
struct MoveToFrontMasks
{
    alignas(16) uint8_t masks[16][16];
};

constexpr MoveToFrontMasks makeMoveToFrontMasks()
{
    MoveToFrontMasks res{};
    for (size_t pos = 0; pos < 16; ++pos)
        for (size_t i = 0; i < 16; ++i)
            res.masks[pos][i] = static_cast<uint8_t>(i == 0 ? pos : (i <= pos ? i - 1 : i));
    return res;
}

[[maybe_unused]] inline constexpr MoveToFrontMasks MOVE_TO_FRONT_MASKS = makeMoveToFrontMasks();

/** The oldest versions of bzip2 flipped the lowest bit of some bytes of a block at pseudo-random positions,
  * to protect its sorting algorithm from repetitive data, and marked such blocks in the header.
  * The decoder still has to undo it. This is the table of the distances between the flipped bytes.
  */
extern const UInt16 RANDOMIZATION_TABLE[512];

}
