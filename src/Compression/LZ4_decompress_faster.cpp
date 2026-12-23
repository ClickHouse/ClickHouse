#include <Compression/LZ4_decompress_faster.h>

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <cstring>


namespace LZ4
{

namespace
{

/** The format of a block is a list of sequences. A sequence is:
  * - a token: the number of literals in the high 4 bits, the length of the match minus 4 in the low 4 bits;
  * - if the number of literals is 15: more bytes of it, every one is added, the last one is not 255;
  * - the literals;
  * - the offset of the match, 2 bytes, little endian: the match is a copy of the bytes that are
  *   `offset` bytes before the current end of the output; it can overlap its own result;
  * - if the length in the token is 15: more bytes of it, in the same way.
  * The last sequence ends after its literals.
  *
  * What the decoder is built around (the choices were made by measurements on Graviton 4, the numbers are cycles there;
  * for a Xeon 8488C see the end of this comment):
  *
  * 1. The time of a short sequence is the time from one token to the next one: the load of the token (4),
  *    the shift for the number of literals (1), the address of the next token (1 or more).
  *    Nothing else has to wait, so everything else is done in parallel. So the address of the next token
  *    is formed by its load, from a base that is ready in advance (see `loadNextToken`): 5 cycles instead of 6 to 8.
  *
  * 2. A branch that is taken in 5 to 20% of the sequences without a pattern costs more than the code under it.
  *    So there is no branch on `offset < 16`: the first 16 bytes of every match go through a byte shuffle,
  *    that is the identity for the offsets from 16. And the branches on the lengths are only for what
  *    the format itself makes different: 15 in the token.
  *
  * 3. The copies are in pieces of 16 bytes, and a short match is one piece of 16 bytes. A load that takes
  *    a part of its bytes from a store that is not yet in the cache waits for the store (about 10 cycles),
  *    and the stores of the previous sequences are still on the way. The more of the pieces that are loaded
  *    and stored without a need, and the wider they are, the more often it happens.
  *
  * 4. A long match with an offset less than 32 is the repetition of a short period. It is written
  *    from registers, without loads: a load of what was just stored would wait for the store every time.
  *
  * There is one implementation for all data: it was faster than every one of the three variants
  * that were here before (and that were chosen by measurements at run time) on every data set it was compared on.
  * On the blocks made by the lz4 library from five tables (hits, amazon_reviews, ontime, noaa, bluesky) it takes
  * 1.23 to 2.0 times less cycles than they did on Graviton 4, 1.4 to 1.9 times less on a Xeon 8488C,
  * and 1.4 to 1.7 times less time on an EPYC 7R13 (against their best time over all the runs: the choice
  * at run time did not always end on the same variant, and on one of the tables the time differed by 40%).
  * Two of the choices were measured on x86-64 as well: with a branch instead of the byte shuffle (2) the decoder
  * takes 9% more time on these blocks on the Xeon and 4% more on the EPYC, and without the base that is ready
  * in advance (1), 1% more on the Xeon and 7% more on the EPYC.
  */

/// The target has an instruction for a shuffle of 16 bytes by a mask from a register (`tbl` of NEON, `pshufb` of SSSE3).
/// Otherwise the shuffle is compiled to a code that moves byte after byte,
/// and it is used only for the matches with `offset < 16`, under a branch.
#if defined(__aarch64__) || defined(__SSSE3__)
constexpr bool has_byte_shuffle = true;
#else
constexpr bool has_byte_shuffle = false;
#endif

/// The number of bytes of a long run of literals or of a long match that are copied before the check of the length.
/// With 32 instead, the data with many long matches was 4% slower.
constexpr size_t LONG_COPY_WITHOUT_CHECK = 64;

/// For a match with `offset < 16`, the bytes of the match are the `offset` bytes before it, repeated.
/// `masks[offset]` makes the first 16 bytes of the match out of the 16 bytes at its source
/// (of which only the first `offset` are meaningful). The row 16 is the identity, for all offsets from 16.
/// `steps[offset]` is the largest multiple of `offset` that is not greater than 16:
/// the same 16 bytes continue the match this far ahead.
struct RepeatTables
{
    alignas(16) UInt8 masks[17][16];
    UInt8 steps[16];
};

constexpr RepeatTables repeat_tables = []
{
    RepeatTables res{};
    for (size_t offset = 1; offset < 16; ++offset)
    {
        for (size_t i = 0; i < 16; ++i)
            res.masks[offset][i] = static_cast<UInt8>(i % offset);
        res.steps[offset] = static_cast<UInt8>(16 / offset * offset);
    }
    for (size_t i = 0; i < 16; ++i)
        res.masks[16][i] = static_cast<UInt8>(i);
    return res;
}();


/// A piece of 16 bytes in a vector register.
using Block16 = unsigned char __attribute__((vector_size(16)));

ALWAYS_INLINE Block16 load16(const UInt8 * from)
{
    Block16 res;
    memcpy(&res, from, 16);
    return res;
}

ALWAYS_INLINE void store16(UInt8 * to, Block16 block)
{
    memcpy(to, &block, 16);
}

/// The byte `i` of the result is the byte `mask[i]` of the block.
/// It is compiled to the instruction of the platform and one more, that clears the high bits of the bytes of the mask
/// (up to 0.8% of the time). The intrinsics would save it, but this is one code for all platforms,
/// and MSan knows exactly which bytes of the block get into the result.
ALWAYS_INLINE Block16 shuffle(Block16 block, const UInt8 * mask)
{
    return __builtin_shufflevector(block, load16(mask));
}


/// Returns `base[index]`.
///
/// It is used for the token of the next sequence: `base` is the place of the current token plus 3
/// (the token and the offset), `index` is the number of literals. The compiler also needs the sum
/// of the place and of the number of literals for the offset, and it would load the token from this sum
/// plus a constant: then the addition is between the two tokens, and a sequence takes one cycle more
/// (measured: 5 to 14% of the time of decompression, the most on the data with short sequences).
/// When the compiler does not know what the two values are, it gives them to the load as they are,
/// and the load adds them by itself. The empty `asm` generates no instructions.
///
/// After the last literals of a block there is no next token, and the byte is taken from the padding.
/// It is not used then. But MSan checks everything that is given to an `asm`, so it is not done under MSan.
ALWAYS_INLINE size_t loadNextToken(const UInt8 * base, size_t index)
{
#if !defined(MEMORY_SANITIZER)
    __asm__("" : "+r"(base));
    size_t res = base[index];
    __asm__("" : "+r"(res));
    return res;
#else
    return base[index];
#endif
}


/// Adds the bytes that continue a length of 15 in the token.
/// Returns false if the block ends before the end of the length.
ALWAYS_INLINE bool readLongLength(const UInt8 *& ip, const UInt8 * const ip_end, size_t & length)
{
    size_t byte = 0;
    do
    {
        if (unlikely(ip >= ip_end))
            return false;
        byte = *ip;
        ++ip;
        length += byte;
    } while (byte == 255);
    return true;
}

}


bool decompress(const char * const source, char * const dest, size_t source_size, size_t dest_size)
{
    if (dest_size == 0)
        return true;

    const UInt8 * ip = reinterpret_cast<const UInt8 *>(source);
    const UInt8 * const ip_end = ip + source_size;
    UInt8 * op = reinterpret_cast<UInt8 *>(dest);
    UInt8 * const op_begin = op;
    UInt8 * const op_end = op + dest_size;

    /// There is nothing to decompress from, but the caller expects `dest_size` bytes.
    if (unlikely(ip >= ip_end))
        return false;

    /// The last place where a match can start: its offset and one more byte have to be inside the block.
    /// In a block of less than three bytes there is no such place.
    const UInt8 * const ip_match_limit = source_size >= 3 ? ip_end - 3 : ip;

    size_t token = *ip;

    while (true)
    {
        /// Here `ip` is at a token inside the block, and the token is already loaded.
        /// `op` can be after `op_end` (by less than 16 bytes) if the previous match was too long:
        /// it is found below, when the literals are added.

        size_t length = token >> 4;
        size_t next_token = 0;

        if (likely(length != 15))
        {
            /// Up to 14 literals. The 16 bytes are inside the source and its padding, because `ip < ip_end`.
            store16(op, load16(ip + 1));

            /// The token of the next sequence, if the match of this one has no more bytes of the length.
            /// It can be after the end of the block: then it is not used.
            next_token = loadNextToken(ip + 3, length);
            ip += 1 + length;
        }
        else
        {
            /// A long run of literals. Most of them have one more byte of the length.
            ++ip;
            if (unlikely(ip >= ip_end))
                return false;

            const size_t extra = *ip;
            const UInt8 * const next_token_base = ip + 18;
            ++ip;

            bool many_bytes_of_length = false;
            if (likely(extra != 255))
            {
                length += extra;
            }
            else
            {
                length += 255;
                if (unlikely(!readLongLength(ip, ip_end, length)))
                    return false;
                many_bytes_of_length = true;
            }

            /// The literals have to be inside the source and to fit into the destination. `op` can be after `op_end` here.
            if (unlikely(op >= op_end || length > static_cast<size_t>(op_end - op) || length > static_cast<size_t>(ip_end - ip)))
                return false;

            /// The token of the next sequence. Only now it is known that it is not far after the end of the block.
            /// The address does not wait for `length`: it is the place of the byte of the length plus this byte.
            next_token = many_bytes_of_length ? ip[length + 2] : loadNextToken(next_token_base, extra);

            /// The first pieces are copied before the check of the length: up to 49 bytes after the end of the literals
            /// are read and written. Then up to 31 bytes.
            static_assert(LONG_COPY_WITHOUT_CHECK == 64);
            store16(op, load16(ip));
            store16(op + 16, load16(ip + 16));
            store16(op + 32, load16(ip + 32));
            store16(op + 48, load16(ip + 48));
            if (unlikely(length > LONG_COPY_WITHOUT_CHECK))
            {
                size_t pos = LONG_COPY_WITHOUT_CHECK;
                /// Unrolled, it takes registers from the rest of the loop, and some of its values go to the stack.
#pragma clang loop unroll(disable)
                do
                {
                    store16(op + pos, load16(ip + pos));
                    store16(op + pos + 16, load16(ip + pos + 16));
                    pos += 32;
                } while (pos < length);
            }

            ip += length;
        }

        op += length;

        /// The end of the output: the block has to end here. Or the previous match was too long.
        if (unlikely(op >= op_end))
            break;

        /// The offset and at least one more byte, the next token or a byte of the length of the match,
        /// have to be inside the block: a block cannot end with a match. Nothing after the end of the block
        /// is used for a decision or for the result, although it can be read.
        if (unlikely(ip > ip_match_limit))
            return false;

        const size_t offset = unalignedLoadLittleEndian<UInt16>(ip);
        ip += 2;

        /// The offset is not zero and the match does not start before the output.
        /// (The lz4 library accepts a zero offset, and copies what was in the destination.)
        if (unlikely(offset == 0))
            return false;
        if (unlikely(offset > static_cast<size_t>(op - op_begin)))
            return false;

        const UInt8 * match = op - offset;
        length = token & 15;

        if (likely(length <= 12))
        {
            /// A match of 4 to 16 bytes: one piece of 16 bytes.
            /// It is written inside the destination and its padding, because `op < op_end`.
            /// If the match goes after the end of the output, it is found when the next literals are added.
            if (has_byte_shuffle)
                store16(op, shuffle(load16(match), repeat_tables.masks[offset < 16 ? offset : 16]));
            else if (likely(offset >= 16))
                store16(op, load16(match));
            else
                store16(op, shuffle(load16(match), repeat_tables.masks[offset]));

            op += length + 4;
            token = next_token;
            continue;
        }

        /// A match of 17 bytes or more.

        /// 15 in the token is not predictable, so one more byte of the length is added without a branch.
        /// It is inside the block: see `ip_match_limit`. Only 15 and 255 give the sum of 270: one comparison.
        const size_t extra = *ip;
        const ssize_t has_extra = length == 15;
        if (unlikely(length + extra == 15 + 255))
        {
            if (unlikely(!readLongLength(ip, ip_end, length)))
                return false;
        }
        else
        {
            length += extra & static_cast<size_t>(-has_extra);
            ip += has_extra;
        }
        length += 4;

        /// Here `op < op_end`.
        if (unlikely(length > static_cast<size_t>(op_end - op)))
            return false;

        UInt8 * const copy_end = op + length;

        if (likely(offset >= 32))
        {
            /// The first 32 bytes of the match are before `op`. Every other load is after the stores of the previous pieces,
            /// so it is also correct for the offsets less than 64.
            const Block16 first = load16(match);
            const Block16 second = load16(match + 16);
            store16(op, first);
            store16(op + 16, second);
            if (likely(length <= LONG_COPY_WITHOUT_CHECK))
            {
                /// Load nothing past the end of the match: with `offset < 64` such a load can wait for the stores above.
                /// The pieces at `length / 2` and `length - 16` cover the bytes after the first 32. Up to 15 bytes after
                /// the end of the match are written.
                const size_t third = length / 2;
                store16(op + third, load16(match + third));
                store16(op + length - 16, load16(match + length - 16));
            }
            else
            {
                /// Up to 31 bytes after the end of the match are written.
                store16(op + 32, load16(match + 32));
                store16(op + 48, load16(match + 48));
                op += LONG_COPY_WITHOUT_CHECK;
                match += LONG_COPY_WITHOUT_CHECK;
                do
                {
                    store16(op, load16(match));
                    store16(op + 16, load16(match + 16));
                    op += 32;
                    match += 32;
                } while (op < copy_end);
            }
        }
        else if (offset >= 16)
        {
            /// A period of 16 to 31 bytes: it is in two registers (the bytes of the second one after the period
            /// do not matter), and it is written again and again, every time `offset` bytes ahead.
            /// Up to 31 bytes after the end of the match are written.
            const Block16 first = load16(match);
            const Block16 second = load16(match + 16);
            do
            {
                store16(op, first);
                store16(op + 16, second);
                op += offset;
            } while (op < copy_end);
        }
        else
        {
            /// A period of 1 to 15 bytes: 16 bytes of its repetition are in a register.
            /// Up to 31 bytes after the end of the match are written.
            const Block16 pattern = shuffle(load16(match), repeat_tables.masks[offset]);
            const size_t step = repeat_tables.steps[offset];
            do
            {
                store16(op, pattern);
                store16(op + step, pattern);
                op += 2 * step;
            } while (op < copy_end);
        }

        op = copy_end;

        if (unlikely(ip >= ip_end))
            return false;
        token = *ip;
    }

    /// The output is complete. The block is correct if nothing is written after the end of the output
    /// and the literals of the last sequence are inside the block.
    ///
    /// The bytes of the block after these literals are not looked at. A compressor does not leave any,
    /// and the lz4 library rejects such a block, but the decoder that was here before accepted it
    /// (in every one of its variants), and a block that was read once has to remain readable.
    return op == op_end && ip <= ip_end;
}

}
