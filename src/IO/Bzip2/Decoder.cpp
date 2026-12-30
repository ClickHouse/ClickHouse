#include <IO/Bzip2/Bzip2.h>
#include <IO/Bzip2/Bzip2Common.h>

#include <base/simd.h>
#include <base/simd_intrinsics.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>


/** The decoder of bzip2.
  *
  * A block is decoded in these steps:
  * 1. The header: the checksum, the row of the original string, the set of the bytes that are used,
  *    the choice of a code table for every group of 50 symbols, the lengths of the codes.
  * 2. The symbols are decoded with the Huffman codes and expanded to the last column of the sorted matrix of the BWT:
  *    a symbol is either a part of the length of a run of the byte at the front of the move-to-front list,
  *    or a position in this list.
  * 3. The inverse BWT gives the bytes of the block.
  * 4. The runs of equal bytes are expanded while the block is copied to the output, and the checksum is calculated.
  *
  * The header and the last bytes of every portion of the input are read by a state machine that can stop at any bit,
  * exactly as libbzip2 does, so the errors are found at the same places. The bulk of the symbols is decoded
  * by a loop that needs a margin of the input and never stops in the middle.
  */
namespace DB::Bzip2
{

namespace
{

/// The largest number of the leading bits of a code that are looked up in a table.
constexpr UInt32 MAX_FAST_BITS = 10;
/// For the blocks with less than this number of groups, filling the larger tables takes more time than decoding.
constexpr UInt32 MIN_FAST_BITS = 6;
constexpr UInt32 MIN_SELECTORS_FOR_MAX_FAST_BITS = 40;

/// The loop that decodes a group of symbols at once needs this many bytes of input:
/// 50 symbols of up to 21 bits, and 8 bytes that are loaded at once, twice.
constexpr size_t FAST_INPUT_MARGIN = 160;

/// After this many symbols of a run, its length is larger than any block. The same limit as in libbzip2.
constexpr UInt32 MAX_RUN_SYMBOLS = 21;

/** The inverse BWT.
  *
  * The last column of the sorted matrix (`L`) is what was decoded, the first column (`F`) is the same bytes sorted.
  * The row of the rotation that starts one byte later than the rotation of the row `r` is found by the position
  * of the byte `F[r]` among the equal bytes: it has the same position among the equal bytes of `L`.
  * So an array of the rows in the order of `F` is a linked list of all bytes of the block in the order of the text.
  * Every element has the number of the next row and the byte.
  *
  * Following the list is a sequence of dependent accesses to random places of the memory, a few megabytes large,
  * and its speed is bound by the latency of the cache, not by the amount of work. But only the order is unknown:
  * the list can be followed from many rows at once, and every walk is a contiguous part of the text
  * that ends where another walk has started. The walks are independent, so the processor does them in parallel.
  * The rows to start from are the row of the beginning of the text and every 512th row: these are arbitrary places
  * of the text, the lengths of the parts differ, and a walk that has ended is replaced with the next one
  * to keep the same number of them going. Then the parts are put together in the order of the text.
  *
  * If the data is corrupted, the list can consist of several cycles. libbzip2 makes as many steps as the size
  * of the block from the start, and so does the last step here: it follows the parts in a circle.
  */
constexpr UInt32 LINK_SHIFT = 12;
constexpr UInt32 START_FLAG = 1U << 8;
constexpr UInt32 START_ROW_SHIFT = 9;
/// The number of the walks at once and the number of steps that all of them make before the bookkeeping.
constexpr size_t WALK_LANES = 32;
constexpr size_t WALK_STEPS = 32;
constexpr UInt32 NO_STREAM = ~0U;
constexpr UInt32 NO_SLOT = ~0U;

/// The offset of the first place in 16 bytes where four equal bytes start, or 16 if there is none.
/// It reads 19 bytes.
ALWAYS_INLINE inline UInt32 findRunStart(const uint8_t * p)
{
#if defined(BZIP2_USE_SSSE3)
    const __m128i v0 = _mm_loadu_si128(reinterpret_cast<const __m128i *>(p));
    const __m128i v1 = _mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 1));
    const __m128i v2 = _mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 2));
    const __m128i v3 = _mm_loadu_si128(reinterpret_cast<const __m128i *>(p + 3));
    const __m128i eq = _mm_and_si128(_mm_and_si128(_mm_cmpeq_epi8(v0, v1), _mm_cmpeq_epi8(v1, v2)), _mm_cmpeq_epi8(v2, v3));
    return static_cast<UInt32>(std::countr_zero(static_cast<UInt32>(_mm_movemask_epi8(eq)) | 0x10000U));
#elif defined(BZIP2_USE_NEON)
    const uint8x16_t v0 = vld1q_u8(p);
    const uint8x16_t v1 = vld1q_u8(p + 1);
    const uint8x16_t v2 = vld1q_u8(p + 2);
    const uint8x16_t v3 = vld1q_u8(p + 3);
    const uint8x16_t eq = vandq_u8(vandq_u8(vceqq_u8(v0, v1), vceqq_u8(v1, v2)), vceqq_u8(v2, v3));
    /// Four bits for every byte.
    const UInt64 mask = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(eq), 4)), 0);
    return mask ? static_cast<UInt32>(std::countr_zero(mask)) >> 2 : 16;
#else
    for (UInt32 half = 0; half < 2; ++half)
    {
        const uint8_t * q = p + 8 * half;
        const UInt64 a = unalignedLoadLittleEndian<UInt64>(q) ^ unalignedLoadLittleEndian<UInt64>(q + 1);
        const UInt64 b = unalignedLoadLittleEndian<UInt64>(q + 1) ^ unalignedLoadLittleEndian<UInt64>(q + 2);
        const UInt64 c = unalignedLoadLittleEndian<UInt64>(q + 2) ^ unalignedLoadLittleEndian<UInt64>(q + 3);
        /// A byte of the result has the high bit set if and only if the byte of the argument is not zero.
        const UInt64 nonzero = a | b | c;
        const UInt64 low = 0x7F7F7F7F7F7F7F7FULL;
        const UInt64 zero = ~(((nonzero & low) + low) | nonzero | low);
        if (zero)
            return 8 * half + (static_cast<UInt32>(std::countr_zero(zero)) >> 3);
    }
    return 16;
#endif
}

#if defined(BZIP2_USE_SSSE3) || defined(BZIP2_USE_NEON)

/// 256 bytes of ones and then zeros: the 16 bytes at the offset `255 - pos + i` are the mask of the bytes of the list
/// from `i` that are not after `pos`.
struct MoveToFrontShiftMasks
{
    alignas(64) uint8_t masks[512];
};

constexpr MoveToFrontShiftMasks makeMoveToFrontShiftMasks()
{
    MoveToFrontShiftMasks res{};
    for (size_t i = 0; i < 256; ++i)
        res.masks[i] = 0xFF;
    return res;
}

constexpr MoveToFrontShiftMasks MOVE_TO_FRONT_SHIFT_MASKS = makeMoveToFrontShiftMasks();

/** Moves the byte at the position `pos`, which is 16 or more, to the front of the move-to-front list:
  * the bytes before it are shifted by one. `front` is the first 16 bytes of the list, the memory has the rest.
  *
  * The list is processed in pieces of 16 bytes at fixed places: a piece shifted by one byte, with the last byte
  * of the previous piece put in front, is one instruction, and a mask keeps the bytes after `pos`.
  * `num_pieces` pieces after the first one are processed whatever `pos` is, so there are no branches that depend
  * on it, and every piece is read whole from where it was written whole. A `memmove` of `pos` bytes is slower:
  * it chooses the code by the size, and the list is then read across the bytes that were written just before,
  * which waits for them to leave the store buffer. A loop over the pieces up to `pos` is not faster than `memmove`,
  * because the number of its iterations is unpredictable. Most positions are small in the data that compresses well,
  * and all are equally likely in the data that does not, so there are two variants: for the first 64 bytes of the list
  * and for all of it. Measured against `memmove` on Sapphire Rapids, Zen 3, Neoverse V1 and V2: the decoding
  * of incompressible data is 1.2 to 1.6 times faster, of binary columns 1.06 to 1.27 times, and nothing changes for text.
  */
template <size_t num_pieces>
ALWAYS_INLINE inline void shiftMoveToFrontList(uint8_t * list, UInt8x16 & front, UInt32 pos, uint8_t byte)
{
    const uint8_t * const masks = MOVE_TO_FRONT_SHIFT_MASKS.masks + 255 - pos;
    UInt8x16 previous = front;
    for (size_t i = 1; i <= num_pieces; ++i)
    {
        UInt8x16 piece;
        UInt8x16 mask;
        SIMD::load(piece, list + 16 * i);
        SIMD::load(mask, masks + 16 * i);
        const UInt8x16 shifted = __builtin_shufflevector(previous, piece, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30);
        SIMD::store(list + 16 * i, UInt8x16((shifted & mask) | (piece & ~mask)));
        previous = piece;
    }
    UInt8x16 first{};
    first[0] = byte;
    front = __builtin_shufflevector(first, front, 0, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30);
}

#endif

/// The independent walks along the linked list of the inverse BWT: `N` walks, `WALK_STEPS` steps of each.
/// The elements are saved as they are, the bytes and the flags are taken from them afterwards.
template <size_t N>
ALWAYS_INLINE inline void walkLinks(const UInt32 * links, UInt32 * positions, UInt32 (*visited)[WALK_STEPS])
{
    UInt32 p[N];
    for (size_t lane = 0; lane < N; ++lane)
        p[lane] = positions[lane];

    for (size_t step = 0; step < WALK_STEPS; ++step)
    {
        for (size_t lane = 0; lane < N; ++lane)
        {
            const UInt32 element = links[p[lane]];
            visited[lane][step] = element;
            p[lane] = element >> LINK_SHIFT;
        }
    }

    for (size_t lane = 0; lane < N; ++lane)
        positions[lane] = p[lane];
}

}


struct Decoder::Impl /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) The large tables are filled before use.
{
    enum class State : UInt8
    {
        StreamMagic,
        BlockMagic,
        BlockCRC,
        Randomized,
        OriginalRow,
        UsedGroups,
        UsedBytes,
        NumTables,
        NumSelectors,
        Selectors,
        CodeLengthStart,
        CodeLengths,
        Symbols,
        Output,
        StreamCRC,
        Finished,
    };

    State state = State::StreamMagic;
    /// An error, or the end of the stream: the decoder cannot be called anymore.
    Status final_status = Status::Ok;

    /// The buffers of the current call.
    const UInt8 * in = nullptr;
    const UInt8 * in_end = nullptr;
    UInt8 * out = nullptr;
    UInt8 * out_end = nullptr;

    /// The bits that are read from the input and not used yet are the highest bits, the rest is zero.
    UInt64 bit_buffer = 0;
    UInt32 bit_count = 0;

    UInt32 max_block_size = 0;
    UInt32 combined_crc = 0;

    /// The state of reading the header of a block.
    UInt32 field_pos = 0;
    bool is_stream_end = false;
    bool randomized = false;
    bool delta_pending = false;
    UInt32 stored_block_crc = 0;
    UInt32 original_row = 0;
    UInt32 used_groups = 0;
    UInt32 num_used_bytes = 0;
    UInt32 alphabet_size = 0;
    UInt32 end_of_block = 0;
    UInt32 num_tables = 0;
    UInt32 num_selectors = 0;
    UInt32 unary_count = 0;
    UInt32 table_index = 0;
    UInt32 symbol_index = 0;
    UInt32 current_length = 0;

    /// The state of decoding the symbols.
    UInt32 group_index = 0;
    UInt32 group_remaining = 0;
    UInt32 current_table = 0;
    /// The length and the bits of the code that is being read, if the input has ended in the middle of it.
    UInt32 code_length = 0;
    UInt32 code_bits = 0;
    /// The run of the byte at the front of the list that is being read: its length so far and the number of its symbols.
    UInt32 run_length = 0;
    UInt32 run_symbols = 0;
    UInt32 fast_bits = MAX_FAST_BITS;
    UInt32 block_size = 0;

    /// The state of writing the block.
    const uint8_t * block = nullptr;
    UInt32 output_pos = 0;
    UInt32 pending_run = 0;
    UInt8 pending_byte = 0;
    UInt32 block_crc_state = 0;

    /// The bytes that are used in the block, in the increasing order.
    uint8_t used_bytes[256] = {};
    alignas(64) uint8_t move_to_front[256] = {};
    UInt32 byte_counts[256] = {};

    /// The table of every group; while the header is read, the positions in the move-to-front list of the tables.
    UInt8 selectors[MAX_SELECTORS] = {};
    UInt8 code_lengths[MAX_TABLES][MAX_ALPHABET_SIZE] = {};

    /// The canonical codes: for every length, the largest code of this length, and the difference
    /// between a code and the position of its symbol in the list of the symbols ordered by the lengths.
    Int32 limits[MAX_TABLES][MAX_CODE_LENGTH + 2] = {};
    Int32 bases[MAX_TABLES][MAX_CODE_LENGTH + 2] = {};
    UInt16 symbols_by_length[MAX_TABLES][MAX_ALPHABET_SIZE] = {};
    UInt32 min_code_lengths[MAX_TABLES] = {};
    /// For the leading bits of a code that is not longer than these bits: the symbol and the length.
    /// Zero for the longer codes, and for all codes of a table that is not a prefix code (libbzip2 accepts such tables).
    UInt16 fast_tables[MAX_TABLES][1 << MAX_FAST_BITS];

    /// The linked list of the inverse BWT. After it is used, the memory holds the bytes of the block.
    CodecArray<UInt32> links;
    /// The last column of the sorted matrix. After it is used, the memory holds the parts of the text.
    CodecArray<uint8_t> bytes;
    /// The parts of the text are stored in pieces of `WALK_STEPS` bytes; this is the next piece of the same part.
    CodecArray<UInt32> slot_links;
    /// For every part: its first byte, the first piece, the length without the first byte, and the part that follows.
    CodecArray<UInt32> stream_info;
    UInt32 allocated_block_size = 0;
    CodecMemory memory;

    explicit Impl(const CodecMemory & memory_) : memory(memory_) {} /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

    static size_t numSlots(UInt32 size) { return size / WALK_STEPS + numStreams(size) + 1; }
    static size_t numStreams(UInt32 size) { return (size >> START_ROW_SHIFT) + 3; }

    void allocate()
    {
        if (allocated_block_size >= max_block_size)
            return;

        links.reset();
        bytes.reset();
        slot_links.reset();
        stream_info.reset();
        allocated_block_size = 0;

        /// The memory is not initialized: most of it is not touched if the data is small.
        links = allocateCodecArray<UInt32>(memory, max_block_size + 16);
        bytes = allocateCodecArray<uint8_t>(memory, std::max<size_t>(max_block_size, numSlots(max_block_size) * WALK_STEPS) + 64);
        slot_links = allocateCodecArray<UInt32>(memory, numSlots(max_block_size));
        stream_info = allocateCodecArray<UInt32>(memory, 4 * numStreams(max_block_size));
        allocated_block_size = max_block_size;
    }

    /// Reads the bytes of the input until there are `n` bits, `n` is not greater than 32.
    ALWAYS_INLINE bool needBits(UInt32 n)
    {
        while (bit_count < n)
        {
            if (in == in_end)
                return false;
            bit_buffer |= static_cast<UInt64>(*in) << (56 - bit_count);
            ++in;
            bit_count += 8;
        }
        return true;
    }

    ALWAYS_INLINE UInt32 takeBits(UInt32 n)
    {
        const UInt32 res = static_cast<UInt32>(bit_buffer >> (64 - n));
        bit_buffer <<= n;
        bit_count -= n;
        return res;
    }

    void buildDecodingTables()
    {
        fast_bits = num_selectors >= MIN_SELECTORS_FOR_MAX_FAST_BITS ? MAX_FAST_BITS : MIN_FAST_BITS;

        for (UInt32 table = 0; table < num_tables; ++table)
        {
            const UInt8 * lengths = code_lengths[table];

            UInt32 count[MAX_CODE_LENGTH + 2] = {};
            UInt32 min_length = MAX_CODE_LENGTH;
            UInt32 max_length = 1;
            for (UInt32 i = 0; i < alphabet_size; ++i)
            {
                ++count[lengths[i]];
                min_length = std::min<UInt32>(min_length, lengths[i]);
                max_length = std::max<UInt32>(max_length, lengths[i]);
            }
            min_code_lengths[table] = min_length;

            UInt32 offsets[MAX_CODE_LENGTH + 2];
            UInt32 total = 0;
            for (UInt32 length = 0; length <= MAX_CODE_LENGTH + 1; ++length)
            {
                offsets[length] = total;
                total += count[length];
            }
            UInt16 * symbols = symbols_by_length[table];
            for (UInt32 i = 0; i < alphabet_size; ++i)
            {
                UInt32 & offset = offsets[lengths[i]];
                symbols[offset] = static_cast<UInt16>(i);
                ++offset;
            }

            Int32 * limit = limits[table];
            Int32 * base = bases[table];
            memset(limit, 0, sizeof(limits[table]));
            memset(base, 0, sizeof(bases[table]));

            /// A set of lengths that is not a prefix code has more codes of some length than there are numbers of this length.
            bool is_prefix_code = true;
            Int32 code = 0;
            Int32 num_shorter = 0;
            for (UInt32 length = min_length; length <= max_length; ++length)
            {
                base[length] = code - num_shorter;
                code += static_cast<Int32>(count[length]);
                limit[length] = code - 1;
                if (code > (1 << length))
                    is_prefix_code = false;
                num_shorter += static_cast<Int32>(count[length]);
                code <<= 1;
            }

            UInt16 * fast = fast_tables[table];
            memset(fast, 0, sizeof(UInt16) << fast_bits);
            if (!is_prefix_code)
                continue;

            UInt32 next_code = 0;
            UInt32 next_symbol = 0;
            for (UInt32 length = min_length; length <= max_length && length <= fast_bits; ++length)
            {
                const UInt32 span = 1U << (fast_bits - length);
                for (UInt32 i = 0; i < count[length]; ++i)
                {
                    const UInt16 entry = static_cast<UInt16>((symbols[next_symbol] << 5) | length);
                    UInt16 * dst = fast + (static_cast<size_t>(next_code) << (fast_bits - length));
                    for (UInt32 j = 0; j < span; ++j)
                        dst[j] = entry;
                    ++next_symbol;
                    ++next_code;
                }
                next_code <<= 1;
            }
        }
    }

    void startSymbols()
    {
        for (UInt32 i = 0; i < num_used_bytes; ++i)
            move_to_front[i] = used_bytes[i];
        memset(byte_counts, 0, sizeof(byte_counts));

        /// The first group starts with the first symbol.
        group_index = 0;
        group_remaining = 0;
        code_length = 0;
        run_length = 0;
        run_symbols = 0;
        block_size = 0;
    }

    /// Finds the code in the highest bits of `buffer`, that has at least 21 bits, in the way libbzip2 does:
    /// a code is the shortest sequence of bits that is not greater than the largest code of its length.
    ALWAYS_INLINE bool decodeCanonical(UInt64 buffer, UInt32 & symbol, UInt32 & length) const
    {
        const Int32 * limit = limits[current_table];
        UInt32 len = min_code_lengths[current_table];
        while (true)
        {
            if (len > MAX_CODE_LENGTH)
                return false;
            const Int32 code = static_cast<Int32>(buffer >> (64 - len));
            if (code <= limit[len])
            {
                const Int32 index = code - bases[current_table][len];
                if (index < 0 || index >= static_cast<Int32>(MAX_ALPHABET_SIZE))
                    return false;
                symbol = symbols_by_length[current_table][index];
                length = len;
                return true;
            }
            ++len;
        }
    }

    /** Decodes the symbols up to the end of the current group or to the end of the block.
      * There has to be at least `FAST_INPUT_MARGIN` bytes of input.
      * Returns the number of symbols, not counting the symbol of the end of the block.
      */
    ALWAYS_INLINE UInt32 decodeGroup(UInt16 * symbols, bool & is_end_of_block, bool & is_error)
    {
        const UInt8 * pos = in;
        UInt64 buffer = bit_buffer;
        UInt32 count = bit_count;

        const UInt16 * fast = fast_tables[current_table];
        const UInt32 shift = 64 - fast_bits;
        const UInt32 limit = group_remaining;
        const UInt32 end_symbol = end_of_block;
        UInt32 n = 0;

        while (n < limit)
        {
            /// Now there are at least 56 bits.
            buffer |= loadBE64(pos) >> count;
            pos += (63 - count) >> 3;
            count |= 56;

            do
            {
                UInt32 symbol = 0;
                UInt32 length = 0;
                const UInt32 entry = fast[buffer >> shift];
                if (likely(entry != 0))
                {
                    symbol = entry >> 5;
                    length = entry & 31;
                }
                else if (!decodeCanonical(buffer, symbol, length))
                {
                    is_error = true;
                    goto done;
                }

                buffer <<= length;
                count -= length;

                if (unlikely(symbol == end_symbol))
                {
                    is_end_of_block = true;
                    goto done;
                }
                symbols[n] = static_cast<UInt16>(symbol);
                ++n;
            } while (count >= MAX_CODE_LENGTH + 1 && n < limit);
        }

    done:
        /// The whole bytes that were loaded here and not used are given back,
        /// so the input is never consumed past the end of the stream.
        const size_t unused_bytes = std::min<size_t>(count >> 3, pos - in);
        pos -= unused_bytes;
        count -= static_cast<UInt32>(8 * unused_bytes);
        buffer = count ? buffer & (~0ULL << (64 - count)) : 0;

        in = pos;
        bit_buffer = buffer;
        bit_count = count;
        return n;
    }

    /// Decodes one symbol, reading the input bit by bit. Returns false if there is not enough input.
    bool decodeSymbol(UInt32 & symbol, bool & is_error)
    {
        if (code_length == 0)
        {
            const UInt32 min_length = min_code_lengths[current_table];
            if (!needBits(min_length))
                return false;
            code_bits = takeBits(min_length);
            code_length = min_length;
        }

        const Int32 * limit = limits[current_table];
        while (true)
        {
            if (code_length > MAX_CODE_LENGTH)
            {
                is_error = true;
                return false;
            }
            if (static_cast<Int32>(code_bits) <= limit[code_length])
                break;
            if (!needBits(1))
                return false;
            code_bits = (code_bits << 1) | takeBits(1);
            ++code_length;
        }

        const Int32 index = static_cast<Int32>(code_bits) - bases[current_table][code_length];
        if (index < 0 || index >= static_cast<Int32>(MAX_ALPHABET_SIZE))
        {
            is_error = true;
            return false;
        }
        symbol = symbols_by_length[current_table][index];
        code_length = 0;
        return true;
    }

    ALWAYS_INLINE bool flushRun(uint8_t byte)
    {
        if (run_length > max_block_size - block_size)
            return false;
        memset(bytes.get() + block_size, byte, run_length);
        byte_counts[byte] += run_length;
        block_size += run_length;
        run_length = 0;
        run_symbols = 0;
        return true;
    }

    /// Turns the symbols into the bytes of the last column of the sorted matrix. Returns false if the data is corrupted.
    bool expandSymbols(const UInt16 * symbols, UInt32 count)
    {
        uint8_t * const list = move_to_front;
        uint8_t * const dst = bytes.get();

#if defined(BZIP2_USE_SSSE3) || defined(BZIP2_USE_NEON)
        /// The first 16 bytes of the list are in a register.
        UInt8x16 front;
        SIMD::load(front, list);
#    define BZIP2_FRONT_BYTE() front[0]
#else
#    define BZIP2_FRONT_BYTE() list[0]
#endif

        for (UInt32 i = 0; i < count; ++i)
        {
            const UInt32 symbol = symbols[i];
            if (symbol <= RUN_B)
            {
                /// The length of a run is written in the bijective base-2 numeration, the lowest digit first.
                if (run_symbols >= MAX_RUN_SYMBOLS)
                    return false;
                run_length += (symbol + 1) << run_symbols;
                ++run_symbols;
                continue;
            }

            if (run_symbols && !flushRun(BZIP2_FRONT_BYTE()))
                return false;
            if (block_size >= max_block_size)
                return false;

            const UInt32 pos = symbol - 1;
            uint8_t byte = 0;
#if defined(BZIP2_USE_SSSE3) || defined(BZIP2_USE_NEON)
            if (likely(pos < 16))
            {
                UInt8x16 mask;
                SIMD::load(mask, MOVE_TO_FRONT_MASKS.masks[pos]);
                front = SIMD::shuffleBytes(front, mask);
                byte = front[0];
            }
            else
            {
                byte = list[pos];
                if (pos < 64)
                    shiftMoveToFrontList<3>(list, front, pos, byte);
                else
                    shiftMoveToFrontList<15>(list, front, pos, byte);
            }
#else
            byte = list[pos];
            memmove(list + 1, list, pos);
            list[0] = byte;
#endif
            dst[block_size] = byte;
            ++block_size;
            ++byte_counts[byte];
        }

#if defined(BZIP2_USE_SSSE3) || defined(BZIP2_USE_NEON)
        SIMD::store(list, front);
#endif
#undef BZIP2_FRONT_BYTE
        return true;
    }

    void inverseBWT()
    {
        const UInt32 n = block_size;
        UInt32 * const list = links.get();
        uint8_t * const last_column = bytes.get();

        UInt32 starts[256];
        UInt32 ends[256];
        UInt32 total = 0;
        for (size_t i = 0; i < 256; ++i)
        {
            starts[i] = total;
            total += byte_counts[i];
            ends[i] = total;
        }

        /// The rows of every byte are filled in the order of the last column. Equal bytes are often next to each other
        /// there, and then every step waits for the previous one to update the place of the same byte.
        /// So a half of the column is processed from the beginning and the other half from the end, at the same time.
        UInt32 front = 0;
        UInt32 back = n;
        while (front + 1 < back)
        {
            const UInt32 front_byte = last_column[front];
            const UInt32 front_slot = starts[front_byte];
            ++starts[front_byte];
            list[front_slot] = (front << LINK_SHIFT) | front_byte;
            ++front;

            --back;
            const UInt32 back_byte = last_column[back];
            --ends[back_byte];
            list[ends[back_byte]] = (back << LINK_SHIFT) | back_byte;
        }
        if (front < back)
        {
            const UInt32 byte = last_column[front];
            list[starts[byte]] = (front << LINK_SHIFT) | byte;
            ++starts[byte];
        }
        /// The walks that have nothing to do stay on this element.
        list[n] = n << LINK_SHIFT;

        /// The first part starts from the row of the beginning of the text, the part `k + 1` starts from the row `k * 512`.
        const UInt32 num_rows = ((n - 1) >> START_ROW_SHIFT) + 1;
        const UInt32 num_streams = num_rows + 1;
        const UInt32 start_row = original_row;

        list[start_row] |= START_FLAG;
        for (UInt32 i = 0; i < num_rows; ++i)
            list[i << START_ROW_SHIFT] |= START_FLAG;

        UInt32 * const stream_head = stream_info.get();
        UInt32 * const stream_first_slot = stream_head + numStreams(n);
        UInt32 * const stream_length = stream_first_slot + numStreams(n);
        UInt32 * const stream_next = stream_length + numStreams(n);
        UInt32 * const next_slots = slot_links.get();
        /// The last column is not needed anymore.
        uint8_t * const slots = last_column;

        UInt32 lane_pos[WALK_LANES];
        UInt32 lane_start[WALK_LANES];
        UInt32 lane_stream[WALK_LANES];
        UInt32 lane_slot[WALK_LANES];
        alignas(64) UInt32 visited[WALK_LANES][WALK_STEPS];

        UInt32 next_stream = 0;
        UInt32 next_slot = 0;

        /// Gives the next part to a walk. Returns false if there are no more parts.
        auto activate = [&](size_t lane) -> bool
        {
            while (next_stream < num_streams)
            {
                const UInt32 id = next_stream;
                ++next_stream;
                const UInt32 row = id == 0 ? start_row : (id - 1) << START_ROW_SHIFT;
                if (id != 0 && row == start_row)
                    continue;

                const UInt32 element = list[row];
                stream_head[id] = element & 0xFF;
                stream_first_slot[id] = NO_SLOT;
                stream_length[id] = 0;
                lane_pos[lane] = element >> LINK_SHIFT;
                lane_stream[lane] = id;
                lane_slot[lane] = NO_SLOT;
                return true;
            }

            lane_pos[lane] = n;
            lane_stream[lane] = NO_STREAM;
            return false;
        };

        size_t active = 0;
        for (size_t lane = 0; lane < WALK_LANES; ++lane)
            active += activate(lane);

        size_t width = WALK_LANES;
        while (active)
        {
            /// When most of the walks have nothing to do, the rest is moved to the beginning.
            const size_t wanted_width = active > 8 ? WALK_LANES : (active > 2 ? 8 : 2);
            if (wanted_width < width)
            {
                size_t dst = 0;
                for (size_t lane = 0; lane < width; ++lane)
                {
                    if (lane_stream[lane] == NO_STREAM)
                        continue;
                    lane_pos[dst] = lane_pos[lane];
                    lane_stream[dst] = lane_stream[lane];
                    lane_slot[dst] = lane_slot[lane];
                    ++dst;
                }
                for (; dst < width; ++dst)
                {
                    lane_pos[dst] = n;
                    lane_stream[dst] = NO_STREAM;
                }
                width = wanted_width;
            }

            for (size_t lane = 0; lane < width; ++lane)
            {
                if (lane_stream[lane] == NO_STREAM)
                    continue;
                const UInt32 slot = next_slot;
                ++next_slot;
                if (lane_slot[lane] == NO_SLOT)
                    stream_first_slot[lane_stream[lane]] = slot;
                else
                    next_slots[lane_slot[lane]] = slot;
                lane_slot[lane] = slot;
                lane_start[lane] = lane_pos[lane];
            }

            if (width == WALK_LANES)
                walkLinks<WALK_LANES>(list, lane_pos, visited);
            else if (width == 8)
                walkLinks<8>(list, lane_pos, visited);
            else
                walkLinks<2>(list, lane_pos, visited);

            for (size_t lane = 0; lane < width; ++lane)
            {
                const UInt32 id = lane_stream[lane];
                if (id == NO_STREAM)
                    continue;

                const UInt32 * elements = visited[lane];
                uint8_t * dst = slots + static_cast<size_t>(lane_slot[lane]) * WALK_STEPS;
                UInt32 flags = 0;
                for (size_t i = 0; i < WALK_STEPS; ++i)
                {
                    flags |= elements[i];
                    dst[i] = static_cast<uint8_t>(elements[i]);
                }

                if (likely(!(flags & START_FLAG)))
                {
                    stream_length[id] += WALK_STEPS;
                    continue;
                }

                /// The walk has come to the row where another part starts.
                UInt32 length = 0;
                while (!(elements[length] & START_FLAG))
                    ++length;
                stream_length[id] += length;
                const UInt32 row = length ? elements[length - 1] >> LINK_SHIFT : lane_start[lane];
                stream_next[id] = row == start_row ? 0 : (row >> START_ROW_SHIFT) + 1;

                active -= !activate(lane);
            }
        }

        /// The linked list is not needed anymore.
        uint8_t * const text = reinterpret_cast<uint8_t *>(list);
        UInt32 pos = 0;
        UInt32 id = 0;
        while (pos < n)
        {
            text[pos] = static_cast<uint8_t>(stream_head[id]);
            ++pos;

            UInt32 length = std::min(stream_length[id], n - pos);
            UInt32 slot = stream_first_slot[id];
            while (length)
            {
                const UInt32 piece = std::min<UInt32>(length, WALK_STEPS);
                memcpy(text + pos, slots + static_cast<size_t>(slot) * WALK_STEPS, piece);
                pos += piece;
                length -= piece;
                if (length)
                    slot = next_slots[slot];
            }

            id = stream_next[id];
        }

        if (randomized)
        {
            UInt32 distance = 0;
            UInt32 table_pos = 0;
            for (UInt32 i = 0; i < n; ++i)
            {
                if (distance == 0)
                {
                    distance = RANDOMIZATION_TABLE[table_pos];
                    table_pos = (table_pos + 1) & 511;
                }
                --distance;
                text[i] ^= distance == 1;
            }
        }

        block = text;
    }

    /// The end of the symbols of a block. Returns false if the data is corrupted.
    bool finishSymbols()
    {
        if (run_symbols && !flushRun(move_to_front[0]))
            return false;
        /// This is also the check that the block is not empty.
        if (original_row >= block_size)
            return false;

        inverseBWT();

        output_pos = 0;
        pending_run = 0;
        block_crc_state = 0;
        state = State::Output;
        return true;
    }

    /// Returns false if the data is corrupted. Otherwise, either the input has ended or the block is complete (the state is `Output`).
    bool decodeSymbols()
    {
        while (true)
        {
            if (group_remaining == 0)
            {
                if (group_index >= num_selectors)
                    return false;
                current_table = selectors[group_index];
                ++group_index;
                group_remaining = GROUP_SIZE;
            }

            if (code_length == 0 && static_cast<size_t>(in_end - in) >= FAST_INPUT_MARGIN)
            {
                UInt16 symbols[GROUP_SIZE];
                bool is_end_of_block = false;
                bool is_error = false;
                const UInt32 count = decodeGroup(symbols, is_end_of_block, is_error);
                if (is_error || !expandSymbols(symbols, count))
                    return false;
                group_remaining -= count;
                if (is_end_of_block)
                    return finishSymbols();
                continue;
            }

            UInt32 symbol = 0;
            bool is_error = false;
            if (!decodeSymbol(symbol, is_error))
                return !is_error;
            --group_remaining;

            if (symbol == end_of_block)
                return finishSymbols();

            const UInt16 one_symbol = static_cast<UInt16>(symbol);
            if (!expandSymbols(&one_symbol, 1))
                return false;
        }
    }

    /// Expands the runs of the block to the output. Returns false if the data is corrupted.
    bool writeOutput()
    {
        const uint8_t * const src = block;
        const UInt32 n = block_size;
        UInt8 * const out_begin = out;
        UInt32 pos = output_pos;

        while (true)
        {
            if (pending_run)
            {
                const size_t length = std::min<size_t>(pending_run, out_end - out);
                memset(out, pending_byte, length);
                out += length;
                pending_run -= static_cast<UInt32>(length);
                if (pending_run)
                    break;
            }

            /// The bytes up to the next four equal bytes are copied as they are.
            /// One more byte is needed for the number of repetitions after the last possible place of a run.
            while (n - pos >= 20 && static_cast<size_t>(out_end - out) >= 16)
            {
                const UInt32 literals = findRunStart(src + pos);
                memcpy(out, src + pos, 16);
                pos += literals;
                out += literals;
                if (literals < 16)
                {
                    pending_byte = src[pos];
                    pending_run = RUN_THRESHOLD + src[pos + RUN_THRESHOLD];
                    pos += RUN_THRESHOLD + 1;
                    break;
                }
            }
            if (pending_run)
                continue;

            if (pos == n)
                break;

            /// The end of the block and the end of the output: byte by byte.
            const uint8_t byte = src[pos];
            UInt32 length = 1;
            while (length < RUN_THRESHOLD && pos + length < n && src[pos + length] == byte)
                ++length;

            pending_byte = byte;
            if (length < RUN_THRESHOLD)
            {
                pending_run = length;
                pos += length;
            }
            else
            {
                /// libbzip2 takes four equal bytes at the end of a block without the number of repetitions for an error.
                if (pos + RUN_THRESHOLD >= n)
                    return false;
                pending_run = RUN_THRESHOLD + src[pos + RUN_THRESHOLD];
                pos += RUN_THRESHOLD + 1;
            }
        }

        output_pos = pos;
        block_crc_state = updateCRC(block_crc_state, out_begin, out - out_begin);
        return true;
    }

    /// Reads the headers and the symbols. Returns `Status::Ok` if it needs more input, or if a block is ready (the state is `Output`).
    Status parse()
    {
        while (true)
        {
            switch (state)
            {
                case State::StreamMagic:
                {
                    while (field_pos < 4)
                    {
                        if (!needBits(8))
                            return Status::Ok;
                        const UInt32 byte = takeBits(8);
                        if (field_pos == 0 && byte != 'B')
                            return Status::MagicError;
                        if (field_pos == 1 && byte != 'Z')
                            return Status::MagicError;
                        if (field_pos == 2 && byte != 'h')
                            return Status::MagicError;
                        if (field_pos == 3)
                        {
                            if (byte < '1' || byte > '9')
                                return Status::MagicError;
                            max_block_size = (byte - '0') * BLOCK_SIZE_UNIT;
                        }
                        ++field_pos;
                    }
                    allocate();
                    field_pos = 0;
                    state = State::BlockMagic;
                    break;
                }

                case State::BlockMagic:
                {
                    while (field_pos < 6)
                    {
                        if (!needBits(8))
                            return Status::Ok;
                        const UInt32 byte = takeBits(8);
                        if (field_pos == 0)
                        {
                            if (byte != BLOCK_MAGIC[0] && byte != STREAM_END_MAGIC[0])
                                return Status::DataError;
                            is_stream_end = byte == STREAM_END_MAGIC[0];
                        }
                        else if (byte != (is_stream_end ? STREAM_END_MAGIC[field_pos] : BLOCK_MAGIC[field_pos]))
                            return Status::DataError;
                        ++field_pos;
                    }
                    field_pos = 0;
                    state = is_stream_end ? State::StreamCRC : State::BlockCRC;
                    break;
                }

                case State::BlockCRC:
                {
                    if (!needBits(32))
                        return Status::Ok;
                    stored_block_crc = takeBits(32);
                    state = State::Randomized;
                    break;
                }

                case State::Randomized:
                {
                    if (!needBits(1))
                        return Status::Ok;
                    randomized = takeBits(1);
                    state = State::OriginalRow;
                    break;
                }

                case State::OriginalRow:
                {
                    if (!needBits(24))
                        return Status::Ok;
                    original_row = takeBits(24);
                    if (original_row > 10 + max_block_size)
                        return Status::DataError;
                    state = State::UsedGroups;
                    break;
                }

                case State::UsedGroups:
                {
                    if (!needBits(16))
                        return Status::Ok;
                    used_groups = takeBits(16);
                    num_used_bytes = 0;
                    field_pos = 0;
                    state = State::UsedBytes;
                    break;
                }

                case State::UsedBytes:
                {
                    for (; field_pos < 16; ++field_pos)
                    {
                        if (!(used_groups & (0x8000U >> field_pos)))
                            continue;
                        if (!needBits(16))
                            return Status::Ok;
                        const UInt32 mask = takeBits(16);
                        for (UInt32 i = 0; i < 16; ++i)
                        {
                            if (mask & (0x8000U >> i))
                            {
                                used_bytes[num_used_bytes] = static_cast<uint8_t>(field_pos * 16 + i);
                                ++num_used_bytes;
                            }
                        }
                    }
                    if (num_used_bytes == 0)
                        return Status::DataError;
                    alphabet_size = num_used_bytes + 2;
                    end_of_block = num_used_bytes + 1;
                    field_pos = 0;
                    state = State::NumTables;
                    break;
                }

                case State::NumTables:
                {
                    if (!needBits(3))
                        return Status::Ok;
                    num_tables = takeBits(3);
                    if (num_tables < MIN_TABLES || num_tables > MAX_TABLES)
                        return Status::DataError;
                    state = State::NumSelectors;
                    break;
                }

                case State::NumSelectors:
                {
                    if (!needBits(15))
                        return Status::Ok;
                    num_selectors = takeBits(15);
                    if (num_selectors < 1)
                        return Status::DataError;
                    field_pos = 0;
                    unary_count = 0;
                    state = State::Selectors;
                    break;
                }

                case State::Selectors:
                {
                    /// The position of the table of every group in the move-to-front list of the tables,
                    /// as a number of ones that ends with a zero.
                    while (field_pos < num_selectors)
                    {
                        if (unary_count == 0 && (bit_count >= MAX_TABLES || needBits(MAX_TABLES)))
                        {
                            /// The whole number is in the bits that are read. The bits after it belong to the rest
                            /// of the block, there are always more of them than what is read here in advance.
                            const UInt32 ones = static_cast<UInt32>(std::countl_one(bit_buffer));
                            if (ones >= num_tables)
                                return Status::DataError;
                            bit_buffer <<= ones + 1;
                            bit_count -= ones + 1;
                            unary_count = ones;
                        }
                        else
                        {
                            while (true)
                            {
                                if (!needBits(1))
                                    return Status::Ok;
                                if (takeBits(1) == 0)
                                    break;
                                ++unary_count;
                                if (unary_count >= num_tables)
                                    return Status::DataError;
                            }
                        }

                        /// libbzip2 ignores the selectors that are beyond the largest number that a block can use.
                        if (field_pos < MAX_SELECTORS)
                            selectors[field_pos] = static_cast<UInt8>(unary_count);
                        unary_count = 0;
                        ++field_pos;
                    }
                    num_selectors = std::min(num_selectors, MAX_SELECTORS);

                    UInt8 tables[MAX_TABLES];
                    for (UInt32 i = 0; i < num_tables; ++i)
                        tables[i] = static_cast<UInt8>(i);
                    for (UInt32 i = 0; i < num_selectors; ++i)
                    {
                        const UInt32 pos = selectors[i];
                        const UInt8 table = tables[pos];
                        for (UInt32 j = pos; j > 0; --j)
                            tables[j] = tables[j - 1];
                        tables[0] = table;
                        selectors[i] = table;
                    }

                    table_index = 0;
                    state = State::CodeLengthStart;
                    break;
                }

                case State::CodeLengthStart:
                {
                    if (!needBits(5))
                        return Status::Ok;
                    current_length = takeBits(5);
                    symbol_index = 0;
                    delta_pending = false;
                    state = State::CodeLengths;
                    break;
                }

                case State::CodeLengths:
                {
                    /// Every length is the previous one, changed by one any number of times.
                    while (symbol_index < alphabet_size)
                    {
                        while (true)
                        {
                            if (!delta_pending)
                            {
                                if (current_length < 1 || current_length > MAX_CODE_LENGTH)
                                    return Status::DataError;
                                if (!needBits(1))
                                    return Status::Ok;
                                if (takeBits(1) == 0)
                                    break;
                                delta_pending = true;
                            }
                            if (!needBits(1))
                                return Status::Ok;
                            if (takeBits(1) == 0)
                                ++current_length;
                            else
                                --current_length;
                            delta_pending = false;
                        }
                        code_lengths[table_index][symbol_index] = static_cast<UInt8>(current_length);
                        ++symbol_index;
                    }

                    ++table_index;
                    if (table_index < num_tables)
                    {
                        state = State::CodeLengthStart;
                        break;
                    }

                    buildDecodingTables();
                    startSymbols();
                    state = State::Symbols;
                    break;
                }

                case State::Symbols:
                {
                    if (!decodeSymbols())
                        return Status::DataError;
                    return Status::Ok;
                }

                case State::StreamCRC:
                {
                    if (!needBits(32))
                        return Status::Ok;
                    const UInt32 stored_combined_crc = takeBits(32);
                    state = State::Finished;
                    if (stored_combined_crc != combined_crc)
                        return Status::DataError;
                    /// The remaining bits are the padding of the last byte.
                    bit_buffer = 0;
                    bit_count = 0;
                    return Status::StreamEnd;
                }

                case State::Output:
                case State::Finished:
                    return Status::SequenceError;
            }
        }
    }

    Status run()
    {
        while (true)
        {
            if (state == State::Output)
            {
                if (!writeOutput())
                    return Status::DataError;
                /// The output is full.
                if (output_pos != block_size || pending_run)
                    return Status::Ok;

                const UInt32 block_crc = finalizeCRC(block_crc_state);
                if (block_crc != stored_block_crc)
                    return Status::DataError;
                combined_crc = combineCRC(combined_crc, block_crc);
                field_pos = 0;
                state = State::BlockMagic;
            }

            const Status status = parse();
            if (status != Status::Ok || state != State::Output)
                return status;
        }
    }

    void reset()
    {
        state = State::StreamMagic;
        final_status = Status::Ok;
        bit_buffer = 0;
        bit_count = 0;
        combined_crc = 0;
        field_pos = 0;
    }
};


Decoder::Decoder(const CodecMemory & memory)
    : impl(std::make_unique<Impl>(memory))
{
}

Decoder::~Decoder() = default;

Status Decoder::decode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end)
{
    Impl & self = *impl;
    if (self.final_status != Status::Ok)
        return self.final_status == Status::StreamEnd ? Status::SequenceError : self.final_status;

    self.in = in;
    self.in_end = in_end;
    self.out = out;
    self.out_end = out_end;

    const Status status = self.run();

    in = self.in;
    out = self.out;
    if (status != Status::Ok)
        self.final_status = status;
    return status;
}

void Decoder::reset()
{
    impl->reset();
}

size_t Decoder::memoryUsage() const
{
    const UInt32 size = impl->allocated_block_size;
    size_t res = sizeof(Impl);
    if (size)
        res += sizeof(UInt32) * (size + 16) + std::max<size_t>(size, Impl::numSlots(size) * WALK_STEPS) + 64
            + sizeof(UInt32) * Impl::numSlots(size) + sizeof(UInt32) * 4 * Impl::numStreams(size);
    return res;
}

}
