#include <IO/Bzip2/BlockSort.h>
#include <IO/Bzip2/Bzip2.h>
#include <IO/Bzip2/Bzip2Common.h>
#include <IO/Bzip2/HuffmanCodeLengths.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>


/** The encoder of bzip2.
  *
  * A block is encoded in these steps:
  * 1. While the input is copied to the block, the runs of four and more equal bytes are replaced
  *    with four bytes and the number of the repetitions that follow.
  * 2. The Burrows-Wheeler transform, see BlockSort.cpp.
  * 3. The move-to-front transform of the last column of the sorted matrix: a byte is replaced with its position
  *    in the list of the bytes ordered by how recently they were met. The runs of zeros (a byte that is equal
  *    to the previous one) are replaced with their lengths written with two special symbols.
  * 4. The symbols are split into groups of 50, and up to six Huffman codes are built: every group is encoded
  *    with the code that makes it the shortest. The codes are found by a few iterations of assigning
  *    the groups to the codes and building the codes for the assigned groups.
  *
  * The decisions that affect the result are the same as in libbzip2: where a block ends, how the initial codes
  * are chosen, how many iterations are done, and how the lengths of the codes are calculated.
  */
namespace DB::Bzip2
{

namespace
{

/// The number of iterations of the choice of the codes, as in libbzip2.
constexpr UInt32 NUM_ITERATIONS = 4;

/// The costs of the symbols in the initial codes: every code is good for a range of symbols and bad for the rest.
constexpr UInt8 INITIAL_LOW_COST = 0;
constexpr UInt8 INITIAL_HIGH_COST = 15;

/// The lengths of a symbol in all codes are packed into one number to add them all at once.
/// The sum for a group is less than 1024: 50 symbols of up to 17 bits.
constexpr UInt32 COST_BITS = 10;
constexpr UInt64 COST_MASK = (1ULL << COST_BITS) - 1;

/// The smallest index from 1 up to `count` such that the byte is equal to the previous one; `count` if there is none.
ALWAYS_INLINE inline size_t findEqualToPrevious(const UInt8 * data, size_t count)
{
    size_t i = 1;
#if defined(BZIP2_USE_SSSE3)
    for (; i + 16 <= count; i += 16)
    {
        const __m128i current = _mm_loadu_si128(reinterpret_cast<const __m128i *>(data + i));
        const __m128i previous = _mm_loadu_si128(reinterpret_cast<const __m128i *>(data + i - 1));
        const UInt32 mask = static_cast<UInt32>(_mm_movemask_epi8(_mm_cmpeq_epi8(current, previous)));
        if (mask)
            return i + static_cast<size_t>(std::countr_zero(mask));
    }
#elif defined(BZIP2_USE_NEON)
    const uint8_t * bytes = reinterpret_cast<const uint8_t *>(data);
    for (; i + 16 <= count; i += 16)
    {
        const uint8x16_t equal = vceqq_u8(vld1q_u8(bytes + i), vld1q_u8(bytes + i - 1));
        /// Four bits for every byte.
        const UInt64 mask = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(equal), 4)), 0);
        if (mask)
            return i + (static_cast<size_t>(std::countr_zero(mask)) >> 2);
    }
#endif
    for (; i < count; ++i)
        if (data[i] == data[i - 1])
            return i;
    return count;
}

struct BitWriter
{
    UInt8 * pos = nullptr;
    /// The bits that are not written yet are the highest bits, there are less than eight of them between the calls.
    UInt64 buffer = 0;
    UInt32 count = 0;

    /// From 1 to 32 bits.
    ALWAYS_INLINE void write(UInt32 num_bits, UInt32 value)
    {
        buffer |= static_cast<UInt64>(value) << (64 - count - num_bits);
        count += num_bits;
        storeBE64(pos, buffer);
        pos += count >> 3;
        buffer <<= count & ~7U;
        count &= 7;
    }

    void writeBytes(const UInt8 * data, size_t size)
    {
        for (size_t i = 0; i < size; ++i)
            write(8, data[i]);
    }

    /// Pads the last byte with zeros.
    void finish()
    {
        if (count)
            write(8 - count, 0);
    }
};

}


struct Encoder::Impl
{
    enum class State : UInt8
    {
        Input,
        Output,
    };

    enum class Mode : UInt8
    {
        Running,
        Flushing,
        Finishing,
        Finished,
    };

    State state = State::Input;
    Mode mode = Mode::Running;

    UInt32 level = 0;
    /// The limit of the size of a block that is checked before every byte of the input.
    UInt32 max_block_size = 0;
    UInt32 block_size = 0;
    UInt32 block_number = 0;

    /// The run of equal bytes of the input that is not in the block yet: 256 if there is none.
    UInt32 run_byte = 256;
    UInt32 run_length = 0;

    UInt32 block_crc_state = 0;
    UInt32 combined_crc = 0;

    /// The compressed block that is being copied to the output.
    UInt8 * compressed = nullptr;
    size_t compressed_size = 0;
    size_t output_pos = 0;
    /// The last bits of a block, less than a byte, are written with the next block.
    UInt64 pending_bits = 0;
    UInt32 pending_bits_count = 0;

    /// The block; then the workspace: the suffix array, then the last column, the symbols and the compressed block.
    CodecArray<UInt8> block;
    CodecArray<Int32> workspace;
    size_t workspace_size = 0;
    UInt16 * symbols = nullptr;

    UInt32 num_symbols = 0;
    UInt32 num_used_bytes = 0;
    bool used_bytes[256] = {};
    UInt32 symbol_frequencies[MAX_ALPHABET_SIZE] = {};

    UInt8 code_lengths[MAX_TABLES][MAX_ALPHABET_SIZE] = {};
    UInt32 codes[MAX_TABLES][MAX_ALPHABET_SIZE] = {};
    UInt32 table_frequencies[MAX_TABLES][MAX_ALPHABET_SIZE] = {};
    UInt64 packed_lengths[MAX_ALPHABET_SIZE] = {};
    UInt8 selectors[MAX_SELECTORS] = {};

    Impl(int level_, const CodecMemory & memory)
        : level(static_cast<UInt32>(std::clamp(level_, MIN_LEVEL, MAX_LEVEL)))
    {
        const size_t unit = static_cast<size_t>(level) * BLOCK_SIZE_UNIT;
        max_block_size = static_cast<UInt32>(unit) - BLOCK_SIZE_MARGIN;

        /// The memory is not initialized: most of it is not touched if the data is small.
        block = allocateCodecArray<UInt8>(memory, unit + 64);
        workspace_size = blockSortWorkspaceSize(unit);
        workspace = allocateCodecArray<Int32>(memory, workspace_size);

        /// The workspace is six times larger than a block. The sorting leaves the last column after the suffix array,
        /// that is, after four sizes of the block. Then the symbols are written over the suffix array: they take
        /// two sizes of a block. Then the compressed block is written after the symbols: it is at most 2.125 of the size
        /// of a block (a symbol for a byte, 17 bits for a symbol) plus the tables.
        UInt8 * const bytes = reinterpret_cast<UInt8 *>(workspace.get());
        symbols = reinterpret_cast<UInt16 *>(bytes);
        compressed = bytes + 2 * unit + 64;

        prepareNewBlock();
    }

    [[nodiscard]] bool hasPendingRun() const { return run_byte < 256 && run_length > 0; }

    void prepareNewBlock()
    {
        block_size = 0;
        compressed_size = 0;
        output_pos = 0;
        block_crc_state = 0;
        ++block_number;

        /// The bytes of the run that was being collected when the previous block became full belong to this block.
        if (hasPendingRun())
        {
            const UInt8 byte = static_cast<UInt8>(run_byte);
            for (UInt32 i = 0; i < run_length; ++i)
                block_crc_state = updateCRC(block_crc_state, &byte, 1);
        }
    }

    ALWAYS_INLINE void addRunToBlock()
    {
        UInt8 * dst = block.get() + block_size;
        const UInt8 byte = static_cast<UInt8>(run_byte);
        dst[0] = byte;
        dst[1] = byte;
        dst[2] = byte;
        dst[3] = byte;
        if (run_length < RUN_THRESHOLD)
        {
            block_size += run_length;
        }
        else
        {
            dst[4] = static_cast<UInt8>(run_length - RUN_THRESHOLD);
            block_size += RUN_THRESHOLD + 1;
        }
    }

    void flushRun()
    {
        if (hasPendingRun())
            addRunToBlock();
        run_byte = 256;
        run_length = 0;
    }

    /** Copies the input to the block until the block is full or the input ends.
      * The size of the block is compared with the limit before every byte of the input, as libbzip2 does,
      * and a byte is added to the block when the next different byte is taken from the input.
      */
    void consumeInput()
    {
        const UInt8 * pos = in;
        const UInt8 * const end = in_end;
        UInt8 * const dst = block.get();
        UInt32 size = block_size;
        const UInt32 limit = max_block_size;

        while (size < limit && pos < end)
        {
            if (run_byte == 256)
            {
                run_byte = *pos;
                run_length = 1;
                ++pos;
                continue;
            }

            if (run_length == 1)
            {
                /// While every byte differs from the previous one, taking a byte puts the previous one into the block.
                const size_t max_count = std::min<size_t>(end - pos, limit - size);
                size_t count = 0;
                if (max_count && pos[0] != run_byte)
                    count = findEqualToPrevious(pos, max_count);
                if (count)
                {
                    dst[size] = static_cast<UInt8>(run_byte);
                    memcpy(dst + size + 1, pos, count - 1);
                    size += static_cast<UInt32>(count);
                    run_byte = pos[count - 1];
                    pos += count;
                }
                if (count == max_count)
                    continue;
            }

            /// The next byte is equal to the byte of the run.
            const size_t max_count = std::min<size_t>(MAX_RUN_LENGTH - run_length, end - pos);
            size_t count = 0;
            while (count < max_count && pos[count] == run_byte)
                ++count;
            run_length += static_cast<UInt32>(count);
            pos += count;
            if (pos == end)
                break;

            /// The run has ended, or it has the largest length.
            block_size = size;
            addRunToBlock();
            size = block_size;
            run_byte = *pos;
            run_length = 1;
            ++pos;
        }

        block_size = size;
        in = pos;
    }

    /** The move-to-front transform of the last column of the sorted matrix with the encoding of the runs of zeros.
      *
      * The position of a byte in the list of the bytes ordered by how recently they were met is the number
      * of the bytes that were met after it. So there is no list: for every byte there is the time when it was met last,
      * and the position is found by comparing the times of all bytes with the time of this byte, which is
      * a few vector instructions that do not depend on the position, while a search in a list is slow
      * for the data without locality (every byte of random data is in the middle of the list on average).
      */
    void generateSymbols(const uint8_t * last_column)
    {
        const UInt32 size = block_size;

        memset(used_bytes, 0, sizeof(used_bytes));
        for (UInt32 i = 0; i < size; ++i)
            used_bytes[last_column[i]] = true;

        /// The numbers of the used bytes in the increasing order.
        uint8_t indexes[256] = {};
        uint8_t first = 0;
        num_used_bytes = 0;
        for (UInt32 i = 0; i < 256; ++i)
        {
            if (used_bytes[i])
            {
                if (num_used_bytes == 0)
                    first = static_cast<uint8_t>(i);
                indexes[i] = static_cast<uint8_t>(num_used_bytes);
                ++num_used_bytes;
            }
        }

        /// The times are less than 2^15 to compare them as signed numbers. The initial list is in the increasing order
        /// of the bytes. The elements after the used bytes are zeros, they are never greater than a time.
        static constexpr UInt32 MAX_TIME = 32767;
        static constexpr UInt32 TIMES_STEP = 16;
        alignas(64) UInt16 times[256 + TIMES_STEP] = {};
        const UInt32 num_times = (num_used_bytes + TIMES_STEP - 1) & ~(TIMES_STEP - 1);
        for (UInt32 i = 0; i < num_used_bytes; ++i)
            times[i] = static_cast<UInt16>(num_used_bytes - i);
        UInt32 time = num_used_bytes + 1;

        auto position = [&](UInt32 byte_time) ALWAYS_INLINE -> UInt32
        {
#if defined(BZIP2_USE_SSSE3)
            const __m128i reference = _mm_set1_epi16(static_cast<short>(byte_time));
            __m128i sum0 = _mm_setzero_si128();
            __m128i sum1 = _mm_setzero_si128();
            for (UInt32 i = 0; i < num_times; i += TIMES_STEP)
            {
                sum0 = _mm_sub_epi16(sum0, _mm_cmpgt_epi16(_mm_load_si128(reinterpret_cast<const __m128i *>(times + i)), reference));
                sum1 = _mm_sub_epi16(sum1, _mm_cmpgt_epi16(_mm_load_si128(reinterpret_cast<const __m128i *>(times + i + 8)), reference));
            }
            __m128i sum = _mm_madd_epi16(_mm_add_epi16(sum0, sum1), _mm_set1_epi16(1));
            sum = _mm_add_epi32(sum, _mm_shuffle_epi32(sum, 0x4E));
            sum = _mm_add_epi32(sum, _mm_shuffle_epi32(sum, 0xB1));
            return static_cast<UInt32>(_mm_cvtsi128_si32(sum));
#elif defined(BZIP2_USE_NEON)
            const uint16x8_t reference = vdupq_n_u16(static_cast<uint16_t>(byte_time));
            uint16x8_t sum0 = vdupq_n_u16(0);
            uint16x8_t sum1 = vdupq_n_u16(0);
            for (UInt32 i = 0; i < num_times; i += TIMES_STEP)
            {
                sum0 = vsubq_u16(sum0, vcgtq_u16(vld1q_u16(reinterpret_cast<const uint16_t *>(times + i)), reference));
                sum1 = vsubq_u16(sum1, vcgtq_u16(vld1q_u16(reinterpret_cast<const uint16_t *>(times + i + 8)), reference));
            }
            return vaddvq_u16(vaddq_u16(sum0, sum1));
#else
            UInt32 res = 0;
            for (UInt32 i = 0; i < num_times; ++i)
                res += times[i] > byte_time;
            return res;
#endif
        };

        const UInt32 end_of_block = num_used_bytes + 1;
        memset(symbol_frequencies, 0, sizeof(UInt32) * (end_of_block + 1));

        UInt16 * dst = symbols;
        UInt32 * const frequencies = symbol_frequencies;

        /// The length of a run is written in the bijective base-2 numeration, the lowest digit first.
        auto writeRun = [&](UInt32 length)
        {
            --length;
            while (true)
            {
                const UInt32 digit = length & 1;
                *dst = static_cast<UInt16>(digit);
                ++dst;
                ++frequencies[digit];
                if (length < 2)
                    break;
                length = (length - 2) / 2;
            }
        };

        UInt32 i = 0;
        while (i < size)
        {
            if (last_column[i] == first)
            {
                const UInt32 run_start = i;
                do
                    ++i;
                while (i < size && last_column[i] == first);
                writeRun(i - run_start);
                if (i == size)
                    break;
            }

            const uint8_t byte = last_column[i];
            ++i;
            first = byte;

            const UInt32 index = indexes[byte];
            const UInt32 pos = position(times[index]);
            times[index] = static_cast<UInt16>(time);
            ++time;

            *dst = static_cast<UInt16>(pos + 1);
            ++dst;
            ++frequencies[pos + 1];

            if (unlikely(time == MAX_TIME))
            {
                /// The times are replaced with small ones in the same order.
                UInt16 new_times[256];
                for (UInt32 j = 0; j < num_used_bytes; ++j)
                    new_times[j] = static_cast<UInt16>(num_used_bytes - position(times[j]));
                memcpy(times, new_times, sizeof(UInt16) * num_used_bytes);
                time = num_used_bytes + 1;
            }
        }

        *dst = static_cast<UInt16>(end_of_block);
        ++dst;
        ++frequencies[end_of_block];

        num_symbols = static_cast<UInt32>(dst - symbols);
    }

    /// Chooses the Huffman codes and writes the tables and the symbols.
    void writeSymbols(BitWriter & writer)
    {
        const UInt32 alphabet_size = num_used_bytes + 2;
        const UInt32 total = num_symbols;
        const UInt16 * const syms = symbols;

        UInt32 num_tables = 6;
        if (total < 200)
            num_tables = 2;
        else if (total < 600)
            num_tables = 3;
        else if (total < 1200)
            num_tables = 4;
        else if (total < 2400)
            num_tables = 5;

        /// The initial codes: the symbols are split into ranges of about the same total frequency.
        {
            Int32 remaining_tables = static_cast<Int32>(num_tables);
            Int32 remaining_frequency = static_cast<Int32>(total);
            Int32 range_start = 0;
            while (remaining_tables > 0)
            {
                const Int32 target = remaining_frequency / remaining_tables;
                Int32 range_end = range_start - 1;
                Int32 frequency = 0;
                while (frequency < target && range_end < static_cast<Int32>(alphabet_size) - 1)
                {
                    ++range_end;
                    frequency += static_cast<Int32>(symbol_frequencies[range_end]);
                }

                if (range_end > range_start && remaining_tables != static_cast<Int32>(num_tables) && remaining_tables != 1
                    && ((static_cast<Int32>(num_tables) - remaining_tables) % 2 == 1))
                {
                    frequency -= static_cast<Int32>(symbol_frequencies[range_end]);
                    --range_end;
                }

                UInt8 * lengths = code_lengths[remaining_tables - 1];
                for (Int32 symbol = 0; symbol < static_cast<Int32>(alphabet_size); ++symbol)
                    lengths[symbol] = (symbol >= range_start && symbol <= range_end) ? INITIAL_LOW_COST : INITIAL_HIGH_COST;

                --remaining_tables;
                range_start = range_end + 1;
                remaining_frequency -= frequency;
            }
        }

        UInt32 num_selectors = 0;
        for (UInt32 iteration = 0; iteration < NUM_ITERATIONS; ++iteration)
        {
            for (UInt32 table = 0; table < num_tables; ++table)
                memset(table_frequencies[table], 0, sizeof(UInt32) * alphabet_size);

            for (UInt32 symbol = 0; symbol < alphabet_size; ++symbol)
            {
                UInt64 packed = 0;
                for (UInt32 table = 0; table < num_tables; ++table)
                    packed |= static_cast<UInt64>(code_lengths[table][symbol]) << (COST_BITS * table);
                packed_lengths[symbol] = packed;
            }

            num_selectors = 0;
            for (UInt32 group_start = 0; group_start < total; group_start += GROUP_SIZE)
            {
                const UInt32 group_end = std::min(group_start + GROUP_SIZE, total);

                UInt64 costs = 0;
                for (UInt32 i = group_start; i < group_end; ++i)
                    costs += packed_lengths[syms[i]];

                /// The first of the codes with the smallest cost.
                UInt32 best_table = 0;
                UInt32 best_cost = static_cast<UInt32>(costs & COST_MASK);
                for (UInt32 table = 1; table < num_tables; ++table)
                {
                    const UInt32 cost = static_cast<UInt32>((costs >> (COST_BITS * table)) & COST_MASK);
                    if (cost < best_cost)
                    {
                        best_cost = cost;
                        best_table = table;
                    }
                }

                selectors[num_selectors] = static_cast<UInt8>(best_table);
                ++num_selectors;

                UInt32 * frequencies = table_frequencies[best_table];
                for (UInt32 i = group_start; i < group_end; ++i)
                    ++frequencies[syms[i]];
            }

            for (UInt32 table = 0; table < num_tables; ++table)
                makeCodeLengths(code_lengths[table], table_frequencies[table], alphabet_size, MAX_ENCODED_CODE_LENGTH);
        }

        /// The codes are assigned in the order of the lengths and of the symbols.
        for (UInt32 table = 0; table < num_tables; ++table)
        {
            const UInt8 * lengths = code_lengths[table];
            UInt32 min_length = 32;
            UInt32 max_length = 0;
            for (UInt32 symbol = 0; symbol < alphabet_size; ++symbol)
            {
                min_length = std::min<UInt32>(min_length, lengths[symbol]);
                max_length = std::max<UInt32>(max_length, lengths[symbol]);
            }

            UInt32 code = 0;
            for (UInt32 length = min_length; length <= max_length; ++length)
            {
                for (UInt32 symbol = 0; symbol < alphabet_size; ++symbol)
                {
                    if (lengths[symbol] == length)
                    {
                        codes[table][symbol] = code;
                        ++code;
                    }
                }
                code <<= 1;
            }
        }

        /// The set of the used bytes: which of the 16 ranges of 16 bytes are used, then the bytes of the used ranges.
        {
            UInt32 used_ranges = 0;
            UInt32 range_masks[16] = {};
            for (UInt32 i = 0; i < 16; ++i)
            {
                for (UInt32 j = 0; j < 16; ++j)
                    if (used_bytes[i * 16 + j])
                        range_masks[i] |= 0x8000U >> j;
                if (range_masks[i])
                    used_ranges |= 0x8000U >> i;
            }
            writer.write(16, used_ranges);
            for (UInt32 mask : range_masks)
                if (mask)
                    writer.write(16, mask);
        }

        /// The code of every group as its position in the move-to-front list of the codes: a number of ones and a zero.
        writer.write(3, num_tables);
        writer.write(15, num_selectors);
        {
            UInt8 list[MAX_TABLES];
            for (UInt32 i = 0; i < num_tables; ++i)
                list[i] = static_cast<UInt8>(i);
            for (UInt32 i = 0; i < num_selectors; ++i)
            {
                const UInt8 table = selectors[i];
                UInt32 pos = 0;
                while (list[pos] != table)
                    ++pos;
                for (UInt32 j = pos; j > 0; --j)
                    list[j] = list[j - 1];
                list[0] = table;
                writer.write(pos + 1, ((1U << pos) - 1) << 1);
            }
        }

        /// The lengths of the codes: every length is written as the changes by one from the previous one.
        for (UInt32 table = 0; table < num_tables; ++table)
        {
            const UInt8 * lengths = code_lengths[table];
            UInt32 current = lengths[0];
            writer.write(5, current);
            for (UInt32 symbol = 0; symbol < alphabet_size; ++symbol)
            {
                while (current < lengths[symbol])
                {
                    writer.write(2, 2);
                    ++current;
                }
                while (current > lengths[symbol])
                {
                    writer.write(2, 3);
                    --current;
                }
                writer.write(1, 0);
            }
        }

        /// The symbols.
        UInt32 selector_index = 0;
        for (UInt32 group_start = 0; group_start < total; group_start += GROUP_SIZE)
        {
            const UInt32 group_end = std::min(group_start + GROUP_SIZE, total);
            const UInt32 table = selectors[selector_index];
            ++selector_index;
            const UInt8 * lengths = code_lengths[table];
            const UInt32 * table_codes = codes[table];
            for (UInt32 i = group_start; i < group_end; ++i)
            {
                const UInt32 symbol = syms[i];
                writer.write(lengths[symbol], table_codes[symbol]);
            }
        }
    }

    void compressBlock(bool is_last)
    {
        UInt32 block_crc = 0;
        UInt32 original_row = 0;
        if (block_size > 0)
        {
            block_crc = finalizeCRC(block_crc_state);
            combined_crc = combineCRC(combined_crc, block_crc);
            original_row = blockSort(block.get(), block_size, workspace.get());
            /// The last column is in the memory where the compressed block will be: the symbols are made before anything is written.
            generateSymbols(reinterpret_cast<const uint8_t *>(workspace.get() + block_size));
        }

        BitWriter writer;
        writer.pos = compressed;
        writer.buffer = pending_bits;
        writer.count = pending_bits_count;

        if (block_number == 1)
        {
            static constexpr UInt8 magic[3] = {'B', 'Z', 'h'};
            writer.writeBytes(magic, 3);
            writer.write(8, '0' + level);
        }

        if (block_size > 0)
        {
            writer.writeBytes(BLOCK_MAGIC, 6);
            writer.write(32, block_crc);
            /// The block is not randomized.
            writer.write(1, 0);
            writer.write(24, original_row);

            writeSymbols(writer);
        }

        if (is_last)
        {
            writer.writeBytes(STREAM_END_MAGIC, 6);
            writer.write(32, combined_crc);
            writer.finish();
        }

        compressed_size = writer.pos - compressed;
        output_pos = 0;
        pending_bits = writer.buffer;
        pending_bits_count = writer.count;
    }

    /// The buffers of the current call.
    const UInt8 * in = nullptr;
    const UInt8 * in_end = nullptr;
    UInt8 * out = nullptr;
    UInt8 * out_end = nullptr;

    void run()
    {
        while (true)
        {
            if (state == State::Output)
            {
                const size_t size = std::min<size_t>(compressed_size - output_pos, out_end - out);
                memcpy(out, compressed + output_pos, size);
                out += size;
                output_pos += size;
                if (output_pos < compressed_size)
                    break;

                if (mode == Mode::Finishing && in == in_end && !hasPendingRun())
                    break;
                prepareNewBlock();
                state = State::Input;
                if (mode == Mode::Flushing && in == in_end && !hasPendingRun())
                    break;
            }

            const UInt8 * const in_begin = in;
            consumeInput();

            if (mode != Mode::Running && in == in_end)
            {
                block_crc_state = updateCRC(block_crc_state, in_begin, in - in_begin);
                flushRun();
                compressBlock(mode == Mode::Finishing);
                state = State::Output;
            }
            else if (block_size >= max_block_size)
            {
                /// The last byte that was taken from the input has started a new run, it will be in the next block.
                block_crc_state = updateCRC(block_crc_state, in_begin, in - in_begin - 1);
                compressBlock(false);
                state = State::Output;
            }
            else
            {
                /// The input has ended.
                block_crc_state = updateCRC(block_crc_state, in_begin, in - in_begin);
                break;
            }
        }
    }

    [[nodiscard]] bool isComplete() const { return in == in_end && !hasPendingRun() && output_pos == compressed_size; }
};


Encoder::Encoder(int level, const CodecMemory & memory)
    : impl(std::make_unique<Impl>(level, memory))
{
}

Encoder::~Encoder() = default;

Status Encoder::encode(const UInt8 *& in, const UInt8 * in_end, UInt8 *& out, UInt8 * out_end, Action action)
{
    Impl & self = *impl;

    switch (self.mode)
    {
        case Impl::Mode::Finished:
            return Status::SequenceError;
        case Impl::Mode::Running:
            if (action == Action::Flush)
                self.mode = Impl::Mode::Flushing;
            else if (action == Action::Finish)
                self.mode = Impl::Mode::Finishing;
            break;
        case Impl::Mode::Flushing:
            if (action != Action::Flush)
                return Status::SequenceError;
            break;
        case Impl::Mode::Finishing:
            if (action != Action::Finish)
                return Status::SequenceError;
            break;
    }

    self.in = in;
    self.in_end = in_end;
    self.out = out;
    self.out_end = out_end;

    self.run();

    in = self.in;
    out = self.out;

    if (self.mode == Impl::Mode::Flushing && self.isComplete())
    {
        self.mode = Impl::Mode::Running;
    }
    else if (self.mode == Impl::Mode::Finishing && self.isComplete())
    {
        self.mode = Impl::Mode::Finished;
        return Status::StreamEnd;
    }

    return Status::Ok;
}

bool Encoder::hasPendingFlush() const
{
    return impl->mode == Impl::Mode::Flushing;
}

size_t Encoder::memoryUsage() const
{
    return sizeof(Impl) + static_cast<size_t>(impl->level) * BLOCK_SIZE_UNIT + 64 + sizeof(Int32) * impl->workspace_size;
}

}
