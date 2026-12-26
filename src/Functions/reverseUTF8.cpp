#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <base/simd.h>
#include <Common/StringUtils.h>
#include <Common/isValidUTF8.h>
#include <Common/memcpySmall.h>
#include <Functions/reverse.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

/** Reverse the sequence of code points in a UTF-8 encoded string.
  * The result may not match the expected result, because modifying code points (for example, diacritics) may be applied to another symbols.
  * On invalid UTF-8, each maximal run of bytes that are in no complete sequence is moved as a whole. A sequence never starts with
  * a continuation byte, so a run cannot form a sequence with the unit after it, and the function is its own inverse for any bytes.
  */
struct ReverseUTF8Impl
{
    static void reverseValid(const UInt8 * pos, const UInt8 * end, UInt8 * dst_end)
    {
        /// With the default alignment of 32 bytes, this loop is up to 1.5 times slower in some code layouts.
        [[clang::code_align(64)]] while (pos < end)
        {
            if (*pos < 0x80)
            {
                --dst_end;
                *dst_end = *pos;
                ++pos;
            }
            else if (*pos < 0xE0)
            {
                dst_end -= 2;
                memcpy(dst_end, pos, 2);
                pos += 2;
            }
            else if (*pos < 0xF0)
            {
                dst_end -= 3;
                memcpy(dst_end, pos, 3);
                pos += 3;
            }
            else
            {
                dst_end -= 4;
                memcpy(dst_end, pos, 4);
                pos += 4;
            }
        }
    }

    /// The units of a block of 64 bytes. The bits are in the order of the result: bit `i` is for the byte `63 - i` of the block.
    struct ReversedBlock
    {
        UInt8x64 bytes;
        UInt64 starts;
        UInt64 invalid;

        /// Only the first `size` bytes belong to the string.
        ALWAYS_INLINE ReversedBlock(const UInt8 * pos, size_t size)
        {
            UInt8x64 block;
            SIMD::load(block, pos);
            [&]<size_t... i>(std::index_sequence<i...>)
            {
                bytes = __builtin_shufflevector(block, block, (63 - i)...);
            }(std::make_index_sequence<64>{});

            const UInt64 in_string = ~0ULL << (64 - size);
            /// The bytes that begin with at least that many one bits.
            const UInt64 ones1 = in_string & bytesWithBit(0x80);
            const UInt64 ones2 = ones1 & bytesWithBit(0x40);
            const UInt64 ones3 = ones2 & bytesWithBit(0x20);
            const UInt64 ones4 = ones3 & bytesWithBit(0x10);
            const UInt64 ones5 = ones4 & bytesWithBit(0x08);

            /// The bytes before at least that many continuation bytes.
            const UInt64 before1 = (ones1 & ~ones2) << 1;
            const UInt64 before2 = before1 & (before1 << 1);
            const UInt64 before3 = before2 & (before1 << 2);

            /// The first bytes of the complete sequences of at least that many bytes.
            const UInt64 sequence4 = ones4 & ~ones5 & before3;
            const UInt64 sequence3 = sequence4 | (ones3 & ~ones4 & before2);
            const UInt64 sequence2 = sequence3 | (ones2 & ~ones3 & before1);

            invalid = ones1 & ~(sequence2 | (sequence2 >> 1) | (sequence3 >> 2) | (sequence4 >> 3));
            starts = (in_string & ~ones1) | sequence2 | (invalid & ~(invalid >> 1));
        }

        [[nodiscard]] ALWAYS_INLINE UInt64 bytesWithBit(uint8_t bit) const
        {
            const UInt8x64 masked = bytes & bit;
            return bytes64MaskToBits64Mask(reinterpret_cast<const UInt8 *>(&masked));
        }
    };

    static size_t runSize(const UInt8 * pos, const UInt8 * end)
    {
        const UInt8 * run_end = pos;
        while (true)
        {
            const size_t size = std::countl_one(ReversedBlock(run_end, std::min<size_t>(64, end - run_end)).invalid);
            if (size < 64)
                return run_end + size - pos;
            /// A sequence can start in the last 3 bytes of the block.
            run_end += 61;
        }
    }

    static void reverseUnits(const UInt8 * pos, const UInt8 * end, UInt8 * dst_end)
    {
        while (pos != end)
        {
            size_t size = std::min<size_t>(64, end - pos);
            const ReversedBlock block(pos, size);
            UInt64 starts = block.starts;

            if (pos + size != end)
            {
                /// The last unit may continue after the block.
                size = 63 - std::countr_zero(starts);
                starts &= starts - 1;
                if (size == 0)
                {
                    size = runSize(pos, end);
                    dst_end -= size;
                    memcpy(dst_end, pos, size);
                    pos += size;
                    continue;
                }
            }

            /// Units of one byte are the same in the reversed block, so adjacent ones are copied from there together.
            UInt8 reversed[64 + 15];
            SIMD::store(reversed, block.bytes);
            size_t from = 64 - size;
            const UInt64 one_byte = starts & ((starts << 1) | (1ULL << from));
            UInt64 ends = starts & ~(one_byte & (one_byte >> 1));

            /// The copies below write up to 15 bytes after `dst_end`, where the previous block of the row can be.
            UInt8x16 after;
            SIMD::load(after, dst_end);
            UInt8 * dst = dst_end - size;
            while (ends)
            {
                const size_t to = std::countr_zero(ends) + 1;
                ends &= ends - 1;
                const UInt8 * src = (one_byte >> from) & 1 ? reversed + from : pos + (64 - to);
                memcpySmallAllowReadWriteOverflow15(dst, src, to - from);
                dst += to - from;
                from = to;
            }
            SIMD::store(dst_end, after);

            dst_end -= size;
            pos += size;
        }
    }

    static void vector(
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        bool all_ascii = isAllASCII(data.data(), data.size());
        if (all_ascii)
        {
            ReverseImpl::vector(data, offsets, res_data, res_offsets, input_rows_count);
            return;
        }

        res_data.resize(data.size());
        res_offsets.assign(offsets.begin(), offsets.end());

        /// The bytes of a block stay in the cache between the validation and the reversal.
        static constexpr size_t max_block_rows = 1024;
        UInt8 valid[max_block_rows];
        bool validate = true;

        const UInt8 * src = data.data();
        UInt8 * dst = res_data.data();
        ColumnString::Offset prev_offset = 0;
        for (size_t block = 0; block < input_rows_count; block += max_block_rows)
        {
            const size_t block_rows = std::min(max_block_rows, input_rows_count - block);
            /// After a block with many invalid rows the validation does not pay off, so only a few rows of the next one are checked.
            const size_t checked_rows = validate ? block_rows : std::min<size_t>(32, block_rows);
            UTF8::isValidUTF8Rows(src, offsets.data() + block, 0, checked_rows, valid);
            validate = checked_rows - countBytesInFilter(valid, 0, checked_rows) <= checked_rows / 8;
            /// `reverseUnits` works for valid rows too.
            memset(valid + checked_rows, 0, block_rows - checked_rows);
            for (size_t i = 0; i < block_rows; ++i)
            {
                const ColumnString::Offset offset = offsets[block + i];
                if (valid[i])
                    reverseValid(src + prev_offset, src + offset, dst + offset);
                else
                    reverseUnits(src + prev_offset, src + offset, dst + offset);
                prev_offset = offset;
            }
        }
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot apply function reverseUTF8 to fixed string.");
    }
};

struct NameReverseUTF8
{
    static constexpr auto name = "reverseUTF8";
};
using FunctionReverseUTF8 = FunctionStringToString<ReverseUTF8Impl, NameReverseUTF8, false>;

}

REGISTER_FUNCTION(ReverseUTF8)
{
    FunctionDocumentation::Description description = R"(
Reverses the order of the Unicode code points in a UTF-8 encoded string.
If the string is not valid UTF-8, each run of bytes that are not part of a UTF-8 sequence is moved as a whole.
Since version 27.1, applying the function twice returns the original string for any input.
)";
    FunctionDocumentation::Syntax syntax = "reverseUTF8(s)";
    FunctionDocumentation::Arguments arguments = {
        {"s", "UTF-8 encoded text.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a string with the sequence of Unicode code points reversed.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        "SELECT reverseUTF8('ClickHouse')",
        "esuoHkcilC"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionReverseUTF8>(documentation);
}

}
