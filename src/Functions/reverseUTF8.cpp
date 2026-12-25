#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <base/unaligned.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
#include <Common/isValidUTF8.h>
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
  *
  * The string is split into units, and the order of the units is reversed. A unit is an ASCII byte, a lead byte with all the continuation
  * bytes it announces, or a maximal run of bytes that are in no such sequence. The bytes inside a unit keep their order.
  * A sequence starts with a byte that is not a continuation byte, so a run cannot form a sequence with the unit after it. The result is
  * split into the same units, and the function is its own inverse for any bytes.
  */
struct ReverseUTF8Impl
{
    /// Copies the ASCII byte or the complete sequence at `pos` to the place before `dst_end`, and moves both pointers.
    static ALWAYS_INLINE void moveSequence(const UInt8 *& pos, UInt8 *& dst_end)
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

    /// Reverses the units of a row that is valid UTF-8.
    static void reverseValid(const UInt8 * pos, const UInt8 * end, UInt8 * dst_end)
    {
        while (pos < end)
            moveSequence(pos, dst_end);
    }

    /// The length of the ASCII byte or the multi-byte sequence at `pos`, or 0 if there is none.
    static size_t sequenceLength(const UInt8 * pos, const UInt8 * end)
    {
        const size_t length = UTF8::seqLength(*pos);
        if (length == 1)
            return *pos < 0x80;
        if (length > static_cast<size_t>(end - pos))
            return 0;
        for (size_t i = 1; i < length; ++i)
            if (!UTF8::isContinuationOctet(pos[i]))
                return 0;
        return length;
    }

    /// Reverses the units of a row with any bytes. Each turn moves ASCII bytes by 8, then a run, which may be empty, and then one sequence.
    static void reverseUnits(const UInt8 * pos, const UInt8 * end, UInt8 * dst_end)
    {
        while (true)
        {
            while (end - pos >= 8 && !(unalignedLoad<UInt64>(pos) & 0x8080808080808080ULL))
            {
                dst_end -= 8;
                ReverseImpl::reverseBytes8(pos, dst_end);
                pos += 8;
            }

            const UInt8 * run_end = pos;
            while (run_end < end && !sequenceLength(run_end, end))
                ++run_end;

            if (run_end != pos)
            {
                const size_t size = run_end - pos;
                dst_end -= size;
                memcpy(dst_end, pos, size);
                pos = run_end;
            }

            if (pos == end)
                break;
            moveSequence(pos, dst_end);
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

        /// The rows are processed in blocks, so that their bytes stay in the cache between the validation and the reversal.
        static constexpr size_t max_block_rows = 1024;
        UInt8 valid[max_block_rows];

        const UInt8 * src = data.data();
        UInt8 * dst = res_data.data();
        ColumnString::Offset prev_offset = 0;
        for (size_t block = 0; block < input_rows_count; block += max_block_rows)
        {
            const size_t block_rows = std::min(max_block_rows, input_rows_count - block);
            UTF8::isValidUTF8Rows(src, offsets.data() + block, 0, block_rows, valid);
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
