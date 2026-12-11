#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <Common/StringUtils.h>
#include <Common/UTF8Helpers.h>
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
  * If the string is not encoded in UTF-8, then the behavior is undefined.
  */
struct ReverseUTF8Impl
{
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

        ColumnString::Offset prev_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            ColumnString::Offset j = prev_offset;
            while (j < offsets[i])
            {
                size_t remaining = offsets[i] - j;

                unsigned int char_len = 0;
                if (data[j] < 0xC0)
                    char_len = 1;
                else if (data[j] < 0xE0)
                    char_len = 2;
                else if (data[j] < 0xF0)
                    char_len = 3;
                else
                    char_len = 4;

                /// If not enough bytes remaining, treat as single byte (invalid UTF-8).
                if (char_len > remaining)
                    char_len = 1;

                if (char_len == 1)
                {
                    res_data[offsets[i] + prev_offset - 1 - j] = data[j];
                }
                else
                {
                    memcpy(&res_data[offsets[i] + prev_offset - j - char_len], &data[j], char_len);
                }
                j += char_len;
            }

            prev_offset = offsets[i];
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
/// Not injective: a byte that announces a multi-byte sequence with fewer bytes remaining than the
/// sequence needs is reversed as a single byte, so `reverseUTF8('a\xC2')` and `reverseUTF8('\xC2a')`
/// are the same two bytes. Claiming injectivity let `optimize_injective_functions_in_group_by` and
/// `optimize_injective_functions_inside_uniq` group and count by the argument, returning one group
/// per argument instead of one per result value.
using FunctionReverseUTF8 = FunctionStringToString<ReverseUTF8Impl, NameReverseUTF8, false>;

}

REGISTER_FUNCTION(ReverseUTF8)
{
    FunctionDocumentation::Description description = R"(
Reverses a sequence of Unicode code points in a string.
Assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.
)";
    FunctionDocumentation::Syntax syntax = "reverseUTF8(s)";
    FunctionDocumentation::Arguments arguments = {
        {"s", "String containing valid UTF-8 encoded text.", {"String"}}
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
