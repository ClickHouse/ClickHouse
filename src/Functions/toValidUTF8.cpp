#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <IO/writeValidUTF8.h>

#include "config.h"

#if USE_SIMDUTF
#    include <simdutf.h>
#endif

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

struct ToValidUTF8Impl
{
    static void vector(
        const ColumnString::Chars & data,
        const ColumnString::Offsets & offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        /// It can be larger than that, but we believe it is unlikely to happen.
        res_data.resize(data.size());
        res_offsets.resize(input_rows_count);

        WriteBufferFromVector<ColumnString::Chars> write_buffer(res_data);

        auto repair_rows = [&](size_t begin_row, size_t end_row)
        {
            size_t prev_offset = offsets[begin_row - 1];
            for (size_t i = begin_row; i < end_row; ++i)
            {
                const char * haystack_data = reinterpret_cast<const char *>(&data[prev_offset]);
                const size_t haystack_size = offsets[i] - prev_offset;
                writeValidUTF8(haystack_data, haystack_data + haystack_size, write_buffer);
                res_offsets[i] = write_buffer.count();
                prev_offset = offsets[i];
            }
        };

#if USE_SIMDUTF
        /// Rows whose bytes are valid UTF-8 together are valid each if none of them starts inside a character, with a
        /// continuation byte. So a block of short rows is validated with one call, and the rows before the first invalid
        /// one are copied as they are.
        static constexpr size_t block_rows = 64;
        /// writeValidUTF8 validates a row of this size or more with one simdutf call.
        static constexpr size_t long_row_bytes = 128;
        for (size_t row = 0; row < input_rows_count;)
        {
            const size_t end_row = std::min(row + block_rows, input_rows_count);
            const size_t begin_offset = offsets[row - 1];
            const size_t block_size = offsets[end_row - 1] - begin_offset;
            if (block_size >= (end_row - row) * long_row_bytes)
            {
                repair_rows(row, end_row);
                row = end_row;
                continue;
            }

            const char * block = reinterpret_cast<const char *>(&data[begin_offset]);
            const auto validation = simdutf::validate_utf8_with_errors(block, block_size);

            size_t valid_end = offsets[end_row - 1];
            size_t valid_end_row = end_row;
            if (validation.error != simdutf::SUCCESS)
            {
                valid_end = begin_offset + validation.count;
                valid_end_row = std::upper_bound(offsets.begin() + row, offsets.begin() + end_row, valid_end) - offsets.begin();
            }

            /// An empty row starts nowhere: the byte at its offset belongs to another row or to the padding of `data`.
            const size_t check_end_row = std::min(valid_end_row + 1, end_row);
            for (size_t i = row + 1; i < check_end_row; ++i)
            {
                const size_t start = offsets[i - 1];
                if (offsets[i] != start && start < valid_end && (data[start] & 0xC0) == 0x80)
                {
                    valid_end_row = row;
                    break;
                }
            }

            if (valid_end_row > row)
            {
                const size_t res_begin_offset = write_buffer.count();
                write_buffer.write(block, offsets[valid_end_row - 1] - begin_offset);
                for (size_t i = row; i < valid_end_row; ++i)
                    res_offsets[i] = res_begin_offset + (offsets[i] - begin_offset);
            }

            repair_rows(valid_end_row, end_row);
            row = end_row;
        }
#else
        repair_rows(0, input_rows_count);
#endif
        write_buffer.finalize();
    }

    [[noreturn]] static void vectorFixed(const ColumnString::Chars &, size_t, ColumnString::Chars &, size_t)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column of type FixedString is not supported by toValidUTF8 function");
    }
};

struct NameToValidUTF8
{
    static constexpr auto name = "toValidUTF8";
};
using FunctionToValidUTF8 = FunctionStringToString<ToValidUTF8Impl, NameToValidUTF8>;

}

REGISTER_FUNCTION(ToValidUTF8)
{
    FunctionDocumentation::Description description = R"(
Converts a string to valid UTF-8 encoding by replacing any invalid UTF-8 characters with the replacement character `�` (U+FFFD).
When multiple consecutive invalid characters are found, they are collapsed into a single replacement character.
)";
    FunctionDocumentation::Syntax syntax = "toValidUTF8(s)";
    FunctionDocumentation::Arguments arguments = {
        {"s", "Any set of bytes represented as the String data type object.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a valid UTF-8 string.", {"String"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(SELECT toValidUTF8('\\x61\\xF0\\x80\\x80\\x80b'))",
        R"(\\x61\\xF0\\x80\\x80\\x80b
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionToValidUTF8>(documentation);
}

}
