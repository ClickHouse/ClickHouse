#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <IO/writeValidUTF8.h>
#include <Common/isValidUTF8.h>

#include <cstring>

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
        ColumnString::CharsView data,
        ColumnString::OffsetsView offsets,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        /// It can be larger than that, but we believe it is unlikely to happen.
        res_data.resize(data.size());
        res_offsets.resize(input_rows_count);

        WriteBufferFromVector<ColumnString::Chars> write_buffer(res_data);
        const auto * chars = reinterpret_cast<const char *>(data.data());
        auto row_begin = [&](size_t i) { return offsets[static_cast<ssize_t>(i) - 1]; };
        /// Whether each row of a block is valid, from one pass over its bytes. A run of valid rows is copied at once,
        /// and only the other rows are converted one by one.
        static constexpr size_t block_rows = 4096;
        /// The rows of an invalid row are scanned twice, so after a block with many of them a few blocks are converted
        /// one row at a time, which scans each row once.
        static constexpr size_t blocks_by_row_after_invalid = 4;
        size_t blocks_by_row = 0;
        UInt8 valid[block_rows];
        for (size_t block = 0; block < input_rows_count; block += block_rows)
        {
            const size_t block_end = std::min(input_rows_count, block + block_rows);
            if (blocks_by_row)
            {
                --blocks_by_row;
                for (size_t row = block; row < block_end; ++row)
                {
                    writeValidUTF8(chars + row_begin(row), chars + offsets[row], write_buffer);
                    res_offsets[row] = write_buffer.count();
                }
                continue;
            }
            UTF8::isValidUTF8Rows(data.data(), offsets.data() + block, 0, block_end - block, valid);
            size_t invalid_rows = 0;
            size_t row = block;
            while (row < block_end)
            {
                const auto * invalid = static_cast<const UInt8 *>(memchr(valid + (row - block), 0, block_end - row));
                const size_t run_end = invalid ? block + (invalid - valid) : block_end;
                if (run_end != row)
                {
                    const size_t in_begin = row_begin(row);
                    const size_t out_begin = write_buffer.count();
                    write_buffer.write(chars + in_begin, offsets[run_end - 1] - in_begin);
                    for (size_t i = row; i < run_end; ++i)
                        res_offsets[i] = out_begin + (offsets[i] - in_begin);
                    row = run_end;
                }
                if (row < block_end)
                {
                    writeValidUTF8(chars + row_begin(row), chars + offsets[row], write_buffer);
                    res_offsets[row] = write_buffer.count();
                    ++row;
                    ++invalid_rows;
                }
            }
            if (invalid_rows > (block_end - block) / 4)
                blocks_by_row = blocks_by_row_after_invalid;
        }
        write_buffer.finalize();
    }

    [[noreturn]] static void vectorFixed(ColumnString::CharsView, size_t, ColumnString::Chars &, size_t)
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
        R"(SELECT toValidUTF8('\x61\xF0\x80\x80\x80b'))",
        R"(a�b
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::String;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionToValidUTF8>(documentation);
}

}
