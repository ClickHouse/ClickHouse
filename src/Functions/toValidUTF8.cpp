#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionStringToString.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <IO/writeValidUTF8.h>
#include <Common/HashTable/Hash.h>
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
        auto * res = res_offsets.data();
        auto row_begin = [&](size_t i) { return offsets[static_cast<ssize_t>(i) - 1]; };
        /// Whether each row of a block is valid, from one pass over its bytes, which also copies the valid rows at its
        /// start. A later run of valid rows is copied at once, and only the other rows are converted one by one. The
        /// first block is small, in case most rows are invalid, and each block with few invalid rows doubles the next
        /// one.
        static constexpr size_t min_block_rows = 256;
        static constexpr size_t max_block_rows = 4096;
        /// The bytes of an invalid row are scanned twice, so after a block with many of them this many rows are
        /// converted one at a time, which scans each row once.
        static constexpr size_t rows_by_row_after_invalid = 16384;
        size_t block_rows = min_block_rows;
        UInt8 valid[max_block_rows];
        size_t row = 0;
        while (row < input_rows_count)
        {
            const size_t block = row;
            const size_t block_end = std::min(input_rows_count, block + block_rows);
            bool copied = write_buffer.available() >= offsets[block_end - 1] - row_begin(block);
            if (copied)
                UTF8::isValidUTF8RowsCopy(data.data(), offsets.data() + block, block_end - block, valid, reinterpret_cast<UInt8 *>(write_buffer.position()));
            else
                UTF8::isValidUTF8Rows(data.data(), offsets.data() + block, 0, block_end - block, valid);
            size_t invalid_rows = 0;
            while (row < block_end)
            {
                const auto * invalid = static_cast<const UInt8 *>(memchr(valid + (row - block), 0, block_end - row));
                const size_t run_end = invalid ? block + (invalid - valid) : block_end;
                if (run_end != row)
                {
                    const size_t in_begin = row_begin(row);
                    const size_t out_begin = write_buffer.count();
                    const size_t size = offsets[run_end - 1] - in_begin;
                    if (copied)
                        write_buffer.position() += size;
                    else
                        write_buffer.write(chars + in_begin, size);
                    for (size_t i = row; i < run_end; ++i)
                        res[i] = out_begin + (offsets[i] - in_begin);
                    row = run_end;
                }
                copied = false;
                if (row < block_end)
                {
                    writeValidUTF8(chars + row_begin(row), chars + offsets[row], write_buffer);
                    res[row] = write_buffer.count();
                    ++row;
                    ++invalid_rows;
                }
            }
            const size_t rows = block_end - block;
            const size_t by_row_end = std::min(input_rows_count, row + rows_by_row_after_invalid);
            bool by_row = invalid_rows > rows / 4;
            /// `writeValidUTF8` converts the non-ASCII characters of a short row with scalar code, while the block checks them
            /// with vectors, so on rows with few non-ASCII bytes row mode pays off from fewer invalid rows.
            if (!by_row && invalid_rows > rows / 7 && by_row_end - row >= 64 * 64)
            {
                const size_t step = (by_row_end - row) / 64;
                size_t sampled_invalid = 0;
                by_row = true;
                for (size_t k = 0; by_row && k < 64; ++k)
                {
                    /// A pseudo-random row of each 1/64 of the span: a fixed stride would oversample periodic invalid rows.
                    const size_t i = row + k * step + intHash64(k) % step;
                    size_t non_ascii = 0;
                    for (size_t j = row_begin(i); j < offsets[i]; ++j)
                        non_ascii += static_cast<UInt8>(chars[j]) >> 7;
                    by_row = non_ascii <= 16;
                    if (by_row)
                        sampled_invalid += !UTF8::isValidUTF8(data.data() + row_begin(i), offsets[i] - row_begin(i));
                }
                by_row = by_row && sampled_invalid >= 64 / 8;
            }
            if (by_row)
            {
                block_rows = min_block_rows;
                for (; row < by_row_end; ++row)
                {
                    writeValidUTF8(chars + row_begin(row), chars + offsets[row], write_buffer);
                    res[row] = write_buffer.count();
                }
            }
            else
            {
                block_rows = std::min(block_rows * 2, max_block_rows);
            }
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
using FunctionToValidUTF8 =
    FunctionStringToString<ToValidUTF8Impl, NameToValidUTF8, /*is_injective=*/ false, IdempotentStringFunction::ForString>;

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
