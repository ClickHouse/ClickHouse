#include <Functions/FunctionsRollingHash.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/UTF8Helpers.h>
#include <Common/isValidUTF8.h>
#include <Common/assert_cast.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>

#include <Interpreters/Context_fwd.h>

#include <algorithm>
#include <array>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int ILLEGAL_COLUMN;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
constexpr UInt64 buzhashSplitmix64(UInt64 x)
{
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    x *= 0xc4ceb9fe1a85ec53ULL;
    x ^= x >> 33;
    return x;
}
}

const UInt64 * BuzhashImpl::getTable()
{
    static const std::array<UInt64, 256> table = []
    {
        std::array<UInt64, 256> t{};
        for (size_t i = 0; i < 256; ++i)
            t[i] = buzhashSplitmix64(0x0123456789abcdefULL + i);
        return t;
    }();
    return table.data();
}

namespace RollingHashCDC
{
namespace
{
constexpr size_t MAX_CDC_CHUNK_SIZE = 256 * 1024 * 1024; /// 256 MiB safety cap
constexpr size_t DEFAULT_MIN_MAX_CHUNK = 262144; /// 256 KiB default max chunk floor
}

size_t maxChunkSizeForCdc(UInt64 reverse_probability)
{
    const uint64_t max_rp_before_mul = static_cast<uint64_t>(MAX_CDC_CHUNK_SIZE) / 64;
    uint64_t scaled = static_cast<uint64_t>(MAX_CDC_CHUNK_SIZE);
    if (reverse_probability <= max_rp_before_mul)
        scaled = reverse_probability * 64;
    return static_cast<size_t>(std::max<uint64_t>(DEFAULT_MIN_MAX_CHUNK, scaled));
}

bool isUtf8ChunkBoundary(const UInt8 * data, size_t byte_pos, size_t data_size)
{
    if (byte_pos == 0 || byte_pos >= data_size)
        return true;
    return !UTF8::isContinuationOctet(data[byte_pos]);
}

size_t forceCutPositionBytes(const UInt8 * /*data*/, size_t data_size, size_t chunk_start, size_t max_chunk_size)
{
    return std::min(chunk_start + max_chunk_size, data_size);
}

size_t forceCutPositionUtf8(const UInt8 * data, size_t data_size, size_t chunk_start, size_t max_chunk_size)
{
    size_t tentative = std::min(chunk_start + max_chunk_size, data_size);
    if (tentative <= chunk_start)
        return tentative;
    if (tentative == data_size)
        return data_size;

    const UInt8 * p = data + tentative;
    UTF8::syncBackward(p, data + chunk_start);
    size_t cut_pos = static_cast<size_t>(p - data);
    /// Malformed UTF-8 (e.g. a non-continuation byte followed by a run of continuation bytes longer
    /// than max_chunk_size) can yield cut_pos == chunk_start: there is no code point boundary in
    /// (chunk_start, tentative]. For valid UTF-8 this cannot happen, because a code point occupies
    /// at most 4 bytes while max_chunk_size is at least 256 KiB. Keep the max_chunk_size cap strict:
    /// cut at tentative even though it falls inside the malformed byte run. This also guarantees
    /// progress (tentative > chunk_start), which forEachContentDefinedChunk relies on.
    if (cut_pos <= chunk_start)
        cut_pos = tentative;
    return cut_pos;
}

}

namespace
{

void validateWindowSize(const char * func_name, size_t window_size)
{
    if (window_size < BuzhashImpl::MIN_WINDOW_SIZE || window_size > BuzhashImpl::MAX_WINDOW_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Argument 'window_size' of function {} must be in range [{}, {}], got {}",
            func_name,
            BuzhashImpl::MIN_WINDOW_SIZE,
            BuzhashImpl::MAX_WINDOW_SIZE,
            window_size);
}

size_t getWindowSize(const ColumnsWithTypeAndName & arguments, const char * func_name)
{
    if (!isNativeUInt(arguments[1].type))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Second argument (window_size) of function {} must be native unsigned integer (UInt8, UInt16, UInt32 or UInt64), got {}",
            func_name,
            arguments[1].type->getName());

    if (!arguments[1].column || !isColumnConst(*arguments[1].column))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Second argument (window_size) of function {} must be constant",
            func_name);

    size_t window_size = arguments[1].column->getUInt(0);
    validateWindowSize(func_name, window_size);
    return window_size;
}

UInt64 getReverseProbability(const ColumnsWithTypeAndName & arguments, const char * func_name)
{
    if (!isNativeUInt(arguments[2].type))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Third argument (reverse_probability) of function {} must be native unsigned integer (UInt8, UInt16, UInt32 or UInt64), got {}",
            func_name,
            arguments[2].type->getName());

    if (!arguments[2].column || !isColumnConst(*arguments[2].column))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Third argument (reverse_probability) of function {} must be constant",
            func_name);

    UInt64 p = arguments[2].column->getUInt(0);
    if (p < 2)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Third argument (reverse_probability) of function {} must be at least 2 (expected average chunk size in bytes), got {}",
            func_name,
            p);
    return p;
}

/// A window of `window_size` bytes takes at most 2^(8 * window_size) distinct values, so its hash takes at most that
/// many values, too. When `reverse_probability` is comparable to that number, it is likely that no value at all is
/// divisible by it: e.g. a one-byte window hashes to one of the 256 table entries, none of which is divisible by 4096.
/// Then no content-defined boundary is ever found, and every chunk is cut by the maximum chunk size at a fixed distance
/// from the start of the input, which defeats the purpose of content-defined chunking. Require the window to carry at
/// least twice as many bits as the cut predicate consumes: `reverse_probability <= 2^(4 * window_size)`.
void validateReverseProbabilityForWindowSize(const char * func_name, size_t window_size, UInt64 reverse_probability)
{
    const size_t max_bits = 4 * window_size;
    if (max_bits >= 64)
        return;
    const UInt64 max_reverse_probability = 1ULL << max_bits;
    if (reverse_probability > max_reverse_probability)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Third argument (reverse_probability) of function {} must not exceed 2^(4 * window_size) = {} for window_size = {}, got {}: "
            "a window this short does not have enough distinct hash values to find content-defined boundaries. "
            "Use a larger window_size or a smaller reverse_probability",
            func_name,
            max_reverse_probability,
            window_size,
            reverse_probability);
}

void contentDefinedCdcOneRow(
    ColumnString * out_strings,
    ColumnUInt64 * out_offsets,
    const UInt8 * data,
    size_t data_size,
    size_t window_size,
    UInt64 reverse_probability,
    bool utf8_boundaries,
    bool return_offsets)
{
    if (utf8_boundaries && !UTF8::isValidUTF8(data, data_size))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Input of UTF-8 content-defined chunking function must be valid UTF-8");

    RollingHashCDC::forEachContentDefinedChunk(
        data,
        data_size,
        window_size,
        reverse_probability,
        utf8_boundaries,
        return_offsets,
        [&](const char * ptr, size_t len)
        {
            if (out_strings)
                out_strings->insertData(ptr, len);
        },
        [&](UInt64 o)
        {
            if (out_offsets)
                out_offsets->getData().push_back(o);
        });
}

void validateContentDefinedCdcArguments(const ColumnsWithTypeAndName & arguments, const char * func_name)
{
    /// The numeric parameters are const-only: they determine chunking geometry for the whole column.
    FunctionArgumentDescriptors mandatory_args{
        {"string", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isStringOrFixedString), nullptr, "String or FixedString"},
        {"window_size", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isNativeUInt), &isColumnConst, "const UInt8/16/32/64"},
        {"reverse_probability", static_cast<FunctionArgumentDescriptor::TypeValidator>(&isNativeUInt), &isColumnConst, "const UInt8/16/32/64"},
    };
    validateFunctionArguments(func_name, arguments, mandatory_args);

    /// Value-range checks (only possible when the constants are already known).
    std::optional<size_t> window_size;
    std::optional<UInt64> reverse_probability;
    if (arguments[1].column)
        window_size = getWindowSize(arguments, func_name);
    if (arguments[2].column)
        reverse_probability = getReverseProbability(arguments, func_name);
    if (window_size && reverse_probability)
        validateReverseProbabilityForWindowSize(func_name, *window_size, *reverse_probability);
}

}

DataTypePtr FunctionContentDefinedChunks::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    validateContentDefinedCdcArguments(arguments, name);
    return std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
}

DataTypePtr FunctionContentDefinedChunksUTF8::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    validateContentDefinedCdcArguments(arguments, name);
    return std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
}

DataTypePtr FunctionContentDefinedChunkOffsets::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    validateContentDefinedCdcArguments(arguments, name);
    return std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt64>());
}

DataTypePtr FunctionContentDefinedChunkOffsetsUTF8::getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const
{
    validateContentDefinedCdcArguments(arguments, name);
    return std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt64>());
}

template <bool Utf8Boundaries, bool ReturnOffsets>
ColumnPtr executeContentDefinedCdcImpl(
    const ColumnsWithTypeAndName & arguments,
    const char * func_name,
    size_t input_rows_count)
{
    size_t window_size = getWindowSize(arguments, func_name);
    UInt64 reverse_probability = getReverseProbability(arguments, func_name);
    validateReverseProbabilityForWindowSize(func_name, window_size, reverse_probability);

    const ColumnPtr & column = arguments[0].column;

    if constexpr (ReturnOffsets)
    {
        auto col_res = ColumnArray::create(ColumnUInt64::create());
        ColumnUInt64 & res_values = assert_cast<ColumnUInt64 &>(col_res->getData());
        ColumnArray::Offsets & res_row_offsets = col_res->getOffsets();
        res_row_offsets.reserve(input_rows_count);

        if (const auto * col_string = checkAndGetColumn<ColumnString>(column.get()))
        {
            const auto & data = col_string->getChars();
            const auto & offsets = col_string->getOffsets();

            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                size_t data_size = offsets[i] - current_offset;
                contentDefinedCdcOneRow(
                    nullptr,
                    &res_values,
                    reinterpret_cast<const UInt8 *>(&data[current_offset]),
                    data_size,
                    window_size,
                    reverse_probability,
                    Utf8Boundaries,
                    true);
                res_row_offsets.push_back(res_values.size());
                current_offset = offsets[i];
            }
        }
        else if (const auto * col_fixed = checkAndGetColumn<ColumnFixedString>(column.get()))
        {
            size_t n = col_fixed->getN();
            const auto & data = col_fixed->getChars();

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const UInt8 * row_data = reinterpret_cast<const UInt8 *>(&data[i * n]);
                contentDefinedCdcOneRow(
                    nullptr, &res_values, row_data, n, window_size, reverse_probability, Utf8Boundaries, true);
                res_row_offsets.push_back(res_values.size());
            }
        }
        else
        {
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of argument of function {}",
                column->getName(),
                func_name);
        }

        return col_res;
    }
    else
    {
        auto col_res = ColumnArray::create(ColumnString::create());
        ColumnString & res_strings = assert_cast<ColumnString &>(col_res->getData());
        ColumnArray::Offsets & res_row_offsets = col_res->getOffsets();
        res_row_offsets.reserve(input_rows_count);

        if (const auto * col_string = checkAndGetColumn<ColumnString>(column.get()))
        {
            const auto & data = col_string->getChars();
            const auto & offsets = col_string->getOffsets();

            ColumnString::Offset current_offset = 0;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                size_t data_size = offsets[i] - current_offset;
                contentDefinedCdcOneRow(
                    &res_strings,
                    nullptr,
                    reinterpret_cast<const UInt8 *>(&data[current_offset]),
                    data_size,
                    window_size,
                    reverse_probability,
                    Utf8Boundaries,
                    false);
                res_row_offsets.push_back(res_strings.size());
                current_offset = offsets[i];
            }
        }
        else if (const auto * col_fixed = checkAndGetColumn<ColumnFixedString>(column.get()))
        {
            size_t n = col_fixed->getN();
            const auto & data = col_fixed->getChars();

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const UInt8 * row_data = reinterpret_cast<const UInt8 *>(&data[i * n]);
                contentDefinedCdcOneRow(
                    &res_strings, nullptr, row_data, n, window_size, reverse_probability, Utf8Boundaries, false);
                res_row_offsets.push_back(res_strings.size());
            }
        }
        else
        {
            throw Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "Illegal column {} of argument of function {}",
                column->getName(),
                func_name);
        }

        return col_res;
    }
}

ColumnPtr FunctionContentDefinedChunks::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
{
    return executeContentDefinedCdcImpl<false, false>(arguments, name, input_rows_count);
}

ColumnPtr FunctionContentDefinedChunksUTF8::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
{
    return executeContentDefinedCdcImpl<true, false>(arguments, name, input_rows_count);
}

ColumnPtr FunctionContentDefinedChunkOffsets::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
{
    return executeContentDefinedCdcImpl<false, true>(arguments, name, input_rows_count);
}

ColumnPtr FunctionContentDefinedChunkOffsetsUTF8::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const
{
    return executeContentDefinedCdcImpl<true, true>(arguments, name, input_rows_count);
}

REGISTER_FUNCTION(RollingHash)
{
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category_cdc = FunctionDocumentation::Category::StringSplitting;

    /// Fields map to generated reference (docs website, `system.functions`): description, syntax line, args, notes, return type, examples, version, category.
    FunctionDocumentation::Description cdc_chunks_desc = R"(
Content-defined chunking: split input using Buzhash; cut when `(hash % reverse_probability) == 0`.
Hash boundaries are only considered after at least `window_size` bytes of the current chunk, so chunks are usually at least `window_size` long, but the whole input or the final suffix may be shorter. Max chunk size depends on `reverse_probability` (capped).
)";
    FunctionDocumentation::Arguments cdc_args = {
        {"string", "Input string or binary data.", {"String", "FixedString"}},
        {"window_size", "Sliding window size in bytes. Must be a constant native unsigned integer in range [1, 32].", {"const UInt8/16/32/64"}},
        {"reverse_probability",
         "Unsigned divisor: cut when `(buzhash % reverse_probability) == 0`. Must be a constant native unsigned integer >= 2 and at most `2^(4 * window_size)` (no upper limit for `window_size` >= 16), so that the window has enough distinct hash values to find content-defined boundaries. Typical values: 256–65536.",
         {"const UInt8/16/32/64"}},
    };
    FunctionDocumentation::Arguments cdc_utf8_args = cdc_args;
    cdc_utf8_args[0] = {"string", "Input string. Must be valid UTF-8.", {"String", "FixedString"}};
    FunctionDocumentation::ReturnedValue cdc_chunks_ret = {"Array of substrings covering the whole input (empty array for empty string).", {"Array(String)"}};
    FunctionDocumentation::Examples cdc_chunks_ex = {
        {"Chunk binary data",
         "SELECT contentDefinedChunks('abcdefghijklmnop', 4, 5);",
         "['abcde','fghijkl','mnop']"},
    };
    FunctionDocumentation cdc_chunks_doc
        = {cdc_chunks_desc, "contentDefinedChunks(string, window_size, reverse_probability)", cdc_args, {}, cdc_chunks_ret, cdc_chunks_ex, introduced_in, category_cdc};
    factory.registerFunction<FunctionContentDefinedChunks>(cdc_chunks_doc);

    FunctionDocumentation::Description cdc_utf8_desc = R"(
Same as `contentDefinedChunks`, but cuts only at UTF-8 code point boundaries so chunks never split a multibyte character.
Input must be valid UTF-8.
)";
    FunctionDocumentation::Examples cdc_utf8_ex = {
        {"Chunk UTF-8 text without splitting multibyte characters",
         "SELECT contentDefinedChunksUTF8('привет мир', 2, 2);",
         "['п','ри','в','ет',' м','и','р']"},
    };
    FunctionDocumentation cdc_utf8_doc = {
        cdc_utf8_desc,
        "contentDefinedChunksUTF8(string, window_size, reverse_probability)",
        cdc_utf8_args,
        {},
        cdc_chunks_ret,
        cdc_utf8_ex,
        introduced_in,
        category_cdc};
    factory.registerFunction<FunctionContentDefinedChunksUTF8>(cdc_utf8_doc);

    FunctionDocumentation::Description cdc_off_desc = R"(
Returns start byte offsets of each chunk (first offset is always 0 for non-empty strings). The concatenation of substrings taken at these offsets to the next offset (or string end) covers the input.
)";
    FunctionDocumentation::ReturnedValue cdc_off_ret = {"Array of UInt64 chunk start positions.", {"Array(UInt64)"}};
    FunctionDocumentation::Examples cdc_off_ex = {
        {"Get chunk start offsets",
         "SELECT contentDefinedChunkOffsets('abcdefghijklmnop', 4, 5);",
         "[0,5,12]"},
    };
    FunctionDocumentation cdc_off_doc = {
        cdc_off_desc,
        "contentDefinedChunkOffsets(string, window_size, reverse_probability)",
        cdc_args,
        {},
        cdc_off_ret,
        cdc_off_ex,
        introduced_in,
        category_cdc};
    factory.registerFunction<FunctionContentDefinedChunkOffsets>(cdc_off_doc);

    FunctionDocumentation::Description cdc_off_utf8_desc = R"(
Same as `contentDefinedChunkOffsets`, but only allows boundaries at UTF-8 code point starts.
Input must be valid UTF-8.
)";
    FunctionDocumentation::Examples cdc_off_utf8_ex = {
        {"Get chunk start offsets at UTF-8 code point boundaries",
         "SELECT contentDefinedChunkOffsetsUTF8('привет мир', 2, 2);",
         "[0,2,6,8,12,15,17]"},
    };
    FunctionDocumentation cdc_off_utf8_doc = {
        cdc_off_utf8_desc,
        "contentDefinedChunkOffsetsUTF8(string, window_size, reverse_probability)",
        cdc_utf8_args,
        {},
        cdc_off_ret,
        cdc_off_utf8_ex,
        introduced_in,
        category_cdc};
    factory.registerFunction<FunctionContentDefinedChunkOffsetsUTF8>(cdc_off_utf8_doc);
}

}
