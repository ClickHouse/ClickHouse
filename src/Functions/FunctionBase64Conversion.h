#pragma once

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionBaseXXConversion.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Base64Codec.h>

#include <cstddef>
#include <functional>
#include <string_view>

namespace DB
{

using Base64Variant = Base64::Variant;

template<Base64Variant variant>
struct Base64EncodeTraits
{
    /// Base64 conversion is linear, so there is no size limit.
    static constexpr size_t max_input_size = 0;

    template<typename Col>
    static size_t getBufferSize(Col const& src_column)
    {
        auto const string_length = src_column.byteSize();
        auto const string_count = src_column.size();
        return ((string_length - string_count) / 3 + string_count) * 4 + string_count;
    }

    /// Base64 conversion is linear in the input length, so the cancellation callback is unused.
    static size_t perform(std::string_view src, UInt8 * dst, const std::function<void()> &, size_t &)
    {
        return Base64::encode(src.data(), src.size(), reinterpret_cast<char *>(dst), variant);
    }

    /// Encodes all rows at once, see `Base64::encodeRows`.
    static void performRows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * dst, UInt64 * dst_offsets)
    {
        Base64::encodeRows(reinterpret_cast<const char *>(chars), offsets, n, count, reinterpret_cast<char *>(dst), dst_offsets, variant);
    }
};

template<Base64Variant variant>
struct Base64DecodeTraits
{
    static constexpr bool has_size_optimization = false;
    /// Base64 conversion is linear, so there is no size limit.
    static constexpr size_t max_input_size = 0;

    /// At least `Base64::maxDecodedSize` of every row, as `Base64::decode` requires.
    template<typename Col>
    static size_t getBufferSize(Col const& src_column)
    {
        auto const string_length = src_column.byteSize();
        auto const string_count = src_column.size();
        return ((string_length - string_count) / 4 + string_count) * 3 + string_count;
    }

    /// Base64 conversion is linear in the input length, so the cancellation callback is unused.
    static std::optional<size_t> perform(std::string_view src, UInt8 * dst, const std::function<void()> &, size_t &)
    {
        return Base64::decode(src.data(), src.size(), reinterpret_cast<char *>(dst), variant);
    }

    /// Decodes all rows at once, see `Base64::decodeRows`.
    static size_t performRows(
        const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * dst, UInt64 * dst_offsets, bool empty_on_invalid)
    {
        return Base64::decodeRows(
            reinterpret_cast<const char *>(chars), offsets, n, count, reinterpret_cast<char *>(dst), dst_offsets, variant, empty_on_invalid);
    }
};

}
