#include <DataTypes/DataTypeMapHelpers.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/LowCardinalityValueIndex.h>
#include <Core/Block.h>
#include <Core/CompareHelper.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeMap.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <base/memcmpSmall.h>
#include <base/sort.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// A sentinel value meaning "key not found in this row".
constexpr size_t KEY_NOT_FOUND = std::numeric_limits<size_t>::max();

/// ---------------------------------------------------------------------------
/// Phase 1: Find the position of the requested key in each row.
///
/// Builds `matched_positions[i]` = flat index into the keys/values column
/// of the first key matching `key` in row (start + i), or KEY_NOT_FOUND.
/// ---------------------------------------------------------------------------

/// Generic key matcher that uses virtual compareAt. Used as a fallback
/// when the key column type is not one of the specialized types.
struct KeyMatcherGeneric
{
    const IColumn & keys_column;
    const IColumn & key;

    [[nodiscard]] bool match(size_t keys_row) const
    {
        /// The direction hint must not be zero. When exactly one side is a `NaN`, or a NULL of a
        /// `Nullable` nested in the key, `compareAt` answers with the hint itself, so a zero hint
        /// reports them as equal to every other value: a row holding such a key would match any
        /// requested key, and requesting such a key would match any key.
        return keys_column.compareAt(keys_row, 0, key, 1) == 0;
    }
};

/// Specialized key matcher for columns holding a flat array of values (ColumnVector,
/// ColumnDecimal). Compares values directly without virtual dispatch.
template <typename ColumnType>
struct KeyMatcherVector
{
    using T = typename ColumnType::ValueType;

    typename ColumnType::ContainerView data;
    T key_value;

    [[nodiscard]] bool match(size_t keys_row) const
    {
        /// `CompareHelper` is a plain `==` for every type but the floating point ones, where it
        /// keeps the matcher in agreement with `KeyMatcherGeneric`: a `NaN` key is found by a
        /// requested `NaN` and by nothing else.
        return CompareHelper<T>::equals(data[keys_row], key_value, 1);
    }
};

/// Specialized key matcher for ColumnString. Compares string data directly
/// using size check + memcmp, avoiding virtual dispatch and assert_cast.
struct KeyMatcherString
{
    ColumnString::CharsView chars;
    ColumnString::OffsetsView string_offsets;
    const char * key_data;
    size_t key_size;

    [[nodiscard]] bool match(size_t keys_row) const
    {
        size_t offset = string_offsets[ssize_t(keys_row) - 1];
        size_t size = string_offsets[keys_row] - offset;
        if (size != key_size)
            return false;
        return memcmp(&chars[offset], key_data, key_size) == 0;
    }
};

/// Specialized key matcher for ColumnFixedString. Compares fixed-size data
/// directly using memcmpSmallAllowOverflow15.
struct KeyMatcherFixedString
{
    ColumnFixedString::CharsView chars;
    size_t n;
    const UInt8 * key_data;

    [[nodiscard]] bool match(size_t keys_row) const
    {
        return memcmpSmallAllowOverflow15(&chars[keys_row * n], key_data, n) == 0;
    }
};

/// Specialized key matcher for ColumnLowCardinality. The requested key is resolved to its dictionary
/// position once, so a key is matched without comparing the key values.
template <typename IndexType>
struct KeyMatcherLowCardinality
{
    const IndexType * indexes;
    IndexType key_index;

    [[nodiscard]] bool match(size_t keys_row) const
    {
        return indexes[keys_row] == key_index;
    }
};

/// The core position-finding loop, parametrized by Matcher type.
/// For each row in [start, end), finds the flat index of the matching key.
///
/// `m[key]` returns the value of the FIRST occurrence of the key in the row, so
/// each row is scanned left to right and the first match is taken. Duplicate keys
/// in a Map are a legal (if degenerate) state, so a position-prediction shortcut
/// across rows is not used: it could accept a later duplicate at the predicted
/// offset while an earlier occurrence exists, yielding a value that depends on the
/// preceding rows in the block (see issue #111203). Ruling out an earlier duplicate
/// still requires scanning from the start, so there is no correct constant-time
/// shortcut to prefer over the scan.
template <typename Matcher>
void findKeyPositions(
    ColumnArray::OffsetsView offsets,
    const Matcher & matcher,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions)
{
    size_t num_rows = end - start;
    matched_positions.resize(num_rows);

    for (size_t i = start; i < end; ++i)
    {
        size_t positions_row_idx = i - start;
        size_t offset_start = offsets[ssize_t(i) - 1];
        size_t offset_end = offsets[i];

        matched_positions[positions_row_idx] = KEY_NOT_FOUND;
        for (size_t j = offset_start; j < offset_end; ++j)
        {
            if (matcher.match(j))
            {
                matched_positions[positions_row_idx] = j;
                break;
            }
        }
    }
}

/// The value of the single-row key column, if the key is a String or a FixedString,
/// possibly wrapped in LowCardinality.
std::optional<std::string_view> tryGetStringKey(const IColumn & key)
{
    const IColumn * key_values = &key;
    if (const auto * key_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&key))
        key_values = key_low_cardinality->getDictionary().getNestedNotNullableColumn().get();

    if (!typeid_cast<const ColumnString *>(key_values) && !typeid_cast<const ColumnFixedString *>(key_values))
        return {};

    return key.getDataAt(0);
}

/// Finds the key positions by comparing dictionary positions when the keys are LowCardinality.
/// Returns false if the key column types are not supported, leaving it to the generic matcher.
bool tryFindKeyPositionsLowCardinality(
    const IColumn & keys_column,
    ColumnArray::OffsetsView offsets,
    const IColumn & key,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions)
{
    const auto * keys_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&keys_column);
    if (!keys_low_cardinality)
        return false;

    auto key_value = tryGetStringKey(key);
    if (!key_value)
        return false;

    auto lookup_result = callWithLowCardinalityValueIndex(
        *keys_low_cardinality,
        *key_value,
        [&](const auto * indexes, auto key_index)
        {
            KeyMatcherLowCardinality<decltype(key_index)> matcher{indexes, key_index};
            findKeyPositions(offsets, matcher, start, end, matched_positions);
        });

    if (lookup_result == LowCardinalityValueLookupResult::Unsupported)
        return false;

    if (lookup_result == LowCardinalityValueLookupResult::NotFound)
    {
        matched_positions.clear();
        matched_positions.resize_fill(end - start, KEY_NOT_FOUND);
    }

    return true;
}

/// Fast lookup for strictly ascending unique UTF-8 `ColumnString` keys (guaranteed when a part
/// carries the `map_normalize_keys` stamp). Because duplicate keys are absent, a cross-row
/// relative-offset prediction is exact (O(1) on schema-stable rows) and narrows any miss before
/// choosing early-exit linear scan (small slices) or `lower_bound` binary search (wide slices).
void findKeyPositionsStringSorted(
    const ColumnString & keys_column,
    ColumnArray::OffsetsView offsets,
    std::string_view target,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions)
{
    constexpr size_t BINARY_SEARCH_THRESHOLD = 16;
    const size_t num_rows = end - start;
    matched_positions.resize(num_rows);
    size_t prev_rel = 0;

    for (size_t i = 0; i < num_rows; ++i)
    {
        const size_t row = start + i;
        const size_t row_begin = offsets[ssize_t(row) - 1];
        const size_t row_end = offsets[row];
        const size_t row_len = row_end - row_begin;
        if (row_len == 0)
        {
            matched_positions[i] = KEY_NOT_FOUND;
            continue;
        }

        size_t lo = row_begin;
        size_t hi = row_end;
        if (prev_rel < row_len)
        {
            const size_t cand_pos = row_begin + prev_rel;
            const int cmp = keys_column.getDataAt(cand_pos).compare(target);
            if (cmp == 0)
            {
                matched_positions[i] = cand_pos;
                continue;
            }
            if (cmp < 0)
                lo = cand_pos + 1;
            else
                hi = cand_pos;
        }

        size_t found = KEY_NOT_FOUND;
        if (hi - lo < BINARY_SEARCH_THRESHOLD)
        {
            for (size_t pos = lo; pos < hi; ++pos)
            {
                const int cmp = keys_column.getDataAt(pos).compare(target);
                if (cmp >= 0)
                {
                    if (cmp == 0)
                    {
                        found = pos;
                        prev_rel = pos - row_begin;
                    }
                    break;
                }
            }
        }
        else
        {
            const size_t search_end = hi;
            while (lo < hi)
            {
                const size_t mid = lo + ((hi - lo) >> 1);
                if (keys_column.getDataAt(mid) < target)
                    lo = mid + 1;
                else
                    hi = mid;
            }
            if (lo < search_end && keys_column.getDataAt(lo) == target)
            {
                found = lo;
                prev_rel = lo - row_begin;
            }
        }
        matched_positions[i] = found;
    }
}

/// Dispatches to the appropriate specialized matcher based on the key column type,
/// then calls findKeyPositions (or findKeyPositionsStringSorted when keys are normalized).
void findKeyPositionsDispatch(
    const IColumn & keys_column,
    ColumnArray::OffsetsView offsets,
    const IColumn & key,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions,
    bool sorted_keys)
{
    TypeIndex type_id = keys_column.getDataType();

    switch (type_id)
    {
#define DISPATCH_COLUMN(T, ColType) \
        case TypeIndex::T: \
        { \
            const auto & typed_col = assert_cast<const ColType &>(keys_column); \
            const auto & key_col = assert_cast<const ColType &>(key); \
            KeyMatcherVector<ColType> matcher{typed_col.getData(), key_col.getData()[0]}; \
            findKeyPositions(offsets, matcher, start, end, matched_positions); \
            return; \
        }
#define DISPATCH_VECTOR(T) DISPATCH_COLUMN(T, ColumnVector<T>)
#define DISPATCH_DECIMAL(T) DISPATCH_COLUMN(T, ColumnDecimal<T>)

        DISPATCH_VECTOR(UInt8)
        DISPATCH_VECTOR(UInt16)
        DISPATCH_VECTOR(UInt32)
        DISPATCH_VECTOR(UInt64)
        DISPATCH_VECTOR(UInt128)
        DISPATCH_VECTOR(UInt256)
        DISPATCH_VECTOR(Int8)
        DISPATCH_VECTOR(Int16)
        DISPATCH_VECTOR(Int32)
        DISPATCH_VECTOR(Int64)
        DISPATCH_VECTOR(Int128)
        DISPATCH_VECTOR(Int256)
        DISPATCH_VECTOR(BFloat16)
        DISPATCH_VECTOR(Float32)
        DISPATCH_VECTOR(Float64)
        DISPATCH_VECTOR(UUID)
        DISPATCH_VECTOR(IPv4)
        DISPATCH_VECTOR(IPv6)
        DISPATCH_DECIMAL(Decimal32)
        DISPATCH_DECIMAL(Decimal64)
        DISPATCH_DECIMAL(Decimal128)
        DISPATCH_DECIMAL(Decimal256)
        DISPATCH_DECIMAL(DateTime64)
        DISPATCH_DECIMAL(Time64)
#undef DISPATCH_DECIMAL
#undef DISPATCH_VECTOR
#undef DISPATCH_COLUMN

        case TypeIndex::String:
        {
            const auto & typed_col = assert_cast<const ColumnString &>(keys_column);
            const auto & key_col = assert_cast<const ColumnString &>(key);
            auto key_ref = key_col.getDataAt(0);
            if (sorted_keys)
            {
                findKeyPositionsStringSorted(typed_col, offsets, key_ref, start, end, matched_positions);
                return;
            }
            KeyMatcherString matcher{typed_col.getChars(), typed_col.getOffsets(), key_ref.data(), key_ref.size()};
            findKeyPositions(offsets, matcher, start, end, matched_positions);
            return;
        }
        case TypeIndex::FixedString:
        {
            const auto & typed_col = assert_cast<const ColumnFixedString &>(keys_column);
            const auto & key_col = assert_cast<const ColumnFixedString &>(key);
            KeyMatcherFixedString matcher{typed_col.getChars(), typed_col.getN(), key_col.getChars().data()};
            findKeyPositions(offsets, matcher, start, end, matched_positions);
            return;
        }
        case TypeIndex::LowCardinality:
        {
            if (tryFindKeyPositionsLowCardinality(keys_column, offsets, key, start, end, matched_positions))
                return;
            break;
        }
        default:
            break;
    }

    /// Fallback: generic matcher using virtual compareAt.
    KeyMatcherGeneric matcher{keys_column, key};
    findKeyPositions(offsets, matcher, start, end, matched_positions);
}

/// ---------------------------------------------------------------------------
/// Phase 2: Extract values at the matched positions.
///
/// For each row, if matched_positions[i] != KEY_NOT_FOUND, copy the value from
/// values_column at that flat index into result. Otherwise, insert a default.
/// ---------------------------------------------------------------------------

/// Generic value extractor using virtual insertFrom / insertDefault.
void extractValuesGeneric(
    const IColumn & values_column,
    IColumn & result,
    PaddedSpan<const size_t> matched_positions)
{
    result.reserve(result.size() + matched_positions.size());
    for (size_t pos : matched_positions)
    {
        if (pos != KEY_NOT_FOUND)
            result.insertFrom(values_column, pos);
        else
            result.insertDefault();
    }
}

/// Specialized value extractor for columns holding a flat array of values (ColumnVector,
/// ColumnDecimal), with optional Nullable support.
/// If src_null_map / dst_null_map are non-null, propagates null flags.
/// For missing keys, inserts a default value and sets the null flag to 1.
template <typename ColumnType>
void extractValuesVector(
    const ColumnType & values_column,
    ColumnType & result,
    PaddedSpan<const size_t> matched_positions,
    std::optional<NullMapView> src_null_map = std::nullopt,
    NullMap * dst_null_map = nullptr)
{
    using T = typename ColumnType::ValueType;

    const auto & src_data = values_column.getData();
    auto & dst_data = result.getData();
    size_t old_size = dst_data.size();
    size_t num_rows = matched_positions.size();
    dst_data.resize(old_size + num_rows);
    if (dst_null_map)
        dst_null_map->resize(old_size + num_rows);

    for (size_t i = 0; i < num_rows; ++i)
    {
        size_t pos = matched_positions[i];
        if (pos != KEY_NOT_FOUND)
        {
            dst_data[old_size + i] = src_data[pos];
            if (dst_null_map)
                (*dst_null_map)[old_size + i] = src_null_map ? (*src_null_map)[pos] : static_cast<UInt8>(0);
        }
        else
        {
            dst_data[old_size + i] = T{};
            if (dst_null_map)
                (*dst_null_map)[old_size + i] = static_cast<UInt8>(1);
        }
    }
}

/// Specialized value extractor for ColumnString, with optional Nullable support.
/// Two-pass approach: first pass computes offsets, total chars size, and fills null map;
/// second pass re-iterates matched_positions to copy string data.
void extractValuesString(
    const ColumnString & values_column,
    ColumnString & result,
    PaddedSpan<const size_t> matched_positions,
    std::optional<NullMapView> src_null_map = std::nullopt,
    NullMap * dst_null_map = nullptr)
{
    const auto & src_chars = values_column.getChars();
    const auto & src_offsets = values_column.getOffsets();
    auto & dst_chars = result.getChars();
    auto & dst_offsets = result.getOffsets();

    size_t old_offsets_size = dst_offsets.size();
    size_t num_rows = matched_positions.size();

    dst_offsets.resize(old_offsets_size + num_rows);
    if (dst_null_map)
        dst_null_map->resize(dst_null_map->size() + num_rows);

    /// First pass: compute result offsets, total chars size, and fill null map.
    /// total_chars_size must start from the existing chars size because
    /// ColumnString offsets are absolute positions into the chars array.
    size_t old_chars_size = dst_chars.size();
    size_t total_chars_size = old_chars_size;
    for (size_t i = 0; i < num_rows; ++i)
    {
        size_t pos = matched_positions[i];
        if (pos != KEY_NOT_FOUND)
        {
            total_chars_size += src_offsets[pos] - src_offsets[ssize_t(pos) - 1];
            if (dst_null_map)
                (*dst_null_map)[old_offsets_size + i] = src_null_map ? (*src_null_map)[pos] : static_cast<UInt8>(0);
        }
        else
        {
            if (dst_null_map)
                (*dst_null_map)[old_offsets_size + i] = static_cast<UInt8>(1);
        }
        dst_offsets[old_offsets_size + i] = total_chars_size;
    }

    /// Second pass: resize chars once and copy string data.
    dst_chars.resize(total_chars_size);
    size_t current_offset = old_chars_size;
    for (size_t i = 0; i < num_rows; ++i)
    {
        size_t pos = matched_positions[i];
        if (pos != KEY_NOT_FOUND)
        {
            size_t src_offset = src_offsets[ssize_t(pos) - 1];
            size_t src_size = src_offsets[pos] - src_offset;
            memcpy(&dst_chars[current_offset], &src_chars[src_offset], src_size);
            current_offset += src_size;
        }
    }
}

/// Specialized value extractor for ColumnFixedString, with optional Nullable support.
void extractValuesFixedString(
    const ColumnFixedString & values_column,
    ColumnFixedString & result,
    PaddedSpan<const size_t> matched_positions,
    std::optional<NullMapView> src_null_map = std::nullopt,
    NullMap * dst_null_map = nullptr)
{
    size_t n = values_column.getN();
    const auto & src_chars = values_column.getChars();
    auto & dst_chars = result.getChars();
    size_t num_rows = matched_positions.size();

    size_t old_chars_size = dst_chars.size();
    size_t old_num_rows = old_chars_size / n;
    dst_chars.resize(old_chars_size + num_rows * n);
    if (dst_null_map)
        dst_null_map->resize(old_num_rows + num_rows);

    for (size_t i = 0; i < num_rows; ++i)
    {
        size_t pos = matched_positions[i];
        if (pos != KEY_NOT_FOUND)
        {
            memcpy(&dst_chars[old_chars_size + i * n], &src_chars[pos * n], n);
            if (dst_null_map)
                (*dst_null_map)[old_num_rows + i] = src_null_map ? (*src_null_map)[pos] : static_cast<UInt8>(0);
        }
        else
        {
            memset(&dst_chars[old_chars_size + i * n], 0, n);
            if (dst_null_map)
                (*dst_null_map)[old_num_rows + i] = static_cast<UInt8>(1);
        }
    }
}

/// Dispatches to the appropriate specialized value extractor based on the value column type.
/// For Nullable columns, unwraps to the nested column and passes null map pointers
/// to the same extractors used for non-nullable columns.
void extractValuesDispatch(
    const IColumn & values_column,
    IColumn & result,
    PaddedSpan<const size_t> matched_positions)
{
    /// Unwrap Nullable if present to get the underlying data column and null maps.
    const IColumn * data_column = &values_column;
    IColumn * result_data_column = &result;
    std::optional<NullMapView> src_null_map;
    NullMap * dst_null_map = nullptr;

    if (const auto * nullable_values = typeid_cast<const ColumnNullable *>(&values_column))
    {
        auto & nullable_result = assert_cast<ColumnNullable &>(result);
        data_column = &nullable_values->getNestedColumn();
        result_data_column = &nullable_result.getNestedColumn();
        src_null_map = nullable_values->tryGetNullMapData();
        dst_null_map = &nullable_result.getNullMapData();
    }

    TypeIndex type_id = data_column->getDataType();

    switch (type_id)
    {
#define DISPATCH_COLUMN(T, ColType) \
        case TypeIndex::T: \
        { \
            extractValuesVector( \
                assert_cast<const ColType &>(*data_column), \
                assert_cast<ColType &>(*result_data_column), \
                matched_positions, src_null_map, dst_null_map); \
            return; \
        }
#define DISPATCH_VECTOR(T) DISPATCH_COLUMN(T, ColumnVector<T>)
#define DISPATCH_DECIMAL(T) DISPATCH_COLUMN(T, ColumnDecimal<T>)

        DISPATCH_VECTOR(UInt8)
        DISPATCH_VECTOR(UInt16)
        DISPATCH_VECTOR(UInt32)
        DISPATCH_VECTOR(UInt64)
        DISPATCH_VECTOR(UInt128)
        DISPATCH_VECTOR(UInt256)
        DISPATCH_VECTOR(Int8)
        DISPATCH_VECTOR(Int16)
        DISPATCH_VECTOR(Int32)
        DISPATCH_VECTOR(Int64)
        DISPATCH_VECTOR(Int128)
        DISPATCH_VECTOR(Int256)
        DISPATCH_VECTOR(BFloat16)
        DISPATCH_VECTOR(Float32)
        DISPATCH_VECTOR(Float64)
        DISPATCH_VECTOR(UUID)
        DISPATCH_VECTOR(IPv4)
        DISPATCH_VECTOR(IPv6)
        DISPATCH_DECIMAL(Decimal32)
        DISPATCH_DECIMAL(Decimal64)
        DISPATCH_DECIMAL(Decimal128)
        DISPATCH_DECIMAL(Decimal256)
        DISPATCH_DECIMAL(DateTime64)
        DISPATCH_DECIMAL(Time64)
#undef DISPATCH_DECIMAL
#undef DISPATCH_VECTOR
#undef DISPATCH_COLUMN

        case TypeIndex::String:
        {
            extractValuesString(
                assert_cast<const ColumnString &>(*data_column),
                assert_cast<ColumnString &>(*result_data_column),
                matched_positions, src_null_map, dst_null_map);
            return;
        }
        case TypeIndex::FixedString:
        {
            extractValuesFixedString(
                assert_cast<const ColumnFixedString &>(*data_column),
                assert_cast<ColumnFixedString &>(*result_data_column),
                matched_positions, src_null_map, dst_null_map);
            return;
        }
        default:
        {
            /// Fallback for all other column types (handles both Nullable and non-Nullable).
            extractValuesGeneric(values_column, result, matched_positions);
        }
    }
}

}

void extractKeyValueFromMap(
    const IColumn & nested_column,
    const IColumn & key,
    IColumn & result,
    size_t start,
    size_t end,
    bool sorted_keys)
{
    const auto & array_column = assert_cast<const ColumnArray &>(nested_column);
    const auto & tuple_column = assert_cast<const ColumnTuple &>(array_column.getData());
    const auto & offsets = array_column.getOffsets();
    const auto & keys_column = tuple_column.getColumn(0);
    const auto & values_column = tuple_column.getColumn(1);

    /// Phase 1: find the position of the requested key in each row.
    PaddedPODArray<size_t> matched_positions;
    findKeyPositionsDispatch(keys_column, offsets, key, start, end, matched_positions, sorted_keys);

    /// Phase 2: extract values at the matched positions.
    extractValuesDispatch(values_column, result, matched_positions);
}

namespace
{

constexpr std::string_view map_key_marker = ".key_";

}

std::optional<std::pair<String, String>> tryParseMapSubcolumnName(
    const String & column_name, const IsShadowingColumn & is_shadowing_column)
{
    auto pos = column_name.find(map_key_marker);
    if (pos == String::npos)
        return std::nullopt;

    if (is_shadowing_column(column_name))
        return std::nullopt;

    auto map_column_name = column_name.substr(0, pos);
    auto serialized_key = column_name.substr(pos + map_key_marker.size());
    return std::pair{std::move(map_column_name), std::move(serialized_key)};
}

namespace
{

struct MapKeyEntry
{
    const UInt8 * data;
    size_t size;
    size_t pos;
};

/// Normalize a monotonic row `[begin, end)` in linear time without sorting:
/// - strictly ascending: bulk `iota`
/// - weakly ascending (sorted with duplicates): forward keep-first deduplication
/// - weakly descending (reversed, with or without duplicates): reverse keep-first deduplication
/// Returns false when the row is not monotonic and needs sorting.
bool tryNormalizeMonotonicRow(
    const ColumnString & keys,
    size_t begin,
    size_t end,
    ColumnUInt64::Container & positions)
{
    const size_t len = end - begin;
    if (len <= 1)
    {
        if (len == 1)
            positions.push_back(begin);
        return true;
    }

    size_t i = begin + 1;
    int first_cmp = 0;
    while (i < end)
    {
        first_cmp = keys.compareAt(i - 1, i, keys, 1);
        if (first_cmp >= 0)
            break;
        ++i;
    }

    if (i == end)
    {
        const size_t old_size = positions.size();
        positions.resize(old_size + len);
        iota(positions.data() + old_size, len, static_cast<UInt64>(begin));
        return true;
    }

    if (first_cmp == 0)
    {
        size_t j = i + 1;
        while (j < end && keys.compareAt(j - 1, j, keys, 1) <= 0)
            ++j;
        if (j == end)
        {
            positions.push_back(begin);
            for (size_t k = begin + 1; k < end; ++k)
                if (keys.compareAt(k - 1, k, keys, 1) != 0)
                    positions.push_back(k);
            return true;
        }
    }

    if (i == begin + 1)
    {
        size_t j = begin + 2;
        while (j < end && keys.compareAt(j - 1, j, keys, 1) >= 0)
            ++j;
        if (j == end)
        {
            /// Scanning right-to-left and keeping positions where `idx == begin` or `keys[idx - 1] != keys[idx]`
            /// emits the earliest occurrence of each distinct key in strictly ascending order.
            for (size_t k = end; k > begin; --k)
            {
                const size_t idx = k - 1;
                if (idx == begin || keys.compareAt(idx - 1, idx, keys, 1) != 0)
                    positions.push_back(idx);
            }
            return true;
        }
    }

    return false;
}

ColumnPtr normalizeMapRows(const ColumnPtr & column, const ColumnMap & map)
{
    ColumnPtr full_keys_ptr = map.getNestedData().getColumnPtr(0)->convertToFullIfWrapped();
    const auto & keys = checkAndGetColumn<ColumnString>(*full_keys_ptr);
    const auto & offsets = map.getNestedColumn().getOffsets();

    auto is_canonical = [&](size_t begin, size_t end)
    {
        for (size_t i = begin + 1; i < end; ++i)
            if (keys.compareAt(i - 1, i, keys, 1) >= 0)
                return false;
        return true;
    };

    size_t first_unordered = 0;
    while (first_unordered < offsets.size() && is_canonical(offsets[ssize_t(first_unordered) - 1], offsets[first_unordered]))
        ++first_unordered;
    if (first_unordered == offsets.size())
        return column;

    auto perm = ColumnUInt64::create();
    auto & positions = perm->getData();
    positions.reserve(keys.size());
    auto new_offsets = ColumnArray::ColumnOffsets::create(offsets.size());
    auto & new_offsets_data = new_offsets->getData();

    /// Copy already-canonical prefix in bulk before normalizing from `first_unordered`.
    if (first_unordered > 0)
    {
        const size_t prefix_elems = offsets[first_unordered - 1];
        if (prefix_elems > 0)
        {
            positions.resize(prefix_elems);
            iota(positions.data(), prefix_elems, UInt64(0));
        }
        std::copy_n(offsets.data(), first_unordered, new_offsets_data.data());
    }

    const UInt8 * key_chars = keys.getChars().data();
    const auto & key_offsets = keys.getOffsets();
    PODArrayWithStackMemory<MapKeyEntry, 4096> row_entries;

    /// `::stableSort` preserves original order on equal keys, so the first occurrence supplies the value.
    auto entry_less = [](const MapKeyEntry & lhs, const MapKeyEntry & rhs)
    {
        return memcmpSmallAllowOverflow15(lhs.data, lhs.size, rhs.data, rhs.size) < 0;
    };

    for (size_t row = first_unordered; row < offsets.size(); ++row)
    {
        const size_t begin = offsets[ssize_t(row) - 1];
        const size_t end = offsets[row];
        if (!tryNormalizeMonotonicRow(keys, begin, end, positions))
        {
            const size_t len = end - begin;
            row_entries.resize(len);
            for (size_t i = 0; i < len; ++i)
            {
                const size_t str_begin = key_offsets[ssize_t(begin + i) - 1];
                row_entries[i] = {key_chars + str_begin, key_offsets[begin + i] - str_begin, begin + i};
            }
            ::stableSort(row_entries.begin(), row_entries.end(), entry_less);
            for (size_t k = 0; k < len; ++k)
                if (k == 0 || !memequalSmallAllowOverflow15(row_entries[k].data, row_entries[k].size, row_entries[k - 1].data, row_entries[k - 1].size))
                    positions.push_back(row_entries[k].pos);
        }
        new_offsets_data[row] = positions.size();
    }

    const auto & values = map.getNestedData().getColumn(1);
    return ColumnMap::create(keys.index(*perm, 0), values.index(*perm, 0), std::move(new_offsets));
}

ColumnPtr normalizeMapColumnImpl(const ColumnPtr & column, const IDataType & type)
{
    if (const auto * col_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        auto normalized = normalizeMapColumnImpl(col_const->getDataColumnPtr(), type);
        if (normalized.get() == col_const->getDataColumnPtr().get())
            return column;
        return ColumnConst::create(normalized, col_const->size());
    }
    if (const auto * col_sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        auto normalized = normalizeMapColumnImpl(col_sparse->getValuesPtr(), type);
        if (normalized.get() == col_sparse->getValuesPtr().get())
            return column;
        return ColumnSparse::create(normalized, col_sparse->getOffsetsPtr(), col_sparse->size());
    }
    if (const auto * col_replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        auto normalized = normalizeMapColumnImpl(col_replicated->getNestedColumn(), type);
        if (normalized.get() == col_replicated->getNestedColumn().get())
            return column;
        return ColumnReplicated::create(normalized, col_replicated->getIndexesColumn());
    }

    const auto * map = typeid_cast<const ColumnMap *>(column.get());
    if (!map)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ColumnMap for {}, got {}", type.getName(), column->getName());

    return normalizeMapRows(column, *map);
}

}

ColumnPtr normalizeMapColumnKeys(const ColumnPtr & column, const IDataType & type)
{
    if (!column || !DataTypeMap::isNormalizableMapType(type))
        return column;

    return normalizeMapColumnImpl(column, type);
}

void normalizeBlockMapKeys(Block & block, const NamesAndTypesList & physical_columns)
{
    for (auto & col : block)
        if (col.column && col.type && DataTypeMap::isNormalizableMapType(*col.type) && physical_columns.contains(col.name))
            col.column = normalizeMapColumnImpl(col.column, *col.type);
}

}
