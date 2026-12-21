#include <DataTypes/DataTypeMapHelpers.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/LowCardinalityValueIndex.h>
#include <Core/CompareHelper.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Serializations/SerializationMap.h>
#include <Common/assert_cast.h>
#include <base/memcmpSmall.h>


namespace DB
{

namespace
{

/// A sentinel value meaning "key not found in this row".
constexpr size_t KEY_NOT_FOUND = MAP_KEY_NOT_FOUND;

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

/// Dispatches to the appropriate specialized matcher based on the key column type,
/// then calls findKeyPositions with that matcher.
void findKeyPositionsDispatch(
    const IColumn & keys_column,
    ColumnArray::OffsetsView offsets,
    const IColumn & key,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions)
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

void findKeyPositionsInMap(
    const IColumn & keys_column,
    ColumnArray::OffsetsView offsets,
    const IColumn & key,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions)
{
    findKeyPositionsDispatch(keys_column, offsets, key, start, end, matched_positions);
}

bool isMapOrArrayOfMap(const IDataType & type)
{
    const IDataType * cur = &type;
    while (const auto * arr = typeid_cast<const DataTypeArray *>(cur))
        cur = arr->getNestedType().get();
    return typeid_cast<const DataTypeMap *>(cur) != nullptr;
}

void extractKeyValueFromMap(
    const IColumn & nested_column,
    const IColumn & key,
    IColumn & result,
    size_t start,
    size_t end)
{
    const auto & array_column = assert_cast<const ColumnArray &>(nested_column);
    const auto & tuple_column = assert_cast<const ColumnTuple &>(array_column.getData());
    const auto & offsets = array_column.getOffsets();
    const auto & keys_column = tuple_column.getColumn(0);
    const auto & values_column = tuple_column.getColumn(1);

    /// Phase 1: find the position of the requested key in each row.
    PaddedPODArray<size_t> matched_positions;
    findKeyPositionsDispatch(keys_column, offsets, key, start, end, matched_positions);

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

struct ResolvedMapKeySubcolumn
{
    String owner_subcolumn_name;
    String key_subcolumn_name;
    DataTypePtr owner_type;
    DataTypePtr value_type;
};

DataTypePtr wrapInArrays(DataTypePtr type, size_t array_depth)
{
    for (size_t i = 0; i < array_depth; ++i)
        type = make_intrusive<DataTypeArray>(std::move(type));
    return type;
}

std::optional<ResolvedMapKeySubcolumn> tryResolveMapKeySubcolumnViaInfo(
    const IDataType & root_type, std::string_view subcolumn_name)
{
    auto info = root_type.tryGetSubcolumnInfo(subcolumn_name);
    if (!info || !SerializationMap::isKeyValueSubcolumn(info->substreams_path))
        return std::nullopt;

    const auto & key_subcolumn_name = info->substreams_path.back().name_of_substream;
    String owner_subcolumn;
    if (subcolumn_name != key_subcolumn_name)
    {
        if (subcolumn_name.size() <= key_subcolumn_name.size() + 1
            || !subcolumn_name.ends_with(key_subcolumn_name)
            || subcolumn_name[subcolumn_name.size() - key_subcolumn_name.size() - 1] != '.')
            return std::nullopt;
        owner_subcolumn = String(subcolumn_name.substr(0, subcolumn_name.size() - key_subcolumn_name.size() - 1));
    }

    DataTypePtr owner_type = owner_subcolumn.empty()
        ? root_type.getPtr()
        : root_type.tryGetSubcolumnType(owner_subcolumn);
    if (!owner_type || !info->data.type)
        return std::nullopt;

    return ResolvedMapKeySubcolumn{
        std::move(owner_subcolumn),
        key_subcolumn_name,
        std::move(owner_type),
        info->data.type,
    };
}

/// Walks `root_type` directly along `subcolumn_name` in O(path_depth) without calling
/// `getDefaultSerialization`, `forEachSubcolumn`, or schema-wide `IDataType::equals`.
/// Returns the enclosing `Map` (or `Array(...Map...)`) owner and resolved value type
/// iff `subcolumn_name` terminates at a `DataTypeMap` dynamic `key_<k>` subcolumn.
std::optional<ResolvedMapKeySubcolumn> tryResolveMapKeySubcolumnInTypeImpl(
    const IDataType & root_type,
    const IDataType * cur,
    std::string_view full_subcolumn_name,
    std::string_view remaining,
    size_t outer_array_depth,
    bool has_nullable_ancestor)
{
    if (!cur || remaining.empty())
        return std::nullopt;

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(cur))
    {
        return tryResolveMapKeySubcolumnInTypeImpl(
            root_type,
            nullable_type->getNestedType().get(),
            full_subcolumn_name,
            remaining,
            outer_array_depth,
            /*has_nullable_ancestor=*/ true);
    }

    size_t local_array_depth = 0;
    const IDataType * unwrapped = cur;
    while (const auto * arr = typeid_cast<const DataTypeArray *>(unwrapped))
    {
        ++local_array_depth;
        unwrapped = arr->getNestedType().get();
    }

    if (const auto * map_type = typeid_cast<const DataTypeMap *>(unwrapped))
    {
        if (!map_type->canResolveDynamicSubcolumn(remaining))
            return std::nullopt;

        if (has_nullable_ancestor)
            return tryResolveMapKeySubcolumnViaInfo(root_type, full_subcolumn_name);

        String owner_subcolumn;
        if (remaining.size() < full_subcolumn_name.size())
        {
            const size_t prefix_len = full_subcolumn_name.size() - remaining.size();
            if (prefix_len < 2 || full_subcolumn_name[prefix_len - 1] != '.')
                return std::nullopt;
            owner_subcolumn = String(full_subcolumn_name.substr(0, prefix_len - 1));
        }

        DataTypePtr owner_type = wrapInArrays(cur->getPtr(), outer_array_depth);
        DataTypePtr value_type = wrapInArrays(map_type->getValueType(), outer_array_depth + local_array_depth);
        return ResolvedMapKeySubcolumn{
            std::move(owner_subcolumn),
            String(remaining),
            std::move(owner_type),
            std::move(value_type),
        };
    }

    outer_array_depth += local_array_depth;
    cur = unwrapped;

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(cur))
    {
        return tryResolveMapKeySubcolumnInTypeImpl(
            root_type,
            nullable_type->getNestedType().get(),
            full_subcolumn_name,
            remaining,
            outer_array_depth,
            /*has_nullable_ancestor=*/ true);
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(cur))
    {
        for (size_t dot = remaining.find('.'); dot != std::string_view::npos; dot = remaining.find('.', dot + 1))
        {
            if (auto pos = tuple_type->tryGetPositionByName(remaining.substr(0, dot)))
            {
                if (auto res = tryResolveMapKeySubcolumnInTypeImpl(
                        root_type,
                        tuple_type->getElement(*pos).get(),
                        full_subcolumn_name,
                        remaining.substr(dot + 1),
                        outer_array_depth,
                        has_nullable_ancestor))
                    return res;
            }
        }
        return std::nullopt;
    }

    if (const auto * obj_type = typeid_cast<const DataTypeObject *>(cur))
    {
        const auto & typed_paths = obj_type->getTypedPaths();
        for (size_t dot = remaining.find('.'); dot != std::string_view::npos; dot = remaining.find('.', dot + 1))
        {
            if (auto it = typed_paths.find(String(remaining.substr(0, dot))); it != typed_paths.end())
            {
                if (auto res = tryResolveMapKeySubcolumnInTypeImpl(
                        root_type,
                        it->second.get(),
                        full_subcolumn_name,
                        remaining.substr(dot + 1),
                        outer_array_depth,
                        has_nullable_ancestor))
                    return res;
            }
        }
        /// Explicit dynamic JSON type hints (e.g. `j.path.:Map(String, Int32).key_a`) are rare
        /// and contain `.:`; only delegate to full subcolumn resolution in that case.
        if (remaining.contains(".:"))
            return tryResolveMapKeySubcolumnViaInfo(root_type, full_subcolumn_name);
        return std::nullopt;
    }

    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(cur))
    {
        for (const auto & variant : variant_type->getVariants())
        {
            const String variant_name = variant->getName();
            if (remaining.size() > variant_name.size() + 1
                && remaining.starts_with(variant_name)
                && remaining[variant_name.size()] == '.')
            {
                if (auto res = tryResolveMapKeySubcolumnInTypeImpl(
                        root_type,
                        variant.get(),
                        full_subcolumn_name,
                        remaining.substr(variant_name.size() + 1),
                        outer_array_depth,
                        has_nullable_ancestor))
                    return res;
            }
        }
        return std::nullopt;
    }

    if (typeid_cast<const DataTypeDynamic *>(cur))
    {
        if (remaining.contains("Map("))
            return tryResolveMapKeySubcolumnViaInfo(root_type, full_subcolumn_name);
        return std::nullopt;
    }

    return std::nullopt;
}

std::optional<ResolvedMapKeySubcolumn> tryResolveMapKeySubcolumnInType(
    const IDataType & root_type, std::string_view subcolumn_name)
{
    if (!subcolumn_name.starts_with(DataTypeMap::KEY_SUBCOLUMN_PREFIX) && !subcolumn_name.contains(map_key_marker))
        return std::nullopt;

    return tryResolveMapKeySubcolumnInTypeImpl(
        root_type, &root_type, subcolumn_name, subcolumn_name, /*outer_array_depth=*/ 0, /*has_nullable_ancestor=*/ false);
}

}

std::optional<MapKeySubcolumnSplit> trySplitMapKeyValueSubcolumn(
    const IDataType & type_in_storage, std::string_view subcolumn_name)
{
    auto resolved = tryResolveMapKeySubcolumnInType(type_in_storage, subcolumn_name);
    if (!resolved)
        return std::nullopt;

    return MapKeySubcolumnSplit{
        std::move(resolved->owner_subcolumn_name),
        std::move(resolved->key_subcolumn_name),
        std::move(resolved->owner_type),
    };
}

std::optional<String> tryGetMapOwnerColumnName(
    const String & name_in_storage, const IDataType & type_in_storage, std::string_view subcolumn_name)
{
    auto resolved = tryResolveMapKeySubcolumnInType(type_in_storage, subcolumn_name);
    if (!resolved)
        return std::nullopt;
    if (resolved->owner_subcolumn_name.empty())
        return name_in_storage;
    return Nested::concatenateName(name_in_storage, resolved->owner_subcolumn_name);
}

bool isMapKeyValueSubcolumn(const IDataType & type_in_storage, std::string_view subcolumn_name)
{
    return tryResolveMapKeySubcolumnInType(type_in_storage, subcolumn_name).has_value();
}

bool isAlteredMapKeyValueSubcolumn(
    const IDataType & type_in_part,
    const IDataType & type_in_storage,
    std::string_view subcolumn_name_in_part,
    std::string_view subcolumn_name_in_storage)
{
    /// Fast path: reject subcolumn names that cannot denote a `Map` dynamic key subcolumn (`key_<k>`)
    /// before inspecting any data types.
    if (!subcolumn_name_in_storage.starts_with(DataTypeMap::KEY_SUBCOLUMN_PREFIX)
        && !subcolumn_name_in_storage.contains(map_key_marker)
        && !subcolumn_name_in_part.starts_with(DataTypeMap::KEY_SUBCOLUMN_PREFIX)
        && !subcolumn_name_in_part.contains(map_key_marker))
        return false;

    if (subcolumn_name_in_part == subcolumn_name_in_storage)
    {
        if (&type_in_part == &type_in_storage)
            return false;
        /// For top-level `Map` or `Array(Map)` columns with identical key/value types, skip key parsing.
        /// Never call `IDataType::equals` on outer `Tuple`/`JSON` schemas (which is O(schema_size));
        /// `tryResolveMapKeySubcolumnInType` below walks only the single requested path in O(depth).
        if (isMapOrArrayOfMap(type_in_part) && isMapOrArrayOfMap(type_in_storage) && type_in_part.equals(type_in_storage))
            return false;
    }

    auto storage_res = tryResolveMapKeySubcolumnInType(type_in_storage, subcolumn_name_in_storage);
    if (!storage_res)
    {
        /// The part holds a `Map` key subcolumn (e.g. `m.key_a` on `Map(String, Int32)`), while
        /// the table altered the column to a non-`Map` type that also accepts `key_a` (e.g. `JSON`):
        /// reading `m.key_a` directly from the old `Map` would return `m['a']` instead of the
        /// converted column's `key_a` subcolumn.
        return tryResolveMapKeySubcolumnInType(type_in_part, subcolumn_name_in_part).has_value();
    }

    auto part_res = tryResolveMapKeySubcolumnInType(type_in_part, subcolumn_name_in_part);
    if (!part_res || part_res->key_subcolumn_name != storage_res->key_subcolumn_name)
        return true;

    return !part_res->owner_type->equals(*storage_res->owner_type)
        || !part_res->value_type->equals(*storage_res->value_type);
}

}
