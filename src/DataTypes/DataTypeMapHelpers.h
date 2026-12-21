#pragma once

#include <Columns/ColumnArray.h>
#include <Columns/IColumn.h>
#include <Core/Names.h>
#include <DataTypes/IDataType.h>
#include <Common/PODArray.h>
#include <base/types.h>

#include <functional>
#include <limits>
#include <optional>
#include <utility>

namespace DB
{

/// Sentinel position returned by `findKeyPositionsInMap` when the key is absent from a row.
inline constexpr size_t MAP_KEY_NOT_FOUND = std::numeric_limits<size_t>::max();

/// For each row in `[start, end)`, finds the flat index into `keys_column` of the first
/// key matching `key[0]`, or `MAP_KEY_NOT_FOUND` if absent.
void findKeyPositionsInMap(
    const IColumn & keys_column,
    ColumnArray::OffsetsView offsets,
    const IColumn & key,
    size_t start,
    size_t end,
    PaddedPODArray<size_t> & matched_positions);

/// Returns true if `type` is a `Map` or nested `Array(...Array(Map)...)`.
bool isMapOrArrayOfMap(const IDataType & type);

/// Optimized extraction of values for a given constant key from a Map column
/// stored as Array(Tuple(K, V)).
///
/// For each row in [start, end), finds the key-value pair matching `key`
/// and inserts the corresponding value into `result`. If the key is not found,
/// inserts a default value (or null for Nullable value types).
void extractKeyValueFromMap(
    const IColumn & nested_column,
    const IColumn & key,
    IColumn & result,
    size_t start,
    size_t end);

/// Tells whether the table has a real column (or a subcolumn of one) with the given name.
using IsShadowingColumn = std::function<bool(const String &)>;

/// Try to parse a Map subcolumn reference like `map.key_<serialized_key>`.
/// Returns {map_column_name, serialized_key} if the column name has the expected format.
///
/// Dots are legal in column names, so a real column `m.key_x` may exist beside a Map `m`. It shadows
/// the subcolumn: a predicate reads that column, not the map, so `is_shadowing_column` must answer
/// true for such names and the shape is refused. It is asked only about names of that shape.
std::optional<std::pair<String, String>> tryParseMapSubcolumnName(
    const String & column_name, const IsShadowingColumn & is_shadowing_column);

/// Components of a dynamic `Map` key-value subcolumn (`key_<k>`) resolved against a storage type.
struct MapKeySubcolumnSplit
{
    /// Subcolumn path to the enclosing `Map` owner within the storage column
    /// (empty for top-level `Map` or `Array(Map)`; e.g. `"m"` for `t.m.key_a`).
    String owner_subcolumn_name;
    /// Key subcolumn suffix consumed by `DataTypeMap` (e.g. `"key_a"`).
    String key_subcolumn_name;
    /// Resolved type of `owner_subcolumn_name` (or the root type when empty).
    DataTypePtr owner_type;
};

/// If `subcolumn_name` resolves to a dynamic `Map` key-value subcolumn (`key_<k>`) of
/// `type_in_storage`, splits it into the enclosing `Map` owner subcolumn path, key subcolumn
/// name, and owner type. Returns `std::nullopt` otherwise.
std::optional<MapKeySubcolumnSplit> trySplitMapKeyValueSubcolumn(
    const IDataType & type_in_storage, std::string_view subcolumn_name);

/// If `(name_in_storage, subcolumn_name)` is a dynamic `Map` key-value subcolumn (`key_<k>`)
/// of `type_in_storage`, returns the full column name of its enclosing `Map` owner
/// (e.g. `"t.m"` for `t.m.key_a`, or `"m"` for `m.key_a`). Returns `std::nullopt` otherwise.
std::optional<String> tryGetMapOwnerColumnName(
    const String & name_in_storage, const IDataType & type_in_storage, std::string_view subcolumn_name);

/// Returns true if `subcolumn_name` resolves to a dynamic `Map` key-value subcolumn (`key_<k>`)
/// of `type_in_storage` (at top level or nested inside containers such as `Tuple` / `Array`).
bool isMapKeyValueSubcolumn(const IDataType & type_in_storage, std::string_view subcolumn_name);

/// Returns true if `subcolumn_name_in_storage` is a dynamic `Map` key-value subcolumn (`key_<k>`)
/// of `type_in_storage` whose specific enclosing `Map` (or its resolved subcolumn type along the path)
/// differs from `type_in_part` at `subcolumn_name_in_part`, OR if `subcolumn_name_in_part` was a `Map`
/// key-value subcolumn of `type_in_part` before `type_in_storage` was altered to a non-`Map` type
/// (such as `JSON`). Unrelated sibling changes in an enclosing `Tuple` or `Nested` do not mark the
/// `Map` key subcolumn as altered.
bool isAlteredMapKeyValueSubcolumn(
    const IDataType & type_in_part,
    const IDataType & type_in_storage,
    std::string_view subcolumn_name_in_part,
    std::string_view subcolumn_name_in_storage);

inline bool isAlteredMapKeyValueSubcolumn(
    const IDataType & type_in_part, const IDataType & type_in_storage, std::string_view subcolumn_name)
{
    return isAlteredMapKeyValueSubcolumn(type_in_part, type_in_storage, subcolumn_name, subcolumn_name);
}

}
