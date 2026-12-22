#pragma once

#include <Columns/IColumn.h>
#include <Core/Names.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <base/types.h>

#include <functional>
#include <optional>
#include <utility>

namespace DB
{

class ColumnArray;
class IColumn;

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
    size_t end,
    bool sorted_keys = false);

/// Append one presence flag per row in `[start, end)` from a keys column + array offsets.
void extractKeyExistsFromKeysArray(
    const IColumn & keys_column,
    IColumn::OffsetsView offsets,
    const IColumn & key,
    IColumn & result,
    size_t start,
    size_t end,
    bool sorted_keys = false);

/// Append one presence flag per row of the nested `Map` array.
void extractMapKeyExists(const ColumnArray & map, const IColumn & key, IColumn & result, bool sorted_keys = false);

/// Fallback single-key value or presence (`exists_<k>`) serialization that reads the whole `Map`
/// via `map_serialization` and extracts the requested key in memory.
SerializationPtr createSerializationMapLookupFallback(
    const SerializationPtr & result_serialization,
    const SerializationPtr & map_serialization,
    DataTypePtr map_type,
    ColumnPtr key,
    bool exists_only);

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

/// Walks plain `Tuple` elements along `subcolumn_name` (stopping at empty remainder or a non-Tuple leaf).
/// Fails closed (returns `nullptr`) on unknown names or exact/prefix ambiguity between sibling elements.
/// Appends matched element names to `tuple_path` and stores any remaining unconsumed suffix in `leaf_suffix`.
const IDataType * walkPlainTupleSubcolumnPath(
    const DataTypePtr & root_type,
    std::string_view subcolumn_name,
    Strings & tuple_path,
    String & leaf_suffix);

/// Returns true when `subcolumn_name` resolves to a `key_<k>` or `exists_<k>` lookup on a `Map`
/// (optionally inside plain `Tuple`s) whose physical type in `part_type` differs from `storage_type`
/// along the traversed path, requiring a parent cast before key extraction.
bool isCrossTypeMapKeySubcolumn(
    const DataTypePtr & part_type,
    const DataTypePtr & storage_type,
    std::string_view subcolumn_name);

}
