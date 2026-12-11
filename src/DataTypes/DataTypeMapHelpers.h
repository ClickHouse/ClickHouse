#pragma once

#include <Columns/IColumn.h>
#include <Core/Names.h>
#include <DataTypes/IDataType_fwd.h>
#include <base/types.h>

#include <functional>
#include <optional>
#include <string_view>
#include <utility>

namespace DB
{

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

/// Whether `subcolumn_name` holds the values of one key of a `Map` (`m.key_<k>`, also of a `Map` inside a `Tuple`, an
/// `Array` or a `JSON` path) whose type in `type_to` differs from `type_from`. A row without the key takes the default of
/// the value type, so such a subcolumn of a converted column is not the converted subcolumn.
bool isKeyValueSubcolumnOfChangedMap(const IDataType & type_from, const IDataType & type_to, std::string_view subcolumn_name);

}
