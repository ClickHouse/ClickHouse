#pragma once

#include <functional>
#include <optional>
#include <string_view>

#include <Core/Block.h>
#include <Core/Field.h>
#include <DataTypes/IDataType.h>

namespace DB
{

class ExpressionActions;

/// The type of the argument of every JSON index function of an index expression, by position in the
/// index sample block. Only positions whose index column is a function over a `JSON` column are
/// present, which is what the matchers below can match a subcolumn against.
using JSONIndexArgumentTypes = std::unordered_map<size_t, DataTypePtr>;

/// Whether another column claims the subcolumn `name` of `json_column`, e.g. a column `j.a` beside `JSON` `j`.
using IsShadowingJSONSubcolumn = std::function<bool(std::string_view name, std::string_view json_column)>;

/// Collect the argument types of the JSON index functions of an index expression.
JSONIndexArgumentTypes collectJSONIndexArgumentTypes(const ExpressionActions & index_expression);

/// Information extracted from a column name that references a JSON subcolumn
/// matched against a JSONAllPaths(...) index column.
struct JSONSubcolumnIndexInfo
{
    String json_column_name;       /// e.g., "json"
    String path;                   /// e.g., "a.b"
    size_t header_position;        /// position of JSONAllPaths column in the index header
};

/// Try to match a column name from the filter DAG to a JSON index column in the header.
/// Scans the index columns, not the dot positions of `column_name`, so cost is independent of the
/// name's length. JSON columns whose own names contain dots are handled (e.g., `my.json` JSON or
/// `t Tuple(json JSON)` with index on `JSONAllPaths(t.json)`); the shortest matching one wins.
///
/// The `json_function_name` parameter specifies which index function to look for (e.g. "JSONAllPaths",
/// "JSONAllValues").
///
/// Returns nullopt if:
///   - No matching index column is found in the header
///   - The subcolumn is a sub-object access (^ prefix) or a combined literal+sub-object access (@ prefix)
///   - The subcolumn reaches inside a declared typed path of the `JSON` type (see the implementation)
///   - Another column claims the name (`is_shadowing_subcolumn`)
std::optional<JSONSubcolumnIndexInfo> tryMatchJSONSubcolumnToIndex(
    const String & column_name,
    const Block & header,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn = {});

/// Overload that works with a list of index column names instead of a Block.
std::optional<JSONSubcolumnIndexInfo> tryMatchJSONSubcolumnToIndex(
    const String & column_name,
    const Names & index_columns,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn = {});

class RPNBuilderTreeNode; /// forward declaration to avoid heavy include

/// Like `tryMatchJSONSubcolumnToIndex`, but also handles CAST / `::` syntax.
/// Given a tree node, tries direct column-name match first, then unwraps
/// `CAST(json.path, 'Type')` / `_CAST(json.path, 'Type')` and retries.
std::optional<JSONSubcolumnIndexInfo> tryMatchNodeToJSONIndex(
    const RPNBuilderTreeNode & node,
    const Block & header,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn = {});

/// Overload that works with a list of index column names instead of a Block.
std::optional<JSONSubcolumnIndexInfo> tryMatchNodeToJSONIndex(
    const RPNBuilderTreeNode & node,
    const Names & index_columns,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn = {});

/// Check if a JSON path filter is safe to use for index skipping.
/// When a JSON path is absent in a granule, the expression evaluates to:
///   - NULL if the type is Dynamic or Nullable (always safe — comparisons with NULL are false)
///   - The type's default value if the type is non-Nullable (safe only if the comparison
///     value differs from the default)
///
/// @param key_expression_type  the actual result type of the key expression from the DAG node
/// @param value_field          the constant value being compared against
/// @param value_type           the declared type of that constant, i.e. what it is converted FROM
bool isJSONPathFilterSafe(
    const DataTypePtr & key_expression_type,
    const Field & value_field,
    const DataTypePtr & value_type);

/// The value that the key expression `node`, matched by `tryMatchNodeToJSONIndex`, takes in a row where
/// the JSON path is absent, as a single-row column of the result type of `node`. The subcolumn is filled
/// with `IColumn::insertDefault` (`NULL` for `Dynamic`), and an unwrapped `CAST` converts that value, so
/// `CAST(j.x.:Array(Int64), 'String')` gives `'[]'` and `j.a::Date32` gives `1970-01-01`, which are not
/// the default of the result type. Returns `nullptr` when the value cannot be determined, e.g. when the
/// conversion of a `NULL` to a non-nullable type throws.
ColumnPtr tryGetJSONPathMissingValue(const RPNBuilderTreeNode & node);

/// Like `isJSONPathFilterSafe`, but compares against `missing_value` from `tryGetJSONPathMissingValue`:
/// the filter `key = value` may skip a granule where the path is absent only if `missing_value` is `NULL`
/// or differs from `value`.
bool isJSONPathFilterSafe(
    const ColumnPtr & missing_value,
    const DataTypePtr & key_expression_type,
    const Field & value_field,
    const DataTypePtr & value_type);

}
