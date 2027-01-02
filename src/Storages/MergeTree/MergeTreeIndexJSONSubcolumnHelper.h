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

/// Whether another column or a `Tuple` element claims the subcolumn `name` of `json_column`, e.g. a column `j.a` beside `JSON` `j`.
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
///   - Another column or a `Tuple` element claims the name (`is_shadowing_subcolumn`)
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

/// A one-row column with what a key expression matched by `tryMatchNodeToJSONIndex` reads where the JSON path
/// is missing, or nullptr if that is unknown. It may be NULL. A type default is the one a cast of a NULL `Dynamic`
/// produces (an `Enum` reads its first member, not 0).
ColumnPtr createMissingJSONPathColumn(const RPNBuilderTreeNode & key_node);

/// Whether a `JSONAllPaths` index may skip a granule that lacks the path, for an `equals` comparison of
/// a JSON subcolumn with a constant: only if the comparison does not hold on what a missing path reads.
/// The caller has already established that the function is `equals`.
bool isJSONPathFilterSafe(
    const RPNBuilderTreeNode & key_node,
    const Field & value_field,
    const DataTypePtr & value_type);

}
