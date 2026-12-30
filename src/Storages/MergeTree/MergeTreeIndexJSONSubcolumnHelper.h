#pragma once

#include <functional>
#include <optional>
#include <string_view>
#include <vector>

#include <Core/Field.h>
#include <DataTypes/IDataType.h>

namespace DB
{

class ExpressionActions;

/// Only a call on a column can index paths of that column.
struct JSONIndexColumn
{
    String function_name;
    String column_name;
    DataTypePtr type;
    size_t position;
};

using JSONIndexColumns = std::vector<JSONIndexColumn>;
JSONIndexColumns collectJSONIndexColumns(const ExpressionActions & index_expression);

/// Whether another column claims the subcolumn `name` of `json_column`, e.g. a column `j.a` beside `JSON` `j`.
using IsShadowingJSONSubcolumn = std::function<bool(std::string_view name, std::string_view json_column)>;

struct JSONSubcolumnIndexInfo
{
    String json_column_name;       /// e.g., "json"
    String path;                   /// e.g., "a.b"
    size_t header_position;        /// position of JSONAllPaths column in the index header
};

/// The shortest matching `JSON` column owns a dynamic path, unless shadowed by another column.
std::optional<JSONSubcolumnIndexInfo> tryMatchJSONSubcolumnToIndex(
    const String & column_name,
    const JSONIndexColumns & index_columns,
    std::string_view json_function_name,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn);

class RPNBuilderTreeNode;

/// Match a column or a cast of a column, e.g. `json.path::String`.
std::optional<JSONSubcolumnIndexInfo> tryMatchNodeToJSONIndex(
    const RPNBuilderTreeNode & node,
    const JSONIndexColumns & index_columns,
    std::string_view json_function_name,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn);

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
