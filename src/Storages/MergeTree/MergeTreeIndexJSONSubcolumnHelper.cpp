#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/RPNBuilder.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/TypeTree.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>

namespace DB
{

JSONIndexArgumentTypes collectJSONIndexArgumentTypes(const ExpressionActions & index_expression)
{
    JSONIndexArgumentTypes result;

    const auto & outputs = index_expression.getActionsDAG().getOutputs();
    for (size_t position = 0; position < outputs.size(); ++position)
    {
        const auto * node = outputs[position];
        if (!node || node->type != ActionsDAG::ActionType::FUNCTION || node->children.empty())
            continue;

        const auto & argument_type = node->children.front()->result_type;
        if (!argument_type)
            continue;

        /// `JSONAllPaths` and `JSONAllValues` accept a `Nullable(JSON)` argument through the default
        /// adapter for `NULL`, and its subcolumns resolve like those of a plain `JSON` column.
        auto object_type = removeLowCardinalityAndNullable(argument_type);
        if (typeid_cast<const DataTypeObject *>(object_type.get()))
            result.emplace(position, object_type);
    }

    return result;
}

/// A typed path of a `JSON` type is reported by `JSONAllPaths` and `JSONAllValues` verbatim, and
/// their contents are never recursed into: a `JSON(a JSON)` column holding `{"a":{"b":42}}` yields
/// the granule path set `['a']`, and a `JSON(a Tuple(b Int64))` column yields the same. A subcolumn
/// that reaches inside a typed path (`json.a.b`, whose path is `a.b`) is therefore absent from every
/// granule, while reading it returns the value that lives inside the typed path's own column - so
/// matching such a subcolumn to the index would prune every granule and silently lose rows.
///
/// Typed paths may overlap: `JSON(a Array(JSON), a.b Int64)` declares both `a` and `a.b`, and the
/// subcolumn `json.a.b` reads the typed path `a.b` itself, not something inside `a`. A path that is
/// a declared typed path is reported by the index verbatim, so it keeps using it regardless of any
/// shorter typed path it extends.
static bool pathIsInsideTypedPath(const DataTypePtr & json_type, const String & path)
{
    const auto * object_type = typeid_cast<const DataTypeObject *>(json_type.get());
    if (!object_type)
        return false;

    const auto & typed_paths = object_type->getTypedPaths();
    if (typed_paths.contains(path))
        return false;

    for (const auto & [typed_path, _] : typed_paths)
    {
        if (path.size() > typed_path.size() && path.starts_with(typed_path) && path[typed_path.size()] == '.')
            return true;
    }

    return false;
}

/// Extract the JSON path from a subcolumn name, stripping any `.:\`Type\`` suffix.
/// For example:
///   "a.b"            -> "a.b"
///   "a.b.:`Int64`"   -> "a.b"
///   "a.b.:`Array(Int64)`"  -> "a.b"
static String extractPathFromSubcolumn(std::string_view subcolumn_name)
{
    /// Dynamic type subcolumn looks like "some.path.:`TypeName`..."
    /// Find the ".:`" pattern that marks the start of the type specifier.
    auto pos = subcolumn_name.find(".:`");
    if (pos == std::string_view::npos)
        return String(subcolumn_name);

    return String(subcolumn_name.substr(0, pos));
}

/// Prefixed subcolumns look like "<prefix>`first_path_element`.rest": the back-quote distinguishes
/// them from an ordinary path starting with the prefix character, e.g. "@`a`" versus "@a".
static bool isPrefixedSubcolumn(std::string_view subcolumn_name, char prefix)
{
    return subcolumn_name.size() >= 2 && subcolumn_name[0] == prefix && subcolumn_name[1] == '`';
}

std::optional<JSONSubcolumnIndexInfo> tryMatchJSONSubcolumnToIndex(
    const String & column_name,
    const Block & header,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn)
{
    return tryMatchJSONSubcolumnToIndex(column_name, header.getNames(), json_function_name, json_argument_types, is_shadowing_subcolumn);
}

std::optional<JSONSubcolumnIndexInfo> tryMatchJSONSubcolumnToIndex(
    const String & column_name,
    const Names & index_columns,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn)
{
    /// Scan the index columns, not the dot positions of the name: the name can embed a folded
    /// constant, so its length is unbounded while `index_columns` is not.
    const std::string_view name = column_name;
    const size_t json_column_offset = json_function_name.size() + 1;

    std::string_view matched_json_column;
    std::string_view matched_subcolumn;
    size_t matched_position = 0;
    bool matched = false;

    for (size_t position = 0; position < index_columns.size(); ++position)
    {
        const std::string_view entry = index_columns[position];

        /// Entry must be `json_function_name(X)` with a non-empty X.
        if (entry.size() < json_column_offset + 2 || entry.back() != ')' || !entry.starts_with(json_function_name)
            || entry[json_function_name.size()] != '(')
            continue;

        const std::string_view json_column = entry.substr(json_column_offset, entry.size() - json_column_offset - 1);

        /// The name must be `X.<non-empty subcolumn>`.
        if (json_column.size() + 1 >= name.size() || !name.starts_with(json_column) || name[json_column.size()] != '.')
            continue;

        /// Shortest X wins, ties resolve to the first entry: several entries can match one name.
        if (matched && json_column.size() >= matched_json_column.size())
            continue;

        matched_json_column = json_column;
        matched_subcolumn = name.substr(json_column.size() + 1);
        matched_position = position;
        matched = true;
    }

    if (!matched || (is_shadowing_subcolumn && is_shadowing_subcolumn(name, matched_json_column)))
        return std::nullopt;

    /// Sub-object (^) and combined literal+sub-object (@) access cannot use the index: such
    /// subcolumn is not NULL when the path has only sub-paths, so the presence of the path
    /// itself is not an equivalent condition.
    if (isPrefixedSubcolumn(matched_subcolumn, DataTypeObject::SUB_OBJECT_SUBCOLUMN_PREFIX)
        || isPrefixedSubcolumn(matched_subcolumn, DataTypeObject::COMBINED_SUBCOLUMN_PREFIX))
        return std::nullopt;

    String path = extractPathFromSubcolumn(matched_subcolumn);
    if (path.empty())
        return std::nullopt;

    /// The index knows nothing about what is stored inside a declared typed path.
    if (auto it = json_argument_types.find(matched_position); it != json_argument_types.end() && pathIsInsideTypedPath(it->second, path))
        return std::nullopt;

    return JSONSubcolumnIndexInfo{
        .json_column_name = String(matched_json_column),
        .path = std::move(path),
        .header_position = matched_position,
    };
}

std::optional<JSONSubcolumnIndexInfo> tryMatchNodeToJSONIndex(
    const RPNBuilderTreeNode & node,
    const Block & header,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn)
{
    return tryMatchNodeToJSONIndex(node, header.getNames(), json_function_name, json_argument_types, is_shadowing_subcolumn);
}

std::optional<JSONSubcolumnIndexInfo> tryMatchNodeToJSONIndex(
    const RPNBuilderTreeNode & node,
    const Names & index_columns,
    const String & json_function_name,
    const JSONIndexArgumentTypes & json_argument_types,
    const IsShadowingJSONSubcolumn & is_shadowing_subcolumn)
{
    auto json_info = tryMatchJSONSubcolumnToIndex(node.getColumnName(), index_columns, json_function_name, json_argument_types, is_shadowing_subcolumn);

    /// Try CAST unwrapping: CAST(json.path, 'Type') or _CAST(json.path, 'Type')
    if (!json_info && node.isFunction())
    {
        auto func = node.toFunctionNode();
        auto fname = func.getFunctionName();
        if ((fname == "CAST" || fname == "_CAST") && func.getArgumentsSize() == 2)
            json_info = tryMatchJSONSubcolumnToIndex(
                func.getArgumentAt(0).getColumnName(), index_columns, json_function_name, json_argument_types, is_shadowing_subcolumn);
    }

    return json_info;
}

static ColumnPtr createDefaultColumn(const DataTypePtr & type)
{
    auto column = type->createColumn();
    type->insertDefaultInto(*column);
    return column;
}

/// What a subcolumn of a type that cannot be NULL reads where the JSON path is missing, or nullptr if that is unknown.
static ColumnPtr createMissingSubcolumn(const String & column_name, const DataTypePtr & type)
{
    static constexpr std::string_view null_map_suffix = "`.null";

    const auto hint_pos = column_name.find(".:`");
    if (!isUInt8(type) || hint_pos == String::npos || !column_name.ends_with(".null"))
        return createDefaultColumn(type);

    /// The null map of the hinted type itself (`json.a.:`Int64`.null`) reads 1. A name nested deeper can be a null map,
    /// which reads 1, or a path of a nested `JSON`, which reads 0.
    if (column_name.find('`', hint_pos + 3) + null_map_suffix.size() != column_name.size())
        return nullptr;

    return ColumnUInt8::create(1, static_cast<UInt8>(1));
}

ColumnPtr createMissingJSONPathColumn(const RPNBuilderTreeNode & key_node)
{
    const auto & key_type = key_node.getDAGNode()->getWithoutAlias()->result_type;

    if (auto function = key_node.toFunctionNodeOrNull())
    {
        const auto function_name = function->getFunctionName();
        if ((function_name == "CAST" || function_name == "_CAST") && function->getArgumentsSize() == 2)
        {
            /// A typed subcolumn that cannot be NULL, e.g. `json.a.:Array(T)`, reads the default of its type.
            const auto source_type = function->getArgumentAt(0).getDAGNode()->getWithoutAlias()->result_type;
            const auto target = function->getArgumentAt(1);
            if (!canContainNull(*source_type))
            {
                auto source_column = createMissingSubcolumn(function->getArgumentAt(0).getColumnName(), source_type);
                if (!source_column || !target.isConstant())
                    return nullptr;

                ColumnsWithTypeAndName arguments{{source_column, source_type, ""}, target.getConstantColumn()};
                try
                {
                    return function->getDAGNode()->function_base->execute(arguments, key_type, 1, /*dry_run=*/ false)
                        ->convertToFullColumnIfConst();
                }
                catch (const Exception &)
                {
                    /// The value is unknown when the `CAST` throws on that default.
                    return nullptr;
                }
            }
        }
    }

    /// Otherwise the key is the subcolumn, or a `CAST` of a subcolumn that reads NULL: NULL where the key type can hold it,
    /// else the default of the key type, or 1 for a null map.
    if (canContainNull(*key_type))
        return key_type->createColumnConstWithDefaultValue(1)->convertToFullColumnIfConst();

    return createMissingSubcolumn(key_node.getColumnName(), key_type);
}

bool isJSONPathFilterSafe(
    const RPNBuilderTreeNode & key_node,
    const Field & value_field,
    const DataTypePtr & value_type)
{
    const auto missing_path_column = createMissingJSONPathColumn(key_node);
    if (!missing_path_column)
        return false;

    /// A comparison with NULL does not hold.
    if (missing_path_column->isNullAt(0))
        return true;

    if (!value_type)
        return false;

    /// A `Variant` or `Dynamic` constant reaches index analysis as a bare `Field` that no longer names
    /// the alternative it came from, so its value cannot be put back into that type to be compared.
    const auto unwrapped_value_type = removeLowCardinalityAndNullable(value_type);
    const bool alternative_not_recoverable = anyInTypeTree(*unwrapped_value_type, [](const IDataType & type)
    {
        const WhichDataType which(type);
        return which.isVariant() || which.isDynamic();
    });
    if (alternative_not_recoverable)
        return false;

    /// The granule may be skipped only when the comparison does not hold on what a missing path reads.
    const auto & key_type = key_node.getDAGNode()->getWithoutAlias()->result_type;
    ColumnsWithTypeAndName arguments{
        {missing_path_column, key_type, "key"},
        {value_type->createColumnConst(1, value_field), value_type, "value"}};

    auto equals = FunctionFactory::instance().get("equals", key_node.getContext())->build(arguments);
    auto result = equals->execute(arguments, equals->getResultType(), 1, /*dry_run=*/false);

    return !result->getBool(0);
}

}
