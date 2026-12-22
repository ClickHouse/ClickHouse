#include <Storages/MergeTree/MergeTreeIndexJSONSubcolumnHelper.h>
#include <Storages/MergeTree/RPNBuilder.h>

#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/TypeTree.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/convertFieldToType.h>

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

/// The null map of a type-specific subcolumn (`json.a.:`Int64`.null`) reads `1` where the type is absent.
/// For an array element it is an `Array(UInt8)` that reads `[]` instead.
static bool isTypeSpecificNullMapSubcolumn(std::string_view column_name, const IDataType & type)
{
    return column_name.contains(".:`") && column_name.ends_with("`.null") && WhichDataType(type).isUInt8();
}

/// The null map of an element inside a type-specific subcolumn (`json.a.:`Tuple(b Nullable(Int64))`.b.null`) reads
/// `1` or `0` where the type is absent, depending on `allow_nullable_tuple_in_extracted_subcolumns`.
static bool isNestedNullMapSubcolumn(std::string_view column_name)
{
    return column_name.contains(".:`") && column_name.ends_with(".null") && !column_name.ends_with("`.null");
}

Field getMissingJSONPathValue(const RPNBuilderTreeNode & key_node)
{
    const auto & key_expression_type = key_node.getDAGNode()->result_type;

    if (isTypeSpecificNullMapSubcolumn(key_node.getColumnName(), *key_expression_type))
        return Field(UInt64(1));

    auto function = key_node.toFunctionNodeOrNull();
    if (function && (function->getFunctionName() == "CAST" || function->getFunctionName() == "_CAST")
        && function->getArgumentsSize() == 2 && function->getArgumentAt(1).isConstant())
    {
        /// A source that reads NULL keeps the default of the result type, a cast of a Nullable NULL throws.
        const auto & source_type = function->getArgumentAt(0).getDAGNode()->result_type;
        if (!canContainNull(*source_type))
        {
            const bool source_is_null_map = isTypeSpecificNullMapSubcolumn(function->getArgumentAt(0).getColumnName(), *source_type);
            auto source_column = source_is_null_map ? source_type->createColumnConst(1, Field(UInt64(1)))
                                                    : source_type->createColumnConstWithDefaultValue(1);

            auto type_argument = function->getArgumentAt(1).getConstantColumn();
            type_argument.column = type_argument.column->cloneResized(1);
            ColumnsWithTypeAndName arguments{
                {source_column->convertToFullColumnIfConst(), source_type, ""},
                type_argument};

            try
            {
                return (*function->getFunctionBase()->execute(arguments, key_expression_type, 1, /*dry_run=*/false))[0];
            }
            catch (const Exception &) /// NOLINT(bugprone-empty-catch)
            {
                /// The query throws on such a row as well, keep the previous behavior.
            }
        }
    }

    return key_expression_type->getDefault();
}

bool readsNestedNullMap(const RPNBuilderTreeNode & key_node)
{
    if (isNestedNullMapSubcolumn(key_node.getColumnName()))
        return true;

    auto function = key_node.toFunctionNodeOrNull();
    return function && (function->getFunctionName() == "CAST" || function->getFunctionName() == "_CAST")
        && function->getArgumentsSize() == 2 && isNestedNullMapSubcolumn(function->getArgumentAt(0).getColumnName());
}

bool isJSONPathFilterSafe(
    const RPNBuilderTreeNode & key_node,
    const Field & value_field,
    const DataTypePtr & value_type)
{
    /// What a missing nested null map reads depends on a setting, so no granule can be skipped.
    if (readsNestedNullMap(key_node))
        return false;

    /// A missing path that reads NULL is always safe to skip.
    const auto missing_value = getMissingJSONPathValue(key_node);
    if (missing_value.isNull())
        return true;

    const auto & key_expression_type = key_node.getDAGNode()->result_type;

    /// Otherwise a missing path produces `missing_value`.
    /// If comparing to it, we cannot safely skip the granule.
    /// An `Enum` constant keeps its labels in its own type and the comparison uses the label rather
    /// than the underlying number, so it has to be converted with that type.
    DataTypePtr unwrapped_value_type;
    const IDataTypeEnum * enum_source = nullptr;
    if (value_type)
    {
        unwrapped_value_type = removeLowCardinalityAndNullable(value_type);

        /// A `Variant` or `Dynamic` constant hides its active alternative, so an `Enum` cannot be ruled out.
        const WhichDataType which_value(unwrapped_value_type);
        if (which_value.isVariant() || which_value.isDynamic())
            return false;

        enum_source = dynamic_cast<const IDataTypeEnum *>(unwrapped_value_type.get());

        /// Only the outermost type reaches the conversion below: `convertFieldToType` recurses into the
        /// elements of a composite without theirs, so a nested `Enum` label, or an alternative that may
        /// hold one, is absent from the converted value.
        /// The outermost type is not in question here: an `Enum` there is the `enum_source`, and a
        /// `Variant` or `Dynamic` there was ruled out above. Only what is below it is lost.
        bool nested_source_type_lost = false;
        const size_t num_children = unwrapped_value_type->getNumberOfChildren();
        for (size_t i = 0; i < num_children && !nested_source_type_lost; ++i)
        {
            nested_source_type_lost = anyInTypeTree(*unwrapped_value_type->getChild(i), [](const IDataType & nested)
            {
                const WhichDataType which_nested(nested);
                return which_nested.isEnum() || which_nested.isVariant() || which_nested.isDynamic();
            });
        }
        if (nested_source_type_lost)
            return false;
    }
    auto converted = convertFieldToType(value_field, *key_expression_type, enum_source);
    if (converted == missing_value)
        return false;

    return true;
}

}
