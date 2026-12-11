#include <algorithm>
#include <memory>

#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>

#include <Core/ColumnNumbers.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Settings.h>

#include <Functions/grouping.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/indexHint.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <WindowFunctions/WindowFunctionFactory.h>

#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/getLeastSupertype.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnTuple.h>

#include <Storages/StorageSet.h>
#include <Storages/StorageProxy.h>
#if CLICKHOUSE_CLOUD
#include <Storages/StorageSharedSetJoin.h>
#endif

#include <Parsers/ASTCreateWasmFunctionQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTQueryParameter.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>

#include <Processors/QueryPlan/QueryPlan.h>

#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedWebAssembly.h>
#include <Interpreters/ActionsVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/IdentifierSemantic.h>
#include <Interpreters/Set.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/convertColumnToType.h>
#include <Core/ConstantValue.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/interpretSubquery.h>
#include <Interpreters/FunctionSecretArgumentsFinderActionsDAG.h>
#include <Interpreters/misc.h>
#include <Parsers/QueryParameterVisitor.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/SetUtils.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Columns/ColumnString.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool in_null_as_unknown;
    extern const SettingsBool force_grouping_standard_compatibility;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsBool transform_null_in;
    extern const SettingsBool validate_enum_literals_in_operators;
    extern const SettingsBool use_variant_as_common_type;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int UNKNOWN_IDENTIFIER;
    extern const int NOT_AN_AGGREGATE;
    extern const int UNEXPECTED_EXPRESSION;
    extern const int TYPE_MISMATCH;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int DUPLICATE_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
    extern const int FUNCTION_CANNOT_HAVE_PARAMETERS;
    extern const int SYNTAX_ERROR;
}

static NamesAndTypesList::iterator findColumn(const String & name, NamesAndTypesList & cols)
{
    return std::find_if(cols.begin(), cols.end(),
                        [&](const NamesAndTypesList::value_type & val) { return val.name == name; });
}

namespace
{
/// Build the constant right-hand side of `IN` as a single-row column plus its exact type, without
/// materializing a `Field`. Each `tuple`/`array` element is evaluated individually
/// (`evaluateConstantExpressionAsColumn` fast-paths literals) and assembled column-natively, because
/// interpreting a large tuple/array as a whole function through `evaluateConstantExpression` is
/// extremely slow.
std::pair<ColumnPtr, DataTypePtr> buildCollectionColumnAndTypeFromASTFunction(
    const boost::intrusive_ptr<ASTFunction> & func, ContextPtr context)
{
    if (!func)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "IN: empty function AST for constant set");

    const auto & args = func->arguments->children;

    /// An empty `tuple()` is not handled here: `ColumnTuple::create` rejects a zero-column tuple, so it
    /// falls through to the generic path below, which builds a size-1 empty-tuple column of type `Tuple()`.
    if (func->name == "tuple" && !args.empty())
    {
        Columns element_columns;
        element_columns.reserve(args.size());

        DataTypes element_types;
        element_types.reserve(args.size());

        for (const auto & arg : args)
        {
            const auto value = evaluateConstantExpressionAsColumn(arg, context);
            element_columns.emplace_back(value.getColumn()->convertToFullColumnIfConst());
            element_types.emplace_back(value.getType());
        }

        auto tuple_column = ColumnTuple::create(std::move(element_columns));
        return {std::move(tuple_column), std::make_shared<DataTypeTuple>(std::move(element_types))};
    }

    if (func->name == "array")
    {
        Columns element_columns;
        element_columns.reserve(args.size());

        DataTypes element_types;
        element_types.reserve(args.size());

        for (const auto & arg : args)
        {
            const auto value = evaluateConstantExpressionAsColumn(arg, context);
            element_columns.emplace_back(value.getColumn()->convertToFullColumnIfConst());
            element_types.emplace_back(value.getType());
        }

        DataTypePtr nested_type;
        if (element_types.empty())
            nested_type = std::make_shared<DataTypeNothing>();
        else
            nested_type = getLeastSupertype(element_types);

        auto data = nested_type->createColumn();
        data->reserve(element_columns.size());
        for (size_t i = 0; i < element_columns.size(); ++i)
        {
            /// Every element is convertible to the common supertype, so this never fails.
            ColumnPtr converted = convertColumnToTypeOrThrow(*element_columns[i], element_types[i], nested_type);
            data->insertRangeFrom(*converted, 0, 1);
        }

        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insertValue(element_columns.size());
        auto array_column = ColumnArray::create(std::move(data), std::move(offsets));
        return {std::move(array_column), std::make_shared<DataTypeArray>(std::move(nested_type))};
    }

    /// For non tuple/array functions, we fall back to the generic path
    ASTPtr func_ast = func;
    const auto value = evaluateConstantExpressionAsColumn(func_ast, context);
    return {value.getColumn(), value.getType()};
}


/** Create a block for set from expression.
  * 'set_element_types' - types of what are on the left hand side of IN.
  * 'right_arg' - list of values: 1, 2, 3 or list of tuples: (1, 2), (3, 4), (5, 6).
  *
  *  We need special implementation for ASTFunction, because in case, when we interpret
  *  large tuple or array as function, `evaluateConstantExpression` works extremely slow.
  */
ColumnsWithTypeAndName createBlockForSet(
    const DataTypePtr & left_arg_type,
    const ASTPtr & right_arg,
    ContextPtr context,
    SetSourceInfo * source_info = nullptr)
{
    const auto right_value = evaluateConstantExpressionAsColumn(right_arg, context);
    const auto & right_arg_column = right_value.getColumn();
    const auto & right_arg_type = right_value.getType();
    auto set_element_type = left_arg_type;
    if (context->getSettingsRef()[Setting::in_null_as_unknown])
        set_element_type = makeNullableOrLowCardinalityNullableSafe(set_element_type);

    GetSetElementParams params{
        .transform_null_in = context->getSettingsRef()[Setting::transform_null_in]
            || context->getSettingsRef()[Setting::in_null_as_unknown],
        .in_null_as_unknown = context->getSettingsRef()[Setting::in_null_as_unknown],
        .forbid_unknown_enum_values = context->getSettingsRef()[Setting::validate_enum_literals_in_operators],
    };

    /// Reuse the analyzer logic
    return getSetElementsForConstantValue(set_element_type, right_arg_column, right_arg_type, params, source_info);
}

/** Create a block for set from literal.
  * 'set_element_types' - types of what are on the left hand side of IN.
  * 'right_arg' - Literal - Tuple or Array.
  */
ColumnsWithTypeAndName createBlockForSet(
    const DataTypePtr & left_arg_type,
    const boost::intrusive_ptr<ASTFunction> & right_arg,
    ContextPtr context,
    SetSourceInfo * source_info = nullptr)
{
    auto set_element_type = left_arg_type;
    if (context->getSettingsRef()[Setting::in_null_as_unknown])
        set_element_type = makeNullableOrLowCardinalityNullableSafe(set_element_type);

    GetSetElementParams params{
        .transform_null_in = context->getSettingsRef()[Setting::transform_null_in]
            || context->getSettingsRef()[Setting::in_null_as_unknown],
        .in_null_as_unknown = context->getSettingsRef()[Setting::in_null_as_unknown],
        .forbid_unknown_enum_values = context->getSettingsRef()[Setting::validate_enum_literals_in_operators],
    };

    auto [right_arg_column, right_arg_type] = buildCollectionColumnAndTypeFromASTFunction(right_arg, context);
    /// Reuse the analyzer logic
    return getSetElementsForConstantValue(set_element_type, right_arg_column, right_arg_type, params, source_info);
}

bool hasIdentifiers(const ASTPtr & ast)
{
    IdentifierNameSet identifiers;
    ast->collectIdentifierNames(identifiers);
    return !identifiers.empty();
}

/// A literal, or an enumeration of values (the `tuple` and `array` functions) built from literals only,
/// e.g. `(1, 2)`, `[[1], [2, 3]]` or `((1, 'a'), (2, 'b'))`. Such a right-hand side of `IN` is always
/// constant, so it can keep the constant-`Set` path without building it in the actions DAG first.
bool isLiteralEnumeration(const ASTPtr & ast)
{
    if (ast->as<ASTLiteral>())
        return true;

    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments || (function->name != "tuple" && function->name != "array"))
        return false;

    for (const auto & child : function->arguments->children)
        if (!isLiteralEnumeration(child))
            return false;

    return true;
}

bool isNegativeInFunctionName(const String & name)
{
    return name == "notIn" || name == "globalNotIn" || name == "notNullIn" || name == "globalNotNullIn";
}

bool inFunctionComparesNulls(const String & name)
{
    return name == "nullIn" || name == "globalNullIn" || name == "notNullIn" || name == "globalNotNullIn";
}

bool isTupleType(const DataTypePtr & type)
{
    return type && typeid_cast<const DataTypeTuple *>(removeNullable(type).get());
}

bool isTupleFunction(const ASTPtr & ast)
{
    const auto * function = ast->as<ASTFunction>();
    return function && function->name == "tuple";
}

/// The number of key columns that `IN` compares separately for the left operand, see `getInKeyColumnTypes`.
/// Without a resolved type, a `tuple(...)` call has one key column per argument.
size_t getInKeyColumnCount(const DataTypePtr & type, const ASTPtr & ast)
{
    if (type)
        return getInKeyColumnTypes(type).size();

    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "tuple")
        return function->arguments->children.size();

    return 1;
}

ASTPtr makeTupleHasNoNullElementsPredicate(const ASTPtr & tuple_value, size_t tuple_size)
{
    ASTPtr result;
    for (size_t i = 0; i != tuple_size; ++i)
    {
        auto element_is_not_null = makeASTFunction(
            "not",
            makeASTFunction(
                "isNull",
                makeASTFunction(
                    "tupleElement",
                    tuple_value->clone(),
                    make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1)))));

        if (result)
            result = makeASTFunction("and", std::move(result), std::move(element_is_not_null));
        else
            result = std::move(element_is_not_null);
    }

    return result;
}

ASTPtr makeArrayForNonConstantInRightOperand(
    const ASTPtr & right_operand,
    bool right_operand_is_array,
    bool right_operand_tuple_function_is_set,
    bool include_right_operand_tuple_value,
    const DataTypePtr & right_operand_type,
    bool left_operand_is_tuple,
    const DataTypePtr & cast_elements_to)
{
    if (right_operand_is_array)
        return right_operand->clone();

    auto make_element = [&](ASTPtr element) -> ASTPtr
    {
        if (cast_elements_to)
            return makeASTFunction("CAST", std::move(element), make_intrusive<ASTLiteral>(cast_elements_to->getName()));
        return element;
    };

    if (const auto * function = right_operand->as<ASTFunction>())
    {
        if (function->name == "tuple" && right_operand_tuple_function_is_set)
        {
            auto array_function = makeASTFunction("array");
            auto & array_arguments = array_function->arguments->children;
            array_arguments.reserve(function->arguments->children.size() + include_right_operand_tuple_value);
            for (const auto & child : function->arguments->children)
                array_arguments.push_back(make_element(child->clone()));
            if (include_right_operand_tuple_value)
                array_arguments.push_back(make_element(right_operand->clone()));
            return array_function;
        }
    }

    const auto * right_operand_tuple_type = right_operand_type
        ? typeid_cast<const DataTypeTuple *>(removeNullable(right_operand_type).get())
        : nullptr;
    if (right_operand_tuple_type && !left_operand_is_tuple)
    {
        auto array_function = makeASTFunction("array");
        auto & array_arguments = array_function->arguments->children;
        array_arguments.reserve(right_operand_tuple_type->getElements().size());
        for (size_t i = 0; i != right_operand_tuple_type->getElements().size(); ++i)
            array_arguments.push_back(make_element(
                makeASTFunction("tupleElement", right_operand->clone(), make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1)))));
        return array_function;
    }

    return makeASTFunction("array", make_element(right_operand->clone()));
}

ASTPtr makeFunctionCall(const String & function_name, ASTs arguments)
{
    auto function = makeASTFunction(function_name);
    function->arguments->children = std::move(arguments);
    return function;
}

ASTPtr makeScalarNonConstantInReplacement(
    const ASTFunction & node,
    bool left_operand_can_be_null,
    bool use_standard_null_semantics)
{
    const auto & left_operand = node.arguments->children.at(0);
    const auto & right_operand = node.arguments->children.at(1);
    const bool is_negative = isNegativeInFunctionName(node.name);

    ASTPtr comparison = makeASTFunction(
        is_negative ? "notEquals" : "equals", left_operand->clone(), right_operand->clone());

    if (use_standard_null_semantics)
        return makeASTFunction("toNullable", std::move(comparison));

    if (inFunctionComparesNulls(node.name))
        return makeASTFunction(
            is_negative ? "isDistinctFrom" : "isNotDistinctFrom",
            left_operand->clone(),
            right_operand->clone());

    ASTPtr result = makeASTFunction(
        "ifNull", std::move(comparison), make_intrusive<ASTLiteral>(is_negative ? 1u : 0u));

    if (left_operand_can_be_null)
        result = makeASTFunction(
            "if",
            makeASTFunction("isNull", left_operand->clone()),
            make_intrusive<ASTLiteral>(Field{}),
            std::move(result));

    return result;
}

/// Compare each numeric candidate before an array can narrow it. Only a source
/// `NULL`, not a failed string-to-number conversion, makes a nonmatch unknown.
ASTPtr makeNumericNonConstantInReplacement(
    const ASTFunction & node,
    const DataTypePtr & left_operand_type,
    const DataTypePtr & right_operand_type,
    const DataTypes & element_types,
    bool right_operand_tuple_function_is_set)
{
    const auto & left_operand = node.arguments->children.at(0);
    const auto & right_operand = node.arguments->children.at(1);
    ASTs elements;
    if (const auto * function = right_operand->as<ASTFunction>();
        function && function->name == "tuple" && right_operand_tuple_function_is_set)
    {
        for (const auto & child : function->arguments->children)
            elements.push_back(child->clone());
    }
    else if (right_operand_type && isTuple(removeNullable(right_operand_type)))
    {
        for (size_t i = 0; i < element_types.size(); ++i)
            elements.push_back(makeASTFunction(
                "tupleElement", right_operand->clone(), make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1))));
    }
    else
    {
        elements.push_back(right_operand->clone());
    }

    ASTPtr any_match;
    ASTPtr source_has_null;
    for (size_t i = 0; i < elements.size(); ++i)
    {
        const auto & element_type = element_types.at(i);
        auto source_is_null = makeASTFunction("isNull", elements[i]->clone());
        source_has_null = source_has_null
            ? makeASTFunction("or", std::move(source_has_null), std::move(source_is_null))
            : std::move(source_is_null);
        if (element_type->onlyNull())
            continue;

        ASTPtr candidate = elements[i]->clone();
        const auto left_bare_type = removeNullable(removeLowCardinality(left_operand_type));
        const auto element_bare_type = removeNullable(removeLowCardinality(element_type));
        const bool decimal_float_pair = (isDecimal(left_bare_type) && isFloat(element_bare_type))
            || (isFloat(left_bare_type) && isDecimal(element_bare_type));
        if (decimal_float_pair)
        {
            const ASTPtr & decimal = isDecimal(left_bare_type) ? left_operand : candidate;
            const ASTPtr & floating = isFloat(left_bare_type) ? left_operand : candidate;
            const auto & decimal_type = isDecimal(left_bare_type) ? left_bare_type : element_bare_type;
            auto converted = makeASTFunction(
                "accurateCastOrNull", makeASTFunction("toFloat64", floating->clone()),
                make_intrusive<ASTLiteral>(decimal_type->getName()));
            auto decimal_matches = makeASTFunction("equals", decimal->clone(), converted->clone());
            auto float_matches = makeASTFunction("equals", floating->clone(), makeASTFunction("toFloat64", std::move(converted)));
            auto match = makeASTFunction(
                "ifNull", makeASTFunction("and", std::move(decimal_matches), std::move(float_matches)),
                make_intrusive<ASTLiteral>(0u));
            any_match = any_match ? makeASTFunction("or", std::move(any_match), std::move(match)) : std::move(match);
            continue;
        }
        const bool scalar_left = isNumber(left_bare_type) || isBool(left_bare_type)
            || isStringOrFixedString(left_bare_type) || isEnum(left_bare_type)
            || isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(left_bare_type)
            || isUUID(left_bare_type) || isIPv4(left_bare_type) || isIPv6(left_bare_type);
        const bool scalar_source = isNumber(element_bare_type) || isBool(element_bare_type)
            || isStringOrFixedString(element_bare_type) || isEnum(element_bare_type)
            || isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(element_bare_type)
            || isUUID(element_bare_type) || isIPv4(element_bare_type) || isIPv6(element_bare_type);
        if (scalar_left && (isDynamic(element_bare_type) || isVariant(element_bare_type)
            || (scalar_source && !left_bare_type->equals(*element_bare_type)
                && !(isNumber(left_bare_type) && isNumber(element_bare_type)))))
        {
            auto equals = makeASTFunction("__scalarCarrierValueEqualsForIn", left_operand->clone(), std::move(candidate));
            auto match = makeASTFunction("ifNull", std::move(equals), make_intrusive<ASTLiteral>(0u));
            any_match = any_match ? makeASTFunction("or", std::move(any_match), std::move(match)) : std::move(match);
            continue;
        }
        if ((isDate(left_bare_type) || isDate32(left_bare_type))
            && (isDateTime(element_bare_type) || isDateTime64(element_bare_type)))
        {
            candidate = makeASTFunction(
                "CAST", std::move(candidate),
                make_intrusive<ASTLiteral>("Nullable(" + left_bare_type->getName() + ")"));
        }
        else if (isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(left_bare_type) && isNumber(element_bare_type))
        {
            auto cast_value = makeASTFunction(
                "accurateCastOrNull", candidate->clone(), make_intrusive<ASTLiteral>(left_bare_type->getName()));
            auto round_trip = makeASTFunction(
                "accurateCastOrNull", cast_value->clone(), make_intrusive<ASTLiteral>(element_bare_type->getName()));
            auto exact = makeASTFunction("equals", candidate->clone(), std::move(round_trip));
            candidate = makeASTFunction("if", std::move(exact), std::move(cast_value), make_intrusive<ASTLiteral>(Field{}));
        }
        else if (isNumber(left_bare_type) && isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(element_bare_type))
        {
            auto cast_value = makeASTFunction(
                "accurateCastOrNull", candidate->clone(), make_intrusive<ASTLiteral>(left_bare_type->getName()));
            auto round_trip = makeASTFunction(
                "accurateCastOrNull", cast_value->clone(), make_intrusive<ASTLiteral>(element_bare_type->getName()));
            auto exact = makeASTFunction("equals", candidate->clone(), std::move(round_trip));
            candidate = makeASTFunction("if", std::move(exact), std::move(cast_value), make_intrusive<ASTLiteral>(Field{}));
        }
        else if (isStringOrFixedString(element_bare_type) || isDynamic(element_bare_type) || isVariant(element_bare_type)
            || (isStringOrFixedString(left_bare_type) && isNumber(element_bare_type)))
            candidate = makeASTFunction(
                "accurateCastOrNull", std::move(candidate),
                make_intrusive<ASTLiteral>(left_bare_type->getName()));
        auto equals = makeASTFunction("equals", left_operand->clone(), std::move(candidate));
        auto match = makeASTFunction("ifNull", std::move(equals), make_intrusive<ASTLiteral>(0u));
        any_match = any_match ? makeASTFunction("or", std::move(any_match), std::move(match)) : std::move(match);
    }

    if (!any_match)
        any_match = make_intrusive<ASTLiteral>(0u);
    if (!source_has_null)
        source_has_null = make_intrusive<ASTLiteral>(0u);
    auto result = makeASTFunction(
        "if", std::move(any_match), make_intrusive<ASTLiteral>(1u),
        makeASTFunction("if", std::move(source_has_null), make_intrusive<ASTLiteral>(Field{}), make_intrusive<ASTLiteral>(0u)));
    result = makeASTFunction("if", makeASTFunction("isNull", left_operand->clone()), make_intrusive<ASTLiteral>(Field{}), std::move(result));
    if (isNegativeInFunctionName(node.name))
        result = makeASTFunction("not", std::move(result));
    return result;
}

/// Keep a nullable scalar's source `NULL` separate from its conversion to an
/// `Array` or `Map` candidate. A complex type cannot hold the conversion's `NULL`.
bool hasNestedCalendarDateInComparison(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    const auto left = removeNullable(removeLowCardinality(left_type));
    const auto right = removeNullable(removeLowCardinality(right_type));
    if (const auto * left_array = typeid_cast<const DataTypeArray *>(left.get()))
    {
        if (const auto * right_array = typeid_cast<const DataTypeArray *>(right.get()))
            return hasNestedCalendarDateInComparison(left_array->getNestedType(), right_array->getNestedType());
    }
    if (const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left.get()))
    {
        if (const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right.get());
            right_tuple && left_tuple->getElements().size() == right_tuple->getElements().size())
        {
            for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
                if (hasNestedCalendarDateInComparison(left_tuple->getElements()[i], right_tuple->getElements()[i]))
                    return true;
        }
    }
    if (const auto * left_map = typeid_cast<const DataTypeMap *>(left.get()))
    {
        if (const auto * right_map = typeid_cast<const DataTypeMap *>(right.get()))
            return hasNestedCalendarDateInComparison(left_map->getKeyType(), right_map->getKeyType())
                || hasNestedCalendarDateInComparison(left_map->getValueType(), right_map->getValueType());
    }
    return ((isDate(left) || isDate32(left)) && (isDateTime(right) || isDateTime64(right)))
        || ((isDate(right) || isDate32(right)) && (isDateTime(left) || isDateTime64(left)));
}

bool needsExactCompoundNumericInComparison(const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    const auto left = removeNullable(removeLowCardinality(left_type));
    const auto right = removeNullable(removeLowCardinality(right_type));
    const auto nested_pair_needs_exact_comparison = [](const DataTypePtr & left_nested, const DataTypePtr & right_nested)
    {
        const auto left_bare = removeNullable(removeLowCardinality(left_nested));
        const auto right_bare = removeNullable(removeLowCardinality(right_nested));
        return (isNumber(left_bare) && isNumber(right_bare)
                && !left_bare->equals(*right_bare))
            || (isEnum(left_bare) && isNumber(right_bare))
            || (isNumber(left_bare) && isEnum(right_bare))
            || (isFloat(left_bare) && isFloat(right_bare) && !left_nested->equals(*right_nested))
            || (isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(left_bare) && isNumber(right_bare))
            || (isNumber(left_bare) && isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(right_bare))
            || needsExactCompoundNumericInComparison(left_nested, right_nested);
    };
    if (const auto * left_array = typeid_cast<const DataTypeArray *>(left.get()))
    {
        const auto * right_array = typeid_cast<const DataTypeArray *>(right.get());
        return right_array && nested_pair_needs_exact_comparison(left_array->getNestedType(), right_array->getNestedType());
    }
    if (const auto * left_map = typeid_cast<const DataTypeMap *>(left.get()))
    {
        const auto * right_map = typeid_cast<const DataTypeMap *>(right.get());
        return right_map
            && (nested_pair_needs_exact_comparison(left_map->getKeyType(), right_map->getKeyType())
                || nested_pair_needs_exact_comparison(left_map->getValueType(), right_map->getValueType()));
    }
    if (const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left.get()))
    {
        const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right.get());
        if (!right_tuple || left_tuple->getElements().size() != right_tuple->getElements().size())
            return false;
        for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
            if (nested_pair_needs_exact_comparison(left_tuple->getElements()[i], right_tuple->getElements()[i]))
                return true;
    }
    return false;
}

bool hasCompoundCarrierForIn(const DataTypePtr & left_type, const DataTypePtr & right_type, bool nested = false)
{
    const auto left = removeNullable(removeLowCardinality(left_type));
    const auto right = removeNullable(removeLowCardinality(right_type));
    if (isDynamic(right) || isVariant(right))
        return nested || isArray(left) || isMap(left);
    if (const auto * left_array = typeid_cast<const DataTypeArray *>(left.get()))
    {
        if (const auto * right_array = typeid_cast<const DataTypeArray *>(right.get()))
            return hasCompoundCarrierForIn(left_array->getNestedType(), right_array->getNestedType(), true);
    }
    if (const auto * left_map = typeid_cast<const DataTypeMap *>(left.get()))
    {
        if (const auto * right_map = typeid_cast<const DataTypeMap *>(right.get()))
            return hasCompoundCarrierForIn(left_map->getKeyType(), right_map->getKeyType(), true)
                || hasCompoundCarrierForIn(left_map->getValueType(), right_map->getValueType(), true);
    }
    if (const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left.get()))
    {
        if (const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right.get());
            right_tuple && left_tuple->getElements().size() == right_tuple->getElements().size())
        {
            for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
                if (hasCompoundCarrierForIn(left_tuple->getElements()[i], right_tuple->getElements()[i], true))
                    return true;
        }
    }
    return false;
}

bool hasCompoundStringConversionLeaf(const DataTypePtr & left_type, const DataTypePtr & right_type, bool nested = false)
{
    const auto left = removeNullable(removeLowCardinality(left_type));
    const auto right = removeNullable(removeLowCardinality(right_type));
    if (const auto * left_array = typeid_cast<const DataTypeArray *>(left.get()))
    {
        if (const auto * right_array = typeid_cast<const DataTypeArray *>(right.get()))
            return hasCompoundStringConversionLeaf(left_array->getNestedType(), right_array->getNestedType(), true);
    }
    if (const auto * left_map = typeid_cast<const DataTypeMap *>(left.get()))
    {
        if (const auto * right_map = typeid_cast<const DataTypeMap *>(right.get()))
            return hasCompoundStringConversionLeaf(left_map->getKeyType(), right_map->getKeyType(), true)
                || hasCompoundStringConversionLeaf(left_map->getValueType(), right_map->getValueType(), true);
    }
    if (const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left.get()))
    {
        if (const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right.get());
            right_tuple && left_tuple->getElements().size() == right_tuple->getElements().size())
        {
            for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
                if (hasCompoundStringConversionLeaf(left_tuple->getElements()[i], right_tuple->getElements()[i], true))
                    return true;
        }
    }
    const auto source_is_text_convertible = [](const DataTypePtr & type)
    {
        return isNumber(type) || isBool(type) || isEnum(type)
            || isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(type)
            || isUUID(type) || isIPv4(type) || isIPv6(type);
    };
    return nested && ((source_is_text_convertible(left) && isStringOrFixedString(right))
        || (isStringOrFixedString(left) && source_is_text_convertible(right))
        || (isStringOrFixedString(left) && isStringOrFixedString(right) && !left->equals(*right)));
}

bool hasCompoundFloatLeaf(const DataTypePtr & type)
{
    const auto nested = removeNullable(removeLowCardinality(type));
    if (isFloat(nested))
        return true;
    if (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
        return hasCompoundFloatLeaf(array->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get()))
        return std::ranges::any_of(tuple->getElements(), hasCompoundFloatLeaf);
    if (const auto * map = typeid_cast<const DataTypeMap *>(nested.get()))
        return hasCompoundFloatLeaf(map->getKeyType()) || hasCompoundFloatLeaf(map->getValueType());
    return false;
}

ASTPtr makeExactCompoundNumericInComparison(
    ASTPtr left, ASTPtr right, const DataTypePtr & left_type, const DataTypePtr & right_type);

ASTPtr makeExactCompoundValueInComparison(
    ASTPtr left, ASTPtr right, const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    ASTPtr equal;
    if (needsExactCompoundNumericInComparison(left_type, right_type)
        || ((isArray(removeNullable(removeLowCardinality(left_type)))
                || isMap(removeNullable(removeLowCardinality(left_type)))
                || isTuple(removeNullable(removeLowCardinality(left_type))))
            && removeNullable(removeLowCardinality(left_type))->equals(
                *removeNullable(removeLowCardinality(right_type)))
            && hasCompoundFloatLeaf(left_type)))
        equal = makeExactCompoundNumericInComparison(left->clone(), right->clone(), left_type, right_type);
    else if ((isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(removeNullable(removeLowCardinality(left_type)))
            && isNumber(removeNullable(removeLowCardinality(right_type))))
        || (isNumber(removeNullable(removeLowCardinality(left_type)))
            && isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(removeNullable(removeLowCardinality(right_type)))))
    {
        const auto left_bare = removeNullable(removeLowCardinality(left_type));
        const auto right_bare = removeNullable(removeLowCardinality(right_type));
        auto cast_value = makeASTFunction(
            "accurateCastOrNull", right->clone(), make_intrusive<ASTLiteral>(left_bare->getName()));
        auto round_trip = makeASTFunction(
            "accurateCastOrNull", cast_value->clone(), make_intrusive<ASTLiteral>(right_bare->getName()));
        auto exact = makeASTFunction("equals", right->clone(), std::move(round_trip));
        auto candidate = makeASTFunction("if", std::move(exact), std::move(cast_value), make_intrusive<ASTLiteral>(Field{}));
        equal = makeASTFunction("equals", left->clone(), std::move(candidate));
    }
    else if ((isEnum(removeNullable(removeLowCardinality(left_type)))
                && isNumber(removeNullable(removeLowCardinality(right_type))))
        || (isNumber(removeNullable(removeLowCardinality(left_type)))
                && isEnum(removeNullable(removeLowCardinality(right_type)))))
    {
        auto numeric_left = isEnum(removeNullable(removeLowCardinality(left_type)))
            ? makeASTFunction("toInt16", left->clone()) : left->clone();
        auto numeric_right = isEnum(removeNullable(removeLowCardinality(right_type)))
            ? makeASTFunction("toInt16", right->clone()) : right->clone();
        equal = makeASTFunction("equals", std::move(numeric_left), std::move(numeric_right));
    }
    else if (isNumber(removeNullable(removeLowCardinality(left_type)))
        && isNumber(removeNullable(removeLowCardinality(right_type))))
    {
        auto scalar_in = makeASTFunction("in", left->clone(), right->clone());
        equal = makeNumericNonConstantInReplacement(
            *scalar_in, left_type, right_type, DataTypes{right_type}, false);
    }
    else
        equal = makeASTFunction("equals", left->clone(), right->clone());
    auto left_null = makeASTFunction("isNull", left->clone());
    auto right_null = makeASTFunction("isNull", right->clone());
    auto either_null = makeASTFunction("or", left_null->clone(), right_null->clone());
    auto both_null = makeASTFunction("and", std::move(left_null), std::move(right_null));
    auto non_null_equal = makeASTFunction("ifNull", std::move(equal), make_intrusive<ASTLiteral>(Field{0u}));
    return makeASTFunction("if", std::move(either_null), std::move(both_null), std::move(non_null_equal));
}

ASTPtr makeExactArrayInComparison(
    ASTPtr left_array, ASTPtr right_array, const DataTypePtr & left_value_type, const DataTypePtr & right_value_type)
{
    const String left_name = "__in_exact_compound_left";
    const String right_name = "__in_exact_compound_right";
    auto value_equal = makeExactCompoundValueInComparison(
        make_intrusive<ASTIdentifier>(left_name), make_intrusive<ASTIdentifier>(right_name),
        left_value_type, right_value_type);
    auto lambda = makeASTLambda({left_name, right_name}, std::move(value_equal));
    auto same_length = makeASTFunction(
        "equals", makeASTFunction("length", left_array->clone()), makeASTFunction("length", right_array->clone()));
    auto resized = makeASTFunction(
        "arrayResize", std::move(right_array), makeASTFunction("length", left_array->clone()));
    auto all_equal = makeASTFunction("arrayAll", std::move(lambda), std::move(left_array), std::move(resized));
    return makeASTFunction("and", std::move(same_length), std::move(all_equal));
}

ASTPtr makeExactCompoundNumericInComparison(
    ASTPtr left, ASTPtr right, const DataTypePtr & left_type, const DataTypePtr & right_type)
{
    const auto left_bare = removeNullable(removeLowCardinality(left_type));
    const auto right_bare = removeNullable(removeLowCardinality(right_type));
    if (const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left_bare.get()))
    {
        const auto * right_tuple = assert_cast<const DataTypeTuple *>(right_bare.get());
        ASTPtr result;
        for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
        {
            auto index = make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1));
            auto equal = makeExactCompoundValueInComparison(
                makeASTFunction("tupleElement", left->clone(), index->clone()),
                makeASTFunction("tupleElement", right->clone(), index),
                left_tuple->getElements()[i], right_tuple->getElements()[i]);
            result = result ? makeASTFunction("and", std::move(result), std::move(equal)) : std::move(equal);
        }
        return result ? result : make_intrusive<ASTLiteral>(1u);
    }
    if (const auto * left_array = typeid_cast<const DataTypeArray *>(left_bare.get()))
    {
        const auto * right_array = assert_cast<const DataTypeArray *>(right_bare.get());
        return makeExactArrayInComparison(
            std::move(left), std::move(right), left_array->getNestedType(), right_array->getNestedType());
    }

    const auto * left_map = assert_cast<const DataTypeMap *>(left_bare.get());
    const auto * right_map = assert_cast<const DataTypeMap *>(right_bare.get());
    auto keys_equal = makeExactArrayInComparison(
        makeASTFunction("mapKeys", left->clone()), makeASTFunction("mapKeys", right->clone()),
        left_map->getKeyType(), right_map->getKeyType());
    auto values_equal = makeExactArrayInComparison(
        makeASTFunction("mapValues", std::move(left)), makeASTFunction("mapValues", std::move(right)),
        left_map->getValueType(), right_map->getValueType());
    return makeASTFunction("and", std::move(keys_equal), std::move(values_equal));
}

ASTPtr makeComplexNonConstantInReplacement(
    const ASTFunction & node,
    const DataTypePtr & left_operand_type,
    const DataTypePtr & right_operand_type,
    const DataTypes & element_types,
    bool right_operand_tuple_function_is_set)
{
    const auto & left_operand = node.arguments->children.at(0);
    const auto & right_operand = node.arguments->children.at(1);
    const auto left_bare_type = removeNullable(removeLowCardinality(left_operand_type));
    ASTs elements;
    if (const auto * function = right_operand->as<ASTFunction>();
        function && function->name == "tuple" && right_operand_tuple_function_is_set)
    {
        for (const auto & child : function->arguments->children)
            elements.push_back(child->clone());
    }
    else if (right_operand_type && isTuple(removeNullable(right_operand_type)))
    {
        for (size_t i = 0; i < element_types.size(); ++i)
            elements.push_back(makeASTFunction(
                "tupleElement", right_operand->clone(), make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1))));
    }
    else
    {
        elements.push_back(right_operand->clone());
    }

    ASTPtr any_match;
    ASTPtr source_has_null;
    for (size_t i = 0; i < elements.size(); ++i)
    {
        const auto & source_type = element_types.at(i);
        auto source_is_null = makeASTFunction("isNull", elements[i]->clone());
        source_has_null = source_has_null
            ? makeASTFunction("or", std::move(source_has_null), source_is_null->clone())
            : source_is_null->clone();
        if (source_type->onlyNull())
            continue;

        const auto source_bare_type = removeNullable(removeLowCardinality(source_type));
        ASTPtr match;
        if (hasCompoundCarrierForIn(left_operand_type, source_type)
            || hasCompoundStringConversionLeaf(left_operand_type, source_type)
            || (removeNullable(removeLowCardinality(left_operand_type))->equals(*source_bare_type)
                && (isArray(source_bare_type) || isMap(source_bare_type))
                && hasCompoundFloatLeaf(left_operand_type)))
        {
            match = makeASTFunction(
                isMap(left_bare_type) ? "__mapValueEqualsForIn" : "__arrayValueEqualsForIn",
                left_operand->clone(), elements[i]->clone());
        }
        else if (needsExactCompoundNumericInComparison(left_operand_type, source_type))
        {
            match = makeExactCompoundNumericInComparison(
                left_operand->clone(), elements[i]->clone(), left_operand_type, source_type);
        }
        else if (isDynamic(source_bare_type) || isVariant(source_bare_type))
        {
            if (isMap(left_bare_type))
                match = makeASTFunction(
                    "__mapValueEqualsForIn", left_operand->clone(), elements[i]->clone());
            else
                match = makeASTFunction(
                    "__arrayValueEqualsForIn", left_operand->clone(), elements[i]->clone());
        }
        else if (isStringOrFixedString(source_bare_type))
        {
            if (isMap(left_bare_type))
                match = makeASTFunction("__mapValueEqualsForIn", left_operand->clone(), elements[i]->clone());
            else
                match = makeASTFunction("__arrayValueEqualsForIn", left_operand->clone(), elements[i]->clone());
        }
        else if ((isArray(left_bare_type) && isArray(source_bare_type))
            || (isMap(left_bare_type) && isMap(source_bare_type)))
        {
            ASTPtr candidate = elements[i]->clone();
            if (!tryGetLeastSupertype(DataTypes{left_operand_type, source_type}))
                candidate = makeASTFunction(
                    "CAST", std::move(candidate), make_intrusive<ASTLiteral>(left_bare_type->getName()));
            match = makeASTFunction("has", makeASTFunction("array", std::move(candidate)), left_operand->clone());
        }

        if (match)
        {
            match = makeASTFunction("ifNull", std::move(match), make_intrusive<ASTLiteral>(0u));
            any_match = any_match ? makeASTFunction("or", std::move(any_match), std::move(match)) : std::move(match);
        }
    }

    if (!any_match)
        any_match = make_intrusive<ASTLiteral>(0u);
    if (!source_has_null)
        source_has_null = make_intrusive<ASTLiteral>(0u);
    ASTPtr result = makeASTFunction(
        "if", std::move(any_match), make_intrusive<ASTLiteral>(1u),
        makeASTFunction("if", std::move(source_has_null), make_intrusive<ASTLiteral>(Field{}), make_intrusive<ASTLiteral>(0u)));
    result = makeASTFunction(
        "if", makeASTFunction("isNull", left_operand->clone()), make_intrusive<ASTLiteral>(Field{}), std::move(result));
    if (isNegativeInFunctionName(node.name))
        result = makeASTFunction("not", std::move(result));
    return result;
}

/// Keep array membership in constraints on the same candidate comparison path
/// as scalar membership. Separate lambda arrays avoid narrowing mixed numeric
/// types and keep the left value independent of the lambda's identifier scope.
ASTPtr makeArrayCandidateInReplacement(
    const ASTFunction & node,
    const DataTypePtr & left_operand_type,
    const DataTypePtr & element_type,
    bool compare_complex)
{
    const auto & left_operand = node.arguments->children.at(0);
    const auto & right_operand = node.arguments->children.at(1);
    const String left_name = "__in_array_left";
    const String element_name = "__in_array_element";
    auto scalar_in = makeASTFunction(
        "in", make_intrusive<ASTIdentifier>(left_name), make_intrusive<ASTIdentifier>(element_name));
    auto comparison = compare_complex
        ? makeComplexNonConstantInReplacement(*scalar_in, left_operand_type, element_type, DataTypes{element_type}, false)
        : makeNumericNonConstantInReplacement(*scalar_in, left_operand_type, element_type, DataTypes{element_type}, false);
    auto lambda = makeASTLambda({left_name, element_name}, std::move(comparison));
    auto left_values = makeASTFunction(
        "arrayWithConstant", makeASTFunction("length", right_operand->clone()), left_operand->clone());
    auto comparisons = makeASTFunction("arrayMap", std::move(lambda), std::move(left_values), right_operand->clone());
    auto has_match = makeASTFunction("has", comparisons->clone(), make_intrusive<ASTLiteral>(1u));
    auto has_unknown = makeASTFunction("has", std::move(comparisons), make_intrusive<ASTLiteral>(Field{}));
    ASTPtr result = makeASTFunction(
        "if", std::move(has_match), make_intrusive<ASTLiteral>(1u),
        makeASTFunction("if", std::move(has_unknown), make_intrusive<ASTLiteral>(Field{}), make_intrusive<ASTLiteral>(0u)));
    if (isNegativeInFunctionName(node.name))
        result = makeASTFunction("not", std::move(result));
    return result;
}

ASTPtr makeNonConstantInReplacement(
    const ASTFunction & node,
    bool right_operand_is_array,
    bool right_operand_tuple_function_is_set,
    bool include_right_operand_tuple_value,
    const DataTypePtr & right_operand_type,
    bool left_operand_is_tuple,
    size_t left_operand_key_column_count,
    bool left_operand_is_always_null,
    const DataTypePtr & cast_elements_to,
    bool use_standard_null_semantics)
{
    const auto & arguments = node.arguments->children;
    const auto & left_operand = arguments.at(0);
    const auto & right_operand = arguments.at(1);

    if (use_standard_null_semantics)
    {
        ASTPtr right_operand_array = makeArrayForNonConstantInRightOperand(
            right_operand,
            right_operand_is_array,
            right_operand_tuple_function_is_set,
            include_right_operand_tuple_value,
            right_operand_type,
            left_operand_is_tuple,
            cast_elements_to);

        ASTPtr result = makeFunctionCall("if",
            {
                makeASTFunction("has", right_operand_array->clone(), left_operand->clone()),
                make_intrusive<ASTLiteral>(1u),
                makeFunctionCall("if",
                    {
                        makeASTFunction("has", right_operand_array->clone(), make_intrusive<ASTLiteral>(Field{})),
                        make_intrusive<ASTLiteral>(Field{}),
                        make_intrusive<ASTLiteral>(0u),
                    }),
            });

        result = makeFunctionCall("if",
            {
                makeASTFunction("isNull", left_operand->clone()),
                make_intrusive<ASTLiteral>(Field{}),
                std::move(result),
            });

        result = makeFunctionCall("if",
            {
                makeASTFunction("empty", std::move(right_operand_array)),
                make_intrusive<ASTLiteral>(0u),
                std::move(result),
            });

        if (isNegativeInFunctionName(node.name))
            result = makeASTFunction("not", std::move(result));

        return result;
    }

    /// The constant `Set` path decides `NULL IN (...)` under compare-nulls semantics purely
    /// by `NULL` presence among the set elements, without requiring a common element type.
    /// Mirror it row-wise as `or(isNull(e1), ..., isNull(en))` instead of building an
    /// `array(...)` of the elements, which could fail with `NO_COMMON_TYPE` for a
    /// heterogeneous RHS. An array RHS keeps the `has` rewrite: `has(arr, NULL)` already
    /// tests `NULL` presence and the array has a common element type by construction.
    /// A left-hand side of type `Nullable(Nothing)`, such as `materialize(NULL)`, is `NULL`
    /// in every row and follows the same rewrite as a literal `NULL`.
    const auto * left_literal = left_operand->as<ASTLiteral>();
    const bool left_operand_is_null = (left_literal && left_literal->value.isNull()) || left_operand_is_always_null;
    if (left_operand_is_null && inFunctionComparesNulls(node.name) && !right_operand_is_array)
    {
        ASTPtr null_presence;
        auto add_element_is_null = [&](ASTPtr element)
        {
            ASTPtr element_is_null = makeASTFunction("isNull", std::move(element));
            if (null_presence)
                null_presence = makeASTFunction("or", std::move(null_presence), std::move(element_is_null));
            else
                null_presence = std::move(element_is_null);
        };

        const auto * right_operand_function = right_operand->as<ASTFunction>();
        const auto * right_operand_tuple_type = right_operand_type
            ? typeid_cast<const DataTypeTuple *>(removeNullable(right_operand_type).get())
            : nullptr;
        if (right_operand_function && right_operand_function->name == "tuple" && right_operand_tuple_function_is_set)
        {
            for (const auto & child : right_operand_function->arguments->children)
                add_element_is_null(child->clone());
        }
        else if (right_operand_tuple_type && !left_operand_is_tuple)
        {
            for (size_t i = 0; i != right_operand_tuple_type->getElements().size(); ++i)
                add_element_is_null(
                    makeASTFunction("tupleElement", right_operand->clone(), make_intrusive<ASTLiteral>(static_cast<UInt64>(i + 1))));
        }
        else
        {
            add_element_is_null(right_operand->clone());
        }

        if (!null_presence)
            null_presence = make_intrusive<ASTLiteral>(0u);

        if (isNegativeInFunctionName(node.name))
            null_presence = makeASTFunction("not", std::move(null_presence));

        return null_presence;
    }

    /// `NULL IN (...)` with `transform_null_in = 0` is `NULL` regardless of the set elements,
    /// and the elements are not required to share a common type with each other. Mirror the
    /// analyzer and return a typed `NULL` directly instead of building an `array(...)` of the
    /// elements, which could fail with `NO_COMMON_TYPE` for a heterogeneous RHS.
    if (left_operand_is_null && !inFunctionComparesNulls(node.name) && !right_operand_is_array)
        return makeASTFunction(
            "CAST", make_intrusive<ASTLiteral>(Field{}), make_intrusive<ASTLiteral>(String("Nullable(UInt8)")));

    ASTPtr right_operand_array = makeArrayForNonConstantInRightOperand(
        right_operand,
        right_operand_is_array,
        right_operand_tuple_function_is_set,
        include_right_operand_tuple_value,
        right_operand_type,
        left_operand_is_tuple,
        cast_elements_to);

    auto has_function = makeASTFunction(
        "has",
        std::move(right_operand_array),
        left_operand->clone());

    ASTPtr result = has_function;
    /// `IN` compares the columns of a multi-column key separately, and with `transform_null_in = 0` a NULL
    /// element never matches, while `has` compares the tuples as values, where equal NULL elements match.
    /// Guard the elements to preserve the `IN` semantics; a single key needs no guard, its NULL fields are
    /// values.
    if (!inFunctionComparesNulls(node.name) && left_operand_key_column_count > 1)
        result = makeASTFunction(
            "and",
            makeTupleHasNoNullElementsPredicate(left_operand, left_operand_key_column_count),
            std::move(result));

    if (!inFunctionComparesNulls(node.name))
    {
        result = makeFunctionCall("if",
            {
                makeASTFunction("isNull", left_operand->clone()),
                make_intrusive<ASTLiteral>(Field{}),
                std::move(result),
            });
    }

    if (isNegativeInFunctionName(node.name))
        result = makeASTFunction("not", std::move(result));

    return result;
}
}

FutureSetPtr makeExplicitSet(
    const ASTFunction * node, const ActionsDAG & actions, ContextPtr context, PreparedSets & prepared_sets)
{
    if (inFunctionComparesNulls(node->name) && context->getSettingsRef()[Setting::in_null_as_unknown])
    {
        auto mutable_context = Context::createCopy(context);
        mutable_context->setSetting("in_null_as_unknown", Field(0u));
        context = std::move(mutable_context);
    }

    const IAST & args = *node->arguments;

    if (args.children.size() != 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Wrong number of arguments passed to function in");

    const ASTPtr & left_arg = args.children.at(0);
    const ASTPtr & right_arg = args.children.at(1);

    auto column_name = left_arg->getColumnName();
    const auto & dag_node = actions.findInOutputs(column_name);
    const DataTypePtr & left_arg_type = dag_node.result_type;

    const auto & right_arg_func = boost::dynamic_pointer_cast<ASTFunction>(right_arg);

    ColumnsWithTypeAndName block;
    SetSourceInfo source_info;
    if (right_arg_func && (right_arg_func->name == "tuple" || right_arg_func->name == "array"))
        block = createBlockForSet(left_arg_type, right_arg_func, context, &source_info);
    else
        block = createBlockForSet(left_arg_type, right_arg, context, &source_info);

    if (block.empty())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Function 'in' second argument evaluated to Block with no columns");

    DataTypes set_element_types;
    set_element_types.reserve(block.size());
    for (const auto & elem : block)
        set_element_types.push_back(elem.type);

    auto set_element_keys = Set::getElementTypes(
        std::move(set_element_types),
        context->getSettingsRef()[Setting::transform_null_in]
            || context->getSettingsRef()[Setting::in_null_as_unknown]);

    auto set_key = PreparedSets::distinguishNullMode(
        right_arg->getTreeHash(/*ignore_aliases=*/ true), context->getSettingsRef()[Setting::in_null_as_unknown]);
    if (auto set = prepared_sets.findTuple(set_key, set_element_keys))
        return set; /// Already prepared.

    return prepared_sets.addFromTuple(
        set_key,
        right_arg_func,
        std::move(block),
        context->getSettingsRef(),
        context->getSettingsRef()[Setting::in_null_as_unknown] ? std::optional<bool>{source_info.is_empty} : std::nullopt,
        context->getSettingsRef()[Setting::in_null_as_unknown] && source_info.has_null);
}

class ScopeStack::Index
{
    /// Map column name -> Node.
    /// Use string_view as key which always points to Node::result_name.
    std::unordered_map<std::string_view, const ActionsDAG::Node *> map;
    ActionsDAG::NodeRawConstPtrs & index;

public:
    explicit Index(ActionsDAG::NodeRawConstPtrs & index_) : index(index_)
    {
        for (const auto * node : index)
            map.emplace(node->result_name, node);
    }
    ~Index() = default;

    void addNode(const ActionsDAG::Node * node)
    {
        bool inserted = map.emplace(node->result_name, node).second;
        if (!inserted)
            throw Exception(ErrorCodes::DUPLICATE_COLUMN, "Column '{}' already exists", node->result_name);

        index.push_back(node);
    }

    [[nodiscard]] const ActionsDAG::Node * tryGetNode(const std::string & name) const
    {
        auto it = map.find(name);
        if (it == map.end())
            return nullptr;

        return it->second;
    }

    [[nodiscard]] const ActionsDAG::Node & getNode(const std::string & name) const
    {
        const auto * node = tryGetNode(name);
        if (!node)
            throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown identifier: '{}'", name);

        return *node;
    }

    [[nodiscard]] bool contains(const std::string & name) const { return map.contains(name); }

    [[nodiscard]] std::vector<std::string_view> getAllNames() const
    {
        std::vector<std::string_view> result;
        result.reserve(map.size());
        for (auto const & e : map)
            result.emplace_back(e.first);
        return result;
    }
};

ScopeStack::Level::Level() = default;
ScopeStack::Level::~Level() = default;
ScopeStack::Level::Level(Level &&) noexcept = default;

ActionsMatcher::Data::Data(
    ContextPtr context_,
    SizeLimits set_size_limit_,
    size_t subquery_depth_,
    std::reference_wrapper<const NamesAndTypesList> source_columns_,
    ActionsDAG actions_dag,
    PreparedSetsPtr prepared_sets_,
    bool no_subqueries_,
    bool no_makeset_,
    bool only_consts_,
    AggregationKeysInfo aggregation_keys_info_,
    bool build_expression_with_window_functions_,
    bool is_create_parameterized_view_)
    : WithContext(context_)
    , set_size_limit(set_size_limit_)
    , subquery_depth(subquery_depth_)
    , source_columns(source_columns_)
    , prepared_sets(prepared_sets_)
    , no_subqueries(no_subqueries_)
    , no_makeset(no_makeset_)
    , only_consts(only_consts_)
    , visit_depth(0)
    , actions_stack(std::move(actions_dag), context_)
    , aggregation_keys_info(aggregation_keys_info_)
    , build_expression_with_window_functions(build_expression_with_window_functions_)
    , is_create_parameterized_view(is_create_parameterized_view_)
    , next_unique_suffix(actions_stack.getLastActions().getOutputs().size() + 1)
{
}

bool ActionsMatcher::Data::hasColumn(const String & column_name) const
{
    return actions_stack.getLastActionsIndex().contains(column_name);
}

std::vector<std::string_view> ActionsMatcher::Data::getAllColumnNames() const
{
    const auto & index = actions_stack.getLastActionsIndex();
    return index.getAllNames();
}

ScopeStack::ScopeStack(ActionsDAG actions_dag, ContextPtr context_) : WithContext(context_)
{
    auto & level = stack.emplace_back();
    level.actions_dag = std::move(actions_dag);
    level.index = std::make_unique<ScopeStack::Index>(level.actions_dag.getOutputs());

    for (const auto & node : level.actions_dag.getOutputs())
        if (node->type == ActionsDAG::ActionType::INPUT)
            level.inputs.emplace(node->result_name);
}

void ScopeStack::pushLevel(const NamesAndTypesList & input_columns)
{
    auto & level = stack.emplace_back();
    level.index = std::make_unique<ScopeStack::Index>(level.actions_dag.getOutputs());
    const auto & prev = stack[stack.size() - 2];

    for (const auto & input_column : input_columns)
    {
        const auto & node = level.actions_dag.addInput(input_column.name, input_column.type);
        level.index->addNode(&node);
        level.inputs.emplace(input_column.name);
    }

    for (const auto & node : prev.actions_dag.getOutputs())
    {
        if (!level.index->contains(node->result_name))
        {
            const auto & input = level.actions_dag.addInput({node->column, node->result_type, node->result_name});
            level.index->addNode(&input);
        }
    }
}

size_t ScopeStack::getColumnLevel(const std::string & name)
{
    for (size_t i = stack.size(); i > 0;)
    {
        --i;

        if (stack[i].inputs.contains(name))
            return i;

        const auto * node = stack[i].index->tryGetNode(name);
        if (node && node->type != ActionsDAG::ActionType::INPUT)
            return i;
    }

    throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown identifier: {}", name);
}

void ScopeStack::addColumn(ColumnConstPtr column, DataTypePtr type, std::string name)
{
    const auto & node = stack[0].actions_dag.addColumn(std::move(column), std::move(type), std::move(name));
    stack[0].index->addNode(&node);

    for (size_t j = 1; j < stack.size(); ++j)
    {
        const auto & input = stack[j].actions_dag.addInput({node.column, node.result_type, node.result_name});
        stack[j].index->addNode(&input);
    }
}

void ScopeStack::addAlias(const std::string & name, std::string alias)
{
    auto level = getColumnLevel(name);
    const auto & source = stack[level].index->getNode(name);
    const auto & node = stack[level].actions_dag.addAlias(source, std::move(alias));
    stack[level].index->addNode(&node);

    for (size_t j = level + 1; j < stack.size(); ++j)
    {
        const auto & input = stack[j].actions_dag.addInput({node.column, node.result_type, node.result_name});
        stack[j].index->addNode(&input);
    }
}

void ScopeStack::addArrayJoin(const std::string & source_name, std::string result_name)
{
    getColumnLevel(source_name);

    const auto * source_node = stack.front().index->tryGetNode(source_name);
    if (!source_node)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expression with arrayJoin cannot depend on lambda argument: {}",
                        source_name);

    const auto & node = stack.front().actions_dag.addArrayJoin(*source_node, std::move(result_name));
    stack.front().index->addNode(&node);

    for (size_t j = 1; j < stack.size(); ++j)
    {
        const auto & input = stack[j].actions_dag.addInput({node.column, node.result_type, node.result_name});
        stack[j].index->addNode(&input);
    }
}

void ScopeStack::addFunction(
    const FunctionOverloadResolverPtr & function,
    const Names & argument_names,
    std::string result_name)
{
    size_t level = 0;
    for (const auto & argument : argument_names)
        level = std::max(level, getColumnLevel(argument));

    ActionsDAG::NodeRawConstPtrs children;
    children.reserve(argument_names.size());
    for (const auto & argument : argument_names)
        children.push_back(&stack[level].index->getNode(argument));

    const auto & node = stack[level].actions_dag.addFunction(function, std::move(children), std::move(result_name));
    stack[level].index->addNode(&node);

    {
        auto & mutable_node = const_cast<ActionsDAG::Node &>(node);
        bool node_has_secret = findSecretArguments(node).hasSecrets();
        bool child_has_secret = std::any_of(
            node.children.begin(), node.children.end(), [](const ActionsDAG::Node * child) { return child->is_masked_secret; });
        mutable_node.is_masked_secret = node_has_secret || (node.column && child_has_secret);
    }

    for (size_t j = level + 1; j < stack.size(); ++j)
    {
        const auto & input = stack[j].actions_dag.addInput({node.column, node.result_type, node.result_name});
        stack[j].index->addNode(&input);
    }
}

ActionsDAG ScopeStack::popLevel()
{
    auto res = std::move(stack.back().actions_dag);
    stack.pop_back();
    return res;
}

std::string ScopeStack::dumpNames() const
{
    return stack.back().actions_dag.dumpNames();
}

const ActionsDAG & ScopeStack::getLastActions() const
{
    return stack.back().actions_dag;
}

const ScopeStack::Index & ScopeStack::getLastActionsIndex() const
{
    return *stack.back().index;
}

bool ActionsMatcher::needChildVisit(const ASTPtr & node, const ASTPtr & child)
{
    /// Visit children themself
    if (node->as<ASTIdentifier>() ||
        node->as<ASTTableIdentifier>() ||
        node->as<ASTFunction>() ||
        node->as<ASTLiteral>() ||
        node->as<ASTExpressionList>())
        return false;

    /// Do not go to FROM, JOIN, UNION
    if (child->as<ASTTableExpression>() ||
        child->as<ASTSelectQuery>())
        return false;

    return true;
}

void ActionsMatcher::visit(const ASTPtr & ast, Data & data)
{
    checkStackSize();

    if (const auto * identifier = ast->as<ASTIdentifier>())
        visit(*identifier, ast, data);
    else if (const auto * table = ast->as<ASTTableIdentifier>())
        visit(*table, ast, data);
    else if (const auto * node = ast->as<ASTFunction>())
        visit(*node, ast, data);
    else if (const auto * literal = ast->as<ASTLiteral>())
        visit(*literal, ast, data);
    else if (auto * expression_list = ast->as<ASTExpressionList>())
        visit(*expression_list, ast, data);
    else
    {
        for (auto & child : ast->children)
            if (needChildVisit(ast, child))
                visit(child, data);
    }
}

std::optional<NameAndTypePair> ActionsMatcher::getNameAndTypeFromAST(const ASTPtr & ast, Data & data)
{
    // If the argument is a literal, we generated a unique column name for it.
    // Use it instead of a generic display name.
    auto child_column_name = ast->getColumnName();
    const auto * as_literal = ast->as<ASTLiteral>();
    if (as_literal)
    {
        chassert(!as_literal->unique_column_name.empty());
        child_column_name = as_literal->unique_column_name;
    }

    const auto & index = data.actions_stack.getLastActionsIndex();
    if (const auto * node = index.tryGetNode(child_column_name))
        return NameAndTypePair(child_column_name, node->result_type);

    if (!data.only_consts)
        throw Exception(ErrorCodes::UNKNOWN_IDENTIFIER, "Unknown identifier: {}; there are columns: {}",
            child_column_name, data.actions_stack.dumpNames());

    return {};
}

ASTs ActionsMatcher::doUntuple(const ASTFunction * function, ActionsMatcher::Data & data)
{
    if (function->arguments->children.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Number of arguments for function untuple doesn't match. Passed {}, should be 1",
                        function->arguments->children.size());

    auto & child = function->arguments->children[0];

    /// Calculate nested function.
    visit(child, data);

    /// Get type and name for tuple argument
    auto tuple_name_type = getNameAndTypeFromAST(child, data);
    if (!tuple_name_type)
        return {};

    auto result_type = tuple_name_type->type;
    DataTypePtr result_type_without_nullable = removeNullable(result_type);
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(result_type_without_nullable.get());

    if (!tuple_type)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function untuple expect tuple argument, got {}",
                        result_type->getName());

    ASTs columns;
    size_t tid = 0;
    auto untuple_alias = function->tryGetAlias();
    for (const auto & element_name : tuple_type->getElementNames())
    {
        auto tuple_ast = function->arguments->children[0];

        /// This transformation can lead to exponential growth of AST size, let's check it.
        tuple_ast->checkSize(data.getContext()->getSettingsRef()[Setting::max_ast_elements]);

        if (tid != 0)
            tuple_ast = tuple_ast->clone();

        auto literal = make_intrusive<ASTLiteral>(UInt64{++tid});
        visit(*literal, literal, data);

        auto func = makeASTOperator("tupleElement", tuple_ast, literal);
        if (!untuple_alias.empty())
        {
            auto element_alias = tuple_type->hasExplicitNames() ? element_name : toString(tid);
            func->setAlias(untuple_alias + "." + element_alias);
        }

        auto function_builder = FunctionFactory::instance().get(func->name, data.getContext());
        data.addFunction(function_builder, {tuple_name_type->name, literal->getColumnName()}, func->getColumnName());

        columns.push_back(std::move(func));
    }

    return columns;
}

void ActionsMatcher::visit(ASTExpressionList & expression_list, const ASTPtr &, Data & data)
{
    size_t num_children = expression_list.children.size();
    for (size_t i = 0; i < num_children; ++i)
    {
        if (const auto * function = expression_list.children[i]->as<ASTFunction>())
        {
            if (function->name == "untuple")
            {
                auto columns = doUntuple(function, data);

                if (columns.empty())
                    continue;

                expression_list.children.erase(expression_list.children.begin() + i);
                expression_list.children.insert(expression_list.children.begin() + i, columns.begin(), columns.end());
                num_children += columns.size() - 1;
                i += columns.size() - 1;
            }
            else
                visit(expression_list.children[i], data);
        }
        else
            visit(expression_list.children[i], data);
    }
}

void ActionsMatcher::visit(const ASTIdentifier & identifier, const ASTPtr &, Data & data)
{

    auto column_name = identifier.getColumnName();
    if (data.hasColumn(column_name))
        return;

    if (!data.only_consts)
    {
        /// The requested column is not in the block.
        /// If such a column exists in the table, then the user probably forgot to surround it with an aggregate function or add it to GROUP BY.

        for (const auto & column_name_type : data.source_columns)
        {
            if (column_name_type.name == column_name)
            {
                throw Exception(ErrorCodes::NOT_AN_AGGREGATE,
                    "Column {} is not under aggregate function and not in GROUP BY. Have columns: {}",
                    backQuote(column_name), toString(data.getAllColumnNames()));
            }
        }

        /// Special check for WITH statement alias. Add alias action to be able to use this alias.
        if (identifier.preferAliasToColumnName() && !identifier.alias.empty())
            data.addAlias(identifier.name(), identifier.alias);
    }
}

namespace
{
void checkFunctionHasEmptyNullsAction(const ASTFunction & node)
{
    if (node.getNullsAction() != NullsAction::EMPTY)
        throw Exception(
            ErrorCodes::SYNTAX_ERROR,
            "Function {} cannot use {} NULLS",
            node.name,
            node.getNullsAction() == NullsAction::IGNORE_NULLS ? "IGNORE" : "RESPECT");
}
}

void ActionsMatcher::visit(const ASTFunction & node, const ASTPtr & ast, Data & data)
{
    auto column_name = ast->getColumnName();
    if (data.hasColumn(column_name))
        return;

    if (node.name == "lambda")
        throw Exception(ErrorCodes::UNEXPECTED_EXPRESSION, "Unexpected lambda expression");

    /// Function arrayJoin.
    if (node.name == "arrayJoin")
    {
        if (node.arguments->children.size() != 1)
            throw Exception(ErrorCodes::TYPE_MISMATCH, "arrayJoin requires exactly 1 argument");
        checkFunctionHasEmptyNullsAction(node);

        ASTPtr arg = node.arguments->children.at(0);
        visit(arg, data);
        if (!data.only_consts)
            data.addArrayJoin(arg->getColumnName(), column_name);

        return;
    }

    if (node.name == "grouping")
    {
        checkFunctionHasEmptyNullsAction(node);
        if (data.only_consts)
            return; // Can not perform constant folding, because this function can be executed only after GROUP BY

        size_t arguments_size = node.arguments->children.size();
        if (arguments_size == 0)
            throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Function GROUPING expects at least one argument");
        if (arguments_size > 64)
            throw Exception(ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
                            "Function GROUPING can have up to 64 arguments, but {} provided", arguments_size);
        auto keys_info = data.aggregation_keys_info;
        auto aggregation_keys_number = keys_info.aggregation_keys.size();

        ColumnNumbers arguments_indexes;
        for (auto const & arg : node.arguments->children)
        {
            size_t pos = keys_info.aggregation_keys.getPosByName(arg->getColumnName());
            if (pos == aggregation_keys_number)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument of GROUPING function {} is not a part of GROUP BY clause", arg->getColumnName());
            arguments_indexes.push_back(pos);
        }

        switch (keys_info.group_by_kind)
        {
            case GroupByKind::GROUPING_SETS:
            {
                data.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGroupingForGroupingSets>(std::move(arguments_indexes), keys_info.grouping_set_keys, data.getContext()->getSettingsRef()[Setting::force_grouping_standard_compatibility])), { "__grouping_set" }, column_name);
                break;
            }
            case GroupByKind::ROLLUP:
                data.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGroupingForRollup>(std::move(arguments_indexes), aggregation_keys_number, data.getContext()->getSettingsRef()[Setting::force_grouping_standard_compatibility])), { "__grouping_set" }, column_name);
                break;
            case GroupByKind::CUBE:
            {
                data.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGroupingForCube>(std::move(arguments_indexes), aggregation_keys_number, data.getContext()->getSettingsRef()[Setting::force_grouping_standard_compatibility])), { "__grouping_set" }, column_name);
                break;
            }
            case GroupByKind::ORDINARY:
            {
                data.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionGroupingOrdinary>(std::move(arguments_indexes), data.getContext()->getSettingsRef()[Setting::force_grouping_standard_compatibility])), {}, column_name);
                break;
            }
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Unexpected kind of GROUP BY clause for GROUPING function: {}", keys_info.group_by_kind);
        }
        return;
    }

    FutureSetPtr prepared_set;
    if (checkFunctionIsInOrGlobalInOperator(node))
    {
        checkFunctionHasEmptyNullsAction(node);
        /// Let's find the type of the first argument (then getActionsImpl will be called again and will not affect anything).
        visit(node.arguments->children.at(0), data);

        DataTypePtr left_argument_type;
        if (auto name_and_type = getNameAndTypeFromAST(node.arguments->children.at(0), data))
            left_argument_type = name_and_type->type;
        const bool left_argument_is_tuple = isTupleType(left_argument_type) || isTupleFunction(node.arguments->children.at(0));
        const bool use_standard_null_semantics = data.getContext()->getSettingsRef()[Setting::in_null_as_unknown]
            && !inFunctionComparesNulls(node.name);

        if (use_standard_null_semantics && left_argument_is_tuple)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Setting 'in_null_as_unknown' does not support a Tuple left operand in function {}",
                node.name);

        const auto & right_argument = node.arguments->children.at(1);
        bool rewrite_row_wise = false;
        if (!right_argument->as<ASTSubquery>() && !right_argument->as<ASTTableIdentifier>())
        {
            if (hasIdentifiers(right_argument))
            {
                rewrite_row_wise = true;
            }
            else if (right_argument->as<ASTFunction>() && !isLiteralEnumeration(right_argument))
            {
                /// An identifier-free function right-hand side can still be non-constant, e.g. `materialize(1)`,
                /// in which case building a constant `Set` from it would fail. Build it in the actions DAG and
                /// check whether it folded into a constant; rewrite row-wise when it did not. Literal
                /// enumerations are skipped above to keep the constant-`Set` path free of the extra folding.
                visit(right_argument, data);
                const auto * dag_node = data.actions_stack.getLastActionsIndex().tryGetNode(right_argument->getColumnName());
                /// A missing node means the expression could not be computed in `only_consts` mode, i.e. it is not constant.
                rewrite_row_wise = !dag_node || !dag_node->column || !isColumnConst(*dag_node->column);
            }
        }

        if (rewrite_row_wise)
        {
            if (!data.only_consts)
            {
                bool right_argument_is_array = false;
                bool right_argument_tuple_function_is_set = false;
                bool include_right_argument_tuple_value = false;
                DataTypePtr right_argument_type;
                const auto * right_argument_function = right_argument->as<ASTFunction>();
                if (right_argument_function && right_argument_function->name == "tuple")
                {
                    if (!left_argument_is_tuple)
                    {
                        right_argument_tuple_function_is_set = true;
                    }
                    else
                    {
                        visit(right_argument, data);
                        if (auto name_and_type = getNameAndTypeFromAST(right_argument, data))
                            right_argument_type = name_and_type->type;

                        bool rhs_tuple_all_null = !right_argument_function->arguments->children.empty();
                        for (const auto & child : right_argument_function->arguments->children)
                        {
                            if (isTupleFunction(child))
                            {
                                right_argument_tuple_function_is_set = true;
                                rhs_tuple_all_null = false;
                                break;
                            }

                            /// A tuple already in the index is a no-op to visit, so its children may still be unnamed.
                            visit(child, data);

                            auto name_and_type = getNameAndTypeFromAST(child, data);
                            if (name_and_type && isTupleType(name_and_type->type))
                            {
                                right_argument_tuple_function_is_set = true;
                                rhs_tuple_all_null = false;
                                break;
                            }
                            if (!name_and_type || !name_and_type->type->onlyNull())
                                rhs_tuple_all_null = false;
                        }

                        const auto * nullable_left_type = typeid_cast<const DataTypeNullable *>(left_argument_type.get());
                        const auto * nullable_left_tuple_type = nullable_left_type
                            ? typeid_cast<const DataTypeTuple *>(nullable_left_type->getNestedType().get())
                            : nullptr;
                        if (nullable_left_tuple_type && rhs_tuple_all_null)
                        {
                            right_argument_tuple_function_is_set = true;
                            /// An explicit all-`NULL` RHS tuple, such as `(NULL, NULL)`, is read as in the
                            /// constant `Set` path: as top-level `NULL` set elements and, when the key can
                            /// hold it, as the tuple value too (see `nullableTupleKeyCanHoldAllNullTuple`).
                            include_right_argument_tuple_value = nullableTupleKeyCanHoldAllNullTuple(
                                *nullable_left_tuple_type, right_argument_function->arguments->children.size());
                        }
                    }
                }
                else if (right_argument_function && right_argument_function->name == "array")
                {
                    right_argument_is_array = true;
                    visit(right_argument, data);
                    if (auto name_and_type = getNameAndTypeFromAST(right_argument, data))
                        right_argument_type = name_and_type->type;
                }
                else
                {
                    visit(right_argument, data);
                    if (auto name_and_type = getNameAndTypeFromAST(right_argument, data))
                    {
                        right_argument_type = name_and_type->type;
                        right_argument_is_array = typeid_cast<const DataTypeArray *>(name_and_type->type.get()) != nullptr;
                    }
                }

                if (use_standard_null_semantics && right_argument_is_array && left_argument_type && right_argument_type)
                {
                    const auto * left_array_type = typeid_cast<const DataTypeArray *>(removeNullable(left_argument_type).get());
                    const auto * right_array_type = typeid_cast<const DataTypeArray *>(removeNullable(right_argument_type).get());
                    /// Keep a carrier array as an array source so the rewrite below can choose
                    /// between a list of active array values and one scalar array value per row.
                    if (left_array_type && right_array_type
                        && left_array_type->getNumberOfDimensions() == right_array_type->getNumberOfDimensions()
                        && !isDynamic(removeNullable(removeLowCardinality(right_array_type->getNestedType())))
                        && !isVariant(removeNullable(removeLowCardinality(right_array_type->getNestedType())))
                        && !(canContainNull(*right_array_type->getNestedType())
                            && !isArray(removeNullable(right_array_type->getNestedType()))
                            && !isMap(removeNullable(right_array_type->getNestedType()))
                            && !isStringOrFixedString(removeNullable(right_array_type->getNestedType()))
                            && !tryGetLeastSupertype(DataTypes{left_argument_type, right_argument_type})))
                        right_argument_is_array = false;
                }

                ASTPtr replacement;
                const bool right_argument_is_scalar = !right_argument_is_array
                    && !right_argument_tuple_function_is_set && !isTupleType(right_argument_type);
                /// A scalar RHS whose type and the LHS type are numbers without a lossless
                /// supertype (e.g. `Int64` and `Float64`) keeps the direct comparison of
                /// makeScalarNonConstantInReplacement: the comparison functions compare numbers
                /// accurately, while the `has(array(...))` rewrite would need a common type and the
                /// cast-to-LHS-type fallback would truncate the value (`CAST(-0.6 AS Int64)` is
                /// `0`) and break the `Set` contract of the constant path. This mirrors the scalar
                /// fast path of the analyzer.
                const bool number_comparison_without_supertype = right_argument_is_scalar
                    && left_argument_type && right_argument_type
                    && isNumber(removeNullable(removeLowCardinality(left_argument_type)))
                    && isNumber(removeNullable(removeLowCardinality(right_argument_type)))
                    && !tryGetLeastSupertype(DataTypes{left_argument_type, right_argument_type});
                const bool decimal_float_comparison = right_argument_is_scalar
                    && left_argument_type && right_argument_type
                    && ((isDecimal(removeNullable(removeLowCardinality(left_argument_type)))
                            && isFloat(removeNullable(removeLowCardinality(right_argument_type))))
                        || (isFloat(removeNullable(removeLowCardinality(left_argument_type)))
                            && isDecimal(removeNullable(removeLowCardinality(right_argument_type)))));

                if (right_argument_is_scalar && (left_argument_is_tuple || (number_comparison_without_supertype && !decimal_float_comparison)))
                {
                    replacement = makeScalarNonConstantInReplacement(
                        node,
                        isNullableOrLowCardinalityNullable(left_argument_type),
                        use_standard_null_semantics);
                }
                else
                {
                    /// The row-wise rewrite compares the left-hand side against an `array(...)` of the
                    /// set elements, which requires a common supertype of the left-hand side and all
                    /// elements. When no such supertype exists, the analyzer instead casts each element
                    /// to the left-hand side type (a failed `CAST` to a `Nullable` target produces
                    /// `NULL`, mirroring how the constant `Set` path skips unrepresentable elements).
                    /// Mirror that fallback here to keep both analyzers in agreement.
                    DataTypePtr cast_elements_to;
                    DataTypes element_types;
                    bool element_types_known = false;
                    const auto left_bare_type = left_argument_type
                        ? removeNullable(removeLowCardinality(left_argument_type)) : nullptr;
                    const auto * right_array_type = right_argument_type
                        ? typeid_cast<const DataTypeArray *>(right_argument_type.get()) : nullptr;
                    if (!right_argument_is_array && left_argument_type && !left_argument_type->onlyNull())
                    {
                        element_types_known = true;
                        bool rhs_has_null_element = false;

                        if (right_argument_function && right_argument_function->name == "tuple"
                            && right_argument_tuple_function_is_set)
                        {
                            visit(right_argument, data);
                            const auto & actions_index = data.actions_stack.getLastActionsIndex();
                            for (const auto & child : right_argument_function->arguments->children)
                            {
                                /// A literal child of an already-visited identical tuple may not have its
                                /// unique column name assigned, so take its type from the value directly.
                                if (const auto * child_literal = child->as<ASTLiteral>())
                                {
                                    rhs_has_null_element |= child_literal->value.isNull();
                                    element_types.push_back(applyVisitor(FieldToDataType(), child_literal->value));
                                    continue;
                                }
                                const auto * child_node = actions_index.tryGetNode(child->getColumnName());
                                if (!child_node)
                                {
                                    element_types_known = false;
                                    break;
                                }
                                rhs_has_null_element |= isNullableOrLowCardinalityNullable(child_node->result_type);
                                element_types.push_back(child_node->result_type);
                            }
                        }
                        else if (const auto * right_argument_tuple_type = right_argument_type
                                     ? typeid_cast<const DataTypeTuple *>(removeNullable(right_argument_type).get())
                                     : nullptr;
                                 right_argument_tuple_type && !left_argument_is_tuple)
                        {
                            for (const auto & element_type : right_argument_tuple_type->getElements())
                            {
                                rhs_has_null_element |= isNullableOrLowCardinalityNullable(element_type);
                                element_types.push_back(element_type);
                            }
                        }
                        else if (right_argument_type)
                        {
                            rhs_has_null_element = isNullableOrLowCardinalityNullable(right_argument_type);
                            element_types.push_back(right_argument_type);
                        }
                        else
                        {
                            element_types_known = false;
                        }

                        if (element_types_known && !element_types.empty())
                        {
                            DataTypes supertype_candidates;
                            supertype_candidates.reserve(element_types.size() + 1);
                            supertype_candidates.push_back(left_argument_type);
                            supertype_candidates.insert(supertype_candidates.end(), element_types.begin(), element_types.end());
                            if (!tryGetLeastSupertype(supertype_candidates))
                            {
                                cast_elements_to = left_argument_type;
                                /// The `Nullable` target is used when the right-hand side can contain `NULL`
                                /// values or when `NULL` values must not match - a property of the resolved
                                /// function (`nullIn` compares `NULL`s, `in` does not), not of the
                                /// `transform_null_in` setting, which only renames `in` to `nullIn` before
                                /// this rewrite.
                                if ((rhs_has_null_element || !inFunctionComparesNulls(node.name))
                                    && !isTupleType(cast_elements_to))
                                    cast_elements_to = makeNullableOrLowCardinalityNullableSafe(cast_elements_to);
                            }
                        }
                    }

                    const bool left_is_temporal = left_argument_type
                        && isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(
                            removeNullable(removeLowCardinality(left_argument_type)));
                    auto is_supported_scalar_source = [](const DataTypePtr & type)
                    {
                        const auto bare_type = removeNullable(removeLowCardinality(type));
                        return type->onlyNull() || isNumber(bare_type) || isBool(bare_type)
                            || isStringOrFixedString(bare_type) || isEnum(bare_type)
                            || isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(bare_type)
                            || isUUID(bare_type) || isIPv4(bare_type) || isIPv6(bare_type)
                            || isDynamic(bare_type) || isVariant(bare_type);
                    };
                    const bool compare_numeric_sources = use_standard_null_semantics
                        && left_argument_type
                        && (isNumber(removeNullable(removeLowCardinality(left_argument_type)))
                            || isBool(removeNullable(removeLowCardinality(left_argument_type)))
                            || isStringOrFixedString(removeNullable(removeLowCardinality(left_argument_type)))
                            || isEnum(removeNullable(removeLowCardinality(left_argument_type)))
                            || isUUID(removeNullable(removeLowCardinality(left_argument_type)))
                            || isIPv4(removeNullable(removeLowCardinality(left_argument_type)))
                            || isIPv6(removeNullable(removeLowCardinality(left_argument_type)))
                            || left_is_temporal)
                        && element_types_known
                        && !element_types.empty()
                        && std::all_of(element_types.begin(), element_types.end(), is_supported_scalar_source);
                    const bool compare_numeric_array_sources = use_standard_null_semantics && right_argument_is_array
                        && left_bare_type && (isNumber(left_bare_type) || isBool(left_bare_type)
                            || isStringOrFixedString(left_bare_type) || isEnum(left_bare_type) || isUUID(left_bare_type)
                            || isIPv4(left_bare_type) || isIPv6(left_bare_type) || left_is_temporal) && right_array_type
                        && is_supported_scalar_source(right_array_type->getNestedType());
                    auto needs_complex_candidate_rewrite = [](const DataTypePtr & type)
                    {
                        const auto bare_type = removeNullable(removeLowCardinality(type));
                        return isStringOrFixedString(bare_type)
                            || (canContainNull(*type) && !isArray(bare_type) && !isMap(bare_type));
                    };
                    const bool left_is_complex = left_bare_type && (isArray(left_bare_type) || isMap(left_bare_type));
                    if (use_standard_null_semantics && left_is_complex
                        && ((right_argument_type && hasNestedCalendarDateInComparison(left_argument_type, right_argument_type))
                            || (right_array_type && hasNestedCalendarDateInComparison(left_argument_type, right_array_type->getNestedType()))
                            || (element_types_known && std::any_of(element_types.begin(), element_types.end(), [&](const auto & type)
                                { return hasNestedCalendarDateInComparison(left_argument_type, type); }))))
                        throw Exception(
                            ErrorCodes::NOT_IMPLEMENTED,
                            "Setting 'in_null_as_unknown' does not yet support nested calendar comparison for {}",
                            left_argument_type->getName());
                    const bool compare_complex_sources = use_standard_null_semantics && left_is_complex
                        && element_types_known && !element_types.empty()
                        && std::any_of(element_types.begin(), element_types.end(), [&](const auto & type)
                        {
                            return needs_complex_candidate_rewrite(type)
                                || needsExactCompoundNumericInComparison(left_argument_type, type)
                                || hasCompoundCarrierForIn(left_argument_type, type)
                                || hasCompoundStringConversionLeaf(left_argument_type, type)
                                || (removeNullable(removeLowCardinality(left_argument_type))->equals(
                                        *removeNullable(removeLowCardinality(type)))
                                    && hasCompoundFloatLeaf(left_argument_type));
                        });
                    const bool compare_complex_array_sources = use_standard_null_semantics && right_argument_is_array && left_is_complex
                        && right_array_type
                        && (needs_complex_candidate_rewrite(right_array_type->getNestedType())
                            || needsExactCompoundNumericInComparison(left_argument_type, right_array_type->getNestedType())
                            || hasCompoundCarrierForIn(left_argument_type, right_array_type->getNestedType())
                            || hasCompoundStringConversionLeaf(left_argument_type, right_array_type->getNestedType())
                            || (removeNullable(removeLowCardinality(left_argument_type))->equals(
                                    *removeNullable(removeLowCardinality(right_array_type->getNestedType())))
                                && hasCompoundFloatLeaf(left_argument_type)));
                    const bool choose_carrier_array_shape = use_standard_null_semantics && right_argument_is_array && left_is_complex
                        && isArray(left_bare_type) && right_array_type
                        && typeid_cast<const DataTypeArray *>(left_bare_type.get())->getNumberOfDimensions()
                            == right_array_type->getNumberOfDimensions()
                        && (isDynamic(removeNullable(removeLowCardinality(right_array_type->getNestedType())))
                            || isVariant(removeNullable(removeLowCardinality(right_array_type->getNestedType()))));
                    if (choose_carrier_array_shape)
                    {
                        const auto carrier_type = removeNullable(removeLowCardinality(right_array_type->getNestedType()));
                        const String candidate_name = "__in_carrier_shape_candidate";
                        auto active_type = makeASTFunction(
                            isDynamic(carrier_type) ? "dynamicType" : "variantType",
                            make_intrusive<ASTIdentifier>(candidate_name));
                        auto is_array_type = makeASTFunction(
                            "startsWith", makeASTFunction("toString", std::move(active_type)),
                            make_intrusive<ASTLiteral>(String{"Array("}));
                        auto is_list = makeASTFunction(
                            "arrayExists", makeASTLambda({candidate_name}, std::move(is_array_type)),
                            node.arguments->children.at(1)->clone());
                        auto list_result = makeArrayCandidateInReplacement(
                            node, left_argument_type, right_array_type->getNestedType(), true);
                        ASTPtr single_result = makeASTFunction(
                            "__arrayValueEqualsForIn", node.arguments->children.at(0)->clone(), node.arguments->children.at(1)->clone());
                        if (isNegativeInFunctionName(node.name))
                            single_result = makeASTFunction("not", std::move(single_result));
                        replacement = makeASTFunction(
                            "if", std::move(is_list), std::move(list_result),
                            makeASTFunction("toNullable", std::move(single_result)));
                    }
                    else if (compare_numeric_array_sources)
                        replacement = makeArrayCandidateInReplacement(
                            node, left_argument_type, right_array_type->getNestedType(), false);
                    else if (compare_complex_array_sources)
                        replacement = makeArrayCandidateInReplacement(
                            node, left_argument_type, right_array_type->getNestedType(), true);
                    else if (compare_numeric_sources)
                        replacement = makeNumericNonConstantInReplacement(
                            node, left_argument_type, right_argument_type, element_types, right_argument_tuple_function_is_set);
                    else if (compare_complex_sources)
                        replacement = makeComplexNonConstantInReplacement(
                            node, left_argument_type, right_argument_type, element_types, right_argument_tuple_function_is_set);
                    else
                        replacement = makeNonConstantInReplacement(
                            node,
                            right_argument_is_array,
                            right_argument_tuple_function_is_set,
                            include_right_argument_tuple_value,
                            right_argument_type,
                            left_argument_is_tuple,
                            getInKeyColumnCount(left_argument_type, node.arguments->children.at(0)),
                            left_argument_type && left_argument_type->onlyNull(),
                            cast_elements_to,
                            use_standard_null_semantics);
                }

                visit(replacement, data);

                auto replacement_name = replacement->getColumnName();
                if (replacement_name != column_name)
                    data.addAlias(replacement_name, column_name);
                return;
            }
            else
            {
                return;
            }
        }

        if (!data.no_makeset && !(data.is_create_parameterized_view && !analyzeReceiveQueryParams(ast).empty()))
            prepared_set = makeSet(node, data, data.no_subqueries);

        if (prepared_set)
        {
            /// Transform tuple or subquery into a set.
        }
        else
        {
            if (!data.only_consts)
            {
                /// We are in the part of the tree that we are not going to compute. You just need to define types.
                /// Do not evaluate subquery and create sets. We replace "in*" function to "in*IgnoreSet".

                /// Pass the left operand alone: the `IgnoreSet` variants never read the set, and the
                /// real `in` always gets its set as a constant column, so a constant is what the
                /// `LowCardinality` bookkeeping in `IFunctionOverloadResolver::getReturnType` expects
                /// to see there. Passing the left operand twice instead would count two full
                /// `LowCardinality` columns and type the expression as plain `UInt8` while execution
                /// yields `LowCardinality(UInt8)`, so a query reading such a column across a subquery
                /// boundary would fail the type check in `ActionsDAG::updateHeader`. A stand-in
                /// constant column is not an option either: it would become part of the captured
                /// arguments of an enclosing lambda and be looked up in later analysis passes that
                /// never created it.
                auto argument_name = node.arguments->children.at(0)->getColumnName();
                data.addFunction(
                    FunctionFactory::instance().get(node.name + "IgnoreSet", data.getContext()),
                    {argument_name},
                    column_name);
            }
            return;
        }
    }

    /// A special function `indexHint`. Everything that is inside it is not calculated
    if (node.name == "indexHint")
    {
        checkFunctionHasEmptyNullsAction(node);
        if (data.only_consts)
        {
            /// We need to collect constants inside `indexHint` for index analysis.
            if (node.arguments)
            {
                for (const auto & arg : node.arguments->children)
                    visit(arg, data);
            }
            return;
        }

        /// Here we create a separate DAG for indexHint condition.
        /// It will be used only for index analysis.
        Data index_hint_data(
            data.getContext(),
            data.set_size_limit,
            data.subquery_depth,
            data.source_columns,
            ActionsDAG(data.source_columns),
            data.prepared_sets,
            data.no_subqueries,
            data.no_makeset,
            data.only_consts,
            data.aggregation_keys_info);

        NamesWithAliases args;

        if (node.arguments)
        {
            for (const auto & arg : node.arguments->children)
            {
                visit(arg, index_hint_data);

                if (auto name_type = getNameAndTypeFromAST(arg, index_hint_data))
                    args.push_back({name_type->name, {}});
                else
                    throw Exception(ErrorCodes::UNEXPECTED_EXPRESSION, "Unexpected element in AST inside the indexHint function: {}", arg->getID());
            }
        }

        auto dag = index_hint_data.getActions();
        dag.project(args);

        auto index_hint = std::make_shared<FunctionIndexHint>();
        index_hint->setActions(std::move(dag));

        // Arguments are removed. We add function instead of constant column to avoid constant folding.
        data.addFunction(std::make_unique<FunctionToOverloadResolverAdaptor>(index_hint), {}, column_name);
        return;
    }

    // Now we need to correctly process window functions and any expression which depend on them.
    if (node.isWindowFunction())
    {
        // Also add columns from PARTITION BY and ORDER BY of window functions.
        if (node.window_definition)
        {
            visit(node.window_definition, data);
        }
        // Also manually add columns for arguments of the window function itself.
        // ActionVisitor is written in such a way that this method must itself
        // descend into all needed function children. Window functions can't have
        // any special functions as argument, so the code below that handles
        // special arguments is not needed. This is analogous to the
        // appendWindowFunctionsArguments() in SelectQueryExpressionAnalyzer and
        // partially duplicates its code. Probably we can remove most of the
        // logic from that function, but I don't yet have it all figured out...
        for (const auto & arg : node.arguments->children)
        {
            visit(arg, data);
        }

        // Don't need to do anything more for window functions here -- the
        // resulting column is added in ExpressionAnalyzer, similar to the
        // aggregate functions.
        return;
    }
    if (node.computeAfterWindowFunctions())
    {
        if (!data.build_expression_with_window_functions)
        {
            for (const auto & arg : node.arguments->children)
            {
                if (auto const * function = arg->as<ASTFunction>(); function && function->name == "lambda")
                {
                    // Lambda function is a special case. It shouldn't be visited here.
                    continue;
                }
                visit(arg, data);
            }
            return;
        }
    }

    // An aggregate function can also be calculated as a window function, but we
    // checked for it above, so no need to do anything more.
    if (AggregateUtils::isAggregateFunction(node))
        return;

    if (WindowFunctionFactory::instance().isWindowFunctionName(node.name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} is a window function and requires an OVER clause", node.name);

    FunctionOverloadResolverPtr function_builder;

    auto current_context = data.getContext();

    if (UserDefinedExecutableFunctionFactory::instance().has(node.name, current_context)) /// NOLINT(readability-static-accessed-through-instance)
    {
        Array parameters;
        if (node.parameters)
        {
            auto & node_parameters = node.parameters->children;
            size_t parameters_size = node_parameters.size();
            parameters.resize(parameters_size);

            for (size_t i = 0; i < parameters_size; ++i)
            {
                ASTPtr literal = evaluateConstantExpressionAsLiteral(node_parameters[i], current_context);
                parameters[i] = literal->as<ASTLiteral>()->value;
            }
        }

        function_builder = UserDefinedExecutableFunctionFactory::instance().tryGet(node.name, current_context, parameters); /// NOLINT(readability-static-accessed-through-instance)
    }

    bool is_user_defined_wasm_function = false;
    if (!function_builder)
    {
        auto user_defined_function = UserDefinedSQLFunctionFactory::instance().tryGet(node.name);
        if (user_defined_function && user_defined_function->as<ASTCreateWasmFunctionQuery>())
        {
            UserDefinedWebAssemblyFunctionFactory::checkWebAssemblyIsAvailable(current_context);
            function_builder = UserDefinedWebAssemblyFunctionFactory::instance().tryGet(node.name, current_context);
            is_user_defined_wasm_function = function_builder != nullptr;
        }
    }

    if (!function_builder)
    {
        try
        {
            function_builder = FunctionFactory::instance().get(node.name, current_context);
        }
        catch (Exception & e)
        {
            auto hints = AggregateFunctionFactory::instance().getHints(node.name);
            if (!hints.empty())
                e.addMessage("Or unknown aggregate function " + node.name + ". Maybe you meant: " + toString(hints));
            throw;
        }

        /// Normal functions are not parametric for now.
        if (node.parameters)
            throw Exception(ErrorCodes::FUNCTION_CANNOT_HAVE_PARAMETERS, "Function {} is not parametric", node.name);
    }
    else if (is_user_defined_wasm_function && node.parameters)
        throw Exception(ErrorCodes::FUNCTION_CANNOT_HAVE_PARAMETERS, "Function {} is not parametric", node.name);

    checkFunctionHasEmptyNullsAction(node);

    Names argument_names;
    DataTypes argument_types;
    bool arguments_present = true;

    /// If the function has an argument-lambda expression, you need to determine its type before the recursive call.
    bool has_lambda_arguments = false;

    if (node.arguments)
    {
        size_t num_arguments = node.arguments->children.size();
        for (size_t arg = 0; arg < num_arguments; ++arg)
        {
            auto & child = node.arguments->children[arg];

            const auto * function = child->as<ASTFunction>();
            const auto * identifier = child->as<ASTTableIdentifier>();
            const auto * query_parameter = child->as<ASTQueryParameter>();
            if (function && function->name == "lambda")
            {
                if (!isASTLambdaFunction(*function))
                    throw Exception(ErrorCodes::SYNTAX_ERROR, "Lambda function definition expects two arguments, first argument must be a tuple of arguments");

                /// If the argument is a lambda expression, just remember its approximate type.
                const auto * lambda_args_tuple = function->arguments->children.at(0)->as<ASTFunction>();
                if (!lambda_args_tuple || lambda_args_tuple->name != "tuple")
                    throw Exception(ErrorCodes::TYPE_MISMATCH, "First argument of lambda must be a tuple");

                has_lambda_arguments = true;
                argument_types.emplace_back(std::make_shared<DataTypeFunction>(DataTypes(lambda_args_tuple->arguments->children.size())));
                /// Select the name in the next cycle.
                argument_names.emplace_back();
            }
            else if (function && function->name == "untuple")
            {
                auto columns = doUntuple(function, data);

                if (columns.empty())
                    continue;

                for (const auto & column : columns)
                {
                    if (auto name_type = getNameAndTypeFromAST(column, data))
                    {
                        argument_types.push_back(name_type->type);
                        argument_names.push_back(name_type->name);
                    }
                    else
                        arguments_present = false;
                }

                node.arguments->children.erase(node.arguments->children.begin() + arg);
                node.arguments->children.insert(node.arguments->children.begin() + arg, columns.begin(), columns.end());
                num_arguments += columns.size() - 1;
                arg += columns.size() - 1;
            }
            else if (checkFunctionIsInOrGlobalInOperator(node) && arg == 1 && prepared_set)
            {
                auto type = std::make_shared<DataTypeSet>();
                std::string name;

                /// If the argument is a set given by an enumeration of values (so, the set was already built), give it a unique name,
                ///  so that sets with the same literal representation do not fuse together (they can have different types).
                const bool is_constant_set = typeid_cast<const FutureSetFromSubquery *>(prepared_set.get()) == nullptr;
                if (is_constant_set)
                    name = data.getUniqueName("__set");
                else
                    name = child->getColumnName();

                if (!data.hasColumn(name))
                {
                    ColumnConstPtr column = ColumnConst::create(ColumnSet::create(1, prepared_set), 0);
                    data.addColumn(std::move(column), type, name);
                }

                argument_types.push_back(std::move(type));
                argument_names.push_back(std::move(name));
            }
            else if (identifier && (functionIsJoinGet(node.name) || functionIsDictGet(node.name)) && arg == 0)
            {
                auto table_id = identifier->getTableId();
                table_id = data.getContext()->resolveStorageID(table_id, Context::ResolveOrdinary);
                auto column_string = ColumnString::create();
                column_string->insert(table_id.getDatabaseName() + "." + table_id.getTableName());
                ColumnConstPtr column = ColumnConst::create(std::move(column_string), 1);
                auto type = std::make_shared<DataTypeString>();
                auto name = data.getUniqueName("__" + node.name);
                data.addColumn(std::move(column), type, name);
                argument_types.push_back(std::move(type));
                argument_names.push_back(std::move(name));
            }
            else if (data.is_create_parameterized_view && query_parameter)
            {
                const auto data_type = DataTypeFactory::instance().get(query_parameter->type);
                /// During analysis for CREATE VIEW of a parameterized view, if parameter is
                /// used multiple times, column is only added once.
                /// The placeholder column carries no runtime value: parameter substitution
                /// happens later, before the view is actually executed.
                if (!data.hasColumn(query_parameter->name))
                {
                    ColumnConstPtr column = data_type->createColumnConstWithDefaultValue(0);
                    data.addColumn(std::move(column), data_type, query_parameter->name);
                }

                argument_types.push_back(data_type);
                argument_names.push_back(query_parameter->name);
            }
            else
            {
                /// If the argument is not a lambda expression, call it recursively and find out its type.
                visit(child, data);

                if (auto name_type = getNameAndTypeFromAST(child, data))
                {
                    argument_types.push_back(name_type->type);
                    argument_names.push_back(name_type->name);
                }
                else
                    arguments_present = false;
            }
        }

        if (data.only_consts && !arguments_present)
            return;

        if (has_lambda_arguments && !data.only_consts)
        {
            function_builder->getLambdaArgumentTypes(argument_types);

            /// Validate every lambda argument BEFORE visiting any lambda body. getLambdaArgumentTypes
            /// only fills in the placeholder argument types for positions that actually expect a lambda;
            /// where it does not (e.g. arrayFold's accumulator: arrayFold(lambda, arr, another_lambda)),
            /// the placeholder DataTypeFunction keeps null argument/return types. Those nulls must be
            /// rejected up front: a later lambda that stays unresolved can be copied into an earlier
            /// lambda's argument type, so visiting the earlier lambda's body first would take the
            /// non-lambda path and dereference the null return type (FunctionArrayMapped::getReturnTypeImpl).
            for (size_t i = 0; i < node.arguments->children.size(); ++i)
            {
                const auto * lambda = node.arguments->children[i]->as<ASTFunction>();
                if (!lambda || lambda->name != "lambda")
                    continue;

                const auto * lambda_type = typeid_cast<const DataTypeFunction *>(argument_types[i].get());
                bool lambda_types_resolved = lambda_type != nullptr;
                if (lambda_type)
                    for (const auto & arg_type : lambda_type->getArgumentTypes())
                        if (!arg_type)
                        {
                            lambda_types_resolved = false;
                            break;
                        }
                if (!lambda_types_resolved)
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Function '{}' does not expect a lambda expression as argument {}", node.name, i + 1);
            }

            /// Call recursively for lambda expressions.
            for (size_t i = 0; i < node.arguments->children.size(); ++i)
            {
                ASTPtr child = node.arguments->children[i];

                const auto * lambda = child->as<ASTFunction>();
                if (lambda && lambda->name == "lambda")
                {
                    const DataTypeFunction * lambda_type = typeid_cast<const DataTypeFunction *>(argument_types[i].get());
                    const auto * lambda_args_tuple = lambda->arguments->children.at(0)->as<ASTFunction>();
                    const ASTs & lambda_arg_asts = lambda_args_tuple->arguments->children;
                    NamesAndTypesList lambda_arguments;

                    for (size_t j = 0; j < lambda_arg_asts.size(); ++j)
                    {
                        auto opt_arg_name = tryGetIdentifierName(lambda_arg_asts[j]);
                        if (!opt_arg_name)
                            throw Exception(ErrorCodes::TYPE_MISMATCH, "lambda argument declarations must be identifiers");

                        lambda_arguments.emplace_back(*opt_arg_name, lambda_type->getArgumentTypes()[j]);
                    }

                    data.actions_stack.pushLevel(lambda_arguments);
                    visit(lambda->arguments->children.at(1), data);
                    auto lambda_dag = data.actions_stack.popLevel();

                    String result_name = lambda->arguments->children.at(1)->getColumnName();
                    lambda_dag.removeUnusedActions(Names(1, result_name));

                    DataTypePtr result_type = lambda_dag.findInOutputs(result_name).result_type;

                    Names captured;
                    Names required = lambda_dag.getRequiredColumnsNames();
                    for (const auto & required_arg : required)
                        if (findColumn(required_arg, lambda_arguments) == lambda_arguments.end())
                            captured.push_back(required_arg);

                    /// We can not name `getColumnName()`,
                    ///  because it does not uniquely define the expression (the types of arguments can be different).
                    String lambda_name = data.getUniqueName("__lambda");

                    auto actions_settings = ExpressionActionsSettings(data.getContext(), CompileExpressions::yes);
                    auto function_capture = std::make_shared<FunctionCaptureOverloadResolver>(
                            std::move(lambda_dag), actions_settings, captured, lambda_arguments, result_type, result_name, false);
                    data.addFunction(function_capture, captured, lambda_name);

                    argument_types[i] = std::make_shared<DataTypeFunction>(lambda_type->getArgumentTypes(), result_type);
                    argument_names[i] = lambda_name;
                }
            }
        }
    }

    if (data.only_consts)
    {
        for (const auto & argument_name : argument_names)
        {
            if (!data.hasColumn(argument_name))
            {
                arguments_present = false;
                break;
            }
        }
    }

    if (arguments_present)
    {
        /// Calculate column name here again, because AST may be changed here (in case of untuple).
        data.addFunction(function_builder, argument_names, ast->getColumnName());
    }
}

void ActionsMatcher::visit(const ASTLiteral & literal, const ASTPtr & /* ast */,
    Data & data)
{
    DataTypePtr type;
    if (data.getContext()->getSettingsRef()[Setting::use_variant_as_common_type])
        type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Variant>(), literal.value);
    else
        type = applyVisitor(FieldToDataType(), literal.value);

    const auto value = convertFieldToType(literal.value, *type);

    // FIXME why do we have a second pass with a clean sample block over the same
    // AST here? Anyway, do not modify the column name if it is set already.
    if (literal.unique_column_name.empty())
    {
        const auto default_name = literal.getColumnName();
        const auto & index = data.actions_stack.getLastActionsIndex();
        const auto * existing_column = index.tryGetNode(default_name);

        /*
         * To approximate CSE, bind all identical literals to a single temporary
         * columns. We try to find the column by its default name, but after that
         * we have to check that it contains the correct data. This might not be
         * the case if it is a user-supplied column, or it is from under a join,
         * etc.
         * Overall, this is a hack around a generally poor name-based notion of
         * column identity we currently use.
         */
        if (existing_column
            && existing_column->column
            && existing_column->column->getField() == value)
        {
            const_cast<ASTLiteral &>(literal).unique_column_name = default_name;
        }
        else
        {
            const_cast<ASTLiteral &>(literal).unique_column_name
                = data.getUniqueName(default_name);
        }
    }

    if (data.hasColumn(literal.unique_column_name))
    {
        return;
    }

    ColumnConstPtr column = type->createColumnConst(1, value);
    data.addColumn(std::move(column), type, literal.unique_column_name);
}

FutureSetPtr ActionsMatcher::makeSet(const ASTFunction & node, Data & data, bool no_subqueries)
{
    if (!data.prepared_sets)
        return {};

    /** You need to convert the right argument to a set.
      * This can be a table name, a value, a value enumeration, or a subquery.
      * The enumeration of values is parsed as a function `tuple`.
      */
    const IAST & args = *node.arguments;
    const ASTPtr & left_in_operand = args.children.at(0);
    const ASTPtr & right_in_operand = args.children.at(1);

    /// If the subquery or table name for SELECT.
    const auto * identifier = right_in_operand->as<ASTTableIdentifier>();
    if (right_in_operand->as<ASTSubquery>() || identifier)
    {
        if (no_subqueries)
            return {};

        PreparedSets::Hash set_key;
        if (!identifier)
        {
            /// Here we can be only from mutation interpreter. Normal selects with analyzed use other interpreter.
            /// This is a hacky way to allow reusing cache for prepared sets.
            ///
            /// Mutation is executed in two stages:
            /// * first, query 'SELECT count() FROM table WHERE ...' is executed to get the set of affected parts (using analyzer)
            /// * second, every part is mutated separately, where plan is build "manually", using this code as well
            /// To share the Set in between first and second stage, we should use the same hash.
            /// The analyzer uses a hash from query tree, so here we also build a query tree.
            ///
            /// Note : this code can be safely removed, but the test 02581_share_big_sets will be too slow (and fail by timeout).
            /// Note : we should use the analyzer for mutations and remove this hack.
            InterpreterSelectQueryAnalyzer interpreter(right_in_operand, data.getContext(), SelectQueryOptions().analyze(true).subquery());
            const auto & query_tree = interpreter.getQueryTree();
            if (auto * query_node = query_tree->as<QueryNode>())
                query_node->setIsSubquery(true);
            set_key = query_tree->getTreeHash({.ignore_cte = true});
        }
        else
            set_key = right_in_operand->getTreeHash(/*ignore_aliases=*/ true);

        if (auto set = data.prepared_sets->findSubquery(set_key))
            return set;

        FutureSetFromSubqueryPtr external_table_set;

        /// A special case is if the name of the table is specified on the right side of the IN statement,
        ///  and the table has the type Set (a previously prepared set).
        if (identifier)
        {
            auto table_id = data.getContext()->resolveStorageID(right_in_operand);
            StoragePtr table = DatabaseCatalog::instance().tryGetTable(table_id, data.getContext());

            if (table)
            {
                if (auto set = data.prepared_sets->findStorage(set_key))
                    return set;

                if (auto * storage_set = castStorage<StorageSet>(table, DeferredTable::Load).get())
                {
                    storage_set->checkNoRowPolicy(data.getContext());
#if CLICKHOUSE_CLOUD
                    /// NOLINT(storage-cast): `storage_set` is resolved above.
                    if (auto * storage_shared_set = dynamic_cast<StorageSharedSet *>(storage_set))
                        return data.prepared_sets->addFromStorage(
                            set_key, right_in_operand, storage_shared_set->getSet(data.getContext()), table_id);
#endif
                    return data.prepared_sets->addFromStorage(set_key, right_in_operand, storage_set->getSet(), table_id);
                }
            }

            if (!data.getContext()->isGlobalContext())
            {
                /// If we are reading from storage, it can be an external table which is used for GLOBAL IN.
                /// Here, we take FutureSet which is used to build external table.
                /// It will be used if set is useful for primary key. During PK analysis
                /// temporary table is not filled yet, so we need to fill it first.
                if (auto tmp_table = data.getContext()->findExternalTable(identifier->getColumnName()))
                    external_table_set = tmp_table->future_set;
            }
        }

        std::unique_ptr<QueryPlan> source = std::make_unique<QueryPlan>();

        /** The following happens for GLOBAL INs or INs:
          * - in the addExternalStorage function, the IN (SELECT ...) subquery is replaced with IN _data1,
          *   in the subquery_for_set object, this subquery is set as source and the temporary table _data1 as the table.
          * - this function shows the expression IN_data1.
          *
          * In case that we have HAVING with IN subquery, we have to force creating set for it.
          * Also it doesn't make sense if it is GLOBAL IN or ordinary IN.
          */
        {
            /// The analyzer, not the interpreter that preceded it: the subquery reads real tables, and a
            /// storage that resolves its read through a query tree - `Distributed` and `Merge` - has no
            /// other way to be read.
            auto interpreter = interpretSubqueryWithAnalyzer(right_in_operand, data.getContext(), data.subquery_depth, {});
            *source = std::move(*interpreter).extractQueryPlan();
        }

        return data.prepared_sets->addFromSubquery(
            set_key, right_in_operand, std::move(source), nullptr, std::move(external_table_set), data.getContext()->getSettingsRef());
    }

    const auto & last_actions = data.actions_stack.getLastActions();
    const auto & index = data.actions_stack.getLastActionsIndex();
    if (data.prepared_sets && index.contains(left_in_operand->getColumnName()))
        /// An explicit enumeration of values in parentheses.
        return makeExplicitSet(&node, last_actions, data.getContext(), *data.prepared_sets);
    return {};
}

}
