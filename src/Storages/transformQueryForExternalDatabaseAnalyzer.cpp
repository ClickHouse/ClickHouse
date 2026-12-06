#include <Formats/FormatSettings.h>
#include <memory>
#include <unordered_set>
#include <Analyzer/IQueryTreeNode.h>
#include <Parsers/ASTSubquery.h>
#include <Storages/transformQueryForExternalDatabaseAnalyzer.h>

#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>

#include <Common/checkStackSize.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TypeTree.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/convertColumnToType.h>

#include <Analyzer/Utils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/SetUtils.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool external_storage_push_down_limit;
    extern const SettingsBool external_table_strict_query;
    extern const SettingsBool transform_null_in;
    extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
    extern const int INCORRECT_QUERY;
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The value of the size-1 `column` seen through `Nullable` and the active alternative of a `Variant` or `Dynamic`.
/// Empty for NULL.
std::optional<ColumnWithTypeAndName> unwrapCarrier(const ColumnPtr & column, const DataTypePtr & type)
{
    if (column->isNullAt(0))
        return std::nullopt;

    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
        return unwrapCarrier(assert_cast<const ColumnNullable &>(*column).getNestedColumnPtr(), nullable_type->getNestedType());

    DataTypePtr active_type;
    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(type.get()))
        active_type = variant_type->getVariant(assert_cast<const ColumnVariant &>(*column).globalDiscriminatorAt(0));
    else if (const auto * dynamic_column = typeid_cast<const ColumnDynamic *>(column.get()))
        active_type = dynamic_column->getTypeAt(0);
    else
        return ColumnWithTypeAndName{column, type, ""};

    auto value = convertColumnToTypeOrNull(*column, type, active_type);
    if (!value)
        return std::nullopt;
    return unwrapCarrier(value, active_type);
}

template <typename IsLeaf>
bool holdsValueOf(const ColumnPtr & column, const DataTypePtr & type, IsLeaf is_leaf)
{
    auto value = unwrapCarrier(column, type);
    if (!value)
        return false;

    if (is_leaf(value->type))
        return true;

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(value->type.get()))
    {
        const auto & tuple_column = assert_cast<const ColumnTuple &>(*value->column);
        for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
            if (holdsValueOf(tuple_column.getColumnPtr(i), tuple_type->getElement(i), is_leaf))
                return true;
    }
    return false;
}

}

bool holdsEnumValue(const ColumnPtr & column, const DataTypePtr & type)
{
    return holdsValueOf(column, type, [](const DataTypePtr & leaf_type) { return isEnum(leaf_type); });
}

namespace
{

bool holdsDateTimeValue(const ColumnPtr & column, const DataTypePtr & type)
{
    return holdsValueOf(column, type, [](const DataTypePtr & leaf_type) { return isDateTimeOrDateTime64(leaf_type); });
}

bool isStringOrNumber(const DataTypePtr & type)
{
    auto value_type = removeLowCardinalityAndNullable(type);
    return isStringOrFixedString(value_type) || isNumber(value_type);
}

/// The zone the external database's rows of the date-time `type` are read in. Empty where the readers disagree: `MySQLSource`
/// reads a `DateTime64` without an explicit zone in the session zone, the other readers in the zone the type holds.
std::optional<std::string> rowsTimeZone(const DataTypePtr & type)
{
    const auto & mixin = dynamic_cast<const TimezoneMixin &>(*type);
    const auto & zone = mixin.getTimeZone().getTimeZone();
    if (!mixin.hasExplicitTimeZone() && isDateTime64(type) && DateLUT::instance().getTimeZone() != zone)
        return {};
    return zone;
}

/// `type`, a date-time, with the zone `zone` named explicitly: a type without an explicit zone is written in the session zone.
DataTypePtr withTimeZone(const DataTypePtr & type, const std::string & zone)
{
    const auto & own = dynamic_cast<const TimezoneMixin &>(*type);
    if (own.hasExplicitTimeZone() && own.getTimeZone().getTimeZone() == zone)
        return type;
    if (const auto * date_time64_type = typeid_cast<const DataTypeDateTime64 *>(type.get()))
        return std::make_shared<DataTypeDateTime64>(date_time64_type->getScale(), zone);
    return std::make_shared<DataTypeDateTime>(zone);
}

/// The type of an `IN` member for the key `type`, each date-time in the zone its rows are read in; nullptr if that zone is unknown.
DataTypePtr memberTypeOf(const DataTypePtr & type, bool & has_date_time)
{
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return memberTypeOf(low_cardinality_type->getDictionaryType(), has_date_time);
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
    {
        auto nested = memberTypeOf(nullable_type->getNestedType(), has_date_time);
        return nested ? makeNullable(nested) : nullptr;
    }
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        DataTypes elements;
        for (const auto & element : tuple_type->getElements())
        {
            auto element_type = memberTypeOf(element, has_date_time);
            if (!element_type)
                return nullptr;
            elements.push_back(std::move(element_type));
        }
        return tuple_type->hasExplicitNames() ? std::make_shared<DataTypeTuple>(elements, tuple_type->getElementNames())
                                              : std::make_shared<DataTypeTuple>(elements);
    }
    if (!isDateTimeOrDateTime64(type))
        return type;
    has_date_time = true;
    auto zone = rowsTimeZone(type);
    return zone ? withTimeZone(type, *zone) : nullptr;
}

/// Table function arguments may hold identifiers and unresolved functions, which have no type.
bool hasResultType(const QueryTreeNodePtr & node)
{
    if (const auto * function_node = node->as<FunctionNode>())
        return function_node->isResolved();
    return node->as<ColumnNode>() || node->as<ConstantNode>();
}

/// Rewrites each `Enum` leaf of the size-1 constant `column` as a comparison with `operand_type` reads it: the name
/// against a string, the value against a number. Gives each date-time leaf facing a date-time the zone the rows of the
/// operand are read in (`rowsTimeZone`). Empty if an `Enum` leaf faces another type.
std::optional<ColumnWithTypeAndName> renderLeaves(const ColumnPtr & column, const DataTypePtr & type, const DataTypePtr & operand_type)
{
    if (!holdsEnumValue(column, type) && !holdsDateTimeValue(column, type))
        return ColumnWithTypeAndName{column, type, ""};

    auto value = unwrapCarrier(column, type);
    auto operand_value_type = removeLowCardinalityAndNullable(operand_type);
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(value->type.get());
    const auto * operand_tuple_type = typeid_cast<const DataTypeTuple *>(operand_value_type.get());
    if (tuple_type && operand_tuple_type && tuple_type->getElements().size() == operand_tuple_type->getElements().size())
    {
        const auto & tuple_column = assert_cast<const ColumnTuple &>(*value->column);
        Columns columns;
        DataTypes types;
        for (size_t i = 0; i < tuple_type->getElements().size(); ++i)
        {
            auto element = renderLeaves(tuple_column.getColumnPtr(i), tuple_type->getElement(i), operand_tuple_type->getElement(i));
            if (!element)
                return {};
            columns.push_back(element->column);
            types.push_back(element->type);
        }
        DataTypePtr result_type = tuple_type->hasExplicitNames()
            ? std::make_shared<DataTypeTuple>(types, tuple_type->getElementNames())
            : std::make_shared<DataTypeTuple>(types);
        return ColumnWithTypeAndName{ColumnTuple::create(std::move(columns)), result_type, ""};
    }

    if (isDateTimeOrDateTime64(value->type))
    {
        std::optional<std::string> zone;
        if (isDateTimeOrDateTime64(operand_value_type))
            zone = rowsTimeZone(operand_value_type);
        if (!zone)
            return ColumnWithTypeAndName{column, type, ""};
        return ColumnWithTypeAndName{value->column, withTimeZone(value->type, *zone), ""};
    }

    if (!isEnum(value->type) || !isStringOrNumber(operand_value_type))
        return {};

    DataTypePtr result_type = isStringOrFixedString(operand_value_type)
        ? DataTypePtr(std::make_shared<DataTypeString>())
        : DataTypePtr(std::make_shared<DataTypeInt64>());
    auto result = convertColumnToTypeOrNull(*value->column, value->type, result_type);
    if (!result)
        return {};
    return ColumnWithTypeAndName{result, result_type, ""};
}

using QueryTreeNodeRawPtrSet = std::unordered_set<const IQueryTreeNode *>;

bool isAppliedLocally(const QueryTreeNodePtr & node, const QueryTreeNodeRawPtrSet & empty_sets)
{
    if (empty_sets.contains(node.get()))
        return true;

    if (const auto * constant_node = node->as<ConstantNode>())
        if (holdsEnumValue(constant_node->getColumn()->getDataColumnPtr(), constant_node->getResultType()))
            return true;

    for (const auto & child : node->getChildren())
        if (child && isAppliedLocally(child, empty_sets))
            return true;
    return false;
}

/// A constant that still holds an `Enum` value would reach the external database as its number, and an `IN` of `empty_sets`
/// has no SQL form; a conjunct with either is applied locally only.
/// Returns whether anything was removed: the external database then returns rows that the local filter drops,
/// so the `LIMIT` must not be pushed down.
bool removeConjunctsAppliedLocally(QueryTreeNodePtr & filter, const ContextPtr & context, const QueryTreeNodeRawPtrSet & empty_sets)
{
    auto throw_if_strict = [&]
    {
        if (context->getSettingsRef()[Setting::external_table_strict_query])
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Query contains expressions that cannot be pushed down (and external_table_strict_query=true)");
    };
    auto applied_locally = [&](const QueryTreeNodePtr & node) { return isAppliedLocally(node, empty_sets); };

    auto * function = filter->as<FunctionNode>();
    if (!function || function->getFunctionName() != "and")
    {
        if (applied_locally(filter))
        {
            throw_if_strict();
            filter = {};
            return true;
        }
        return false;
    }

    auto & conjuncts = function->getArguments().getNodes();
    if (std::erase_if(conjuncts, applied_locally) == 0)
        return false;
    throw_if_strict();

    if (conjuncts.empty())
    {
        filter = {};
    }
    else if (conjuncts.size() == 1)
    {
        QueryTreeNodePtr remaining = conjuncts.front();
        filter = std::move(remaining);
    }
    else
    {
        const auto function_impl = FunctionFactory::instance().get("and", context);
        function->resolveAsFunction(function_impl->build(function->getArgumentColumns()));
    }
    return true;
}

class PrepareForExternalDatabaseVisitor : public InDepthQueryTreeVisitor<PrepareForExternalDatabaseVisitor>
{
public:
    PrepareForExternalDatabaseVisitor(GetSetElementParams set_params_, bool date_time_constants_as_points_in_time_)
        : set_params(set_params_)
        , date_time_constants_as_points_in_time(date_time_constants_as_points_in_time_)
    {}

    void visitImpl(QueryTreeNodePtr & node)
    {
        if (auto * function_node = node->as<FunctionNode>())
        {
            renderConstants(*function_node);
            return;
        }

        auto * constant_node = node->as<ConstantNode>();
        if (constant_node)
        {
            auto result_type = constant_node->getResultType();
            if (date_time_constants_as_points_in_time && hasDateTime(*result_type))
            {
                /// A date and time inside another type, such as a `Map`, stays as it is.
                auto type_with_strings = replaceDateTimesWithStrings(result_type);
                if (!type_with_strings->equals(*result_type))
                {
                    node = std::make_shared<ConstantNode>(
                        writeDateTimesAsPointsInTime(constant_node->getValue(), result_type), std::move(type_with_strings));
                    return;
                }
            }

            if (isDate(result_type) || isDateTime(result_type) || isDateTime64(result_type))
            {
                /// Use string representation of constant date and time values
                /// The code is ugly - how to convert artbitrary Field to proper string representation?
                /// (maybe we can just consider numbers as unix timestamps?)
                auto result_column = result_type->createColumnConst(1, constant_node->getValue());
                const IColumn & inner_column = result_column->getDataColumn();

                WriteBufferFromOwnString out;
                result_type->getDefaultSerialization()->serializeText(inner_column, 0, out, getDefaultFormatSettings());
                node = std::make_shared<ConstantNode>(out.str(), std::move(result_type));
            }
        }
    }

    /// The `IN` functions whose set has no member of the key type.
    QueryTreeNodeRawPtrSet empty_sets;

private:
    static bool hasDateTime(const IDataType & type)
    {
        return anyInTypeTree(type, [](const IDataType & nested)
        {
            const WhichDataType which(nested);
            return which.isDateTime() || which.isDateTime64();
        });
    }

    /// The type of a constant in which the values of the date and time types are written as strings.
    static DataTypePtr replaceDateTimesWithStrings(const DataTypePtr & type)
    {
        /// The nesting of a constant is not limited by the parser.
        checkStackSize();

        const WhichDataType which(type);
        if (which.isDateTime() || which.isDateTime64())
            return std::make_shared<DataTypeString>();
        if (which.isNullable())
            return makeNullable(replaceDateTimesWithStrings(assert_cast<const DataTypeNullable &>(*type).getNestedType()));
        if (which.isLowCardinality())
            return replaceDateTimesWithStrings(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType());
        if (which.isArray())
            return std::make_shared<DataTypeArray>(replaceDateTimesWithStrings(assert_cast<const DataTypeArray &>(*type).getNestedType()));
        if (which.isTuple())
        {
            DataTypes elements;
            for (const auto & element : assert_cast<const DataTypeTuple &>(*type).getElements())
                elements.push_back(replaceDateTimesWithStrings(element));
            return std::make_shared<DataTypeTuple>(std::move(elements));
        }
        return type;
    }

    /// A value of a date and time type is a point in time, whatever the time zone of its type. It is written in the form
    /// of ISO 8601 with the `Z` suffix, such as `2024-02-29T12:34:56.789Z`, which differs from a string of the query with
    /// a date and time in it: such a string is a local time of the column that it is compared with. ClickHouse also
    /// reads a string of this form as a point in time, so the form means the same wherever it comes from.
    static Field writeDateTimesAsPointsInTime(const Field & value, const DataTypePtr & type)
    {
        checkStackSize();

        if (value.isNull())
            return value;

        const WhichDataType which(type);
        if (which.isDateTime() || which.isDateTime64())
        {
            DataTypePtr utc_type;
            if (which.isDateTime())
                utc_type = std::make_shared<DataTypeDateTime>("UTC");
            else
                utc_type = std::make_shared<DataTypeDateTime64>(assert_cast<const DataTypeDateTime64 &>(*type).getScale(), "UTC");

            auto column = utc_type->createColumnConst(1, value);
            WriteBufferFromOwnString out;
            utc_type->getDefaultSerialization()->serializeText(column->getDataColumn(), 0, out, getDefaultFormatSettings());

            /// The text is `YYYY-MM-DD hh:mm:ss`, with a fraction after it for `DateTime64`.
            String text = out.str();
            static constexpr size_t date_size = 10;
            if (text.size() <= date_size || text[date_size] != ' ')
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected text of a date and time: {}", text);
            text[date_size] = 'T';
            text += 'Z';
            return text;
        }
        if (which.isNullable())
            return writeDateTimesAsPointsInTime(value, assert_cast<const DataTypeNullable &>(*type).getNestedType());
        if (which.isLowCardinality())
            return writeDateTimesAsPointsInTime(value, assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType());
        if (which.isArray())
        {
            const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
            Array res;
            for (const auto & element : value.safeGet<Array>())
                res.push_back(writeDateTimesAsPointsInTime(element, nested_type));
            return res;
        }
        if (which.isTuple())
        {
            const auto & element_types = assert_cast<const DataTypeTuple &>(*type).getElements();
            const auto & elements = value.safeGet<Tuple>();
            if (elements.size() != element_types.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A constant tuple has {} elements, and its type has {}", elements.size(), element_types.size());

            Tuple res;
            for (size_t i = 0; i < elements.size(); ++i)
                res.push_back(writeDateTimesAsPointsInTime(elements[i], element_types[i]));
            return res;
        }
        return value;
    }

    /// A constant that holds an `Enum` or a date-time value is written in the domain its operand is compared in.
    void renderConstants(FunctionNode & function_node)
    {
        auto & arguments = function_node.getArguments().getNodes();
        if (arguments.size() != 2 || !std::ranges::all_of(arguments, hasResultType))
            return;

        const auto & name = function_node.getFunctionName();
        if (name == "in" || name == "notIn")
        {
            bool empty_set = false;
            if (auto set = renderInSet(arguments[0], arguments[1], empty_set))
                arguments[1] = std::move(set);
            else if (empty_set)
                empty_sets.insert(&function_node);
        }
        else if (name == "equals" || name == "notEquals" || name == "less" || name == "greater"
            || name == "lessOrEquals" || name == "greaterOrEquals")
        {
            for (size_t i = 0; i < 2; ++i)
                if (auto constant = renderComparisonConstant(arguments[i], arguments[1 - i]))
                    arguments[i] = std::move(constant);
        }
    }

    static QueryTreeNodePtr renderComparisonConstant(const QueryTreeNodePtr & argument, const QueryTreeNodePtr & operand)
    {
        const auto * constant_node = argument->as<ConstantNode>();
        if (!constant_node || operand->as<ConstantNode>())
            return nullptr;

        const auto & column = constant_node->getColumn()->getDataColumnPtr();
        auto rendered = renderLeaves(column, constant_node->getResultType(), operand->getResultType());
        if (!rendered || (rendered->column == column && rendered->type == constant_node->getResultType()))
            return nullptr;
        return std::make_shared<ConstantNode>(ColumnConst::create(rendered->column, 1), rendered->type);
    }

    /// The members of the set the local query builds for `lhs IN rhs`, as a scalar, a row or a list of them.
    [[nodiscard]] QueryTreeNodePtr renderInSet(const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs, bool & empty_set) const
    {
        const auto * constant_node = rhs->as<ConstantNode>();
        if (!constant_node)
            return nullptr;
        const auto & column = constant_node->getColumn()->getDataColumnPtr();
        bool holds_enum = holdsEnumValue(column, constant_node->getResultType());
        bool holds_date_time = holdsDateTimeValue(column, constant_node->getResultType());
        if (!holds_enum && !holds_date_time)
            return nullptr;

        /// Keys as `getSetElementsForConstantValue` sees them: a one-element tuple stays packed. A `FixedString` key gets
        /// the unpadded name.
        auto lhs_type = lhs->getResultType();
        const auto * lhs_tuple_type = typeid_cast<const DataTypeTuple *>(lhs_type.get());
        bool packed_key = lhs_tuple_type && lhs_tuple_type->getElements().size() == 1;
        DataTypes key_types = lhs_tuple_type && !lhs_tuple_type->getElements().empty() ? lhs_tuple_type->getElements() : DataTypes{lhs_type};
        bool has_date_time_key = false;
        bool has_other_key = false;
        DataTypes member_types;
        for (auto & key_type : key_types)
        {
            if (isFixedString(removeLowCardinalityAndNullable(key_type)))
            {
                DataTypePtr string_type = std::make_shared<DataTypeString>();
                key_type = removeLowCardinality(key_type)->isNullable() ? makeNullable(string_type) : string_type;
            }
            bool date_time_key = false;
            auto member_type = memberTypeOf(key_type, date_time_key);
            if (!member_type)
                return nullptr;
            date_time_key &= holds_date_time;
            has_date_time_key |= date_time_key;
            has_other_key |= !date_time_key && !isStringOrNumber(key_type);
            member_types.push_back(std::move(member_type));
        }
        /// Members typed with the keys are written as the text of any key type; untyped `Enum` members only for strings and numbers.
        if (!has_date_time_key && (!holds_enum || has_other_key))
            return nullptr;
        DataTypePtr set_lhs_type = lhs_tuple_type ? std::make_shared<DataTypeTuple>(key_types) : key_types.front();

        auto set = getSetElementsForConstantValue(set_lhs_type, constant_node->getColumn(), constant_node->getResultType(), set_params);
        empty_set = set.empty() || set.front().column->empty();
        if (empty_set)
            return nullptr;

        Tuple members;
        for (size_t row = 0; row < set.front().column->size(); ++row)
        {
            if (set.size() == 1)
            {
                auto member = (*set.front().column)[row];
                members.push_back(packed_key ? member.safeGet<Tuple>()[0] : std::move(member));
                continue;
            }
            Tuple key;
            for (const auto & key_column : set)
                key.push_back((*key_column.column)[row]);
            members.push_back(std::move(key));
        }

        if (has_date_time_key)
        {
            DataTypePtr member_type = set.size() == 1 ? member_types.front() : std::make_shared<DataTypeTuple>(member_types);
            if (members.size() == 1)
                return std::make_shared<ConstantNode>(std::move(members.front()), member_type);
            auto set_type = std::make_shared<DataTypeTuple>(DataTypes(members.size(), member_type));
            return std::make_shared<ConstantNode>(Field(std::move(members)), std::move(set_type));
        }

        if (members.size() == 1)
            return std::make_shared<ConstantNode>(std::move(members.front()));
        return std::make_shared<ConstantNode>(Field(std::move(members)));
    }

    GetSetElementParams set_params;

    bool date_time_constants_as_points_in_time;
};

}

ASTPtr getASTForExternalDatabaseFromQueryTree(
    ContextPtr context, const QueryTreeNodePtr & query_tree, const TableExpressionNodePtr & table_expression,
    bool date_time_constants_as_points_in_time)
{
    auto replacement_table_expression = table_expression->clone();
    auto new_tree = query_tree->cloneAndReplace(table_expression, static_pointer_cast<ITableExpressionNode>(replacement_table_expression));

    const auto & settings = context->getSettingsRef();
    PrepareForExternalDatabaseVisitor visitor(GetSetElementParams{
        .transform_null_in = settings[Setting::transform_null_in],
        .forbid_unknown_enum_values = settings[Setting::validate_enum_literals_in_operators],
    }, date_time_constants_as_points_in_time);
    visitor.visit(new_tree);
    auto * query_node = new_tree->as<QueryNode>();

    const auto & join_tree = query_node->getJoinTreeNode();
    bool allow_where = true;
    bool allow_limit = context->getSettingsRef()[Setting::external_storage_push_down_limit];
    if (const auto * join_node = join_tree->as<JoinNode>())
    {
        allow_limit = false;
        if (join_node->getKind() == JoinKind::Left)
            allow_where = join_node->getLeftTableExpressionNode()->isEqual(*replacement_table_expression);
        else if (join_node->getKind() == JoinKind::Right)
            allow_where = join_node->getRightTableExpressionNode()->isEqual(*replacement_table_expression);
        else
            allow_where = (join_node->getKind() == JoinKind::Inner);
    }

    /// Remove all sub-expressions (operands of AND) that depend on columns from other tables.
    /// This is needed for a correct push-down of these filters to an external storage.
    if (allow_where)
    {
        if (query_node->hasPrewhere())
        {
            if (allow_limit && hasUnknownColumn(query_node->getPrewhere(), replacement_table_expression))
                allow_limit = false;
            removeExpressionsThatDoNotDependOnTableIdentifiers(query_node->getPrewhere(), replacement_table_expression, context);
        }
        if (query_node->hasPrewhere() && removeConjunctsAppliedLocally(query_node->getPrewhere(), context, visitor.empty_sets))
            allow_limit = false;
        if (query_node->hasWhere())
        {
            if (allow_limit && hasUnknownColumn(query_node->getWhere(), replacement_table_expression))
                allow_limit = false;
            removeExpressionsThatDoNotDependOnTableIdentifiers(query_node->getWhere(), replacement_table_expression, context);
        }
        if (query_node->hasWhere() && removeConjunctsAppliedLocally(query_node->getWhere(), context, visitor.empty_sets))
            allow_limit = false;
    }

    /// The external database parses this text itself, so a date-time constant must stay in its text form.
    auto query_node_ast = query_node->toAST({ .add_cast_for_constants = false,
                                              .date_time_constants_as_numbers = false,
                                              .fully_qualified_identifiers = false });
    const IAST * ast = query_node_ast.get();

    if (const auto * ast_subquery = ast->as<ASTSubquery>())
        ast = ast_subquery->children.at(0).get();

    const auto * union_ast = ast->as<ASTSelectWithUnionQuery>();
    if (!union_ast)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "QueryNode AST ({}) is not a ASTSelectWithUnionQuery", query_node_ast->getID());

    if (union_ast->list_of_selects->children.size() != 1)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "QueryNode AST is not a single ASTSelectQuery, got {}", union_ast->list_of_selects->children.size());

    ASTPtr select_query = union_ast->list_of_selects->children.at(0);
    auto * select_query_typed = select_query->as<ASTSelectQuery>();
    if (!select_query_typed)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ASTSelectQuery, got {}", select_query ? select_query->formatForErrorMessage() : "nullptr");
    if (!allow_where)
    {
        /// Nothing is pushed down from this side of the join, so neither filter may reach the external
        /// database. `PREWHERE` has to go as well: the external table engines do not support it, so a
        /// surviving `PREWHERE` can only belong to the other, joined table and must not be presented to
        /// the caller as a filter on this one (`rejectOuterFilterForQueryBackedExternalSourceIfStrict`
        /// would otherwise reject it).
        select_query_typed->setExpression(ASTSelectQuery::Expression::WHERE, nullptr);
        select_query_typed->setExpression(ASTSelectQuery::Expression::PREWHERE, nullptr);
    }
    if (!allow_limit)
    {
        select_query_typed->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, nullptr);
        select_query_typed->setExpression(ASTSelectQuery::Expression::LIMIT_OFFSET, nullptr);
    }
    return select_query;
}

}
