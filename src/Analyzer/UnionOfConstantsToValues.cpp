#include <Analyzer/UnionOfConstantsToValues.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/TableFunctionNode.h>

#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/parseColumnsListForTableFunction.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>


namespace DB
{

namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool enable_scopes_for_with_statement;
    extern const SettingsString implicit_table_at_top_level;
    extern const SettingsUInt64 max_columns_to_read;
    extern const SettingsUInt64 optimize_min_union_of_constants_chain_length;
    extern const SettingsBool use_variant_as_common_type;
}

namespace
{

/// A chain where the values of a column have more types than this is not what the rewriting is for.
constexpr size_t max_types_of_column = 32;

/// Whether the query is only a list of literals to select: it has no `FROM` and no other clause.
/// The `SETTINGS` clause after the last query of a chain is the clause of the whole chain, the caller has applied it.
bool isSelectOfLiterals(const ASTSelectQuery & select, size_t columns_size, bool can_have_settings)
{
    const auto & expressions = select.select();
    if (!expressions || expressions->children.size() != columns_size)
        return false;

    size_t clauses = 1;
    if (can_have_settings && select.settings())
        ++clauses;
    if (select.children.size() != clauses)
        return false;

    if (select.distinct || select.recursive_with || select.group_by_all || select.group_by_with_totals
        || select.group_by_with_rollup || select.group_by_with_cube || select.group_by_with_constant_keys
        || select.group_by_with_grouping_sets || select.order_by_all || select.limit_with_ties || select.limit_by_all
        || select.limit_after_all || select.shuffle || select.is_view_inner_query)
        return false;

    for (const auto & expression : expressions->children)
        if (!expression->as<ASTLiteral>())
            return false;

    return true;
}

bool isSupportedScalarType(const DataTypePtr & type)
{
    if (type->hasCustomName())
        return isBool(type);

    WhichDataType which(type);
    return which.isNativeNumber() || which.isString();
}

/// The types of literals and the common types of them: numbers, strings, `Bool`, `Nullable` of them, arrays and tuples
/// of all these, and `Nothing` inside `Nullable` and `Array` (the types of `NULL` and `[]`). A value of such a type
/// is written as a literal in the arguments of the table function with no loss. A common type that is `Variant`
/// is not among them.
bool isSupportedType(const DataTypePtr & type, bool is_array_element = false)
{
    if (isSupportedScalarType(type))
        return true;

    if (type->hasCustomName())
        return false;

    WhichDataType which(type);
    if (which.isNothing())
        return is_array_element;

    if (which.isNullable())
    {
        const auto & nested_type = assert_cast<const DataTypeNullable &>(*type).getNestedType();
        return isSupportedScalarType(nested_type) || isNothing(nested_type);
    }

    if (which.isArray())
        return isSupportedType(assert_cast<const DataTypeArray &>(*type).getNestedType(), /*is_array_element=*/ true);

    if (which.isTuple())
    {
        const auto & tuple = assert_cast<const DataTypeTuple &>(*type);
        if (tuple.hasExplicitNames() || tuple.getElements().empty())
            return false;

        for (const auto & element : tuple.getElements())
            if (!isSupportedType(element))
                return false;
        return true;
    }

    return false;
}

/// The values of one column of the chain. The values of one type are collected in a column of this type,
/// so all of them are converted to the common type of the column at once.
struct ValuesOfColumn
{
    struct ValuesOfType
    {
        DataTypePtr type;
        String type_name;
        MutableColumnPtr values;
    };

    VectorWithMemoryTracking<ValuesOfType> values_of_types;
    /// For every row, the index of the type of its value. It is not filled while all values have one type.
    VectorWithMemoryTracking<UInt8> type_of_row;
    size_t rows = 0;

    /// Returns false if there are too many types.
    bool add(const ConstantNode & constant)
    {
        const auto & type = constant.getResultType();
        String type_name = type->getName();

        size_t index = 0;
        while (index < values_of_types.size() && values_of_types[index].type_name != type_name)
            ++index;

        if (index == values_of_types.size())
        {
            if (index == max_types_of_column)
                return false;

            values_of_types.push_back({type, std::move(type_name), type->createColumn()});
            if (values_of_types.size() == 2)
                type_of_row.assign(rows, 0);
        }

        values_of_types[index].values->insertFrom(constant.getColumn()->getDataColumn(), 0);
        if (values_of_types.size() > 1)
            type_of_row.push_back(static_cast<UInt8>(index));

        ++rows;
        return true;
    }
};

/// The values of the column converted to the common type, as the conversion of the result of every query does before `UNION`.
/// Returns nothing if there is no common type, or it is not a supported one.
std::optional<ColumnWithTypeAndName> convertToCommonType(ValuesOfColumn && column, const ContextPtr & context)
{
    auto & values_of_types = column.values_of_types;

    DataTypePtr common_type;
    if (values_of_types.size() == 1)
    {
        common_type = values_of_types.front().type;
    }
    else
    {
        /// As in `UnionNode::computeProjectionColumns`.
        DataTypes types;
        types.reserve(values_of_types.size());
        for (const auto & values : values_of_types)
            types.push_back(values.type);

        common_type = context->getSettingsRef()[Setting::use_variant_as_common_type]
            ? getLeastSupertypeOrVariant(types)
            : tryGetLeastSupertype(types);
    }

    if (!common_type || !isSupportedType(common_type))
        return {};

    if (values_of_types.size() == 1)
        return ColumnWithTypeAndName(std::move(values_of_types.front().values), common_type, "");

    const auto common_type_name = common_type->getName();
    const DataTypePtr string_type = make_intrusive<DataTypeString>();

    VectorWithMemoryTracking<ColumnPtr> converted;
    converted.reserve(values_of_types.size());
    for (auto & values : values_of_types)
    {
        ColumnPtr values_column = std::move(values.values);
        if (values.type_name == common_type_name)
        {
            converted.push_back(std::move(values_column));
            continue;
        }

        /// The types differ only by a custom name (`Bool` and `UInt8`). `UNION` does not convert between them,
        /// and what it gives then (a value of `Bool` that is not 0 or 1) cannot be written as a literal.
        if (values.type->equals(*common_type))
            return {};

        /// The same function as in `ActionsDAG::makeConvertingActions`.
        size_t size = values_column->size();
        auto cast = createInternalCast({nullptr, values.type, ""}, common_type, CastType::nonAccurate, {}, context);
        ColumnsWithTypeAndName arguments{
            {values_column, values.type, ""},
            {string_type->createColumnConst(size, common_type_name), string_type, ""}};
        converted.push_back(cast->execute(arguments, common_type, size, /*dry_run=*/ false)->convertToFullColumnIfConst());
    }

    auto result = common_type->createColumn();
    result->reserve(column.rows);

    VectorWithMemoryTracking<size_t> positions(converted.size());
    for (auto type_index : column.type_of_row)
        result->insertFrom(*converted[type_index], positions[type_index]++);

    return ColumnWithTypeAndName(std::move(result), common_type, "");
}

using ColumnNames = VectorWithMemoryTracking<String>;

/// The names of the columns of the table function: `c1`, `c2`, ... as the function itself names them, unless a column
/// of the chain has one of these names. The names of the columns of the chain are aliases in the same query,
/// and an identifier is looked up among the aliases first, so the names of the two kinds must differ.
/// These are all the aliases of the query, as long as `enable_scopes_for_with_statement` is enabled.
ColumnNames chooseColumnNames(const ColumnNames & names_of_chain)
{
    UnorderedSetWithMemoryTracking<std::string_view> used(names_of_chain.begin(), names_of_chain.end());

    ColumnNames result(names_of_chain.size());
    String prefix = "c";
    while (true)
    {
        bool has_collision = false;
        for (size_t i = 0; i < result.size(); ++i)
        {
            result[i] = prefix + std::to_string(i + 1);
            has_collision |= used.contains(result[i]);
        }

        if (!has_collision)
            return result;

        prefix.insert(prefix.begin(), '_');
    }
}

}

std::optional<ValuesFromUnionOfConstants> tryBuildValuesFromUnionOfConstants(const ASTs & selects, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    size_t min_length = settings[Setting::optimize_min_union_of_constants_chain_length];
    if (!min_length || selects.size() < min_length)
        return {};

    /// A query with no `FROM` reads from this table instead of one row.
    if (!settings[Setting::implicit_table_at_top_level].value.empty())
        return {};

    /// A query with no `FROM` reads `system.one`, and what filters this table filters the rows of the chain.
    /// Nothing filters the rows of the table function, so a filter for `system.one` in `additional_table_filters`
    /// would be lost. The setting is not looked into here: a chain is not replaced if it is set.
    if (!settings[Setting::additional_table_filters].value.empty())
        return {};

    /// The filter of the result is applied to every query of a chain that is not a subquery,
    /// and it refers to the columns by the names that they have in that query, not in the first one.
    if (!settings[Setting::additional_result_filter].value.empty())
        return {};

    /// With this setting disabled, the aliases from `WITH` of the outer queries are aliases of every inner query as well.
    /// An alias takes precedence over a column, so the columns of the table function could not be referred to by name:
    /// `WITH 99 AS c1 SELECT * FROM (SELECT 1 AS a UNION ALL ...)` would read 99 instead of the column `c1`.
    if (!settings[Setting::enable_scopes_for_with_statement])
        return {};

    const auto * first_select = selects.front()->as<ASTSelectQuery>();
    if (!first_select || !first_select->select() || first_select->select()->children.empty())
        return {};

    size_t rows = selects.size();
    size_t columns_size = first_select->select()->children.size();

    /// A query with no `FROM` reads one column, whatever number of constants it selects,
    /// and the single query would read all the columns of the table function.
    if (settings[Setting::max_columns_to_read] && columns_size > settings[Setting::max_columns_to_read])
        return {};

    for (size_t row = 0; row < rows; ++row)
    {
        const auto * select = selects[row]->as<ASTSelectQuery>();
        if (!select || !isSelectOfLiterals(*select, columns_size, /*can_have_settings=*/ row + 1 == rows))
            return {};
    }

    /// Every query of the chain reads `system.one`, and a row policy on this table filters its rows or denies the access to them.
    /// It would do neither to the rows of the table function. The policies are only looked at, and only here,
    /// where it is known that the chain reads this table: the lookup that the planner does for a table that is read
    /// throws an exception if `throw_on_unmatched_row_policies` is enabled and none of the policies is for the user.
    if (context->getAccess()->mayHaveRowPolicyFilter(DatabaseCatalog::SYSTEM_DATABASE, "one", RowPolicyFilterType::SELECT_FILTER))
        return {};

    /// The columns of the result are named as in the first query.
    ColumnNames names;
    names.reserve(columns_size);

    VectorWithMemoryTracking<ValuesOfColumn> values_of_columns(columns_size);
    UnorderedSetWithMemoryTracking<std::string_view> aliases;

    for (size_t row = 0; row < rows; ++row)
    {
        const auto select_list = selects[row]->as<ASTSelectQuery &>().select();
        const auto & literals = select_list->children;

        aliases.clear();
        for (size_t column = 0; column < columns_size; ++column)
        {
            const auto & literal = literals[column]->as<ASTLiteral &>();
            auto constant = buildConstantNodeFromLiteral(literal.value, context);

            /// An alias that is given to different expressions of a query is an error, even if nothing refers to it.
            /// Columns with the same name are not an error, but the result of the query with them cannot be a table.
            /// Let the usual way deal with both.
            if (!literal.alias.empty() && !aliases.insert(literal.alias).second)
                return {};

            if (row == 0)
                names.push_back(literal.alias.empty() ? constant->getValueStringRepresentation() : literal.alias);

            if (!values_of_columns[column].add(*constant))
                return {};
        }

        if (row == 0 && UnorderedSetWithMemoryTracking<std::string_view>(names.begin(), names.end()).size() != columns_size)
            return {};
    }

    VectorWithMemoryTracking<ColumnWithTypeAndName> columns;
    columns.reserve(columns_size);
    for (auto & values : values_of_columns)
    {
        auto column = convertToCommonType(std::move(values), context);
        if (!column)
            return {};
        columns.push_back(std::move(*column));
    }

    auto column_names = chooseColumnNames(names);

    auto projection = std::make_shared<ListNode>();
    projection->getNodes().reserve(columns_size);

    String structure;
    for (size_t column = 0; column < columns_size; ++column)
    {
        columns[column].name = column_names[column];

        auto identifier = std::make_shared<IdentifierNode>(Identifier(columns[column].name));
        identifier->setAlias(names[column]);
        projection->getNodes().push_back(std::move(identifier));

        if (column)
            structure += ", ";
        structure += backQuoteIfNeed(columns[column].name);
        structure += ' ';
        structure += columns[column].type->getName();
    }

    /// The table function takes its first argument for the structure only if it is parsed as one with the settings
    /// of the query, the limits of the parser among them, and for a row otherwise. Make sure that it is the structure.
    {
        ColumnsDescription parsed_structure;
        String error;
        if (!tryParseColumnsListFromString(structure, parsed_structure, context, error))
            return {};

        auto parsed_columns = parsed_structure.getAll();
        if (parsed_columns.size() != columns_size)
            return {};

        size_t column = 0;
        for (const auto & parsed_column : parsed_columns)
        {
            if (parsed_column.name != columns[column].name || parsed_column.type->getName() != columns[column].type->getName())
                return {};
            ++column;
        }
    }

    auto table_function = std::make_shared<TableFunctionNode>("values");
    /// The rows are constants of the query: they are not read as the data of a table function is.
    table_function->setIsUnionOfConstants(true);
    auto & arguments = table_function->getArguments().getNodes();
    arguments.reserve(rows + 1);
    arguments.push_back(std::make_shared<ConstantNode>(Field(structure)));

    /// A row is an argument: a value for a table of one column, and a tuple of values otherwise.
    if (columns_size == 1)
    {
        for (size_t row = 0; row < rows; ++row)
            arguments.push_back(std::make_shared<ConstantNode>(ColumnConst::create(columns[0].column->cut(row, 1), 1), columns[0].type));
    }
    else
    {
        DataTypes types;
        types.reserve(columns_size);
        for (const auto & column : columns)
            types.push_back(column.type);
        const DataTypePtr tuple_type = make_intrusive<DataTypeTuple>(std::move(types));

        Columns values(columns_size);
        for (size_t row = 0; row < rows; ++row)
        {
            for (size_t column = 0; column < columns_size; ++column)
                values[column] = columns[column].column->cut(row, 1);
            arguments.push_back(std::make_shared<ConstantNode>(ColumnConst::create(ColumnTuple::create(values), 1), tuple_type));
        }
    }

    return ValuesFromUnionOfConstants{.projection = std::move(projection), .table_function = std::move(table_function)};
}

}
