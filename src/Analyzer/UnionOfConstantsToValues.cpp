#include <Analyzer/UnionOfConstantsToValues.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/UnionNode.h>

#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnTuple.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>

#include <Core/Field.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/CastOverloadResolver.h>
#include <Functions/IFunction.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/parseColumnsListForTableFunction.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSetQuery.h>


namespace DB
{

namespace Setting
{
    extern const SettingsString additional_result_filter;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool enable_scopes_for_with_statement;
    extern const SettingsString implicit_table_at_top_level;
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_columns_to_read;
    extern const SettingsUInt64 max_rows_to_sort;
    extern const SettingsUInt64 optimize_min_union_of_constants_chain_length;
    extern const SettingsBool use_query_cache;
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

    /// The type of a literal that is `UInt64` remembers whether the literal fits `Int64`, so that the common type
    /// of it and of a signed number is `Int64` (see `convertUInt64toInt64IfPossible`). The common type of the column
    /// of `UNION` can be this very type, and then the queries around the chain see what it remembers:
    /// `[x, -1]` is `Array(Int64)`. The name of the type in the structure of the table function does not tell it.
    if (isUInt64ThatCanBeInt64(type))
        return false;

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

    /// The type of the value of every row, in the order of the queries: what `UNION` finds the common type from.
    /// The types with one name cannot stand for each other here: `UInt64` of a literal remembers whether the literal
    /// fits `Int64`, and the common type of equal types is the first of them, with what it remembers.
    DataTypes types_of_rows;

    /// Whether the values of all rows are the same constant, as `getLeastSuperColumn` compares them:
    /// the column of `UNION` is a constant then, and there are functions that require a constant argument
    /// when they are executed (`sleep`).
    bool is_constant = true;
    Field first_value;

    /// Returns false if there are too many types.
    bool add(const ConstantNode & constant)
    {
        const auto & type = constant.getResultType();
        String type_name = type->getName();

        types_of_rows.push_back(type);
        if (is_constant)
        {
            auto value = constant.getColumn()->getField();
            if (rows == 0)
                first_value = std::move(value);
            else if (value != first_value)
                is_constant = false;
        }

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

    /// As in `UnionNode::computeProjectionColumns`: from the types of all the queries, in their order.
    DataTypePtr common_type = context->getSettingsRef()[Setting::use_variant_as_common_type]
        ? getLeastSupertypeOrVariant(column.types_of_rows)
        : tryGetLeastSupertype(column.types_of_rows);

    if (!common_type || !isSupportedType(common_type))
        return {};

    /// The header of `UNION` is the header of its first query, and that query is not converted if its types are
    /// the common types already. So where the types are taken from the header, as for `view(...)` with the chain,
    /// the type of the column is the type of the literal of the first query, with what it remembers
    /// (see `isSupportedScalarType`), even if the common type is found anew and remembers nothing.
    /// With the same name, the type of the first query differs from the common one only in that.
    const auto & first_type = column.types_of_rows.front();
    if (first_type->equals(*common_type) && !isSupportedType(first_type))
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

std::optional<ValuesFromUnionOfConstants> tryBuildValuesFromUnionOfConstants(const ASTPtr & list_of_selects, const ContextPtr & context)
{
    const ASTs & selects = list_of_selects->children;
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

    /// The query cache refuses a query that reads a system table (`query_cache_system_table_handling`), and it looks
    /// for the tables in every subquery it is asked to cache: a query with no `FROM` reads `system.one` there.
    /// The table function is not a system table, so with the query cache in use the chain is left as it is.
    if (settings[Setting::use_query_cache])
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

    /// The limits on sorting are checked for every stream of a pipeline on its own (see `PartialSortingTransform`).
    /// Every query of a chain is a stream of one row, so the rows of a chain are sorted whatever the limit on the rows is.
    /// The rows of the table function are read in as many streams as there are threads (see `StorageValues::read`),
    /// several rows in a stream if there are more rows than threads. A chain that exceeds a limit as a whole
    /// is left as it is: then no stream of the rows of a replaced chain exceeds it. See also the limit on the bytes below.
    if (settings[Setting::max_rows_to_sort] && rows > settings[Setting::max_rows_to_sort])
        return {};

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
    VectorWithMemoryTracking<bool> is_constant;
    columns.reserve(columns_size);
    is_constant.reserve(columns_size);
    for (auto & values : values_of_columns)
    {
        is_constant.push_back(values.is_constant);
        auto column = convertToCommonType(std::move(values), context);
        if (!column)
            return {};
        columns.push_back(std::move(*column));
    }

    if (size_t max_bytes_to_sort = settings[Setting::max_bytes_to_sort])
    {
        size_t bytes = 0;
        for (const auto & column : columns)
            bytes += column.column->byteSize();

        if (bytes > max_bytes_to_sort)
            return {};
    }

    auto column_names = chooseColumnNames(names);

    auto projection = std::make_shared<ListNode>();
    projection->getNodes().reserve(columns_size);

    TableFunctionNode::UnionOfConstantsConstantColumns constant_columns;

    String structure;
    for (size_t column = 0; column < columns_size; ++column)
    {
        columns[column].name = column_names[column];

        /// A column of `UNION` is a constant if all the queries select the same constant for it (see `getLeastSuperColumn`).
        /// The columns of the table function are not constants, so such a column is the constant itself here.
        /// The table function has it nevertheless: its rows are the rows of the result even if all the columns are constants.
        QueryTreeNodePtr projection_node;
        if (is_constant[column])
        {
            auto constant_node = std::make_shared<ConstantNode>(ColumnConst::create(columns[column].column->cut(0, 1), 1), columns[column].type);
            /// For the constant to be written as the literals of the column, see `tryConvertValuesToUnionOfConstants`.
            constant_columns.push_back(
                {.column_index = column, .name = names[column], .value = constant_node->getValue(), .type_name = columns[column].type->getName()});
            projection_node = std::move(constant_node);
        }
        else
        {
            projection_node = std::make_shared<IdentifierNode>(Identifier(columns[column].name));
        }

        projection_node->setAlias(names[column]);
        projection->getNodes().push_back(std::move(projection_node));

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
    table_function->setUnionOfConstants(list_of_selects, std::move(column_names), std::move(constant_columns));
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

namespace
{

/// Whether the expression is made of constants and ordinary functions of them: it does not depend on a row,
/// so it is the same in every query of the chain.
bool isExpressionOfConstants(const QueryTreeNodePtr & node)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::CONSTANT:
            return true;
        case QueryTreeNodeType::FUNCTION:
            if (!node->as<const FunctionNode &>().isOrdinaryCall())
                return false;
            [[fallthrough]];
        case QueryTreeNodeType::LIST:
        {
            for (const auto & child : node->getChildren())
                if (child && !isExpressionOfConstants(child))
                    return false;
            return true;
        }
        default:
            return false;
    }
}

}

std::optional<UnionOfConstantsFromValues> tryConvertValuesToUnionOfConstants(const UnionNode & union_node, const ConvertToASTOptions & options)
{
    const auto & queries = union_node.getQueries().getNodes();
    if (queries.size() != 1 || union_node.getUnionMode() != SelectUnionMode::UNION_ALL)
        return {};

    const auto * query_node = queries.front()->as<QueryNode>();
    if (!query_node)
        return {};

    const auto & join_tree = query_node->getJoinTreeNode();
    const auto * table_function_node = join_tree ? join_tree->as<TableFunctionNode>() : nullptr;
    if (!table_function_node || !table_function_node->isUnionOfConstants() || table_function_node->hasTableExpressionModifiers())
        return {};

    /// The query was built as a list of columns to select from the table function and nothing else.
    const auto & projection = query_node->getProjectionNode();
    for (const auto & child : query_node->getChildren())
    {
        if (!child || child == projection || child == join_tree)
            continue;

        const auto * list_node = child->as<ListNode>();
        if (!list_node || !list_node->getNodes().empty())
            return {};
    }

    const auto & projection_nodes = query_node->getProjection().getNodes();
    const auto & projection_columns = query_node->getProjectionColumns();
    if (projection_nodes.empty() || (!projection_columns.empty() && projection_columns.size() != projection_nodes.size()))
        return {};

    TableFunctionNode::UnionOfConstantsColumns columns;
    columns.reserve(projection_nodes.size());

    for (size_t i = 0; i < projection_nodes.size(); ++i)
    {
        const auto & projection_node = projection_nodes[i];
        auto & column = columns.emplace_back();

        /// The name of the column in the chain, as long as nothing has renamed it.
        const auto & name = projection_node->getAlias();

        std::optional<size_t> column_index;
        if (const auto * column_node = projection_node->as<ColumnNode>())
        {
            if (column_node->getColumnSourceOrNull().get() == join_tree.get())
                column_index = table_function_node->tryGetUnionOfConstantsColumnIndex(column_node->getColumnName());
        }
        else if (const auto * identifier_node = projection_node->as<IdentifierNode>())
        {
            if (identifier_node->getIdentifier().isShort())
                column_index = table_function_node->tryGetUnionOfConstantsColumnIndex(identifier_node->getIdentifier().getFullName());
        }
        else if (const auto * constant_node = projection_node->as<ConstantNode>())
        {
            /// A column of the same literals in all the queries: the literals are written, as for the other columns.
            column_index = table_function_node->tryGetUnionOfConstantsColumnIndex(constant_node->getValue(), constant_node->getResultType(), name);
        }

        if (!projection_columns.empty())
        {
            /// The names of the columns are known once the query is resolved.
            column.alias = projection_columns[i].name;
        }
        else
        {
            /// Before that, the columns are named as the first query of the chain names them in the text that
            /// it is written as (`view(...)` takes the names of its columns from there): a literal with an alias
            /// by the alias, and a literal without one by what its constant is written as. It is not always
            /// the literal: `NULL` is `_CAST(NULL, 'Nullable(Nothing)')`, see `ConstantNode::toASTImpl`.
            column.alias = name;
            if (column_index)
            {
                const auto & first_literal = table_function_node->getUnionOfConstantsFirstLiteral(*column_index)->as<const ASTLiteral &>();
                if (first_literal.alias.empty())
                    column.alias = buildConstantNodeFromLiteral(first_literal.value, query_node->getContext())->toAST(options)->getColumnName();
            }
        }

        if (column_index)
        {
            column.column_index = *column_index;
        }
        else if (isExpressionOfConstants(projection_node))
        {
            /// Such a constant has been changed, for example, a long one is replaced by `__getScalar`
            /// in a query for another server. Every query of the chain selects what it is now.
            column.expression = projection_node->toAST(options);
        }
        else
        {
            return {};
        }
    }

    UnionOfConstantsFromValues result;
    result.list_of_selects = table_function_node->getUnionOfConstantsQueries(columns);
    result.union_mode = query_node->isDistinct() ? SelectUnionMode::UNION_DISTINCT : SelectUnionMode::UNION_ALL;

    /// The `SETTINGS` clause of the query is the trailing clause of the chain: the clause of its last query.
    if (query_node->hasSettingsChanges())
    {
        auto settings_query = make_intrusive<ASTSetQuery>();
        settings_query->changes = query_node->getSettingsChanges();
        settings_query->default_settings = query_node->getDefaultSettings();
        settings_query->query_parameters = query_node->getQueryParameters();
        settings_query->is_standalone = false;

        auto & last_select = result.list_of_selects->children.back()->as<ASTSelectQuery &>();
        last_select.setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings_query));
    }

    return result;
}

}
