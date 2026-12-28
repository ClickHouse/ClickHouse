#include <Common/typeid_cast.h>
#include <Core/Settings.h>

#include <Storages/IStorage.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/stripQuerySettings.h>

#include <Access/Common/AccessFlags.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/interpretSubquery.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool extremes;
    extern const SettingsUInt64 max_result_bytes;
    extern const SettingsUInt64 max_result_rows;
    extern const SettingsString implicit_table_at_top_level;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The subquery, the context it is interpreted in and the options to interpret it with,
/// shared by every interpreter below.
struct PreparedSubquery
{
    ASTPtr query;
    ContextMutablePtr context;
    SelectQueryOptions options;
};

PreparedSubquery prepareSubquery(
    const ASTPtr & table_expression, const ContextPtr & context, const SelectQueryOptions & options)
{
    if (auto * expr = table_expression->as<ASTTableExpression>())
    {
        ASTPtr table;
        if (expr->subquery)
            table = expr->subquery;
        else if (expr->table_function)
            table = expr->table_function;
        else if (expr->database_and_table_name)
            table = expr->database_and_table_name;

        return prepareSubquery(table, context, options);
    }

    /// Subquery or table name. The name of the table is similar to the subquery `SELECT * FROM t`.
    const auto * subquery = table_expression->as<ASTSubquery>();
    const auto * function = table_expression->as<ASTFunction>();
    const auto * table = table_expression->as<ASTTableIdentifier>();

    if (!subquery && !table && !function)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table expression is undefined, Method: ExpressionAnalyzer::interpretSubquery.");

    /** The subquery in the IN / JOIN section does not have any restrictions on the maximum size of the result.
      * Because the result of this query is not the result of the entire query.
      * Constraints work instead
      *  max_rows_in_set, max_bytes_in_set, set_overflow_mode,
      *  max_rows_in_join, max_bytes_in_join, join_overflow_mode,
      *  which are checked separately (in the Set, Join objects).
      */
    auto subquery_context = Context::createCopy(context);
    Settings subquery_settings = context->getSettingsCopy();
    subquery_settings[Setting::max_result_rows] = 0;
    subquery_settings[Setting::max_result_bytes] = 0;
    /// The calculation of `extremes` does not make sense and is not necessary (if you do it, then the `extremes` of the subquery can be taken instead of the whole query).
    subquery_settings[Setting::extremes] = false;
    subquery_settings[Setting::implicit_table_at_top_level] = "";
    subquery_context->setSettings(subquery_settings);

    auto subquery_options = options.subquery();

    ASTPtr query;
    if (table || function)
    {
        /// create ASTSelectQuery for "SELECT * FROM table" as if written by hand
        const auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
        query = select_with_union_query;

        select_with_union_query->list_of_selects = make_intrusive<ASTExpressionList>();

        const auto select_query = make_intrusive<ASTSelectQuery>();
        select_with_union_query->list_of_selects->children.push_back(select_query);

        select_query->setExpression(ASTSelectQuery::Expression::SELECT, make_intrusive<ASTExpressionList>());
        const auto select_expression_list = select_query->select();

        NamesAndTypesList columns;
        /// get columns list for target table
        if (function)
        {
            auto query_context = context->getQueryContext();
            const auto & storage = query_context->executeTableFunction(table_expression);
            auto metadata_snapshot = storage->getInMemoryMetadataPtr(query_context, false);
            columns = metadata_snapshot->getColumns().getOrdinary();
            select_query->addTableFunction(*const_cast<ASTPtr *>(&table_expression)); // XXX: const_cast should be avoided!
        }
        else
        {
            auto table_id = context->resolveStorageIDCheckingAccess(table_expression, Context::ResolveAll, AccessType::SELECT);
            const auto & storage = DatabaseCatalog::instance().getTable(table_id, context);
            auto metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
            columns = metadata_snapshot->getColumns().getOrdinary();
            select_query->replaceDatabaseAndTable(table_id);
        }

        select_expression_list->children.reserve(std::max<size_t>(columns.size(), 1));
        /// manually substitute column names in place of asterisk
        for (const auto & column : columns)
            select_expression_list->children.emplace_back(make_intrusive<ASTIdentifier>(column.name));
        /// A storage without ordinary columns, such as a parameterized view, is read as a single constant column,
        /// as `buildQueryToReadColumnsFromTableExpression` does, so that `x IN table` keeps one column of the set.
        if (select_expression_list->children.empty())
            select_expression_list->children.emplace_back(make_intrusive<ASTLiteral>(Field(static_cast<UInt64>(1))));
    }
    else
    {
        query = subquery->children.at(0);
        subquery_options.removeDuplicates();
    }

    return PreparedSubquery{std::move(query), std::move(subquery_context), std::move(subquery_options)};
}

}

std::shared_ptr<InterpreterSelectWithUnionQuery> interpretSubquery(
    const ASTPtr & table_expression, ContextPtr context, size_t subquery_depth, const Names & required_source_columns)
{
    auto subquery_options = SelectQueryOptions(QueryProcessingStage::Complete, subquery_depth);
    return interpretSubquery(table_expression, context, required_source_columns, subquery_options);
}

std::shared_ptr<InterpreterSelectWithUnionQuery> interpretSubquery(
    const ASTPtr & table_expression, ContextPtr context, const Names & required_source_columns, const SelectQueryOptions & options)
{
    auto prepared = prepareSubquery(table_expression, context, options);
    return std::make_shared<InterpreterSelectWithUnionQuery>(
        prepared.query, prepared.context, prepared.options, required_source_columns);
}

std::shared_ptr<InterpreterSelectQueryAnalyzer> interpretSubqueryWithAnalyzer(
    const ASTPtr & table_expression, ContextPtr context, size_t subquery_depth, const Names & required_source_columns)
{
    auto prepared = prepareSubquery(
        table_expression, context, SelectQueryOptions(QueryProcessingStage::Complete, subquery_depth));
    /// The analyzer plans this subquery as a query of its own, so it would read it with parallel replicas,
    /// which the interpreter never did for a subquery - including one built by a background merge for a `TTL`
    /// expression, whose context carries the settings of the default profile.
    prepared.context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));
    /// The context of an `INSERT` carries the insertion table, and the analyzer would take the structure of a table
    /// function in the subquery from it. `QueryAnalyzer` reads this setting from the scope context only, so the query
    /// context - shared with the rest of the `INSERT` - is left alone, as `evaluateScalarSubqueryIfNeeded` does.
    prepared.context->setSetting("use_structure_from_insertion_table_in_table_functions", Field(0));
    /// A standalone expression - a `CHECK` constraint, a `TTL` expression, a row policy - may be analysed with
    /// a context that never went through `makeQueryContext` and so carries a zero client version, which a read
    /// from a `Distributed` table refuses to send. The plan keeps this context, so fill it here,
    /// as `ExecuteScalarSubqueriesVisitor` does.
    prepared.context->setInitiatorVersionIfUnset();
    /// The analyzer re-applies the subquery's own `SETTINGS` clause over this context, so strip the settings
    /// pinned above from it as well. The AST belongs to the analysed statement, whose text is persisted,
    /// so strip a clone.
    static constexpr std::array pinned_settings{
        std::string_view{"allow_experimental_parallel_reading_from_replicas"},
        std::string_view{"enable_parallel_replicas"},
        std::string_view{"use_structure_from_insertion_table_in_table_functions"},
    };
    ASTPtr query = prepared.query->clone();
    removeSettingsFromQuery(query, pinned_settings);
    /// The plan is extracted before anything else could add the materialization of the subquery's
    /// `MATERIALIZED` CTEs, so it has to carry it; `collectMaterializedCTEs` returns nothing for subquery
    /// options unless materialization is forced.
    prepared.options.forceMaterializeCTE();
    /// Under a materialized view the source table is read from the inserted block, as the interpreter did by
    /// resolving it through the context; the analyzer substitutes it only when given the storage explicitly.
    return std::make_shared<InterpreterSelectQueryAnalyzer>(
        query, prepared.context, prepared.options,
        prepared.context->isViewInnerQuery() ? nullptr : prepared.context->getViewSource(), required_source_columns);
}

}
