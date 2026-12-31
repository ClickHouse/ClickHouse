#include <Interpreters/Streaming/Utils.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/StorageID.h>
#include <Storages/IStorage.h>

#include <set>
#include <utility>

#include <Parsers/IAST.h>

#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/TableNode.h>

#include <Planner/CollectTableExpressionData.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>

#include <Storages/StorageDummy.h>
#include <Storages/StorageSnapshot.h>

#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>

#include <DataTypes/DataTypeDateTime64.h>

namespace DB
{

namespace
{

bool queryReadsStreamImpl(
    const IAST & ast,
    const ContextPtr & context,
    const String & current_database,
    std::set<std::pair<String, String>> & visited_views)
{
    if (const auto * table_expression = ast.as<ASTTableExpression>())
    {
        if (table_expression->stream_settings)
            return true;

        if (table_expression->database_and_table_name)
        {
            if (const auto * table_identifier = table_expression->database_and_table_name->as<ASTTableIdentifier>())
            {
                String database = table_identifier->getDatabaseName();
                if (database.empty())
                    database = current_database;
                const String table = table_identifier->getTableName();

                /// Only a plain view hides its query from the reader: a materialized view is read
                /// through its target table, so a stream in its own query does not reach the reader.
                if (!database.empty() && visited_views.emplace(database, table).second)
                {
                    if (auto storage = DatabaseCatalog::instance().tryGetTable(StorageID(database, table), context);
                        storage && storage->getName() == "View")
                    {
                        if (auto metadata = storage->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/false);
                            metadata && metadata->getSelectQuery().select_query
                            && queryReadsStreamImpl(*metadata->getSelectQuery().select_query, context, database, visited_views))
                            return true;
                    }
                }
            }
        }
    }

    for (const auto & child : ast.children)
        if (queryReadsStreamImpl(*child, context, current_database, visited_views))
            return true;

    return false;
}

}

bool queryReadsStream(const ASTPtr & ast, const ContextPtr & context, const String & current_database)
{
    if (!ast)
        return false;

    std::set<std::pair<String, String>> visited_views;
    return queryReadsStreamImpl(*ast, context, current_database, visited_views);
}

bool isIdleExpired(
    const std::chrono::steady_clock::time_point & now,
    const std::chrono::steady_clock::time_point & last_active,
    const TimeSettingsPtr & time_settings)
{
    if (!time_settings->idle_timeout)
        return false;

    return now > last_active + *time_settings->idle_timeout;
}

ActionsDAG buildWatermarkActionsDAG(
    const ASTPtr & watermark_expression,
    const Block & header,
    const ContextPtr & context)
{
    chassert(watermark_expression);

    auto execution_context = Context::createCopy(context);
    auto dummy_storage = std::make_shared<StorageDummy>(StorageID{"dummy", "dummy"}, ColumnsDescription(header.getNamesAndTypesList()));
    auto fake_table = std::make_shared<TableNode>(std::move(dummy_storage), execution_context);

    auto expression = buildQueryTree(watermark_expression->clone(), execution_context);
    QueryAnalyzer(/*only_analyze=*/true).resolve(expression, fake_table, execution_context);

    auto planner_context = std::make_shared<PlannerContext>(
        execution_context,
        std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{}),
        SelectQueryOptions{});
    collectSetsAndSourceColumns(expression, planner_context, /*keep_alias_columns=*/false);

    auto [dag, _] = buildActionsDAGFromExpressionNode(expression, header.getColumnsWithTypeAndName(), planner_context, {});
    dag.removeUnusedActions();
    return std::move(dag);
}

Names collectWatermarkSourceColumns(
    const ASTPtr & watermark_expression,
    const NamesAndTypesList & available_columns,
    const ContextPtr & context)
{
    Block header;
    for (const auto & column : available_columns)
        header.insert({column.type->createColumn(), column.type, column.name});

    return buildWatermarkActionsDAG(watermark_expression, header, context).getRequiredColumnsNames();
}

DataTypePtr tryGetTimeAttributeType(const StreamSettings & stream_settings, const StorageSnapshotPtr & storage_snapshot)
{
    if (isProcessingTimeStream(stream_settings))
        return make_intrusive<DataTypeDateTime64>(3);

    if (isEventTimeStream(stream_settings))
        if (const auto column = storage_snapshot->tryGetColumn(GetColumnsOptions::AllPhysical, stream_settings.time->event_time_column))
            return column->type;

    return nullptr;
}

}
