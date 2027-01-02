#include <Storages/StorageTimeSeriesFindMetricFamilies.h>

#include <Common/logger_useful.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>


namespace DB
{

namespace
{
    /// The alias of the metric families table in the query made by makeSelectQuery().
    constexpr const char * metric_families_table_alias = "metric_families";

    /// Makes the query reading the metric families table:
    /// SELECT DISTINCT CAST(ifNull(toString(metric_family), ''), 'String') AS metric_family, ... AS type, ... AS unit, ... AS help
    /// FROM timeSeriesMetricFamilies('database', 'table') AS metric_families [WHERE metric_family = '...']
    /// The column with the name of a metric family is named `metric_family_column_name` in the table.
    /// The table is read with the table function `timeSeriesMetricFamilies`, so the access rights are checked the same way.
    ASTPtr makeSelectQuery(
        const StorageID & time_series_storage_id, const String & metric_family_column_name, const std::optional<String> & metric_family)
    {
        /// The columns of the table are qualified, because an alias of the SELECT list has the name of a column of the table.
        auto table_column = [&](const String & column_name) -> ASTPtr
        {
            return make_intrusive<ASTIdentifier>(std::vector<String>{metric_families_table_alias, column_name});
        };

        /// The metric families table can declare its columns as String, LowCardinality(String) or Nullable(String).
        auto plain_string_column = [&](const String & column_name, const String & alias) -> ASTPtr
        {
            auto not_null = makeASTFunction("ifNull", makeASTFunction("toString", table_column(column_name)), make_intrusive<ASTLiteral>(String{}));
            auto plain_string = makeASTFunction("CAST", std::move(not_null), make_intrusive<ASTLiteral>(String{"String"}));
            plain_string->setAlias(alias);
            return plain_string;
        };

        auto select_list = make_intrusive<ASTExpressionList>();
        select_list->children.push_back(plain_string_column(metric_family_column_name, TimeSeriesColumnNames::MetricFamily));
        select_list->children.push_back(plain_string_column(TimeSeriesColumnNames::Type, TimeSeriesColumnNames::Type));
        select_list->children.push_back(plain_string_column(TimeSeriesColumnNames::Unit, TimeSeriesColumnNames::Unit));
        select_list->children.push_back(plain_string_column(TimeSeriesColumnNames::Help, TimeSeriesColumnNames::Help));

        auto table_function = makeASTFunction(
            "timeSeriesMetricFamilies",
            make_intrusive<ASTLiteral>(time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(time_series_storage_id.getTableName()));
        table_function->setAlias(metric_families_table_alias);

        auto table_expression = make_intrusive<ASTTableExpression>();
        table_expression->table_function = std::move(table_function);
        table_expression->children.push_back(table_expression->table_function);

        auto tables_element = make_intrusive<ASTTablesInSelectQueryElement>();
        tables_element->table_expression = table_expression;
        tables_element->children.push_back(tables_element->table_expression);

        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        tables->children.push_back(std::move(tables_element));

        auto select_query = make_intrusive<ASTSelectQuery>();
        select_query->distinct = true;
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list));
        select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

        /// The stored column is compared, so the primary key of the metric families table is used.
        if (metric_family)
            select_query->setExpression(
                ASTSelectQuery::Expression::WHERE,
                makeASTFunction("equals", table_column(metric_family_column_name), make_intrusive<ASTLiteral>(*metric_family)));

        auto list_of_selects = make_intrusive<ASTExpressionList>();
        list_of_selects->children.push_back(std::move(select_query));

        auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
        select_with_union_query->union_mode = SelectUnionMode::UNION_DEFAULT;
        select_with_union_query->children.push_back(std::move(list_of_selects));
        select_with_union_query->list_of_selects = select_with_union_query->children.back();
        return select_with_union_query;
    }
}


ColumnsDescription StorageTimeSeriesFindMetricFamilies::getColumnsDescription()
{
    return ColumnsDescription({
        {TimeSeriesColumnNames::MetricFamily, make_intrusive<DataTypeString>()},
        {TimeSeriesColumnNames::Type, make_intrusive<DataTypeString>()},
        {TimeSeriesColumnNames::Unit, make_intrusive<DataTypeString>()},
        {TimeSeriesColumnNames::Help, make_intrusive<DataTypeString>()},
    });
}


StorageTimeSeriesFindMetricFamilies::StorageTimeSeriesFindMetricFamilies(const StorageID & table_id_, const Configuration & config_)
    : StorageWithCommonVirtualColumns{table_id_}
    , config(config_)
    , log(getLogger("StorageTimeSeriesFindMetricFamilies"))
{
    VirtualColumnsDescription virtuals;
    virtuals.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    virtuals.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(getColumnsDescription());
    storage_metadata.setVirtuals(std::move(virtuals));
    setInMemoryMetadata(storage_metadata);
}


void StorageTimeSeriesFindMetricFamilies::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & /* storage_snapshot */,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(config.time_series_storage_id, context));

    auto select_query = makeSelectQuery(
        config.time_series_storage_id, TimeSeriesColumnNames::getInnerMetricFamily(time_series_storage->getVersion()), config.metric_family);

    LOG_DEBUG(log, "Will execute query:\n{}", select_query->formatForLogging());

    auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);

    InterpreterSelectQueryAnalyzer interpreter(select_query, context, options, column_names);
    interpreter.addStorageLimits(*query_info.storage_limits);
    query_plan = std::move(interpreter).extractQueryPlan();
}

}
