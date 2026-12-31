#include <Storages/StorageTimeSeriesFindMetricFamilies.h>

#include <Access/Common/AccessFlags.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Core/QualifiedTableName.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Interpreters/evaluateConstantExpression.h>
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
#include <Storages/checkAndGetLiteralArgument.h>

#include <algorithm>
#include <array>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


namespace
{
    constexpr std::string_view function_name = "timeSeriesFindMetricFamilies";

    String getStringConstArgument(const ASTPtr & arg, const ContextPtr & context, const String & arg_name)
    {
        return checkAndGetLiteralArgument<String>(evaluateConstantExpressionAsLiteral(arg, context), arg_name);
    }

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


StorageTimeSeriesFindMetricFamilies::Configuration StorageTimeSeriesFindMetricFamilies::getConfiguration(ASTs & args, const ContextPtr & context)
{
    /// Every argument can be given by name (`name = value`). The positional arguments get the names of their positions,
    /// so the values of the arguments are read by name only.
    static constexpr std::array<std::string_view, 3> argument_names = {"database", "table", "metric_family"};

    MapWithMemoryTracking<String, ASTPtr> named_args;
    auto add_named_arg = [&](const String & name, const ASTPtr & value)
    {
        if (std::ranges::find(argument_names, std::string_view{name}) == argument_names.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has no argument '{}'", function_name, name);
        if (!named_args.emplace(name, value).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the argument '{}' given more than once",
                            function_name, name);
    };

    /// The positional arguments go first, the named arguments follow them.
    ASTs positional_args;
    for (const auto & arg : args)
    {
        if (const auto * equals = arg->as<ASTFunction>();
            equals && (equals->name == "equals") && equals->arguments && equals->arguments->children.size() == 2
            && equals->arguments->children[0]->as<ASTIdentifier>())
        {
            add_named_arg(equals->arguments->children[0]->as<ASTIdentifier>()->name(), equals->arguments->children[1]);
            continue;
        }
        if (!named_args.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the positional argument {} after a named argument",
                            function_name, arg->formatForErrorMessage());
        positional_args.push_back(arg);
    }

    /// The positional arguments are `table` or `database, table`.
    switch (positional_args.size())
    {
        case 0:
            break;
        case 1:
            add_named_arg("table", positional_args[0]);
            break;
        case 2:
            add_named_arg("database", positional_args[0]);
            add_named_arg("table", positional_args[1]);
            break;
        default:
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Table function '{}' requires the positional arguments to be 'table' or 'database, table', "
                            "got {} positional arguments",
                            function_name, positional_args.size());
    }

    /// Returns the value of an argument, or nullptr if the argument isn't given.
    auto find_named_arg = [&](const String & name) -> ASTPtr
    {
        auto it = named_args.find(name);
        return (it != named_args.end()) ? it->second : nullptr;
    };

    auto table_arg = find_named_arg("table");
    if (!table_arg)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Table function '{}' requires the argument 'table'", function_name);
    auto database_arg = find_named_arg("database");

    StorageID time_series_storage_id = StorageID::createEmpty();

    /// The table is an identifier `[mydb.]mytable` or a string '[mydb.]mytable'.
    if (const auto * id = table_arg->as<ASTIdentifier>())
    {
        if (auto table_id = id->createTable())
            time_series_storage_id = table_id->getTableId();
    }

    if (time_series_storage_id.empty())
    {
        auto table_name = getStringConstArgument(table_arg, context, "table");
        if (database_arg)
        {
            /// The database is given separately, so the table is a plain name and is not split at a dot.
            time_series_storage_id.table_name = table_name;
        }
        else
        {
            auto qualified_name = QualifiedTableName::tryParseFromString(table_name).value_or(QualifiedTableName{.database = {}, .table = table_name});
            time_series_storage_id.database_name = qualified_name.database;
            time_series_storage_id.table_name = qualified_name.table;
        }
    }

    if (database_arg)
    {
        if (!time_series_storage_id.database_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Table function '{}' has the database given both by the argument 'database' and in the argument 'table' ({})",
                            function_name, table_arg->formatForErrorMessage());
        time_series_storage_id.database_name = getStringConstArgument(database_arg, context, "database");
    }

    time_series_storage_id = context->resolveStorageIDCheckingAccess(time_series_storage_id, Context::ResolveAll, AccessType::SHOW_COLUMNS);
    /// Finding the target table reads the definition of the TimeSeries table, as `DESCRIBE TABLE` of it does. Checked before the table
    /// is looked up, so that an error tells nothing about a table without the grant.
    context->checkAccess(AccessType::SHOW_COLUMNS, time_series_storage_id);
    /// Throws if it's not a TimeSeries table.
    storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));

    std::optional<String> metric_family;
    if (auto metric_family_arg = find_named_arg("metric_family"))
        metric_family = getStringConstArgument(metric_family_arg, context, "metric_family");

    Configuration config;
    config.time_series_storage_id = std::move(time_series_storage_id);
    config.metric_family = std::move(metric_family);
    return config;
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
