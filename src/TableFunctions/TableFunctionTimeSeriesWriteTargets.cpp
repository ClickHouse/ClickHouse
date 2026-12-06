#include <TableFunctions/TableFunctionTimeSeriesWriteTargets.h>

#include <Access/ContextAccess.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StorageValues.h>
#include <Storages/TimeSeries/TimeSeriesSink.h>
#include <Storages/checkAndGetLiteralArgument.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNEXPECTED_TABLE_ENGINE;
}

namespace
{

ColumnsDescription targetStructure()
{
    return ColumnsDescription{
        {"target_database", std::make_shared<DataTypeString>()},
        {"target_table", std::make_shared<DataTypeString>()},
        {"target_columns", std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>())},
        {"granted", std::make_shared<DataTypeUInt8>()},
    };
}

}


void TableFunctionTimeSeriesWriteTargets::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto & args_func = ast_function->as<ASTFunction &>();
    if (!args_func.arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments.", name);

    auto & args = args_func.arguments->children;
    if (args.size() < 2)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Table function '{}' requires at least two arguments: {}([database, ]time_series_table[, column, ...])",
            name, name);

    for (auto & arg : args)
        arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

    storage_id.database_name = checkAndGetLiteralArgument<String>(args[0], "database_name");
    storage_id.table_name = checkAndGetLiteralArgument<String>(args[1], "table_name");
    for (size_t i = 2; i != args.size(); ++i)
        insert_columns.push_back(checkAndGetLiteralArgument<String>(args[i], "column"));

    storage_id = context->resolveStorageID(storage_id);

    /// The INSERT this function describes asks for exactly these grants, so asking for more would deny a write
    /// the shard's own INSERT accepts, and asking for less would allow one that INSERT denies.
    if (insert_columns.empty())
        context->checkAccess(AccessType::INSERT, storage_id);
    else
        context->checkAccess(AccessType::INSERT, storage_id, insert_columns);
}


ColumnsDescription TableFunctionTimeSeriesWriteTargets::getActualTableStructure(ContextPtr /*context*/, bool /*is_insert_query*/) const
{
    return targetStructure();
}


StoragePtr TableFunctionTimeSeriesWriteTargets::executeImpl(
    const ASTPtr & /*ast_function*/,
    ContextPtr context,
    const std::string & table_name,
    ColumnsDescription /*cached_columns*/,
    bool /*is_insert_query*/) const
{
    const auto table = DatabaseCatalog::instance().getTable(storage_id, context);
    const auto * time_series = typeid_cast<const StorageTimeSeries *>(table.get());
    if (!time_series)
        throw Exception(
            ErrorCodes::UNEXPECTED_TABLE_ENGINE,
            "Table function '{}' requires a TimeSeries table, but {} is not one",
            name, storage_id.getNameForLogs());

    const auto access = context->getAccess();

    auto target_databases = ColumnString::create();
    auto target_tables = ColumnString::create();
    auto target_columns = ColumnArray::create(ColumnString::create());
    auto granted = ColumnUInt8::create();

    /// The same targets the sink's own INSERT writes, in the order it writes them, so the first refused row
    /// here is the first target the shard's INSERT would meet.
    for (const auto & [target_id, target_names] : TimeSeriesSink::getTargetInserts(*time_series, insert_columns, context))
    {
        target_databases->insert(target_id.database_name);
        target_tables->insert(target_id.table_name);
        for (const auto & column : target_names)
            assert_cast<ColumnString &>(target_columns->getData()).insert(column);
        target_columns->getOffsets().push_back(target_columns->getData().size());
        const bool is_granted = access->isGranted(
            AccessType::INSERT, target_id.database_name, target_id.table_name, target_names);
        granted->insert(is_granted ? UInt8{1} : UInt8{0});
    }

    Block res;
    res.insert(ColumnWithTypeAndName{
        std::move(target_databases), std::make_shared<DataTypeString>(), "target_database"});
    res.insert(ColumnWithTypeAndName{
        std::move(target_tables), std::make_shared<DataTypeString>(), "target_table"});
    res.insert(ColumnWithTypeAndName{
        std::move(target_columns),
        std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()),
        "target_columns"});
    res.insert(ColumnWithTypeAndName{std::move(granted), std::make_shared<DataTypeUInt8>(), "granted"});

    return std::make_shared<StorageValues>(StorageID(getDatabaseName(), table_name), targetStructure(), res);
}

}
