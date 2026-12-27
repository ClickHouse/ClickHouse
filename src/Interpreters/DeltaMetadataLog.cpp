#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DeltaMetadataLog.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Processors/LimitTransform.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromSystemNumbersStep.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <base/Decimal.h>
#include <Common/DateLUTImpl.h>
#include <Common/typeid_cast.h>
#include <Common/ErrnoException.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <DataTypes/DataTypeLowCardinality.h>

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_CLOCK_GETTIME;
extern const int BAD_ARGUMENTS;
}

namespace Setting
{
extern const SettingsBool delta_lake_log_metadata;
}

namespace
{

const DataTypePtr rowType = makeNullable(make_intrusive<DataTypeUInt64>());

}

ColumnsDescription DeltaMetadataLogElement::getColumnsDescription()
{
    return ColumnsDescription{
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the entry."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Event time."},
        {"query_id", make_intrusive<DataTypeString>(), "Query id."},
        {"table_path", make_intrusive<DataTypeString>(), "Table path."},
        {"file_path", make_intrusive<DataTypeString>(), "File path."},
        {"content", make_intrusive<DataTypeString>(), "Content in a JSON format."}};
}

void DeltaMetadataLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t column_index = 0;
    columns[column_index]->insert(getFQDNOrHostName());
    ++column_index;
    columns[column_index]->insert(VERSION_STRING);
    ++column_index;
    columns[column_index]->insert(SYSTEM_PROCESSOR);
    ++column_index;
    columns[column_index]->insert(DateLUT::instance().toDayNum(current_time).toUnderType());
    ++column_index;
    columns[column_index]->insert(current_time);
    ++column_index;
    columns[column_index]->insert(query_id);
    ++column_index;
    columns[column_index]->insert(table_path);
    ++column_index;
    columns[column_index]->insert(file_path);
    ++column_index;
    columns[column_index]->insert(metadata_content);
    ++column_index;
}

void insertDeltaRowToLogTable(
    const ContextPtr & local_context,
    String row,
    const String & table_path,
    const String & file_path)
{
    if (!local_context->getSettingsRef()[Setting::delta_lake_log_metadata].value)
        return;

    timespec spec{};
    if (clock_gettime(CLOCK_REALTIME, &spec))
        throw ErrnoException(ErrorCodes::CANNOT_CLOCK_GETTIME, "Cannot clock_gettime");

    auto delta_lake_metadata_log = Context::getGlobalContextInstance()->getDeltaMetadataLog();
    if (!delta_lake_metadata_log)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Delta metadata log table is not configured");
    delta_lake_metadata_log->add([&](DB::DeltaMetadataLogElement & element)
    {
        element = DB::DeltaMetadataLogElement{
            .current_time = spec.tv_sec,
            .query_id = local_context->getCurrentQueryId(),
            .table_path = table_path,
            .file_path = file_path,
            .metadata_content = row};
    });
}
}
