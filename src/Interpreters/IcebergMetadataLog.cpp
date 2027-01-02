#include <Access/ContextAccess.h>
#include <Core/Settings.h>
#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/IcebergMetadataLog.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Common/DateLUTImpl.h>
#include <Common/ErrnoException.h>
#include <Common/maskURIPassword.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <DataTypes/DataTypeLowCardinality.h>

namespace DB
{

namespace Setting
{
extern const SettingsIcebergMetadataLogLevel iceberg_metadata_log_level;
}

namespace ErrorCodes
{
extern const int CANNOT_CLOCK_GETTIME;
extern const int BAD_ARGUMENTS;
}

namespace
{

const DataTypePtr rowType = makeNullable(make_intrusive<DataTypeUInt64>());

auto iceberg_pruning_status_datatype = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
    {"NotPruned", static_cast<Int8>(Iceberg::PruningReturnStatus::NOT_PRUNED)},
    {"PartitionPruned", static_cast<Int8>(Iceberg::PruningReturnStatus::PARTITION_PRUNED)},
    {"MinMaxIndexPruned", static_cast<Int8>(Iceberg::PruningReturnStatus::MIN_MAX_INDEX_PRUNED)}});

const DataTypePtr iceberg_pruning_status_datatype_nullable = makeNullable(iceberg_pruning_status_datatype);
}

ColumnsDescription IcebergMetadataLogElement::getColumnsDescription()
{
    auto iceberg_metadata_log_entry_datatype = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
        {"None", static_cast<Int8>(IcebergMetadataLogLevel::None)},
        {"Metadata", static_cast<Int8>(IcebergMetadataLogLevel::Metadata)},
        {"ManifestListMetadata", static_cast<Int8>(IcebergMetadataLogLevel::ManifestListMetadata)},
        {"ManifestListEntry", static_cast<Int8>(IcebergMetadataLogLevel::ManifestListEntry)},
        {"ManifestFileMetadata", static_cast<Int8>(IcebergMetadataLogLevel::ManifestFileMetadata)},
        {"ManifestFileEntry", static_cast<Int8>(IcebergMetadataLogLevel::ManifestFileEntry)}});

    return ColumnsDescription{
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the entry."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Event time."},
        {"query_id", make_intrusive<DataTypeString>(), "Query id."},
        {"content_type", std::move(iceberg_metadata_log_entry_datatype), "Content type."},
        {"table_path", make_intrusive<DataTypeString>(), "Table path."},
        {"file_path", make_intrusive<DataTypeString>(), "File path."},
        {"content", make_intrusive<DataTypeString>(), "Content in a JSON format (json file content, avro metadata or avro entry)."},
        {"row_in_file", rowType, "Row in file."},
        {"pruning_status", iceberg_pruning_status_datatype_nullable, "Status of partition pruning or min-max index pruning for the file."}};
}

void IcebergMetadataLogElement::appendToBlock(MutableColumns & columns) const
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
    columns[column_index]->insert(content_type);
    ++column_index;
    columns[column_index]->insert(table_path);
    ++column_index;
    columns[column_index]->insert(file_path);
    ++column_index;
    columns[column_index]->insert(metadata_content);
    ++column_index;
    columns[column_index]->insert(row_in_file ? *row_in_file : rowType->getDefault());
    ++column_index;
    columns[column_index]->insert(pruning_status ? *pruning_status : iceberg_pruning_status_datatype_nullable->getDefault());
    ++column_index;
}

IcebergMetadataLogLevel getIcebergMetadataLogLevel(const ContextPtr & local_context)
{
    return local_context->getSettingsRef()[Setting::iceberg_metadata_log_level].value;
}

void insertRowToLogTableImpl(
    const ContextPtr & local_context,
    String row,
    IcebergMetadataLogLevel row_log_level,
    const String & table_path,
    const Iceberg::IcebergPathFromMetadata & file_path,
    std::optional<UInt64> row_in_file,
    std::optional<Iceberg::PruningReturnStatus> pruning_status)
{
    timespec spec{};
    if (clock_gettime(CLOCK_REALTIME, &spec))
        throw ErrnoException(ErrorCodes::CANNOT_CLOCK_GETTIME, "Cannot clock_gettime");

    auto iceberg_metadata_log = Context::getGlobalContextInstance()->getIcebergMetadataLog();

    if (!iceberg_metadata_log)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg metadata log table is not configured");
    }

    String masked_file_path = file_path.serialize();
    maskURICredentials(masked_file_path);

    String normalized_table_path = table_path;
    while (normalized_table_path.size() > 1 && normalized_table_path.back() == '/')
        normalized_table_path.pop_back();

    iceberg_metadata_log->add([&](DB::IcebergMetadataLogElement & element)
    {
        element = DB::IcebergMetadataLogElement{
            .current_time = spec.tv_sec,
            .query_id = local_context->getCurrentQueryId(),
            .content_type = row_log_level,
            .table_path = normalized_table_path,
            .file_path = masked_file_path,
            .metadata_content = row,
            .row_in_file = row_in_file,
            .pruning_status = pruning_status};
    });
}
}
