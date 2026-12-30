#include <Interpreters/BlobStorageLog.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>

#include <Common/DateLUTImpl.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeDate.h>

#include <Interpreters/Context.h>

#include <Storages/IStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{

ColumnsDescription BlobStorageLogElement::getColumnsDescription()
{
    auto event_enum_type = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values{
            {"Upload", static_cast<Int8>(EventType::Upload)},
            {"Delete", static_cast<Int8>(EventType::Delete)},
            {"MultiPartUploadCreate", static_cast<Int8>(EventType::MultiPartUploadCreate)},
            {"MultiPartUploadWrite", static_cast<Int8>(EventType::MultiPartUploadWrite)},
            {"MultiPartUploadComplete", static_cast<Int8>(EventType::MultiPartUploadComplete)},
            {"MultiPartUploadAbort", static_cast<Int8>(EventType::MultiPartUploadAbort)},
            {"Read", static_cast<Int8>(EventType::Read)},
            {"Copy", static_cast<Int8>(EventType::Copy)},
        });

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the event."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Time of the event."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Time of the event with microseconds precision."},

        {"event_type", event_enum_type, "Type of the event. Possible values: 'Upload', 'Delete', 'MultiPartUploadCreate', 'MultiPartUploadWrite', 'MultiPartUploadComplete', 'MultiPartUploadAbort', 'Read', 'Copy'"},

        {"query_id", make_intrusive<DataTypeString>(), "Identifier of the query associated with the event, if any."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "Identifier of the thread performing the operation."},
        {"thread_name", make_intrusive<DataTypeString>(), "Name of the thread performing the operation."},

        {"disk_name", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Name of the associated disk."},
        {"bucket", make_intrusive<DataTypeString>(), "Name of the bucket."},
        {"remote_path", make_intrusive<DataTypeString>(), "Path to the remote resource."},
        {"local_path", make_intrusive<DataTypeString>(), "Path to the metadata file on the local system, which references the remote resource."},
        {"source_bucket", make_intrusive<DataTypeString>(), "Name of the bucket the object was copied from, for the 'Copy' event. Empty for other events."},
        {"source_remote_path", make_intrusive<DataTypeString>(), "Path to the object the data was copied from, for the 'Copy' event. Empty for other events."},
        {"data_size", make_intrusive<DataTypeUInt64>(), "Size of the data involved in the operation. 0 if the size is not known, for example for some `Delete` events."},
        {"elapsed_microseconds", make_intrusive<DataTypeUInt64>(), "Elapsed time for the operation, in microseconds."},

        {"connection_id", make_intrusive<DataTypeUInt64>(), "Identifier of the HTTP connection that carried the operation, unique within the server process. Group by this to follow one connection: the OS recycles ports and socket inodes as soon as a socket closes, so those cannot tell consecutive connections apart. 0 if no single HTTP request can be attributed to this row: the operation used no HTTP connection; it used more than one - a retried write is logged as a single row whose elapsed time covers all of its attempts, and no single connection describes it; or it shared one request with other rows - a batched delete writes one `Delete` row per object and attributes the connection to the first of them only. All `connection_*` columns are meaningful only when `connection_id` is not 0; otherwise they are all 0."},
        {"connection_local_port", make_intrusive<DataTypeUInt16>(), "Local TCP port of that connection. Unique only among sockets open at the same moment; use it to join against a packet capture or a /proc/net/tcp row taken at the time."},
        {"connection_socket_inode", make_intrusive<DataTypeUInt64>(), "Socket inode of that connection, as reported by fstat. Same caveat as the port: unique only while the socket is open. 0 if the OS exposes no inode for sockets, as on macOS."},
        {"connection_requests", make_intrusive<DataTypeUInt32>(), "Number of requests the connection had already sent before this one. 0 means this was its first request, provided `connection_id` is not 0."},
        {"connection_age_microseconds", make_intrusive<DataTypeUInt64>(), "Time since the connection's TCP socket was established. Reset by every reconnect, so it measures the life of the socket rather than of the session object."},
        {"connection_idle_microseconds", make_intrusive<DataTypeUInt64>(), "Time the connection sat idle in the pool before being handed out for this operation. 0 on a connection's first request, and also when `connection_id` is 0."},

        {"error_code", make_intrusive<DataTypeInt32>(), "Error code of the operation. 0 if there was no error."},
        {"error", make_intrusive<DataTypeString>(), "Error message associated with the event, if any."},
    };
}

void BlobStorageLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    auto event_time_seconds = timeInSeconds(event_time);
    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time_seconds).toUnderType());
    ++i;
    columns[i]->insert(event_time_seconds);
    ++i;
    columns[i]->insert(Decimal64(timeInMicroseconds(event_time)));
    ++i;
    columns[i]->insert(static_cast<Int8>(event_type));
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(thread_id);
    ++i;
    columns[i]->insert(toString(thread_name));
    ++i;
    columns[i]->insert(disk_name);
    ++i;
    columns[i]->insert(bucket);
    ++i;
    columns[i]->insert(remote_path);
    ++i;
    columns[i]->insert(local_path);
    ++i;
    columns[i]->insert(source_bucket);
    ++i;
    columns[i]->insert(source_remote_path);
    ++i;
    columns[i]->insert(data_size);
    ++i;
    columns[i]->insert(elapsed_microseconds);
    ++i;
    columns[i]->insert(connection_id);
    ++i;
    columns[i]->insert(connection_local_port);
    ++i;
    columns[i]->insert(connection_socket_inode);
    ++i;
    columns[i]->insert(connection_requests);
    ++i;
    columns[i]->insert(connection_age_microseconds);
    ++i;
    columns[i]->insert(connection_idle_microseconds);
    ++i;
    columns[i]->insert(error_code);
    ++i;
    columns[i]->insert(error_message);
    ++i;
}

void BlobStorageLog::addSettingsForQuery(ContextMutablePtr & mutable_context, IAST::QueryKind query_kind) const
{
    SystemLog<BlobStorageLogElement>::addSettingsForQuery(mutable_context, query_kind);

    if (query_kind == IAST::QueryKind::Insert)
    {
        mutable_context->setSetting("enable_blob_storage_log", false);
        mutable_context->setSetting("enable_blob_storage_log_for_read_operations", false);
    }
}

static std::string_view normalizePath(std::string_view path)
{
    if (path.starts_with("./"))
        path.remove_prefix(2);
    if (path.ends_with("/"))
        path.remove_suffix(1);
    return path;
}

void BlobStorageLog::prepareTable()
{
    SystemLog<BlobStorageLogElement>::prepareTable();
    if (auto merge_tree_table = castStorage<MergeTreeData>(getStorage(), DeferredTable::Skip))
    {
        std::unique_lock lock{prepare_mutex};
        const auto & relative_data_path = merge_tree_table->getRelativeDataPath();
        prefix_to_ignore = normalizePath(relative_data_path);
        LOG_DEBUG(log, "Will ignore blobs with prefix {}", prefix_to_ignore);
    }
}

}
