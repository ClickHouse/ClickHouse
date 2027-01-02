#include <DataTypes/DataTypeString.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeFactory.h>
#include <Interpreters/ProcessList.h>
#include <Storages/System/StorageSystemProcesses.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Common/typeid_cast.h>
#include <Common/IPv6ToBinary.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnArray.h>

#include <Poco/Net/SocketAddress.h>


namespace DB
{

ColumnsDescription StorageSystemProcesses::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    auto description = ColumnsDescription
    {
        {"is_initial_query", make_intrusive<DataTypeUInt8>(), "Whether the query is initial. Possible values: 1 — an initial (top-level) query, 0 — a child query initiated by another query, including queries for distributed execution and internal subqueries."},

        {"user", make_intrusive<DataTypeString>(), "The user who made the query. Keep in mind that for distributed processing, queries are sent to remote servers under the default user. The field contains the username for a specific query, not for a query that this query initiated."},
        {"query_id", make_intrusive<DataTypeString>(), "Query ID, if defined."},
        {"address", DataTypeFactory::instance().get("IPv6"), "The IP address the query was made from. The same for distributed processing. To track where a distributed query was originally made from, look at system.processes on the query requestor server."},
        {"port", make_intrusive<DataTypeUInt16>(), "The client port the query was made from."},

        {"initial_user", make_intrusive<DataTypeString>(), "Name of the user who ran the initial query in the same query chain."},
        {"initial_query_id", make_intrusive<DataTypeString>(), "ID of the initial query in the same query chain."},
        {"initial_address", DataTypeFactory::instance().get("IPv6"), "IP address from which the initial query in the same query chain was launched."},
        {"initial_port", make_intrusive<DataTypeUInt16>(), "Client port from which the initial query in the same query chain was launched."},

        {"interface", getReportedClientInterfaceEnum(), "The interface which was used to send the query, as reported by the client. `Unknown` if the reported interface is not one this server recognizes."},
        {"tls_sni", make_intrusive<DataTypeString>(), "The server name that the client asked for in the Server Name Indication (SNI) extension of the TLS handshake. It shows which host name the client used to address the server. For a distributed query, it is the value of the initial query. Empty if the connection was not secure or the client sent no SNI."},
        {"tls_version", make_intrusive<DataTypeString>(), "The TLS protocol version negotiated on the connection that this server received the query through, for example `TLSv1.3`. Empty if the connection was not secure or did not come through the native TCP or HTTP interface. Unlike `tls_sni`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"tls_cipher", make_intrusive<DataTypeString>(), "The TLS cipher suite negotiated on the connection that this server received the query through, in the notation of OpenSSL, for example `TLS_AES_128_GCM_SHA256` for TLS 1.3 or `ECDHE-RSA-AES128-GCM-SHA256` for TLS 1.2. Empty if the connection was not secure or did not come through the native TCP or HTTP interface. Like `tls_version`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"tls_group", make_intrusive<DataTypeString>(), "The group used for the key exchange of the TLS handshake on the connection that this server received the query through, in the notation of OpenSSL, for example `X25519MLKEM768` or `secp384r1`. Empty if the connection was not secure, did not come through the native TCP or HTTP interface, or used a key exchange without a group, such as the RSA key exchange of TLS 1.2. Like `tls_version`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},

        {"os_user", make_intrusive<DataTypeString>(), "Operating system username who runs clickhouse-client."},
        {"client_hostname", make_intrusive<DataTypeString>(), "Hostname of the client machine where the clickhouse-client or another TCP client is run."},
        {"client_name", make_intrusive<DataTypeString>(), "The clickhouse-client or another TCP client name."},
        {"client_agent", low_cardinality_string, "The AI coding agent that invoked the client (e.g. `claude-code`, `cursor`), detected from environment variables. Empty if no agent was detected."},
        {"client_revision", make_intrusive<DataTypeUInt64>(), "Revision of the clickhouse-client or another TCP client."},
        {"client_version_major", make_intrusive<DataTypeUInt64>(), "Major version of the clickhouse-client or another TCP client."},
        {"client_version_minor", make_intrusive<DataTypeUInt64>(), "Minor version of the clickhouse-client or another TCP client."},
        {"client_version_patch", make_intrusive<DataTypeUInt64>(), "Patch component of the clickhouse-client or another TCP client version."},

        {"http_method", getClientHTTPMethodEnum(), "HTTP method that initiated the query. `UNKNOWN` if the query did not arrive over HTTP, or if the reported method is not one this server recognizes."},
        {"http_host", make_intrusive<DataTypeString>(), "HTTP header `Host` passed in the HTTP query. It shows which host name (and, possibly, port) the client used to address the server. Empty if the query did not arrive over HTTP."},
        {"http_user_agent", make_intrusive<DataTypeString>(), "HTTP header UserAgent passed in the HTTP query."},
        {"http_referer", make_intrusive<DataTypeString>(), "HTTP header Referer passed in the HTTP query (contains an absolute or partial address of the page making the query)."},
        {"forwarded_for", make_intrusive<DataTypeString>(), "HTTP header X-Forwarded-For passed in the HTTP query."},

        {"quota_key", make_intrusive<DataTypeString>(), "The quota key specified in the quotas setting (see keyed)."},
        {"distributed_depth", make_intrusive<DataTypeUInt64>(), "The number of times query was retransmitted between server nodes internally."},

        {"elapsed", make_intrusive<DataTypeFloat64>(), "The time in seconds since request execution started."},
        {"is_cancelled", make_intrusive<DataTypeUInt8>(), "Was query cancelled."},
        {"is_all_data_sent", make_intrusive<DataTypeUInt8>(), "Was all data sent to the client (in other words query had been finished on the server)."},
        {"read_rows", make_intrusive<DataTypeUInt64>(), "The number of rows read from the table. For distributed processing, on the requestor server, this is the total for all remote servers."},
        {"read_bytes", make_intrusive<DataTypeUInt64>(), "The number of uncompressed bytes read from the table. For distributed processing, on the requestor server, this is the total for all remote servers."},
        {"total_rows_approx", make_intrusive<DataTypeUInt64>(), "The approximation of the total number of rows that should be read. For distributed processing, on the requestor server, this is the total for all remote servers. It can be updated during request processing, when new sources to process become known."},
        {"total_bytes_approx", make_intrusive<DataTypeUInt64>(), "The approximation of the total size in bytes of the data that should be read, as it is stored (the size of the data files of a table in object storage). It is 0 unless a source of the query reports it: reads of Delta Lake tables do (see the setting `delta_lake_report_scan_totals_upfront`), and so do remote servers for distributed processing. Use it for the progress of a query when `total_rows_approx` is not known. It counts whole files while `read_bytes` counts only the data of the columns that are read, so compare it with `ProfileEvents['ObjectStorageFinishedObjectsBytes']`, the size of the files that the query has finished reading."},
        {"written_rows", make_intrusive<DataTypeUInt64>(), "The amount of rows written to the storage."},
        {"written_bytes", make_intrusive<DataTypeUInt64>(), "The amount of bytes written to the storage."},
        {"memory_usage", make_intrusive<DataTypeInt64>(), "Amount of RAM the query uses. It might not include some types of dedicated memory"},
        {"peak_memory_usage", make_intrusive<DataTypeInt64>(), "The current peak of memory usage."},
        {"spillable_memory_bytes", make_intrusive<DataTypeInt64>(), "The current spillable memory."},
        {"query", make_intrusive<DataTypeString>(), "The query text. For INSERT, it does not include the data to insert."},
        {"normalized_query_hash", make_intrusive<DataTypeUInt64>(), "A numeric hash value, such as it is identical for queries differ only by values of literals."},
        {"query_kind", make_intrusive<DataTypeString>(), "The type of the query - SELECT, INSERT, etc."},

        {"thread_ids", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "The list of identifiers of all threads which participated in this query."},
        {"peak_threads_usage", make_intrusive<DataTypeUInt64>(), "Maximum count of simultaneous threads executing the query."},
        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "ProfileEvents calculated for this query."},
        {"Settings", make_intrusive<DataTypeMap>(low_cardinality_string, low_cardinality_string), "The list of modified user-level settings."},

        {"current_database", make_intrusive<DataTypeString>(), "The name of the current database."},

        {"is_internal", make_intrusive<DataTypeUInt8>(), "Indicates whether it is an auxiliary query executed internally."},

        {"workload", make_intrusive<DataTypeString>(), "The workload of the query: the value of the `workload` setting."},
        {"admission_state", make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
                {"Admitted", static_cast<Int8>(AdmissionState::Admitted)},
                {"WaitingForQuerySlot", static_cast<Int8>(AdmissionState::WaitingForQuerySlot)},
                {"WaitingForMemoryReservation", static_cast<Int8>(AdmissionState::WaitingForMemoryReservation)}}),
            "Whether the query waits for workload admission before it starts: `WaitingForQuerySlot` for a slot of a `QUERY` resource, "
            "`WaitingForMemoryReservation` for memory of a `MEMORY RESERVATION` resource, otherwise `Admitted`. A waiting query can be "
            "cancelled with `KILL QUERY`."},
        {"admission_wait_microseconds", make_intrusive<DataTypeUInt64>(), "How long the query has waited for workload admission, in microseconds: so far while it waits, in total once it is admitted."},
    };

    description.setAliases({
        {"ProfileEvents.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())}, "mapKeys(ProfileEvents)"},
        {"ProfileEvents.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())}, "mapValues(ProfileEvents)"},
        {"Settings.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())}, "mapKeys(Settings)" },
        {"Settings.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())}, "mapValues(Settings)"}
    });

    return description;
}

void StorageSystemProcesses::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    ProcessList::Info info = context->getProcessList().getInfo(true, true, true);
    const bool show_secrets = canDisplaySecrets(context);

    for (const auto & process : info)
    {
        size_t i = 0;

        res_columns[i]->insert(process.client_info.query_kind == ClientInfo::QueryKind::INITIAL_QUERY);
        ++i;

        res_columns[i]->insert(process.client_info.current_user);
        ++i;
        res_columns[i]->insert(process.client_info.current_query_id);
        ++i;
        res_columns[i]->insertData(IPv6ToBinary(process.client_info.current_address->host()).data(), 16);
        ++i;
        res_columns[i]->insert(process.client_info.current_address->port());
        ++i;

        res_columns[i]->insert(process.client_info.initial_user);
        ++i;
        res_columns[i]->insert(process.client_info.initial_query_id);
        ++i;
        res_columns[i]->insertData(IPv6ToBinary(process.client_info.initial_address->host()).data(), 16);
        ++i;
        res_columns[i]->insert(process.client_info.initial_address->port());
        ++i;

        res_columns[i]->insert(reportedClientInterfaceEnumValue(process.client_info.interface));
        ++i;
        res_columns[i]->insert(process.client_info.tls_sni);
        ++i;
        res_columns[i]->insert(process.client_info.tls_version);
        ++i;
        res_columns[i]->insert(process.client_info.tls_cipher);
        ++i;
        res_columns[i]->insert(process.client_info.tls_group);
        ++i;

        res_columns[i]->insert(process.client_info.os_user);
        ++i;
        res_columns[i]->insert(process.client_info.getClientHostName());
        ++i;
        res_columns[i]->insert(process.client_info.client_name);
        ++i;
        res_columns[i]->insert(process.client_info.client_agent);
        ++i;
        res_columns[i]->insert(process.client_info.client_tcp_protocol_version);
        ++i;
        res_columns[i]->insert(process.client_info.client_version_major);
        ++i;
        res_columns[i]->insert(process.client_info.client_version_minor);
        ++i;
        res_columns[i]->insert(process.client_info.client_version_patch);
        ++i;

        res_columns[i]->insert(reportedClientHTTPMethodEnumValue(process.client_info.http_method));
        ++i;
        res_columns[i]->insert(process.client_info.http_host);
        ++i;
        res_columns[i]->insert(process.client_info.http_user_agent);
        ++i;
        res_columns[i]->insert(process.client_info.http_referer);
        ++i;
        res_columns[i]->insert(process.client_info.forwarded_for);
        ++i;

        res_columns[i]->insert(process.client_info.quota_key);
        ++i;
        res_columns[i]->insert(process.client_info.distributed_depth);
        ++i;

        res_columns[i]->insert(static_cast<double>(process.elapsed_microseconds) / 1'000'000.0);
        ++i;
        res_columns[i]->insert(process.is_cancelled);
        ++i;
        res_columns[i]->insert(process.is_all_data_sent);
        ++i;
        res_columns[i]->insert(process.read_rows);
        ++i;
        res_columns[i]->insert(process.read_bytes);
        ++i;
        res_columns[i]->insert(process.total_rows);
        ++i;
        res_columns[i]->insert(process.total_bytes);
        ++i;
        res_columns[i]->insert(process.written_rows);
        ++i;
        res_columns[i]->insert(process.written_bytes);
        ++i;
        res_columns[i]->insert(process.memory_usage);
        ++i;
        res_columns[i]->insert(process.peak_memory_usage);
        ++i;
        res_columns[i]->insert(process.spillable_memory_bytes);
        ++i;
        res_columns[i]->insert(process.query);
        ++i;
        res_columns[i]->insert(process.normalized_query_hash);
        ++i;
        res_columns[i]->insert(magic_enum::enum_name(process.query_kind));
        ++i;

        {
            Array threads_array;
            threads_array.reserve(process.thread_ids.size());
            for (const UInt64 thread_id : process.thread_ids)
                threads_array.emplace_back(thread_id);
            res_columns[i]->insert(threads_array);
            ++i;
        }

        res_columns[i]->insert(process.peak_threads_usage);
        ++i;

        {
            IColumn * column = res_columns[i].get();
            ++i;

            if (process.profile_counters)
                ProfileEvents::dumpToMapColumn(*process.profile_counters, column, true);
            else
            {
                column->insertDefault();
            }
        }

        {
            IColumn * column = res_columns[i].get();
            ++i;

            if (process.query_settings)
                process.query_settings->dumpToMapColumn(column, true, show_secrets);
            else
            {
                column->insertDefault();
            }
        }

        res_columns[i]->insert(process.current_database);
        ++i;
        res_columns[i]->insert(process.is_internal);
        ++i;
        res_columns[i]->insert(process.workload);
        ++i;
        res_columns[i]->insert(static_cast<Int8>(process.admission_state));
        ++i;
        res_columns[i]->insert(process.admission_wait_microseconds);
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemProcesses) }
