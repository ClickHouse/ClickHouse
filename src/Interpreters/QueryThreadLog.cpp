#include <Interpreters/QueryThreadLog.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Interpreters/QueryLog.h>
#include <Common/ClickHouseRevision.h>


namespace DB
{

ColumnsDescription QueryThreadLogElement::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    return ColumnsDescription
    {
        {"hostname", low_cardinality_string, "Hostname of the server executing the query."},
        {"clickhouse_version", low_cardinality_string, "Version of the ClickHouse server that produced the row."},
        {"system_processor", low_cardinality_string, "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "The date when the thread has finished execution of the query."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "The date and time when the thread has finished execution of the query."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "The date and time when the thread has finished execution of the query with microseconds precision."},
        {"query_start_time", make_intrusive<DataTypeDateTime>(), "Start time of query execution."},
        {"query_start_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Start time of query execution with microsecond precision."},
        {"query_duration_ms", make_intrusive<DataTypeUInt64>(), "Duration of query execution."},

        {"read_rows", make_intrusive<DataTypeUInt64>(), "Number of read rows."},
        {"read_bytes", make_intrusive<DataTypeUInt64>(), "Number of read bytes."},
        {"written_rows", make_intrusive<DataTypeUInt64>(), "For INSERT queries, the number of written rows. For other queries, the column value is 0."},
        {"written_bytes", make_intrusive<DataTypeUInt64>(), "For INSERT queries, the number of written bytes. For other queries, the column value is 0."},
        {"memory_usage", make_intrusive<DataTypeInt64>(), "The difference between the amount of allocated and freed memory in context of this thread."},
        {"peak_memory_usage", make_intrusive<DataTypeInt64>(), "The maximum difference between the amount of allocated and freed memory in context of this thread."},

        {"thread_name", low_cardinality_string, "Name of the thread."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "Internal thread ID."},
        {"master_thread_id", make_intrusive<DataTypeUInt64>(), "OS initial ID of initial thread."},
        {"current_database", low_cardinality_string, "Name of the current database."},
        {"query", make_intrusive<DataTypeString>(), "Query string."},
        {"normalized_query_hash", make_intrusive<DataTypeUInt64>(), "The hash of normalized query - with wiped constants, etc."},

        {"is_initial_query", make_intrusive<DataTypeUInt8>(), "Whether the query is initial. Possible values: 1 — an initial (top-level) query, 0 — a child query initiated by another query, including queries for distributed execution and internal subqueries."},
        {"connection_address", DataTypeFactory::instance().get("IPv6"), "The client IP address from which the connection was made. When connected through a proxy, this will be the address of the proxy."},
        {"connection_port", make_intrusive<DataTypeUInt16>(), "The client port from which the connection was made. When connected through a proxy, this will be the port of the proxy."},
        {"user", low_cardinality_string, "Name of the user who initiated the current query."},
        {"query_id", make_intrusive<DataTypeString>(), "ID of the query."},
        {"address", DataTypeFactory::instance().get("IPv6"), "IP address that was used to make the query. When connected through a proxy and `auth_use_forwarded_address` is set, this will be the address of the client instead of the proxy."},
        {"port", make_intrusive<DataTypeUInt16>(), "The client port that was used to make the query. When connected through a proxy and `auth_use_forwarded_address` is set, this will be the port of the client instead of the proxy."},
        {"initial_user", low_cardinality_string, "Name of the user who ran the initial query in the same query chain."},
        {"initial_query_id", make_intrusive<DataTypeString>(), "ID of the initial query in the same query chain."},
        {"initial_address", DataTypeFactory::instance().get("IPv6"), "IP address from which the initial query in the same query chain was launched."},
        {"initial_port", make_intrusive<DataTypeUInt16>(), "Client port from which the initial query in the same query chain was launched."},
        {"initial_query_start_time", make_intrusive<DataTypeDateTime>(), "Start time of the initial query in the same query chain."},
        {"initial_query_start_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Start time of the initial query in the same query chain, with microsecond precision."},
        {"authenticated_user", low_cardinality_string, "Name of the user who was authenticated in the session."},
        {"interface", getReportedClientInterfaceEnum(), "Interface that the query was initiated from, as reported by the client. `Unknown` if the reported interface is not one this server recognizes."},
        {"is_secure", make_intrusive<DataTypeUInt8>(), "The flag which shows whether the connection was secure."},
        {"tls_sni", low_cardinality_string, "The server name that the client asked for in the Server Name Indication (SNI) extension of the TLS handshake. It shows which host name the client used to address the server. For a distributed query, it is the value of the initial query. Empty if the connection was not secure or the client sent no SNI."},
        {"tls_version", low_cardinality_string, "The TLS protocol version negotiated on the connection that this server received the query through, for example `TLSv1.3`. Empty if the connection was not secure or did not come through the native TCP or HTTP interface. Unlike `tls_sni`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"tls_cipher", low_cardinality_string, "The TLS cipher suite negotiated on the connection that this server received the query through, in the notation of OpenSSL, for example `TLS_AES_128_GCM_SHA256` for TLS 1.3 or `ECDHE-RSA-AES128-GCM-SHA256` for TLS 1.2. Empty if the connection was not secure or did not come through the native TCP or HTTP interface. Like `tls_version`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"tls_group", low_cardinality_string, "The group used for the key exchange of the TLS handshake on the connection that this server received the query through, in the notation of OpenSSL, for example `X25519MLKEM768` or `secp384r1`. Empty if the connection was not secure, did not come through the native TCP or HTTP interface, or used a key exchange without a group, such as the RSA key exchange of TLS 1.2. Like `tls_version`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"os_user", low_cardinality_string, "OSs username who runs clickhouse-client."},
        {"client_hostname", low_cardinality_string, "Hostname of the client machine where the clickhouse-client or another TCP client is run."},
        {"client_name", low_cardinality_string, "The clickhouse-client or another TCP client name."},
        {"client_agent", low_cardinality_string, "The AI coding agent that invoked the client (e.g. `claude-code`, `cursor`), detected from environment variables. Empty if no agent was detected."},
        {"client_revision", make_intrusive<DataTypeUInt32>(), "Revision of the clickhouse-client or another TCP client."},
        {"client_version_major", make_intrusive<DataTypeUInt32>(), "Major version of the clickhouse-client or another TCP client."},
        {"client_version_minor", make_intrusive<DataTypeUInt32>(), "Minor version of the clickhouse-client or another TCP client."},
        {"client_version_patch", make_intrusive<DataTypeUInt32>(), "Patch component of the clickhouse-client or another TCP client version."},
        {"script_query_number", make_intrusive<DataTypeUInt32>(), "A sequential query number in a multi-query script."},
        {"script_line_number", make_intrusive<DataTypeUInt32>(), "A line number in a multi-query script where the current query starts."},
        {"http_method", getClientHTTPMethodEnum(), "HTTP method that initiated the query. `UNKNOWN` if the query did not arrive over HTTP, or if the reported method is not one this server recognizes."},
        {"http_host", low_cardinality_string, "HTTP header `Host` passed in the HTTP query. It shows which host name (and, possibly, port) the client used to address the server. Empty if the query did not arrive over HTTP."},
        {"http_user_agent", low_cardinality_string, "The UserAgent header passed in the HTTP request."},
        {"http_referer", make_intrusive<DataTypeString>(), "HTTP header `Referer` passed in the HTTP query (contains an absolute or partial address of the page making the query)."},
        {"forwarded_for", make_intrusive<DataTypeString>(), "HTTP header `X-Forwarded-For` passed in the HTTP query."},
        {"quota_key", make_intrusive<DataTypeString>(), "The 'quota key' specified in the quotas setting."},
        {"distributed_depth", make_intrusive<DataTypeUInt64>(), "How many times a query was forwarded between servers."},

        {"revision", make_intrusive<DataTypeUInt32>(), "ClickHouse revision."},

        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "ProfileEvents that measure different metrics for this thread. The description of them could be found in the table system.events."},
    };
}

NamesAndAliases QueryThreadLogElement::getNamesAndAliases()
{
    return
    {
        {"ProfileEvents.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()))}, "mapKeys(ProfileEvents)"},
        {"ProfileEvents.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())}, "mapValues(ProfileEvents)"}
    };
}

void QueryThreadLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(event_time_microseconds);
    ++i;
    columns[i]->insert(query_start_time);
    ++i;
    columns[i]->insert(query_start_time_microseconds);
    ++i;
    columns[i]->insert(query_duration_ms);
    ++i;

    columns[i]->insert(read_rows);
    ++i;
    columns[i]->insert(read_bytes);
    ++i;
    columns[i]->insert(written_rows);
    ++i;
    columns[i]->insert(written_bytes);
    ++i;

    columns[i]->insert(memory_usage);
    ++i;
    columns[i]->insert(peak_memory_usage);
    ++i;

    auto thread_name_str = toString(thread_name);
    columns[i]->insertData(thread_name_str.data(), thread_name_str.size());
    ++i;
    columns[i]->insert(thread_id);
    ++i;
    columns[i]->insert(master_thread_id);
    ++i;

    columns[i]->insertData(current_database.data(), current_database.size());
    ++i;
    columns[i]->insertData(query.data(), query.size());
    ++i;
    columns[i]->insert(normalized_query_hash);
    ++i;

    QueryLogElement::appendClientInfo(client_info, columns, i);

    columns[i]->insert(ClickHouseRevision::getVersionRevision());
    ++i;

    if (profile_counters)
    {
        auto * column = columns[i].get();
        ++i;
        ProfileEvents::dumpToMapColumn(*profile_counters, column, true);
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
    }
}

}
