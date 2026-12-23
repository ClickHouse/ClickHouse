#include <Common/Exception.h>
#include <Interpreters/QueryLog.h>

#include <limits>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <IO/AsyncReadCounters.h>
#include <IO/ReadBufferFromString.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/ProfileEventsExt.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/ClickHouseRevision.h>
#include <Common/DateLUTImpl.h>
#include <Common/IPv6ToBinary.h>
#include <Common/ProfileEvents.h>
#include <Common/typeid_cast.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/Net/SocketAddress.h>

#include <array>


namespace DB
{

ColumnsDescription QueryLogElement::getColumnsDescription()
{
    auto query_status_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"QueryStart",                  static_cast<Int8>(QUERY_START)},
            {"QueryFinish",                 static_cast<Int8>(QUERY_FINISH)},
            {"ExceptionBeforeStart",        static_cast<Int8>(EXCEPTION_BEFORE_START)},
            {"ExceptionWhileProcessing",    static_cast<Int8>(EXCEPTION_WHILE_PROCESSING)}
        });

    auto query_result_cache_usage_datatype = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Unknown",     static_cast<Int8>(QueryResultCacheUsage::Unknown)},
            {"None",        static_cast<Int8>(QueryResultCacheUsage::None)},
            {"Write",       static_cast<Int8>(QueryResultCacheUsage::Write)},
            {"Read",        static_cast<Int8>(QueryResultCacheUsage::Read)}
        });

    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    auto array_low_cardinality_string = make_intrusive<DataTypeArray>(low_cardinality_string);

    return ColumnsDescription
    {
        {"hostname", low_cardinality_string, "Hostname of the server executing the query."},
        {"clickhouse_version", low_cardinality_string, "Version of the ClickHouse server that produced the row."},
        {"system_processor", low_cardinality_string, "CPU architecture of the ClickHouse server that produced the row."},
        {"type", std::move(query_status_datatype), "Type of an event that occurred when executing the query. Values: `QueryStart` — successful start of query execution, `QueryFinish` — successful end of query execution, `ExceptionBeforeStart` — exception before the start of query execution, `ExceptionWhileProcessing` — exception during the query execution."},
        {"event_date", make_intrusive<DataTypeDate>(), "Query starting date."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Query starting time."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Query starting time with microseconds precision."},
        {"query_start_time", make_intrusive<DataTypeDateTime>(), "Start time of query execution."},
        {"query_start_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Start time of query execution with microsecond precision."},
        {"query_duration_ms", make_intrusive<DataTypeUInt64>(), "Duration of query execution in milliseconds."},

        {"read_rows", make_intrusive<DataTypeUInt64>(), "Total number of rows read from all tables and table functions participated in query. It includes usual subqueries, subqueries for IN and JOIN. For distributed queries read_rows includes the total number of rows read at all replicas. Each replica sends it's read_rows value, and the server-initiator of the query summarizes all received and local values. The cache volumes do not affect this value."},
        {"read_bytes", make_intrusive<DataTypeUInt64>(), "Total number of bytes read from all tables and table functions participated in query. It includes usual subqueries, subqueries for IN and JOIN. For distributed queries read_bytes includes the total number of rows read at all replicas. Each replica sends it's read_bytes value, and the server-initiator of the query summarizes all received and local values. The cache volumes do not affect this value."},
        {"written_rows", make_intrusive<DataTypeUInt64>(), "The number of rows written by the query, including any rows written by downstream inserts triggered by the pipeline, such as attached materialized views. For a synchronous insert these downstream rows are recorded on the `query_kind` = `Insert` entry; for an asynchronous insert they are recorded on the `query_kind` = `AsyncInsertFlush` entry, while the client-facing `Insert` entry records only the rows accepted from the client, and only when `wait_for_async_insert = 1` makes it wait for that flush result; with `wait_for_async_insert = 0` the client-facing `Insert` entry returns before the flush and this field stays 0. For queries that do not write rows, it is 0."},
        {"written_bytes", make_intrusive<DataTypeUInt64>(), "The number of bytes written by the query (uncompressed), including any bytes written by downstream inserts triggered by the pipeline, such as attached materialized views. For a synchronous insert these downstream bytes are recorded on the `query_kind` = `Insert` entry; for an asynchronous insert they are recorded on the `query_kind` = `AsyncInsertFlush` entry, while the client-facing `Insert` entry records only the bytes accepted from the client, and only when `wait_for_async_insert = 1` makes it wait for that flush result; with `wait_for_async_insert = 0` the client-facing `Insert` entry returns before the flush and this field stays 0. For queries that do not write data, it is 0."},
        {"result_rows", make_intrusive<DataTypeUInt64>(), "Number of rows in the result of a SELECT query, or the number of rows written by an insert. For a synchronous insert this includes rows written by downstream inserts triggered by the pipeline (such as attached materialized views) on the `query_kind` = `Insert` entry; for an asynchronous insert those downstream rows are recorded on the `query_kind` = `AsyncInsertFlush` entry, while the client-facing `Insert` entry records only the rows accepted from the client, and only when `wait_for_async_insert = 1` makes it wait for that flush result; with `wait_for_async_insert = 0` this field stays 0."},
        {"result_bytes", make_intrusive<DataTypeUInt64>(), "RAM volume in bytes used to store a query result."},
        {"memory_usage", make_intrusive<DataTypeUInt64>(), "Memory consumption by the query."},

        {"current_database", low_cardinality_string, "Name of the current database."},
        {"query", make_intrusive<DataTypeString>(), "Query string. The secrets of the query, such as passwords and the credentials in the arguments of table functions and table engines, "
            "are replaced with `[HIDDEN]`. In a query with a syntax error this is best effort and must not be relied on."},
        {"formatted_query", make_intrusive<DataTypeString>(), "Formatted query string."},
        {"normalized_query_hash", make_intrusive<DataTypeUInt64>(), "A numeric hash value, such as it is identical for queries differ only by values of literals."},
        {"query_kind", low_cardinality_string, "Type of the query."},
        {"databases", array_low_cardinality_string, "Names of the databases present in the query."},
        {"tables", array_low_cardinality_string, "Names of the tables present in the query."},
        {"columns", array_low_cardinality_string, "Names of the columns present in the query."},
        {"partitions", array_low_cardinality_string, "Names of the partitions present in the query."},
        {"projections", array_low_cardinality_string, "Names of the projections used during the query execution."},
        {"used_data_skipping_indices", array_low_cardinality_string, "Names of the data skipping indexes that excluded granules from the read, in the form `database.table.index`."},
        {"views", array_low_cardinality_string, "Names of the (materialized or live) views present in the query."},
        {"exception_code", make_intrusive<DataTypeInt32>(), "Code of an exception."},
        {"exception", make_intrusive<DataTypeString>(), "Exception message."},
        {"stack_trace", make_intrusive<DataTypeString>(), "Stack trace. An empty string, if the query was completed successfully."},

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
        {"is_secure", make_intrusive<DataTypeUInt8>(), "The flag whether a query was executed over a secure interface"},
        {"tls_sni", low_cardinality_string, "The server name that the client asked for in the Server Name Indication (SNI) extension of the TLS handshake. It shows which host name the client used to address the server. For a distributed query, it is the value of the initial query. Empty if the connection was not secure or the client sent no SNI."},
        {"tls_version", low_cardinality_string, "The TLS protocol version negotiated on the connection that this server received the query through, for example `TLSv1.3`. Empty if the connection was not secure or did not come through the native TCP or HTTP interface. Unlike `tls_sni`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"tls_cipher", low_cardinality_string, "The TLS cipher suite negotiated on the connection that this server received the query through, in the notation of OpenSSL, for example `TLS_AES_128_GCM_SHA256` for TLS 1.3 or `ECDHE-RSA-AES128-GCM-SHA256` for TLS 1.2. Empty if the connection was not secure or did not come through the native TCP or HTTP interface. Like `tls_version`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"tls_group", low_cardinality_string, "The group used for the key exchange of the TLS handshake on the connection that this server received the query through, in the notation of OpenSSL, for example `X25519MLKEM768` or `secp384r1`. Empty if the connection was not secure, did not come through the native TCP or HTTP interface, or used a key exchange without a group, such as the RSA key exchange of TLS 1.2. Like `tls_version`, it is not forwarded with a distributed query: for a secondary query it describes the connection from the initiator."},
        {"os_user", low_cardinality_string, "Operating system username who runs clickhouse-client."},
        {"client_hostname", low_cardinality_string, "Hostname of the client machine where the clickhouse-client or another TCP client is run."},
        {"client_name", low_cardinality_string, "The clickhouse-client or another TCP client name."},
        {"client_agent", low_cardinality_string, "The AI coding agent that invoked the client (e.g. `claude-code`, `cursor`), detected from environment variables. Empty if no agent was detected."},
        {"client_revision", make_intrusive<DataTypeUInt32>(), "Revision of the clickhouse-client or another TCP client."},
        {"client_version_major", make_intrusive<DataTypeUInt32>(), "Major version of the clickhouse-client or another TCP client."},
        {"client_version_minor", make_intrusive<DataTypeUInt32>(), "Minor version of the clickhouse-client or another TCP client."},
        {"client_version_patch", make_intrusive<DataTypeUInt32>(), "Patch component of the clickhouse-client or another TCP client version."},
        {"script_query_number", make_intrusive<DataTypeUInt32>(), "The query number in a script with multiple queries for clickhouse-client."},
        {"script_line_number", make_intrusive<DataTypeUInt32>(), "The line number of the query start in a script with multiple queries for clickhouse-client."},
        {"http_method", getClientHTTPMethodEnum(), "HTTP method that initiated the query. `UNKNOWN` if the query did not arrive over HTTP, or if the reported method is not one this server recognizes."},
        {"http_host", low_cardinality_string, "HTTP header `Host` passed in the HTTP query. It shows which host name (and, possibly, port) the client used to address the server. Empty if the query did not arrive over HTTP."},
        {"http_user_agent", low_cardinality_string, "HTTP header UserAgent passed in the HTTP query."},
        {"http_referer", make_intrusive<DataTypeString>(), "HTTP header Referer passed in the HTTP query (contains an absolute or partial address of the page making the query)."},
        {"forwarded_for", make_intrusive<DataTypeString>(), "HTTP header X-Forwarded-For passed in the HTTP query."},
        {"quota_key", make_intrusive<DataTypeString>(), "The quota key specified in the quotas setting (see keyed)."},
        {"distributed_depth", make_intrusive<DataTypeUInt64>(), "How many times a query was forwarded between servers."},

        {"revision", make_intrusive<DataTypeUInt32>(), "ClickHouse revision."},

        {"http_handler_name", make_intrusive<DataTypeString>(), "Name of the SQL-defined HTTP handler (CREATE HANDLER) that invoked the query. Empty if the query was not invoked through such a handler."},
        {"http_request_url", make_intrusive<DataTypeString>(), "The HTTP request path (without the query string) that invoked the query. The query string is omitted so that sensitive request parameters are not persisted. Empty for non-HTTP queries."},

        {"log_comment", make_intrusive<DataTypeString>(), "Log comment. It can be set to arbitrary string no longer than max_query_size. An empty string if it is not defined."},

        {"thread_ids", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "Thread ids that are participating in query execution. These threads may not have run simultaneously."},
        {"peak_threads_usage", make_intrusive<DataTypeUInt64>(), "Maximum count of simultaneous threads executing the query."},
        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "ProfileEvents that measure different metrics. The description of them could be found in the table system.events"},
        {"Settings", make_intrusive<DataTypeMap>(low_cardinality_string, low_cardinality_string), "Settings that were changed when the client ran the query. To enable logging changes to settings, set the log_query_settings parameter to 1."},

        {"used_aggregate_functions", array_low_cardinality_string, "Canonical names of aggregate functions, which were used during query execution."},
        {"used_aggregate_function_combinators", array_low_cardinality_string, "Canonical names of aggregate functions combinators, which were used during query execution."},
        {"used_database_engines", array_low_cardinality_string, "Canonical names of database engines, which were used during query execution."},
        {"used_data_type_families", array_low_cardinality_string, "Canonical names of data type families, which were used during query execution."},
        {"used_dictionaries", array_low_cardinality_string, "Canonical names of dictionaries, which were used during query execution."},
        {"used_formats", array_low_cardinality_string, "Canonical names of formats, which were used during query execution."},
        {"used_functions", array_low_cardinality_string, "Canonical names of functions, which were used during query execution."},
        {"used_storages", array_low_cardinality_string, "Canonical names of storages, which were used during query execution."},
        {"used_table_functions", array_low_cardinality_string, "Canonical names of table functions, which were used during query execution."},
        {"used_executable_user_defined_functions", array_low_cardinality_string, "Canonical names of executable user defined functions, which were used during query execution."},
        {"used_sql_user_defined_functions", array_low_cardinality_string, "Canonical names of sql user defined functions, which were used during query execution."},

        {"used_row_policies", array_low_cardinality_string, "The list of row policies names that were used during query execution."},

        {"used_privileges", array_low_cardinality_string, "Privileges which were successfully checked during query execution."},
        {"missing_privileges", array_low_cardinality_string, "Privileges that are missing during query execution."},

        {"used_number_of_joins", make_intrusive<DataTypeUInt64>(), "The number of physical joins executed for this query. It is collected from the pipelines as they are built, so it reflects the joins that are left after all optimizations, not the number of JOIN clauses in the query text. A join is counted no matter how deeply it is nested: subqueries, common table expressions, views, views of views and the SELECT of a materialized view triggered by an INSERT all report into the row of the query that was sent, so this can be non-zero for a query whose own text holds no JOIN at all. A query that builds a pipeline without running it, such as EXPLAIN PIPELINE, reports the joins of the query it explains. Some pipelines are assembled more than once while a single query runs: the SELECT of a materialized view is assembled for every block of the INSERT that triggers it and by every insert stream, the recursive member of a recursive CTE is assembled for every iteration, and the relation of a loop is assembled again every time it is restarted. The joins of such a pipeline are counted once all the same, so this number describes the query and not how many times its pipelines were assembled."},
        {"used_join_algorithms", array_low_cardinality_string, "Algorithms of the joins counted in used_number_of_joins: 'HASH', 'GRACE_HASH', 'PARTIAL_MERGE', 'FULL_SORTING_MERGE', 'PARALLEL_FULL_SORTING_MERGE', 'INEQUALITY', 'BLOCK_NESTED_LOOP', 'DIRECT', 'PASTE' and 'CONSTANT', sorted and deduplicated, so an algorithm shared by several joins appears once. This is the algorithm that was chosen to execute each join, not the algorithms that the join_algorithm setting allows. A hash join is 'HASH' whether its hash table was built on one thread or on several. An algorithm can be replaced by another one in the middle of execution, in which case both are reported."},
        {"used_join_kinds", array_low_cardinality_string, "Kinds of the joins counted in used_number_of_joins, one element per join, so a kind shared by several joins appears several times. The elements are sorted rather than in execution order. Each kind is the one that was executed, which can differ from the query text, because the optimizer may run a join with its sides swapped and thereby turn LEFT into RIGHT."},
        {"used_join_strictness", array_low_cardinality_string, "Strictness of the joins counted in used_number_of_joins, one element per join, in the same order as used_join_kinds: the element at a given index describes the same join in both arrays."},
        {"spilled_to_disk", array_low_cardinality_string, "Operators that wrote data to temporary files on disk (processing in external memory) during query execution, sorted and deduplicated. An empty array means the query ran fully in memory."},

        {"transaction_id", getTransactionIDDataType(), "The identifier of the transaction in scope of which this query was executed."},

        {"query_cache_usage", std::move(query_result_cache_usage_datatype), "Usage of the query cache during query execution. Values: 'Unknown' = Status unknown, 'None' = The query result was neither written into nor read from the query result cache, 'Write' = The query result was written into the query result cache, 'Read' = The query result was read from the query result cache."},

        {"asynchronous_read_counters", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "Metrics for asynchronous reading."},

        {"is_internal", make_intrusive<DataTypeUInt8>(), "Indicates whether it is an auxiliary query executed internally."},

        {"query_plan", make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON), "The query plan of the query this row describes, serialized as JSON, with per-step runtime statistics. Only filled when the `log_query_plans` setting is enabled, and empty for `QueryStart` rows, because no plan exists yet at that point. On a row for a query that threw, the plan is the one the query had built when it threw, and it carries no statistics: a query that failed while running had its plan executed in part, and one that failed before running never executed it at all. The plan is masked with `query_masking_rules`; a query in which a rule matches, or one with secret arguments, stores no plan."},

        {"stateless_worker_cluster", low_cardinality_string, "The Stateless Workers cluster that the query allocated workers from for its distributed plans: the cluster's alias if it has one, otherwise its name. The cluster is selected by the `distributed_plan_worker_cluster` setting. The name is resolved from the server configuration when the query selects its cluster, so a later configuration reload does not change it. Empty in `QueryStart` rows, for a query that allocated no Stateless Workers, and for the default cluster when it has neither an alias nor a `default_cluster_name`."},

        {"abr_duration_ms", make_intrusive<DataTypeUInt64>(), "Total wall-clock time in milliseconds spent by the `ABR` table engine choosing the source table and executing the query on it, across all attempts. 0 for queries that do not read from an `ABR` table."},
        {"abr_exception_codes", make_intrusive<DataTypeMap>(make_intrusive<DataTypeUInt64>(), make_intrusive<DataTypeInt32>()), "Per sample interval, the error code that explains why the `ABR` table engine did not serve the query from that source table: `NO_AVAILABLE_DATA` if, when the table was chosen, its data did not reach back to the lower bound of the query on the time column, or the error that made the attempt on it fail (e.g. `TOO_MANY_ROWS`, `TOO_MANY_BYTES` or `TIMEOUT_EXCEEDED`). Empty if no source table was skipped and no attempt failed, or for queries that do not read from an `ABR` table."},
        {"abr_interval", make_intrusive<DataTypeUInt64>(), "The sample interval (table suffix) of the source table that ultimately served the query through the `ABR` table engine. 0 for queries that do not read from an `ABR` table."},
        {"abr_min_date", make_intrusive<DataTypeDateTime>(), "The lower bound of the query on the time column, which the `ABR` table engine used to choose the source table. Zero for queries that do not read from an `ABR` table."},
    };
}

NamesAndAliases QueryLogElement::getNamesAndAliases()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
    auto array_low_cardinality_string = make_intrusive<DataTypeArray>(low_cardinality_string);

    return
    {
        {"ProfileEvents.Names", array_low_cardinality_string, "mapKeys(ProfileEvents)"},
        {"ProfileEvents.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())}, "mapValues(ProfileEvents)"},
        {"Settings.Names", array_low_cardinality_string, "mapKeys(Settings)" },
        {"Settings.Values", array_low_cardinality_string, "mapValues(Settings)"}
    };
}

void QueryLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    const auto & hostname = getFQDNOrHostName();
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(hostname.data(), hostname.size());
    const std::string_view version = VERSION_STRING;
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(version.data(), version.size());
    const std::string_view system_processor = SYSTEM_PROCESSOR;
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(system_processor.data(), system_processor.size());
    typeid_cast<ColumnInt8 &>(*columns[i++]).getData().push_back(type);
    typeid_cast<ColumnUInt16 &>(*columns[i++]).getData().push_back(static_cast<UInt16>(DateLUT::instance().toDayNum(event_time).toUnderType()));
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(static_cast<UInt32>(event_time));
    typeid_cast<ColumnDateTime64 &>(*columns[i++]).getData().push_back(event_time_microseconds);
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(static_cast<UInt32>(query_start_time));
    typeid_cast<ColumnDateTime64 &>(*columns[i++]).getData().push_back(query_start_time_microseconds);
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(query_duration_ms);

    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(read_rows);
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(read_bytes);
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(written_rows);
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(written_bytes);
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(result_rows);
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(result_bytes);

    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(memory_usage);

    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(current_database.data(), current_database.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(query.data(), query.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(formatted_query.data(), formatted_query.size());
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(normalized_query_hash);

    const std::string_view query_kind_str = magic_enum::enum_name(query_kind);
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(query_kind_str.data(), query_kind_str.size());

    {
        auto & column_databases = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_tables = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_columns = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_partitions = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_projections = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_data_skipping_indices = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_views = typeid_cast<ColumnArray &>(*columns[i++]);

        auto fill_column = [](const std::set<String> & data, ColumnArray & column)
        {
            auto & lc_column_data = typeid_cast<ColumnLowCardinality &>(column.getData());

            size_t size = 0;
            for (const auto & name : data)
            {
                lc_column_data.insertData(name.data(), name.size());
                ++size;
            }
            auto & offsets = column.getOffsets();
            offsets.push_back(offsets.back() + size);
        };

        fill_column(query_databases, column_databases);
        fill_column(query_tables, column_tables);
        fill_column(query_columns, column_columns);
        fill_column(query_partitions, column_partitions);
        fill_column(query_projections, column_projections);
        fill_column(used_data_skipping_indices, column_data_skipping_indices);
        fill_column(query_views, column_views);
    }

    typeid_cast<ColumnInt32 &>(*columns[i++]).getData().push_back(exception_code);
    typeid_cast<ColumnString &>(*columns[i++]).insertData(exception.data(), exception.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(stack_trace.data(), stack_trace.size());

    appendClientInfo(client_info, columns, i);

    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(ClickHouseRevision::getVersionRevision());

    typeid_cast<ColumnString &>(*columns[i++]).insertData(http_handler_name.data(), http_handler_name.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(http_request_url.data(), http_request_url.size());

    typeid_cast<ColumnString &>(*columns[i++]).insertData(log_comment.data(), log_comment.size());

    {
        auto & column_thread_ids = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_thread_ids_data = typeid_cast<ColumnUInt64 &>(column_thread_ids.getData());

        for (const UInt64 thread_id : thread_ids)
            column_thread_ids_data.getData().emplace_back(thread_id);

        auto & offsets = column_thread_ids.getOffsets();
        offsets.push_back(offsets.back() + thread_ids.size());
    }

    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(peak_threads_usage);

    if (profile_counters)
    {
        auto * column = columns[i++].get();
        ProfileEvents::dumpToMapColumn(*profile_counters, column, true);
    }
    else
    {
        typeid_cast<ColumnMap &>(*columns[i++]).insertDefault();
    }

    {
        /// Write into the subcolumns directly: IColumn::insert(Field) reaches
        /// ColumnUnique::uniqueInsert(Field), which clones a whole ColumnString per boxed value.
        /// Both key and value are LowCardinality here, so that would be two clones per entry.
        auto & column_map = typeid_cast<ColumnMap &>(*columns[i++]);
        auto & offsets = column_map.getNestedColumn().getOffsets();
        auto & tuple_column = column_map.getNestedData();
        auto & key_column = typeid_cast<ColumnLowCardinality &>(tuple_column.getColumn(0));
        auto & value_column = typeid_cast<ColumnLowCardinality &>(tuple_column.getColumn(1));

        if (query_settings)
        {
            query_settings->forEach([&](std::string_view name, std::string_view value)
            {
                key_column.insertData(name.data(), name.size());
                value_column.insertData(value.data(), value.size());
            });
        }

        offsets.push_back(offsets.back() + (query_settings ? query_settings->size() : 0));
    }

    {
        auto & column_aggregate_function_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_aggregate_function_combinator_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_database_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_data_type_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_dictionary_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_format_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_function_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_storage_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_table_function_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_executable_user_defined_function_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_sql_user_defined_function_factory_objects = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_row_policies_names = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_used_privileges = typeid_cast<ColumnArray &>(*columns[i++]);
        auto & column_missing_privileges = typeid_cast<ColumnArray &>(*columns[i++]);

        auto fill_column = [](const auto & data, ColumnArray & column)
        {
            auto & lc_column_data = typeid_cast<ColumnLowCardinality &>(column.getData());

            size_t size = 0;
            for (const auto & value : data)
            {
                lc_column_data.insertData(value.data(), value.size());
                ++size;
            }
            auto & offsets = column.getOffsets();
            offsets.push_back(offsets.back() + size);
        };

        fill_column(used_aggregate_functions, column_aggregate_function_factory_objects);
        fill_column(used_aggregate_function_combinators, column_aggregate_function_combinator_factory_objects);
        fill_column(used_database_engines, column_database_factory_objects);
        fill_column(used_data_type_families, column_data_type_factory_objects);
        fill_column(used_dictionaries, column_dictionary_factory_objects);
        fill_column(used_formats, column_format_factory_objects);
        fill_column(used_functions, column_function_factory_objects);
        fill_column(used_storages, column_storage_factory_objects);
        fill_column(used_table_functions, column_table_function_factory_objects);
        fill_column(used_executable_user_defined_functions, column_executable_user_defined_function_factory_objects);
        fill_column(used_sql_user_defined_functions, column_sql_user_defined_function_factory_objects);
        fill_column(used_row_policies, column_row_policies_names);
        fill_column(used_privileges, column_used_privileges);
        fill_column(missing_privileges, column_missing_privileges);

        typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(used_number_of_joins);
        fill_column(used_join_algorithms, typeid_cast<ColumnArray &>(*columns[i++]));
        fill_column(used_join_kinds, typeid_cast<ColumnArray &>(*columns[i++]));
        fill_column(used_join_strictness, typeid_cast<ColumnArray &>(*columns[i++]));
        fill_column(spilled_to_disk, typeid_cast<ColumnArray &>(*columns[i++]));
    }

    {
        auto & tid_tuple = typeid_cast<ColumnTuple &>(*columns[i++]);
        typeid_cast<ColumnUInt64 &>(tid_tuple.getColumn(0)).getData().push_back(tid.start_csn);
        typeid_cast<ColumnUInt64 &>(tid_tuple.getColumn(1)).getData().push_back(tid.local_tid);
        typeid_cast<ColumnUUID &>(tid_tuple.getColumn(2)).getData().push_back(tid.host_id);
        typeid_cast<ColumnInt64 &>(tid_tuple.getColumn(3)).getData().push_back(tid.session_node_version);
    }

    typeid_cast<ColumnInt8 &>(*columns[i++]).getData().push_back(uint8_t(query_result_cache_usage));

    {
        /// Same as for Settings above: avoid boxing through Field. Only the key is LowCardinality.
        auto & column_map = typeid_cast<ColumnMap &>(*columns[i++]);
        auto & offsets = column_map.getNestedColumn().getOffsets();
        auto & tuple_column = column_map.getNestedData();
        auto & key_column = typeid_cast<ColumnLowCardinality &>(tuple_column.getColumn(0));
        auto & value_column = typeid_cast<ColumnUInt64 &>(tuple_column.getColumn(1));

        for (const auto & [name, value] : async_read_counters)
        {
            key_column.insertData(name.data(), name.size());
            value_column.getData().push_back(value);
        }

        offsets.push_back(offsets.back() + async_read_counters.size());
    }

    typeid_cast<ColumnUInt8 &>(*columns[i++]).getData().push_back(is_internal);

    {
        auto & query_plan_column = *columns[i++];
        const size_t row_before_plan = query_plan_column.size();
        if (query_plan.empty())
        {
            query_plan_column.insertDefault();
        }
        else
        {
            /// A `SerializationJSON` carries mutable per-use caches, so one cannot be shared
            /// across queries.
            const auto plan_type = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON);
            const auto plan_serialization = plan_type->getDefaultSerialization();

            try
            {
                ReadBufferFromString plan_buffer(query_plan);
                plan_serialization->deserializeWholeText(query_plan_column, plan_buffer, getDefaultFormatSettings());
            }
            catch (...)
            {
                tryLogCurrentException(
                    "QueryLog",
                    "Could not parse the query plan of query " + client_info.current_query_id + ", storing it empty");

                if (query_plan_column.size() > row_before_plan)
                    query_plan_column.popBack(query_plan_column.size() - row_before_plan);

                query_plan_column.insertDefault();
            }
        }
    }

    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(stateless_worker_cluster.data(), stateless_worker_cluster.size());

    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(abr_duration_ms);
    {
        auto & column_map = typeid_cast<ColumnMap &>(*columns[i++]);
        auto & offsets = column_map.getNestedColumn().getOffsets();
        auto & tuple_column = column_map.getNestedData();
        auto & key_column = typeid_cast<ColumnUInt64 &>(tuple_column.getColumn(0));
        auto & value_column = typeid_cast<ColumnInt32 &>(tuple_column.getColumn(1));

        for (const auto & [interval, code] : abr_exception_codes)
        {
            key_column.getData().push_back(interval);
            value_column.getData().push_back(code);
        }

        offsets.push_back(offsets.back() + abr_exception_codes.size());
    }
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(abr_interval);
    /// `DateTime` covers timestamps up to 2106; a later bound (only possible with a `DateTime64` time column) saturates.
    typeid_cast<ColumnDateTime &>(*columns[i++]).getData().push_back(
        static_cast<UInt32>(std::min<UInt64>(abr_min_date, std::numeric_limits<UInt32>::max())));
}

void QueryLogElement::appendClientInfo(const ClientInfo & client_info, MutableColumns & columns, size_t & i)
{
    typeid_cast<ColumnUInt8 &>(*columns[i++]).getData().push_back(client_info.query_kind == ClientInfo::QueryKind::INITIAL_QUERY);

    typeid_cast<ColumnIPv6 &>(*columns[i++]).insertData(IPv6ToBinary(client_info.connection_address->host()).data(), 16);
    typeid_cast<ColumnUInt16 &>(*columns[i++]).getData().push_back(client_info.connection_address->port());

    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.current_user.data(), client_info.current_user.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(client_info.current_query_id.data(), client_info.current_query_id.size());
    typeid_cast<ColumnIPv6 &>(*columns[i++]).insertData(IPv6ToBinary(client_info.current_address->host()).data(), 16);
    typeid_cast<ColumnUInt16 &>(*columns[i++]).getData().push_back(client_info.current_address->port());

    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.initial_user.data(), client_info.initial_user.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(client_info.initial_query_id.data(), client_info.initial_query_id.size());
    typeid_cast<ColumnIPv6 &>(*columns[i++]).insertData(IPv6ToBinary(client_info.initial_address->host()).data(), 16);
    typeid_cast<ColumnUInt16 &>(*columns[i++]).getData().push_back(client_info.initial_address->port());
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(static_cast<UInt32>(client_info.initial_query_start_time));
    typeid_cast<ColumnDateTime64 &>(*columns[i++]).getData().push_back(client_info.initial_query_start_time_microseconds);

    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.authenticated_user.data(), client_info.authenticated_user.size());

    typeid_cast<ColumnInt8 &>(*columns[i++]).getData().push_back(reportedClientInterfaceEnumValue(client_info.interface));
    typeid_cast<ColumnUInt8 &>(*columns[i++]).getData().push_back(static_cast<UInt8>(client_info.is_secure));
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.tls_sni.data(), client_info.tls_sni.size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.tls_version.data(), client_info.tls_version.size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.tls_cipher.data(), client_info.tls_cipher.size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.tls_group.data(), client_info.tls_group.size());

    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.os_user.data(), client_info.os_user.size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.getClientHostName().data(), client_info.getClientHostName().size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.client_name.data(), client_info.client_name.size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.client_agent.data(), client_info.client_agent.size());
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(client_info.client_tcp_protocol_version);
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(static_cast<UInt32>(client_info.client_version_major));
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(static_cast<UInt32>(client_info.client_version_minor));
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(static_cast<UInt32>(client_info.client_version_patch));

    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(client_info.script_query_number);
    typeid_cast<ColumnUInt32 &>(*columns[i++]).getData().push_back(client_info.script_line_number);

    typeid_cast<ColumnInt8 &>(*columns[i++]).getData().push_back(reportedClientHTTPMethodEnumValue(client_info.http_method));
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.http_host.data(), client_info.http_host.size());
    typeid_cast<ColumnLowCardinality &>(*columns[i++]).insertData(client_info.http_user_agent.data(), client_info.http_user_agent.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(client_info.http_referer.data(), client_info.http_referer.size());
    typeid_cast<ColumnString &>(*columns[i++]).insertData(client_info.forwarded_for.data(), client_info.forwarded_for.size());

    typeid_cast<ColumnString &>(*columns[i++]).insertData(client_info.quota_key.data(), client_info.quota_key.size());
    typeid_cast<ColumnUInt64 &>(*columns[i++]).getData().push_back(client_info.distributed_depth);
}
}
