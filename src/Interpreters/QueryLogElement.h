#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/Field.h>
#include <Core/QueryLogElementType.h>
#include <Interpreters/Cache/QueryResultCacheUsage.h>
#include <Interpreters/ClientInfo.h>
#include <Parsers/IAST.h>
#include <Storages/ColumnsDescription.h>
#include <Common/ProfileEventsNonZeroCounters.h>
#include <Common/TransactionID.h>

#include <map>
#include <memory>
#include <optional>
#include <set>
#include <type_traits>
#include <unordered_set>

namespace ProfileEvents
{
class Counters;
}


namespace DB
{
struct AsyncReadCounters;

/** Allows to log information about queries execution:
  * - info about start of query execution;
  * - performance metrics (are set at the end of query execution);
  * - info about errors of query execution.
  */

/// A struct which will be inserted as row into query_log table
struct QueryLogElement
{
    using Type = QueryLogElementType;

    Type type = QUERY_START;

    /// Depending on the type of query and type of stage, not all the fields may be filled.

    time_t event_time{};
    Decimal64 event_time_microseconds{};
    time_t query_start_time{};
    Decimal64 query_start_time_microseconds{};
    UInt64 query_duration_ms{};

    /// The data fetched from DB to execute the query
    UInt64 read_rows{};
    UInt64 read_bytes{};

    /// The data written to DB
    UInt64 written_rows{};
    UInt64 written_bytes{};

    /// The data sent to the client
    UInt64 result_rows{};
    UInt64 result_bytes{};

    UInt64 memory_usage{};

    String current_database;
    String query;
    String formatted_query;
    UInt64 normalized_query_hash{};

    IAST::QueryKind query_kind{};
    std::set<String> query_databases;
    std::set<String> query_tables;
    std::set<String> query_columns;
    std::set<String> query_partitions;
    std::set<String> query_projections;
    std::set<String> used_data_skipping_indices;
    std::set<String> query_views;

    std::unordered_set<String> used_aggregate_functions;
    std::unordered_set<String> used_aggregate_function_combinators;
    std::unordered_set<String> used_database_engines;
    std::unordered_set<String> used_data_type_families;
    std::unordered_set<String> used_dictionaries;
    std::unordered_set<String> used_formats;
    std::unordered_set<String> used_functions;
    std::unordered_set<String> used_storages;
    std::unordered_set<String> used_table_functions;
    std::unordered_set<String> used_executable_user_defined_functions;
    std::unordered_set<String> used_sql_user_defined_functions;
    std::set<String> used_row_policies;
    std::unordered_set<String> used_privileges;
    std::unordered_set<String> missing_privileges;

    UInt64 used_number_of_joins{};
    /// Sorted containers, so that the logged arrays do not depend on the order of execution.
    std::set<String> used_join_algorithms;
    /// Both `used_join_kinds` and `used_join_strictness` are positionally aligned and have
    /// `used_number_of_joins` elements each, one per physical join.
    std::vector<String> used_join_kinds;
    std::vector<String> used_join_strictness;
    std::set<String> spilled_to_disk;

    /// Empty unless the query allocated workers from a Stateless Workers cluster that has a name to show.
    String stateless_worker_cluster;

    Int32 exception_code{}; // because ErrorCodes are int
    String exception;
    String stack_trace;
    std::string_view exception_format_string{};
    std::vector<std::string> exception_format_string_args{};

    ClientInfo client_info;

    /// Name of the SQL-defined HTTP handler (CREATE HANDLER) that invoked the query, if any.
    String http_handler_name;
    /// The HTTP request URL (path and query string) that invoked the query, if any.
    String http_request_url;

    String log_comment;

    std::vector<UInt64> thread_ids;
    UInt64 peak_threads_usage = 0;
    /// Self-contained snapshots (owning): the profile events, changed settings, and async-read counters in
    /// the forms they are dumped from. Kept as values (not a shared Settings/counter) so the
    /// element owns all its memory - see SystemLog::add.
    std::optional<ProfileEvents::NonZeroCounters> profile_counters;
    std::map<String, UInt64> async_read_counters;
    /// Unset when the settings were not dumped, which is not the same as a query that changed none.
    /// See `Settings::changedToPackedString`.
    std::optional<String> query_settings;

    bool is_internal{};

    TransactionID tid;

    QueryResultCacheUsage query_result_cache_usage = QueryResultCacheUsage::Unknown;

    /// The query's plan as JSON text, parsed into the `JSON` column when the row is appended. On a
    /// row for a query that threw, this is the plan it had built by then, which it may never have run.
    /// Only filled when `log_query_plans` is enabled.
    String query_plan;
    /// Routing information of the `ABR` table engine. 0 / empty for queries that do not read from an `ABR` table.
    UInt64 abr_duration_ms = 0;
    std::map<UInt64, Int32> abr_exception_codes; /// sample interval -> error code
    UInt64 abr_interval = 0;
    UInt64 abr_min_date = 0;

    /// A row a stateless worker forwarded to this server, one value per column of this server's layout of
    /// `system.query_log`. When not empty, `appendToBlock` inserts it and ignores the other members. The values are
    /// read from columns, so none is a `CustomType`, which a log element must not hold.
    std::vector<Field> forwarded_row;

    static std::string name() { return "QueryLog"; }

    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases();
    void appendToBlock(MutableColumns & columns) const;

    static void appendClientInfo(const ClientInfo & client_info, MutableColumns & columns, size_t & i);
};

/// Keep the moves implicit: the trait must reflect the members, not a declaration.
static_assert(std::is_nothrow_move_constructible_v<QueryLogElement>);
}
