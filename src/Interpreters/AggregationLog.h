#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/NamesAndAliases.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SystemLog.h>
#include <Processors/IProcessor_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <base/types.h>

#include <base/defines.h>

#include <chrono>
#include <mutex>
#include <optional>


namespace DB
{

class QueryPipeline;

/// One aggregation a query executed: an `AggregatingStep`, a `MergingAggregatedStep` or another step that runs
/// the processors of an aggregation, on this server.
struct AggregationLogElement
{
    time_t event_time{};
    Decimal64 event_time_microseconds{};

    String query_id;
    String initial_query_id;
    bool is_initial_query = false;
    UInt64 normalized_query_hash{};
    /// The same numbering as `system.processors_profile_log.plan_step`.
    UInt64 plan_step{};
    String step;
    Int32 exception_code{};

    bool is_final = false;
    bool in_order = false;
    bool only_merge = false;
    UInt32 aggregators{};
    VectorWithMemoryTracking<String> keys;
    VectorWithMemoryTracking<String> key_types;
    VectorWithMemoryTracking<String> aggregate_functions;

    String method;
    UInt32 hash_tables{};
    UInt32 two_level_hash_tables{};
    UInt32 two_level_conversions{};
    UInt64 group_by_two_level_threshold{};
    UInt64 group_by_two_level_threshold_bytes{};
    bool adaptive = false;
    UInt64 adaptive_staged_records{};

    UInt32 threads{};
    UInt64 input_rows{};
    UInt64 input_bytes{};
    std::optional<UInt64> keys_before_merge;
    std::optional<UInt64> max_hash_table_keys;
    UInt64 output_rows{};

    std::optional<UInt64> peak_memory_usage;
    std::optional<UInt64> hash_tables_bytes;
    UInt64 aggregate_state_bytes_per_key{};

    UInt64 max_bytes_before_external_group_by{};
    UInt64 spilled_parts{};
    UInt64 spilled_keys{};
    UInt64 spilled_bytes{};

    std::optional<UInt64> aggregation_time_us;
    std::optional<UInt64> merge_time_us;

    static std::string name() { return "AggregationLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases();
    void appendToBlock(MutableColumns & columns) const;
};

using AggregationLogElements = VectorWithMemoryTracking<AggregationLogElement>;

class AggregationLog : public SystemLog<AggregationLogElement>
{
public:
    using SystemLog<AggregationLogElement>::SystemLog;

    static const char * getDefaultTTL() { return "event_date + INTERVAL 30 DAY DELETE"; }

    /// The rows of the aggregations whose processors are in `processors`: one per plan step that aggregates.
    /// The statistics come from the counters of the aggregators (see `Aggregator::LogCounters`) and of the ports
    /// of the processors, which exist until the pipeline is reset. The columns that identify the query are filled
    /// by `addElements`.
    static AggregationLogElements collect(const Processors & processors, const ContextPtr & query_context);

    /// Writes the rows made by `collect`, filling the columns that identify the query.
    static void addElements(
        const ContextPtr & query_context,
        const AggregationLogElements & elements,
        UInt64 normalized_query_hash,
        Int32 exception_code,
        std::chrono::system_clock::time_point time);
};

/// The rows of `system.aggregation_log` of one query, owned by the query context while the query runs.
///
/// The aggregations of the main pipeline are collected when the query finishes. A query also runs pipelines apart from
/// it, which finish earlier: the sets of `IN` subqueries built in place for index analysis and the scalar subqueries.
/// Their rows are collected when they finish (see `collectPipeline`) and kept here until the rows of the query are
/// written.
class AggregationLogCollector
{
public:
    /// Collects the aggregations of a pipeline that the query ran apart from its main one, while its processors exist.
    /// Does nothing for a query that writes no `system.aggregation_log` rows.
    static void collectPipeline(const QueryPipeline & pipeline, const ContextPtr & context);

    /// The rows collected so far, followed by `last`, the rows of the main pipeline.
    AggregationLogElements take(AggregationLogElements last);

private:
    /// A query that runs many pipelines apart, as one with many scalar subqueries, keeps the first rows only.
    static constexpr size_t max_elements = 1024;

    std::mutex mutex;
    AggregationLogElements elements TSA_GUARDED_BY(mutex);
};

}
