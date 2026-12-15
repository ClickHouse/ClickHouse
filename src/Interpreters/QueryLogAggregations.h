#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/IProcessor_fwd.h>
#include <base/types.h>

#include <base/defines.h>

#include <boost/noncopyable.hpp>

#include <mutex>
#include <optional>


namespace DB
{

class Field;
class QueryPipeline;

/// One aggregation a query executed on this server: an `AggregatingStep`, a `MergingAggregatedStep` or another step
/// that runs the processors of an aggregation. An element of the `aggregations` column of `system.query_log`.
struct QueryLogAggregation
{
    /// The same numbering as `system.processors_profile_log.plan_step`.
    UInt64 plan_step{};
    String step;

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

    /// The type of the `aggregations` column: an array of named tuples with the fields above.
    static DataTypePtr getDataType();
    /// The description of the column, with the description of every field of the tuple.
    static String getDescription();
    /// The tuple of the element, in the order of `getDataType`.
    Field toTupleField() const;
};

using QueryLogAggregations = VectorWithMemoryTracking<QueryLogAggregation>;

/// The aggregations whose processors are in `processors`: one per plan step that aggregates. The statistics come
/// from the counters of the aggregators (see `Aggregator::LogCounters`) and of the ports of the processors, which
/// exist until the pipeline is reset.
QueryLogAggregations collectQueryLogAggregations(const Processors & processors, const ContextPtr & query_context);

/// The aggregations of a query that failed, for its row of `system.query_log`: the ones collected so far and the ones of
/// `pipeline`, whose processors ran a part of them. Empty when the query does not log its aggregations. Logs an error of
/// the collection instead of throwing, so that the exception of the query is the one that is reported.
QueryLogAggregations collectQueryLogAggregationsOfFailedQuery(const QueryPipeline & pipeline, const ContextPtr & query_context);

/// The elements of the `aggregations` column of the `system.query_log` row of one query, owned by the query context
/// while the query runs.
///
/// The aggregations of the main pipeline are collected when the query finishes. A query also runs pipelines apart from
/// it, which finish earlier: the sets of `IN` subqueries built in place for index analysis and the scalar subqueries.
/// Their aggregations are collected when they finish (see `collectPipeline`) and kept here until the row of the query
/// is written.
class QueryLogAggregationsCollector
{
public:
    /// Collects the aggregations of a pipeline that the query ran apart from its main one, while its processors exist.
    /// Does nothing for a query that does not log its aggregations.
    static void collectPipeline(const QueryPipeline & pipeline, const ContextPtr & context);

    /// The aggregations collected so far, followed by `last`, the aggregations of the main pipeline.
    QueryLogAggregations take(QueryLogAggregations last);

private:
    /// A query that runs many pipelines apart, as one with many scalar subqueries, keeps the first ones only.
    static constexpr size_t max_elements = 1024;

    std::mutex mutex;
    QueryLogAggregations elements TSA_GUARDED_BY(mutex);
};

/// Collects the aggregations of a pipeline that the query runs apart from its main one when it goes out of scope (see
/// `QueryLogAggregationsCollector::collectPipeline`), whether the pipeline finished or an exception left the scope: a
/// failed pipeline ran a part of its aggregations. Declare it after the pipeline and before the executor of the
/// pipeline, so that the executor has stopped when the processors are read.
class QueryLogAggregationsPipelineScope : private boost::noncopyable
{
public:
    QueryLogAggregationsPipelineScope(const QueryPipeline & pipeline_, ContextPtr context_);
    ~QueryLogAggregationsPipelineScope();

private:
    const QueryPipeline & pipeline;
    const ContextPtr context;
};

}
