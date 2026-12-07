#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>
#include <Core/NamesAndAliases.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SystemLog.h>
#include <Processors/IProcessor_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <base/defines.h>
#include <base/types.h>

#include <chrono>

#include <memory>
#include <mutex>
#include <optional>


namespace DB
{

class IJoin;

/// One runtime filter built from the build side of a join.
struct JoinsLogRuntimeFilter
{
    String name;
    String build_column;
    String probe_column;
    String kind;
    String disabled_reason;
    std::optional<UInt64> keys;
    std::optional<UInt64> bytes;
    std::optional<Float64> set_bits_ratio;
    std::optional<UInt64> build_time_us;
    UInt64 rows_checked = 0;
    UInt64 rows_passed = 0;
    UInt64 rows_skipped = 0;
    UInt64 rows_before_ready = 0;
    UInt64 check_time_us = 0;
};

/// One join a query executed. The sides are the physical ones: the probe side is the one streamed
/// through the join, the build side is the one the join keeps, for a hash join in its hash table.
struct JoinsLogElement
{
    time_t event_time{};
    Decimal64 event_time_microseconds{};

    String query_id;
    String initial_query_id;
    UInt64 normalized_query_hash{};
    /// The same numbering as `system.processors_profile_log.plan_step`.
    UInt64 plan_step{};
    Int32 exception_code{};

    String algorithm;
    JoinKind kind{};
    JoinStrictness strictness{};
    bool is_filled = false;
    VectorWithMemoryTracking<String> probe_keys;
    VectorWithMemoryTracking<String> build_keys;
    VectorWithMemoryTracking<String> key_types;
    UInt32 disjuncts{};
    bool has_residual_condition = false;
    String hash_table_type;

    std::optional<UInt64> build_rows;
    std::optional<UInt64> build_matched_rows;
    std::optional<UInt64> hash_table_entries;
    std::optional<UInt64> hash_table_peak_bytes;
    std::optional<UInt64> grace_buckets;
    std::optional<UInt64> spilled_probe_bytes;
    std::optional<UInt64> spilled_build_bytes;
    std::optional<UInt64> build_time_us;

    std::optional<UInt64> probe_rows;
    std::optional<UInt64> probe_matched_rows;
    UInt64 output_rows{};
    std::optional<UInt64> matched_output_rows;
    std::optional<UInt64> probe_time_us;

    std::optional<UInt64> estimated_probe_rows;
    std::optional<UInt64> estimated_build_rows;
    std::optional<UInt64> estimated_output_rows;

    VectorWithMemoryTracking<JoinsLogRuntimeFilter> runtime_filters;

    static std::string name() { return "JoinsLog"; }
    static ColumnsDescription getColumnsDescription();
    static NamesAndAliases getNamesAndAliases();
    void appendToBlock(MutableColumns & columns) const;
};

using JoinsLogElements = VectorWithMemoryTracking<JoinsLogElement>;

class JoinsLog : public SystemLog<JoinsLogElement>
{
public:
    using SystemLog<JoinsLogElement>::SystemLog;

    static const char * getDefaultTTL() { return "event_date + INTERVAL 30 DAY DELETE"; }

    /// Writes the rows collected by `JoinsLogCollector::collect`, filling the columns that identify the query.
    static void addElements(
        const ContextPtr & query_context,
        const JoinsLogElements & elements,
        UInt64 normalized_query_hash,
        Int32 exception_code,
        std::chrono::system_clock::time_point time);
};

/// What a join step knows about its join when it builds the pipeline that runs it.
struct JoinsLogRegistration
{
    /// `IQueryPlanStep::getStepIndex` of the step.
    UInt64 step_index = 0;
    /// The algorithm of a join executed by clones, one per shard of the inputs. Another join reports
    /// its algorithm when the query finishes, because a join that spills switches to another one.
    String algorithm;
    /// The join is a prototype that the shards of the inputs run clones of. Nothing but the step holds
    /// it, and the step is gone when the query finishes, so the collector keeps it. It holds no data.
    bool is_sharded = false;
    bool is_filled = false;
    std::optional<UInt64> estimated_probe_rows;
    std::optional<UInt64> estimated_build_rows;
    std::optional<UInt64> estimated_output_rows;
    /// The types of the probe keys, by the names in `TableJoin::getClauses`. Empty for a key the join computes itself.
    VectorWithMemoryTracking<String> key_types;
};

/// The joins of one query for `system.joins_log`, owned by the query context.
///
/// A join registers itself when its step builds the pipeline that runs it, and the rows are made when
/// the query finishes, from the join and from the processors of its step, while they still exist.
/// The collector does not keep a join alive: a join of a pipeline that finished earlier than the
/// query, such as the one of a scalar subquery, has no processors left in the query's pipeline, and
/// is not logged.
class JoinsLogCollector
{
public:

    /// The collector of the query the calling thread runs, or nullptr outside a query or for a query
    /// that writes no `system.joins_log` rows.
    static std::shared_ptr<JoinsLogCollector> getForCurrentQuery();

    /// Registers a join of the query, when its step builds the pipeline that runs it.
    void add(const std::shared_ptr<IJoin> & join, JoinsLogRegistration registration);

    /// The rows of the registered joins whose steps have processors in `processors`. The columns that
    /// identify the query are filled by `JoinsLog::addElements`.
    JoinsLogElements collect(const Processors & processors, const ContextPtr & context) const;

private:
    struct Entry
    {
        std::weak_ptr<IJoin> join;
        /// Set for a join that no processor holds: a sharded or a Y-shaped one, see `JoinsLogCollector::add`.
        std::shared_ptr<IJoin> held_join;
        JoinsLogRegistration registration;
    };

    mutable std::mutex mutex;
    VectorWithMemoryTracking<Entry> entries TSA_GUARDED_BY(mutex);
};

}
