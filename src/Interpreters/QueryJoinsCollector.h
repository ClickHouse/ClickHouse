#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/QueryLogJoin.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/IProcessor_fwd.h>
#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>


namespace DB
{

class IJoin;

/// What a join step knows about its join when it builds the pipeline that runs it.
struct QueryJoinRegistration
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

/// The joins of one query for the `joins` column of `system.query_log`, owned by the query context.
///
/// A join registers itself when its step builds the pipeline that runs it, and the elements are made
/// when the query finishes, from the join and from the processors of its step, while they still exist.
/// The collector does not keep a join alive: a join of a pipeline that finished earlier than the
/// query, such as the one of a scalar subquery, has no processors left in the query's pipeline, and
/// is not logged.
class QueryJoinsCollector
{
public:

    /// The collector of the query the calling thread runs, or nullptr outside a query or for a query
    /// that does not log its joins.
    static std::shared_ptr<QueryJoinsCollector> getForCurrentQuery();

    /// Registers a join of the query, when its step builds the pipeline that runs it.
    void add(const std::shared_ptr<IJoin> & join, QueryJoinRegistration registration);

    /// The registered joins whose steps have processors in `processors`.
    QueryLogJoins collect(const Processors & processors, const ContextPtr & context) const;

private:
    struct Entry
    {
        std::weak_ptr<IJoin> join;
        /// Set for a join that no processor holds: a sharded or a Y-shaped one, see `QueryJoinsCollector::add`.
        std::shared_ptr<IJoin> held_join;
        QueryJoinRegistration registration;
    };

    mutable std::mutex mutex;
    VectorWithMemoryTracking<Entry> entries TSA_GUARDED_BY(mutex);
};

}
