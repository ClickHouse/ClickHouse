#pragma once

#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>

namespace DB
{

struct JoinParameters;

/// The hash joins of a query that can spill: they divide the join spill budget of the query equally.
/// The query `Context` owns it, and the plan passes it to each join in `JoinParameters`.
struct QueryJoinSpillBudget
{
    std::atomic<size_t> num_joins{0};
};

using QueryJoinSpillBudgetPtr = std::shared_ptr<QueryJoinSpillBudget>;

/// What one join may keep in memory while the memory of the query is at or over the budget.
/// The budget is never below the join's own threshold.
class JoinSpillBudgetShare
{
public:
    JoinSpillBudgetShare(QueryJoinSpillBudgetPtr query_budget_, size_t budget_bytes_, size_t own_threshold_bytes_);
    /// The share of a shard of the join of `join_share_`, which `num_streams_` of its `total_streams_` streams build:
    /// the join is counted once, and the shard may keep its part of the share of the join, but not less than
    /// `min_bytes_` or the whole share if it is less.
    JoinSpillBudgetShare(
        std::shared_ptr<JoinSpillBudgetShare> join_share_, size_t num_streams_, size_t total_streams_, size_t min_bytes_);
    ~JoinSpillBudgetShare();

    /// Null if the query has no join spill budget, or the join has no threshold of its own.
    static std::shared_ptr<JoinSpillBudgetShare> tryCreate(const JoinParameters & parameters, size_t own_threshold_bytes);

    /// The bytes the join may keep now: 0 when the memory of its query is under the budget, or when an equal share
    /// would not be below the join's own threshold. The first call counts the join. Called by the threads of the query.
    size_t getBytesWhenOverBudget();

    /// The join holds nothing that it could spill any more (switched to `MergeJoin`, or failed). Idempotent.
    /// A shard does not leave: its join is counted until the share of the join is destroyed.
    void leave();

    String describe() const;

private:
    const std::shared_ptr<JoinSpillBudgetShare> join_share;
    const size_t num_streams = 1;
    const size_t total_streams = 1;
    const size_t min_bytes = 0;

    const QueryJoinSpillBudgetPtr query_budget;
    const size_t budget_bytes;
    const size_t own_threshold_bytes;

    std::once_flag joined;
    std::atomic<bool> counted{false};
};

}
