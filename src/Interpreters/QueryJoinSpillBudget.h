#pragma once

#include <base/types.h>

#include <atomic>
#include <memory>
#include <mutex>

namespace DB
{

class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;

/// The spill budget the spill-capable hash joins of a query share, never below the join's own threshold.
/// While the memory of the query is at or over it, each join may keep an equal share of it in memory.
class QueryJoinSpillBudget
{
public:
    QueryJoinSpillBudget(size_t budget_bytes_, size_t own_threshold_bytes_);
    /// The budget of a shard of the join of `join_budget_`, which `num_streams_` of its `total_streams_` streams build:
    /// the join is counted once, and the shard may keep its part of the share of the join, but not less than
    /// `min_share_bytes_` or the whole share if it is less.
    QueryJoinSpillBudget(
        std::shared_ptr<QueryJoinSpillBudget> join_budget_, size_t num_streams_, size_t total_streams_, size_t min_share_bytes_);
    ~QueryJoinSpillBudget();

    /// The bytes the join may keep now: 0 when the memory of its query is under the budget, or when an equal share
    /// would not be below the join's own threshold. Counts the join in the thread group of the caller on the first call.
    size_t getShareWhenOverBudget();

    /// The join holds nothing that it could spill any more (switched to `MergeJoin`, or failed). Idempotent.
    /// A shard does not leave: its join is counted until the budget of the join is destroyed.
    void leave();

    String describe() const;

private:
    const std::shared_ptr<QueryJoinSpillBudget> join_budget;
    const size_t num_streams = 1;
    const size_t total_streams = 1;
    const size_t min_share_bytes = 0;

    const size_t budget_bytes;
    const size_t own_threshold_bytes;

    std::once_flag joined;
    /// The thread group of the first caller, set inside `joined`; null outside of a query.
    ThreadGroupPtr group;
    std::atomic<bool> counted{false};
};

}
