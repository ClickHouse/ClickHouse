#include <Interpreters/QueryJoinSpillBudget.h>

#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/formatReadable.h>

#include <fmt/format.h>

#include <algorithm>

namespace DB
{

QueryJoinSpillBudget::QueryJoinSpillBudget(size_t budget_bytes_, size_t own_threshold_bytes_)
    : budget_bytes(std::max(budget_bytes_, own_threshold_bytes_))
    , own_threshold_bytes(own_threshold_bytes_)
{
}

QueryJoinSpillBudget::QueryJoinSpillBudget(
    std::shared_ptr<QueryJoinSpillBudget> join_budget_, size_t num_streams_, size_t total_streams_, size_t min_share_bytes_)
    : join_budget(std::move(join_budget_))
    , num_streams(std::max<size_t>(1, num_streams_))
    , total_streams(std::max<size_t>(num_streams, total_streams_))
    , min_share_bytes(min_share_bytes_)
    , budget_bytes(join_budget->budget_bytes)
    , own_threshold_bytes(join_budget->own_threshold_bytes)
{
}

QueryJoinSpillBudget::~QueryJoinSpillBudget()
{
    leave();
}

size_t QueryJoinSpillBudget::getShareWhenOverBudget()
{
    if (join_budget)
    {
        const size_t share = join_budget->getShareWhenOverBudget();
        return share ? std::max<size_t>({1, share / total_streams * num_streams, std::min(share, min_share_bytes)}) : 0;
    }

    std::call_once(joined, [this]
    {
        group = CurrentThread::getGroup();
        if (group)
        {
            group->spill_capable_hash_joins.fetch_add(1, std::memory_order_relaxed);
            counted.store(true, std::memory_order_release);
        }
    });

    if (!counted.load(std::memory_order_acquire))
        return 0;

    const size_t share = budget_bytes / std::max<size_t>(1, group->spill_capable_hash_joins.load(std::memory_order_relaxed));
    if (share >= own_threshold_bytes)
        return 0;

    if (group->memory_tracker.get() < static_cast<Int64>(budget_bytes))
        return 0;

    return share;
}

void QueryJoinSpillBudget::leave()
{
    if (join_budget)
        return;

    /// A join that leaves before its first insert must not be counted by a later call.
    std::call_once(joined, [] {});
    if (counted.exchange(false, std::memory_order_acq_rel))
        group->spill_capable_hash_joins.fetch_sub(1, std::memory_order_relaxed);
}

String QueryJoinSpillBudget::describe() const
{
    if (join_budget)
        return fmt::format("{}, a shard of {} of {} streams", join_budget->describe(), num_streams, total_streams);

    if (!counted.load(std::memory_order_acquire))
        return fmt::format("budget {}", ReadableSize(budget_bytes));

    return fmt::format(
        "query memory {}, budget {}, shared by {} joins",
        ReadableSize(group->memory_tracker.get()),
        ReadableSize(budget_bytes),
        group->spill_capable_hash_joins.load(std::memory_order_relaxed));
}

}
