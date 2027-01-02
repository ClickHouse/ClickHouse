#include <Interpreters/QueryJoinSpillBudget.h>

#include <Interpreters/JoinParameters.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/formatReadable.h>

#include <fmt/format.h>

#include <algorithm>

namespace DB
{

JoinSpillBudgetShare::JoinSpillBudgetShare(QueryJoinSpillBudgetPtr query_budget_, size_t budget_bytes_, size_t own_threshold_bytes_)
    : query_budget(std::move(query_budget_))
    , budget_bytes(std::max(budget_bytes_, own_threshold_bytes_))
    , own_threshold_bytes(own_threshold_bytes_)
{
}

JoinSpillBudgetShare::JoinSpillBudgetShare(
    std::shared_ptr<JoinSpillBudgetShare> join_share_, size_t num_streams_, size_t total_streams_, size_t min_bytes_)
    : join_share(std::move(join_share_))
    , num_streams(std::max<size_t>(1, num_streams_))
    , total_streams(std::max<size_t>(num_streams, total_streams_))
    , min_bytes(min_bytes_)
    , query_budget(join_share->query_budget)
    , budget_bytes(join_share->budget_bytes)
    , own_threshold_bytes(join_share->own_threshold_bytes)
{
}

JoinSpillBudgetShare::~JoinSpillBudgetShare()
{
    leave();
}

std::shared_ptr<JoinSpillBudgetShare> JoinSpillBudgetShare::tryCreate(const JoinParameters & parameters, size_t own_threshold_bytes)
{
    if (!parameters.query_spill_budget || !parameters.max_bytes_in_query_before_external_join || !own_threshold_bytes)
        return nullptr;

    return std::make_shared<JoinSpillBudgetShare>(
        parameters.query_spill_budget, parameters.max_bytes_in_query_before_external_join, own_threshold_bytes);
}

size_t JoinSpillBudgetShare::getBytesWhenOverBudget()
{
    if (join_share)
    {
        const size_t share = join_share->getBytesWhenOverBudget();
        return share ? std::max<size_t>({1, share / total_streams * num_streams, std::min(share, min_bytes)}) : 0;
    }

    std::call_once(joined, [this]
    {
        query_budget->num_joins.fetch_add(1, std::memory_order_relaxed);
        counted.store(true, std::memory_order_release);
    });

    if (!counted.load(std::memory_order_acquire))
        return 0;

    const size_t share = budget_bytes / std::max<size_t>(1, query_budget->num_joins.load(std::memory_order_relaxed));
    if (share >= own_threshold_bytes)
        return 0;

    if (getCurrentQueryMemoryUsage() < static_cast<Int64>(budget_bytes))
        return 0;

    return share;
}

void JoinSpillBudgetShare::leave()
{
    if (join_share)
        return;

    /// A join that leaves before its first insert must not be counted by a later call.
    std::call_once(joined, [] {});
    if (counted.exchange(false, std::memory_order_acq_rel))
        query_budget->num_joins.fetch_sub(1, std::memory_order_relaxed);
}

String JoinSpillBudgetShare::describe() const
{
    if (join_share)
        return fmt::format("{}, a shard of {} of {} streams", join_share->describe(), num_streams, total_streams);

    return fmt::format(
        "query memory {}, budget {}, shared by {} joins",
        ReadableSize(getCurrentQueryMemoryUsage()),
        ReadableSize(budget_bytes),
        query_budget->num_joins.load(std::memory_order_relaxed));
}

}
