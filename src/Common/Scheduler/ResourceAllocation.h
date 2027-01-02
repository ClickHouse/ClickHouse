#pragma once

#include <exception>
#include <utility>
#include <Common/Scheduler/IncreaseRequest.h>
#include <Common/Scheduler/DecreaseRequest.h>

#include <boost/core/noncopyable.hpp>
#include <boost/intrusive/set_hook.hpp>
#include <boost/intrusive/list_hook.hpp>

namespace DB
{

class ISpaceSharedNode;
class IAllocationQueue;
class AllocationQueue;

/// Represents a resource allocation that could change its size during its lifetime.
/// Both increase and decrease of size are done through interaction with IAllocationQueue.
/// The first increase is from zero size (i.e. new allocation).
/// The last decrease is to zero size (i.e. free allocation).
/// Only one pending request of each type is allowed at a time.
/// When resource is exhausted, scheduler may kill the allocation.
class ResourceAllocation : public boost::noncopyable
{
public:
    explicit ResourceAllocation(IAllocationQueue & queue_, const String & id_ = {}, Int32 eviction_score_ = 0)
        : queue(queue_), id(id_), eviction_score(eviction_score_), increase(*this), decrease(*this)
    {}

    virtual ~ResourceAllocation();

    /// Previously requested increase is approved. It is called from the scheduler thread.
    virtual void increaseApproved(const IncreaseRequest & increase) = 0;

    /// A limit refused the previously requested non-evicting increase, see `IncreaseRequest::non_evicting`. It is called from the
    /// scheduler thread, and only for an allocation that asks for such increases.
    virtual void increaseRefused() {}

    /// Previously requested decrease is approved. It is called from the scheduler thread.
    virtual void decreaseApproved(const DecreaseRequest & decrease) = 0;

    /// Scheduler threads calls this method when queue is about to be destructed or pending allocation is cancelled.
    virtual void allocationFailed(const std::exception_ptr & reason) = 0;

    /// Scheduler asks this allocation to be completely released.
    /// IMPORTANT: it is called from the scheduler thread and must be fast,
    /// just triggering procedure, not doing the kill itself.
    virtual void killAllocation(const std::exception_ptr & reason) = 0;

    /// Scheduler asks this allocation to reclaim at least `additional_bytes` of its size soon
    /// IMPORTANT: it is called from the scheduler thread and must be fast - just record the request
    virtual void spillAllocation(ResourceCost additional_bytes) = 0;

    /// Marks that the scheduler has asked this allocation to be killed. Returns false if it already has, so
    /// `killAllocation` is signalled at most once. Scheduler thread only.
    bool requestKill() noexcept { return !std::exchange(kill_requested, true); }

    IAllocationQueue & queue; /// Queue that manages this allocation.
    String const id; /// ID of this allocation for introspection purposes.
    Int32 const eviction_score; /// Eviction priority: higher values are evicted first when the resource is under pressure (0 by default). Immutable after construction, so the scheduler thread can read it safely.

private:
    friend class AllocationQueue;

    bool kill_requested = false; /// See `requestKill`.
    ResourceCost allocated = 0; /// Currently allocated.
    bool admitted = false; /// True once `apply(IncreaseRequest)` has incremented `allocations` in the hierarchy for this allocation.
    ResourceCost reclaiming = 0; /// Bytes requested for spilling but not yet settled, including requests not yet executing.
    /// Last absolute estimate, including outstanding requests; retained even when larger than `allocated`.
    ResourceCost reclaimable = 0;
    bool cancel_only_if_pending = false; /// The pending removal is a `cancelPendingAllocation`. Guarded by the queue mutex.

    IncreaseRequest increase;
    DecreaseRequest decrease;

    /// Hooks required for integration with AllocationQueue.
    boost::intrusive::list_member_hook<> pending_hook;
    boost::intrusive::set_member_hook<> running_hook;
    boost::intrusive::set_member_hook<> increasing_hook;
    boost::intrusive::list_member_hook<> decreasing_hook;
    boost::intrusive::list_member_hook<> removing_hook;
    using PendingHook    = boost::intrusive::member_hook<ResourceAllocation, boost::intrusive::list_member_hook<>, &ResourceAllocation::pending_hook>;
    using RunningHook    = boost::intrusive::member_hook<ResourceAllocation, boost::intrusive::set_member_hook<>, &ResourceAllocation::running_hook>;
    using IncreasingHook = boost::intrusive::member_hook<ResourceAllocation, boost::intrusive::set_member_hook<>, &ResourceAllocation::increasing_hook>;
    using DecreasingHook = boost::intrusive::member_hook<ResourceAllocation, boost::intrusive::list_member_hook<>, &ResourceAllocation::decreasing_hook>;
    using RemovingHook   = boost::intrusive::member_hook<ResourceAllocation, boost::intrusive::list_member_hook<>, &ResourceAllocation::removing_hook>;

    /// Keys for intrusive sets
    /// NOTE: Can only be accessed under queue.mutex as it is used in ordering, allocation.mutex is not needed.
    size_t unique_id = 0; /// Unique id for tie breaking in ordering.
    ResourceCost fair_key = 0; /// Currently allocated plus pending increase minus outstanding spill requests.

    /// One ordering by (`eviction_score`, `fair_key`, `unique_id`): the next increase is the first of
    /// `increasing_allocations`, the eviction and spill victims are the last of `running_allocations`.
    /// `fair_key` is mutable: erase the allocation before changing it and re-insert it afterwards.
    /// NOTE: called outside of the scheduler thread and thus requires queue.mutex
    struct ByKey { bool operator()(const auto & lhs, const auto & rhs) const noexcept { return std::tie(lhs.eviction_score, lhs.fair_key, lhs.unique_id) < std::tie(rhs.eviction_score, rhs.fair_key, rhs.unique_id); } };

    /// Intrusive data structures for managing allocations
    /// We use intrusive structures to avoid allocations during scheduling (we might be under memory pressure)
    using PendingList    = boost::intrusive::list<ResourceAllocation, PendingHook>;
    using RunningSet     = boost::intrusive::set<ResourceAllocation, RunningHook, boost::intrusive::compare<ByKey>>;
    using IncreasingSet  = boost::intrusive::set<ResourceAllocation, IncreasingHook, boost::intrusive::compare<ByKey>>;
    using DecreasingList = boost::intrusive::list<ResourceAllocation, DecreasingHook>;
    using RemovingList   = boost::intrusive::list<ResourceAllocation, RemovingHook>;
};

}
