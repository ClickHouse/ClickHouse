#pragma once

#include <Common/Scheduler/ResourceAllocation.h>
#include <Common/Scheduler/ISpaceSharedNode.h>

#include <atomic>
#include <limits>

namespace DB
{

/// Queue used for holding pending and running resource allocations.
/// It is a leaf node of the scheduling hierarchy that queries interact with to create and manage their allocations.
class IAllocationQueue : public ISpaceSharedNode
{
public:
    IAllocationQueue(EventQueue & event_queue_, const SchedulerNodeInfo & info_)
        : ISpaceSharedNode(event_queue_, info_)
    {}

    /// Adds a new allocation to be managed by this queue.
    /// If `initial_size` is zero, the allocation starts running immediately.
    /// Otherwise the allocation is pending until the scheduler approves it
    /// via `ResourceAllocation::increaseApproved`.
    /// Throws an exception if the allocation is invalid or rejected.
    /// May call `ResourceAllocation::allocationFailed` if the allocation is rejected later.
    virtual void insertAllocation(ResourceAllocation & allocation, ResourceCost initial_size) = 0;

    /// Requests to increase the size of a running allocation by `increase_size`.
    /// The request is processed by the scheduler thread.
    /// On approval `ResourceAllocation::increaseApproved` will be called.
    /// `increase_size` must be positive. A `non_evicting` increase may be refused instead, see `IncreaseRequest::non_evicting`.
    virtual void increaseAllocation(ResourceAllocation & allocation, ResourceCost increase_size, bool non_evicting) = 0;

    /// Requests to decrease the size of a running allocation by `decrease_size`.
    /// The request is processed by the scheduler thread.
    /// On approval `ResourceAllocation::decreaseApproved` will be called.
    /// An allocation may stay alive at zero — use `removeAllocation` to remove it.
    /// `decrease_size` must be positive.
    virtual void decreaseAllocation(ResourceAllocation & allocation, ResourceCost decrease_size) = 0;

    /// Reports the amount of this allocation's size that can be spilled or discarded on request.
    /// `reclaimable_total` is an absolute total (not a delta), including bytes already requested for spilling.
    /// Availability is computed by clamping it to the current size, subtracting outstanding requests, and clamping at zero.
    /// Advisory: never blocks and never fails. The per-subtree `reclaimable` aggregate is updated on the
    /// scheduler thread and propagated to the root; the scheduler uses it to choose spill victims.
    virtual void setReclaimable(ResourceAllocation & allocation, ResourceCost reclaimable_total) = 0;

    /// Reports how much memory the spills of the allocation's reclaimable memory need on top of what it holds.
    /// An absolute total, sent before the `setReclaimable` or `finishSpill` it goes with. Advisory like them.
    virtual void setSpillHeadroom(ResourceAllocation & allocation, ResourceCost allocation_headroom) = 0;

    /// Scheduler-thread-only: reserve up to `max_bytes` of the allocation's uncommitted capacity,
    /// propagate the credit to every ancestor, and deliver `ResourceAllocation::spillAllocation`.
    /// Returns the issued amount, or zero if the candidate no longer has available capacity.
    virtual ResourceCost requestSpill(ResourceAllocation & allocation, ResourceCost max_bytes) = 0;

    /// The reply to `ResourceAllocation::spillAllocation`: the query finished handling the spill request.
    /// `settled_bytes` retires the claim, independently of the amount actually freed.
    /// `reclaimable_total` supplies the current absolute estimate, used to recompute uncommitted capacity.
    /// Publish reservation decreases before this reply; increase approval need not precede the reply.
    virtual void finishSpill(ResourceAllocation & allocation, ResourceCost settled_bytes, ResourceCost reclaimable_total) = 0;

    /// Requests to remove an allocation from the queue.
    /// The removal is processed asynchronously by the scheduler thread.
    /// For pending allocations, `ResourceAllocation::allocationFailed` will be called.
    /// For running allocations, any pending increase is cancelled and a decrease to zero is enqueued
    /// (if a decrease is already pending, it is updated in-place to become a removal).
    /// On completion `ResourceAllocation::decreaseApproved` (with `removing_allocation=true`) will be called.
    virtual void removeAllocation(ResourceAllocation & allocation) = 0;

    /// Requests to cancel an allocation only if it is still pending (e.g. on an admission timeout).
    /// If it is pending, it is removed asynchronously by the scheduler thread, which calls
    /// `ResourceAllocation::allocationFailed` unless the allocation is admitted first.
    /// An admitted allocation is kept: `ResourceAllocation::increaseApproved` has been or will be called.
    /// Either way, exactly one of these two callbacks tells the owner the outcome.
    virtual void cancelPendingAllocation(ResourceAllocation & allocation) = 0;

    /// Kills all the resource allocations in the queue, fails all pending requests
    /// and marks the queue as unusable. Any further calls will throw an exception.
    /// Can only be called from the scheduler thread.
    virtual void purgeQueue() = 0;

    /// Called by a limit on the scheduler thread, see `IncreaseRequest::non_evicting`.
    void refuseIncrease(IncreaseRequest & request)
    {
        request.refused = true;
        scheduleActivation();
    }

    /// `min_max_allocated`, the lowest `max_memory` of the workloads above, for readers that do not lock the queue.
    std::atomic<ResourceCost> published_hard_limit{std::numeric_limits<ResourceCost>::max()};
};

}
