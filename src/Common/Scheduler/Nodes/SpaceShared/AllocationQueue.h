#pragma once

#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/IAllocationQueue.h>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/options.hpp>

#include <mutex>
#include <exception>


namespace DB
{

/// Manages a set of resource allocations (e.g. memory reservations) for queries sharing the same workload.
///
/// Three types of requests that may be scheduled:
/// - increase: (a) running or (b) pending allocation (allocated=0)
/// - decrease: (c) running allocation
class AllocationQueue final : public IAllocationQueue
{
    static constexpr Int64 default_max_queued = std::numeric_limits<Int64>::max();
public:
    AllocationQueue(EventQueue & event_queue_, const SchedulerNodeInfo & info_, Int64 max_queued_ = default_max_queued);
    ~AllocationQueue() override;

    std::string_view getTypeName() const override;
    void insertAllocation(ResourceAllocation & allocation, ResourceCost initial_size) override;
    void increaseAllocation(ResourceAllocation & allocation, ResourceCost increase_size, bool non_evicting) override;
    void decreaseAllocation(ResourceAllocation & allocation, ResourceCost decrease_size) override;
    void setReclaimable(ResourceAllocation & allocation, ResourceCost reclaimable_total) override;
    void setSpillHeadroom(ResourceAllocation & allocation, ResourceCost allocation_headroom) override;
    ResourceCost requestSpill(ResourceAllocation & allocation, ResourceCost max_bytes) override;
    void finishSpill(ResourceAllocation & allocation, ResourceCost settled_bytes, ResourceCost reclaimable_total) override;
    void removeAllocation(ResourceAllocation & allocation) override;
    void cancelPendingAllocation(ResourceAllocation & allocation) override;
    void purgeQueue() override;
    void propagateUpdate(ISpaceSharedNode &, Update &&) override;
    void approveIncrease() override;
    void approveDecrease() override;
    ResourceAllocation * selectAllocationToKill(IncreaseRequest & killer, ResourceCost limit, String & details) override;
    ResourceAllocation * selectAllocationToSpill(ResourceCost at_least, ResourceCost headroom_limit, String & details) override;
    void processActivation() override;
    void attachChild(const SchedulerNodePtr &) override;
    void removeChild(ISchedulerNode *) override;
    ISchedulerNode * getChild(const String &) override;
    void updateMinMaxAllocated(ResourceCost new_value) override;
    std::pair<UInt64, Int64> getQueueLengthAndSize();
    void updateQueueLimit(Int64 value);

    UInt64 getRejects() const;
    UInt64 getPending() const;

private:
    bool setIncrease();
    bool setDecrease();
    /// Publishes the increase and decrease changed by a settings update, then unlocks `lock` and propagates.
    void propagateAfterSettingsUpdate(std::unique_lock<std::mutex> & lock);
    void approveIncrease(IncreaseRequest & request);
    bool approveDecrease(DecreaseRequest & request); /// Returns true if `increase` changed; the caller propagates it after releasing `mutex`.
    void updateFairKey(ResourceAllocation & allocation, ResourceCost new_key);
    /// Derives uncommitted capacity from the absolute estimate and current reservation. Requires `mutex`.
    static ResourceCost getAvailableReclaimable(const ResourceAllocation & allocation);
    /// Accounts for the capacity change after updating the allocation. Requires `mutex`.
    bool applyReclaimable(const ResourceAllocation & allocation, ResourceCost previous_available);
    void ensureUsable() const;

    /// Protects all the following fields.
    /// Never propagate() while holding it: a parent limit can re-enter `selectAllocationToKill`, which locks it.
    mutable std::mutex mutex;

    Int64 max_queued; /// Limit on the number of pending allocation

    bool is_not_usable = false; /// true after purgeQueue() to prevent new requests
    std::exception_ptr cancel_error; /// preallocated exception for cancelling requests

    ResourceAllocation::PendingList pending_allocations; /// Pending new allocations
    ResourceAllocation::RunningSet running_allocations; /// Currently running (not pending) allocations
    ResourceAllocation::IncreasingSet increasing_allocations; /// Allocations with pending increase request
    ResourceAllocation::DecreasingList decreasing_allocations; /// Allocations with pending decrease request
    ResourceAllocation::RemovingList removing_allocations; /// Allocations to remove

    size_t last_unique_id = 0;
    ResourceCost pending_allocations_size = 0;
    ResourceCost pending_reclaimable_delta = 0; /// Net change to uncommitted capacity, drained and propagated in `processActivation`.
    ResourceCost pending_spilled_settled_bytes = 0; /// Credits to retire on activation, together with pending decreases.
    ResourceCost pending_headroom_delta = 0; /// Net change to the headroom of the allocations, drained and propagated with `pending_reclaimable_delta`.

    UInt64 rejects = 0; /// Number of rejected allocations
};

}
