#pragma once

#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/ISpaceSharedNode.h>


namespace DB
{

/// Limits the total amount of allocated resource by all the children nodes.
/// If `evict` is true, an increase that would violate the limit initiates eviction of a running allocation.
/// Otherwise, the increase is blocked until enough resource is released (e.g. query slots are never evicted).
class AllocationLimit final : public ISpaceSharedNode
{
    static constexpr ResourceCost default_max_allocated = std::numeric_limits<ResourceCost>::max();
public:
    AllocationLimit(EventQueue & event_queue_, const SchedulerNodeInfo & info_, ResourceCost max_allocated_,
        ResourceCost soft_limit_ = default_max_allocated, bool evict_ = true);
    ~AllocationLimit() override;
    void updateLimit(UInt64 new_max_allocated);
    [[nodiscard]] ResourceCost getLimit() const;
    /// Sets the soft limit — the threshold above which the node asks reclaimable allocations to spill.
    /// Must run on the scheduler thread. A value >= `max_allocated` disables spilling (the default).
    void updateSoftLimit(ResourceCost new_soft_limit);
    [[nodiscard]] ResourceCost getSoftLimit() const;

    // ISchedulerNode
    [[nodiscard]] std::string_view getTypeName() const override;
    void attachChild(const std::shared_ptr<ISchedulerNode> & child_) override;
    void removeChild(ISchedulerNode * child_) override;
    ISchedulerNode * getChild(const String & child_name) override;

    // ISpaceSharedNode
    ResourceAllocation * selectAllocationToKill(IncreaseRequest & killer, ResourceCost limit, String & details) override;
    ResourceAllocation * selectAllocationToSpill(ResourceCost at_least, ResourceCost headroom_limit, String & details) override;
    void approveIncrease() override;
    void approveDecrease() override;
    void propagateUpdate(ISpaceSharedNode & from_child, Update && update) override;
    void updateMinMaxAllocated(ResourceCost new_value) override;

private:
    bool setIncrease(IncreaseRequest * new_increase, bool reapply_constraint);
    void kill(IncreaseRequest & killer, ResourceAllocation & victim, const String & details);
    bool setDecrease(DecreaseRequest * new_decrease);

    /// Must run without a queue mutex held. Pending decreases defer evaluation until their approval.
    void checkSoftLimit();
    /// Usage above which the node asks for spills: the soft limit, or lower, to keep the headroom that the
    /// spills under this node need free below `max_allocated`. Disabled spilling stays disabled.
    ResourceCost getSpillThreshold() const;

    ResourceCost max_allocated = default_max_allocated;
    ResourceCost soft_limit = default_max_allocated; /// Spill threshold; `>= max_allocated` means disabled.
    bool checking_soft_limit = false; /// Synchronous spill registration can reenter this limit.

    /// Whether running allocations may be evicted to satisfy an increase that would violate the limit
    const bool evict = true;

    /// Allocation that is being killed (if any)
    ResourceAllocation * allocation_to_kill = nullptr;

    SpaceSharedNodePtr child;
};

}
