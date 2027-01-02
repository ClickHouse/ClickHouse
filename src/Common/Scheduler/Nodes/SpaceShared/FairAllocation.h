#pragma once

#include <Common/Scheduler/ISpaceSharedNode.h>

namespace DB
{

/// Enforces a max-min fairness among its children nodes.
class FairAllocation final : public ISpaceSharedNode
{
public:
    FairAllocation(EventQueue & event_queue_, const SchedulerNodeInfo & info_);
    ~FairAllocation() override;

    // ISchedulerNode
    [[nodiscard]] std::string_view getTypeName() const override;
    void attachChild(const std::shared_ptr<ISchedulerNode> & child_base) override;
    void removeChild(ISchedulerNode * child_base) override;
    ISchedulerNode * getChild(const String & child_name) override;

    // ISpaceSharedNode
    ResourceAllocation * selectAllocationToKill(IncreaseRequest & killer, ResourceCost limit, String & details) override;
    ResourceAllocation * selectAllocationToSpill(ResourceCost at_least, String & details) override;
    void approveIncrease() override;
    void approveDecrease() override;
    void propagateUpdate(ISpaceSharedNode & from_child, Update && update) override;
    void updateMinMaxAllocated(ResourceCost new_value) override;
    void updateAdmissionQueueing(bool new_value) override;
    [[nodiscard]] ResourceCost getLowerPrecedenceAllocated(const ISpaceSharedNode &, ResourceCost) const override { return 0; }

private:
    bool setIncrease(ISpaceSharedNode & from_child, IncreaseRequest * new_increase, bool detach_child);
    bool setDecrease(ISpaceSharedNode & from_child, DecreaseRequest * new_decrease, bool detach_child);
    void updateKey(ISpaceSharedNode & from_child, IncreaseRequest * new_increase, bool detach_child);
    void selectIncrease();
    void syncReclaimableMembership(ISpaceSharedNode & from_child, bool detach_child);

    RunningSetByUsage running_children; /// Children with currently running allocations
    PendingSetByUsage pending_children; /// Children with pending allocation increase request
    IncreasingSetByUsage increasing_children; /// Children with running allocation increase request
    DecreasingList decreasing_children; /// Children with decrease request
    ReclaimableSetByUsage reclaimable_children; /// Children with `reclaimable > 0`, ordered by usage.
    size_t tie_breaker = 0; /// Unique id generator for tie breaking in ordering

    ISpaceSharedNode * increase_child = nullptr; /// Child that requested the current `increase`
    ISpaceSharedNode * decrease_child = nullptr; /// Child that requested the current `decrease`
    std::unordered_map<String, SpaceSharedNodePtr> children; // basename -> child
};

}
