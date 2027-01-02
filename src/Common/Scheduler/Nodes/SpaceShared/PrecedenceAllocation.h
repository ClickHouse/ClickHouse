#pragma once

#include <Common/Scheduler/ISpaceSharedNode.h>

namespace DB
{

/// Enforces a precedence among its children nodes.
class PrecedenceAllocation final : public ISpaceSharedNode
{
public:
    PrecedenceAllocation(EventQueue & event_queue_, const SchedulerNodeInfo & info_);
    ~PrecedenceAllocation() override;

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
    [[nodiscard]] ResourceCost getLowerPrecedenceAllocated(const ISpaceSharedNode & from_child, ResourceCost below) const override;

private:
    bool setIncrease(ISpaceSharedNode & from_child, IncreaseRequest * new_increase, bool detach_child);
    bool setDecrease(ISpaceSharedNode & from_child, DecreaseRequest * new_decrease, bool detach_child);
    bool selectIncrease(); /// Selects `increase_child` and `increase`. Returns true iff `increase` changed
    void syncReclaimableMembership(ISpaceSharedNode & from_child, bool detach_child);

    /// Ordering by precedence. Used for both running and increasing children for consistent ordering.
    /// NOTE: According to IWorkloadNode::updateRequiresDetach() any change in precedence will lead to child
    /// NOTE: detach and reattach, thus we may assume keys to be constant.
    RunningSetByPrecedence running_children; /// Children with currently running allocations
    IncreasingSetByPrecedence increasing_children; /// Children with pending increase request
    DecreasingList decreasing_children; /// Children with pending decrease request
    ReclaimableSetByPrecedence reclaimable_children; /// Children with `reclaimable > 0`, ordered by precedence.

    ISpaceSharedNode * increase_child = nullptr; /// Child that requested the current `increase`
    ISpaceSharedNode * decrease_child = nullptr; /// Child that requested the current `decrease`
    /// Keyed by node, not by name: a workload may have the same name as an internal node next to it (e.g. `p1_fair`)
    std::unordered_map<ISchedulerNode *, SpaceSharedNodePtr> children;
};

}
