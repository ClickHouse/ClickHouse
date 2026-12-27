#include <Common/Scheduler/Nodes/SpaceShared/FairAllocation.h>
#include <Common/Scheduler/Debug.h>
#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SCHEDULER_NODE;
}

FairAllocation::FairAllocation(EventQueue & event_queue_, const SchedulerNodeInfo & info_)
    : ISpaceSharedNode(event_queue_, info_)
{}

FairAllocation::~FairAllocation()
{
    // We need to clear `parent` in children to avoid dangling references
    while (!children.empty())
        removeChild(children.begin()->second.get());
}

std::string_view FairAllocation::getTypeName() const { return "fair_allocation"; }

void FairAllocation::attachChild(const std::shared_ptr<ISchedulerNode> & child_base)
{
    SpaceSharedNodePtr child = std::static_pointer_cast<ISpaceSharedNode>(child_base);
    if (auto [it, inserted] = children.emplace(child->basename, child); !inserted)
        throw Exception(
            ErrorCodes::INVALID_SCHEDULER_NODE,
            "Can't add another child with the same path: {}",
            it->second->getPath());
    child->setParentNode(this);
    child->updateMinMaxAllocated(min_max_allocated);
    child->setUsageKey(-1, 0); // force key update
    propagateUpdate(*child, Update()
        .setAttached(child.get())
        .setIncrease(child->increase)
        .setDecrease(child->decrease));
    child->updateAdmissionQueueing(admission_queueing);
}

void FairAllocation::removeChild(ISchedulerNode * child_base)
{
    if (auto iter = children.find(child_base->basename); iter != children.end())
    {
        SpaceSharedNodePtr child = iter->second;
        propagateUpdate(*child, Update()
            .setDetached(child.get())
            .setIncrease(nullptr)
            .setDecrease(nullptr));
        child->setUsageKey(-1, 0); // do not leave garbage
        child->setParentNode(nullptr);
        child->updateMinMaxAllocated(std::numeric_limits<ResourceCost>::max());
        child->updateAdmissionQueueing(false);
        children.erase(iter);
    }
}

ISchedulerNode * FairAllocation::getChild(const String & child_name)
{
    if (auto iter = children.find(child_name); iter != children.end())
        return iter->second.get();
    return nullptr;
}

ResourceAllocation * FairAllocation::selectAllocationToKill(IncreaseRequest & killer, ResourceCost limit, String & details)
{
    // Cases to consider:
    // 1. Killer is not part of this node.
    //    - decision to kill was already taken by the parent.
    //    - propagate down to the largest child (victim).
    // 2. Killer is part of this node but from a different child than the victim child.
    //    - this node is the least common ancestor of killer and victim.
    //    - we should enforce fairness rules and prevent killing that make allocation less fair.
    //    - computing it exactly is expensive and tricky, so we only distinguish two cases:
    //      a) running allocation always kills.
    //      b) pending allocation never kills. // TODO(serxa): this should be improved for better isolation
    // 3. Killer is part of the victim child.
    //    - we are above the least common ancestor of killer and victim.
    //    - propagate down, decision will be taken lower in the tree.

    // A child that holds nothing frees nothing: skip it unless the killer is inside it.
    // The set is ordered by usage, including a pending increase, so such a child may be the last.
    auto it = std::find_if(running_children.rbegin(), running_children.rend(),
        [&](const ISpaceSharedNode & child) { return child.allocated > 0 || child.increase == &killer; });
    if (it == running_children.rend())
        return nullptr;
    ISpaceSharedNode & victim_child = *it;

    // Case 2b. Different children pending allocation never kill each other to avoid thrashing.
    // Keep it simple for now. Otherwise, allocations from different children may keep killing each other.
    // TODO(serxa): More sophisticated handling and tolerance rules preventing thrashing are required.
    // These rules should take into account:
    // - fair shares based on `limit` (expensive to compute in a hierarchy);
    // - and accumulated unfairness in term of ResourceCost * Time (requires tracking time).
    // - tolerance thresholds limiting the unfairness.
    if (killer.kind == IncreaseRequest::Kind::Pending && &killer == increase && victim_child.increase != &killer)
        return nullptr;

    /// Kill the allocation from the largest child. It is the last as the set is ordered by usage.
    return victim_child.selectAllocationToKill(killer, limit, details);
}

void FairAllocation::approveIncrease()
{
    chassert(increase);
    // Child approval can synchronously propagate a new selection back to this node.
    auto & approved_child = *increase_child;
    SCHED_DBG("{} -- approveIncrease(child={}, id={}, size={})",
        getPath(), approved_child.basename, increase->allocation.id, increase->size);
    apply(*increase);
    increase = nullptr;
    approved_child.approveIncrease();
    setIncrease(approved_child, approved_child.increase, false);
}

void FairAllocation::approveDecrease()
{
    chassert(decrease);
    auto & approved_child = *decrease_child;
    SCHED_DBG("{} -- approveDecrease(child={}, id={}, size={})",
        getPath(), approved_child.basename, decrease->allocation.id, decrease->size);
    apply(*decrease);
    decrease = nullptr;
    approved_child.approveDecrease();
    IncreaseRequest * old_increase = increase;
    setDecrease(approved_child, approved_child.decrease, false);
    // The decrease lowered the usage of the child, so another child may now be the next to serve
    selectIncrease();
    // The parent must see the pending `decrease` before it evaluates the increase
    if (increase != old_increase && parent)
        propagate(Update().setIncrease(increase).setDecrease(decrease));
}

void FairAllocation::propagateUpdate(ISpaceSharedNode & from_child, Update && update)
{
    SCHED_DBG("{} -- propagateUpdate(from_child={}, update={})", getPath(), from_child.basename, update.toString());
    apply(update);
    if (update.attached || update.detached || update.increase)
    {
        if (setIncrease(from_child, update.increase ? *update.increase : from_child.increase, update.detached == &from_child))
            update.setIncrease(increase);
        else
            update.resetIncrease();
    }
    if (update.decrease)
    {
        if (setDecrease(from_child, *update.decrease, update.detached == &from_child))
            update.setDecrease(decrease);
        else
            update.resetDecrease();
    }
    // Availability updates can change membership without changing the usage key.
    syncReclaimableMembership(from_child, update.detached == &from_child);
    if (parent && update)
        propagate(std::move(update));
}

bool FairAllocation::setIncrease(ISpaceSharedNode & from_child, IncreaseRequest * new_increase, bool detach_child)
{
    updateKey(from_child, new_increase, detach_child);

    IncreaseRequest * old_increase = increase;
    selectIncrease();
    return old_increase != increase;
}

void FairAllocation::selectIncrease()
{
    // To avoid thrashing we first serve running allocation increase requests, then pending ones
    increase_child = !increasing_children.empty() ?
        &*increasing_children.begin() :
        (!pending_children.empty() ? &*pending_children.begin() : nullptr);
    if (admission_queueing && increasing_children.empty())
    {
        // A pending request held back by the admission threshold must not hide an exempt one of another child
        for (auto & child : pending_children)
        {
            if (child.increase->allocation.exempt_from_admission_threshold)
            {
                increase_child = &child;
                break;
            }
        }
    }
    increase = increase_child ? increase_child->increase : nullptr;
}

bool FairAllocation::setDecrease(ISpaceSharedNode & from_child, DecreaseRequest * new_decrease, bool detach_child)
{
    updateKey(from_child, from_child.increase, detach_child);

    // Update intrusive list of decreasing children
    if (from_child.isDecreasing())
    {
        if (!new_decrease)
            decreasing_children.erase(decreasing_children.iterator_to(from_child));
    }
    else if (new_decrease)
        decreasing_children.push_back(from_child);

    // Update current decrease request
    DecreaseRequest * old_decrease = decrease;
    decrease_child = decreasing_children.empty() ? nullptr : &*decreasing_children.begin();
    decrease = decrease_child ? decrease_child->decrease : nullptr;
    return old_decrease != decrease;
}

void FairAllocation::updateKey(ISpaceSharedNode & from_child, IncreaseRequest * new_increase, bool detach_child)
{
    if (detach_child)
    {
        SCHED_DBG("{} -- updateKey(detach_child={}): child is detached, reset key", getPath(), from_child.basename);
        // Remove from intrusive sets
        if (from_child.isIncreasing())
            increasing_children.erase(increasing_children.iterator_to(from_child));
        if (from_child.isPending())
            pending_children.erase(pending_children.iterator_to(from_child));
        if (from_child.isRunning())
            running_children.erase(running_children.iterator_to(from_child));
        return;
    }
    // Key calculation follows several principles.
    // - Isolation: We take into account increase request size to make sure huge increase request will kill itself, not allocations from other workloads.
    // - Weights: We normalize by weight to achieve fair division according to weights.
    // - Pending: We only take into account increase requests of non-pending allocations, because pending allocations do not consume resources yet.
    ResourceCost increase_size = new_increase && new_increase->kind != IncreaseRequest::Kind::Pending ? new_increase->size : 0;
    double new_key = double(from_child.allocated + increase_size) / from_child.info.weight;
    if (!from_child.usageKeyEquals(new_key))
    {
        SCHED_DBG("{} -- updateKey(from_child={}, new_increase={}): key = {}, allocated = {}, weight = {}, increase.size = {}",
            getPath(), from_child.basename, new_increase ? new_increase->allocation.id : String(),
            new_key, from_child.allocated, from_child.info.weight, increase_size);

        // Remove from intrusive sets to update the key
        if (from_child.isIncreasing())
            increasing_children.erase(increasing_children.iterator_to(from_child));
        if (from_child.isPending())
            pending_children.erase(pending_children.iterator_to(from_child));
        if (from_child.isRunning())
            running_children.erase(running_children.iterator_to(from_child));
        // Re-key an existing reclaimable member in lockstep. Membership changes (0<->>0)
        // are handled separately by `syncReclaimableMembership`; here we only preserve ordering for a
        // child that is already listed.
        bool reclaimable_member = from_child.isReclaimable();
        if (reclaimable_member)
            reclaimable_children.erase(reclaimable_children.iterator_to(from_child));

        ++tie_breaker;
        from_child.setUsageKey(new_key, tie_breaker);

        // Reinsert into intrusive sets
        if (new_increase)
        {
            if (new_increase->kind == IncreaseRequest::Kind::Pending)
                pending_children.insert(from_child);
            else
                increasing_children.insert(from_child);
        }
        if (from_child.allocations > 0)
            running_children.insert(from_child);
        if (reclaimable_member)
            reclaimable_children.insert(from_child);
    }
    else // The key has not been changed - do less work if possible (this is the common case on approve)
    {
        if (!from_child.isIncreasing())
        {
            if (new_increase && new_increase->kind != IncreaseRequest::Kind::Pending)
                increasing_children.insert(from_child);
        }
        else if (!(new_increase && new_increase->kind != IncreaseRequest::Kind::Pending))
            increasing_children.erase(increasing_children.iterator_to(from_child));

        if (!from_child.isPending())
        {
            if (new_increase && new_increase->kind == IncreaseRequest::Kind::Pending)
                pending_children.insert(from_child);
        }
        else if (!(new_increase && new_increase->kind == IncreaseRequest::Kind::Pending))
            pending_children.erase(pending_children.iterator_to(from_child));

        if (!from_child.isRunning())
        {
            if (from_child.allocations > 0)
                running_children.insert(from_child);
        }
        else if (from_child.allocations == 0)
            running_children.erase(running_children.iterator_to(from_child));
    }
}

void FairAllocation::syncReclaimableMembership(ISpaceSharedNode & from_child, bool detach_child)
{
    bool should_be_member = !detach_child && from_child.reclaimable > 0;
    bool is_member = from_child.isReclaimable();
    if (should_be_member && !is_member)
        reclaimable_children.insert(from_child); // Uses the child's current (valid) usage key
    else if (!should_be_member && is_member)
        reclaimable_children.erase(reclaimable_children.iterator_to(from_child));
}

ResourceAllocation * FairAllocation::selectAllocationToSpill(ResourceCost at_least, String & details)
{
    if (reclaimable_children.empty())
        return nullptr; // No reclaimable child in this subtree — fail-close.
    // Descend into the highest-usage reclaimable child (the tail), matching the kill order.
    return reclaimable_children.rbegin()->selectAllocationToSpill(at_least, details);
}

void FairAllocation::updateMinMaxAllocated(ResourceCost new_value)
{
    min_max_allocated = new_value;
    for (auto & [name, child] : children)
        child->updateMinMaxAllocated(min_max_allocated);
}

void FairAllocation::updateAdmissionQueueing(bool new_value)
{
    admission_queueing = new_value;
    for (auto & [name, child] : children)
        child->updateAdmissionQueueing(admission_queueing);
    IncreaseRequest * old_increase = increase;
    selectIncrease();
    if (old_increase != increase && parent)
        propagate(Update().setIncrease(increase));
}

}
