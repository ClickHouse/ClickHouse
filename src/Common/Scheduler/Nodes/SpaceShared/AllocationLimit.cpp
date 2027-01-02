#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationLimit.h>
#include <Common/Scheduler/IAllocationQueue.h>
#include <Common/Scheduler/Debug.h>
#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <base/scope_guard.h>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int RESOURCE_LIMIT_EXCEEDED;
}

AllocationLimit::AllocationLimit(EventQueue & event_queue_, const SchedulerNodeInfo & info_, ResourceCost max_allocated_,
    ResourceCost soft_limit_, bool evict_, ResourceCost admission_limit_)
    : ISpaceSharedNode(event_queue_, info_)
    , max_allocated(max_allocated_)
    , soft_limit(soft_limit_)
    , admission_limit(admission_limit_)
    , evict(evict_)
{}

AllocationLimit::~AllocationLimit()
{
    // We need to clear `parent` in child to avoid dangling references
    if (child)
        removeChild(child.get());
}

void AllocationLimit::updateLimit(UInt64 new_max_allocated)
{
    max_allocated = new_max_allocated;
    // Propagate new effective limit to children
    if (!child)
        return;
    child->updateMinMaxAllocated(std::min(min_max_allocated, max_allocated));
    // WARNING: We do not force eviction here in cases there is no pending increase request to simplify logic.
    // WARNING: Eventually on the first increase request the limit will be applied.
    if (setIncrease(child->increase, true))
        propagate(Update().setIncrease(increase));
}

ResourceCost AllocationLimit::getLimit() const
{
    return max_allocated;
}

void AllocationLimit::updateSoftLimit(ResourceCost new_soft_limit)
{
    soft_limit = new_soft_limit;
    // Lowering the soft limit below the current usage should take effect promptly, and raising it may end
    // an active spill episode. Re-evaluate now (we are on the scheduler thread, no queue mutex held).
    checkSoftLimit();
}

ResourceCost AllocationLimit::getSoftLimit() const
{
    return soft_limit;
}

void AllocationLimit::updateAdmissionLimit(ResourceCost new_admission_limit)
{
    admission_limit = new_admission_limit;
    if (!child)
        return;
    child->updateAdmissionQueueing(childAdmissionQueueing());
    // A blocked new allocation may be admitted now, or the current one may have to wait
    if (setIncrease(child->increase, true) && parent)
        propagate(Update().setIncrease(increase));
}

ResourceCost AllocationLimit::getAdmissionLimit() const
{
    return admission_limit;
}

std::string_view AllocationLimit::getTypeName() const { return "allocation_limit"; }

void AllocationLimit::attachChild(const std::shared_ptr<ISchedulerNode> & child_)
{
    child = std::static_pointer_cast<ISpaceSharedNode>(child_);
    child->setParentNode(this);
    child->updateMinMaxAllocated(std::min(min_max_allocated, max_allocated));
    propagateUpdate(*child, Update()
        .setAttached(child.get())
        .setIncrease(child->increase)
        .setDecrease(child->decrease));
    child->updateAdmissionQueueing(childAdmissionQueueing());
}

void AllocationLimit::removeChild(ISchedulerNode * child_)
{
    if (child.get() != child_)
        return;
    propagateUpdate(*child, Update()
        .setDetached(child.get())
        .setIncrease(nullptr)
        .setDecrease(nullptr));
    child->setParentNode(nullptr);
    child->updateMinMaxAllocated(std::numeric_limits<ResourceCost>::max());
    child->updateAdmissionQueueing(false);
    child.reset();
}

ISchedulerNode * AllocationLimit::getChild(const String & child_name)
{
    if (child && child->basename == child_name)
        return child.get();
    return nullptr;
}

ResourceAllocation * AllocationLimit::selectAllocationToKill(IncreaseRequest & killer, ResourceCost limit, String & details)
{
    if (!child)
        return nullptr;
    return child->selectAllocationToKill(killer, limit, details);
}

ResourceAllocation * AllocationLimit::selectAllocationToSpill(ResourceCost at_least, String & details)
{
    if (!child)
        return nullptr;
    return child->selectAllocationToSpill(at_least, details);
}

void AllocationLimit::checkSoftLimit()
{
    if (checking_soft_limit)
        return;

    checking_soft_limit = true;
    SCOPE_EXIT({ checking_soft_limit = false; });

    while (!decrease && reclaimable > 0 && allocated > soft_limit)
    {
        ResourceCost need = allocated - soft_limit - reclaiming;
        if (need <= 0)
            break;

        String details;
        ResourceAllocation * victim = selectAllocationToSpill(need, details);
        if (!victim)
            break;

        SCHED_DBG("{} -- spilling(allocated={}, soft={}, need={}, available={}, victim={})",
            getPath(), allocated, soft_limit, need, reclaimable, victim->id);
        if (victim->queue.requestSpill(*victim, need) > 0)
            ++spills;
    }
}

void AllocationLimit::approveIncrease()
{
    SCHED_DBG("{} -- approveIncrease({})", getPath(), increase->allocation.id);
    chassert(increase);
    apply(*increase);
    increase = nullptr;
    child->approveIncrease();
    setIncrease(child->increase, false);

    // `allocated` grew — a soft-limit breach may now warrant a spill. Safe: the child's `approveIncrease`
    // has returned, so no AllocationQueue mutex is held.
    checkSoftLimit();
}

void AllocationLimit::approveDecrease()
{
    SCHED_DBG("{} -- approveDecrease({})", getPath(), decrease->allocation.id);

    chassert(decrease);
    apply(*decrease);

    // Check if allocation being killed released all its resources
    if (&decrease->allocation == allocation_to_kill && decrease->removing_allocation)
        allocation_to_kill = nullptr;

    {
        // Descendant spill registration must not evaluate this limit with an incomplete decrease chain.
        const bool was_checking = std::exchange(checking_soft_limit, true);
        SCOPE_EXIT({ checking_soft_limit = was_checking; });
        decrease = nullptr;

        IncreaseRequest * old_increase = increase;
        child->approveDecrease();
        setDecrease(child->decrease);
        // Check if we can now process pending increase request in case it was not changed (e.g. other allocation was decreased here)
        // NOTE: if increase was changed, it is already propagated in approveDecrease()
        // Publish the next decrease with it: a parent limit is inside its own approval and has no decrease of its own.
        if (old_increase == increase && setIncrease(child->increase, true))
            propagate(Update().setIncrease(increase).setDecrease(decrease));
    }

    // Re-evaluate the soft limit after the release. Safe: the child's `approveDecrease` has returned, so no
    // AllocationQueue mutex is held.
    checkSoftLimit();
}

void AllocationLimit::propagateUpdate(ISpaceSharedNode & from_child, Update && update)
{
    SCHED_DBG("{} -- propagateUpdate(from_child={}, update={})", getPath(), from_child.basename, update.toString());
    chassert(&from_child == child.get());
    apply(update);
    // Spill updates propagate outside queue locks. Pure increase relays may hold a queue lock
    // and must not enter victim selection here.
    const bool spill_changed = update.reclaimable_delta != 0 || update.reclaiming_delta != 0;
    const bool structure_changed = update.attached || update.detached;
    bool reapply_constraint = false;
    if (update.attached)
        reapply_constraint = true;
    if (update.detached)
    {
        // The victim referenced by `allocation_to_kill` might be anywhere inside the detached
        // subtree, and `purgeQueue` will fail its owner via `fail_reason` without driving a
        // `removing_allocation=true` decrease back up to clear this pointer through
        // `approveDecrease`. The pointer can therefore outlive the allocation it points at.
        // Comparing against `&allocation_to_kill->queue` would dereference that dangling
        // pointer (heap-use-after-free observed by ASan in
        // `test_cancel_query_with_memory_reservation`).
        //
        // Clear unconditionally on any subtree detach: aggregate counters (`allocated`,
        // `allocations`) are already kept consistent by `apply(Update)` decrementing by the
        // detached subtree's totals, so the only state that can survive incorrectly is this
        // per-victim pointer. If the increase that drove the original kill is still alive, the
        // next `setIncrease(..., reapply_constraint=true)` below picks a fresh victim. The
        // previously-issued `killAllocation` is harmless if its target has already cleaned up.
        allocation_to_kill = nullptr;
        reapply_constraint = true;
    }
    // Publish the decrease BEFORE evaluating the increase: the eviction decision in `setIncrease` skips
    // victim selection while a release is in flight below, so when a single update carries both a decrease
    // and an increase, the decrease must be visible first.
    if (update.decrease)
    {
        if (setDecrease(*update.decrease))
            update.setDecrease(decrease);
        else
            update.resetDecrease();
    }
    if (update.increase || reapply_constraint)
    {
        // Without an explicit increase, re-evaluate the child's current one: a blocked increase is not in `increase`.
        if (setIncrease(update.increase ? *update.increase : child->increase, reapply_constraint))
            update.setIncrease(increase);
        else
            update.resetIncrease();
    }
    if (parent && update)
        propagate(std::move(update));

    if (spill_changed || structure_changed)
        checkSoftLimit();
}

void AllocationLimit::kill(IncreaseRequest & killer, ResourceAllocation & victim, const String & details)
{
    // Another limit may have already asked this allocation to release.
    if (!victim.requestKill())
        return;
    SCHED_DBG("{} -- killing(allocated={}, increase_size={}, max={}, increasing={}, killing={})",
        getPath(), allocated, killer.size, max_allocated, killer.allocation.id, victim.id);
    victim.killAllocation(std::make_exception_ptr(
        Exception(ErrorCodes::RESOURCE_LIMIT_EXCEEDED,
            "Workload '{}' limit is hit for resource '{}': {}", getWorkloadName(), getResourceName(), details)));

    // Introspection
    killer.allocation.queue.countKiller(*this);
    victim.queue.countVictim(*this);
}

bool AllocationLimit::setIncrease(IncreaseRequest * new_increase, bool reapply_constraint)
{
    if (!new_increase)
    {
        // There is no increase request to satisfy anymore, so forget any victim we were
        // reclaiming from. The killer increase that selected `allocation_to_kill` is gone — its
        // requester finished, was killed, or (for a never-admitted self-kill, e.g. a query with no
        // `reserve_memory` that hits the limit on its first increase) was removed via the local
        // path in `AllocationQueue::processActivation`, which never drives a `removing_allocation`
        // decrease up to `approveDecrease`. Leaving the pointer set would make the next over-limit
        // increase see a non-null `allocation_to_kill`, skip issuing a fresh kill, and block forever
        // (observed as a 600s timeout in `test_scheduler_memory::test_max_memory_limit`). This must
        // run before the early return below, because in the self-kill case both `increase` and
        // `new_increase` are already `nullptr`. Any previously-issued `killAllocation` is harmless
        // if its target has already cleaned up.
        allocation_to_kill = nullptr;
    }

    if (!reapply_constraint && increase == new_increase)
        return false;
    IncreaseRequest * old_increase = increase;
    if (new_increase)
    {
        if (new_increase->kind == IncreaseRequest::Kind::Pending && allocated > admission_limit
            && !new_increase->allocation.exempt_from_admission_threshold
            && getEqualOrHigherPrecedenceAllocated(*new_increase) > admission_limit)
        {
            // A new allocation waits until the resource it may not evict drops to the admission threshold
            increase = nullptr;
        }
        else if (allocated + new_increase->size > max_allocated)
        {
            // Limit would be violated, so we have to reclaim resource (unless eviction is disabled).
            // Do not select a victim while a decrease is pending below: `allocated` still contains
            // memory that is about to be released, so the eviction may be unnecessary. The increase
            // stays blocked, and every decrease approval re-runs this via `reapply_constraint`; once
            // the releases prove insufficient and no decrease is pending, the eviction fires, or the increase is refused.
            if (new_increase->non_evicting && decrease == nullptr)
                new_increase->allocation.queue.refuseIncrease(*new_increase);
            else if (evict && !allocation_to_kill && decrease == nullptr)
            {
                String details;
                allocation_to_kill = selectAllocationToKill(*new_increase, max_allocated, details);
                if (allocation_to_kill)
                    kill(*new_increase, *allocation_to_kill, details);
            }
            // Block until there is enough resource to process child's increase request
            increase = nullptr;
        }
        else
            increase = child->increase; // Can safely process child's increase request
    }
    else
        increase = nullptr; // No more increase requests

    return increase != old_increase;
}

ResourceCost AllocationLimit::getEqualOrHigherPrecedenceAllocated(const IncreaseRequest & request) const
{
    // Evicting requires this limit to be enforced, otherwise nothing can be taken from anyone
    if (!evict || max_allocated == default_max_allocated)
        return allocated;
    // Every node aggregates its subtree, so one walk up from the queue subtracts what may be evicted
    ResourceCost lower = 0;
    for (const ISpaceSharedNode * node = &request.allocation.queue; node != this;)
    {
        chassert(node->parent);
        const auto & parent_node = static_cast<const ISpaceSharedNode &>(*node->parent);
        lower = parent_node.getLowerPrecedenceAllocated(*node, lower);
        node = &parent_node;
    }
    return allocated - lower;
}

bool AllocationLimit::setDecrease(DecreaseRequest * new_decrease)
{
    if (decrease == new_decrease)
        return false;
    decrease = new_decrease;
    return true;
}

void AllocationLimit::updateMinMaxAllocated(ResourceCost new_value)
{
    min_max_allocated = new_value;
    if (child)
        child->updateMinMaxAllocated(std::min(min_max_allocated, max_allocated));
}

void AllocationLimit::updateAdmissionQueueing(bool new_value)
{
    admission_queueing = new_value;
    if (child)
        child->updateAdmissionQueueing(childAdmissionQueueing());
}

}
