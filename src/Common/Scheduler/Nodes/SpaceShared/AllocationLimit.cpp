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
    ResourceCost soft_limit_, bool evict_)
    : ISpaceSharedNode(event_queue_, info_)
    , max_allocated(max_allocated_)
    , soft_limit(soft_limit_)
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
    /// A query with `reserve_memory = 0` is running but not yet in its ancestors' running sets.
    /// If only non-admitted consumers hold memory, there is no other query that can release it.
    if (allocations == 0 && killer.kind == IncreaseRequest::Kind::Initial && child->increase == &killer)
    {
        details = fmt::format("The first increase for {} exceeds the limit of {} with {} already consumed.",
            killer.size, limit, consumed);
        return &killer.allocation;
    }
    return child->selectAllocationToKill(killer, limit, details);
}

ResourceAllocation * AllocationLimit::selectAllocationToSpill(ResourceCost at_least, String & details)
{
    if (!child)
        return nullptr;
    return child->selectAllocationToSpill(at_least, details);
}

void AllocationLimit::setUnattributed(ResourceCost bytes)
{
    chassert(bytes >= 0);
    if (bytes == unattributed)
        return;

    Update update;
    update.consumed_delta = bytes - unattributed;
    unattributed = bytes;
    propagateUpdate(*child, std::move(update));
}

void AllocationLimit::checkSoftLimit()
{
    if (checking_soft_limit)
        return;

    checking_soft_limit = true;
    SCOPE_EXIT({ checking_soft_limit = false; });

    while (!decrease && reclaimable > 0 && soft_limit < max_allocated && getUsage() > soft_limit)
    {
        ResourceCost need = getUsage() - soft_limit - reclaiming;
        if (need <= 0)
            break;

        String details;
        ResourceAllocation * victim = selectAllocationToSpill(need, details);
        if (!victim)
            break;

        SCHED_DBG("{} -- spilling(usage={}, soft={}, need={}, available={}, victim={})",
            getPath(), getUsage(), soft_limit, need, reclaimable, victim->id);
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
    const bool reapply_constraint = update.attached || update.detached || update.consumed_delta;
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

    if (spill_changed || reapply_constraint)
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
        if (new_increase->size > max_allocated - getUsage())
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
                {
                    kill(*new_increase, *allocation_to_kill, details);
                    // A never-admitted request that killed itself holds nothing in `allocated`, so there is
                    // no release to wait for. Its withdrawal is local to the queue and may publish the next
                    // queued increase directly, without passing a null increase or a removing decrease
                    // here, so a kept marker would block that increase without ever killing it.
                    // Re-evaluating the same request selects it again, and `requestKill` suppresses the duplicate kill.
                    if (allocation_to_kill == &new_increase->allocation && new_increase->kind == IncreaseRequest::Kind::Initial)
                        allocation_to_kill = nullptr;
                }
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

}
