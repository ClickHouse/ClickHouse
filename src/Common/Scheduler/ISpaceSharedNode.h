#pragma once

#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/ISchedulerNode.h>
#include <Common/Scheduler/EventQueue.h>
#include <Common/Scheduler/ResourceAllocation.h>
#include <Common/Scheduler/IncreaseRequest.h>
#include <Common/Scheduler/DecreaseRequest.h>

#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>
#include <boost/intrusive/options.hpp>


namespace DB
{

/// Base class for all scheduler nodes that manage space-shared resource.
/// NOTE: All fields and methods can only be accessed from the scheduler thread.
///
/// Reclaimable-memory / spilling invariants (maintained by all subclasses):
///  - Node aggregates and child sets are scheduler-thread-only. Per-allocation counters and the
///      queue's allocation sets are protected by the queue mutex.
///  - `reclaimable` sums the uncommitted capacity of allocations, each clamped at zero. Changes travel
///      one leaf-to-root path as `Update::reclaimable_delta`, adding to every ancestor (cost O(depth)).
///  - `reclaiming` counts issued but unsettled bytes, including requests not yet executing. Issuance
///      propagates synchronously from the queue to the root; completion or removal propagates the opposite delta.
///  - `ResourceAllocation::reclaimable` retains the absolute estimate, including outstanding requests.
///      Its contribution to node `reclaimable` is `max(0, min(reclaimable, allocated) - reclaiming)`.
///      `reclaiming` can exceed `allocated` until a request is settled.
///  - Spilling never blocks the increase chain. Only the hard limit (`AllocationLimit::max_allocated`)
///      can null out `increase`; a soft-limit breach merely issues a `spillAllocation` signal.
///  - Spill victim selection (`selectAllocationToSpill`) follows one root-to-leaf path, like the kill path
///      (`selectAllocationToKill`), unless no spill under a node fits its headroom limit (see `headroom`).
///  - Fail-close: if nothing on the chosen path is reclaimable, no spill is issued and the hard limit
///      remains the sole enforcement mechanism (reclaimable == 0 everywhere reproduces today's behavior).
///  - Membership follows positive uncommitted capacity. Child sets preserve workload ordering;
///      queues order allocations by their uncommitted reclaimable bytes.
///  - `headroom` sums the memory that the spills of the allocations need on top of what they hold
///      (`ResourceAllocation::headroom`), propagated as `Update::headroom_delta` like `reclaimable_delta`.
///      `AllocationLimit` spills early enough to keep it free under `max_allocated`, and the victim
///      selection skips allocations whose headroom does not fit, trying the next child instead.
class ISpaceSharedNode : public ISchedulerNode
{
public:
    explicit ISpaceSharedNode(EventQueue & event_queue_, const SchedulerNodeInfo & info_ = {})
        : ISchedulerNode(event_queue_, info_)
    {}

    ResourceCost allocated = 0; /// Currently allocated amount of resource under this node.
    size_t allocations = 0; /// Number of currently running allocations under this node.
    ResourceCost reclaimable = 0; /// Sum of uncommitted capacity available for new spill requests (advisory).
    ResourceCost reclaiming = 0; /// Bytes requested for spilling but not yet settled, including requests not yet executing.
    ResourceCost headroom = 0; /// Memory that the spills of the allocations under this node need on top of what they hold.

    /// Requests to be processed next from the node or its children.
    /// Keeping these fields up-to-date is part of request processing and activation logic
    /// and MUST be done in the scheduler thread exclusively.
    IncreaseRequest * increase = nullptr;
    DecreaseRequest * decrease = nullptr;

    /// Minimum of the limits on allocated resource for all parent nodes (AllocationLimit::max_allocated).
    /// Required to reject impossible pending allocations and avoid infinite blocking.
    ResourceCost min_max_allocated = std::numeric_limits<ResourceCost>::max();

    /// Updates min_max_allocated and recursively propagates to children.
    /// Called when a child is attached or when AllocationLimit::max_allocated changes.
    virtual void updateMinMaxAllocated(ResourceCost new_value) = 0;

    struct Update
    {
        ISpaceSharedNode * attached = nullptr; /// Attached node (may be not an immediate child) or nullptr if no node attached
        ISpaceSharedNode * detached = nullptr; /// Detached node (may be not an immediate child) or nullptr if no node detached
        std::optional<IncreaseRequest *> increase; /// New increase request or nullptr if no more increase requests, null_opt means no change
        std::optional<DecreaseRequest *> decrease; /// New decrease request or nullptr if no more decrease requests, null_opt means no change
        ResourceCost reclaimable_delta = 0; /// Change to `reclaimable` to add on every node on the path to the root.
        ResourceCost reclaiming_delta = 0; /// Positive on issuance, negative on settlement.
        ResourceCost headroom_delta = 0; /// Change to `headroom` to add on every node on the path to the root.

        explicit operator bool() const
        {
            return attached || detached || increase || decrease || reclaimable_delta != 0 || reclaiming_delta != 0 || headroom_delta != 0;
        }

        Update & setAttached(ISpaceSharedNode * new_attached) & noexcept { attached = new_attached; return *this; }
        Update & setDetached(ISpaceSharedNode * new_detached) & noexcept { detached = new_detached; return *this; }
        Update & setIncrease(IncreaseRequest * new_increase) & noexcept { increase = new_increase; return *this; }
        Update & setDecrease(DecreaseRequest * new_decrease) & noexcept { decrease = new_decrease; return *this; }
        Update & setReclaimableDelta(ResourceCost value) & noexcept { reclaimable_delta = value; return *this; }
        Update & setReclaimingDelta(ResourceCost value) & noexcept { reclaiming_delta = value; return *this; }
        Update & setHeadroomDelta(ResourceCost value) & noexcept { headroom_delta = value; return *this; }
        Update & resetAttached() & noexcept { attached = nullptr; return *this; }
        Update & resetDetached() & noexcept { detached = nullptr; return *this; }
        Update & resetIncrease() & noexcept { increase = std::nullopt; return *this; }
        Update & resetDecrease() & noexcept { decrease = std::nullopt; return *this; }

        // To keep Update().setXXX() methods usable in rvalue context and avoid copies
        Update && setAttached(ISpaceSharedNode * new_attached) && noexcept { attached = new_attached; return std::move(*this); }
        Update && setDetached(ISpaceSharedNode * new_detached) && noexcept { detached = new_detached; return std::move(*this); }
        Update && setIncrease(IncreaseRequest * new_increase) && noexcept { increase = new_increase; return std::move(*this); }
        Update && setDecrease(DecreaseRequest * new_decrease) && noexcept { decrease = new_decrease; return std::move(*this); }
        Update && setReclaimableDelta(ResourceCost value) && noexcept { reclaimable_delta = value; return std::move(*this); }
        Update && setReclaimingDelta(ResourceCost value) && noexcept { reclaiming_delta = value; return std::move(*this); }
        Update && setHeadroomDelta(ResourceCost value) && noexcept { headroom_delta = value; return std::move(*this); }
        Update && resetAttached() && noexcept { attached = nullptr; return std::move(*this); }
        Update && resetDetached() && noexcept { detached = nullptr; return std::move(*this); }
        Update && resetIncrease() && noexcept { increase = std::nullopt; return std::move(*this); }
        Update && resetDecrease() && noexcept { decrease = std::nullopt; return std::move(*this); }

        // For debugging purposes only
        [[nodiscard]] String toString() const
        {
            return fmt::format("{{ attached={}, detached={}, increase={}, decrease={}, reclaimable_delta={}, reclaiming_delta={}, headroom_delta={} }}",
                attached ? attached->getPath() : "nullptr",
                detached ? detached->getPath() : "nullptr",
                increase ? (*increase ? (*increase)->allocation.id : "nullptr") : "no_change",
                decrease ? (*decrease ? (*decrease)->allocation.id : "nullptr") : "no_change",
                reclaimable_delta,
                reclaiming_delta,
                headroom_delta);
        }
    };

    /// Propagate updates from a child to this node.
    /// It is called when child's requests is changed or canceled (set to nullptr) or a subtree structure is changed.
    /// Recursively propagates to parents if necessary.
    virtual void propagateUpdate(ISpaceSharedNode & from_child, Update && update) = 0;

    /// Approves and removes current `increase` from this node or its children.
    /// Updates `increase` field to the next request to be processed.
    /// Recursively propagates to children if necessary.
    virtual void approveIncrease() = 0;
    virtual void approveDecrease() = 0;

    /// Returns allocation to be killed from this node or its children to approve a `killer` increase request.
    /// NOTE: It is important to keep killing order opposite to acquire ordering.
    /// This means that allocation policies of every node should have:
    ///     -- acquire order -->
    ///  A0 A1 A2 A3 A4 A5 A6 A7 A8 - ResourceAllocations
    ///    <-- killing order --
    virtual ResourceAllocation * selectAllocationToKill(IncreaseRequest & killer, ResourceCost limit, String & details) = 0;

    /// Returns an allocation that should be asked to spill (reclaim) `at_least` bytes, or nullptr if this
    /// subtree has no uncommitted reclaimable memory whose spill needs at most `headroom_limit` bytes on
    /// top of what it holds. Selection follows workload ordering through available subtrees and chooses
    /// the allocation with the most available bytes in the selected queue.
    virtual ResourceAllocation * selectAllocationToSpill(ResourceCost at_least, ResourceCost headroom_limit, String & details) = 0;

    /// For parent only. Sets the usage key.
    void setUsageKey(double value, size_t tie_breaker)
    {
        chassert(!running_hook.is_linked());
        chassert(!increasing_hook.is_linked());
        usage_key.first = value;
        usage_key.second = tie_breaker;
    }

    /// For parent only. Checks the usage key.
    [[nodiscard]] bool usageKeyEquals(double value) const
    {
        return usage_key.first == value;
    }

    /// For parent only. Checks the child state.
    [[nodiscard]] bool isPending() const noexcept { return pending_hook.is_linked(); }
    [[nodiscard]] bool isRunning() const noexcept { return running_hook.is_linked(); }
    [[nodiscard]] bool isIncreasing() const noexcept { return increasing_hook.is_linked(); }
    [[nodiscard]] bool isDecreasing() const noexcept { return decreasing_hook.is_linked(); }

    /// For parent only. True iff this child is currently listed in the parent's reclaimable-filtered set.
    /// This holds exactly when `reclaimable > 0` (and the child is attached).
    [[nodiscard]] bool isReclaimable() const noexcept { return reclaimable_hook.is_linked(); }

    void apply(Update & update)
    {
        if (update.attached)
        {
            allocated += update.attached->allocated;
            allocations += update.attached->allocations;
            reclaimable += update.attached->reclaimable;
            reclaiming += update.attached->reclaiming;
            headroom += update.attached->headroom;
        }
        if (update.detached)
        {
            allocated -= update.detached->allocated;
            allocations -= update.detached->allocations;
            reclaimable -= update.detached->reclaimable;
            reclaiming -= update.detached->reclaiming;
            headroom -= update.detached->headroom;
        }
        reclaimable += update.reclaimable_delta;
        reclaiming += update.reclaiming_delta;
        headroom += update.headroom_delta;
        chassert(reclaiming >= 0 && reclaimable >= 0 && headroom >= 0);
        ++updates;
    }

    void apply(IncreaseRequest & request)
    {
        allocated += request.size;
        ++increases;
        if (request.kind == IncreaseRequest::Kind::Initial || request.kind == IncreaseRequest::Kind::Pending)
        {
            // Note this results in a lag for Kind::Initial.
            // They are admitted earlier, but we count them here to avoid unnecessary complexity.
            ++allocations;
            ++admits;
        }
    }

    void apply(DecreaseRequest & request)
    {
        allocated -= request.size;
        ++decreases;
        if (request.removing_allocation)
        {
            chassert(allocations > 0); // Must have been admitted via `apply(IncreaseRequest)` first
            --allocations;
            ++removes;
        }
    }

    void countKiller(ISpaceSharedNode & limit)
    {
        ++killers;
        if (this != &limit && parent)
            castParent().countKiller(limit);
    }

    void countVictim(ISpaceSharedNode & limit)
    {
        ++victims;
        if (this != &limit && parent)
            castParent().countVictim(limit);
    }

    /// Introspection counters
    UInt64 updates = 0;
    UInt64 increases = 0;
    UInt64 decreases = 0;
    UInt64 admits = 0;
    UInt64 removes = 0;
    UInt64 killers = 0;
    UInt64 victims = 0;
    UInt64 spills = 0; /// Number of `spillAllocation` signals issued from this node (soft-limit breaches).

private:
    /// Hooks for intrusive data structures
    boost::intrusive::set_member_hook<> pending_hook;
    boost::intrusive::set_member_hook<> running_hook;
    boost::intrusive::set_member_hook<> increasing_hook;
    boost::intrusive::list_member_hook<> decreasing_hook;
    boost::intrusive::set_member_hook<> reclaimable_hook; /// Linked iff `reclaimable > 0` and attached.
    using PendingHook    = boost::intrusive::member_hook<ISpaceSharedNode, boost::intrusive::set_member_hook<>, &ISpaceSharedNode::pending_hook>;
    using RunningHook    = boost::intrusive::member_hook<ISpaceSharedNode, boost::intrusive::set_member_hook<>, &ISpaceSharedNode::running_hook>;
    using IncreasingHook = boost::intrusive::member_hook<ISpaceSharedNode, boost::intrusive::set_member_hook<>, &ISpaceSharedNode::increasing_hook>;
    using DecreasingHook = boost::intrusive::member_hook<ISpaceSharedNode, boost::intrusive::list_member_hook<>, &ISpaceSharedNode::decreasing_hook>;
    using ReclaimableHook = boost::intrusive::member_hook<ISpaceSharedNode, boost::intrusive::set_member_hook<>, &ISpaceSharedNode::reclaimable_hook>;

    /// Keys and comparators for intrusive sets
    std::pair<double, size_t> usage_key{-1, 0};  /// (allocated + increase.size) / weight and tie breaker
    struct ByUsage { bool operator()(const ISpaceSharedNode & lhs, const ISpaceSharedNode & rhs) const noexcept { return lhs.usage_key < rhs.usage_key; } };
    struct ByPrecedence { bool operator()(const ISpaceSharedNode & lhs, const ISpaceSharedNode & rhs) const noexcept { return lhs.info.precedence < rhs.info.precedence; } };

protected:
    /// Intrusive data structures for managing sets of nodes for parent nodes (e.g. PrecedenceAllocation and FairAllocation)
    /// We use intrusive structures to avoid allocations during scheduling (we might be under memory pressure)
    using RunningSetByUsage = boost::intrusive::set<ISpaceSharedNode, RunningHook, boost::intrusive::compare<ByUsage>>;
    using PendingSetByUsage = boost::intrusive::set<ISpaceSharedNode, PendingHook, boost::intrusive::compare<ByUsage>>;
    using RunningSetByPrecedence = boost::intrusive::set<ISpaceSharedNode, RunningHook, boost::intrusive::compare<ByPrecedence>>;
    using IncreasingSetByUsage = boost::intrusive::set<ISpaceSharedNode, IncreasingHook, boost::intrusive::compare<ByUsage>>;
    using IncreasingSetByPrecedence = boost::intrusive::set<ISpaceSharedNode, IncreasingHook, boost::intrusive::compare<ByPrecedence>>;
    using DecreasingList = boost::intrusive::list<ISpaceSharedNode, DecreasingHook>;

    /// Reclaimable-filtered ordering sets: a parallel set holding only children with `reclaimable > 0`,
    /// kept in the SAME order as the corresponding running set so that the spill victim (the top of the
    /// reclaimable set) matches the kill order. See `selectAllocationToSpill`.
    using ReclaimableSetByUsage = boost::intrusive::set<ISpaceSharedNode, ReclaimableHook, boost::intrusive::compare<ByUsage>>;
    using ReclaimableSetByPrecedence = boost::intrusive::set<ISpaceSharedNode, ReclaimableHook, boost::intrusive::compare<ByPrecedence>>;

    [[nodiscard]] ISpaceSharedNode & castParent() const
    {
        return static_cast<ISpaceSharedNode &>(*parent);
    }

    void propagate(Update && update)
    {
        castParent().propagateUpdate(*this, std::move(update));
    }
};

using SpaceSharedNodePtr = std::shared_ptr<ISpaceSharedNode>;

}
