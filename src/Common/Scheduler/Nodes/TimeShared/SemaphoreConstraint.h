#pragma once

#include <Common/Scheduler/ISchedulerNode.h>
#include <Common/Scheduler/ISchedulerConstraint.h>
#include <Common/Scheduler/Debug.h>

#include <memory>
#include <mutex>
#include <limits>
#include <utility>

namespace DB
{

/*
 * Limited concurrency constraint.
 * Blocks if either number of concurrent in-flight requests exceeds `max_requests`, or their total cost exceeds `max_cost`
 */
class SemaphoreConstraint final : public ISchedulerConstraint
{
    static constexpr Int64 default_max_requests = std::numeric_limits<Int64>::max();
    static constexpr Int64 default_max_cost = std::numeric_limits<Int64>::max();
public:
    explicit SemaphoreConstraint(EventQueue & event_queue_, const SchedulerNodeInfo & info_ = {}, Int64 max_requests_ = default_max_requests, Int64 max_cost_ = default_max_cost)
        : ISchedulerConstraint(event_queue_, info_)
        , max_requests(max_requests_)
        , max_cost(max_cost_)
    {}

    ~SemaphoreConstraint() override
    {
        // We need to clear `parent` in child to avoid dangling references
        if (child)
            removeChild(child.get());
    }

    std::string_view getTypeName() const override { return "inflight_limit"; }

    void attachChild(const std::shared_ptr<ISchedulerNode> & child_) override
    {
        // Take ownership
        child = std::static_pointer_cast<ITimeSharedNode>(child_);
        child->setParentNode(this);

        // Activate if required
        if (child->isActive())
            activateChild(*child);
    }

    void removeChild(ISchedulerNode * child_) override
    {
        if (child.get() == child_)
        {
            {
                std::unique_lock lock(mutex);
                child_active = false; // deactivate
            }
            flushThroughputOnDeactivation();
            child->setParentNode(nullptr); // detach
            child.reset();
        }
    }

    ISchedulerNode * getChild(const String & child_name) override
    {
        if (child->basename == child_name)
            return child.get();
        return nullptr;
    }

    std::pair<ResourceRequest *, bool> dequeueRequest() override
    {
        if (unlikely(limit_lowered))
        {
            // The parent still counts this node active, but the lowered limit may be exceeded
            limit_lowered = false;
            std::unique_lock lock(mutex);
            // Drop any activation a concurrent finishRequest queued: this call reports the state to the parent itself,
            // and a later activation could make a full node active again
            cancelActivation();
            if (!satisfied())
                return {nullptr, false};
        }

        // Dequeue request from the child
        auto [request, child_now_active] = child->dequeueRequest();

        std::unique_lock lock(mutex);

        // Deactivate if necessary
        child_active = child_now_active;
        if (!active())
            incrementCounter(busy_periods);

        if (request)
        {
            if (request->addConstraint(this))
            {
                // Update state on request arrival
                requests++;
                cost += request->cost;
                SCHED_DBG("{} -- acquired(cost={}, requests={}/{}, cost={}/{})",
                    getPath(), request->cost, requests, max_requests, cost, max_cost);
            }
            incrementDequeued(request->cost, active());
            return {request, active()};
        }
        flushThroughputOnDeactivation();
        return {nullptr, false};
    }

    void finishRequest(ResourceRequest * request) override
    {
        // Update state on request departure
        std::unique_lock lock(mutex);
        bool was_active = active();
        requests--;
        cost -= request->cost;
        SCHED_DBG("{} -- released(cost={}, requests={}/{}, cost={}/{})",
            basename, request->cost, requests, max_requests, cost, max_cost);

        // Check if we need to schedule activation on transition from inactive state
        if (!was_active && active())
            scheduleActivation();
    }

    void activateChild(ITimeSharedNode & child_) override
    {
        std::unique_lock lock(mutex);
        if (&child_ == child.get())
            if (!std::exchange(child_active, true) && satisfied() && parent)
                castParent().activateChild(*this);
    }

    /// Update limits.
    /// Should be called from the scheduler thread because it could lead to activation or deactivation
    void updateConstraints(Int64 new_max_requests, UInt64 new_max_cost)
    {
        std::unique_lock lock(mutex);
        bool was_active = active();
        max_requests = new_max_requests;
        max_cost = new_max_cost;

        if (parent)
        {
            // Activate on transition from inactive state
            if (!was_active && active())
                castParent().activateChild(*this);
            // Deactivate on transition into inactive state.
            // The parent drops this node on its next `dequeueRequest`, which returns nothing while the limit is exceeded.
            else if (was_active && !active())
            {
                limit_lowered = true;
                // Drop any activation a concurrent finishRequest queued under the old limit
                cancelActivation();
                flushThroughputOnDeactivation();
            }
        }
    }

    bool isActive() override
    {
        std::unique_lock lock(mutex);
        return active();
    }

    size_t activeChildren() override
    {
        std::unique_lock lock(mutex);
        return child_active;
    }

    bool isSatisfied() override
    {
        std::unique_lock lock(mutex);
        return satisfied();
    }

    std::pair<Int64, Int64> getInflights()
    {
        std::unique_lock lock(mutex);
        return {requests, cost};
    }

    std::pair<Int64, Int64> getLimits()
    {
        std::unique_lock lock(mutex);
        return {max_requests, max_cost};
    }

private:
    bool satisfied() const
    {
        return requests < max_requests && cost < max_cost;
    }

    bool active() const
    {
        return satisfied() && child_active;
    }

    Int64 max_requests = default_max_requests;
    Int64 max_cost = default_max_cost;

    std::recursive_mutex mutex;
    Int64 requests = 0;
    Int64 cost = 0;
    bool child_active = false;

    /// Set by `updateConstraints` when it deactivates this node. Accessed only from the scheduler thread, so not under `mutex`.
    bool limit_lowered = false;

    TimeSharedNodePtr child;
};

}
