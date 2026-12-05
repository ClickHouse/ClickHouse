#pragma once

#include <Common/Scheduler/ITimeSharedNode.h>
#include <Common/Scheduler/Debug.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <memory>


namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SCHEDULER_NODE;
}

/*
 * Scheduler node that implements priority scheduling policy.
 * Requests are scheduled in order of priorities.
 */
class PriorityPolicy final : public ITimeSharedNode
{
    /// Scheduling state of a child
    struct Item
    {
        ITimeSharedNode * child = nullptr;
        Priority priority; // lower value means higher priority

        /// For max-heap by priority
        bool operator<(const Item& rhs) const noexcept
        {
            return priority > rhs.priority; // Reversed for heap top to yield highest priority (lowest value) child first
        }
    };

public:
    explicit PriorityPolicy(EventQueue & event_queue_, const SchedulerNodeInfo & node_info = {})
        : ITimeSharedNode(event_queue_, node_info)
    {}

    ~PriorityPolicy() override
    {
        // We need to clear `parent` in all children to avoid dangling references
        while (!children.empty())
            removeChild(children.begin()->second.get());
    }

    std::string_view getTypeName() const override { return "priority"; }

    void attachChild(const SchedulerNodePtr & child_base) override
    {
        TimeSharedNodePtr child = std::static_pointer_cast<ITimeSharedNode>(child_base);

        // Take ownership
        chassert(child->parent == nullptr);
        if (auto [it, inserted] = children.emplace(child.get(), child); !inserted)
            throw Exception(
                ErrorCodes::INVALID_SCHEDULER_NODE,
                "Can't add the same scheduler node twice: {}",
                it->second->getPath());

        // Attach
        child->setParentNode(this);

        // Activate child if it is not empty
        if (child->isActive())
            activateChild(*child);
    }

    void removeChild(ISchedulerNode * child) override
    {
        if (auto iter = children.find(child); iter != children.end())
        {
            SchedulerNodePtr removed = iter->second;

            // Deactivate: detach is not very common operation, so we can afford O(N) here
            for (auto i = items.begin(), e = items.end(); i != e; ++i)
            {
                if (i->child == removed.get())
                {
                    items.erase(i);
                    // Element was removed from inside of heap -- heap must be rebuilt
                    std::make_heap(items.begin(), items.end());
                    if (items.empty())
                        flushThroughputOnDeactivation();
                    break;
                }
            }

            // Detach
            removed->setParentNode(nullptr);

            // Get rid of ownership
            children.erase(iter);
        }
    }

    ISchedulerNode * getChild(const String & child_name) override
    {
        for (const auto & [node, _] : children)
        {
            if (node->basename == child_name)
                return node;
        }
        return nullptr;
    }

    std::pair<ResourceRequest *, bool> dequeueRequest() override
    {
        // Cycle is required to do deactivations in the case of canceled requests, when dequeueRequest returns `nullptr`
        while (true)
        {
            if (items.empty())
            {
                flushThroughputOnDeactivation();
                return {nullptr, false};
            }

            // Capture child info before potentially removing from heap
            ITimeSharedNode * front_child = items.front().child;
            Priority front_priority = items.front().priority;

            // Recursively pull request from child
            auto [request, child_active] = front_child->dequeueRequest();

            // Deactivate child if it is empty
            if (!child_active)
            {
                std::pop_heap(items.begin(), items.end());
                items.pop_back();
                if (items.empty())
                    incrementCounter(busy_periods);
            }

            if (request)
            {
                SCHED_DBG("{} -- dequeue(child={}, cost={}, priority={})",
                    getPath(), front_child->basename, request->cost, front_priority.value);
                incrementDequeued(request->cost, isActive());
                return {request, isActive()};
            }
        }
    }

    bool isActive() override
    {
        return !items.empty();
    }

    size_t activeChildren() override
    {
        return items.size();
    }

    void activateChild(ITimeSharedNode & child) override
    {
        bool activate_parent = items.empty();
        items.emplace_back(Item{&child, child.info.priority});
        std::push_heap(items.begin(), items.end());
        if (activate_parent && parent)
            castParent().activateChild(*this);
    }

private:
    /// Heap of active children
    VectorWithMemoryTracking<Item> items;

    /// All children with ownership
    /// Keyed by node, not by name: a workload may have the same name as an internal node next to it (e.g. `p1_fair`)
    UnorderedMapWithMemoryTracking<ISchedulerNode *, TimeSharedNodePtr> children;
};

}
