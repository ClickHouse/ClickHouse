#pragma once

#include <base/defines.h>

#include <Common/LockMemoryExceptionInThread.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/setThreadName.h>
#include <Common/Scheduler/ITimeSharedNode.h>
#include <Common/Scheduler/ISchedulerConstraint.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <memory>
#include <atomic>


namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_SCHEDULER_NODE;
}

/// Resource scheduler root node with a dedicated thread.
/// Immediate children correspond to different resources.
class TimeSharedScheduler final : public ITimeSharedNode
{
private:
    struct Resource
    {
        TimeSharedNodePtr root;

        // Intrusive cyclic list of active resources
        Resource * next = nullptr;
        Resource * prev = nullptr;

        explicit Resource(const TimeSharedNodePtr & root_)
            : root(root_)
        {
            root->parent_data.ptr = this;
        }

        // Get pointer stored by ctor in info
        static Resource * get(ITimeSharedNode & node)
        {
            return reinterpret_cast<Resource *>(node.parent_data.ptr);
        }
    };

public:
    explicit TimeSharedScheduler()
        : ITimeSharedNode(events)
    {}

    ~TimeSharedScheduler() override
    {
        stop();
        while (!children.empty())
            removeChild(children.begin()->first);
    }

    /// Runs separate scheduler thread
    void start(ThreadName name)
    {
        if (!scheduler.joinable())
            scheduler = ThreadFromGlobalPool([this, name] { schedulerThread(name); });
    }

    /// Joins scheduler threads and execute every pending request iff graceful
    void stop(bool graceful = true)
    {
        if (scheduler.joinable())
        {
            // `stop` is called from the destructor, and callbacks run in this thread, so they must not throw either
            LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
            stop_flag.store(true, std::memory_order_relaxed);
            events.enqueue([]{}); // just to wake up thread
            scheduler.join();
            if (graceful)
            {
                // Do the same cycle as schedulerThread() but never block or wait postponed events
                bool has_work = true;
                while (has_work)
                {
                    auto [request, _] = dequeueRequest();
                    if (request)
                        request->execute();
                    else
                        has_work = false;
                    while (events.forceProcess())
                        has_work = true;
                }
            }
        }
    }

    std::string_view getTypeName() const override { return "scheduler"; }

    void attachChild(const SchedulerNodePtr & child_base) override
    {
        TimeSharedNodePtr child = std::static_pointer_cast<ITimeSharedNode>(child_base);

        // Take ownership
        chassert(child->parent == nullptr);
        if (auto [it, inserted] = children.emplace(child.get(), child); !inserted)
            throw Exception(
                ErrorCodes::INVALID_SCHEDULER_NODE,
                "Can't add the same scheduler node twice");

        // Attach
        child->setParentNode(this);

        // Activate child if required
        if (child->isActive())
            activateChild(*child);
    }

    void removeChild(ISchedulerNode * child_base) override
    {
        ITimeSharedNode * child = static_cast<ITimeSharedNode *>(child_base);
        if (auto iter = children.find(child); iter != children.end())
        {
            TimeSharedNodePtr removed = iter->second.root;

            // Deactivate if required
            deactivate(&iter->second);
            if (current == nullptr)
                flushThroughputOnDeactivation();

            // Detach
            removed->setParentNode(nullptr);

            // Remove ownership
            children.erase(iter);
        }
    }

    ISchedulerNode * getChild(const String &) override
    {
        abort(); // scheduler is allowed to have multiple children with the same name
    }

    std::pair<ResourceRequest *, bool> dequeueRequest() override
    {
        while (true)
        {
            if (current == nullptr) // No active resources
            {
                flushThroughputOnDeactivation();
                return {nullptr, false};
            }

            // Dequeue request from current resource
            // We ask request of any kind and the nodes prioritize Release over Acquire internally (if both are supported)
            auto [request, resource_active] = current->root->dequeueRequest();

            // Deactivate resource if required
            if (!resource_active)
                deactivate(current);
            else
                current = current->next; // Just move round-robin pointer

            if (request == nullptr) // Possible in case of request cancel, just retry
                continue;

            incrementDequeued(request->cost, current != nullptr);
            return {request, current != nullptr};
        }
    }

    bool isActive() override
    {
        return current != nullptr;
    }

    size_t activeChildren() override
    {
        return 0;
    }

    void activateChild(ITimeSharedNode & child) override
    {
        activate(Resource::get(child));
    }

private:
    void activate(Resource * value)
    {
        chassert(value->next == nullptr && value->prev == nullptr);
        if (current == nullptr) // No active children
        {
            current = value;
            value->prev = value;
            value->next = value;
        }
        else
        {
            current->prev->next = value;
            value->prev = current->prev;
            current->prev = value;
            value->next = current;
        }
    }

    void deactivate(Resource * value)
    {
        if (value->next == nullptr)
            return; // Already deactivated
        chassert(current != nullptr);
        if (current == value)
        {
            if (current->next == current) // We are going to remove the last active child
            {
                value->next = nullptr;
                value->prev = nullptr;
                current = nullptr;
                incrementCounter(busy_periods);
                return;
            }
            // Just move current to next to avoid invalidation
            current = current->next;
        }
        value->prev->next = value->next;
        value->next->prev = value->prev;
        value->prev = nullptr;
        value->next = nullptr;
    }

    /// An exception would leave every waiter hanging, so it terminates the server. MemoryTracker does not throw here.
    void schedulerThread(ThreadName name) noexcept
    {
        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
        DB::setThreadName(name);
        EventQueue::SchedulerThread scheduler_thread(&events);

        while (!stop_flag.load(std::memory_order_relaxed))
        {
            // Dequeue and execute single request
            auto [request, _] = dequeueRequest();
            if (request)
                request->execute();
            else // No more requests -- block until any event happens
                events.process();

            // Process all events before dequeuing to ensure fair competition
            while (events.tryProcess()) {}
        }
    }

    Resource * current = nullptr; // round-robin pointer
    std::atomic<bool> stop_flag = false;
    EventQueue events;
    /// Resources by pointer. Must be destroyed before the "events",
    /// because the descructor of ISchedulerNode might access the mutex in that queue.
    UnorderedMapWithMemoryTracking<ITimeSharedNode *, Resource> children;
    ThreadFromGlobalPool scheduler;
};

}
