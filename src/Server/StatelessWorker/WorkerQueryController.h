#pragma once

#include <Common/CurrentMetrics.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>

namespace CurrentMetrics
{
    extern const Metric StatelessWorkerQueryControllers;
}

namespace DB
{

/// Wakes the status poll of a query: its tasks notify it when they fail or end, and so does the closing of the query. Shared with
/// the tasks, which can end after their controller is dropped.
class WorkerQueryWakeup
{
public:
    void notify()
    {
        {
            std::lock_guard lock(mutex);
            ++version;
        }
        changed.notify_all();
    }

    [[nodiscard]] UInt64 getVersion()
    {
        std::lock_guard lock(mutex);
        return version;
    }

    /// Waits until a `notify` after `seen_version` was read, or until `deadline`.
    void waitUntil(UInt64 seen_version, std::chrono::steady_clock::time_point deadline)
    {
        std::unique_lock lock(mutex);
        changed.wait_until(lock, deadline, [&]() TSA_NO_THREAD_SAFETY_ANALYSIS { return version != seen_version; });
    }

private:
    std::mutex mutex;
    std::condition_variable changed;
    UInt64 version TSA_GUARDED_BY(mutex) = 0;
};

using WorkerQueryWakeupPtr = std::shared_ptr<WorkerQueryWakeup>;

/// One distributed query opened on this worker under one token (`open_query`); it holds one of the worker's `max_queries`
/// slots until it is dropped. Guarded by the owner's mutex (`StatelessTaskExecutor::tasks_mutex`).
class WorkerQueryController
{
public:
    /// `lease_ms_`: how long the query stays open without a renewal.
    WorkerQueryController(String unique_query_id_, UInt64 lease_ms_)
        : unique_query_id(std::move(unique_query_id_))
        , lease_ms(lease_ms_)
        , expires_at(std::chrono::steady_clock::now() + std::chrono::milliseconds(lease_ms_))
    {
    }

    [[nodiscard]] const String & getUniqueQueryId() const { return unique_query_id; }
    [[nodiscard]] UInt64 getLeaseMs() const { return lease_ms; }
    [[nodiscard]] std::chrono::steady_clock::time_point getExpiresAt() const { return expires_at; }
    [[nodiscard]] const WorkerQueryWakeupPtr & getWakeup() const { return wakeup; }

    /// False when the task was started under this token before, also when it was erased since.
    bool addTask(const String & unique_task_id) { return task_ids.insert(unique_task_id).second; }
    void removeTask(const String & unique_task_id) { task_ids.erase(unique_task_id); }
    /// Every task started under the token.
    [[nodiscard]] const UnorderedSetWithMemoryTracking<String> & getTaskIds() const { return task_ids; }

    /// Whether a start is accepted: an expired query counts as closed already, before the expiry loop closes it.
    [[nodiscard]] bool acceptsTasks(std::chrono::steady_clock::time_point now) const { return open && !expired(now); }
    [[nodiscard]] bool isOpen() const { return open; }
    void close()
    {
        open = false;
        wakeup->notify();
    }
    [[nodiscard]] bool expired(std::chrono::steady_clock::time_point now) const { return now >= expires_at; }

    /// An expired query is not revived: starts already refuse it, and the expiry loop cancels it at its next round.
    void renew()
    {
        const auto now = std::chrono::steady_clock::now();
        if (open && !expired(now))
            expires_at = now + std::chrono::milliseconds(lease_ms);
    }

    /// Set by the cleanup or the expiry: the controller is dropped once none of its tasks is left.
    [[nodiscard]] bool isReleased() const { return released; }
    void release() { released = true; }

private:
    const String unique_query_id;
    const UInt64 lease_ms;
    bool open = true;
    bool released = false;
    std::chrono::steady_clock::time_point expires_at;
    UnorderedSetWithMemoryTracking<String> task_ids;
    WorkerQueryWakeupPtr wakeup = std::make_shared<WorkerQueryWakeup>();
    CurrentMetrics::Increment metric_increment{CurrentMetrics::StatelessWorkerQueryControllers};
};

using WorkerQueryControllerPtr = std::shared_ptr<WorkerQueryController>;

}
