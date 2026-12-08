#pragma once

#include <Common/CurrentMetrics.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <base/types.h>

#include <chrono>
#include <memory>

namespace CurrentMetrics
{
    extern const Metric StatelessWorkerQueryControllers;
}

namespace DB
{

/// One distributed query opened on this worker under one token (`open_query`); it holds one of the worker's `max_queries`
/// slots until it is dropped. Guarded by the owner's mutex (`StatelessTaskExecutor::tasks_mutex`).
class WorkerQueryController
{
public:
    /// `lease_ms_`: how long the query stays open without a renewal; 0: it does not expire.
    WorkerQueryController(String unique_query_id_, UInt64 lease_ms_)
        : unique_query_id(std::move(unique_query_id_))
        , lease_ms(lease_ms_)
        , expires_at(std::chrono::steady_clock::now() + std::chrono::milliseconds(lease_ms_))
    {
    }

    [[nodiscard]] const String & getUniqueQueryId() const { return unique_query_id; }
    [[nodiscard]] UInt64 getLeaseMs() const { return lease_ms; }
    [[nodiscard]] std::chrono::steady_clock::time_point getExpiresAt() const { return expires_at; }

    /// False when the task was started under this token before, also when it was forgotten since.
    bool addTask(const String & unique_task_id) { return task_ids.insert(unique_task_id).second; }
    void removeTask(const String & unique_task_id) { task_ids.erase(unique_task_id); }
    /// Every task started under the token.
    [[nodiscard]] const UnorderedSetWithMemoryTracking<String> & getTaskIds() const { return task_ids; }

    /// Whether a start is accepted: an expired query counts as closed already, before the expiry loop closes it.
    [[nodiscard]] bool acceptsTasks(std::chrono::steady_clock::time_point now) const { return open && !expired(now); }
    [[nodiscard]] bool isOpen() const { return open; }
    void close() { open = false; }
    [[nodiscard]] bool expired(std::chrono::steady_clock::time_point now) const { return lease_ms != 0 && now >= expires_at; }

    /// An expired query is not revived: starts already refuse it, and the expiry loop cancels it at its next round.
    void renew()
    {
        const auto now = std::chrono::steady_clock::now();
        if (open && lease_ms != 0 && !expired(now))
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
    CurrentMetrics::Increment metric_increment{CurrentMetrics::StatelessWorkerQueryControllers};
};

using WorkerQueryControllerPtr = std::shared_ptr<WorkerQueryController>;

}
