#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <vector>
#include <base/types.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>

namespace DB
{

class BackgroundSchedulePool;

/// Runs independent jobs of the filesystem cache in one background task: each run calls every job and sleeps until the
/// earliest time a job asked for. It knows nothing about what the jobs do.
class FileCacheMaintenanceTask
{
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    /// Returned by a job which has nothing to do until somebody calls `wake`.
    static constexpr TimePoint never = TimePoint::max();

    /// Does its work if it is due at `now` and returns the time when it is next due. A returned time which is not after
    /// `now` asks for another run at once. Catches its own exceptions, as a job which throws gives no next due time.
    using Job = std::function<TimePoint(TimePoint now)>;

    explicit FileCacheMaintenanceTask(String log_name_);

    /// Jobs run in the order they were added. Not thread-safe: add all jobs before `start`.
    void addJob(String job_name, Job job);

    /// Runs the jobs at once, so that every job says when it is next due. May be called again after `stop`.
    void start(BackgroundSchedulePool & pool);

    /// Runs the jobs as soon as possible, taking the lock of the task at most once per run. Does nothing before `start`.
    void wake();

    /// Waits for the current run to finish. No run starts afterwards, `wake` becomes a no-op.
    void stop();

private:
    /// Serves the pending wake request, calls every job and returns the earliest time a job is next due.
    TimePoint runJobs(TimePoint now);

    struct NamedJob
    {
        String name;
        Job job;
    };

    void run();

    const String log_name;
    std::vector<NamedJob> jobs;
    BackgroundSchedulePoolTaskHolder task;
    /// Whether `wake` was called since the current run started.
    std::atomic<bool> wake_requested = false;
};

}
