#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <vector>
#include <base/types.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>

namespace DB
{

/// Runs independent jobs of the filesystem cache in one background task: each run calls the jobs which are due and
/// sleeps until the earliest time at which a job is next due. It knows nothing about what the jobs do.
class FileCacheMaintenanceTask
{
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    /// Returned by a job which has nothing to do until somebody calls `wake`.
    static constexpr TimePoint never = TimePoint::max();

    /// A job does its work if it is due at `now`. `next_due_time` holds the time which the job set last; the job sets
    /// it before any work which can throw, so that a job which throws runs again at that time. Not after `now` means at once.
    using Job = std::function<void(TimePoint now, TimePoint & next_due_time)>;

    /// Creates the task in `pool`, deactivated until `start`.
    FileCacheMaintenanceTask(BackgroundSchedulePool & pool, String log_name_);

    /// Jobs run in the order in which they were added. All jobs must be added before `start`.
    void addJob(String job_name, Job job);

    /// Schedules the first run at once. That run learns from every job when the job is next due.
    void start();

    /// Schedules a run as soon as possible. Cheap to call repeatedly. Does nothing before `start` and after `stop`.
    void wake();

    /// Waits for the current run to finish. No run starts afterwards.
    void stop();

private:
    struct NamedJob
    {
        String name;
        Job job;
        /// The time which the job set last. The first run calls every job.
        TimePoint next_due_time{};
    };

    void run();

    /// Returns the earliest time at which a job is next due, or `never`. After a `wake` every job is called.
    TimePoint runJobs(TimePoint now);

    const String log_name;
    std::vector<NamedJob> jobs;
    /// Created in the constructor, before any thread can call `wake`, so that `wake` reads it without a lock.
    BackgroundSchedulePoolTaskHolder task;
    bool started = false;
    /// Whether `wake` was called since the current run started.
    std::atomic<bool> wake_requested = false;
};

}
