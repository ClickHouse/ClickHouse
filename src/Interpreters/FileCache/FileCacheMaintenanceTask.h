#pragma once

#include <atomic>
#include <chrono>
#include <deque>
#include <functional>
#include <base/types.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>

namespace DB
{

/// Runs independent jobs of the filesystem cache in one background task: each run calls the jobs which are due or
/// woken and sleeps until the earliest time at which a job is next due. It knows nothing about what the jobs do.
class FileCacheMaintenanceTask
{
    struct NamedJob;

public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    /// Set by a job which has nothing to do until somebody calls `wake`.
    static constexpr TimePoint until_next_wake = TimePoint::max();

    /// A job is called when its `next_due_time` has passed or after a `wake` of this job, and does its work. It sets
    /// `next_due_time` before any work which can throw, so that a job which throws runs again at that time.
    using Job = std::function<void(TimePoint now, TimePoint & next_due_time)>;

    /// Lets the owner of a job start a run which calls the job whether it is due or not. Empty by default.
    class JobHandle
    {
    public:
        JobHandle() = default;

        /// Schedules a run as soon as possible, which calls this job. Before `start` it only marks the job,
        /// and after `stop` no run follows.
        void wake() const;

    private:
        friend class FileCacheMaintenanceTask;
        JobHandle(FileCacheMaintenanceTask & task_, NamedJob & job_) : task(&task_), job(&job_) {}

        FileCacheMaintenanceTask * task = nullptr;
        NamedJob * job = nullptr;
    };

    /// Creates the task in `pool`, deactivated until `start`.
    FileCacheMaintenanceTask(BackgroundSchedulePool & pool, String log_name_);

    /// Jobs run in the order in which they were added. All jobs must be added before `start`.
    JobHandle addJob(String job_name, Job job);

    /// Schedules the first run at once. That run learns from every job when the job is next due.
    void start();

    /// Waits for the current run to finish. No run starts afterwards.
    void stop();

private:
    struct NamedJob
    {
        NamedJob(String name_, Job job_) : name(std::move(name_)), job(std::move(job_)) {}

        String name;
        Job job;
        /// The time which the job set last. The first run calls every job.
        TimePoint next_due_time{};
        /// Whether `wake` of this job was called since the job was last called.
        std::atomic<bool> wake_requested = false;
    };

    void run();

    /// Returns the earliest time at which a job is next due, or `until_next_wake`.
    TimePoint runJobs(TimePoint now);

    const String log_name;
    /// A `std::deque`, so that a `JobHandle` keeps pointing at its job when more jobs are added.
    std::deque<NamedJob> jobs;
    /// Created in the constructor, before any thread can call `wake`, so that `wake` reads it without a lock.
    BackgroundSchedulePoolTaskHolder task;
};

}
