#include <Interpreters/FileCache/FileCacheMaintenanceTask.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/StorageID.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
    extern const Event FilesystemCacheMaintenanceTaskWakeUps;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

FileCacheMaintenanceTask::FileCacheMaintenanceTask(BackgroundSchedulePool & pool, String log_name_)
    : log_name(std::move(log_name_))
    , task(pool.createTask(StorageID::createEmpty(), log_name, [this] { run(); }))
{
    /// A new task can already be scheduled. A deactivated one cannot, so a `wake` before `start` only sets the flag.
    task->deactivate();
}

void FileCacheMaintenanceTask::addJob(String job_name, Job job)
{
    if (started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add job `{}` to a maintenance task which was already started", job_name);

    jobs.push_back({std::move(job_name), std::move(job)});
}

void FileCacheMaintenanceTask::start()
{
    if (started)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Maintenance task `{}` was already started", log_name);

    started = true;
    task->activateAndSchedule();
}

void FileCacheMaintenanceTask::wake()
{
    /// The flag is read before it is written, so that repeated calls do not contend on its cache line.
    if (wake_requested.load(std::memory_order_relaxed) || wake_requested.exchange(true))
        return;

    if (task->schedule())
        ProfileEvents::increment(ProfileEvents::FilesystemCacheMaintenanceTaskWakeUps);
}

void FileCacheMaintenanceTask::stop()
{
    task->deactivate();
}

void FileCacheMaintenanceTask::run()
{
    const auto next_run_time = runJobs(Clock::now());
    /// No job is due on its own: the task stays idle until `wake`.
    if (next_run_time == never)
        return;

    /// The clock is read again, because the jobs may have run for a long time.
    const auto time_after_jobs = Clock::now();
    if (next_run_time <= time_after_jobs)
    {
        task->schedule();
        return;
    }

    /// The delay is rounded up, so that the next run does not start just before a job is due and do nothing.
    /// `scheduleAfter` does nothing if `wake` was called during this run: the next run then starts at once.
    task->scheduleAfter(std::chrono::ceil<std::chrono::milliseconds>(next_run_time - time_after_jobs).count());
}

FileCacheMaintenanceTask::TimePoint FileCacheMaintenanceTask::runJobs(TimePoint now)
{
    /// The flag is reset before the jobs run, so that a `wake` during the run schedules one more run.
    /// After a `wake` every job is called, as it is not known which job it was meant for.
    const bool woken = wake_requested.exchange(false);

    TimePoint earliest_next_due_time = never;
    for (auto & named_job : jobs)
    {
        if (woken || named_job.next_due_time <= now)
        {
            try
            {
                named_job.job(now, named_job.next_due_time);
            }
            catch (...)
            {
                tryLogCurrentException(log_name.c_str(), fmt::format("Job `{}` failed", named_job.name));
                /// A job which threw before it set its next due time is not called again at once, only on the next `wake`.
                if (named_job.next_due_time <= now)
                    named_job.next_due_time = never;
            }
        }
        earliest_next_due_time = std::min(earliest_next_due_time, named_job.next_due_time);
    }
    return earliest_next_due_time;
}

}
