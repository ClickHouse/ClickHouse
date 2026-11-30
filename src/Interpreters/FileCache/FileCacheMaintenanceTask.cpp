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

FileCacheMaintenanceTask::FileCacheMaintenanceTask(BackgroundSchedulePool & pool, String log_name_)
    : log_name(std::move(log_name_))
    , task(pool.createTask(StorageID::createEmpty(), log_name, [this] { run(); }))
{
    /// A `wake` during the load of the cache metadata must not run the jobs before `start`: on a deactivated task
    /// it only sets the flag.
    task->deactivate();
}

void FileCacheMaintenanceTask::addJob(String job_name, Job job)
{
    jobs.push_back({std::move(job_name), std::move(job)});
}

void FileCacheMaintenanceTask::start()
{
    task->activateAndSchedule();
}

void FileCacheMaintenanceTask::wake()
{
    if (wake_requested.exchange(true))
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
    const auto now = Clock::now();
    const auto next_run_time = runJobs(now);
    /// No job is due on its own: the task stays idle until `wake`.
    if (next_run_time == until_next_wake)
        return;

    if (next_run_time <= now)
    {
        task->schedule();
        return;
    }

    /// The delay is rounded up, so that the next run does not start just before a job is due and do nothing.
    /// `scheduleAfter` does nothing if `wake` was called during this run: the next run then starts at once.
    task->scheduleAfter(std::chrono::ceil<std::chrono::milliseconds>(next_run_time - now).count());
}

FileCacheMaintenanceTask::TimePoint FileCacheMaintenanceTask::runJobs(TimePoint now)
{
    /// The flag is reset before the jobs run, so that a `wake` during the run schedules one more run.
    /// After a `wake` every job is called, as it is not known which job it was meant for.
    const bool woken = wake_requested.exchange(false);

    TimePoint earliest_next_due_time = until_next_wake;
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
                    named_job.next_due_time = until_next_wake;
            }
        }
        earliest_next_due_time = std::min(earliest_next_due_time, named_job.next_due_time);
    }
    return earliest_next_due_time;
}

}
