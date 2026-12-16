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
    /// it only marks the job.
    task->deactivate();
}

FileCacheMaintenanceTask::JobHandle FileCacheMaintenanceTask::addJob(String job_name, Job job)
{
    return JobHandle(*this, jobs.emplace_back(std::move(job_name), std::move(job)));
}

void FileCacheMaintenanceTask::start()
{
    task->activateAndSchedule();
}

void FileCacheMaintenanceTask::JobHandle::wake() const
{
    if (job->wake_requested.exchange(true))
        return;

    if (task->task->schedule())
        ProfileEvents::increment(ProfileEvents::FilesystemCacheMaintenanceTaskWakeUps);
}

void FileCacheMaintenanceTask::stop()
{
    task->deactivate();
}

void FileCacheMaintenanceTask::run()
{
    const auto next_run_time = runJobs();
    /// No job is due on its own: the task stays idle until `wake`.
    if (next_run_time == until_next_wake)
        return;

    /// The clock is read after the jobs: they can take long, and the delay counts from now.
    const auto now = Clock::now();
    if (next_run_time <= now)
    {
        task->schedule();
        return;
    }

    /// The delay is rounded up, so that the next run does not start just before a job is due and do nothing.
    /// `scheduleAfter` does nothing if `wake` was called during this run: the next run then starts at once.
    task->scheduleAfter(std::chrono::ceil<std::chrono::milliseconds>(next_run_time - now).count());
}

FileCacheMaintenanceTask::TimePoint FileCacheMaintenanceTask::runJobs()
{
    TimePoint earliest_next_due_time = until_next_wake;
    for (auto & named_job : jobs)
    {
        /// The flag is reset before the job is called, so that a `wake` during the call schedules one more run.
        const bool woken = named_job.wake_requested.exchange(false);
        /// The clock is read for every job: a job which became due while an earlier job ran is called in this run.
        const auto now = Clock::now();
        if (woken || named_job.next_due_time <= now)
        {
            try
            {
                named_job.job(now, named_job.next_due_time);
            }
            catch (...)
            {
                tryLogCurrentException(log_name.c_str(), fmt::format("Job `{}` failed", named_job.name));
                /// A job which threw before it set its next due time is not called again at once, only on its next `wake`.
                if (named_job.next_due_time <= now)
                    named_job.next_due_time = until_next_wake;
            }
        }
        earliest_next_due_time = std::min(earliest_next_due_time, named_job.next_due_time);
    }
    return earliest_next_due_time;
}

}
