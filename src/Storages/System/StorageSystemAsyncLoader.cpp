#include <chrono>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemAsyncLoader.h>

#include <Access/ContextAccess.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Interpreters/Context.h>
#include <base/EnumReflection.h>
#include <Common/AsyncLoader.h>


namespace DB
{

using TimePoint = LoadJob::TimePoint;
using TimeDuration = LoadJob::TimePoint::duration;

static constexpr auto TIME_SCALE = 6;

namespace
{
    template <typename Type>
    DataTypeEnum8::Values getTypeEnumValues()
    {
        DataTypeEnum8::Values enum_values;
        for (auto value : magic_enum::enum_values<Type>())
            enum_values.emplace_back(magic_enum::enum_name(value), magic_enum::enum_integer(value));
        return enum_values;
    }

    auto timeInMicroseconds(const TimePoint & time_point)
    {
        auto time_us = std::chrono::duration_cast<std::chrono::microseconds>(time_point.time_since_epoch()).count();
        DecimalUtils::DecimalComponents<DateTime64> components{time_us / 1'000'000, time_us % 1'000'000};
        return DecimalField<DateTime64>(DecimalUtils::decimalFromComponents<DateTime64>(components, TIME_SCALE), TIME_SCALE);
    }

    Field optionalTimeInMicroseconds(const TimePoint & time_point)
    {
        if (time_point == TimePoint{})
            return {};
        return timeInMicroseconds(time_point);
    }
}

ColumnsDescription StorageSystemAsyncLoader::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"job", make_intrusive<DataTypeString>(), "Job name (may be not unique)."},
        {"job_id", make_intrusive<DataTypeUInt64>(), "Unique ID of the job."},
        {"dependencies", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), "List of IDs of jobs that should be done before this job."},
        {"dependencies_left", make_intrusive<DataTypeUInt64>(), "Current number of dependencies left to be done."},
        {"status", make_intrusive<DataTypeEnum8>(getTypeEnumValues<LoadStatus>()), "Current load status of a job: PENDING: Load job is not started yet. OK: Load job executed and was successful. FAILED: Load job executed and failed. CANCELED: Load job is not going to be executed due to removal or dependency failure."},
        {"is_executing", make_intrusive<DataTypeUInt8>(), "The job is currently being executed by a worker."},
        {"is_blocked", make_intrusive<DataTypeUInt8>(), "The job waits for its dependencies to be done."},
        {"is_ready", make_intrusive<DataTypeUInt8>(), "The job is ready to be executed and waits for a worker."},
        {"elapsed", make_intrusive<DataTypeFloat64>(), "Seconds elapsed since start of execution. Zero if job is not started. Total execution time if job finished."},
        {"pool_id", make_intrusive<DataTypeUInt64>(), "ID of a pool currently assigned to the job."},
        {"pool", make_intrusive<DataTypeString>(), "Name of `pool_id` pool."},
        {"priority", make_intrusive<DataTypeInt64>(), "Priority of `pool_id` pool."},
        {"execution_pool_id", make_intrusive<DataTypeUInt64>(), "ID of a pool the job is executed in. Equals initially assigned pool before execution starts."},
        {"execution_pool", make_intrusive<DataTypeString>(), "Name of `execution_pool_id` pool."},
        {"execution_priority", make_intrusive<DataTypeInt64>(), "Priority of execution_pool_id pool."},
        {"ready_seqno", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()), "Not null for ready jobs. Worker pulls the next job to be executed from a ready queue of its pool. If there are multiple ready jobs, then job with the lowest value of `ready_seqno` is picked."},
        {"waiters", make_intrusive<DataTypeUInt64>(), "The number of threads waiting on this job."},
        {"exception", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Not null for failed and canceled jobs. Holds error message raised during query execution or error leading to cancelling of this job along with dependency failure chain of job names."},
        {"schedule_time", make_intrusive<DataTypeDateTime64>(TIME_SCALE), "Time when job was created and scheduled to be executed (usually with all its dependencies)."},
        {"enqueue_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(TIME_SCALE)), "Time when job became ready and was enqueued into a ready queue of it's pool. Null if the job is not ready yet."},
        {"start_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(TIME_SCALE)), "Time when worker dequeues the job from ready queue and start its execution. Null if the job is not started yet."},
        {"finish_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(TIME_SCALE)), "Time when job execution is finished. Null if the job is not finished yet."},
    };
}

void StorageSystemAsyncLoader::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// Job names and errors name any database and table and quote their definitions.
    if (!context->getAccess()->isGranted(AccessType::SHOW_COLUMNS))
        return;

    TimePoint now = std::chrono::system_clock::now();

    AsyncLoader & async_loader = context->getAsyncLoader();

    for (const auto & state : async_loader.getJobStates())
    {
        Array dependencies;
        dependencies.reserve(state.job->dependencies.size());
        for (const auto & dep : state.job->dependencies)
            dependencies.emplace_back(dep->jobId());

        TimePoint started = state.job->startTime();
        TimePoint finished = state.job->finishTime();
        TimePoint last = finished != TimePoint{} ? finished : now;
        TimeDuration elapsed = started != TimePoint{} ? last - started : TimeDuration{0};
        double elapsed_sec = static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()) * 1e-9;

        Field ready_seqno;
        if (state.ready_seqno)
            ready_seqno = state.ready_seqno;

        Field exception;
        if (state.job->exception())
        {
            try
            {
                std::rethrow_exception(state.job->exception());
            }
            catch (...)
            {
                exception = getCurrentExceptionMessage(false);
            }
        }

        size_t i = 0;
        res_columns[i]->insert(state.job->name);
        ++i;
        res_columns[i]->insert(state.job->jobId());
        ++i;
        res_columns[i]->insert(dependencies);
        ++i;
        res_columns[i]->insert(state.dependencies_left);
        ++i;
        res_columns[i]->insert(static_cast<Int8>(state.job->status()));
        ++i;
        res_columns[i]->insert(state.is_executing);
        ++i;
        res_columns[i]->insert(state.is_blocked);
        ++i;
        res_columns[i]->insert(state.is_ready);
        ++i;
        res_columns[i]->insert(elapsed_sec);
        ++i;
        res_columns[i]->insert(state.job->pool());
        ++i;
        res_columns[i]->insert(async_loader.getPoolName(state.job->pool()));
        ++i;
        res_columns[i]->insert(async_loader.getPoolPriority(state.job->pool()).value);
        ++i;
        res_columns[i]->insert(state.job->executionPool());
        ++i;
        res_columns[i]->insert(async_loader.getPoolName(state.job->executionPool()));
        ++i;
        res_columns[i]->insert(async_loader.getPoolPriority(state.job->executionPool()).value);
        ++i;
        res_columns[i]->insert(ready_seqno);
        ++i;
        res_columns[i]->insert(state.job->waitersCount());
        ++i;
        res_columns[i]->insert(exception);
        ++i;
        res_columns[i]->insert(timeInMicroseconds(state.job->scheduleTime()));
        ++i;
        res_columns[i]->insert(optionalTimeInMicroseconds(state.job->enqueueTime()));
        ++i;
        res_columns[i]->insert(optionalTimeInMicroseconds(state.job->startTime()));
        ++i;
        res_columns[i]->insert(optionalTimeInMicroseconds(state.job->finishTime()));
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemAsyncLoader) }
