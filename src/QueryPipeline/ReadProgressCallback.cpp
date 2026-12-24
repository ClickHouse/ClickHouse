#include <QueryPipeline/ReadProgressCallback.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Access/EnabledQuota.h>


namespace ProfileEvents
{
    extern const Event SelectedRows;
    extern const Event SelectedBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
    extern const int TOO_MANY_BYTES;
}

void ReadProgressCallback::setProcessListElement(QueryStatusPtr elem)
{
    process_list_elem = elem;
    if (!elem)
        return;

    /// Update total_rows_approx as soon as possible.
    ///
    /// It is important to do this, since you will not get correct
    /// total_rows_approx until the query will start reading all parts (in case
    /// of query needs to read from multiple parts), and this is especially a
    /// problem in case of max_threads=1.
    ///
    /// NOTE: This can be done only if progress callback already set, since
    /// otherwise total_rows_approx will lost.
    if (!progress_callback)
        return;

    size_t rows_approx = total_rows_approx.exchange(0);
    if (rows_approx != 0)
    {
        Progress total_rows_progress = {0, 0, rows_approx};

        progress_callback(total_rows_progress);
        process_list_elem->updateProgressIn(total_rows_progress);
    }
}

bool ReadProgressCallback::onProgress(uint64_t read_rows, uint64_t read_bytes, const StorageLimitsList & storage_limits)
{
    for (const auto & limits : storage_limits)
    {
        if (!limits.local_limits.speed_limits.checkTimeLimit(total_stopwatch.elapsed(), limits.local_limits.timeout_overflow_mode))
            return false;
    }

    Progress value {read_rows, read_bytes, total_rows_approx.exchange(0), total_bytes.exchange(0)};

    if (progress_callback)
        progress_callback(value);

    if (process_list_elem)
    {
        if (!process_list_elem->updateProgressIn(value))
        {
            /// The query is cancelled, but what it read is still charged.
            if (quota)
                quota->usedForQuery(normalized_query_hash, {{QuotaType::READ_ROWS, value.read_rows}, {QuotaType::READ_BYTES, value.read_bytes}},
                    /*check_exceeded=*/ false);
            updateProfileEvents(read_rows, read_bytes);
            return false;
        }

        /// The total amount of data processed or intended for processing in all sources, possibly on remote servers.

        ProgressValues progress = process_list_elem->getProgressIn();

        for (const auto & limits : storage_limits)
        {
            /// If the mode is "throw" and estimate of total rows is known, then throw early if an estimate is too high.
            /// If the mode is "break", then allow to read before limit even if estimate is very high.

            size_t rows_to_check_limit = progress.read_rows;
            if (limits.local_limits.size_limits.overflow_mode == OverflowMode::THROW && progress.total_rows_to_read > progress.read_rows)
                rows_to_check_limit = progress.total_rows_to_read;

            /// Check the restrictions on the
            ///  * amount of data to read
            ///  * speed of the query
            ///  * quota on the amount of data to read
            /// NOTE: Maybe it makes sense to have them checked directly in ProcessList?

            if (limits.local_limits.mode == LimitsMode::LIMITS_TOTAL)
            {
                if (!limits.local_limits.size_limits.check(
                        rows_to_check_limit, progress.read_bytes, "rows or bytes to read",
                        ErrorCodes::TOO_MANY_ROWS, ErrorCodes::TOO_MANY_BYTES))
                {
                    return false;
                }
            }

            if (!limits.leaf_limits.check(
                    rows_to_check_limit, progress.read_bytes, "rows or bytes to read on leaf node",
                    ErrorCodes::TOO_MANY_ROWS, ErrorCodes::TOO_MANY_BYTES))
            {
                return false;
            }
        }

        size_t total_rows = progress.total_rows_to_read;

        CurrentThread::updatePerformanceCountersIfNeeded();

        /// TODO: Should be done in PipelineExecutor.
        for (const auto & limits : storage_limits)
            limits.local_limits.speed_limits.throttle(progress.read_rows, progress.read_bytes, total_rows, total_stopwatch.elapsedMicroseconds(), limits.local_limits.timeout_overflow_mode);

        if (quota)
            quota->usedForQuery(normalized_query_hash, {{QuotaType::READ_ROWS, value.read_rows}, {QuotaType::READ_BYTES, value.read_bytes}});
    }

    updateProfileEvents(read_rows, read_bytes);
    return true;
}

void ReadProgressCallback::onProgressOfStoppedQuery(uint64_t read_rows, uint64_t read_bytes)
{
    if (process_list_elem)
    {
        Progress value{read_rows, read_bytes};
        process_list_elem->addProgressIn(value);
        if (quota)
            quota->usedForQuery(normalized_query_hash, {{QuotaType::READ_ROWS, value.read_rows}, {QuotaType::READ_BYTES, value.read_bytes}},
                /*check_exceeded=*/ false);
    }

    updateProfileEvents(read_rows, read_bytes);
}

void ReadProgressCallback::updateProfileEvents(uint64_t read_rows, uint64_t read_bytes)
{
    if (!update_profile_events)
        return;

    /// A pipeline without a process list element (e.g. loading a dictionary) can run in the thread group of a query.
    QueryStatusPtr query_status = process_list_elem;
    if (!query_status)
        if (auto thread_group = CurrentThread::getGroup())
            if (auto query_context = thread_group->query_context.lock())
                query_status = query_context->getProcessListElementSafe();

    auto [selected_rows, selected_bytes] = query_status
        ? query_status->addSelected(read_rows, read_bytes)
        : std::pair<UInt64, UInt64>{read_rows, read_bytes};
    ProfileEvents::increment(ProfileEvents::SelectedRows, selected_rows);
    ProfileEvents::increment(ProfileEvents::SelectedBytes, selected_bytes);
}

}
