#pragma once
#include <Common/ListWithMemoryTracking.h>
#include <Common/Stopwatch.h>
#include <QueryPipeline/StreamLocalLimits.h>
#include <IO/Progress.h>
#include <mutex>


namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class EnabledQuota;

struct StorageLimits;
using StorageLimitsList = ListWithMemoryTracking<StorageLimits>;


class ReadProgressCallback
{
public:
    /// Makes the reads charged to `quota_`. If the quota of the reading context is accounted by the caller
    /// (`quota_accounted_by_caller_`, see `Context::setQuotaAccountedByCaller`), `quota_` is null, and the reads
    /// are counted in the process list element for the caller to charge them instead.
    void setQuota(const std::shared_ptr<const EnabledQuota> & quota_, bool quota_accounted_by_caller_)
    {
        quota = quota_;
        quota_accounted_by_caller = quota_accounted_by_caller_;
    }
    void setNormalizedQueryHash(UInt64 normalized_query_hash_) { normalized_query_hash = normalized_query_hash_; }
    void setProcessListElement(QueryStatusPtr elem);
    QueryStatusPtr getProcessListElement() const { return process_list_elem; }
    void setProgressCallback(const ProgressCallback & callback) { progress_callback = callback; }
    void addTotalRowsApprox(size_t value) { total_rows_approx += value; }
    void addTotalBytes(size_t value) { total_bytes += value; }

    /// Skip updating profile events.
    /// For merges in mutations it may need special logic, it's done inside ProgressCallback.
    void disableProfileEventUpdate() { update_profile_events = false; }

    bool onProgress(uint64_t read_rows, uint64_t read_bytes, const StorageLimitsList & storage_limits);

private:
    std::shared_ptr<const EnabledQuota> quota;
    /// See `setQuota`.
    bool quota_accounted_by_caller = false;
    UInt64 normalized_query_hash = 0;
    ProgressCallback progress_callback;
    QueryStatusPtr process_list_elem;

    /// The approximate total number of rows to read. For progress bar.
    std::atomic_size_t total_rows_approx = 0;
    /// The total number of bytes to read. For progress bar.
    std::atomic_size_t total_bytes = 0;

    Stopwatch total_stopwatch{CLOCK_MONOTONIC_COARSE};  /// Including waiting time

    bool update_profile_events = true;
};

}
