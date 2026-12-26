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
    void setQuota(const std::shared_ptr<const EnabledQuota> & quota_) { quota = quota_; }
    void setNormalizedQueryHash(UInt64 normalized_query_hash_) { normalized_query_hash = normalized_query_hash_; }
    void setProcessListElement(QueryStatusPtr elem);
    QueryStatusPtr getProcessListElement() const { return process_list_elem; }
    void setProgressCallback(const ProgressCallback & callback) { progress_callback = callback; }
    void addTotalRowsApprox(size_t value) { total_rows_approx += value; }
    void addTotalBytes(size_t value) { total_bytes += value; }

    /// Totals known before the execution are shown to the client first, and count for the limits only for
    /// a processor that runs: a source the query never reads must not reject it.
    void addTotalsBeforeExecution(size_t rows, size_t bytes) { client_total_rows_approx += rows; client_total_bytes += bytes; }
    void addTotalsForLimits(size_t rows, size_t bytes) { limits_total_rows_approx += rows; limits_total_bytes += bytes; }

    /// Reports the totals with no read progress and consumes them: Progress sums totals over events.
    void publishTotals();

    /// Skip updating profile events.
    /// For merges in mutations it may need special logic, it's done inside ProgressCallback.
    void disableProfileEventUpdate() { update_profile_events = false; }

    bool onProgress(uint64_t read_rows, uint64_t read_bytes, const StorageLimitsList & storage_limits);

private:
    std::shared_ptr<const EnabledQuota> quota;
    UInt64 normalized_query_hash = 0;
    ProgressCallback progress_callback;
    QueryStatusPtr process_list_elem;

    /// The approximate total number of rows to read. For progress bar.
    std::atomic_size_t total_rows_approx = 0;
    /// The total number of bytes to read. For progress bar.
    std::atomic_size_t total_bytes = 0;

    std::atomic_size_t client_total_rows_approx = 0;
    std::atomic_size_t client_total_bytes = 0;
    std::atomic_size_t limits_total_rows_approx = 0;
    std::atomic_size_t limits_total_bytes = 0;

    Stopwatch total_stopwatch{CLOCK_MONOTONIC_COARSE};  /// Including waiting time

    bool update_profile_events = true;
};

}
