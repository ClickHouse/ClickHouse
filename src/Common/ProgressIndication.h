#pragma once

#include <IO/Progress.h>
#include <Interpreters/Context_fwd.h>
#include <base/types.h>
#include <Common/Stopwatch.h>
#include <Common/EventRateMeter.h>

#include <mutex>
#include <unistd.h>
#include <unordered_map>
#include <vector>

namespace DB
{

class WriteBuffer;
class WriteBufferFromFileDescriptor;

struct ThreadEventData
{
    [[nodiscard]] UInt64 time() const noexcept { return user_ms + system_ms; }

    UInt64 user_ms      = 0;
    UInt64 system_ms    = 0;
    UInt64 waited_us    = 0;
    UInt64 memory_usage = 0;
    UInt64 temp_data_on_disk_usage = 0;
    /// Of the device memory of a query on the GPU, zeros of one that has taken none.
    UInt64 gpu_memory_usage = 0;
    UInt64 gpu_peak_memory_usage = 0;

    /// Per-packet IO byte deltas.
    UInt64 io_bytes = 0;

    // -1 used as flag 'is not shown for old servers'
    Int64 peak_memory_usage = -1;
};

using HostToTimesMap = std::unordered_map<String, ThreadEventData>;

class ProgressIndication
{
public:

    explicit ProgressIndication
    (
        int in_fd_ = STDIN_FILENO,
        int err_fd_ = STDERR_FILENO
    )
        : in_fd(in_fd_),
        err_fd(err_fd_)
    {
    }

    /// Write progress bar.
    void writeProgress(WriteBufferFromFileDescriptor & message, std::unique_lock<std::mutex> & message_lock);
    void clearProgressOutput(WriteBufferFromFileDescriptor & message, std::unique_lock<std::mutex> & message_lock);

    /// Write summary: the rest of a line and, if the peak memory usage is known, the beginning of the next one.
    /// The line that is finished here is flushed, and the caller finishes and flushes the last one.
    void writeFinalProgress(WriteBuffer & out);

    /// Reset progress values.
    void resetProgress();

    /// Update Progress object. It can be updated from:
    /// 1. onProgress in clickhouse-client;
    /// 2. ProgressCallback via setProgressCallback methrod in:
    ///    - context (used in clickhouse-local, can also be added in arbitrary place)
    ///    - ISource (also in streams)
    ///    - readBufferFromFileDescriptor (for file processing progress)
    bool updateProgress(const Progress & value);

    /// In some cases there is a need to update progress value, when there is no access to progress_inidcation object.
    /// In this case it is added via context.
    /// `write_progress_on_update` is needed to write progress for loading files data via pipe in non-interactive mode.
    void setFileProgressCallback(ContextMutablePtr context, WriteBufferFromFileDescriptor & message, std::mutex & message_mutex);

    /// How much seconds passed since query execution start.
    double elapsedSeconds() const { return static_cast<double>(getElapsedNanoseconds()) / 1e9; }

    /// How much seconds passed since query execution start, measured by the client's own clock.
    /// Unlike `elapsedSeconds`, this never uses the server-reported time, which only advances when a
    /// `Progress` packet arrives. The server does not send a final `Progress` packet when a query
    /// fails, so after an error the server-reported time is the one from the last periodic packet and
    /// can be arbitrarily older than the real duration of the query.
    double clientElapsedSeconds() const { return watch.elapsedSeconds(); }

    struct MemoryUsage
    {
        UInt64 total = 0;
        UInt64 max   = 0;
        Int64 peak  = -1;
        /// Of the device memory of the GPU, of all the hosts.
        UInt64 gpu_total = 0;
        UInt64 gpu_peak = 0;
    };

    MemoryUsage getMemoryUsage() const;
    double getCPUUsage();
    double getAverageCPUUsage() const;

    struct TempDataOnDiskUsage
    {
        UInt64 total = 0;
        UInt64 max = 0;
    };

    /// Total amount of temporary data on disk used by the query across all hosts and the maximum per host (in bytes).
    TempDataOnDiskUsage getTempDataOnDiskUsage() const;

    void updateThreadEventData(HostToTimesMap & new_hosts_data);

private:
    struct ProfileSnapshot
    {
        double cpu_usage = 0;
        /// Average number of threads sleeping in throttlers or waiting for the IO scheduler.
        double waited = 0;
        /// IO (disk + object storage + network) rate in bytes per second.
        double io_rate = 0;
        MemoryUsage memory;
        TempDataOnDiskUsage temp_data_on_disk;
    };

    /// All resource usage values at once, consistent with each other.
    ProfileSnapshot getProfileSnapshot();

    static MemoryUsage sumMemoryUsage(const HostToTimesMap & hosts);
    static TempDataOnDiskUsage sumTempDataOnDiskUsage(const HostToTimesMap & hosts);

    UInt64 getElapsedNanoseconds() const;

    /// This flag controls whether to show the progress bar. We start showing it after
    /// the query has been executing for 0.5 seconds, and is still less than half complete.
    bool show_progress_bar = false;

    /// Width of how much has been printed currently into stderr. Used to define size of progress bar and
    /// to check whether progress output needs to be cleared.
    size_t written_progress_chars = 0;

    /// Selects the frame of the spinning indicator. It is per instance, because several clients
    /// (e.g. the sessions of the web terminal) can show progress concurrently in one process.
    size_t indicator_frame = 0;

    /// Progress counts at which the stalled state flipped; colors the bar by history.
    /// The counts do not depend on the width of the terminal: the history is compacted to at most
    /// `bar_history_resolution` cells, and rendered at the current width of the bar.
    std::vector<std::pair<UInt64, bool>> bar_segments;
    static constexpr size_t bar_history_resolution = 4096;
    /// Whether the counts stored in `bar_segments` are numbers of rows (or of bytes otherwise).
    bool bar_segments_in_rows = false;

    /// The server periodically sends information about how much data was read since last time.
    /// This information is stored here.
    Progress progress;

    /// Track query execution time on client.
    Stopwatch watch;

    bool write_progress_on_update = false;

    EventRateMeter cpu_usage_meter{static_cast<double>(clock_gettime_ns()), 2'000'000'000 /*ns*/, 4}; // average cpu utilization last 2 second, skip first 4 points
    EventRateMeter waited_meter{static_cast<double>(clock_gettime_ns()), 2'000'000'000 /*ns*/, 4};
    EventRateMeter io_meter{static_cast<double>(clock_gettime_ns()), 2'000'000'000 /*ns*/, 4}; // average IO (disk + object storage + network) rate last 2 seconds
    HostToTimesMap hosts_data;
    /// In case of all of the above:
    /// - clickhouse-local
    /// - input_format_parallel_parsing=true
    /// - write_progress_on_update=true
    ///
    /// It is possible concurrent access to the following:
    /// - writeProgress() (class properties) (guarded with progress_mutex)
    /// - hosts_data and the rate meters (guarded with profile_events_mutex)
    ///
    /// It is also possible to have more races if query is cancelled, so that clearProgressOutput() is called concurrently
    mutable std::mutex profile_events_mutex;
    mutable std::mutex progress_mutex;

    int in_fd;
    int err_fd;
};

}
