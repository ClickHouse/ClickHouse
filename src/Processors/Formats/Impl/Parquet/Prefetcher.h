#pragma once

#include <Common/PODArray.h>
#include <IO/ByteRangeSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Processors/Formats/Impl/Parquet/ReadCommon.h>

#include <optional>
#include <span>

namespace DB
{
class ReadBuffer;
class ReadBufferFromFileDescriptor;
class SeekableReadBuffer;
}

namespace DB::Parquet
{

class PrefetchHandle;

class Prefetcher
{
private:
    struct RequestState;
    struct Task;

public:
    /// Defined where `InMemoryFile` is complete.
    Prefetcher();

    /// If `is_cancelled` is given and gets set while the whole file is being read into memory (when the input is not
    /// seekable), reading stops early: the caller has to check `is_cancelled` before using the data.
    /// `remote_read_cost_model_`, if given, learns from this file's remote reads, and they are adapted to it.
    void init(
        ReadBuffer * reader_,
        const ReadOptions & options,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        const std::atomic<int> * is_cancelled = nullptr,
        RemoteReadCostModel * remote_read_cost_model_ = nullptr);

    /// Whether `init` can read only the needed ranges of the file. Otherwise it reads the whole file into memory.
    static bool supportsRandomAccess(ReadBuffer & reader_, const ReadOptions & options);

    /// Waits for in-progress reads to complete, cancels queued reads that haven't started yet.
    ~Prefetcher();

    /// Same handshake as the destructor. After this returns, no background task reads through the
    /// ReadBuffer passed to init() anymore, so that buffer may be destroyed. Idempotent.
    void shutdownTasks();

    /// Not thread safe.
    /// All ranges must be registered before any reading happens (except direct readSync).
    /// Ranges are allowed to overlap a little, but this decreases the effectiveness of range
    /// coalescing, and the overlap might be read from file multiple times.
    /// (We use overlap to simplify bloom filter header reading a little.)
    /// If likely_to_be_used is true, Prefetcher will be more eager to piggy-back this range when
    /// reading other ranges.
    /// Set read_ahead when the scan is expected to read this entire range without further pruning.
    PrefetchHandle registerRange(size_t offset, size_t length, bool likely_to_be_used, bool read_ahead = false, bool is_page_index = false);

    /// Already read bytes of the file at `offset`: finalizeRanges serves the registered ranges inside them from memory.
    void keepTail(size_t offset, PaddedPODArray<char> && data);

    /// Called at most once, after all registerRange calls and before all enqueue/getRangeData calls.
    void finalizeRanges();

    /// Replace a requested range with a set of disjoint smaller ranges contained within it.
    /// `subranges` must be sorted.
    VectorWithMemoryTracking<PrefetchHandle> splitRange(
        PrefetchHandle request, const VectorWithMemoryTracking<std::pair</*global_offset*/ size_t, /*length*/ size_t>> & subranges, bool likely_to_be_used);

    /// Kicks off background tasks to prefetch these range, if needed (if not already started, and
    /// prefetching is enabled, and handle is valid).
    /// Adds the range's memory usage to MemoryUsageDiff. Remembers memory_usage->stage so that
    /// PrefetchHandle::reset can later subtract from MemoryUsageDiff correctly.
    /// If `page_indexes_only`, the read tasks cover only ranges registered with `is_page_index`, so no column data is read with them.
    void startPrefetch(const VectorWithMemoryTracking<PrefetchHandle *> & requests_to_start, MemoryUsageDiff * diff, bool page_indexes_only = false);

    /// Like startPrefetch, but a read task covers only these requests and the gaps between them, so what is
    /// charged is what it allocates. Starts nothing and returns nullopt if that could exceed `max_memory`.
    /// `created_task_first_handle` receives, per created read task, the position in `requests_to_start` of its first handle.
    std::optional<size_t> startPrefetchWithinLimit(
        const VectorWithMemoryTracking<PrefetchHandle *> & requests_to_start, MemoryUsageDiff * diff, size_t max_memory,
        VectorWithMemoryTracking<size_t> * created_task_first_handle = nullptr);

    /// Whether a range that may be read incidentally and has no read task yet lies outside `own_ranges`, less than
    /// `min_bytes_for_seek` from one of them, so that startPrefetch may read it together with them.
    bool hasIncidentalRangesNear(const VectorWithMemoryTracking<std::pair<size_t, size_t>> & own_ranges);

    /// Consecutive (in sorted order) ranges registered before finalizeRanges(), with gaps below min_bytes_for_seek between them (as in a read task).
    struct AdjacentRanges
    {
        size_t first_range_idx = 0;
        size_t last_range_idx = 0;
        size_t begin = 0;
        size_t end = 0;
    };

    /// Nullopt if the handles' ranges are not such ranges.
    std::optional<AdjacentRanges> getAdjacentRanges(const VectorWithMemoryTracking<PrefetchHandle *> & handles);
    bool extendsAdjacentRanges(const AdjacentRanges & run, const AdjacentRanges & next) const;

    /// Whether startPrefetch would read the unstarted of these requests without covering any other request; false if all are started.
    bool readsSeparately(const VectorWithMemoryTracking<PrefetchHandle *> & handles);

    /// If prefetched, returns prefetched data.
    /// If prefetch in progress, waits for it to complete.
    /// If prefetch not started, reads the data right here.
    /// The returned pointer is valid as long as the PrefetchHandle is alive.
    std::span<const char> getRangeData(const PrefetchHandle & request);

    /// Pass-through read from the underlying ReadBuffer.
    void readSync(char * to, size_t n, size_t offset);

    size_t getFileSize() const { return file_size; }
    /// `default_size`, or less (at least 128 KiB) where a request was measured to cost fewer bytes.
    size_t remoteFooterReadSize(size_t default_size) const;
    bool isLocalFile() const { return is_local_file; }
    bool isEntireFileInMemory() const { return read_mode == ReadMode::EntireFileIsInMemory; }

    /// Whether started prefetches are read by background tasks that can run in parallel.
    bool readsInBackground() const;

    /// Whether reads go through the page cache, whose cells can be much larger than the ranges read.
    bool readsThroughPageCache() const;

    /// Whether [offset, offset + size) of the file is in a local cache (see SeekableReadBuffer::isRangeCachedLocally).
    bool isRangeCachedLocally(size_t offset, size_t size) const;

private:
    friend class PrefetchHandle;

    /// Corresponds to PrefetchHandle.
    struct RequestState
    {
        /// State transitions:
        ///
        /// HasRange -> HasTask
        ///       |      |
        ///       v      v
        ///       Cancelled
        ///
        /// Transition to HasTask happen with `mutex` locked, after assigning `task` and `task_offset`.
        enum class State
        {
            HasRange,
            HasTask,
            Cancelled, // PrefetchHandle was reset
        };

        std::atomic<State> state {State::HasRange};

        /// Whether this range can be piggy-backed to nearby other reads.
        std::atomic<bool> allow_incidental_read {true};
        /// Whether the reads of this range may fetch ahead over the following ranges in `read_ahead_ranges`. Protected by `mutex`
        /// after `finalizeRanges`.
        bool read_ahead = false;

        /// Whether the range is an offset index or a column index. Immutable after finalizeRanges().
        bool is_page_index = false;

        /// Whether the data of this range was handed out by getRangeData. To count used bytes once (introspection only).
        std::atomic<bool> data_used {false};

        Task * task = nullptr; // if HasTask
        size_t range_set_idx = 0;
        size_t range_idx = UINT64_MAX;
        size_t length = 0;
        size_t task_offset = 0;
    };

    /// Range that the user wants, before coalescing. Overlapping ranges are allowed, but are not
    /// handled optimally and should be avoided when possible.
    struct RangeState
    {
        RequestState * request;

        size_t start;
        size_t end;

        [[nodiscard]] size_t length() const { return end - start; }
    };

    /// A range to read from file. May cover multiple request ranges.
    /// Tasks' ranges may overlap (if requested ranges overlap).
    struct Task
    {
        enum class State : UInt8
        {
            Scheduled,
            Running,
            Done,
            Exception,
            /// This range is no longer needed, `buf` can be deallocated.
            /// Task may still be running; in this case, the runner will deallocate `buf` when done.
            Deallocated,
        };

        size_t offset{};
        size_t length{};
        double memory_amplification = 1;
        /// Whether the read may fetch ahead to the end of the range in `read_ahead_ranges` (in mode SeekAndRead), as the request
        /// that created the task.
        bool read_ahead = false;

        /// TODO [parquet]: If the range is long, it may make sense to have multiple subtasks reading parts of
        ///       the range in parallel (into subranges of one buffer). E.g. if there's a big column
        ///       chunk with no offset index, and we're reading over network.
        PaddedPODArray<char> buf;

        /// When the underlying read buffer supports zero-copy cached reads, and the Task's range
        /// happens to fit in one retained cache cell, we reference that cell here and don't use `buf`.
        /// Lightweight mirror of SeekableReadBuffer::CachedRegion to avoid the heavy include.
        struct CachedReadRegion
        {
            std::shared_ptr<void> handle;
            const char * data = nullptr;
            size_t size = 0;
            size_t file_offset = 0;
        };
        std::optional<CachedReadRegion> cached_region;

        std::atomic<State> state {State::Scheduled};
        /// How many RequestState-s in HasTask state point to this Task.
        std::atomic<size_t> refcount {};
        /// Notified when the state changes from Running to Done or Exception.
        CompletionNotification completion;
        std::exception_ptr exception;
    };

    enum class ReadMode
    {
        /// The normal mode: use reader->readBigAt, no read_mutex.
        RandomRead,
        /// Slow mode: use reader->seek and reader->next with read_mutex.
        SeekAndRead,
        /// The whole file was read into `entire_file`, no further reading required.
        EntireFileIsInMemory,
    };

    struct RangeSet
    {
        /// Pre-registered ranges. Sorted and immutable after finalizeRanges().
        VectorWithMemoryTracking<RangeState> ranges;
    };

    FormatParserSharedResourcesPtr parser_shared_resources;

    std::mutex read_mutex;
    ReadMode read_mode{};
    SeekableReadBuffer * reader = nullptr;
    /// `reader` if it reads a local file with `pread`.
    const ReadBufferFromFileDescriptor * fd_reader = nullptr;
    /// The whole file, when the input is not seekable (`ReadMode::EntireFileIsInMemory`).
    class InMemoryFile;
    std::unique_ptr<InMemoryFile> entire_file;

    size_t file_size{};
    bool is_local_file = false;
    /// See keepTail.
    size_t tail_offset = 0;
    PaddedPODArray<char> tail;
    size_t min_bytes_for_seek{};
    /// splitRange reads a range shorter than this in one piece.
    size_t min_bytes_for_page_read{};
    size_t cache_min_bytes_for_seek{};
    size_t cache_min_bytes_for_page_read{};
    size_t bytes_per_read_task{};

    /// Learns the cost of a request from the S3 reads of the table read; null if the gap is not adapted.
    RemoteReadCostModel * remote_read_cost_model = nullptr;

    std::shared_ptr<ShutdownHelper> shutdown = std::make_shared<ShutdownHelper>();

    /// Locked when creating a Task.
    std::mutex mutex;

    /// Arenas.
    DequeWithMemoryTracking<RequestState> requests;
    DequeWithMemoryTracking<Task> tasks;
    DequeWithMemoryTracking<RangeSet> range_sets;

    std::atomic<bool> ranges_finalized {false};
    /// Contiguous ranges of projected data registered with `read_ahead`, with gaps shorter than `min_bytes_for_seek` filled.
    /// Immutable once finalized.
    ByteRangeSet read_ahead_ranges;

    /// (One mutex for all tasks because it's not used frequently.)
    std::mutex exception_mutex;

    void determineReadModeAndFileSize(ReadBuffer * reader_, const ReadOptions & options, const std::atomic<int> * is_cancelled);
    /// Reads from the underlying ReadBuffer, for readSync and for tasks.
    void readImpl(char * to, size_t n, size_t offset, bool read_ahead);
    /// Creates and starts a Task covering this request and possibly other nearby ranges.
    ///
    /// If splitting, the request is being cancelled and replaced by a smaller range
    /// (splitAndPrefetchRange), and only subrange [subrange_start, subrange_end) needs to be read.
    void pickRangesAndCreateTaskIfNotExists(RequestState *, const PrefetchHandle &, bool splitting, size_t start_offset, size_t end_offset, bool page_indexes_only, std::unique_lock<std::mutex> lock);
    /// Returns nullptr if the request already has a task. If set, only requests in `coalesce_only` are coalesced into it.
    Task * pickRangesAndCreateTaskLocked(RequestState * initial_req, bool splitting, size_t start_offset, size_t end_offset, const UnorderedSetWithMemoryTracking<const RequestState *> * coalesce_only, bool page_indexes_only = false);
    struct PickedRanges
    {
        size_t start_idx;
        size_t end_idx;
        size_t start_offset;
        size_t end_offset;
        size_t total_length_of_covered_ranges;
        /// The gap used instead of `min_bytes_for_seek`, 0 if none.
        size_t adaptive_gap;
    };
    /// What a request was measured to cost in bytes, at least 64 KiB, if that is below `min_bytes_for_seek`; 0 otherwise.
    size_t adaptiveGap() const;
    /// The ranges a task for `initial_req` covers. A neighbour may be covered if it is in `coalesce_set`, or if `allow_incidental` and
    /// its `allow_incidental_read` is set (if `page_indexes_only`, its `is_page_index` instead).
    PickedRanges pickRangesLocked(const RequestState * initial_req, bool splitting, size_t start_offset, size_t end_offset,
        const UnorderedSetWithMemoryTracking<const RequestState *> * coalesce_set, bool allow_incidental, bool page_indexes_only) const;
    static void decreaseTaskRefcount(Task * task, size_t amount);
    void scheduleTask(Task * task);
    Task::State runTask(Task * task);
    [[noreturn]] void rethrowException(Task * task);
};

/// Pins a pre-registered range that we may want to read.
/// Call reset to mark the range as no longer needed and subtract its memory usage from MemoryUsageDiff.
/// All handles must be destroyed before Prefetcher is destroyed.
class PrefetchHandle
{
public:
    PrefetchHandle() = default;
    PrefetchHandle(PrefetchHandle &&) noexcept;
    PrefetchHandle & operator=(PrefetchHandle &&) noexcept;

    /// Doesn't record deallocated memory in MemoryUsageDiff. Should only be called on shutdown,
    /// otherwise use reset(diff).
    ~PrefetchHandle();

    explicit operator bool() const { return request != nullptr; }

    /// Whether the memory was recorded in a MemoryUsageDiff, so the handle must be dropped with reset(diff).
    [[nodiscard]] bool hasMemoryUsage() const { return static_cast<bool>(memory); }

    void reset(MemoryUsageDiff * diff);

private:
    friend class Prefetcher;
    using RequestState = Prefetcher::RequestState;

    RequestState * request = nullptr;
    MemoryUsageToken memory;

    explicit PrefetchHandle(RequestState * request_);
};

}
