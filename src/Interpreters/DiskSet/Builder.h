#pragma once

#include <Columns/IColumn_fwd.h>
#include <QueryPipeline/SizeLimits.h>

#include <memory>

namespace DB
{

class DiskSet;
class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;

/// Builds a `DiskSet` from columns of keys that arrive in any order and with repeats, and keeps
/// each distinct key once. The finished set owns its temporary file independently of the builder.
///
/// The size limits of the set apply to its distinct keys and to their bytes (see
/// `DiskSet::getTotalByteCount`). Exceeding them throws in the `throw` overflow mode. In the `break` mode,
/// the set keeps the smallest keys, compared as unsigned integers, whatever order they arrive in: the merge
/// writes the keys in ascending order and stops after the batch of at most `max_block_size` keys that reaches
/// the limits.
///
/// The builder checks the time limit of the query while it adds and merges keys, so `add` and `finish` throw
/// when the query is cancelled or out of time. They throw in the `break` overflow mode of the time limit too,
/// because a set without all its keys would give wrong results.
class DiskSetBuilder
{
public:
    virtual ~DiskSetBuilder() = default;

    /// Adds a column of keys of the builder's key type. One thread at a time adds keys this way, and never
    /// while threads add runs with `addSortedRun`.
    virtual void add(ColumnPtr keys) = 0;

    /// Adds a nonempty column of sorted distinct keys of the builder's key type as one run, and takes its
    /// memory. Threads that sort their own keys pass them so, in runs of `getBytesInSortedRun` bytes, at the
    /// same time.
    virtual void addSortedRun(ColumnPtr keys) = 0;

    /// Writes all completed runs in memory to a temporary file (see `DiskSetKeySorter::flushSortedRuns`). A
    /// spill request calls it after it added the runs that the streams drained. A thread may call it while
    /// others add runs: the runs that a concurrent `addSortedRun` took out to write are written by that call,
    /// possibly after this one returns.
    virtual void flushSortedRuns() = 0;

    /// Returns the bytes of the runs that each of `num_threads` threads sorts on its own for `addSortedRun`.
    /// The buffers of the threads take half of the spill threshold together, so the runs in memory take the
    /// other half and a temporary file merges about `num_threads` runs. While a thread writes a file, the
    /// runs that it writes keep their memory and the others fill the next half. A run takes at most
    /// `getMinBytesInRun` bytes. With the threshold 0, the buffers take `getMinBytesInRun` bytes together, as
    /// the one buffer of `add` does. The caller supplies a positive number of threads.
    [[nodiscard]] virtual size_t getBytesInSortedRun(size_t num_threads) const = 0;

    /// Returns the bytes of the sorted runs that wait in memory for a write to a temporary file. Threads may
    /// call it while others add runs.
    [[nodiscard]] virtual size_t getBytesInMemoryRuns() const = 0;

    /// Writes each distinct key once, up to the size limits. Call once, after every `add`, `addSortedRun` and
    /// `flushSortedRuns` has returned.
    virtual std::unique_ptr<DiskSet> finish() = 0;

    /// After `finish`, returns whether the set stopped at its size limits in the `break` overflow mode.
    [[nodiscard]] virtual bool isTruncated() const = 0;

    /// Returns the smallest run that a builder writes: the smaller of 16 MiB and
    /// `max_bytes_before_external_set`, or 16 MiB when the threshold is 0. The builder writes no keys to disk
    /// before it buffers that many bytes of them.
    static size_t getMinBytesInRun(size_t max_bytes_before_external_set);

    /// Returns the memory that a builder needs to write its first run of keys of `key_bytes` bytes, with
    /// columns of at most `max_block_size` keys and temporary files with buffers of `buffer_size` bytes.
    static size_t estimateMemoryToWriteRun(
        size_t max_bytes_before_external_set, size_t max_block_size, size_t key_bytes, size_t buffer_size);
};

/// Creates a builder of a `DiskSet` of keys of `key_bytes` bytes, unsigned integers of 8 to 256 bits.
/// `tmp_data` holds the runs of the sorter, which use its codec, and the finished set, whose file is not
/// compressed (see `DiskSetImpl::createFileScope`). `limits` are the size limits of the set.
/// `max_bytes_before_external_set` is the spill threshold of the set: the builder writes a run of buffered
/// keys only while tracked query memory exceeds it. With 0, it writes its runs, of 16 MiB each, to temporary
/// files whatever the query memory. The finished set keeps Bloom filters of its blocks in at most
/// `max_bytes_for_bloom_filter` bytes, sized for the number of distinct keys that the builder counts as they
/// arrive, or for the keys that the size limits let the set write when these are fewer. It keeps a cache of
/// its blocks in at most `max_bytes_for_cache` bytes. The filters and the cache have budgets of their own
/// and do not count towards the size limits, so that they do not change which keys the set keeps in the
/// `break` mode. The final merge reads at most `max_merge_fan_in` temporary files at once, any number with 0,
/// as `max_external_merge_fan_in` describes.
std::unique_ptr<DiskSetBuilder> createDiskSetBuilder(
    size_t key_bytes,
    TemporaryDataOnDiskScopePtr tmp_data,
    const SizeLimits & limits,
    size_t max_bytes_before_external_set,
    size_t max_block_size,
    size_t min_free_disk_space,
    size_t max_merge_fan_in,
    size_t max_bytes_for_bloom_filter,
    size_t max_bytes_for_cache,
    QueryStatusPtr process_list_element);

}
