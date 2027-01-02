#pragma once

#include <Interpreters/DiskSet/RunBuilder.h>
#include <Interpreters/DiskSet/RunMerge.h>
#include <Common/PODArray.h>

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

namespace DB
{

class TemporaryDataBuffer;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;

/// Sorts the keys of a set on disk and drops their repeats, in memory while tracked query memory stays within
/// the spill threshold of the set, and in runs written to temporary files once it does not. `Key` is an
/// unsigned integer of 8 to 256 bits.
///
/// Keys arrive in any order, and a `DiskSetRunBuilder` makes runs of `bytes_in_run` bytes of sorted distinct
/// keys from them. Threads that sort their own keys add their runs with `addSortedRun`, at the same time, so
/// the runs can be smaller.
/// The runs stay in memory until query memory exceeds `max_bytes_before_external_set` and they hold at least
/// `bytes_in_run` bytes together, and then the runs in memory merge into one temporary file, so a file takes
/// many small runs. The thread whose run crosses that bound writes the file without a lock, while the other
/// threads keep adding runs. `merge` merges all runs, in memory and in files. Before that, when query memory
/// and the memory of the merge would exceed `max_bytes_before_external_set`, it writes as few runs in memory
/// to a temporary file as free enough memory, as external `DISTINCT` does with the rest of its input. A merge
/// reads runs that do not overlap, or share only the key at their boundary, one after another as one chain,
/// so the runs of keys that arrive in order need no comparisons between them, and their files need one
/// reader. The final merge reads at most `max_merge_fan_in` chains of files at once: above that,
/// intermediate merges combine the smallest chains first, as external sorting combines the smallest files.
///
/// An external sort of blocks sorts each block as it arrives and merges sorted blocks into each run, and
/// again runs into the result, comparing rows of columns. Sorting a run as a whole and merging plain keys
/// cost several times less.
template <typename Key>
class DiskSetKeySorter
{
public:
    /// `check_time_limit` throws when the query is cancelled or out of time. The sorter calls it after each
    /// batch that it writes to a temporary file, because a write of many runs can take long within one call
    /// of `add` or `merge`.
    /// `max_merge_fan_in` of 0 lets the final merge read any number of chains; a nonzero one is at least 2.
    DiskSetKeySorter(
        TemporaryDataOnDiskScopePtr tmp_data_,
        size_t bytes_in_run_,
        size_t max_bytes_before_external_set_,
        size_t min_free_disk_space_,
        size_t max_merge_fan_in_,
        std::function<void()> check_time_limit_);
    ~DiskSetKeySorter();

    using Run = typename DiskSetRunBuilder<Key>::Run;

    /// Adds keys in any order and with repeats. One thread at a time adds keys this way, and never while
    /// threads add runs with `addSortedRun`.
    void add(std::span<const Key> keys);

    /// Adds a nonempty run of sorted distinct keys, as `DiskSetRunBuilder` makes them. Threads may add runs
    /// at the same time.
    void addSortedRun(Run run);

    /// Writes all completed runs in memory to a temporary file. A thread may call it while others add runs:
    /// the runs that a concurrent `addSortedRun` took out to write are written by that call, possibly after
    /// this one returns.
    void flushSortedRuns();

    /// Returns the bytes of the sorted runs that wait in memory. Threads may call it while others add runs.
    [[nodiscard]] size_t getBytesInMemoryRuns() const { return bytes_in_memory_runs.load(std::memory_order_relaxed); }

    /// Whether no keys were added. Call after every `add`, `addSortedRun` and `flushSortedRuns` has returned.
    bool empty() const { return run_builder.empty() && memory_runs.empty() && file_runs.empty(); }

    /// Passes each distinct key once, in ascending order, to `consume`, in batches of `batch_size` keys but
    /// the last one, and stops when `consume` returns false. A batch is valid only until `consume` returns.
    /// Call once, after every `add`, `addSortedRun` and `flushSortedRuns` has returned. Memory that the
    /// caller takes before the call counts towards the threshold that the merge keeps to, and memory that
    /// `consume` takes during the call does not.
    void merge(size_t batch_size, const std::function<bool(std::span<const Key>)> & consume);

private:
    using MergeRun = DiskSetRunMerge::Run<Key>;

    /// A run that left memory for a temporary file, with its first and last keys, which tell a merge whether
    /// the run overlaps other runs.
    struct FileRun
    {
        std::unique_ptr<TemporaryDataBuffer> file;
        Key first;
        Key last;

        [[nodiscard]] MergeRun toMergeRun() const { return MergeRun::inFile(*file, first, last); }
    };

    /// Returns runs of a merge that read `runs`, runs in memory.
    static std::vector<MergeRun> toMergeRuns(std::span<const Run> runs);

    /// Merges `runs`, sorted runs in memory or in files, into one new temporary file. It touches no state of
    /// the sorter, so threads call it without the lock.
    [[nodiscard]] FileRun mergeIntoFile(std::vector<MergeRun> runs) const;

    /// Takes the first `count` runs in memory out of the sorter, so that a thread can write them without the
    /// lock. The caller holds `mutex` while threads may add runs.
    [[nodiscard]] std::vector<Run> takeMemoryRuns(size_t count);

    /// Merges `runs`, which the caller took out of the sorter, into a temporary file without the lock, and
    /// adds the file under it. The runs keep their memory until the file is written.
    void writeTakenRuns(std::vector<Run> runs);

    /// Merges the files of the smallest chains into one until the final merge reads at most
    /// `max_merge_fan_in` chains.
    void mergeSmallestChains();

    /// Returns the most memory that the merges of files in `num_chains` chains take besides the runs in
    /// memory, when the final merge passes batches of `batch_size` keys. The merges run one at a time and
    /// read at most `max_merge_fan_in` chains at once, a file of each, and an intermediate merge also writes
    /// its file, as in external sorting (see `ExternalMergeSource::estimateFileMemory`).
    [[nodiscard]] size_t estimateMemoryToMerge(size_t num_chains, size_t batch_size) const;

    /// Returns how many runs in memory, from the first, to write to a temporary file before a merge in
    /// batches of `batch_size` keys. None, when query memory and the memory of the merges fit within
    /// `max_bytes_before_external_set`. Otherwise, as few as free the memory that they exceed it by, together
    /// with the memory of reading the new file, or all of them when no fewer do. The readers of the files can
    /// exceed the threshold on their own, so writing all runs in memory does not bound the merge.
    size_t countRunsToWriteBeforeMerge(size_t batch_size) const;

    TemporaryDataOnDiskScopePtr tmp_data;
    const size_t bytes_in_run;
    const size_t max_bytes_before_external_set;
    const size_t min_free_disk_space;
    const size_t max_merge_fan_in;
    const std::function<void()> check_time_limit;

    /// Makes runs of the keys that `add` takes.
    DiskSetRunBuilder<Key> run_builder;

    /// Guards the runs in memory, their bytes and the files while threads add runs with `addSortedRun` and
    /// `flushSortedRuns`.
    std::mutex mutex;

    /// Runs of sorted distinct keys, and the bytes that the runs in memory take, which threads read without
    /// the lock (see `getBytesInMemoryRuns`).
    std::vector<Run> memory_runs;
    std::atomic<size_t> bytes_in_memory_runs = 0;
    std::vector<FileRun> file_runs;
};

/// Returns the memory that a `DiskSetKeySorter` of keys of `key_bytes` bytes needs to sort and write a run of
/// `bytes_in_run` bytes that a column of `column_keys` keys completes: the buffer of keys, which holds the
/// run and the column, the copy of the buffer that radix sort takes for keys of up to 64 bits, and three
/// buffers of temporary files of `buffer_size` bytes.
size_t estimateMemoryToSortRun(size_t bytes_in_run, size_t column_keys, size_t key_bytes, size_t buffer_size);

}
