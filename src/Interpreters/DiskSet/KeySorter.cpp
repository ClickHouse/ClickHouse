#include <Interpreters/DiskSet/KeySorter.h>

#include <Interpreters/DiskSet/RunMerge.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Processors/Sources/ExternalMergeSource.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>

#include <algorithm>

namespace ProfileEvents
{
extern const Event ExternalProcessingIntermediateMerge;
extern const Event ExternalProcessingIntermediateMergeInputs;
extern const Event ExternalSetMerge;
extern const Event ExternalSetTailSpilledKeys;
extern const Event ExternalSetTailKeptKeys;
}

namespace DB
{

namespace
{

/// Returns the number of keys of `runs`.
template <typename Key>
size_t countKeys(std::span<const PaddedPODArray<Key>> runs)
{
    size_t keys = 0;
    for (const auto & run : runs)
        keys += run.size();
    return keys;
}

}

size_t estimateMemoryToSortRun(size_t bytes_in_run, size_t column_keys, size_t key_bytes, size_t buffer_size)
{
    const size_t buffer_bytes = bytes_in_run + column_keys * key_bytes; /// The buffer holds a run and one column
    const size_t sort_bytes = key_bytes <= sizeof(UInt64) ? buffer_bytes : 0; /// Radix sort copies the buffer
    return buffer_bytes + sort_bytes + 3 * buffer_size; /// Writing a temporary file takes three buffers
}

template <typename Key>
DiskSetKeySorter<Key>::DiskSetKeySorter(
    TemporaryDataOnDiskScopePtr tmp_data_,
    size_t bytes_in_run,
    size_t max_bytes_before_external_set_,
    size_t min_free_disk_space_,
    size_t max_merge_fan_in_,
    std::function<void()> check_time_limit_)
    : tmp_data(std::move(tmp_data_))
    , keys_in_run(std::max<size_t>(1, bytes_in_run / sizeof(Key))) /// A threshold below one key would give 0
    , max_bytes_before_external_set(max_bytes_before_external_set_)
    , min_free_disk_space(min_free_disk_space_)
    , max_merge_fan_in(max_merge_fan_in_)
    , check_time_limit(std::move(check_time_limit_))
    , run_builder(bytes_in_run)
{
    chassert(max_merge_fan_in == 0 || max_merge_fan_in >= 2);
}

template <typename Key>
DiskSetKeySorter<Key>::~DiskSetKeySorter() = default;

template <typename Key>
void DiskSetKeySorter<Key>::add(std::span<const Key> keys)
{
    if (auto run = run_builder.add(keys))
        addSortedRun(std::move(*run));
}

template <typename Key>
void DiskSetKeySorter<Key>::addSortedRun(Run run)
{
    chassert(!run.empty());
    chassert(std::ranges::adjacent_find(run, std::greater_equal{}) == run.end());
    std::vector<Run> runs_to_write;
    {
        std::lock_guard lock(mutex);
        bytes_in_memory_runs += run.allocated_bytes();
        memory_runs.push_back(std::move(run));
        if (bytes_in_memory_runs < keys_in_run * sizeof(Key)
            || getCurrentQueryMemoryUsage() <= static_cast<Int64>(max_bytes_before_external_set))
            return;
        /// Moves the runs to disk to free their memory. This thread writes them, and the others add runs
        /// meanwhile.
        runs_to_write = takeMemoryRuns(memory_runs.size());
    }
    writeTakenRuns(std::move(runs_to_write));
}

template <typename Key>
void DiskSetKeySorter<Key>::flushSortedRuns()
{
    std::vector<Run> runs_to_write;
    {
        std::lock_guard lock(mutex);
        runs_to_write = takeMemoryRuns(memory_runs.size());
    }
    if (!runs_to_write.empty())
        writeTakenRuns(std::move(runs_to_write));
}

template <typename Key>
std::vector<typename DiskSetKeySorter<Key>::Run> DiskSetKeySorter<Key>::takeMemoryRuns(size_t count)
{
    std::vector<Run> runs(std::make_move_iterator(memory_runs.begin()), std::make_move_iterator(memory_runs.begin() + count));
    memory_runs.erase(memory_runs.begin(), memory_runs.begin() + count);
    for (const auto & run : runs)
        bytes_in_memory_runs -= run.allocated_bytes();
    return runs;
}

template <typename Key>
void DiskSetKeySorter<Key>::writeTakenRuns(std::vector<Run> runs)
{
    FileRun file_run = mergeIntoFile(toMergeRuns(runs));
    std::lock_guard lock(mutex);
    file_runs.push_back(std::move(file_run));
}

template <typename Key>
std::vector<typename DiskSetKeySorter<Key>::MergeRun> DiskSetKeySorter<Key>::toMergeRuns(std::span<const Run> runs)
{
    std::vector<MergeRun> merge_runs;
    merge_runs.reserve(runs.size());
    for (const auto & run : runs)
        merge_runs.push_back(MergeRun::inMemory({run.data(), run.size()}));
    return merge_runs;
}

template <typename Key>
typename DiskSetKeySorter<Key>::FileRun DiskSetKeySorter<Key>::mergeIntoFile(std::vector<MergeRun> runs) const
{
    size_t keys = 0; /// An upper bound for the file: the merge drops repeats across runs
    for (const auto & run : runs)
        keys += run.size();
    const Key first = std::ranges::min(runs, {}, &MergeRun::first).first;
    const Key last = std::ranges::max(runs, {}, &MergeRun::last).last;
    const size_t num_runs = runs.size();

    auto file = std::make_unique<TemporaryDataBuffer>(tmp_data, getTemporaryFileReserveSize(keys * sizeof(Key), min_free_disk_space));
    auto chains = DiskSetRunMerge::makeChains<Key>(runs);
    DiskSetRunMerge::merge(std::move(chains), DiskSetRunMerge::keys_per_batch<Key>, [&](std::span<const Key> batch)
    {
        file->write(reinterpret_cast<const char *>(batch.data()), batch.size_bytes()); /// The file holds raw keys
        check_time_limit(); /// Throws to stop the merge of a cancelled query
        return true;
    });
    file->finishWriting(); /// Flushes the file and frees its write buffers
    LOG_TRACE(
        getLogger("DiskSetKeySorter"),
        "Wrote {} runs with {} keys of a set of IN to temporary file {}",
        num_runs,
        keys,
        file->describeFilePath());
    return {std::move(file), first, last};
}

template <typename Key>
void DiskSetKeySorter<Key>::mergeSmallestChains()
{
    const auto chain_keys = [&](const std::vector<size_t> & chain)
    {
        size_t keys = 0;
        for (const size_t file : chain)
            keys += file_runs[file].toMergeRun().size();
        return keys;
    };
    while (true)
    {
        auto chains = DiskSetRunMerge::splitIntoChains<FileRun>(file_runs);
        if (!ExternalMergeSource::needsIntermediateMerges(chains.size(), max_merge_fan_in))
            return;

        /// The merge takes the smallest chains, so that the intermediate merges rewrite the fewest keys.
        const size_t count = ExternalMergeSource::countIntermediateMergeInputs(chains.size(), max_merge_fan_in);
        std::ranges::sort(chains, {}, chain_keys);
        std::vector<MergeRun> runs;
        std::vector<size_t> merged_files;
        for (size_t i = 0; i < count; ++i)
        {
            for (const size_t file : chains[i])
            {
                runs.push_back(file_runs[file].toMergeRun());
                merged_files.push_back(file);
            }
        }
        FileRun merged = mergeIntoFile(std::move(runs));
        ProfileEvents::increment(ProfileEvents::ExternalProcessingIntermediateMerge);
        ProfileEvents::increment(ProfileEvents::ExternalProcessingIntermediateMergeInputs, merged_files.size());

        /// Deletes the files that the new one holds. The order of the files does not matter, so each takes
        /// the place of the last one, from the highest index down.
        std::ranges::sort(merged_files, std::greater{});
        for (const size_t file : merged_files)
        {
            file_runs[file] = std::move(file_runs.back());
            file_runs.pop_back();
        }
        file_runs.push_back(std::move(merged));
    }
}

template <typename Key>
size_t DiskSetKeySorter<Key>::estimateMemoryToMerge(size_t num_chains, size_t batch_size) const
{
    const size_t buffer_size = tmp_data->getSettings().buffer_size;
    /// Every chain reads one file at a time, with the same reader.
    const size_t reader_bytes = DiskSetRunMerge::estimateMemoryToReadFile<Key>(buffer_size);
    const size_t files_bytes = ExternalMergeSource::estimateFileMemory(
        num_chains, max_merge_fan_in, num_chains * reader_bytes, reader_bytes, reader_bytes,
        getTemporaryFileWriteBuffersSize(buffer_size));
    return files_bytes + batch_size * sizeof(Key); /// The batch that the final merge fills
}

template <typename Key>
size_t DiskSetKeySorter<Key>::countRunsToWriteBeforeMerge(size_t batch_size) const
{
    const size_t query_memory = std::max<Int64>(0, getCurrentQueryMemoryUsage()); /// Can briefly be negative
    const size_t num_chains = DiskSetRunMerge::splitIntoChains<FileRun>(file_runs).size();
    if (query_memory + estimateMemoryToMerge(num_chains, batch_size) <= max_bytes_before_external_set)
        return 0;

    /// The runs written to a file free their memory, and the merges have at most one more chain.
    const size_t memory_after_write = query_memory + estimateMemoryToMerge(num_chains + 1, batch_size);
    size_t freed_bytes = 0;
    for (size_t count = 1; count < memory_runs.size(); ++count)
    {
        freed_bytes += memory_runs[count - 1].allocated_bytes();
        if (memory_after_write <= max_bytes_before_external_set + freed_bytes)
            return count;
    }
    return memory_runs.size();
}

template <typename Key>
void DiskSetKeySorter<Key>::merge(size_t batch_size, const std::function<bool(std::span<const Key>)> & consume)
{
    if (auto run = run_builder.finish())
    {
        memory_runs.push_back(std::move(*run)); /// The last keys make a run, however few
        bytes_in_memory_runs += memory_runs.back().allocated_bytes();
    }

    /// A sorter without keys has no runs.
    if (file_runs.empty() && memory_runs.empty())
        return;

    /// A write frees the memory of its runs and adds a reader, so the budget measures query memory again, as
    /// external `DISTINCT` does, until the merge fits or no runs stay in memory.
    while (const size_t count = countRunsToWriteBeforeMerge(batch_size))
    {
        ProfileEvents::increment(ProfileEvents::ExternalSetTailSpilledKeys, countKeys<Key>({memory_runs.data(), count}));
        LOG_TRACE(
            getLogger("DiskSetKeySorter"),
            "Writing {} of {} runs of a set of IN in memory to a temporary file before the merge (query memory: {}, spill threshold: {})",
            count,
            memory_runs.size(),
            formatReadableSizeWithBinarySuffix(getCurrentQueryMemoryUsage()),
            formatReadableSizeWithBinarySuffix(max_bytes_before_external_set));
        writeTakenRuns(takeMemoryRuns(count));
    }
    ProfileEvents::increment(ProfileEvents::ExternalSetTailKeptKeys, countKeys<Key>(memory_runs));
    mergeSmallestChains();

    std::vector<MergeRun> runs;
    runs.reserve(file_runs.size() + memory_runs.size());
    for (const auto & file_run : file_runs)
        runs.push_back(file_run.toMergeRun());
    for (auto & run : toMergeRuns(memory_runs))
        runs.push_back(std::move(run));
    auto chains = DiskSetRunMerge::makeChains<Key>(runs);

    if (!file_runs.empty())
    {
        ProfileEvents::increment(ProfileEvents::ExternalSetMerge);
        LOG_TRACE(
            getLogger("DiskSetKeySorter"),
            "Merging {} runs of a set of IN in temporary files and {} in memory, in {} chains of runs that do not overlap",
            file_runs.size(),
            memory_runs.size(),
            chains.size());
    }

    DiskSetRunMerge::merge(std::move(chains), batch_size, consume);
}

template class DiskSetKeySorter<UInt8>;
template class DiskSetKeySorter<UInt16>;
template class DiskSetKeySorter<UInt32>;
template class DiskSetKeySorter<UInt64>;
template class DiskSetKeySorter<UInt128>;
template class DiskSetKeySorter<UInt256>;

}
