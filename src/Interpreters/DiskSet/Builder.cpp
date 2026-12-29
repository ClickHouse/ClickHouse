#include <Interpreters/DiskSet/Builder.h>
#include <Interpreters/DiskSet/Impl.h>

#include <Columns/ColumnsNumber.h>
#include <Core/Defines.h>
#include <Interpreters/DiskSet/KeySorter.h>
#include <Interpreters/ProcessList.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <base/getThreadId.h>

#include <array>
#include <mutex>
#include <span>

namespace DB
{

namespace ErrorCodes
{
extern const int QUERY_WAS_CANCELLED;
extern const int SET_SIZE_LIMIT_EXCEEDED;
}

namespace FailPoints
{
extern const char disk_set_builder_reach_time_limit[];
}

namespace
{

/// With runs of about 16 MiB, the final merge stays narrow even for large sets, as with external `DISTINCT`.
constexpr size_t DEFAULT_BYTES_IN_RUN = DEFAULT_BLOCK_SIZE * 256;

/// Counts the distinct keys of a set that threads add at the same time. A thread adds its keys to the first
/// of `num_shards` counters that no other thread holds, starting at the one that its id picks, so that
/// threads rarely wait for each other, and `getCount` merges the counters. A counter takes its memory at its
/// first use, so the keys of one thread take one counter.
template <typename Key>
class ConcurrentDistinctKeyCounter
{
public:
    void add(std::span<const Key> keys)
    {
        const size_t first = getThreadId() % num_shards;
        for (size_t i = 0; i < num_shards; ++i)
        {
            Shard & shard = shards[(first + i) % num_shards];
            std::unique_lock lock(shard.mutex, std::try_to_lock);
            if (lock.owns_lock())
            {
                shard.add(keys);
                return;
            }
        }

        /// Every counter is busy, so the thread waits for its first one.
        Shard & shard = shards[first];
        std::lock_guard lock(shard.mutex);
        shard.add(keys);
    }

    /// Merges the counters into one and returns its estimate. The caller guarantees that no thread adds keys.
    [[nodiscard]] size_t getCount()
    {
        Counter * merged = nullptr;
        for (auto & shard : shards)
        {
            if (!shard.counter)
                continue;
            if (merged)
                merged->merge(*shard.counter);
            else
                merged = shard.counter.get();
        }
        return merged ? merged->getCount() : 0;
    }

private:
    using Counter = typename DiskSetBlockFilters<Key>::DistinctKeyCounter;

    /// Enough counters for the count to keep up with the threads that sort runs, and few enough to take
    /// little memory.
    static constexpr size_t num_shards = 8;

    struct Shard
    {
        std::mutex mutex;
        std::unique_ptr<Counter> counter;

        void add(std::span<const Key> keys)
        {
            if (!counter)
                counter = std::make_unique<Counter>();
            counter->add(keys);
        }
    };

    std::array<Shard, num_shards> shards{};
};

}

size_t DiskSetBuilder::getMinBytesInRun(size_t max_bytes_before_external_set)
{
    /// Smaller runs would make the final merge wide, so only a spill threshold below the default
    /// run size makes runs smaller.
    return max_bytes_before_external_set
        ? std::min(max_bytes_before_external_set, DEFAULT_BYTES_IN_RUN) : DEFAULT_BYTES_IN_RUN;
}

size_t
DiskSetBuilder::estimateMemoryToWriteRun(size_t max_bytes_before_external_set, size_t max_block_size, size_t key_bytes, size_t buffer_size)
{
    return estimateMemoryToSortRun(getMinBytesInRun(max_bytes_before_external_set), max_block_size, key_bytes, buffer_size);
}

/// The builder adds each column of keys to a `DiskSetKeySorter`, and each run of `addSortedRun` as it is. The
/// sorter writes runs of sorted distinct keys to temporary files while tracked query memory exceeds
/// `max_bytes_before_external_set`, and merges them into a `DiskSetImpl` in batches of `max_block_size` keys.
/// The builder checks the size limits after each batch. In the `break` mode, it stops the merge at the batch
/// that reaches the limits. It checks the time limit of the query after each column of keys and after each
/// batch of every merge. The builder also counts the distinct keys as they arrive. The sorter passes on no
/// keys until all have arrived, so the builder creates the set before the merge, with filters sized for these
/// keys, or for fewer when the size limits let the set write fewer. The merge counts the memory of the
/// filters towards the spill threshold.
template <typename Key>
class DiskSetBuilderImpl final : public DiskSetBuilder
{
public:
    DiskSetBuilderImpl(
        TemporaryDataOnDiskScopePtr tmp_data_,
        const SizeLimits & limits_,
        size_t max_bytes_before_external_set_,
        size_t max_block_size_,
        size_t min_free_disk_space_,
        size_t max_merge_fan_in_,
        size_t max_bytes_for_bloom_filter_,
        size_t max_bytes_for_cache_,
        QueryStatusPtr process_list_element_);

    void add(ColumnPtr keys) override;
    void addSortedRun(ColumnPtr keys) override;
    void flushSortedRuns() override { sorter.flushSortedRuns(); }
    [[nodiscard]] size_t getBytesInSortedRun(size_t num_threads) const override;
    [[nodiscard]] size_t getBytesInMemoryRuns() const override { return sorter.getBytesInMemoryRuns(); }
    std::unique_ptr<DiskSet> finish() override;
    [[nodiscard]] bool isTruncated() const override { return truncated; }

private:
    /// Checks the size limits, which apply to the distinct keys of the set and to their bytes (see
    /// `DiskSetImpl::getTotalByteCount`). In the `break` mode, a set that reaches the limits keeps the keys
    /// that reached them. A set in memory does the same with the block that reaches its limits.
    void checkLimits(const DiskSetImpl<Key> & result);

    /// Returns the number of keys that the set is expected to write: the distinct keys that the builder
    /// counted, but at most the keys that the set writes before the size limits stop the merge in the `break`
    /// mode or make it throw in the `throw` mode.
    [[nodiscard]] size_t estimateKeysToWrite();

    /// Checks the time limit of the query, which throws in the `throw` overflow mode and when the query is
    /// cancelled. In the `break` mode, the limit stops the query without an exception, as the failpoint does,
    /// but a set without all its keys would give wrong results, so the builder throws instead.
    void checkTimeLimit() const;

    TemporaryDataOnDiskScopePtr tmp_data;
    SizeLimits limits;
    size_t max_bytes_before_external_set;
    size_t max_block_size;
    size_t min_free_disk_space;
    size_t max_bytes_for_bloom_filter;
    size_t max_bytes_for_cache;
    QueryStatusPtr process_list_element;

    /// Becomes true when the set reaches its size limits in the `break` overflow mode and keeps no more keys.
    bool truncated = false;

    /// Counts the distinct keys for the filters of the set. It is null when the budget of the filters is 0.
    std::unique_ptr<ConcurrentDistinctKeyCounter<Key>> distinct_key_counter;

    DiskSetKeySorter<Key> sorter;
};

template <typename Key>
DiskSetBuilderImpl<Key>::DiskSetBuilderImpl(
    TemporaryDataOnDiskScopePtr tmp_data_,
    const SizeLimits & limits_,
    size_t max_bytes_before_external_set_,
    size_t max_block_size_,
    size_t min_free_disk_space_,
    size_t max_merge_fan_in_,
    size_t max_bytes_for_bloom_filter_,
    size_t max_bytes_for_cache_,
    QueryStatusPtr process_list_element_)
    : tmp_data(std::move(tmp_data_))
    , limits(limits_)
    , max_bytes_before_external_set(max_bytes_before_external_set_)
    , max_block_size(max_block_size_)
    , min_free_disk_space(min_free_disk_space_)
    , max_bytes_for_bloom_filter(max_bytes_for_bloom_filter_)
    , max_bytes_for_cache(max_bytes_for_cache_)
    , process_list_element(std::move(process_list_element_))
    , sorter(
          tmp_data,
          getMinBytesInRun(max_bytes_before_external_set_),
          max_bytes_before_external_set_,
          min_free_disk_space,
          max_merge_fan_in_,
          [this] { checkTimeLimit(); })
{
    if (max_bytes_for_bloom_filter)
        distinct_key_counter = std::make_unique<ConcurrentDistinctKeyCounter<Key>>();
}

template <typename Key>
void DiskSetBuilderImpl<Key>::add(ColumnPtr keys)
{
    const auto & values = assert_cast<const ColumnVector<Key> &>(*keys).getData();
    if (distinct_key_counter)
        distinct_key_counter->add({values.data(), values.size()});
    sorter.add({values.data(), values.size()});

    /// A set that spills passes all the keys that it holds in memory to `add` in one loop, which no pipeline
    /// interrupts, so the builder checks the time limit after each column itself.
    checkTimeLimit();
}

template <typename Key>
void DiskSetBuilderImpl<Key>::addSortedRun(ColumnPtr keys)
{
    auto column = IColumn::mutate(std::move(keys));
    auto & run = assert_cast<ColumnVector<Key> &>(*column).getData();
    if (distinct_key_counter)
        distinct_key_counter->add({run.data(), run.size()});
    sorter.addSortedRun(std::move(run));
    checkTimeLimit();
}

template <typename Key>
size_t DiskSetBuilderImpl<Key>::getBytesInSortedRun(size_t num_threads) const
{
    const size_t bytes_in_run = getMinBytesInRun(max_bytes_before_external_set);
    const size_t bytes_of_buffers = max_bytes_before_external_set ? max_bytes_before_external_set / 2 : bytes_in_run;
    return std::min(bytes_in_run, bytes_of_buffers / num_threads);
}

template <typename Key>
void DiskSetBuilderImpl<Key>::checkLimits(const DiskSetImpl<Key> & result)
{
    if (!limits.check(result.getTotalRowCount(), result.getTotalByteCount(), "IN-set", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
    {
        LOG_TRACE(getLogger("DiskSetBuilder"), "The set reached its size limits with {} keys", result.getTotalRowCount());
        truncated = true;
    }
}

template <typename Key>
size_t DiskSetBuilderImpl<Key>::estimateKeysToWrite()
{
    const size_t distinct_keys = distinct_key_counter->getCount();
    size_t max_keys = distinct_keys;
    if (limits.max_rows)
        max_keys = std::min<size_t>(max_keys, limits.max_rows);

    /// The set counts `sizeof(Key)` bytes for each key (see `DiskSetImpl::getTotalByteCount`).
    if (limits.max_bytes)
        max_keys = std::min<size_t>(max_keys, limits.max_bytes / sizeof(Key));

    /// The merge checks the limits after each batch, so the set writes at most one batch past them.
    return std::min(distinct_keys, max_keys + max_block_size);
}

template <typename Key>
void DiskSetBuilderImpl<Key>::checkTimeLimit() const
{
    bool within_time_limit = !process_list_element || process_list_element->checkTimeLimit();
    fiu_do_on(FailPoints::disk_set_builder_reach_time_limit, { within_time_limit = false; });
    if (!within_time_limit)
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled before the set of IN was written to disk");
}

template <typename Key>
std::unique_ptr<DiskSet> DiskSetBuilderImpl<Key>::finish()
{
    checkTimeLimit();
    if (sorter.empty())
        return std::make_unique<DiskSetImpl<Key>>(); /// A set without keys has no file

    auto result = std::make_unique<DiskSetImpl<Key>>(
        tmp_data,
        min_free_disk_space,
        distinct_key_counter ? estimateKeysToWrite() : 0,
        max_bytes_for_bloom_filter,
        max_bytes_for_cache);
    sorter.merge(max_block_size, [&](std::span<const Key> keys)
    {
        result->add(keys);
        checkLimits(*result);
        if (truncated) /// The set keeps no more keys
            return false;
        checkTimeLimit();
        return true;
    });
    result->finishWriting();
    return result;
}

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
    QueryStatusPtr process_list_element)
{
    return callWithDiskSetKeyType(
        key_bytes,
        [&]<typename Key>() -> std::unique_ptr<DiskSetBuilder>
        {
            return std::make_unique<DiskSetBuilderImpl<Key>>(
                std::move(tmp_data),
                limits,
                max_bytes_before_external_set,
                max_block_size,
                min_free_disk_space,
                max_merge_fan_in,
                max_bytes_for_bloom_filter,
                max_bytes_for_cache,
                std::move(process_list_element));
        });
}

}
