#include <Interpreters/DiskSet/RunBuilder.h>

#include <Common/RadixSort.h>
#include <base/sort.h>

#include <algorithm>

namespace DB
{

namespace
{

/// Sorts `keys` and drops their repeats.
template <typename Key>
void sortAndDeduplicate(PaddedPODArray<Key> & keys)
{
    if constexpr (sizeof(Key) <= sizeof(UInt64)) /// One pass per byte, or none for keys that come sorted
        RadixSort<RadixSortUIntTraits<Key>>::executeLSDWithTrySort(keys.data(), keys.size());
    else
        ::sort(keys.begin(), keys.end()); /// Radix sort would take 16 or 32 passes
    keys.resize(std::unique(keys.begin(), keys.end()) - keys.begin()); /// Sorting makes repeats adjacent
}

}

template <typename Key>
DiskSetRunBuilder<Key>::DiskSetRunBuilder(size_t bytes_in_run)
    : keys_in_run(std::max<size_t>(1, bytes_in_run / sizeof(Key))) /// A threshold below one key would give 0
{
}

template <typename Key>
std::optional<typename DiskSetRunBuilder<Key>::Run> DiskSetRunBuilder<Key>::add(std::span<const Key> keys)
{
    /// Between calls, the buffer holds fewer keys than a run, so it takes a run and the new keys at once
    /// instead of growing to the next power of two.
    if (pending.size() + keys.size() > pending.capacity())
        pending.reserve_exact(keys_in_run + keys.size());
    pending.insert(keys.begin(), keys.end());

    if (pending.size() < keys_in_run)
        return {}; /// Waits until the buffer holds a run

    sortAndDeduplicate(pending);
    if (pending.size() * 2 < keys_in_run)
        return {}; /// Fewer than half a run stay, so the next sort follows at least half a run of new keys

    return std::exchange(pending, Run{}); /// The buffer becomes a run and starts empty
}

template <typename Key>
std::optional<typename DiskSetRunBuilder<Key>::Run> DiskSetRunBuilder<Key>::finish()
{
    if (pending.empty())
        return {};
    sortAndDeduplicate(pending);
    return std::exchange(pending, Run{});
}

template class DiskSetRunBuilder<UInt8>;
template class DiskSetRunBuilder<UInt16>;
template class DiskSetRunBuilder<UInt32>;
template class DiskSetRunBuilder<UInt64>;
template class DiskSetRunBuilder<UInt128>;
template class DiskSetRunBuilder<UInt256>;

}
