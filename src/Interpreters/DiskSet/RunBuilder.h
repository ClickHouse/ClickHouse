#pragma once

#include <Common/PODArray.h>

#include <optional>
#include <span>

namespace DB
{

/// Makes runs of sorted distinct keys from keys that arrive in any order and with repeats. `Key` is an
/// unsigned integer of 8 to 256 bits.
///
/// Keys collect in a buffer. Once the buffer holds `bytes_in_run` bytes, it is sorted as a whole and its
/// repeats are dropped: by radix sort for keys of up to 64 bits and by comparisons for wider keys. If at
/// least half of `bytes_in_run` bytes remain, they become a run, and otherwise they stay and are sorted again
/// with the keys that follow, so that repeated keys do not make small runs.
template <typename Key>
class DiskSetRunBuilder
{
public:
    using Run = PaddedPODArray<Key>;

    explicit DiskSetRunBuilder(size_t bytes_in_run);

    /// Adds keys, and returns the run that they complete, if any.
    std::optional<Run> add(std::span<const Key> keys);

    /// Returns the keys that are not in a run yet as a run, however few, or nothing when there are none.
    std::optional<Run> finish();

    [[nodiscard]] bool empty() const { return pending.empty(); }

    /// Returns the bytes of the buffer of the keys that are not in a run yet.
    [[nodiscard]] size_t allocatedBytes() const { return pending.allocated_bytes(); }

private:
    const size_t keys_in_run;

    /// The keys that are not in a run yet.
    Run pending;
};

}
