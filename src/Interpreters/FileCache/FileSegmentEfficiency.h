#pragma once

#include <IO/ByteRange.h>
#include <Interpreters/FileCache/FileCacheEfficiency.h>
#include <Interpreters/FileCache/FileSegmentInfo.h>

#include <atomic>
#include <vector>

namespace DB
{

/// The part of `FileCacheEfficiency` that lives in one file segment: which 64 KiB granules were served in the
/// segment's last hit window, and what the window before that looked like. Readers mark granules without a
/// lock; every other method, including `account` that pushes the marks into the cache counters, needs the
/// lock of the file segment.
class FileSegmentEfficiency
{
public:
    /// The last granule is cut at the end of the file segment.
    static constexpr size_t GRANULE_SIZE = 64 * 1024;

    /// Allocates the granules here: the range never grows.
    explicit FileSegmentEfficiency(size_t range_size);

    /// Lock-free. Marks the granules of `read` in `range`.
    void markRead(ByteRange range, ByteRange read);
    /// Lock-free. Whether some marked granules are not counted yet.
    [[nodiscard]] bool hasUnaccountedReads() const;
    /// Counts the granules marked since the last call in the current window. The first call in a window
    /// makes `reserved_bytes` passive, except the active ones.
    void account(FileCacheEfficiency & cache_efficiency, size_t range_size, Int64 reserved_bytes, bool large);

    void addReservedBytes(FileCacheEfficiency & cache_efficiency, Int64 delta, bool large) const;
    /// The range shrank from `old_range_size`: the last granule is cut at the new end, and the size class may change.
    void shrink(FileCacheEfficiency & cache_efficiency, size_t old_range_size, size_t range_size, Int64 reserved_bytes, bool was_large, bool large) const;
    void remove(FileCacheEfficiency & cache_efficiency, size_t range_size, Int64 reserved_bytes, bool large) const;

    [[nodiscard]] FileSegmentEfficiencyInfo getInfo(FileCacheEfficiency::Window current_window, size_t range_size, size_t downloaded_size) const;

private:
    [[nodiscard]] size_t getActiveBytes(size_t range_size) const;
    void startWindow(FileCacheEfficiency::Window new_window, size_t range_size);

    /// Two bitsets; each bit is a granule of `GRANULE_SIZE` (64 KiB), set when at least one byte of it was served
    /// from the cache. The bits are packed into `UInt64` elements, called words below: one word holds 64 granules,
    /// that is 4 MiB of the range. `read_granules`: granules read since the last `account`, set by readers without
    /// a lock. `active_granules`: granules already counted as active in `hit_window`.
    std::vector<std::atomic<UInt64>> read_granules;
    std::vector<UInt64> active_granules;
    FileCacheEfficiency::Window hit_window = FileCacheEfficiency::NEVER_READ;
    /// The window before `hit_window` with a cache hit, and its active bytes.
    FileCacheEfficiency::Window previous_hit_window = FileCacheEfficiency::NEVER_READ;
    UInt64 previous_active_bytes = 0;
};

}
