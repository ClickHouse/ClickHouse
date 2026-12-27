#pragma once

#include <base/defines.h>
#include <base/types.h>
#include <Common/Stopwatch.h>

#include <atomic>
#include <chrono>
#include <limits>
#include <mutex>

namespace DB
{

class FileCacheSegmentSizes;

/// Splits the bytes of one `FileCache` per time window of `efficiency_window_sec` into active (served from the
/// cache in the window), passive (not served, but in a file segment with a hit in the window) and idle (in file
/// segments with no hit), for all and for large file segments. File segments add deltas to the counters of the
/// running window; the first call after a window ends freezes it into the snapshot that the metrics report.
/// The counters are atomics without a common lock, so a racing update can land in the next window; that is fine
/// for statistics.
class FileCacheEfficiency
{
public:
    using Window = UInt32;
    static constexpr Window NEVER_READ = std::numeric_limits<Window>::max();

    struct Snapshot
    {
        UInt64 active_bytes = 0;
        UInt64 passive_bytes = 0;
        UInt64 idle_bytes = 0;
        UInt64 large_active_bytes = 0;
        UInt64 large_passive_bytes = 0;
        UInt64 large_idle_bytes = 0;
    };

    /// `segment_sizes` gives the bytes of the cache, for all and for large file segments.
    FileCacheEfficiency(UInt64 window_sec_, const FileCacheSegmentSizes & segment_sizes_);

    bool isEnabled() const { return window_sec != 0; }

    /// The window of the clock of the caller. Does not rotate.
    Window windowOfClock() const;

    /// Rotates if the clock passed the current window, and returns the window of the cache: it can be later than
    /// `windowOfClock`, because another thread can read a later clock and rotate first.
    Window rotateToClock();

    /// A change of the bytes of one file segment, for all and for large file segments.
    struct Delta
    {
        Int64 active = 0;
        Int64 passive = 0;
        Int64 large_active = 0;
        Int64 large_passive = 0;

        /// `bytes` move from passive to active (negative: back); the bytes of each class stay the same.
        static Delta move(Int64 bytes, bool large) { return {bytes, -bytes, large ? bytes : 0, large ? -bytes : 0}; }
        /// The bytes of a file segment join the classes.
        static Delta enroll(Int64 active, Int64 passive, bool large) { return {active, passive, large ? active : 0, large ? passive : 0}; }
        /// The bytes of a file segment leave the classes.
        static Delta dismiss(Int64 active, Int64 passive, bool large) { return enroll(-active, -passive, large); }

        Delta operator+(const Delta & other) const
        {
            return {active + other.active, passive + other.passive, large_active + other.large_active, large_passive + other.large_passive};
        }
    };

    /// The updates below are no-ops unless `segment_window` is the current window.
    void addPassiveBytes(Window segment_window, Int64 bytes, bool large);
    void apply(Window segment_window, const Delta & delta);

    /// The last full window.
    Snapshot getSnapshot();

    void shiftTimeForTesting(std::chrono::milliseconds shift) { time_shift_for_testing_ms += shift.count(); }

private:
    /// Lazy: the first call after the window ends freezes it. The asynchronous metrics bound the lag.
    void rotateIfNeeded(Window now_window);
    /// `rotateIfNeeded` without its lock-free check.
    void rotateLocked(Window now_window) TSA_REQUIRES(rotation_mutex);

    struct WindowStats
    {
        std::atomic<Int64> active = 0;
        std::atomic<Int64> passive = 0;

        void add(Int64 active_delta, Int64 passive_delta);
    };

    const UInt64 window_sec;
    const FileCacheSegmentSizes & segment_sizes;
    Stopwatch watch;
    std::atomic<Int64> time_shift_for_testing_ms = 0;

    std::atomic<Window> window = 0;
    /// `stats` counts all file segments, `large_stats` only the large ones (range > `boundary_alignment`).
    WindowStats stats;
    WindowStats large_stats;

    /// Serializes the rotations and guards `snapshot`. The updates do not take it.
    std::mutex rotation_mutex;
    Snapshot snapshot TSA_GUARDED_BY(rotation_mutex);
};

}
