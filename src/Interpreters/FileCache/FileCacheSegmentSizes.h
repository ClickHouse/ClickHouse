#pragma once

#include <base/types.h>
#include <base/unit.h>

#include <array>
#include <atomic>

namespace DB
{

/// The file segments of one `FileCache` by range size: their number and reserved bytes per bucket, and the
/// reserved bytes of large ones (range > `boundary_alignment`). Temporary data does not count.
/// A file segment changes them when it is loaded, released by a holder, shrunk or removed, not at each reservation.
class FileCacheSegmentSizes
{
public:
    /// Inclusive upper bounds; the last bucket has none.
    static constexpr std::array<size_t, 6> BOUNDS = {512_KiB, 1_MiB, 2_MiB, 4_MiB, 8_MiB, 16_MiB};
    static constexpr size_t NUM_BUCKETS = BOUNDS.size() + 1;

    struct Class
    {
        UInt8 bucket = 0;
        /// Large segments have size bigger than `boundary_alignment`
        bool large = false;
    };

    struct Bucket
    {
        UInt64 segments = 0;
        UInt64 bytes = 0;
    };
    using Buckets = std::array<Bucket, NUM_BUCKETS>;

    explicit FileCacheSegmentSizes(size_t boundary_alignment_) : boundary_alignment(boundary_alignment_) {}

    Class getClass(size_t range_size) const;

    void add(Class size_class, Int64 segments, Int64 bytes);

    Buckets getBuckets() const;
    UInt64 getBytes() const;
    UInt64 getLargeBytes() const;

    /// The upper bound of the bucket in bytes, or "inf" for the last one.
    static String getBucketName(size_t bucket);

private:
    const size_t boundary_alignment;
    /// Per bucket of `BOUNDS`: how many accounted file segments fall into it by range size.
    std::array<std::atomic<Int64>, NUM_BUCKETS> segments{};
    /// Per bucket of `BOUNDS`: the accounted `reserved_size` of the file segments that fall into it.
    std::array<std::atomic<Int64>, NUM_BUCKETS> bytes{};
    /// The accounted `reserved_size` of file segments with a range larger than `boundary_alignment`, across buckets.
    std::atomic<Int64> large_bytes = 0;
};

}
