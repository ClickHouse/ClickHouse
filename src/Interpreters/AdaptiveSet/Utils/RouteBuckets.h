#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <atomic>
#include <bit>


namespace DB
{

/// A stream appends its fingerprints to this many buffers, one per bucket of the build. With 256 buffers,
/// the append positions of a stream stay in the first-level cache and the TLB. Measurements showed that
/// more buffers slow down the route and save large builds little.
inline constexpr size_t route_bucket_bits = 8;
inline constexpr size_t num_route_buckets = 1 << route_bucket_bits;

/// A build worker has work for every this many bytes of buffered fingerprints, about a millisecond of
/// inserts.
inline constexpr size_t build_worker_bytes = 1 << 20;

/// Calls `consume(const char * fingerprints, size_t num_fingerprints)` for each chunk of `bucket` in every
/// stream.
template <typename Buffers, typename Consume>
void forEachBucketChunk(const VectorWithMemoryTracking<Buffers *> & streams, size_t bucket, Consume && consume)
{
    for (const auto * fingerprints : streams)
        fingerprints->forEachChunk(bucket, consume);
}

template <typename Buffers>
void releaseBucket(const VectorWithMemoryTracking<Buffers *> & streams, size_t bucket)
{
    for (auto * fingerprints : streams)
        fingerprints->releaseBucket(bucket);
}

/// Hands out the route buckets to the threads of a build stage, a claim of buckets at a time. A claim holds
/// about `build_worker_bytes` of buffered fingerprints rather than a share of the form, because repeats can
/// make the buffers far larger than the form: 1M distinct keys in 100M rows can buffer 76M fingerprints for
/// a table of 16 MiB.
class RouteBucketClaims
{
public:
    /// `fingerprints_bytes` is the bytes of the fingerprints that the streams buffer.
    explicit RouteBucketClaims(size_t fingerprints_bytes)
        : buckets_per_claim(bucketsPerClaim(fingerprints_bytes))
        , num_workers(std::min(num_route_buckets / buckets_per_claim, std::max<size_t>(1, fingerprints_bytes / build_worker_bytes)))
    {
    }

    /// The threads that get claims: one per claim at most, and one per `build_worker_bytes` of fingerprints.
    [[nodiscard]] size_t numWorkers() const { return num_workers; }

    /// Calls `build_bucket(bucket)` for each bucket of the next claim that no thread has taken. Returns false
    /// once every bucket is claimed.
    template <typename BuildBucket>
    bool claimNext(BuildBucket && build_bucket)
    {
        const size_t first_bucket = next_bucket.fetch_add(buckets_per_claim, std::memory_order_relaxed);
        if (first_bucket >= num_route_buckets)
            return false;
        for (size_t bucket = first_bucket; bucket < first_bucket + buckets_per_claim; ++bucket)
            build_bucket(bucket);
        return true;
    }

private:
    /// Returns the buckets of a claim, so that it gets fingerprints of about `build_worker_bytes` when the
    /// streams buffer `fingerprints_bytes` of fingerprints. It is a power of two, so the claims divide the
    /// buckets.
    static size_t bucketsPerClaim(size_t fingerprints_bytes)
    {
        chassert(fingerprints_bytes);
        const size_t buckets = num_route_buckets * build_worker_bytes / fingerprints_bytes;
        return std::min(num_route_buckets, std::bit_floor(std::max<size_t>(1, buckets)));
    }

    const size_t buckets_per_claim;
    const size_t num_workers;
    std::atomic<size_t> next_bucket{0};
};

}
