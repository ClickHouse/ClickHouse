#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <cstddef>
#include <utility>

namespace DB
{

/// The positions of a stable scatter of elements into buckets, computed on several threads.
///
/// The input is split into units (consecutive parts of the input, one job each). In the output, the
/// elements of bucket 0 come first, then those of bucket 1, and so on, and inside a bucket they keep
/// the order of the input.
///
/// 1. Each unit counts its elements per bucket: `++counts(unit)[bucket]`.
/// 2. `finishCounts` turns the counts into positions, and returns where each bucket starts.
/// 3. Each unit writes each element to `output[nextPositions(unit)[bucket]++]`.
///
/// A unit uses only its own row of the table, so steps 1 and 3 need no lock.
class ParallelScatter
{
public:
    ParallelScatter(size_t num_units_, size_t num_buckets_)
        : num_units(num_units_)
        , num_buckets(num_buckets_)
        , positions(num_units * num_buckets)
    {
    }

    size_t * counts(size_t unit) { return &positions[unit * num_buckets]; }

    /// Returns `num_buckets + 1` values: bucket `b` is [result[b], result[b + 1]) of the output.
    VectorWithMemoryTracking<size_t> finishCounts()
    {
        VectorWithMemoryTracking<size_t> bucket_begin(num_buckets + 1);
        size_t position = 0;
        for (size_t bucket = 0; bucket < num_buckets; ++bucket)
        {
            bucket_begin[bucket] = position;
            /// Unit by unit inside a bucket, so that the bucket keeps the order of the input.
            for (size_t unit = 0; unit < num_units; ++unit)
                position += std::exchange(positions[unit * num_buckets + bucket], position);
        }
        bucket_begin[num_buckets] = position;
        return bucket_begin;
    }

    size_t * nextPositions(size_t unit) { return &positions[unit * num_buckets]; }

    /// The slice [first, last) of `size` parts that job `job` of `num_jobs` gets: equal slices, in order.
    static std::pair<size_t, size_t> slice(size_t job, size_t num_jobs, size_t size)
    {
        return {job * size / num_jobs, (job + 1) * size / num_jobs};
    }

private:
    const size_t num_units;
    const size_t num_buckets;
    /// [unit][bucket]: the counts after step 1, then the next position of the unit in the bucket.
    VectorWithMemoryTracking<size_t> positions;
};

}
