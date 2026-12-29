#pragma once

#include <Interpreters/AdaptiveSet/Utils/DistinctKeyEstimator.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <base/defines.h>
#include <base/unaligned.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/PartitionedRecordBuffer.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>


namespace DB
{

/// Whether the streams track the smallest and the largest fingerprint. The bounds give the bitmap, the cells
/// of 4 bytes and the check of a probe against them. Only fingerprints of at most 8 bytes that are not hashes
/// track them:
/// - hashes span all the values;
/// - fingerprints of 16 bytes or more almost never fit cells of 4 bytes, and comparing them costs several
///   instructions.
template <typename Key, typename Hashes>
inline constexpr bool tracks_bounds = !Hashes::prehashed && sizeof(Key) <= sizeof(UInt64);

/// The keys of one stream of an `AdaptiveSetBuilder`, buffered by bucket, with what the build needs to know
/// about them: their number, their bytes, an estimate of the distinct ones, and with `tracks_bounds` the
/// smallest and the largest. A key goes to the route bucket that the top `route_bucket_bits` bits of
/// `Hashes::hash` name, which is the bucket in which a `PartitionedHashSet` with the same `Hashes` and
/// as many buckets takes it (see `PartitionedHashSet::fillBucket`).
///
/// The stream's `RepeatFilter` appends the keys that it does not drop through a `Sink`. One thread appends.
/// After `finishAppending`, different threads may read and release different buckets.
template <typename Key, typename Hashes>
class BufferedKeys
{
public:
    BufferedKeys()
        : buffers(num_route_buckets, partitions_per_group, first_chunk_bytes)
    {
    }

    /// Appends keys to their buckets. It keeps the bounds and the count of the keys in its own fields, and
    /// `finish` writes them to the keys. A loop that holds the sink as a local keeps them in registers,
    /// because the address of the sink does not escape. The sink has no destructor, so that the loop needs no
    /// cleanup when an append throws: the build of the set fails then.
    class Sink
    {
    public:
        explicit Sink(BufferedKeys & keys_) : keys(keys_), low(keys_.min_key), high(keys_.max_key) { }

        /// Writes the bounds and the count to the keys. Call it once, after the last `add`.
        void finish()
        {
            keys.min_key = low;
            keys.max_key = high;
            keys.num_keys += count;
        }

        /// Appends `key`, whose `Hashes::hash` is `hash`. Its bytes stay at this address until the bucket
        /// is released, even as the stream appends more keys.
        ALWAYS_INLINE const char * add(UInt64 hash, Key key)
        {
            char * place = keys.buffers.append(topHashBits(hash, route_bucket_bits), sizeof(Key));
            unalignedStore<Key>(place, key);
            keys.estimator.add(hash);
            ++count;
            if constexpr (tracks_bounds<Key, Hashes>)
            {
                low = std::min(low, key);
                high = std::max(high, key);
            }
            return place;
        }

    private:
        BufferedKeys & keys;
        Key low;
        Key high;
        size_t count = 0;
    };

    [[nodiscard]] size_t getKeyCount() const { return num_keys; }

    /// Returns the bytes of the keys, without the headers and the unused ends of their chunks.
    [[nodiscard]] size_t getByteCount() const { return num_keys * sizeof(Key); }

    /// The smallest and the largest key, with `tracks_bounds`. Without keys, the smallest is above the
    /// largest.
    [[nodiscard]] Key getMinKey() const { return min_key; }
    [[nodiscard]] Key getMaxKey() const { return max_key; }

    /// The estimate of the distinct keys: they are counted as they are appended.
    [[nodiscard]] const auto & getEstimator() const { return estimator; }

    /// Ends the appends. Call it before the buckets are read.
    void finishAppending() { buffers.finishAppending(); }

    /// Calls `consume(const char * keys, size_t num_keys)` for each chunk of the bucket. The keys need not be
    /// aligned.
    template <typename Consume>
    void forEachChunk(size_t bucket, Consume && consume) const
    {
        buffers.forEachChunk(bucket, [&](std::string_view records) { consume(records.data(), records.size() / sizeof(Key)); });
    }

    [[nodiscard]] size_t getBucketKeyCount(size_t bucket) const { return buffers.recordsOf(bucket); }

    void releaseBucket(size_t bucket) { buffers.releasePartition(bucket); }

    /// Passes the keys in batches of at most `max_rows` and releases each bucket after consuming it. This
    /// ends the appends. Each batch stays valid until `consume` returns.
    template <typename Consume>
    void drain(size_t max_rows, Consume && consume)
    {
        chassert(max_rows);
        PaddedPODArray<Key> batch;
        const auto emit_batch = [&]
        {
            consume(std::span<const Key>{batch.data(), batch.size()});
            batch.clear();
        };

        buffers.finishAppending();
        for (size_t bucket = 0; bucket < num_route_buckets; ++bucket)
        {
            forEachChunk(bucket, [&](const char * keys, size_t count)
            {
                while (count > 0)
                {
                    const size_t taken = std::min(count, max_rows - batch.size());
                    const size_t old_size = batch.size();
                    batch.resize(old_size + taken);
                    memcpy(batch.data() + old_size, keys, taken * sizeof(Key));
                    keys += taken * sizeof(Key);
                    count -= taken;
                    if (batch.size() == max_rows)
                        emit_batch();
                }
            });
            releaseBucket(bucket);
        }
        if (!batch.empty())
            emit_batch();
        num_keys = 0;
    }

private:
    /// Neighbouring buckets are built close in time, so their blocks are freed together.
    static constexpr size_t partitions_per_group = 16;

    /// The first chunk of a bucket takes this many bytes, so the first chunks of the route buckets of a stream
    /// take 64 KiB.
    static constexpr size_t first_chunk_bytes = 256;

    DistinctKeyEstimator estimator;

    PartitionedRecordBuffer buffers;

    /// The smallest and the largest key, with `tracks_bounds`.
    Key min_key = std::numeric_limits<Key>::max();
    Key max_key{};

    /// The keys in the buckets.
    size_t num_keys = 0;
};

}
