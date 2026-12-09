#pragma once

#include <Common/HashTable/Hash.h>
#include <Common/HyperLogLogCounter.h>


namespace DB
{

/// Estimates how many distinct keys several streams hold together, from the hashes of the keys. Each stream
/// adds the hash of each of its keys to its own estimator, and the estimators are then merged.
///
/// Only the keys whose hash has its top `sample_bits` bits zero are counted, and the estimate is
/// `2^sample_bits` times their count. The hashes are uniform, so these keys are that share of the distinct
/// keys, and every copy of a key is counted or none is. A key outside the sample costs one test, so a
/// stream adds every key as it appends it.
class DistinctKeyEstimator
{
public:
    /// Counts the key with the hash `hash` if it is in the sample. The caller passes a uniform 64-bit hash.
    ALWAYS_INLINE void add(UInt64 hash)
    {
        if (topHashBits(hash, sample_bits) == 0) [[unlikely]]
            counter.insert(hash);
    }

    void merge(const DistinctKeyEstimator & other) { counter.merge(other.counter); }

    [[nodiscard]] size_t getEstimate() const { return counter.size() * (1ULL << sample_bits); }

private:
    /// One key in 64 is counted. The counter needs about a hundred thousand keys for an estimate within
    /// about 1%, which large sets still give.
    static constexpr size_t sample_bits = 6;

    /// The sample takes the top bits of the hash, and the counter takes its register and rank from the low
    /// bits, so the sample does not bias the counter. 2^12 registers take 3 KiB and estimate within about 2%,
    /// and the counters of many streams merge quickly.
    HyperLogLogCounter<12, UInt64, TrivialHash, UInt64> counter;
};

}
