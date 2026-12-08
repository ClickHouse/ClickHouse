#pragma once

#include <base/types.h>

namespace DB
{

/// Runtime bloom filter should be small and fast otherwise it is pointless
constexpr UInt64 MAX_RUNTIME_BLOOM_FILTER_BYTES = 16 * 1024 * 1024;
constexpr UInt64 MAX_RUNTIME_BLOOM_FILTER_HASH_FUNCTIONS = 10;

struct RuntimeBloomFilterParameters
{
    UInt64 bytes;
    UInt64 hash_functions;
};

RuntimeBloomFilterParameters resolveRuntimeBloomFilterDefaults(RuntimeBloomFilterParameters parameters) noexcept;
void validateRuntimeBloomFilterParameters(RuntimeBloomFilterParameters parameters);

Float64 estimateRuntimeBloomFilterSetBitsRatio(Float64 distinct_keys, RuntimeBloomFilterParameters parameters);

/// The ratio of set bits at which a bloom filter setting `bits_set_per_key` bits per key has the false positive rate of a filter
/// with `hash_functions` hash functions at `max_ratio_of_set_bits` (the rate is about the ratio to the power of the bits per key).
Float64 maxRatioOfSetBitsAtBitsPerKey(Float64 max_ratio_of_set_bits, UInt64 hash_functions, UInt64 bits_set_per_key);

UInt64 growRuntimeBloomFilterBytesFromStats(
    UInt64 distinct_keys, UInt64 bits_set_per_key, UInt64 default_bloom_filter_bytes, Float64 max_ratio_of_set_bits);

/// The size of the Bloom filter that a `JOIN` builds itself: the bytes at which `distinct_keys` keys set at most half of the
/// bits, or at most the share `max_ratio_of_set_bits` of them when that is lower. It has no cap in bytes. Zero when the limit
/// is not above 0 or needs more than 16 bits per key, which for `distinct_keys` above 0 does not depend on `distinct_keys`.
UInt64 joinBloomFilterBytesForKeys(UInt64 distinct_keys, UInt64 bits_set_per_key, Float64 max_ratio_of_set_bits);

}
