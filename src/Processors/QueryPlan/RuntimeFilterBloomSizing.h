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

/// Bytes of the bloom filter of a runtime filter sent between servers: `estimated_keys` keys at half fill or `max_ratio_of_set_bits`,
/// whichever is lower, but not below `default_bloom_filter_bytes`. Returns zero for an unusable fill limit and for a size above
/// both the default and the cap of `growRuntimeBloomFilterBytesFromStats`: a smaller filter would pass too many rows.
UInt64 sentRuntimeBloomFilterBytesForKeys(
    UInt64 estimated_keys, UInt64 bits_set_per_key, UInt64 default_bloom_filter_bytes, Float64 max_ratio_of_set_bits);

/// Uncapped bytes for a join's split-block filter at half fill or `max_ratio_of_set_bits`, whichever is lower.
/// Returns zero for an empty build, an unusable fill limit, a size above 16 bits per key or one that does not fit in `UInt64`.
UInt64 joinBloomFilterBytesForKeys(UInt64 distinct_keys, Float64 max_ratio_of_set_bits);

}
