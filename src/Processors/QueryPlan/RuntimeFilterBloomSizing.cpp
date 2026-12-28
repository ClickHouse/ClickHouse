#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>

#include <algorithm>
#include <cmath>

#include <Common/Exception.h>
#include <Interpreters/SplitBlockBloomFilter.h>

namespace DB
{

namespace ErrorCodes
{
extern const int PARAMETER_OUT_OF_BOUND;
}

namespace
{

constexpr UInt64 DEFAULT_RUNTIME_BLOOM_FILTER_BYTES = 512 * 1024;
constexpr UInt64 DEFAULT_RUNTIME_BLOOM_FILTER_HASH_FUNCTIONS = 3;
/// Max size up to which the Bloom filter grows before the false positive rate starts degrading.
constexpr UInt64 MAX_STATS_SIZED_BLOOM_FILTER_BYTES = 4 * 1024 * 1024;
/// At three hash functions this achieves a 12.5% false positive rate, and about 0.7% with the 8 bits per key of a split
/// block filter.
constexpr Float64 RUNTIME_BLOOM_FILTER_TARGET_FILL_RATE = 0.5;
/// Without a bound, a limit close to 0 would make the filter of a join arbitrarily large.
/// With three hash functions, a `join_runtime_bloom_filter_max_ratio_of_set_bits` below about 0.157 lowers the target fill below
/// half, and one below about 0.083 needs more bits per key than this bound.
constexpr UInt64 MAX_BITS_PER_KEY_IN_JOIN_BLOOM_FILTER = 16;

double idealBloomFilterBytes(UInt64 distinct_keys, UInt64 bits_set_per_key, Float64 max_ratio_of_set_bits)
{
    const Float64 target_fill_rate = std::min(RUNTIME_BLOOM_FILTER_TARGET_FILL_RATE, max_ratio_of_set_bits);
    return std::ceil(-static_cast<double>(bits_set_per_key) * static_cast<double>(distinct_keys) / std::log1p(-target_fill_rate) / 8.0);
}

}

RuntimeBloomFilterParameters resolveRuntimeBloomFilterDefaults(RuntimeBloomFilterParameters parameters) noexcept
{
    if (!parameters.bytes)
        parameters.bytes = DEFAULT_RUNTIME_BLOOM_FILTER_BYTES;
    if (!parameters.hash_functions)
        parameters.hash_functions = DEFAULT_RUNTIME_BLOOM_FILTER_HASH_FUNCTIONS;
    return parameters;
}

void validateRuntimeBloomFilterParameters(RuntimeBloomFilterParameters parameters)
{
    if (parameters.bytes > MAX_RUNTIME_BLOOM_FILTER_BYTES)
        throw Exception(
            ErrorCodes::PARAMETER_OUT_OF_BOUND,
            "Specified runtime bloom filter size {} is too big, maximum: {}",
            parameters.bytes,
            MAX_RUNTIME_BLOOM_FILTER_BYTES);

    if (parameters.hash_functions > MAX_RUNTIME_BLOOM_FILTER_HASH_FUNCTIONS)
        throw Exception(
            ErrorCodes::PARAMETER_OUT_OF_BOUND,
            "Specified runtime bloom filter hash function count {} is too big, maximum: {}",
            parameters.hash_functions,
            MAX_RUNTIME_BLOOM_FILTER_HASH_FUNCTIONS);
}

Float64 estimateRuntimeBloomFilterSetBitsRatio(Float64 distinct_keys, RuntimeBloomFilterParameters parameters)
{
    parameters = resolveRuntimeBloomFilterDefaults(parameters);
    return -std::expm1(-static_cast<double>(parameters.hash_functions) * distinct_keys / (static_cast<double>(parameters.bytes) * 8.0));
}

Float64 maxRatioOfSetBitsAtBitsPerKey(Float64 max_ratio_of_set_bits, UInt64 hash_functions, UInt64 bits_set_per_key)
{
    hash_functions = resolveRuntimeBloomFilterDefaults(RuntimeBloomFilterParameters{0, hash_functions}).hash_functions;
    if (bits_set_per_key == hash_functions)
        return max_ratio_of_set_bits;
    return std::pow(max_ratio_of_set_bits, static_cast<double>(hash_functions) / static_cast<double>(bits_set_per_key));
}

UInt64 growRuntimeBloomFilterBytesFromStats(
    UInt64 distinct_keys, UInt64 bits_set_per_key, UInt64 default_bloom_filter_bytes, Float64 max_ratio_of_set_bits)
{
    const double ideal_bloom_filter_bytes = idealBloomFilterBytes(distinct_keys, bits_set_per_key, max_ratio_of_set_bits);
    const double clamped_bloom_filter_bytes
        = std::clamp(ideal_bloom_filter_bytes, 0.0, static_cast<double>(MAX_STATS_SIZED_BLOOM_FILTER_BYTES));
    return std::max(static_cast<UInt64>(clamped_bloom_filter_bytes), default_bloom_filter_bytes);
}

UInt64 sentRuntimeBloomFilterBytesForKeys(
    UInt64 estimated_keys, UInt64 bits_set_per_key, UInt64 default_bloom_filter_bytes, Float64 max_ratio_of_set_bits)
{
    /// Also false for NaN, which `std::min` in `idealBloomFilterBytes` would ignore.
    if (!(max_ratio_of_set_bits > 0))
        return 0;
    const double bytes = idealBloomFilterBytes(estimated_keys, bits_set_per_key, max_ratio_of_set_bits);
    if (bytes > static_cast<double>(std::max(MAX_STATS_SIZED_BLOOM_FILTER_BYTES, default_bloom_filter_bytes)))
        return 0;
    return std::max(static_cast<UInt64>(bytes), default_bloom_filter_bytes);
}

UInt64 joinBloomFilterBytesForKeys(UInt64 distinct_keys, Float64 max_ratio_of_set_bits)
{
    /// A negative setting can produce a NaN limit, which `std::min` in `idealBloomFilterBytes` would ignore.
    if (!(max_ratio_of_set_bits > 0))
        return 0;
    const double bytes = idealBloomFilterBytes(distinct_keys, SplitBlockBloomFilter::BITS_PER_KEY, max_ratio_of_set_bits);
    const double max_bits = static_cast<double>(MAX_BITS_PER_KEY_IN_JOIN_BLOOM_FILTER) * static_cast<double>(distinct_keys);
    if (bytes * 8 > max_bits || bytes >= 0x1p64)
        return 0;
    return static_cast<UInt64>(bytes);
}

}
