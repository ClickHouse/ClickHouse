#pragma once

#include <Columns/IColumn.h>
#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/UUID.h>

#include <functional>
#include <span>


namespace DB
{

/// Remembers the result of computing the default `TimeSeries` identifier from an exact input row.
/// Whether the tags were actually written is checked separately in `TimeSeriesDeduplicationCache`.
class TimeSeriesIDCache
{
public:
    explicit TimeSeriesIDCache(size_t max_bytes);

    struct Input
    {
        Input(const IColumn & metric_names_, IColumn::OffsetsView tags_offsets_, const IColumn & tag_keys_, const IColumn & tag_values_)
            : metric_names(metric_names_)
            , tags_offsets(tags_offsets_)
            , tag_keys(tag_keys_)
            , tag_values(tag_values_)
        {
        }

        const IColumn & metric_names;
        IColumn::OffsetsView tags_offsets;
        const IColumn & tag_keys;
        const IColumn & tag_values;
    };

    struct Value
    {
        UInt64 metric_hash;
        UUID tags_hash;

        /// The hashes used by `TimeSeriesDeduplicationCache` are only valid for this bucket.
        Int64 bucket;
        UInt128 key_hash;
        UInt128 row_hash;
    };

    enum class LookupMode
    {
        Eager,    /// Small block. Look up all rows and remember misses immediately.
        OnReuse,  /// Look up all rows, but only remember series seen more than once.
        Bypass,   /// Build the usual IDs and learn recurring series from the tags deduplication filter.
    };

    /// Test a small sample before paying for keys for an entire block. A negative sample only disables the
    /// optimization for this block. Callers use the standard ID expression and can learn recurring keys.
    LookupMode getLookupMode(const Input & input, size_t num_rows) const;

    /// Calls `on_hit` in input order for exact matches in the first `num_rows` rows, outside the cache lock.
    void visitHits(const Input & input, size_t num_rows, const std::function<void(size_t, const Value &)> & on_hit);

    /// Remembers `values[i]` for input row `rows[i]`.
    void setMany(const Input & input, std::span<const size_t> rows, std::span<const Value> values);

private:
    struct Entry
    {
        Entry(std::string_view raw_key_, const Value & value_) : raw_key(raw_key_), value(value_) {}

        StringWithMemoryTracking raw_key;
        Value value;
    };

    struct Weight
    {
        size_t operator()(const Entry & entry) const;
    };

    using Cache = CacheBase<UInt128, Entry, UInt128TrivialHash, Weight>;
    Cache cache;
    const size_t max_key_bytes;
};

}
