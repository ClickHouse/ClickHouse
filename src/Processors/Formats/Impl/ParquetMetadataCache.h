#pragma once
#include "config.h"

#if USE_PARQUET

#include <boost/functional/hash.hpp>
#include <Core/Range.h>
#include <Common/CacheBase.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/HashTable/Hash.h>
#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/logger_useful.h>
#include <boost/noncopyable.hpp>
#include <IO/WithFileName.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>
#include <generated/parquet_types.h>

#include <mutex>
#include <optional>
#include <tuple>

#if USE_AWS_S3
#include <IO/ReadBufferFromS3.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#endif

namespace DB::Parquet
{
struct FileFooter;
struct FileColumnChunks;
using FileColumnChunksPtr = std::shared_ptr<const FileColumnChunks>;
struct SharedFileFooter;
using SharedFileFooterPtr = std::shared_ptr<const SharedFileFooter>;
}

namespace DB
{

struct ParquetMetadataCacheKey
{
    String file_path;
    String etag;
    bool operator==(const ParquetMetadataCacheKey & other) const;
};

/// Hash function for ParquetMetadataCacheKey
struct ParquetMetadataCacheKeyHash
{
    size_t operator()(const ParquetMetadataCacheKey & key) const;
};

/// Min/max statistics ranges of filter columns, kept with the cached metadata of a file version.
struct ParquetKeptStatistics : private boost::noncopyable
{
    /// The ranges of one column for every non-empty row group of the file, in the type of the column.
    using Ranges = VectorWithMemoryTracking<Range>;
    using RangesPtr = std::shared_ptr<const Ranges>;

    struct Column
    {
        String key;
        RangesPtr ranges;
        size_t bytes = 0;
    };

    explicit ParquetKeptStatistics(size_t max_bytes_) : max_bytes(max_bytes_) {}

    /// A copy of `ranges` to `add`, or nothing if ranges are already kept under `column_key` or all kept ranges would
    /// exceed `max_bytes`. `ranges_bytes` is `sizeof(Range)` and the heap bytes of the bounds, for every range.
    std::optional<Column> prepare(const String & column_key, const Ranges & ranges, size_t ranges_bytes) const;
    /// Returns false if ranges are already kept under the key or all kept ranges would exceed `max_bytes`.
    bool add(Column column);
    RangesPtr get(const String & column_key) const;
    size_t bytes() const;
    /// The bytes that more ranges can take.
    size_t remainingBytes() const;

private:
    const size_t max_bytes;
    mutable std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, RangesPtr> ranges_by_column TSA_GUARDED_BY(mutex);
    size_t total_bytes TSA_GUARDED_BY(mutex) = 0;
};

/// Cache cell containing Parquet metadata. Immutable: adding column chunks replaces the cell.
struct ParquetMetadataCacheCell : private boost::noncopyable
{
    std::shared_ptr<const Parquet::FileFooter> footer;
    /// By Parquet column index, nullptr for the columns not parsed yet; parsed from `footer`.
    VectorWithMemoryTracking<Parquet::FileColumnChunksPtr> column_chunks;
    /// The part of `memory_bytes` taken by `footer`, see `footerMemorySize`.
    UInt64 footer_memory_bytes;
    UInt64 memory_bytes;
    /// Counts in the weight of the cell (see `ParquetMetadataCache::keepStatistics`); shared with the cells that replace it.
    std::shared_ptr<ParquetKeptStatistics> kept_statistics;
    /// Counts in the weight of the cell (see `ParquetMetadataCache::keepOffsetIndexes`); shared with the cells that replace it.
    Parquet::KeptOffsetIndexesPtr kept_offset_indexes;
    explicit ParquetMetadataCacheCell(
        std::shared_ptr<const Parquet::FileFooter> footer_,
        VectorWithMemoryTracking<Parquet::FileColumnChunksPtr> column_chunks_ = {},
        std::shared_ptr<ParquetKeptStatistics> kept_statistics_ = nullptr,
        Parquet::KeptOffsetIndexesPtr kept_offset_indexes_ = nullptr,
        std::optional<UInt64> footer_memory_bytes_ = std::nullopt);
    /// The memory taken by `footer` without its column chunks: walks all row groups.
    static UInt64 footerMemorySize(const Parquet::FileFooter & footer);
private:
    static constexpr size_t SIZE_IN_MEMORY_OVERHEAD = 200;
    static constexpr size_t MIN_KEPT_STATISTICS_BYTES = 4096;
    static constexpr size_t MIN_KEPT_OFFSET_INDEXES_BYTES = 4096;
    [[nodiscard]] size_t calculateMemorySize() const;
};

/// Weight function for metadata cache
struct ParquetMetadataCacheWeightFunction
{
    size_t operator()(const ParquetMetadataCacheCell & cell) const;
};

/// Parquet metadata cache
class ParquetMetadataCache : public CacheBase<ParquetMetadataCacheKey, ParquetMetadataCacheCell, ParquetMetadataCacheKeyHash, ParquetMetadataCacheWeightFunction>
{
public:
    using Base = CacheBase<ParquetMetadataCacheKey, ParquetMetadataCacheCell, ParquetMetadataCacheKeyHash, ParquetMetadataCacheWeightFunction>;
    ParquetMetadataCache(const String & cache_policy, size_t max_size_in_bytes, size_t max_count, double size_ratio);
    static ParquetMetadataCacheKey createKey(const String & file_path, const String & file_attr);
    /// Get or load Parquet metadata with caching. Returns the cell and whether it was a cache hit.
    template <typename LoadFunc>
    std::pair<MappedPtr, bool> getOrSetMetadata(const ParquetMetadataCacheKey & key, LoadFunc && load_fn)
    {
        bool footer_read = false;
        auto load_fn_wrapper = [&]() -> MappedPtr
        {
            UInt64 footer_memory_bytes = 0;
            if (auto shared = findSharedFooter(key, footer_memory_bytes))
                return makeCellOfSharedFooter(shared, footer_memory_bytes);
            auto footer = load_fn();
            LOG_TRACE(log, "got metadata from cache {} | {}", key.file_path, key.etag);
            footer_read = true;
            return std::make_shared<ParquetMetadataCacheCell>(std::move(footer));
        };
        auto result = Base::getOrSet(key, load_fn_wrapper);
        countHitOrMiss(key, footer_read);
        return {result.first, !result.second};
    }

    /// Like `getOrSetMetadata`, and also returns the shared footer of the file (see `Parquet::SharedFileFooter`), to hold
    /// while reading the file. Its readers on the server share it while one of them holds it, even after the cache drops
    /// the cell: a miss takes the footer from it instead of calling `load_fn`. Only for a key that identifies the content.
    template <typename LoadFunc>
    std::tuple<MappedPtr, bool, Parquet::SharedFileFooterPtr> getOrSetSharedFooter(const ParquetMetadataCacheKey & key, LoadFunc && load_fn)
    {
        Parquet::SharedFileFooterPtr shared;
        bool footer_read = false;
        auto load_fn_wrapper = [&]() -> MappedPtr
        {
            UInt64 footer_memory_bytes = 0;
            if ((shared = findSharedFooter(key, footer_memory_bytes)))
                return makeCellOfSharedFooter(shared, footer_memory_bytes);
            auto cell = std::make_shared<ParquetMetadataCacheCell>(load_fn());
            LOG_TRACE(log, "got metadata from cache {} | {}", key.file_path, key.etag);
            shared = registerSharedFooter(key, cell->footer, cell->footer_memory_bytes);
            footer_read = true;
            return cell;
        };
        auto result = Base::getOrSet(key, load_fn_wrapper);
        if (!shared)
            shared = shareFileFooter(key, result.first);
        countHitOrMiss(key, footer_read);
        return {result.first, !result.second, shared};
    }

    /// The shared footer of the file of `cell`, as returned by `get` or `getOrSetMetadata` under `key`.
    Parquet::SharedFileFooterPtr shareFileFooter(const ParquetMetadataCacheKey & key, const MappedPtr & cell);

    /// Replaces `cell`, as returned by getOrSetMetadata, with a cell that also has the non-null
    /// `column_chunks` it lacks. Does nothing if the cache no longer holds `cell` under `key`.
    void addColumnChunks(
        const ParquetMetadataCacheKey & key, const MappedPtr & cell, const VectorWithMemoryTracking<Parquet::FileColumnChunksPtr> & column_chunks);

    /// Keeps `ranges` in `cell` and counts them in its weight, if the cache still holds `cell` (or a cell that replaced it)
    /// under `key`. Moves the cell in the cache like a hit.
    void keepStatistics(
        const ParquetMetadataCacheKey & key,
        const MappedPtr & cell,
        const String & column_key,
        const ParquetKeptStatistics::Ranges & ranges,
        size_t ranges_bytes);

    /// Keeps copies of the offset and column indexes of `entries`, read from the file of `cell`, in `cell` and counts them in its weight,
    /// if the cache still holds `cell` (or a cell that replaced it) under `key`. Moves the cell in the cache like a hit.
    void keepOffsetIndexes(
        const ParquetMetadataCacheKey & key, const MappedPtr & cell, const VectorWithMemoryTracking<Parquet::KeptOffsetIndexes::Entry> & entries);

private:
    LoggerPtr log;
    /// Called for each individual entry being evicted from cache
    void onEntryRemoval(size_t weight_loss, const MappedPtr &) override;

    void countHitOrMiss(const ParquetMetadataCacheKey & key, bool footer_read);
    /// The live shared footer of `key`, if any, with the `footer_memory_bytes` of its footer.
    Parquet::SharedFileFooterPtr findSharedFooter(const ParquetMetadataCacheKey & key, UInt64 & footer_memory_bytes);
    /// The live shared footer of `key` if it has `footer`, else a new one that replaces it.
    Parquet::SharedFileFooterPtr registerSharedFooter(
        const ParquetMetadataCacheKey & key, std::shared_ptr<const Parquet::FileFooter> footer, UInt64 footer_memory_bytes);
    static MappedPtr makeCellOfSharedFooter(const Parquet::SharedFileFooterPtr & shared, UInt64 footer_memory_bytes);

    struct SharedFooterEntry
    {
        std::weak_ptr<const Parquet::SharedFileFooter> shared;
        UInt64 footer_memory_bytes = 0;
    };
    std::mutex shared_footers_mutex;
    /// Only the footers that readers hold: the map does not own them.
    UnorderedMapWithMemoryTracking<ParquetMetadataCacheKey, SharedFooterEntry, ParquetMetadataCacheKeyHash> shared_footers
        TSA_GUARDED_BY(shared_footers_mutex);
    size_t shared_footers_after_cleanup TSA_GUARDED_BY(shared_footers_mutex) = 0;
};

using ParquetMetadataCachePtr = std::shared_ptr<ParquetMetadataCache>;
}
#endif
