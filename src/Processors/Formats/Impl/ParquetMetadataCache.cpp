#include <Processors/Formats/Impl/ParquetMetadataCache.h>

#if USE_PARQUET

#include <Common/ServerOwnedMemory.h>
#include <IO/UncompressedCache.h>
#include <Processors/Formats/Impl/Parquet/Reader.h>
#include <Processors/Formats/Impl/Parquet/ThriftUtil.h>

namespace CurrentMetrics
{
extern const Metric ParquetMetadataCacheBytes;
extern const Metric ParquetMetadataCacheFiles;
}

namespace ProfileEvents
{
extern const Event ParquetMetadataCacheHits;
extern const Event ParquetMetadataCacheMisses;
extern const Event ParquetMetadataCacheWeightLost;
}

namespace DB
{

bool ParquetMetadataCacheKey::operator==(const ParquetMetadataCacheKey & other) const
{
    return file_path == other.file_path && etag == other.etag;
}

size_t ParquetMetadataCacheKeyHash::operator()(const ParquetMetadataCacheKey & key) const
{
    size_t hash = 0;
    boost::hash_combine(hash, CityHash_v1_0_2::CityHash64(key.file_path.data(), key.file_path.size()));
    boost::hash_combine(hash, CityHash_v1_0_2::CityHash64(key.etag.data(), key.etag.size()));
    return hash;
}

ParquetMetadataCacheCell::ParquetMetadataCacheCell(
    std::shared_ptr<const Parquet::FileFooter> footer_,
    VectorWithMemoryTracking<Parquet::FileColumnChunksPtr> column_chunks_,
    std::shared_ptr<ParquetKeptStatistics> kept_statistics_,
    Parquet::KeptOffsetIndexesPtr kept_offset_indexes_,
    std::optional<UInt64> footer_memory_bytes_)
    : footer(std::move(footer_))
    , column_chunks(std::move(column_chunks_))
    , footer_memory_bytes(footer_memory_bytes_ ? *footer_memory_bytes_ : footerMemorySize(*footer))
    , memory_bytes(calculateMemorySize() + SIZE_IN_MEMORY_OVERHEAD)
    /// Kept statistics may add a quarter of the footer's size to the cell, and at least 4 KiB for a small footer, so the
    /// cache limits still bound the cell. The columns kept first use up this budget for the lifetime of the cell.
    , kept_statistics(
          kept_statistics_ ? std::move(kept_statistics_)
                           : makeServerOwned<ParquetKeptStatistics>(std::max<size_t>(memory_bytes / 4, MIN_KEPT_STATISTICS_BYTES)))
    , kept_offset_indexes(
          kept_offset_indexes_ ? std::move(kept_offset_indexes_)
                               : makeServerOwned<Parquet::KeptOffsetIndexes>(std::max<size_t>(memory_bytes, MIN_KEPT_OFFSET_INDEXES_BYTES)))
{
}
size_t ParquetMetadataCacheCell::calculateMemorySize() const
{
    size_t total_size = footer_memory_bytes;
    total_size += column_chunks.capacity() * sizeof(column_chunks[0]);
    for (const auto & column : column_chunks)
        if (column)
            total_size += sizeof(*column) + column->memory_bytes;
    return total_size;
}

UInt64 ParquetMetadataCacheCell::footerMemorySize(const Parquet::FileFooter & footer)
{
    const parquet::format::FileMetaData & metadata = footer.metadata;
    size_t total_size = sizeof(footer);
    total_size += footer.serialized.capacity();
    total_size += footer.column_chunk_offsets.capacity() * sizeof(VectorWithMemoryTracking<UInt32>);
    for (const auto & offsets : footer.column_chunk_offsets)
        total_size += offsets.capacity() * sizeof(offsets[0]);

    // SchemaElements parquet::format::SchemaElement
    total_size += metadata.schema.capacity() * sizeof(parquet::format::SchemaElement);
    for (const parquet::format::SchemaElement & element : metadata.schema)
    {
        total_size += element.name.capacity();
        total_size += element.logicalType.GEOMETRY.crs.capacity() + element.logicalType.GEOGRAPHY.crs.capacity();
    }

    // RowGroups parquet::format::RowGroup, without column chunks
    total_size += metadata.row_groups.capacity() * sizeof(parquet::format::RowGroup);
    for (const parquet::format::RowGroup & row_group : metadata.row_groups)
    {
        total_size += row_group.sorting_columns.capacity() * sizeof(parquet::format::SortingColumn);
    }

    // KeyValueMetadata parquet::format::KeyValueMetadata
    total_size += metadata.key_value_metadata.capacity() * sizeof(parquet::format::KeyValue);
    for (const auto & kv : metadata.key_value_metadata)
        total_size += kv.key.capacity() + kv.value.capacity();

    // ColumnOrder parquet::format::ColumnOrders
    total_size += metadata.column_orders.capacity() * sizeof(parquet::format::ColumnOrder);

    // Top-level fields
    total_size += metadata.created_by.capacity();
    total_size += metadata.footer_signing_key_metadata.capacity();

    const auto & encryption = metadata.encryption_algorithm;
    total_size += encryption.AES_GCM_V1.aad_prefix.capacity() + encryption.AES_GCM_V1.aad_file_unique.capacity();
    total_size += encryption.AES_GCM_CTR_V1.aad_prefix.capacity() + encryption.AES_GCM_CTR_V1.aad_file_unique.capacity();
    return total_size;
}

namespace
{

/// A copy owned by the cache, or nullptr if `index` is null or already kept.
template <typename Index>
std::shared_ptr<const Index> copyIndexToKeep(const std::shared_ptr<const Index> & index, bool kept)
{
    if (!index || kept)
        return nullptr;
    return makeServerOwned<Index>(*index);
}

}

std::optional<ParquetKeptStatistics::Column>
ParquetKeptStatistics::prepare(const String & column_key, const Ranges & ranges, size_t ranges_bytes) const
{
    size_t bytes = sizeof(Ranges) + column_key.size() + ranges_bytes;
    {
        std::lock_guard lock(mutex);
        if (ranges_by_column.contains(column_key) || total_bytes + bytes > max_bytes)
            return std::nullopt;
    }
    return Column{column_key, makeServerOwned<Ranges>(ranges), bytes};
}

bool ParquetKeptStatistics::add(Column column)
{
    std::lock_guard lock(mutex);
    if (ranges_by_column.contains(column.key) || total_bytes + column.bytes > max_bytes)
        return false;
    ranges_by_column.emplace(std::move(column.key), std::move(column.ranges));
    total_bytes += column.bytes;
    return true;
}

ParquetKeptStatistics::RangesPtr ParquetKeptStatistics::get(const String & column_key) const
{
    std::lock_guard lock(mutex);
    auto it = ranges_by_column.find(column_key);
    return it == ranges_by_column.end() ? nullptr : it->second;
}

size_t ParquetKeptStatistics::bytes() const
{
    std::lock_guard lock(mutex);
    return total_bytes;
}

size_t ParquetKeptStatistics::remainingBytes() const
{
    std::lock_guard lock(mutex);
    return max_bytes - total_bytes;
}

size_t ParquetMetadataCacheWeightFunction::operator()(const ParquetMetadataCacheCell & cell) const
{
    return cell.memory_bytes + cell.kept_statistics->bytes() + cell.kept_offset_indexes->bytes();
}

ParquetMetadataCache::ParquetMetadataCache(
    const String & cache_policy,
    size_t max_size_in_bytes,
    size_t max_count,
    double size_ratio)
    : Base(cache_policy,
        CurrentMetrics::ParquetMetadataCacheBytes,
        CurrentMetrics::ParquetMetadataCacheFiles,
        max_size_in_bytes,
        max_count,
        size_ratio)
    , log(getLogger("ParquetMetadataCache"))
{
}
ParquetMetadataCacheKey ParquetMetadataCache::createKey(const String & file_path, const String & file_attr)
{
    return ParquetMetadataCacheKey{file_path, file_attr};
}
void ParquetMetadataCache::addColumnChunks(
    const ParquetMetadataCacheKey & key, const MappedPtr & cell, const VectorWithMemoryTracking<Parquet::FileColumnChunksPtr> & column_chunks)
{
    VectorWithMemoryTracking<Parquet::FileColumnChunksPtr> merged = cell->column_chunks;
    merged.resize(std::max(merged.size(), column_chunks.size()));
    bool added = false;
    for (size_t i = 0; i < column_chunks.size(); ++i)
    {
        if (column_chunks[i] && !merged[i])
        {
            merged[i] = column_chunks[i];
            added = true;
        }
    }
    if (!added)
        return;
    Base::replaceIfMatches(
        key,
        cell,
        std::make_shared<ParquetMetadataCacheCell>(
            cell->footer, std::move(merged), cell->kept_statistics, cell->kept_offset_indexes, cell->footer_memory_bytes));
}

void ParquetMetadataCache::keepStatistics(
    const ParquetMetadataCacheKey & key,
    const MappedPtr & cell,
    const String & column_key,
    const ParquetKeptStatistics::Ranges & ranges,
    size_t ranges_bytes)
{
    /// The kept ranges belong to the shared cache, not to the query that reads the file.
    ServerOwnedMemoryScope not_charged_to_query_or_user;
    auto column = cell->kept_statistics->prepare(column_key, ranges, ranges_bytes);
    if (!column)
        return;
    Base::updateIfMatches(
        key,
        [&](const MappedPtr & resident)
        { return resident->kept_statistics == cell->kept_statistics && cell->kept_statistics->add(std::move(*column)); });
}

void ParquetMetadataCache::keepOffsetIndexes(
    const ParquetMetadataCacheKey & key, const MappedPtr & cell, const VectorWithMemoryTracking<Parquet::KeptOffsetIndexes::Entry> & entries)
{
    /// The kept offset indexes belong to the shared cache, not to the query that reads the file.
    ServerOwnedMemoryScope not_charged_to_query_or_user;
    VectorWithMemoryTracking<Parquet::KeptOffsetIndexes::Entry> copies;
    const auto & kept = *cell->kept_offset_indexes;
    for (const auto & entry : entries)
    {
        auto offset_index = copyIndexToKeep(entry.offset_index, kept.get(entry.row_group_idx, entry.column_idx) != nullptr);
        auto column_index = copyIndexToKeep(entry.column_index, kept.getColumnIndex(entry.row_group_idx, entry.column_idx) != nullptr);
        if (offset_index || column_index)
            copies.push_back(
                {.row_group_idx = entry.row_group_idx,
                 .column_idx = entry.column_idx,
                 .offset_index = std::move(offset_index),
                 .column_index = std::move(column_index)});
    }
    if (copies.empty())
        return;
    Base::updateIfMatches(
        key,
        [&](const MappedPtr & resident)
        { return resident->kept_offset_indexes == cell->kept_offset_indexes && cell->kept_offset_indexes->add(copies); });
}

void ParquetMetadataCache::countHitOrMiss(const ParquetMetadataCacheKey & key, bool footer_read)
{
    if (footer_read)
    {
        LOG_TRACE(log, "cache miss {} | {}", key.file_path, key.etag);
        ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheMisses);
    }
    else
    {
        LOG_TRACE(log, "cache hit {} | {}", key.file_path, key.etag);
        ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheHits);
    }
}

Parquet::SharedFileFooterPtr ParquetMetadataCache::findSharedFooter(const ParquetMetadataCacheKey & key, UInt64 & footer_memory_bytes)
{
    std::lock_guard lock(shared_footers_mutex);
    auto it = shared_footers.find(key);
    if (it == shared_footers.end())
        return nullptr;
    auto shared = it->second.shared.lock();
    if (shared)
        footer_memory_bytes = it->second.footer_memory_bytes;
    return shared;
}

Parquet::SharedFileFooterPtr ParquetMetadataCache::registerSharedFooter(
    const ParquetMetadataCacheKey & key, std::shared_ptr<const Parquet::FileFooter> footer, UInt64 footer_memory_bytes)
{
    /// Owned by the readers that hold it, like the column chunks shared by the readers of a split file.
    auto new_shared = std::make_shared<const Parquet::SharedFileFooter>(std::move(footer));
    /// The map outlives the queries.
    ServerOwnedMemoryScope not_charged_to_query_or_user;
    std::lock_guard lock(shared_footers_mutex);
    auto it = shared_footers.find(key);
    if (it != shared_footers.end())
    {
        if (auto shared = it->second.shared.lock(); shared && shared->footer == new_shared->footer)
            return shared;
        it->second = SharedFooterEntry{.shared = new_shared, .footer_memory_bytes = footer_memory_bytes};
        return new_shared;
    }
    if (shared_footers.size() >= std::max<size_t>(64, 2 * shared_footers_after_cleanup))
    {
        std::erase_if(shared_footers, [](const auto & entry) { return entry.second.shared.expired(); });
        shared_footers_after_cleanup = shared_footers.size();
    }
    shared_footers.emplace(key, SharedFooterEntry{.shared = new_shared, .footer_memory_bytes = footer_memory_bytes});
    return new_shared;
}

Parquet::SharedFileFooterPtr ParquetMetadataCache::shareFileFooter(const ParquetMetadataCacheKey & key, const MappedPtr & cell)
{
    {
        std::lock_guard lock(shared_footers_mutex);
        auto it = shared_footers.find(key);
        if (it != shared_footers.end())
            if (auto shared = it->second.shared.lock(); shared && shared->footer == cell->footer)
                return shared;
    }
    return registerSharedFooter(key, cell->footer, cell->footer_memory_bytes);
}

ParquetMetadataCache::MappedPtr
ParquetMetadataCache::makeCellOfSharedFooter(const Parquet::SharedFileFooterPtr & shared, UInt64 footer_memory_bytes)
{
    return std::make_shared<ParquetMetadataCacheCell>(
        shared->footer, VectorWithMemoryTracking<Parquet::FileColumnChunksPtr>{}, nullptr, nullptr, footer_memory_bytes);
}

void ParquetMetadataCache::onEntryRemoval(const size_t weight_loss, const MappedPtr &)
{
    LOG_TRACE(log, "cache eviction");
    ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheWeightLost, weight_loss);
}
}
#endif
