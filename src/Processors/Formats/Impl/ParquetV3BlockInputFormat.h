#pragma once
#include "config.h"
#if USE_PARQUET

#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/Impl/Parquet/ReadManager.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/Formats/Impl/ParquetMetadataCache.h>

namespace DB
{

struct ParquetFileBucketInfo : public FileBucketInfo
{
    RowGroupIndices row_group_ids;
    std::optional<std::pair<UInt64, UInt64>> byte_range;

    /// The parsed footer of the file, if the code that split the file into buckets has already read it
    /// (see `ParquetBucketSplitter::splitForParallelReading`). The reader of the bucket then uses it
    /// instead of reading and parsing the footer again. The caller is responsible for the bucket being
    /// read from the same version of the file. Not serialized: the buckets sent to other servers don't
    /// carry it.
    std::shared_ptr<const Parquet::FileFooter> file_footer;
    /// The column chunks of `file_footer`, shared by the readers of all buckets of the file, so that
    /// each column is parsed only once, see `Parquet::SharedFileColumnChunks`. Not serialized.
    Parquet::SharedFileColumnChunksPtr column_chunks;

    /// Whether the bucket is one of the buckets made by `ParquetBucketSplitter::splitForParallelReading`,
    /// so that the other row groups of the file are read by other readers of the same query rather than
    /// skipped. Not serialized, like `file_footer`.
    bool is_split_for_parallel_reading = false;
    /// For a split file, whether the reader of this bucket records the statistics of all row groups of the
    /// file, to keep them in the metadata cache (see `IInputFormat::cacheFilterColumnStatistics`). One bucket
    /// is enough. Not serialized, like `file_footer`.
    bool keeps_filter_column_statistics = false;

    ParquetFileBucketInfo() = default;
    explicit ParquetFileBucketInfo(const RowGroupIndices & row_group_ids_);
    ParquetFileBucketInfo(UInt64 offset, UInt64 length);
    void serialize(WriteBuffer & buffer, size_t protocol_version) const override;
    void deserialize(ReadBuffer & buffer, size_t protocol_version) override;
    [[nodiscard]] String getIdentifier() const override;
    [[nodiscard]] String getFormatName() const override
    {
        return "Parquet";
    }
    [[nodiscard]] std::shared_ptr<FileBucketInfo> filterByMatchingRowGroups(const RowGroupIndices & matching_row_groups) const override;
    [[nodiscard]] std::optional<size_t> getNumRows() const override;
};
using ParquetFileBucketInfoPtr = std::shared_ptr<ParquetFileBucketInfo>;

struct ParquetBucketSplitter : public IBucketSplitter
{
    ParquetBucketSplitter() = default;
    VectorWithMemoryTracking<FileBucketInfoPtr> splitToBuckets(
        size_t bucket_size,
        ReadBuffer & buf,
        const RelativePathWithMetadata & object,
        const FormatSettings & format_settings_,
        const ContextPtr & context) override;
    VectorWithMemoryTracking<FileBucketInfoPtr> splitForParallelReading(
        size_t max_buckets,
        ReadBuffer & buf,
        const FormatSettings & format_settings_,
        const std::optional<RelativePathWithMetadata> & object_with_metadata,
        const ContextPtr & context) override;
    VectorWithMemoryTracking<FileBucketInfoPtr> splitByByteRanges(size_t bucket_size, size_t file_size, const VectorWithMemoryTracking<UInt64> & split_offsets) override;
};

class KeyCondition;

class ParquetV3BlockInputFormat final : public IInputFormat
{
public:
    ParquetV3BlockInputFormat(
        ReadBuffer & buf,
        SharedHeader header_,
        const FormatSettings & format_settings,
        FormatParserSharedResourcesPtr parser_shared_resources_,
        FormatFilterInfoPtr format_filter_info_,
        size_t min_bytes_for_seek,
        ParquetMetadataCachePtr metadata_cache_ = nullptr,
        const std::optional<RelativePathWithMetadata> & object_with_metadata_ = std::nullopt,
        bool is_remote_fs_ = false);

    void resetParser() override;

    void resetReadBuffer() override;

    String getName() const override { return "ParquetV3BlockInputFormat"; }

    const BlockMissingValues * getMissingValues() const override;

    size_t getApproxBytesReadForChunk() const override
    {
        return previous_approx_bytes_read_for_chunk;
    }

    size_t getApproxRowsReadForChunk() const override
    {
        return previous_approx_rows_read_for_chunk;
    }

    std::pair<size_t, size_t> getApproxRowsAndBytesReadAfterLastChunk() const override
    {
        return approx_rows_and_bytes_read_after_last_chunk;
    }

    std::optional<size_t> getApproxTotalRowsToRead() const override { return approx_total_rows_to_read; }

    void setBucketsToRead(const FileBucketInfoPtr & buckets_to_read_) override;

    std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> getMatchedBuckets() const override;
    VectorWithMemoryTracking<std::pair<size_t, Field>> getTopKBestValuesOfBuckets() const override;
    bool isTopKFilterApplied() const override;
    [[nodiscard]] bool isJoinRuntimeFilterApplied() const override;
    bool isMinMaxFromStatisticsApplied() const override { return min_max_from_statistics; }

    void cacheFilterColumnStatistics() override;

    /// Use the columns cache, see `Parquet::ColumnsCacheOptions`. Must be called before the first read.
    void setColumnsCacheOptions(std::shared_ptr<const Parquet::ColumnsCacheOptions> options) { read_options.columns_cache = std::move(options); }

    void setMapColumnsReadByOneSide(const NameSet & by_keys, const NameSet & by_values) override
    {
        read_options.map_columns_read_by_keys = by_keys;
        read_options.map_columns_read_by_values = by_values;
    }

    void setBytesPerRowAddedAfterReading(size_t bytes) override { read_options.bytes_per_row_added_after_reading = bytes; }

private:
    Chunk read() override;

    void prefetch() override;

    void onCancel() noexcept override;

    const FormatSettings format_settings;
    Parquet::ReadOptions read_options;
    FormatParserSharedResourcesPtr parser_shared_resources;
    FormatFilterInfoPtr format_filter_info;
    ParquetMetadataCachePtr metadata_cache;
    const std::optional<RelativePathWithMetadata> object_with_metadata;

    /// (This mutex is not important. It protects setting `reader` in a weird case where onCancel()
    ///  may be called in parallel with first read(). ReadManager itself is thread safe for that,
    ///  but initializing vs checking the pointer would race without this mutex.)
    std::mutex reader_mutex;

    std::unique_ptr<Parquet::ReadManager> reader;
    /// Has the file footer, but is not initialized: initializing it starts reading and decoding the column chunks.
    std::unique_ptr<Parquet::ReadManager> reader_with_footer;
    std::optional<ParquetMetadataCacheKey> footer_cache_key;
    ParquetMetadataCache::MappedPtr footer_cache_cell;
    bool footer_cache_hit = false;
    /// Shared with the other readers of the file on the server; held while the reader exists.
    Parquet::SharedFileFooterPtr shared_file_footer;
    bool reported_count = false; // if need_only_count

    /// The rows were replaced by min / max from column chunk statistics; no row groups were read.
    bool min_max_from_statistics = false;

    BlockMissingValues previous_block_missing_values;
    size_t previous_approx_bytes_read_for_chunk = 0;
    size_t previous_approx_rows_read_for_chunk = 0;
    /// Set only when `read` returns no chunk, see `ReadManager::read`. Not left at the values of the last chunk:
    /// those were reported with the chunk, and a cancelled read can end before `read` returns no chunk.
    std::pair<size_t, size_t> approx_rows_and_bytes_read_after_last_chunk;
    /// Set by the first `read`, see `getApproxTotalRowsToRead`.
    std::optional<size_t> approx_total_rows_to_read;

    void readFileFooterIfNeeded();
    void initializeIfNeeded();
    std::shared_ptr<ParquetFileBucketInfo> buckets_to_read;
    Parquet::RowGroupSelection rowGroupSelection() const;

    /// nullopt if the metadata cache is not used.
    std::optional<ParquetMetadataCacheKey> getMetadataCacheKey() const;
    /// Whether the reader takes `shared_file_footer`: a key that identifies the content, and no footer from the splitter
    /// of the file, whose readers share its column chunks.
    bool usesSharedFooter() const;
    /// For count(): sets `shared_file_footer` if it is not set.
    void acquireSharedFileFooter();
    std::shared_ptr<const Parquet::FileFooter> readFileFooter(Parquet::Prefetcher & prefetcher) const;
    /// For count(), which needs no column chunks.
    std::shared_ptr<const Parquet::FileFooter> getFileFooter(Parquet::Prefetcher & prefetcher) const;

    /// Only a cell found in the cache keeps statistics: counting them moves the cell, which only a hit may do.
    ParquetMetadataCache::MappedPtr metadata_cache_cell;
    std::optional<ParquetMetadataCacheKey> metadata_cache_key;
    /// The cell found in the cache (under `footer_cache_key`) that keeps the offset indexes the reader reads, see `read`.
    ParquetMetadataCache::MappedPtr offset_indexes_cache_cell;
};

/// Skips a file version, without opening it, if the kept statistics show that the reader would prune every row group.
struct ParquetCachedStatisticsFilter
{
    /// nullptr if no file can be skipped with this filter and header.
    static std::shared_ptr<const ParquetCachedStatisticsFilter> create(
        const FormatFilterInfoPtr & format_filter_info, const Block & header, const FormatSettings & format_settings);

    /// If the kept ranges exclude every row group of the file version, the number of row groups of the file.
    std::optional<size_t> canSkipFile(ParquetMetadataCache & metadata_cache, const String & path, const String & version) const;

    /// Counts a skipped file as the reader would have counted it: `num_pruned_row_groups` row groups pruned,
    /// and, if `count_file`, the file as skipped. The sources of a split file count each its own row groups,
    /// but the file only once.
    static void countSkippedFile(size_t num_pruned_row_groups, bool count_file = true);

    /// Identifies the statistics ranges of a column in a cache cell: the column and the settings that change how
    /// the reader finds it in the file and converts its statistics.
    static String makeColumnKey(const String & column_name, const IDataType & type, const FormatSettings & format_settings);

private:
    std::shared_ptr<const KeyCondition> key_condition;
    /// Positions are in the header followed by `FormatFilterInfo::additional_columns`, as `key_condition` was built for.
    VectorWithMemoryTracking<std::pair<size_t, String>> column_keys;
    DataTypes key_types;
};

/// Reads a file from the caches only, without a read buffer: its footer from the metadata cache and its columns from the columns cache.
class ParquetFullyCachedInputFormat final : public IInputFormat
{
public:
    explicit ParquetFullyCachedInputFormat(SharedHeader header_);

    /// nullptr unless the caches hold the footer and every column of `header` in every row group the footer statistics select.
    /// Also nullptr if the column index can prune the pages of such a row group: the index is in the file.
    static std::shared_ptr<ParquetFullyCachedInputFormat> tryCreate(
        SharedHeader header,
        const FormatSettings & format_settings,
        FormatFilterInfoPtr format_filter_info,
        const std::optional<RelativePathWithMetadata> & object_with_metadata,
        const FileBucketInfoPtr & buckets_to_read,
        const NameSet & map_columns_read_by_keys,
        const NameSet & map_columns_read_by_values,
        const ContextPtr & context);

    String getName() const override { return "ParquetFullyCachedInputFormat"; }

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

    std::optional<size_t> getApproxTotalRowsToRead() const override;

    std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> getMatchedBuckets() const override;
    [[nodiscard]] bool isJoinRuntimeFilterApplied() const override { return reader.row_groups_pruned_by_join_runtime_filter > 0; }

private:
    Chunk read() override;

    Parquet::Reader reader;
    Parquet::SharedFileFooterPtr shared_file_footer;
    size_t next_row_group = 0;
    size_t next_row_subgroup = 0;
    size_t approx_bytes_read_for_chunk = 0;
};

class NativeParquetSchemaReader final : public ISchemaReader
{
public:
    NativeParquetSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings);

    NamesAndTypesList readSchema() override;
    std::optional<size_t> readNumberOrRows() override;
    void setColumnMapper(const ColumnMapperPtr & column_mapper_) override { column_mapper = column_mapper_; }
    [[nodiscard]] bool needSchemaInferenceHintsApplied() const override { return true; }

    /// The parser reads only the requested columns and never touches the rest of the file,
    /// regardless of `input_format_skip_unknown_fields`.
    [[nodiscard]] bool alwaysSkipsUnknownFields() const override { return true; }

    /// The parser casts a decoded numeric column to the requested destination type, and `CAST`
    /// into the `UInt32`-backed `IPv4` is implemented only from an unsigned integer, so only an
    /// unsigned integer source column is accepted into an `IPv4` column.
    [[nodiscard]] NumericValueIntoIPv4Column readsNumericValueIntoIPv4Column() const override { return NumericValueIntoIPv4Column::UnsignedIntegerOnly; }

    [[nodiscard]] bool castsStringSourceColumns() const override { return true; }

    /// The data carries named columns that the parser maps onto the destination by name.
    [[nodiscard]] bool mapsColumnsByName() const override { return true; }

    [[nodiscard]] bool allowsMissingNamedColumns() const override { return read_options.format.parquet.allow_missing_columns; }

    [[nodiscard]] bool usesCaseInsensitiveColumnMatching() const override { return read_options.format.parquet.case_insensitive_column_matching; }

private:
    void initializeIfNeeded();

    Parquet::ReadOptions read_options;
    std::shared_ptr<const Parquet::FileFooter> file_footer;
    ColumnMapperPtr column_mapper;
    bool initialized = false;
};

}

#endif
