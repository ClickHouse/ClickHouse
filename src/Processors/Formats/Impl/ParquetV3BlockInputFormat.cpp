#include <memory>
#include <Common/ProfileEvents.h>
#include <Common/CurrentThread.h>
#include <optional>
#include <Processors/Formats/Impl/ParquetV3BlockInputFormat.h>

#if USE_PARQUET

#include <Columns/ColumnsCommon.h>
#include <Columns/FilterDescription.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Common/ThreadPool.h>
#include <Core/Settings.h>
#include <Common/setThreadName.h>
#include <Common/iota.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <Interpreters/ExpressionActions.h>
#include <IO/SharedThreadPools.h>
#include <IO/VarInt.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Core/ProtocolDefines.h>
#include <Processors/Formats/AggregateFunctionStatesFromValuesInputFormat.h>
#include <Processors/Formats/Impl/Parquet/SchemaConverter.h>
#include <Processors/TopKThresholdTracker.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/KeyCondition.h>

namespace ProfileEvents
{
    extern const Event ParquetReadMinMaxFromStatistics;
    extern const Event ParquetFilesSkippedByCachedStatistics;
    extern const Event ParquetMetadataCacheHits;
    extern const Event ParquetPrunedRowGroups;
    extern const Event ParquetReadRowGroups;
    extern const Event ParquetRuntimeFilterPrunedRowGroups;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_PROTOCOL;
}

namespace
{

void filterMissingValues(BlockMissingValues & missing_values, IColumnFilterView filter, size_t rows_before_filter)
{
    if (missing_values.empty())
        return;

    BlockMissingValues filtered_missing_values(missing_values.getNumColumns());
    size_t filtered_row_idx = 0;
    for (size_t row_idx = 0; row_idx < rows_before_filter; ++row_idx)
    {
        if (!filter[row_idx])
            continue;

        for (size_t column_idx = 0; column_idx < missing_values.getNumColumns(); ++column_idx)
        {
            const auto & bitmask = missing_values.getDefaultsBitmask(column_idx);
            if (row_idx < bitmask.size() && bitmask.test(row_idx))
                filtered_missing_values.setBit(column_idx, filtered_row_idx);
        }

        ++filtered_row_idx;
    }

    missing_values = std::move(filtered_missing_values);
}

void composeRowNumberFilter(ChunkInfoRowNumbers & row_numbers, IColumnFilterView filter, size_t rows_before_filter)
{
    if (filter.size() != rows_before_filter)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot compose row-number filter of size {} with chunk of {} rows",
            filter.size(),
            rows_before_filter);

    if (!row_numbers.applied_filter)
    {
        row_numbers.applied_filter.emplace(filter.begin(), filter.end());
        return;
    }

    auto & previous_filter = *row_numbers.applied_filter;
    size_t filter_pos = 0;
    for (auto & value : previous_filter)
    {
        if (!value)
            continue;

        if (filter_pos >= filter.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough rows in filter while composing row-number filter");

        if (!filter[filter_pos])
            value = 0;

        ++filter_pos;
    }

    if (filter_pos != filter.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many rows in filter while composing row-number filter");
}

void updateRowNumberInfoAfterFilter(Chunk & chunk, IColumnFilterView filter, size_t rows_before_filter)
{
    auto row_numbers = chunk.getChunkInfos().get<ChunkInfoRowNumbers>();
    if (row_numbers)
        composeRowNumberFilter(*row_numbers, filter, rows_before_filter);
}

}

namespace Setting
{
    extern const SettingsBool use_parquet_metadata_cache;
    extern const SettingsBool use_columns_cache;
    extern const SettingsBool enable_reads_from_columns_cache;
    extern const SettingsBool enable_writes_to_columns_cache;
    extern const SettingsUInt64 columns_cache_max_bytes_to_write_to_cache;
    extern const SettingsUInt64 columns_cache_max_estimated_bytes_to_write_to_cache;
}

static Parquet::ReadOptions convertReadOptions(const FormatSettings & format_settings)
{
    Parquet::ReadOptions options;
    options.format = format_settings;

    options.schema_inference_force_nullable = format_settings.schema_inference_make_columns_nullable == 1;
    options.schema_inference_force_not_nullable = format_settings.schema_inference_make_columns_nullable == 0;

    options.dictionary_filter_limit_bytes = format_settings.parquet.dictionary_filter_push_down;

    return options;
}

/// The source whose `READ` grant is required to see the cached entries of a file in `system.columns_cache`.
static std::optional<AccessTypeObjects::Source> getColumnsCacheSource(ObjectStorageType storage_type)
{
    switch (storage_type)
    {
        /// The `GCS` engine and the `gcs` table function are granted through the `S3` source as well.
        case ObjectStorageType::S3:
        case ObjectStorageType::GCS:
            return AccessTypeObjects::Source::S3;
        case ObjectStorageType::Azure: return AccessTypeObjects::Source::AZURE;
        case ObjectStorageType::HDFS: return AccessTypeObjects::Source::HDFS;
        case ObjectStorageType::SFTP: return AccessTypeObjects::Source::SFTP;
        case ObjectStorageType::Web: return AccessTypeObjects::Source::URL;
        case ObjectStorageType::Local: return AccessTypeObjects::Source::FILE;
        case ObjectStorageType::None:
        case ObjectStorageType::Max:
            return std::nullopt;
    }
}

/// The columns cache options for reading a file, or nullptr if the read does not use the cache.
/// The cache is used only for a file whose content is identified by a strong version token:
/// an ETag of an object in an object storage, the identity of an immutable file recorded by its
/// table, or the version token of a local file once it has settled (see `StorageFile`), the same
/// as for the userspace page cache. The file must also be
/// identified among all storages, see `RelativePathWithMetadata::path_for_content_cache`.
static std::shared_ptr<const Parquet::ColumnsCacheOptions> getColumnsCacheOptions(
    const ContextPtr & context, const FormatSettings & format_settings, const std::optional<RelativePathWithMetadata> & object_with_metadata)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::use_columns_cache])
        return nullptr;

    const bool enable_reads = settings[Setting::enable_reads_from_columns_cache];
    const bool enable_writes = settings[Setting::enable_writes_to_columns_cache];
    if (!enable_reads && !enable_writes)
        return nullptr;

    if (!object_with_metadata || !object_with_metadata->metadata)
        return nullptr;
    const auto content_token = object_with_metadata->metadata->getContentCacheToken();
    if (!content_token)
        return nullptr;

    if (!object_with_metadata->path_for_content_cache)
        return nullptr;
    const auto source = getColumnsCacheSource(object_with_metadata->storage_type_for_content_cache);
    if (!source)
        return nullptr;

    /// A zero-sized cache accepts nothing, so it is not even looked up.
    ColumnsCachePtr cache = context->getColumnsCache();
    if (!cache || cache->maxSizeInBytes() == 0)
        return nullptr;

    auto options = std::make_shared<Parquet::ColumnsCacheOptions>();
    options->cache = std::move(cache);
    options->file_path = object_with_metadata->getPath();
    options->table_uuid = object_with_metadata->table_uuid_for_content_cache;
    options->source = *source;
    options->enable_reads = enable_reads;
    options->enable_writes = enable_writes;
    options->max_bytes_to_write = settings[Setting::columns_cache_max_bytes_to_write_to_cache];
    options->max_estimated_bytes_to_write = settings[Setting::columns_cache_max_estimated_bytes_to_write_to_cache];
    options->write_budget = context->getColumnsCacheWriteBudget();
    if (!options->write_budget)
        options->write_budget = std::make_shared<ColumnsCacheWriteBudget>();

    const ObjectMetadata & metadata = *object_with_metadata->metadata;
    SipHash hash;
    hash.update(*object_with_metadata->path_for_content_cache);
    hash.update(*content_token);
    hash.update(metadata.size_bytes);
    /// The format settings that change the values decoded from the file without changing their
    /// types. The types are part of the identity of every column, see `Reader::initColumnsCache`.
    hash.update(format_settings.null_as_default);
    hash.update(format_settings.check_conversion_from_numbers_to_enum);
    hash.update(format_settings.parquet.allow_geoparquet_parser);
    hash.update(format_settings.parquet.enable_json_parsing);
    hash.update(format_settings.parquet.local_time_as_utc);
    hash.update(format_settings.parquet.detect_variant_by_structure);
    hash.update(format_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp);
    hash.update(format_settings.precise_float_parsing);
    hash.update(static_cast<UInt64>(format_settings.date_time_overflow_behavior));
    options->file_identity = hash.get64();

    return options;
}

ParquetV3BlockInputFormat::ParquetV3BlockInputFormat(
    ReadBuffer & buf,
    SharedHeader header_,
    const FormatSettings & format_settings_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_,
    size_t min_bytes_for_seek,
    ParquetMetadataCachePtr metadata_cache_,
    const std::optional<RelativePathWithMetadata> & object_with_metadata_,
    bool is_remote_fs_)
    : IInputFormat(std::move(header_), &buf)
    , format_settings(format_settings_)
    , read_options(convertReadOptions(format_settings))
    , parser_shared_resources(parser_shared_resources_)
    , format_filter_info(format_filter_info_)
    , metadata_cache(metadata_cache_)
    , object_with_metadata(object_with_metadata_)
{
    read_options.min_bytes_for_seek = min_bytes_for_seek;
    /// Saturate: `min_bytes_for_seek` comes from an unrestricted setting.
    read_options.bytes_per_read_task = min_bytes_for_seek > std::numeric_limits<size_t>::max() / 4
        ? std::numeric_limits<size_t>::max()
        : min_bytes_for_seek * 4;
    read_options.is_remote_fs = is_remote_fs_;

    if (!format_filter_info)
        format_filter_info = std::make_shared<FormatFilterInfo>();
}

void ParquetV3BlockInputFormat::prefetch()
{
    /// Without random access, reading the footer reads the whole file, while the previous file may still be in memory.
    if (!Parquet::Prefetcher::supportsRandomAccess(*in, read_options))
        return;
    if (need_only_count)
    {
        /// Holds the footer while the previous bucket of the file is still read.
        if (buckets_to_read && usesSharedFooter())
            acquireSharedFileFooter();
        return;
    }
    readFileFooterIfNeeded();
}

void ParquetV3BlockInputFormat::readFileFooterIfNeeded()
{
    if (!reader && !reader_with_footer)
    {
        format_filter_info->initKeyConditionOnce(getPort().getHeader());
        parser_shared_resources->initOnce([&]
            {
                if (format_settings.parquet.enable_row_group_prefetch && parser_shared_resources->max_io_threads > 0)
                    parser_shared_resources->io_runner.initThreadPool(
                        getFormatParsingThreadPool().get(), parser_shared_resources->max_io_threads, ThreadName::PARQUET_PREFETCH, CurrentThread::getGroup());

                /// Unfortunately max_parsing_threads setting doesn't have a value for
                /// "do parsing in the same thread as the rest of query processing
                /// (inside IInputFormat::read()), with no thread pool". But such mode seems
                /// useful, at least for testing performance. So we use max_parsing_threads = 1
                /// as a signal to disable thread pool altogether, sacrificing the ability to
                /// use thread pool with 1 thread. We could subtract 1 instead, but then
                /// by default the thread pool would use `num_cores - 1` threads, also bad.
                if (parser_shared_resources->max_parsing_threads <= 1)
                    parser_shared_resources->parsing_runner.initManual();
                else
                    parser_shared_resources->parsing_runner.initThreadPool(
                        getFormatParsingThreadPool().get(), parser_shared_resources->max_parsing_threads, ThreadName::PARQUET_DECODER, CurrentThread::getGroup());
            });
        parser_shared_resources->initOpaqueOnce([&]
            {
                auto ext = std::make_shared<Parquet::SharedResourcesExt>();

                ext->total_memory_low_watermark = format_settings.parquet.memory_low_watermark;
                ext->total_memory_high_watermark = format_settings.parquet.memory_high_watermark;
                parser_shared_resources->opaque = ext;
            });

        auto new_reader = std::make_unique<Parquet::ReadManager>();
        auto & ext = *static_cast<Parquet::SharedResourcesExt *>(parser_shared_resources->opaque.get());
        new_reader->reader.prefetcher.init(in, read_options, parser_shared_resources, /*is_cancelled=*/ nullptr, &ext.remote_read_cost_model);
        /// The code that split the file into buckets may have parsed the footer already.
        const bool has_bucket_footer = buckets_to_read && buckets_to_read->file_footer;
        auto load_footer = [&]
        {
            return has_bucket_footer ? buckets_to_read->file_footer : readFileFooter(new_reader->reader.prefetcher);
        };
        /// Shared with the readers of the other buckets of the file, also when the cache is enabled: the cell
        /// in the cache gets the column chunks only after the initialization of a reader.
        Parquet::SharedFileColumnChunksPtr shared_column_chunks = has_bucket_footer ? buckets_to_read->column_chunks : nullptr;
        footer_cache_key = getMetadataCacheKey();
        if (footer_cache_key)
        {
            if (usesSharedFooter())
            {
                std::tie(footer_cache_cell, footer_cache_hit, shared_file_footer)
                    = metadata_cache->getOrSetSharedFooter(*footer_cache_key, load_footer);
            }
            else
            {
                std::tie(footer_cache_cell, footer_cache_hit) = metadata_cache->getOrSetMetadata(*footer_cache_key, load_footer);
            }
            if (shared_file_footer)
            {
                chassert(shared_file_footer->footer == footer_cache_cell->footer);
                shared_column_chunks = shared_file_footer->column_chunks;
            }
            /// The cell may have been evicted and replaced since the split, then share nothing.
            if (has_bucket_footer && footer_cache_cell->footer != buckets_to_read->file_footer)
                shared_column_chunks = nullptr;
            /// Offset indexes lie outside the footer: use and keep them only under a key that identifies the file content.
            const bool key_identifies_content = object_with_metadata->metadata->getContentCacheToken().has_value();
            new_reader->reader.setFileFooter(
                footer_cache_cell->footer,
                footer_cache_cell->column_chunks,
                shared_column_chunks,
                key_identifies_content ? footer_cache_cell->kept_offset_indexes : nullptr);
            if (footer_cache_hit && object_with_metadata->metadata->isEtagUsableAsCacheKey())
            {
                metadata_cache_cell = footer_cache_cell;
                metadata_cache_key = *footer_cache_key;
            }
            /// Only a hit may add to the cell.
            if (footer_cache_hit && key_identifies_content)
            {
                new_reader->reader.max_read_offset_indexes_bytes = footer_cache_cell->kept_offset_indexes->remainingBytes();
                new_reader->reader.max_read_column_indexes_bytes = footer_cache_cell->kept_offset_indexes->remainingColumnIndexBytes();
                if (new_reader->reader.max_read_offset_indexes_bytes || new_reader->reader.max_read_column_indexes_bytes)
                    offset_indexes_cache_cell = footer_cache_cell;
            }
        }
        else if (has_bucket_footer)
        {
            new_reader->reader.setFileFooter(buckets_to_read->file_footer, {}, shared_column_chunks);
        }
        else
        {
            new_reader->reader.setFileFooter(load_footer());
        }

        std::lock_guard lock(reader_mutex);
        reader_with_footer = std::move(new_reader);
    }
}

void ParquetV3BlockInputFormat::initializeIfNeeded()
{
    if (!reader)
    {
        readFileFooterIfNeeded();

        {
            std::lock_guard lock(reader_mutex);
            reader = std::move(reader_with_footer);
            reader->reader.init(read_options, getPort().getHeader(), format_filter_info);
            /// Of the readers of a split file, only one records the statistics (of all row groups, also of the other buckets).
            if (metadata_cache_cell && format_filter_info->keep_filter_column_statistics && format_filter_info->key_condition
                && !(buckets_to_read && buckets_to_read->is_split_for_parallel_reading && !buckets_to_read->keeps_filter_column_statistics))
            {
                /// Ranges are collected only for the columns not kept yet, and only while they can still be kept.
                Block key_block = getPort().getHeader();
                for (const auto & column : format_filter_info->additional_columns)
                    key_block.insert(column);
                /// The columns of `key_condition` follow in the same order (see `initKeyConditionOnce`).
                for (const auto & column : format_filter_info->key_condition_derived_columns)
                    if (!key_block.has(column.name))
                        key_block.insert(column);
                const auto & kept_statistics = *metadata_cache_cell->kept_statistics;
                for (size_t idx : format_filter_info->key_condition->getUsedColumnsInOrder())
                {
                    if (idx >= key_block.columns())
                        continue;
                    const auto & column = key_block.getByPosition(idx);
                    if (!kept_statistics.get(ParquetCachedStatisticsFilter::makeColumnKey(column.name, *column.type, format_settings)))
                        reader->reader.collect_key_condition_column_ranges.push_back(idx);
                }
                reader->reader.max_key_condition_column_ranges_bytes = kept_statistics.remainingBytes();
            }
            reader->init(
                parser_shared_resources,
                rowGroupSelection(),
                /*other_row_groups_are_read_by_other_readers=*/ buckets_to_read && buckets_to_read->is_split_for_parallel_reading);
            /// Not after the miss that inserted the cell: replacing it would move it to SLRU's protected queue.
            if (footer_cache_hit)
                metadata_cache->addColumnChunks(*footer_cache_key, footer_cache_cell, reader->reader.getColumnChunks());
            footer_cache_cell.reset();

            if (reader->reader.isPrewhereDeferred() && format_filter_info->prewhere_info)
            {
                const auto & prewhere_info = *format_filter_info->prewhere_info;
                /// Query settings, so that the filter honors e.g. `short_circuit_function_evaluation` as the `Reader` steps do.
                ExpressionActionsSettings actions_settings;
                if (auto context = format_filter_info->context.lock())
                    actions_settings = ExpressionActionsSettings(context);
                deferred_prewhere_actions = std::make_shared<ExpressionActions>(prewhere_info.prewhere_actions.clone(), actions_settings);
                deferred_prewhere_column_name = prewhere_info.prewhere_column_name;

                Block transformed_header = prewhere_info.prewhere_actions.updateHeader(getPort().getHeader());
                deferred_prewhere_filter_column_position = transformed_header.getPositionByName(deferred_prewhere_column_name);
            }
        }
    }
}

static std::optional<ParquetMetadataCacheKey> makeMetadataCacheKey(const RelativePathWithMetadata & object)
{
    if (!object.metadata.has_value())
        return std::nullopt;
    return ParquetMetadataCache::createKey(object.getPath(), object.metadata->getContentCacheToken().value_or(object.metadata->etag));
}

std::optional<ParquetMetadataCacheKey> ParquetV3BlockInputFormat::getMetadataCacheKey() const
{
    if (metadata_cache && object_with_metadata.has_value())
        return makeMetadataCacheKey(*object_with_metadata);
    return std::nullopt;
}

bool ParquetV3BlockInputFormat::usesSharedFooter() const
{
    return metadata_cache && object_with_metadata && object_with_metadata->metadata
        && object_with_metadata->metadata->getContentCacheToken() && !(buckets_to_read && buckets_to_read->file_footer);
}

void ParquetV3BlockInputFormat::acquireSharedFileFooter()
{
    if (shared_file_footer)
        return;
    Parquet::Prefetcher temp_prefetcher;
    temp_prefetcher.init(in, read_options, parser_shared_resources);
    shared_file_footer = std::get<2>(metadata_cache->getOrSetSharedFooter(*getMetadataCacheKey(), [&] { return readFileFooter(temp_prefetcher); }));
}

std::shared_ptr<const Parquet::FileFooter> ParquetV3BlockInputFormat::readFileFooter(Parquet::Prefetcher & prefetcher) const
{
    return Parquet::Reader::readFileFooter(prefetcher, read_options.format.parquet.footer_read_size);
}

std::shared_ptr<const Parquet::FileFooter> ParquetV3BlockInputFormat::getFileFooter(Parquet::Prefetcher & prefetcher) const
{
    if (auto cache_key = getMetadataCacheKey())
        return metadata_cache->getOrSetMetadata(*cache_key, [&] { return readFileFooter(prefetcher); }).first->footer;
    return readFileFooter(prefetcher);
}

bool ParquetV3BlockInputFormat::applyDeferredPrewhere(Chunk & chunk)
{
    if (!deferred_prewhere_actions)
        return true;

    const size_t rows_before = chunk.getNumRows();
    Columns input_columns = chunk.detachColumns();
    const Block & header = getPort().getHeader();
    Block block = header.cloneWithColumns(input_columns);
    deferred_prewhere_actions->execute(block, rows_before);

    const ColumnPtr filter_column = block.getByPosition(deferred_prewhere_filter_column_position).column;

    Columns columns;
    columns.reserve(header.columns());
    for (size_t i = 0; i < header.columns(); ++i)
    {
        const auto & column = header.getByPosition(i);
        if (auto position = block.findPositionByName(column.name))
            columns.push_back(block.getByPosition(*position).column);
        else
            columns.push_back(std::move(input_columns[i]));
    }

    ConstantFilterDescription constant_filter_description(*filter_column);

    if (constant_filter_description.always_true)
    {
        chunk.setColumns(std::move(columns), rows_before);
        return true;
    }

    if (constant_filter_description.always_false)
    {
        previous_block_missing_values.clear();
        return false;
    }

    FilterDescription filter_description(*filter_column);
    IColumnFilterView filter = *filter_description.data;
    const size_t rows_after = filter_description.countBytesInFilter();

    if (rows_after == 0)
    {
        previous_block_missing_values.clear();
        return false;
    }

    if (rows_after != rows_before)
    {
        for (auto & column : columns)
        {
            if (isColumnConst(*column))
                column = column->cut(0, rows_after);
            else
                column = filter_description.filter(*column, rows_after);
        }
    }

    chunk.setColumns(std::move(columns), rows_after);
    if (rows_after != rows_before)
    {
        filterMissingValues(previous_block_missing_values, filter, rows_before);
        updateRowNumberInfoAfterFilter(chunk, filter, rows_before);
    }

    return true;
}

void ParquetV3BlockInputFormat::cacheFilterColumnStatistics()
{
    std::lock_guard lock(reader_mutex);
    if (!reader || !metadata_cache_cell || min_max_from_statistics)
        return;
    const auto & parquet_reader = reader->reader;
    /// With a column mapper (data lakes) the column names do not identify the columns of the file.
    if (!parquet_reader.key_condition_column_ranges_complete || format_filter_info->column_mapper)
        return;
    for (const auto & column_ranges : parquet_reader.key_condition_column_ranges)
    {
        if (std::ranges::all_of(column_ranges.ranges, [](const Range & range) { return range.isInfinite(); }))
            continue;
        const auto & column = parquet_reader.extended_sample_block.getByPosition(column_ranges.idx);
        String column_key = ParquetCachedStatisticsFilter::makeColumnKey(column.name, *column.type, format_settings);
        if (metadata_cache && metadata_cache_key)
            metadata_cache->keepStatistics(
                *metadata_cache_key, metadata_cache_cell, column_key, column_ranges.ranges, column_ranges.bytes);
    }
}

String ParquetCachedStatisticsFilter::makeColumnKey(
    const String & column_name, const IDataType & type, const FormatSettings & format_settings)
{
    const String type_name = type.getName();
    const auto & parquet = format_settings.parquet;
    return fmt::format(
        "{}:{}{}:{}{}{}{}{}{}{}{}:{}:{}:{}:{}",
        column_name.size(), column_name, type_name.size(), type_name,
        format_settings.null_as_default, parquet.case_insensitive_column_matching, parquet.allow_missing_columns,
        parquet.allow_geoparquet_parser, parquet.local_time_as_utc, parquet.enable_json_parsing, parquet.detect_variant_by_structure,
        static_cast<int>(format_settings.date_time_overflow_behavior), format_settings.schema_inference_make_columns_nullable,
        format_settings.schema_inference_make_json_columns_nullable, format_settings.schema_inference_allow_nullable_tuple_type);
}

std::shared_ptr<const ParquetCachedStatisticsFilter> ParquetCachedStatisticsFilter::create(
    const FormatFilterInfoPtr & format_filter_info, const Block & header, const FormatSettings & format_settings)
{
    /// The reader builds the key condition for its header, which is `header` only if `getHeaderToParse` keeps it.
    if (!format_filter_info || !format_filter_info->filter_actions_dag || format_filter_info->column_mapper
        || !format_settings.parquet.filter_push_down
        || AggregateFunctionStatesFromValuesInputFormat::getHeaderToParse(header, format_settings.aggregate_function_input_format))
        return nullptr;

    format_filter_info->initKeyConditionOnce(header);
    const auto & key_condition = format_filter_info->key_condition;
    if (!key_condition || key_condition->alwaysUnknownOrTrue())
        return nullptr;

    Block key_block = header;
    for (const auto & column : format_filter_info->additional_columns)
        key_block.insert(column);
    /// The columns of `key_condition` follow in the same order (see `initKeyConditionOnce`).
    for (const auto & column : format_filter_info->key_condition_derived_columns)
        if (!key_block.has(column.name))
            key_block.insert(column);

    auto filter = std::make_shared<ParquetCachedStatisticsFilter>();
    filter->key_condition = key_condition;
    for (size_t idx : key_condition->getUsedColumnsInOrder())
    {
        if (idx >= key_block.columns())
            return nullptr;
        const auto & column = key_block.getByPosition(idx);
        filter->column_keys.emplace_back(idx, makeColumnKey(column.name, *column.type, format_settings));
    }
    if (filter->column_keys.empty())
        return nullptr;
    filter->key_types = key_block.getDataTypes();
    return filter;
}

std::optional<size_t> ParquetCachedStatisticsFilter::canSkipFile(
    ParquetMetadataCache & metadata_cache, const String & path, const String & version) const
{
    auto cell = metadata_cache.get(ParquetMetadataCache::createKey(path, version));
    if (!cell)
        return std::nullopt;

    VectorWithMemoryTracking<std::pair<size_t, ParquetKeptStatistics::RangesPtr>> columns;
    columns.reserve(column_keys.size());
    for (const auto & [idx, key] : column_keys)
        /// A column without kept ranges is unknown, like a column without statistics.
        if (auto ranges = cell->kept_statistics->get(key))
            columns.emplace_back(idx, std::move(ranges));
    if (columns.empty())
        return std::nullopt;

    const size_t num_kept_row_groups = columns.front().second->size();
    for (const auto & column : columns)
        if (column.second->size() != num_kept_row_groups)
            return std::nullopt;

    Hyperrectangle hyperrectangle(key_types.size(), Range::createWholeUniverse());
    for (size_t row_group = 0; row_group < num_kept_row_groups; ++row_group)
    {
        for (const auto & [idx, ranges] : columns)
            hyperrectangle[idx] = (*ranges)[row_group];
        if (key_condition->checkInHyperrectangle(hyperrectangle, key_types).can_be_true)
            return std::nullopt;
    }
    return cell->footer->metadata.row_groups.size();
}

void ParquetCachedStatisticsFilter::countSkippedFile(size_t num_pruned_row_groups, bool count_file)
{
    ProfileEvents::increment(ProfileEvents::ParquetPrunedRowGroups, num_pruned_row_groups);
    if (count_file)
    {
        ProfileEvents::increment(ProfileEvents::ParquetFilesSkippedByCachedStatistics);
        ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheHits);
    }
}

Chunk ParquetV3BlockInputFormat::read()
{
    if (need_only_count)
    {
        if (reported_count)
            return {};

        /// Don't init Reader and ReadManager if we only need file metadata.
        std::shared_ptr<const Parquet::FileFooter> footer;
        if (usesSharedFooter())
        {
            acquireSharedFileFooter();
            footer = shared_file_footer->footer;
        }
        else
        {
            Parquet::Prefetcher temp_prefetcher;
            temp_prefetcher.init(in, read_options, parser_shared_resources);
            footer = getFileFooter(temp_prefetcher);
        }

        size_t num_rows = size_t(footer->metadata.num_rows);
        size_t first_row = 0;
        const auto row_group_selection = rowGroupSelection();
        if (shared_file_footer && !std::holds_alternative<std::monostate>(row_group_selection))
        {
            auto & shared = *shared_file_footer->column_chunks;
            const auto * range = std::get_if<Parquet::RowGroupByteRange>(&row_group_selection);
            const auto selected_row_groups = range
                ? Parquet::Reader::selectByteRange(*Parquet::Reader::getRowGroupStarts(*footer, shared), *range)
                : std::get<UnorderedSetWithMemoryTracking<UInt64>>(row_group_selection);
            const auto first_rows = Parquet::Reader::getFirstRows(*footer, shared);
            const size_t num_row_groups = footer->metadata.row_groups.size();
            num_rows = 0;
            std::optional<size_t> first_selected_row;
            for (UInt64 row_group_idx : selected_row_groups)
            {
                if (row_group_idx >= num_row_groups)
                    continue;
                const size_t row_group_first_row = (*first_rows)[row_group_idx];
                num_rows += (*first_rows)[row_group_idx + 1] - row_group_first_row;
                if (!first_selected_row || row_group_first_row < *first_selected_row)
                    first_selected_row = row_group_first_row;
            }
            first_row = first_selected_row.value_or(0);
        }
        else if (const auto selected_row_groups = Parquet::Reader::selectRowGroups(*footer, row_group_selection, nullptr))
        {
            num_rows = 0;
            std::optional<size_t> first_selected_row;
            size_t row = 0;
            for (size_t row_group_idx = 0; row_group_idx < footer->metadata.row_groups.size(); ++row_group_idx)
            {
                const size_t row_group_rows = size_t(footer->metadata.row_groups[row_group_idx].num_rows);
                if (selected_row_groups->contains(row_group_idx))
                {
                    if (!first_selected_row)
                        first_selected_row = row;
                    num_rows += row_group_rows;
                }
                row += row_group_rows;
            }
            first_row = first_selected_row.value_or(0);
        }

        auto chunk = getChunkForCount(num_rows);
        if (format_filter_info && format_filter_info->need_row_numbers)
            chunk.getChunkInfos().add(std::make_shared<ChunkInfoRowNumbers>(first_row));

        reported_count = true;
        approx_total_rows_to_read = num_rows;
        return chunk;
    }

    initializeIfNeeded();
    /// Unset with min / max from statistics, which reads no rows.
    approx_total_rows_to_read = reader->reader.approx_total_rows_to_read;
    if (reader->reader.min_max_chunk.has_value())
    {
        Chunk chunk = std::move(*reader->reader.min_max_chunk);
        reader->reader.min_max_chunk.reset();
        min_max_from_statistics = true;
        ProfileEvents::increment(ProfileEvents::ParquetReadMinMaxFromStatistics);
        return chunk;
    }

    /// Rows and bytes of the chunks that the deferred `PREWHERE` filtered out entirely, reported with the next chunk.
    size_t skipped_rows_read = 0;
    size_t skipped_bytes_read = 0;
    while (true)
    {
        auto res = reader->read();
        previous_block_missing_values = std::move(res.block_missing_values);
        previous_approx_bytes_read_for_chunk = skipped_bytes_read + res.virtual_bytes_read;
        previous_approx_rows_read_for_chunk = skipped_rows_read + res.virtual_rows_read;
        if (!res.chunk)
        {
            if (offset_indexes_cache_cell)
            {
                metadata_cache->keepOffsetIndexes(*footer_cache_key, offset_indexes_cache_cell, reader->reader.takeReadOffsetIndexes());
                offset_indexes_cache_cell.reset();
            }
            approx_rows_and_bytes_read_after_last_chunk = {previous_approx_rows_read_for_chunk, previous_approx_bytes_read_for_chunk};
            return {};
        }

        if (!applyDeferredPrewhere(res.chunk))
        {
            skipped_rows_read = previous_approx_rows_read_for_chunk;
            skipped_bytes_read = previous_approx_bytes_read_for_chunk;
            continue;
        }

        return std::move(res.chunk);
    }
}

static std::pair<VectorWithMemoryTracking<size_t>, size_t> getMatchedRowGroups(const Parquet::Reader & reader, bool top_k_skip_may_match)
{
    VectorWithMemoryTracking<size_t> matched;
    for (const auto & row_group : reader.row_groups)
    {
        if (!row_group.need_to_process)
            continue;

        /// Unless `top_k_skip_may_match`, a row group skipped by a threshold that also filters rows holds no row of the
        /// result: its whole range of the sort column sorts strictly beyond the threshold, which only tightens. It may have been
        /// skipped only when delivered, after its rows were read and counted in `rows_pass` (see
        /// `ReadManager::read`), and then it never updates `top_k_best_value`, so it must not count as matched.
        if (!top_k_skip_may_match && row_group.skipped_by_top_k.load())
            continue;

        bool produced_rows = false;
        for (const auto & subgroup : row_group.subgroups)
        {
            if (subgroup.filter.rows_pass > 0)
            {
                produced_rows = true;
                break;
            }
        }

        if (produced_rows || (top_k_skip_may_match && row_group.skipped_by_top_k.load()))
            matched.push_back(row_group.row_group_idx);
    }
    return std::make_pair(std::move(matched), reader.file_metadata().row_groups.size());
}

std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> ParquetV3BlockInputFormat::getMatchedBuckets() const
{
    if (!reader || min_max_from_statistics)
        return std::nullopt;
    /// A row group skipped by the threshold may match: a statistics-only threshold never checked it against the
    /// filter, and the strict threshold of a single sort column skips row groups that may hold rows equal to it.
    const auto & top_k = format_filter_info->top_k_filter;
    const bool top_k_skip_may_match = top_k && (!top_k->filter_rows || top_k->single_sort_column);
    return getMatchedRowGroups(reader->reader, top_k_skip_may_match);
}

VectorWithMemoryTracking<std::pair<size_t, Field>> ParquetV3BlockInputFormat::getTopKBestValuesOfBuckets() const
{
    VectorWithMemoryTracking<std::pair<size_t, Field>> res;
    if (!reader)
        return res;
    for (const auto & row_group : reader->reader.row_groups)
    {
        if (!row_group.need_to_process)
            continue;
        if (row_group.skipped_by_top_k.load() && row_group.top_k_sort_column_range)
        {
            const Range & range = *row_group.top_k_sort_column_range;
            const bool ascending = format_filter_info->top_k_filter->threshold_tracker->getDirection() == 1;
            res.emplace_back(row_group.row_group_idx, ascending ? range.left : range.right);
        }
        else if (row_group.top_k_best_value)
            res.emplace_back(row_group.row_group_idx, (*row_group.top_k_best_value)[0]);
    }
    return res;
}

bool ParquetV3BlockInputFormat::isTopKFilterApplied() const
{
    /// The reader installs `__topKFilter` only for a file that stores the sort column.
    return reader && reader->reader.format_filter_info && reader->reader.format_filter_info->top_k_filter
        && reader->reader.format_filter_info->top_k_filter->filter_rows && reader->reader.top_k_column_is_read;
}

bool ParquetV3BlockInputFormat::isJoinRuntimeFilterApplied() const
{
    return reader
        && (reader->reader.row_groups_pruned_by_join_runtime_filter > 0 || reader->reader.pages_pruned_by_join_runtime_filter > 0);
}

static Parquet::RowGroupSelection rowGroupSelectionOf(const ParquetFileBucketInfo * buckets_to_read)
{
    if (!buckets_to_read)
        return std::monostate{};
    if (buckets_to_read->byte_range)
    {
        if (!buckets_to_read->row_group_ids.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Parquet file bucket has both row group ids and a byte range");
        return Parquet::RowGroupByteRange{buckets_to_read->byte_range->first, buckets_to_read->byte_range->second};
    }
    return UnorderedSetWithMemoryTracking<UInt64>(buckets_to_read->row_group_ids.begin(), buckets_to_read->row_group_ids.end());
}

Parquet::RowGroupSelection ParquetV3BlockInputFormat::rowGroupSelection() const
{
    return rowGroupSelectionOf(buckets_to_read.get());
}

void ParquetV3BlockInputFormat::setBucketsToRead(const FileBucketInfoPtr & buckets_to_read_)
{
    if (reader)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Reader already initialized");
    buckets_to_read = std::static_pointer_cast<ParquetFileBucketInfo>(buckets_to_read_);
}

const BlockMissingValues * ParquetV3BlockInputFormat::getMissingValues() const
{
    return &previous_block_missing_values;
}

void ParquetV3BlockInputFormat::onCancel() noexcept
{
    std::lock_guard lock(reader_mutex);
    if (reader)
        reader->cancel();
}

void ParquetV3BlockInputFormat::resetReadBuffer()
{
    {
        /// Background tasks read through a non-owning pointer to the buffers the base class is
        /// about to release, so they have to be stopped first. `reader` stays alive:
        /// getMatchedBuckets() reads row group metadata after the source is exhausted.
        std::lock_guard lock(reader_mutex);
        if (reader)
            reader->shutdownTasks();
        reader_with_footer.reset();
    }
    IInputFormat::resetReadBuffer();
}

void ParquetV3BlockInputFormat::resetParser()
{
    {
        std::lock_guard lock(reader_mutex);
        reader.reset();
        reader_with_footer.reset();
        footer_cache_key.reset();
        footer_cache_cell.reset();
        footer_cache_hit = false;
        shared_file_footer.reset();
        min_max_from_statistics = false;
        metadata_cache_cell.reset();
        metadata_cache_key.reset();
        offset_indexes_cache_cell.reset();
    }
    deferred_prewhere_actions.reset();
    deferred_prewhere_column_name.clear();
    deferred_prewhere_filter_column_position = 0;
    previous_block_missing_values.clear();
    previous_approx_rows_read_for_chunk = 0;
    approx_rows_and_bytes_read_after_last_chunk = {};
    approx_total_rows_to_read.reset();
    IInputFormat::resetParser();
}

ParquetFullyCachedInputFormat::ParquetFullyCachedInputFormat(SharedHeader header_)
    : IInputFormat(std::move(header_), nullptr)
{
}

std::shared_ptr<ParquetFullyCachedInputFormat> ParquetFullyCachedInputFormat::tryCreate(
    SharedHeader header,
    const FormatSettings & format_settings,
    FormatFilterInfoPtr format_filter_info,
    const std::optional<RelativePathWithMetadata> & object_with_metadata,
    const FileBucketInfoPtr & buckets_to_read,
    const NameSet & map_columns_read_by_keys,
    const NameSet & map_columns_read_by_values,
    const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::use_parquet_metadata_cache] || !object_with_metadata)
        return nullptr;
    auto metadata_cache = context->tryGetParquetMetadataCache();
    if (!metadata_cache)
        return nullptr;
    if (AggregateFunctionStatesFromValuesInputFormat::getHeaderToParse(*header, format_settings.aggregate_function_input_format))
        return nullptr;

    if (!format_filter_info)
        format_filter_info = std::make_shared<FormatFilterInfo>();
    const auto * parquet_buckets = static_cast<const ParquetFileBucketInfo *>(buckets_to_read.get());
    if (format_filter_info->need_row_numbers || format_filter_info->rows_to_read || format_filter_info->min_max_from_statistics
        || (parquet_buckets && parquet_buckets->is_split_for_parallel_reading))
        return nullptr;

    const auto cache_key = makeMetadataCacheKey(*object_with_metadata);
    if (!cache_key)
        return nullptr;
    auto cell = metadata_cache->get(*cache_key);
    if (!cell)
        return nullptr;
    const auto columns_cache_options = getColumnsCacheOptions(context, format_settings, object_with_metadata);
    if (!columns_cache_options || !columns_cache_options->enable_reads)
        return nullptr;

    Parquet::ReadOptions read_options = convertReadOptions(format_settings);
    read_options.map_columns_read_by_keys = map_columns_read_by_keys;
    read_options.map_columns_read_by_values = map_columns_read_by_values;
    auto reads_only = std::make_shared<Parquet::ColumnsCacheOptions>(*columns_cache_options);
    reads_only->enable_writes = false;
    read_options.columns_cache = std::move(reads_only);

    auto format = std::make_shared<ParquetFullyCachedInputFormat>(std::move(header));
    const Block & sample = format->getPort().getHeader();
    Parquet::Reader & reader = format->reader;
    try
    {
        format_filter_info->initKeyConditionOnce(sample);
        if (object_with_metadata->metadata->getContentCacheToken())
        {
            format->shared_file_footer = metadata_cache->shareFileFooter(*cache_key, cell);
            reader.setFileFooter(cell->footer, cell->column_chunks, format->shared_file_footer->column_chunks);
        }
        else
            reader.setFileFooter(cell->footer, cell->column_chunks);
        reader.init(read_options, sample, format_filter_info);
        reader.prefilterAndInitRowGroups(rowGroupSelectionOf(parquet_buckets), /*only_by_statistics=*/ true);
        /// The column index is in the file, which is not opened here. A row group that it can leave only a part of
        /// is left to the ordinary reader: it reads the index (or takes it from the metadata cache), and serves the
        /// remaining rows from the columns cache. E.g. a lookup of one value in a sorted column filtered a million
        /// rows of every row group that has the value instead of one page of it.
        if (reader.columnIndexCanPruneRows())
            return nullptr;
        if (!reader.serveFromColumnsCacheOnly())
            return nullptr;
    }
    catch (Exception & e)
    {
        e.addMessage("(in file/uri {})", object_with_metadata->getPath());
        throw;
    }

    metadata_cache->addColumnChunks(*cache_key, cell, reader.getColumnChunks());
    ProfileEvents::increment(ProfileEvents::ParquetMetadataCacheHits);
    ProfileEvents::increment(ProfileEvents::ParquetReadRowGroups, reader.row_groups.size());
    ProfileEvents::increment(ProfileEvents::ParquetPrunedRowGroups, reader.file_metadata().row_groups.size() - reader.row_groups.size());
    ProfileEvents::increment(ProfileEvents::ParquetRuntimeFilterPrunedRowGroups, reader.row_groups_pruned_by_join_runtime_filter);
    return format;
}

Chunk ParquetFullyCachedInputFormat::read()
{
    for (; next_row_group < reader.row_groups.size(); ++next_row_group, next_row_subgroup = 0)
    {
        auto & row_group = reader.row_groups[next_row_group];
        if (next_row_subgroup == 0)
            reader.intersectColumnIndexResultsAndInitSubgroups(row_group);
        while (next_row_subgroup < row_group.subgroups.size())
        {
            auto & row_subgroup = row_group.subgroups[next_row_subgroup];
            ++next_row_subgroup;
            if (row_subgroup.filter.rows_pass == 0)
            {
                row_subgroup.freeStorage();
                continue;
            }
            approx_bytes_read_for_chunk = reader.approxBytesRead(row_group, row_subgroup.filter.rows_total);
            Chunk chunk = reader.formChunk(row_group, row_subgroup);
            row_subgroup.freeStorage();
            return chunk;
        }
        /// The subgroups stay for `getMatchedBuckets`.
        row_group.cached_columns.clear();
    }
    return {};
}

std::optional<size_t> ParquetFullyCachedInputFormat::getApproxTotalRowsToRead() const
{
    return reader.approx_total_rows_to_read;
}

std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> ParquetFullyCachedInputFormat::getMatchedBuckets() const
{
    return getMatchedRowGroups(reader, /*top_k_skip_may_match=*/ false);
}

NativeParquetSchemaReader::NativeParquetSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : ISchemaReader(in_)
    , read_options(convertReadOptions(format_settings_))
{
}

void NativeParquetSchemaReader::initializeIfNeeded()
{
    if (initialized)
        return;
    Parquet::Prefetcher prefetcher;
    prefetcher.init(&in, read_options, /*parser_shared_resources_=*/ nullptr);
    file_footer = Parquet::Reader::readFileFooter(prefetcher, read_options.format.parquet.footer_read_size);
    initialized = true;
}

NamesAndTypesList NativeParquetSchemaReader::readSchema()
{
    initializeIfNeeded();
    Parquet::SchemaConverter schemer(*file_footer, read_options, /*sample_block*/ nullptr);
    schemer.column_mapper = column_mapper.get();
    return schemer.inferSchema();
}

std::optional<size_t> NativeParquetSchemaReader::readNumberOrRows()
{
    initializeIfNeeded();
    return size_t(file_footer->metadata.num_rows);
}

void ParquetFileBucketInfo::serialize(WriteBuffer & buffer, size_t protocol_version) const
{
    if (byte_range.has_value() && protocol_version < DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE)
        throw Exception(
            ErrorCodes::UNKNOWN_PROTOCOL,
            "Byte range buckets of Parquet files are supported since cluster processing protocol version {}, got: {}. "
            "Disable `cluster_table_function_split_by_split_offsets` until all servers of the cluster are upgraded",
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE,
            protocol_version);

    writeVarUInt(row_group_ids.size(), buffer);
    for (auto chunk : row_group_ids)
        writeVarUInt(chunk, buffer);

    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE)
    {
        writeVarUInt(byte_range.has_value() ? 1 : 0, buffer);
        if (byte_range.has_value())
        {
            writeVarUInt(byte_range->first, buffer);
            writeVarUInt(byte_range->second, buffer);
        }
    }
}

void ParquetFileBucketInfo::deserialize(ReadBuffer & buffer, size_t protocol_version)
{
    /// The count comes from the peer, so the list grows as the elements arrive.
    size_t size_chunks = 0;
    readVarUInt(size_chunks, buffer);
    row_group_ids = RowGroupIndices{};
    size_t bucket = 0;
    for (size_t i = 0; i < size_chunks; ++i)
    {
        readVarUInt(bucket, buffer);
        row_group_ids.push_back(bucket);
    }

    byte_range.reset();
    if (protocol_version >= DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_FILE_BUCKET_BYTE_RANGE)
    {
        UInt64 has_range = 0;
        readVarUInt(has_range, buffer);
        if (has_range)
        {
            UInt64 offset = 0;
            UInt64 length = 0;
            readVarUInt(offset, buffer);
            readVarUInt(length, buffer);
            byte_range.emplace(offset, length);
        }
    }
}

String ParquetFileBucketInfo::getIdentifier() const
{
    String result;
    for (auto chunk : row_group_ids)
        result += "_" + std::to_string(chunk);
    if (byte_range.has_value())
        result += "_b" + std::to_string(byte_range->first) + "_" + std::to_string(byte_range->second);
    return result;
}

ParquetFileBucketInfo::ParquetFileBucketInfo(const RowGroupIndices & row_group_ids_)
    : row_group_ids(row_group_ids_)
{
}

ParquetFileBucketInfo::ParquetFileBucketInfo(UInt64 offset, UInt64 length)
    : byte_range(std::make_pair(offset, length))
{
}

std::optional<size_t> ParquetFileBucketInfo::getNumRows() const
{
    if (!file_footer)
        return std::nullopt;
    size_t rows = 0;
    for (size_t row_group : row_group_ids)
        rows += size_t(file_footer->metadata.row_groups.at(row_group).num_rows);
    return rows;
}

std::shared_ptr<FileBucketInfo> ParquetFileBucketInfo::filterByMatchingRowGroups(const RowGroupIndices & matching_row_groups) const
{
    if (byte_range)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot filter a byte range bucket of a Parquet file by row groups");
    if (matching_row_groups.empty())
        return nullptr;
    if (row_group_ids.empty())
        return std::make_shared<ParquetFileBucketInfo>(matching_row_groups);
    UnorderedSetWithMemoryTracking<size_t> matching_set(matching_row_groups.begin(), matching_row_groups.end());
    VectorWithMemoryTracking<size_t> filtered;
    for (size_t rg : row_group_ids)
        if (matching_set.contains(rg))
            filtered.push_back(rg);
    if (filtered.empty())
        return nullptr;
    auto result = std::make_shared<ParquetFileBucketInfo>(std::move(filtered));
    result->file_footer = file_footer;
    result->column_chunks = column_chunks;
    result->is_split_for_parallel_reading = is_split_for_parallel_reading;
    result->keeps_filter_column_statistics = keeps_filter_column_statistics;
    return result;
}

void registerParquetFileBucketInfo(UnorderedMapWithMemoryTracking<String, FileBucketInfoPtr> & instances);
void registerParquetFileBucketInfo(UnorderedMapWithMemoryTracking<String, FileBucketInfoPtr> & instances)
{
    instances.emplace("Parquet", std::make_shared<ParquetFileBucketInfo>());
}

VectorWithMemoryTracking<FileBucketInfoPtr> ParquetBucketSplitter::splitToBuckets(
    size_t bucket_size,
    ReadBuffer & buf,
    const RelativePathWithMetadata & object,
    const FormatSettings & format_settings_,
    const ContextPtr & context)
{
    Parquet::ReadOptions read_options = convertReadOptions(format_settings_);
    Parquet::Prefetcher prefetcher;
    prefetcher.init(&buf, read_options, /*parser_shared_resources_=*/ nullptr);
    auto read_footer = [&] { return Parquet::Reader::readFileFooter(prefetcher, read_options.format.parquet.footer_read_size); };

    ParquetMetadataCachePtr metadata_cache;
    if (context->getSettingsRef()[Setting::use_parquet_metadata_cache])
        metadata_cache = context->tryGetParquetMetadataCache();
    std::optional<ParquetMetadataCacheKey> cache_key;
    if (metadata_cache && object.metadata && object.metadata->getContentCacheToken())
        cache_key = makeMetadataCacheKey(object);

    std::shared_ptr<const Parquet::FileFooter> footer;
    if (cache_key)
        footer = metadata_cache->getOrSetMetadata(*cache_key, read_footer).first->footer;
    else
        footer = read_footer();
    VectorWithMemoryTracking<size_t> bucket_sizes;
    for (const auto & row_group : footer->metadata.row_groups)
        bucket_sizes.push_back(size_t(row_group.total_byte_size));

    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> buckets;
    size_t current_weight = 0;
    for (size_t i = 0; i < bucket_sizes.size(); ++i)
    {
        if (current_weight + bucket_sizes[i] <= bucket_size)
        {
            if (buckets.empty())
                buckets.emplace_back();
            buckets.back().push_back(i);
            current_weight += bucket_sizes[i];
        }
        else
        {
            current_weight = 0;
            buckets.push_back({});
            buckets.back().push_back(i);
            current_weight += bucket_sizes[i];
        }
    }

    VectorWithMemoryTracking<FileBucketInfoPtr> result;
    for (const auto & bucket : buckets)
    {
        result.push_back(std::make_shared<ParquetFileBucketInfo>(bucket));
    }
    return result;
}

VectorWithMemoryTracking<FileBucketInfoPtr> ParquetBucketSplitter::splitForParallelReading(
    size_t max_buckets,
    ReadBuffer & buf,
    const FormatSettings & format_settings_,
    const std::optional<RelativePathWithMetadata> & object_with_metadata,
    const ContextPtr & context)
{
    /// Each bucket is read by its own reader, and they deliver rows in no particular order.
    if (max_buckets < 2 || format_settings_.parquet.preserve_order)
        return {};

    /// Without seeks, every reader would read the whole file into its own buffer.
    if (!format_settings_.seekable_read)
        return {};

    Parquet::ReadOptions read_options = convertReadOptions(format_settings_);
    Parquet::Prefetcher prefetcher;
    prefetcher.init(&buf, read_options, /*parser_shared_resources_=*/ nullptr);
    std::shared_ptr<const Parquet::FileFooter> footer;
    auto column_chunks = std::make_shared<Parquet::SharedFileColumnChunks>();
    /// Like the input format, uses the cache only if it's enabled. Otherwise, the footer parsed here is
    /// still shared by the readers of all buckets.
    ParquetMetadataCachePtr metadata_cache;
    if (context->getSettingsRef()[Setting::use_parquet_metadata_cache])
        metadata_cache = context->tryGetParquetMetadataCache();
    std::optional<ParquetMetadataCacheKey> cache_key;
    if (metadata_cache && object_with_metadata.has_value())
        cache_key = makeMetadataCacheKey(*object_with_metadata);
    if (cache_key)
    {
        auto cell = metadata_cache->getOrSetMetadata(
            *cache_key, [&] { return Parquet::Reader::readFileFooter(prefetcher, read_options.format.parquet.footer_read_size); }).first;
        footer = cell->footer;
    }
    else
    {
        footer = Parquet::Reader::readFileFooter(prefetcher, read_options.format.parquet.footer_read_size);
    }
    const auto & metadata = footer->metadata;

    VectorWithMemoryTracking<size_t> row_groups;
    for (size_t i = 0; i < metadata.row_groups.size(); ++i)
        if (metadata.row_groups[i].num_rows > 0)
            row_groups.push_back(i);

    size_t num_buckets = std::min(max_buckets, row_groups.size());
    if (num_buckets < 2)
        return {};

    /// Interleave the row groups between the buckets, rather than giving each bucket a contiguous
    /// range: rows with similar values tend to be close to each other in the file, so the row groups
    /// that survive filtering by min/max statistics, or that contain most of the rows passing the
    /// filter, are spread across all readers instead of falling to one of them.
    VectorWithMemoryTracking<std::shared_ptr<ParquetFileBucketInfo>> buckets(num_buckets);
    for (auto & bucket : buckets)
    {
        bucket = std::make_shared<ParquetFileBucketInfo>();
        bucket->file_footer = footer;
        bucket->column_chunks = column_chunks;
        bucket->is_split_for_parallel_reading = true;
        bucket->row_group_ids.reserve(row_groups.size() / num_buckets + 1);
    }
    VectorWithMemoryTracking<double> bucket_rows(num_buckets);
    VectorWithMemoryTracking<double> bucket_bytes(num_buckets);
    double total_rows = 0;
    double total_bytes = 0;
    for (size_t i = 0; i < row_groups.size(); ++i)
    {
        const auto & row_group = metadata.row_groups[row_groups[i]];
        const double rows = static_cast<double>(row_group.num_rows);
        const double bytes = static_cast<double>(std::max<Int64>(row_group.total_byte_size, 0));
        buckets[i % num_buckets]->row_group_ids.push_back(row_groups[i]);
        bucket_rows[i % num_buckets] += rows;
        bucket_bytes[i % num_buckets] += bytes;
        total_rows += rows;
        total_bytes += bytes;
    }

    VectorWithMemoryTracking<double> bucket_sizes(num_buckets);
    for (size_t b = 0; b < num_buckets; ++b)
        bucket_sizes[b] = std::max(bucket_rows[b] / total_rows, total_bytes > 0 ? bucket_bytes[b] / total_bytes : 0.0);
    VectorWithMemoryTracking<size_t> order(num_buckets);
    iota(order.data(), order.size(), size_t{0});
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) { return bucket_sizes[a] > bucket_sizes[b]; });

    VectorWithMemoryTracking<FileBucketInfoPtr> result;
    result.reserve(num_buckets);
    for (size_t b : order)
        result.push_back(buckets[b]);
    buckets[order.front()]->keeps_filter_column_statistics = true;
    return result;
}

VectorWithMemoryTracking<FileBucketInfoPtr> ParquetBucketSplitter::splitByByteRanges(size_t bucket_size, size_t file_size, const VectorWithMemoryTracking<UInt64> & split_offsets_)
{
    VectorWithMemoryTracking<UInt64> split_offsets = split_offsets_;
    std::sort(split_offsets.begin(), split_offsets.end());
    split_offsets.erase(std::unique(split_offsets.begin(), split_offsets.end()), split_offsets.end());
    if (file_size == 0 || split_offsets.empty() || split_offsets.back() >= file_size)
        return {};

    VectorWithMemoryTracking<FileBucketInfoPtr> result;
    UInt64 bucket_begin = 0;
    for (size_t i = 1; i < split_offsets.size(); ++i)
    {
        const UInt64 row_group_end = i + 1 < split_offsets.size() ? split_offsets[i + 1] : file_size;
        if (row_group_end - bucket_begin > bucket_size)
        {
            result.push_back(std::make_shared<ParquetFileBucketInfo>(bucket_begin, split_offsets[i] - bucket_begin));
            bucket_begin = split_offsets[i];
        }
    }
    result.push_back(std::make_shared<ParquetFileBucketInfo>(bucket_begin, std::numeric_limits<UInt64>::max() - bucket_begin));
    return result;
}

void registerInputFormatParquet(FormatFactory & factory);
void registerInputFormatParquet(FormatFactory & factory)
{
    factory.registerFileBucketInfo(
        "Parquet",
        []
        {
            return std::make_shared<ParquetFileBucketInfo>();
        }
    );
    factory.registerRandomAccessInputFormatWithMetadata(
        "Parquet",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings & read_settings,
           bool is_remote_fs,
           FormatParserSharedResourcesPtr parser_shared_resources,
           FormatFilterInfoPtr format_filter_info,
           const std::optional<RelativePathWithMetadata> & object_with_metadata,
           const ContextPtr & context) -> InputFormatPtr
        {
            size_t min_bytes_for_seek
                = is_remote_fs ? read_settings.remote_fs_settings.min_bytes_for_seek : settings.parquet.local_read_min_bytes_for_seek;
            /// `tryGet` keeps the metadata-aware creator usable from contexts that don't
            /// initialise the cache (e.g. the client side of `INSERT ... FROM INFILE`).
            /// In such contexts we just don't memoise the footer — the format itself works
            /// correctly with a null cache.
            ParquetMetadataCachePtr metadata_cache;
            if (context->getSettingsRef()[Setting::use_parquet_metadata_cache])
                metadata_cache = context->tryGetParquetMetadataCache();
            auto format = std::make_shared<ParquetV3BlockInputFormat>(
                buf,
                std::make_shared<const Block>(sample),
                settings,
                std::move(parser_shared_resources),
                std::move(format_filter_info),
                min_bytes_for_seek,
                metadata_cache,
                object_with_metadata,
                is_remote_fs
            );
            format->setColumnsCacheOptions(getColumnsCacheOptions(context, settings, object_with_metadata));
            return format;
        });
    factory.registerRandomAccessInputFormat(
        "Parquet",
        [](ReadBuffer & buf,
        const Block & sample,
        const FormatSettings & settings,
        const ReadSettings & read_settings,
        bool is_remote_fs,
        FormatParserSharedResourcesPtr parser_shared_resources,
        FormatFilterInfoPtr format_filter_info) -> InputFormatPtr
    {
        size_t min_bytes_for_seek
            = is_remote_fs ? read_settings.remote_fs_settings.min_bytes_for_seek : settings.parquet.local_read_min_bytes_for_seek;
        return std::make_shared<ParquetV3BlockInputFormat>(
            buf,
            std::make_shared<const Block>(sample),
            settings,
            std::move(parser_shared_resources),
            std::move(format_filter_info),
            min_bytes_for_seek,
            nullptr,
            std::nullopt,
            is_remote_fs
        );
    }, /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("Parquet");
    factory.registerPrewhereSupportChecker("Parquet", [](const FormatSettings &)
    {
        return true;
    });

    factory.setDocumentation("Parquet", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[Apache Parquet](https://parquet.apache.org/) is a columnar storage format widespread in the Hadoop ecosystem. ClickHouse supports read and write operations for this format.

## Data types matching {#data-types-matching-parquet}

The table below shows how Parquet data types match ClickHouse [data types](/reference/data-types/index).

| Parquet type (logical, converted, or physical) | ClickHouse data type |
|------------------------------------------------|----------------------|
| `BOOLEAN` | [Bool](/reference/data-types/boolean) |
| `UINT_8` | [UInt8](/reference/data-types/int-uint) |
| `INT_8` | [Int8](/reference/data-types/int-uint) |
| `UINT_16` | [UInt16](/reference/data-types/int-uint) |
| `INT_16` | [Int16](/reference/data-types/int-uint)/[Enum16](/reference/data-types/enum) |
| `UINT_32` | [UInt32](/reference/data-types/int-uint) |
| `INT_32` | [Int32](/reference/data-types/int-uint) |
| `UINT_64` | [UInt64](/reference/data-types/int-uint) |
| `INT_64` | [Int64](/reference/data-types/int-uint) |
| `DATE` | [Date32](/reference/data-types/date) |
| `TIMESTAMP` | [DateTime64](/reference/data-types/datetime64) |
| `TIME` | [Time64](/reference/data-types/time64) |
| `FLOAT` | [Float32](/reference/data-types/float) |
| `DOUBLE` | [Float64](/reference/data-types/float) |
| `INT96` | [DateTime64(9, 'UTC')](/reference/data-types/datetime64) |
| `BYTE_ARRAY`, `UTF8`, `ENUM`, `BSON` | [String](/reference/data-types/string) |
| `JSON` | [JSON](/reference/data-types/newjson) |
| `VARIANT` | [Dynamic](/reference/data-types/dynamic); ClickHouse type-hint metadata can preserve [JSON](/reference/data-types/newjson) for files written from `JSON`; can also be read into [JSON](/reference/data-types/newjson) or [String](/reference/data-types/string) |
| `FIXED_LEN_BYTE_ARRAY` | [FixedString](/reference/data-types/fixedstring) |
| `DECIMAL` | [Decimal](/reference/data-types/decimal) |
| `LIST` | [Array](/reference/data-types/array) |
| `MAP` | [Map](/reference/data-types/map) |
| struct | [Tuple](/reference/data-types/tuple) |
| `FLOAT16` | [Float32](/reference/data-types/float) |
| `UUID` | [FixedString(16)](/reference/data-types/fixedstring) |
| `INTERVAL` | [FixedString(12)](/reference/data-types/fixedstring) |
| `Point` (GeoParquet) | [Point](/reference/data-types/geo#point) |
| `MultiPoint` (GeoParquet) | [MultiPoint](/reference/data-types/geo#multipoint) |
| `LineString` (GeoParquet) | [LineString](/reference/data-types/geo#linestring) |
| `Polygon` (GeoParquet) | [Polygon](/reference/data-types/geo#polygon) |
| `MultiLineString` (GeoParquet) | [MultiLineString](/reference/data-types/geo#multilinestring) |
| `MultiPolygon` (GeoParquet) | [MultiPolygon](/reference/data-types/geo#multipolygon) |
| `GeometryCollection` (GeoParquet) | [GeometryCollection](/reference/data-types/geo#geometrycollection) |
| mixed/unknown geometry (GeoParquet) | [Geometry](/reference/data-types/geo#geometry) |
| `GEOMETRY`, `GEOGRAPHY` | [Point](/reference/data-types/geo#point), [MultiPoint](/reference/data-types/geo#multipoint), [LineString](/reference/data-types/geo#linestring), [Polygon](/reference/data-types/geo#polygon), [MultiLineString](/reference/data-types/geo#multilinestring), [MultiPolygon](/reference/data-types/geo#multipolygon), [GeometryCollection](/reference/data-types/geo#geometrycollection) or [Geometry](/reference/data-types/geo#geometry), see [Geo types](#geo-types) |
| `FILE` | [Tuple](/reference/data-types/tuple) of `Nullable` fields, see [below](#file-type) |

When writing Parquet file, data types that don't have a matching Parquet type are converted to the nearest available type:

| ClickHouse data type | Parquet type |
|----------------------|--------------|
| [IPv4](/reference/data-types/ipv4) | `UINT_32` |
| [IPv6](/reference/data-types/ipv6) | `FIXED_LEN_BYTE_ARRAY` (16 bytes) |
| [Date](/reference/data-types/date) (16 bits) | `DATE` (32 bits) |
| [DateTime](/reference/data-types/datetime) (32 bits, seconds) | `TIMESTAMP` (64 bits, milliseconds) |
| [Int128/UInt128/Int256/UInt256](/reference/data-types/int-uint) | `FIXED_LEN_BYTE_ARRAY` (16/32 bytes, little-endian) |
| [Int512/UInt512](/reference/data-types/int-uint) | `FIXED_LEN_BYTE_ARRAY` (64 bytes, little-endian) |
| [Point](/reference/data-types/geo#point) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [MultiPoint](/reference/data-types/geo#multipoint) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [LineString](/reference/data-types/geo#linestring) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [Polygon](/reference/data-types/geo#polygon) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [MultiLineString](/reference/data-types/geo#multilinestring) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [MultiPolygon](/reference/data-types/geo#multipolygon) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [GeometryCollection](/reference/data-types/geo#geometrycollection) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |
| [Geometry](/reference/data-types/geo#geometry) | `BYTE_ARRAY` (WKB) + GeoParquet metadata, or `GEOMETRY` with `output_format_parquet_geometry_logical_type` |

Arrays can be nested and can have a value of `Nullable` type as an argument. `Tuple` and `Map` types can also be nested.

### Wide integers {#wide-integers}

By default, ClickHouse writes `Int128`, `UInt128`, `Int256`, and `UInt256` as unannotated `FIXED_LEN_BYTE_ARRAY(16/32)` values in little-endian order. This legacy representation remains the default so files can be read by older ClickHouse versions.

Set `output_format_parquet_wide_integer_as_decimal = 1` to use the standard Parquet `DECIMAL` representation instead:

| ClickHouse type | Parquet logical type | Physical type | Value encoding |
|-----------------|----------------------|---------------|----------------|
| `UInt128` | `DECIMAL(39, 0)` | `FIXED_LEN_BYTE_ARRAY(17)` | A zero sign byte followed by the 16-byte unsigned value in big-endian order |
| `UInt256` | `DECIMAL(78, 0)` | `FIXED_LEN_BYTE_ARRAY(33)` | A zero sign byte followed by the 32-byte unsigned value in big-endian order |
| `Int128` | `DECIMAL(39, 0)` | `FIXED_LEN_BYTE_ARRAY(17)` | The 16-byte two's-complement value in big-endian order, sign-extended to 17 bytes |
| `Int256` | `DECIMAL(77, 0)` | `FIXED_LEN_BYTE_ARRAY(33)` | The 32-byte two's-complement value in big-endian order, sign-extended to 33 bytes |

The decimal representation provides numeric ordering for standard Parquet column-chunk statistics and page indexes, which lets ClickHouse use row-group and page min/max pruning. ClickHouse reads both encodings. For decimal precision 39, schema inference returns `Decimal(39, 0)`, backed by `Decimal256`; specify an explicit `Int128` or `UInt128` structure to recover a wide-integer type. For decimal precision 77 or 78, schema inference returns `Decimal(77, 0)` or `Decimal(78, 0)`, backed by `Decimal512`; specify an explicit `Int256` or `UInt256` structure to recover a wide-integer type. With an explicit wide-integer structure, ClickHouse accepts standard decimal values stored as either `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` of any valid width, and range-checks every value after removing sign extension.

`Int512` and `UInt512` are always written as unannotated `FIXED_LEN_BYTE_ARRAY(64)` values in little-endian order, whatever the setting is: their values need 154 or 155 decimal digits, more than a ClickHouse `Decimal` holds. Reading them back requires an explicit `Int512` or `UInt512` structure.

Some Parquet clients support decimal precision only up to 38, while Arrow's high-level decimal types support precision only up to 76. Such clients can reject the precision-77/78 representation even though its schema and 33-byte physical width conform to Parquet. Keep the setting disabled when files must be read by older ClickHouse versions or clients with smaller decimal limits.

Data types of ClickHouse table columns can differ from the corresponding fields of the Parquet data inserted. When inserting data, ClickHouse interprets data types according to the table above and then [casts](/reference/functions/regular-functions/type-conversion-functions#CAST) the data to that data type which is set for the ClickHouse table column. E.g. a `UINT_32` Parquet column can be read into an [IPv4](/reference/data-types/ipv4) ClickHouse column.

For some Parquet types there's no closely matching ClickHouse type. We read them as follows:
* `TIMESTAMP` with `isAdjustedToUTC=false` is a local wall-clock time (year, month, day, hour, minute, second and subsecond fields in a local timezone, regardless of what specific time zone is considered local), same as SQL `TIMESTAMP WITHOUT TIME ZONE`. ClickHouse reads it as if it were a UTC timestamp instead. E.g. `2025-09-29 18:42:13.000` (representing a reading of a local wall clock) becomes `2025-09-29 18:42:13.000` (`DateTime64(3, 'UTC')` representing a point in time). If converted to String, it shows the correct year, month, day, hour, minute, second and subsecond, which can then be interpreted as being in some local timezone instead of UTC. Counterintuitively, changing the type from `DateTime64(3, 'UTC')` to `DateTime64(3)` would not help as both types represent a point in time rather than a clock reading, but `DateTime64(3)` would incorrectly be formatted using local timezone.
* `INTERVAL` is currently read as `FixedString(12)` with raw binary representation of the time interval, as encoded in Parquet file.

## Parquet `VARIANT` {#parquet-variant}

ClickHouse can read and write Parquet columns annotated with the `VARIANT` logical type.

Spark 4.0 writes variant columns without this annotation, so a group with just a `metadata` and a `value` field of type `BYTE_ARRAY` is also read as a variant (into `Dynamic`, or into `JSON` if that type is requested). This can be disabled with the setting `input_format_parquet_detect_variant_by_structure`, then such a group is read as a `Tuple` of the two raw fields, as before; requesting the `Dynamic` or `JSON` type for the column explicitly reads it as a variant regardless of the setting. Shredded variants (with a `typed_value` field) are only supported when the group is annotated with the `VARIANT` logical type.

Parquet `VARIANT` is not the same thing as the ClickHouse [`Variant(T1, T2, ...)`](/reference/data-types/variant) data type. Parquet `VARIANT` is meant for semi-structured JSON-like data, while ClickHouse `Variant(T1, T2, ...)` is for values that can have one of several pre-defined types.

### Schema inference {#parquet-variant-schema-inference}

When schema inference is used and the file has no ClickHouse type-hint metadata, a Parquet `VARIANT` column is inferred as [`Dynamic`](/reference/data-types/dynamic), not [`JSON`](/reference/data-types/newjson), because a variant value is not necessarily an object.

Files written by ClickHouse can store `ClickHouse.variant_type_hints` metadata. This metadata preserves whether a Parquet `VARIANT` column came from `Dynamic`, `JSON`, or a full `JSON(...)` type with declared paths and settings.

You can also read the same column into:

* [`JSON`](/reference/data-types/newjson) or `Nullable(JSON)` if you want structured JSON output.
* [`String`](/reference/data-types/string) or `Nullable(String)` if you want the JSON representation as text.
* An ordinary [`Variant`](/reference/data-types/variant) type. Each value goes to the member that values of its variant type are written from (for example, `UInt8` for `int16`, `Date` for `date`, `Decimal(5, 2)` for `decimal4`, an `Array` for an array) and is converted to the member type; a value that matches no member throws an exception. When several members are written the same way, their values are all read into the member of exactly the type they are read as, so the member of a value can change on a round trip: in `Variant(UInt32, Int64)` both members are written as `int64`, and a `UInt32` value is read back as an `Int64` value.

Accessing `Dynamic` or `JSON` subcolumns read from Parquet `VARIANT` through subqueries currently requires `enable_analyzer = 1`.

### Scope of the read optimizations {#parquet-variant-read-optimization-scope}

Reading a subcolumn of a Parquet `VARIANT` column always returns the same values, but only some shapes are read directly from the shredded columns:

* Paths declared in the requested type, such as `a` in `JSON(a UInt64)`, are read directly: only the corresponding `typed_value` (and the residual `value`, when it can contribute) is decoded.
* Plain dynamic paths (`json.a` on a `json JSON` column) and `Dynamic` type-subcolumns (`d.String` on a `d Dynamic` column) are not pushed into the reader: the whole `VARIANT` column is decoded and the subcolumn is extracted afterwards.
* `PREWHERE` on a `VARIANT` subcolumn still prunes row groups and pages (through the usual min/max, bloom filter and dictionary filters), but the filter itself is applied after the chunk is materialized, so it does not perform late materialization of the projected columns within the surviving row groups.

### Writing `Dynamic`, `Variant` and `JSON` {#parquet-variant-writing-dynamic-and-json}

ClickHouse writes:

* [`Dynamic`](/reference/data-types/dynamic) columns as Parquet `VARIANT`.
* [`Variant(...)`](/reference/data-types/variant) columns (but not `Geometry`) as Parquet `VARIANT`. Reading the file back yields `Dynamic` by default (Parquet `VARIANT` carries no closed type set); an explicit `Variant(...)` type hint reads it back as `Variant` (see above).
* [`JSON`](/reference/data-types/newjson) columns as Parquet `JSON` by default.
* [`JSON`](/reference/data-types/newjson) columns as Parquet `VARIANT` if `output_format_parquet_json_as_variant = 1`.

This includes such columns nested in `Array`, `Map` and `Tuple`. A `Variant` can be written only if reading it back restores its values: its members are scalar types, `JSON` or arrays of them, and every group of members written the same way has such a member, otherwise an exception is thrown. For example, `Variant(UInt32, UInt64)` (both are read as `Int64`), `Variant(Array(UInt8), Array(Int64))` (all arrays are read as `Array(Dynamic)`) and `Variant(Map(String, Int64), String)` cannot be written, use `Dynamic` instead.

A `NULL` is written as a null of the whole group, except for a map key, which must be present and gets the variant `null` instead. `JSON` values are written as variant objects: with the setting `json_type_escape_dots_in_keys` enabled, the escaped dots in keys are restored on write and escaped again on read, so a key containing a dot is distinct from a nested path. The nesting depth of the written objects is limited by the setting `max_parser_depth` (`0` means no limit). Strings that are not valid UTF-8 are written as variant `binary` values. Object keys must be valid UTF-8, otherwise an exception is thrown.

When writing Parquet `VARIANT`, ClickHouse uses the Parquet `VARIANT` wrapper with `metadata` and `value` fields, and adds a `typed_value` field when it can shred stable structure out of the payload. This keeps the file compatible with readers that understand Parquet `VARIANT` while still preserving mixed or ambiguous values in the residual `value` field.

Values kept in the residual `value` field use the closest Parquet `VARIANT` primitive. `VARIANT` has a single time-of-day primitive with microsecond precision, so a `Time64` value with a scale above 6 is stored as a `DECIMAL` (seconds with the value's own scale) instead of being truncated; it reads back as `Decimal(18, scale)`, or as `Time64` when the requested type declares it.

### `max_dynamic_paths` interaction {#parquet-variant-max-dynamic-paths}

If `output_format_parquet_json_as_variant = 1`, the `JSON(max_dynamic_paths=N, ...)` type parameter affects how much of the `JSON` structure is shredded into `typed_value`:

* Explicit typed paths declared in the `JSON(...)` type are always preserved in the shredded schema.
* Up to `N` additional inferred dynamic paths are selected for shredding.
* Remaining paths are kept in the residual `value` payload, so no data is lost.

The inferred dynamic paths are chosen by frequency in the written data, with path name used as a deterministic tie-breaker.

This is especially useful for semi-structured data:

* `JSON` objects can be written as Parquet `VARIANT` when `output_format_parquet_json_as_variant = 1`, and later read back as `JSON`, `Dynamic`, or `String`.
* `Dynamic` values with mixed scalars, arrays, tuples, and nested objects are preserved.
* Empty objects and arrays are preserved when reading through the native Parquet reader.

Example:

```sql
SET output_format_parquet_json_as_variant = 1;

INSERT INTO FUNCTION file('data.parquet', Parquet)
SELECT
    1 AS id,
    CAST('{"a":1,"c":["x",2],"extra":"keep"}' AS JSON) AS var;

SELECT id, toJSONString(var)
FROM file('data.parquet', Parquet, 'id UInt64, var JSON')
ORDER BY id;
```

### Array paths and shredding {#parquet-variant-array-shredding}

A path that is shredded as an array writes its `typed_value` as a Parquet `LIST`. ClickHouse cannot mark
such a `LIST` as absent for an individual row, and a row holding a non-array value in an array-shredded
path would have to be written with the value in the residual `value` field next to an empty
`typed_value` array, which other Parquet `VARIANT` readers cannot distinguish from a genuinely empty
array. ClickHouse therefore never writes that shape: the shredded layout is chosen over the whole file,
and a path is shredded as an array only when every value of that path (including the elements of nested
arrays) is an array. A path with mixed array and non-array values (for example `{"a":[1]}`, `{"a":[2]}`,
`{"a":42}` written into the same column) stays entirely in the residual `value` field, so the file is
readable by any Parquet `VARIANT` reader, at the cost of not being able to read that path directly from
a shredded column.

## File references {#file-type}

A group annotated with the Parquet [`FILE`](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#file) logical type represents a reference to a range of bytes, stored inline or in an external file. It is read as a named `Tuple` of the fields present in the file, each of them `Nullable`: `uri`, `content_type` and `checksum` as `Nullable(String)`, `offset` and `size` as `Nullable(Int64)`, and `inline` as `Nullable(String)` with raw bytes. A `null` file reference is read as a tuple with all elements `NULL`. As for any `Tuple`, a subset of the fields can be read by requesting a `Tuple` with fewer elements, or individual fields as subcolumns, such as `file.uri`. The schema of the group is validated: it must contain only these fields, all `OPTIONAL`, with the types defined by the specification, otherwise an exception is thrown. The values are not validated: a value that does not form a valid reference (for example, `offset` without `uri`) is returned as stored. ClickHouse does not resolve the references, that is, it does not read the external files.

On write, such a `Tuple` (with element names being a non-empty subset of the `FILE` fields, integer `offset` and `size`, and `String` or `FixedString` other elements) is written as a `FILE`-annotated group if the setting [`output_format_parquet_write_file_logical_type`](/reference/settings/formats/output-format#output_format_parquet_write_file_logical_type) is enabled. Otherwise it is written as an ordinary group.

## Geo types (GeoParquet) {#geo-types}

ClickHouse supports reading and writing geometry columns according to the [GeoParquet](https://geoparquet.org/) specification and the Parquet [`GEOMETRY` and `GEOGRAPHY` logical types](https://github.com/apache/parquet-format/blob/master/Geospatial.md). Geometry columns are stored as `BYTE_ARRAY` payloads encoded in [WKB](https://libgeos.org/specifications/wkb/) (or WKT on read for GeoParquet). On read, the native (GeoArrow) encodings of GeoParquet 1.1 (`point`, `linestring`, `polygon`, `multipoint`, `multilinestring` and `multipolygon`), which store the coordinates in nested lists of `struct<x: double, y: double>`, are also supported. GeoParquet uses a JSON `geo` key in the file-level Parquet metadata describing each geometry column's encoding, geometry type and CRS, while the logical types annotate the column itself, and the column chunk metadata contains `GeospatialStatistics` (a bounding box and the list of geometry types) instead of min/max statistics. A file can have both.

### Read behavior {#read}

On read, geometry columns are mapped to the corresponding ClickHouse [geo data types](/reference/data-types/geo):
* A column declared as `Point`, `MultiPoint`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon` or `GeometryCollection` is read into the matching ClickHouse geo type.
* A column with a native (GeoArrow) encoding is read into the geo type that matches the encoding, e.g. `polygon` into `Polygon`. A NULL geometry is read as the default value of the type (an empty array or the point `(0, 0)`), the same as for WKB.
* A column with multiple or unknown geometry types is read into the [`Geometry`](/reference/data-types/geo#geometry) type, which is a `Variant` over all supported geo types.
* A geometry collection is read into the [`GeometryCollection`](/reference/data-types/geo#geometrycollection) type, or into the `GeometryCollection` alternative of `Geometry`. Its members keep their order, and the members of a collection nested in it are read as the members of the outer collection, because a `GeometryCollection` cannot contain another one.
* For a column with the `GEOMETRY` or `GEOGRAPHY` logical type, the geometry type is taken from the GeoParquet metadata if the file has it. Otherwise, if the `GeospatialStatistics` of all column chunks list the same single 2D geometry type, the column is read into the matching geo type, and into `Geometry` otherwise. If a geo type is requested explicitly, the values are decoded directly into that type.
* ClickHouse has no separate type for geography, so `GEOGRAPHY` columns are read into the same geo types as `GEOMETRY` (the coordinates are longitude and latitude), and the edge interpolation algorithm (the `algorithm` parameter) is not represented. The CRS (the `crs` parameter, `OGC:CRS84` by default) is not represented either. Geometries with Z or M coordinates are not supported.
* The sort order of the `GEOMETRY` and `GEOGRAPHY` logical types is undefined, so min/max statistics and the column index of such columns are ignored. With [`input_format_parquet_spatial_filter_push_down`](/reference/settings/formats/input-format#input_format_parquet_spatial_filter_push_down), the bounding box from `GeospatialStatistics` is used to skip row groups.
* If the requested column type is `String`, the GeoParquet metadata and the logical type are ignored and the raw encoded geometry payload is returned as-is — WKB or WKT bytes, matching whichever encoding the GeoParquet column declares. This is also true if the setting [`input_format_parquet_allow_geoparquet_parser`](/reference/settings/formats/input-format#input_format_parquet_allow_geoparquet_parser) is set to `0` and no geo type is requested explicitly.

### Write behavior {#write}

On write, top-level columns of type `Point`, `MultiPoint`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon` or `GeometryCollection` are encoded as `BYTE_ARRAY` (WKB) and described by GeoParquet `geo` JSON metadata in the Parquet file footer. A top-level [`Geometry`](/reference/data-types/geo#geometry) `Variant` is also written as WKB `BYTE_ARRAY` (its sub-values are converted to WKB and stored as a `Nullable(String)` column). By default, its `geo` metadata contains an empty list of geometry types, so it is read back as `Geometry`, including when the column contains mixed geometry types. These WKB columns have no `STRING` annotation and use min/max statistics by default.

With [`output_format_parquet_geometry_logical_type`](/reference/settings/formats/output-format#output_format_parquet_geometry_logical_type) enabled, these columns additionally carry the `GEOMETRY` logical type with the default CRS (`OGC:CRS84`). Their column chunk metadata then contains `GeospatialStatistics` (bounding box and geometry types) instead of min/max statistics, and no column index is written, as required by the specification. This setting is disabled by default because readers that do not know the logical type (e.g. Arrow C++ and `pyarrow` before version 20) cannot open the whole file.

Other geo-related types, such as [`Ring`](/reference/data-types/geo#ring), are written using their native underlying representation without GeoParquet metadata. Setting [`output_format_parquet_geometadata`](/reference/settings/formats/output-format#output_format_parquet_geometadata) to `0` disables WKB encoding and GeoParquet metadata for supported geo types, which are then written using their native underlying representation (`Point` as `Tuple(Float64, Float64)`, `LineString` as `Array(Point)`, `Polygon` as `Array(Array(Point))`, etc.).

Geometry columns must appear at the root of the schema or nested inside `Tuple` (`struct`); nesting them inside `Array` or `Map` is not supported. `Nullable` is not supported for geo columns either.

## Example usage {#example-usage}

### Inserting data {#inserting-data}

Using a Parquet file with the following data, named as `football.parquet`:

```text
    ┌───────date─┬─season─┬─home_team─────────────┬─away_team───────────┬─home_team_goals─┬─away_team_goals─┐
 1. │ 2022-04-30 │   2021 │ Sutton United         │ Bradford City       │               1 │               4 │
 2. │ 2022-04-30 │   2021 │ Swindon Town          │ Barrow              │               2 │               1 │
 3. │ 2022-04-30 │   2021 │ Tranmere Rovers       │ Oldham Athletic     │               2 │               0 │
 4. │ 2022-05-02 │   2021 │ Port Vale             │ Newport County      │               1 │               2 │
 5. │ 2022-05-02 │   2021 │ Salford City          │ Mansfield Town      │               2 │               2 │
 6. │ 2022-05-07 │   2021 │ Barrow                │ Northampton Town    │               1 │               3 │
 7. │ 2022-05-07 │   2021 │ Bradford City         │ Carlisle United     │               2 │               0 │
 8. │ 2022-05-07 │   2021 │ Bristol Rovers        │ Scunthorpe United   │               7 │               0 │
 9. │ 2022-05-07 │   2021 │ Exeter City           │ Port Vale           │               0 │               1 │
10. │ 2022-05-07 │   2021 │ Harrogate Town A.F.C. │ Sutton United       │               0 │               2 │
11. │ 2022-05-07 │   2021 │ Hartlepool United     │ Colchester United   │               0 │               2 │
12. │ 2022-05-07 │   2021 │ Leyton Orient         │ Tranmere Rovers     │               0 │               1 │
13. │ 2022-05-07 │   2021 │ Mansfield Town        │ Forest Green Rovers │               2 │               2 │
14. │ 2022-05-07 │   2021 │ Newport County        │ Rochdale            │               0 │               2 │
15. │ 2022-05-07 │   2021 │ Oldham Athletic       │ Crawley Town        │               3 │               3 │
16. │ 2022-05-07 │   2021 │ Stevenage Borough     │ Salford City        │               4 │               2 │
17. │ 2022-05-07 │   2021 │ Walsall               │ Swindon Town        │               0 │               3 │
    └────────────┴────────┴───────────────────────┴─────────────────────┴─────────────────┴─────────────────┘
```

Insert the data:

```sql
INSERT INTO football FROM INFILE 'football.parquet' FORMAT Parquet;
```

### Reading data {#reading-data}

Read data using the `Parquet` format:

```sql
SELECT *
FROM football
INTO OUTFILE 'football.parquet'
FORMAT Parquet
```

<Tip>
Parquet is a binary format that does not display in a human-readable form on the terminal. Use the `INTO OUTFILE` to output Parquet files.
</Tip>

To exchange data with Hadoop, you can use the [`HDFS table engine`](/reference/engines/table-engines/integrations/hdfs).

## Format settings {#format-settings}

| Setting                                                                        | Description                                                                                                                                                                                                                       | Default     |
|--------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| `input_format_parquet_case_insensitive_column_matching`                        | Ignore case when matching Parquet columns with CH columns.                                                                                                                                                                          | `0`         |
| `input_format_parquet_preserve_order`                                          | Avoid reordering rows when reading from Parquet files. Usually makes it much slower.                                                                                                                                              | `0`         |
| `input_format_parquet_filter_push_down`                                        | When reading Parquet files, skip whole row groups based on the WHERE/PREWHERE expressions and min/max statistics in the Parquet metadata.                                                                                          | `1`         |
| `input_format_parquet_bloom_filter_push_down`                                  | When reading Parquet files, skip whole row groups based on the WHERE expressions and bloom filter in the Parquet metadata.                                                                                                          | `1`         |
| `input_format_parquet_dictionary_filter_push_down`                             | When reading Parquet files (with reader v3), skip whole row groups based on the WHERE/PREWHERE expressions and the dictionary page contents, for equality and `IN` conditions, when all data pages of a column chunk are dictionary-encoded. The value is the maximum dictionary page size (in bytes) for which this optimization is applied; set to `0` to disable. Since version 26.10, when bloom filters are also used, they are checked first. The dictionary filter then runs only on the row groups that they did not rule out. | `1048576`   |
| `input_format_parquet_allow_missing_columns`                                   | Allow missing columns while reading Parquet input formats                                                                                                                                                                          | `1`         |
| `input_format_parquet_local_file_min_bytes_for_seek`                           | Min bytes required for local read (file) to do seek, instead of read with ignore in Parquet input format                                                                                                                          | `8192`      |
| `input_format_parquet_enable_row_group_prefetch`                               | Enable row group prefetching during parquet parsing. Currently, only single-threaded parsing can prefetch.                                                                                                                          | `1`         |
| `input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference` | Skip columns with unsupported types while schema inference for format Parquet                                                                                                                                                      | `0`         |
| `input_format_parquet_max_block_size`                                          | Max block size for parquet reader.                                                                                                                                                                                                | `65409`     |
| `input_format_parquet_prefer_block_bytes`                                      | Average block bytes output by parquet reader                                                                                                                                                                                      | `16744704`  |
| `input_format_parquet_enable_json_parsing`                                     | When reading Parquet files, parse Parquet `JSON` columns as ClickHouse `JSON`. For a Parquet `VARIANT` column written by ClickHouse from a `JSON` column, schema inference uses the stored `JSON` type; with `0`, it infers `String` instead. A `VARIANT` column without this stored type is inferred as `Dynamic`, so request `JSON` explicitly in the structure to read it as `JSON`. | `1`         |
| `input_format_parquet_allow_geoparquet_parser`                                  | When reading Parquet files, recognize the GeoParquet `geo` metadata and the `GEOMETRY` and `GEOGRAPHY` logical types, and decode geometry columns (WKB or WKT, per the column's declared encoding) as ClickHouse geo data types. If `0`, geometry columns are exposed as their raw physical (`String`) representation.                                                                                                                                              | `1`         |
| `output_format_parquet_row_group_size`                                         | Target row group size in rows.                                                                                                                                                                                                      | `1000000`   |
| `output_format_parquet_row_group_size_bytes`                                   | Target row group size in bytes, before compression.                                                                                                                                                                                  | `536870912` |
| `output_format_parquet_string_as_string`                                       | Use Parquet String type instead of Binary for String columns.                                                                                                                                                                      | `1`         |
| `output_format_parquet_fixed_string_as_fixed_byte_array`                       | Use Parquet FIXED_LEN_BYTE_ARRAY type instead of Binary for FixedString columns.                                                                                                                                                  | `1`         |
| `output_format_parquet_wide_integer_as_decimal`                                | Write `Int128`, `UInt128`, `Int256`, and `UInt256` as standard big-endian Parquet `DECIMAL` values instead of legacy little-endian fixed byte arrays.                                                                            | `0`         |
| `output_format_parquet_compression_method`                                     | Compression method for Parquet output format. Supported codecs: snappy, lz4, brotli, zstd, gzip, none (uncompressed)                                                                                                              | `zstd`      |
| `output_format_parquet_parallel_encoding`                                      | Do Parquet encoding in multiple threads.                                                                                                                                          | `1`         |
| `output_format_parquet_data_page_size`                                         | Target page size in bytes, before compression.                                                                                                                                                                                      | `1048576`   |
| `output_format_parquet_data_page_row_limit`                                    | Maximum number of rows in a data page; a page also ends at `output_format_parquet_data_page_size`. 0 means no limit.                                                                                                                | `20000`     |
| `output_format_parquet_batch_size`                                             | Check page size every this many rows. Consider decreasing if you have columns with average values size above a few KBs.                                                                                                              | `1024`      |
| `output_format_parquet_write_page_index`                                       | Add a possibility to write page index into parquet files.                                                                                                                                                                          | `1`         |
| `output_format_parquet_geometadata`                                            | Write GeoParquet `geo` metadata into the Parquet file footer and encode top-level ClickHouse geo columns ([`Point`](/reference/data-types/geo#point), [`MultiPoint`](/reference/data-types/geo#multipoint), [`LineString`](/reference/data-types/geo#linestring), [`Polygon`](/reference/data-types/geo#polygon), [`MultiLineString`](/reference/data-types/geo#multilinestring), [`MultiPolygon`](/reference/data-types/geo#multipolygon)) as WKB. If `0`, those columns are written using their native underlying representation (e.g. `Point` as `Tuple(Float64, Float64)`) and no GeoParquet metadata is emitted.                                                                                                                                                                          | `1`         |
| `output_format_parquet_geometry_logical_type`                                  | Annotate the geo columns written as WKB with the Parquet `GEOMETRY` logical type and write `GeospatialStatistics` instead of min/max statistics for them. Has no effect if `output_format_parquet_geometadata` is `0`.                                                                                                                                                                                                  | `0`         |
| `output_format_parquet_write_file_logical_type` | Write a named `Tuple` whose element names are fields of the Parquet `FILE` logical type as a `FILE`-annotated group, see [File references](#file-type). | `0` |
| `input_format_parquet_import_nested`                                           | Obsolete setting, does nothing.                                                                                                                                                                                                   | `0`         |
| `input_format_parquet_local_time_as_utc` | true | Determines the data type used by schema inference for Parquet timestamps with isAdjustedToUTC=false. If true: DateTime64(..., 'UTC'), if false: DateTime64(...). Neither behavior is fully correct as ClickHouse doesn't have a data type for local wall-clock time. Counterintuitively, 'true' is probably the less incorrect option, because formatting the 'UTC' timestamp as String will produce representation of the correct local time. |
)DOCS_MD"});
}

void registerParquetSchemaReader(FormatFactory & factory);
void registerParquetSchemaReader(FormatFactory & factory)
{
    factory.registerSplitter("Parquet", []
        {
            return std::make_shared<ParquetBucketSplitter>();
        });
    factory.registerSchemaReader(
        "Parquet", [](ReadBuffer & buf, const FormatSettings & settings) -> SchemaReaderPtr
        {
            return std::make_shared<NativeParquetSchemaReader>(buf, settings);
        }
    );

    factory.registerAdditionalInfoForSchemaCacheGetter(
        "Parquet",
        [](const FormatSettings & settings)
        {
            return fmt::format(
                "schema_inference_make_columns_nullable={};schema_inference_make_json_columns_nullable={};"
                "schema_inference_allow_nullable_tuple_type={};"
                "enable_json_parsing={};max_parser_depth={};"
                "local_time_as_utc={};allow_geoparquet_parser={};skip_columns_with_unsupported_types={};"
                "detect_variant_by_structure={}",
                settings.schema_inference_make_columns_nullable,
                settings.schema_inference_make_json_columns_nullable,
                settings.schema_inference_allow_nullable_tuple_type,
                settings.parquet.enable_json_parsing,
                settings.max_parser_depth,
                settings.parquet.local_time_as_utc,
                settings.parquet.allow_geoparquet_parser,
                settings.parquet.skip_columns_with_unsupported_types_in_schema_inference,
                settings.parquet.detect_variant_by_structure);
        });
}

}

#else

namespace DB
{
class FormatFactory;
void registerInputFormatParquet(FormatFactory &);
void registerParquetSchemaReader(FormatFactory &);
void registerInputFormatParquet(FormatFactory &)
{
}

void registerParquetSchemaReader(FormatFactory &) {}
}

#endif
