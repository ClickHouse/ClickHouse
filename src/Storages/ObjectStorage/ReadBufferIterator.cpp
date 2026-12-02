#include <Common/VectorWithMemoryTracking.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/SharedThreadPools.h>
#include <IO/WithFileSize.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Storages/ObjectStorage/ReadBufferIterator.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>

#include <algorithm>
#include <exception>
#include <future>

namespace DB
{
static const String PARQUET_FORMAT = "Parquet";

namespace Setting
{
    extern const SettingsMaxThreads max_download_threads;
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsInt64 zstd_window_log_max;
}

namespace ErrorCodes
{
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int CANNOT_DETECT_FORMAT;
}

static bool isKnownEmptyObject(const ObjectInfo & object)
{
    const auto & metadata = object.relative_path_with_metadata.metadata;
    return metadata && metadata->is_size_known && metadata->size_bytes == 0;
}

ReadBufferIterator::ReadBufferIterator(
    ObjectStoragePtr object_storage_,
    StorageObjectStorageConfigurationPtr configuration_,
    const ObjectIterator & file_iterator_,
    const std::optional<FormatSettings> & format_settings_,
    SchemaCache & schema_cache_,
    ObjectInfos & read_keys_,
    const ContextPtr & context_)
    : WithContext(context_)
    , object_storage(object_storage_)
    , configuration(configuration_)
    , file_iterator(file_iterator_)
    , format_settings(format_settings_)
    , query_settings(configuration->getQuerySettings(context_))
    , schema_cache(schema_cache_)
    , read_keys(read_keys_)
    , prev_read_keys_size(read_keys_.size())
{
    if (configuration->format != "auto")
        format = configuration->format;
}

SchemaCache::Key ReadBufferIterator::getKeyForSchemaCache(const ObjectInfo & object_info, const String & format_name) const
{
    auto source = StorageObjectStorageSource::getUniqueStoragePathIdentifier(*configuration, object_info);
    return DB::getKeyForSchemaCache(source, format_name, format_settings, getContext());
}

SchemaCache::Keys ReadBufferIterator::getKeysForSchemaCache() const
{
    Strings sources;
    sources.reserve(read_keys.size());
    std::transform(
        read_keys.begin(),
        read_keys.end(),
        std::back_inserter(sources),
        [&](const auto & elem) { return StorageObjectStorageSource::getUniqueStoragePathIdentifier(*configuration, *elem); });
    return DB::getKeysForSchemaCache(sources, *format, format_settings, getContext());
}

std::optional<ColumnsDescription> ReadBufferIterator::tryGetColumnsFromCache(std::span<const ObjectInfoPtr> objects)
{
    /// The cache key does not include the compression method, and a cache hit never opens the object.
    /// Under an explicit `compression_method` the same object can decode differently (or fail), so schemas
    /// are only cached and reused when the codec follows from the path, same as row counts.
    if (!query_settings.schema_inference_use_cache || !isCompressionMethodHintAuto(configuration->compression_method))
        return std::nullopt;

    for (const auto & object_info : objects)
    {
        /// A cached schema is served without reading the object, so a hit is authorized first (once per object, as the
        /// callback runs only on a hit), see `authorizeObjectRead`.
        bool needs_read_authorization = true;
        auto get_last_mod_time = [&] -> std::optional<time_t>
        {
            const auto & path = object_info->isArchive() ? object_info->getPathToArchive() : object_info->getPath();
            if (needs_read_authorization && object_info->getObjectMetadata())
            {
                needs_read_authorization = false;
                auto metadata_object = object_info->relative_path_with_metadata;
                metadata_object.relative_path = path;
                if (!authorizeObjectRead(*object_storage, metadata_object, /* must_exist */ false))
                    return std::nullopt;
            }
            else if (!object_info->getObjectMetadata())
            {
                needs_read_authorization = false;
                /// Probe through the `RelativePathWithMetadata` overload (mirroring `createReader`) so that
                /// `read_source_index` is preserved. For web URL shards the same archive path can be served
                /// from different URL options, and the schema-cache key includes that shard identity; the
                /// plain string overload would drop it and could validate one shard using another's metadata.
                auto metadata_object = object_info->relative_path_with_metadata;
                metadata_object.relative_path = path;
                auto meta = tryGetObjectMetadataForRead(*object_storage, metadata_object, /*with_tags=*/ false);
                if (meta)
                    object_info->setObjectMetadata(*meta);
            }

            const auto metadata = object_info->getObjectMetadata();
            /// An unknown modification time (e.g. a web object whose HTTP response has no `Last-Modified`
            /// header) must be reported as unavailable, not as the epoch: the schema cache reuses a cached
            /// entry whenever the modification time is older than the registration time, so a fake epoch-`0`
            /// would keep a stale schema valid forever. Returning `nullopt` makes the cache skip the entry.
            if (!metadata || !metadata->is_last_modified_known)
                return std::nullopt;
            return std::optional<time_t>(metadata->last_modified.epochTime());
        };

        if (format)
        {
            const auto cache_key = getKeyForSchemaCache(*object_info, *format);
            if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                return columns;
        }
        else
        {
            /// If format is unknown, we can iterate through all possible input formats
            /// and check if we have an entry with this format and this file in schema cache.
            /// If we have such entry for some format, we can use this format to read the file.
            for (const auto & format_name : FormatFactory::instance().getAllInputFormats())
            {
                const auto cache_key = getKeyForSchemaCache(*object_info, format_name);
                if (auto columns = schema_cache.tryGetColumns(cache_key, get_last_mod_time))
                {
                    /// Now format is known. It should be the same for all files.
                    format = format_name;
                    return columns;
                }
            }
        }
    }
    return std::nullopt;
}

void ReadBufferIterator::setNumRowsToLastFile(size_t num_rows)
{
    /// Same as `StorageObjectStorageSource::addNumRowsToCache`: the key does not include the compression method.
    if (query_settings.schema_inference_use_cache && isCompressionMethodHintAuto(configuration->compression_method))
        schema_cache.addNumRows(getKeyForSchemaCache(*current_object_info, *format), num_rows);
}

void ReadBufferIterator::setSchemaToLastFile(const ColumnsDescription & columns)
{
    /// See `tryGetColumnsFromCache`.
    if (query_settings.schema_inference_use_cache && isCompressionMethodHintAuto(configuration->compression_method))
        schema_cache.addColumns(getKeyForSchemaCache(*current_object_info, *format), columns);
}

void ReadBufferIterator::setFormatName(const String & format_name)
{
    format = format_name;
}

String ReadBufferIterator::getLastFilePath() const
{
    if (current_object_info)
        return current_object_info->getPath();
    return "";
}

std::unique_ptr<ReadBuffer> ReadBufferIterator::recreateLastReadBuffer()
{
    return openReadBuffer(*current_object_info, /*skip_empty_files=*/ false);
}

std::unique_ptr<ReadBuffer> ReadBufferIterator::openReadBuffer(ObjectInfo & object, bool skip_empty_files) const
{
    const auto local_context = getContext();
    const auto compression_method = chooseCompressionMethod(object.getFileName(), configuration->compression_method);
    std::unique_ptr<ReadBuffer> impl;
    using ObjectInfoInArchive = StorageObjectStorageSource::ArchiveIterator::ObjectInfoInArchive;
    if (const auto * object_info_in_archive = dynamic_cast<const ObjectInfoInArchive *>(&object))
        impl = object_info_in_archive->readFile();
    else
        impl = createReadBuffer(object.relative_path_with_metadata, object_storage, local_context, getLogger("ReadBufferIterator"));

    if (skip_empty_files && impl->eof())
        return {};

    const auto & settings_ref = local_context->getSettingsRef();
    const auto zstd_window = static_cast<int>(settings_ref[Setting::zstd_window_log_max]);

    return wrapReadBufferWithCompressionMethod(std::move(impl), compression_method, zstd_window, settings_ref[Setting::snappy_mode]);
}

namespace
{
struct ParquetFileSchema
{
    NamesAndTypesList columns;
    std::optional<size_t> num_rows;
};

ParquetFileSchema readParquetSchema(
    ReadBuffer & buffer, const ContextPtr & context, const std::optional<FormatSettings> & settings)
{
    const auto size = tryGetFileSizeFromReadBuffer(buffer);
    if (size ? *size == 0 : buffer.eof())
        throw Exception(
            ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
            "The table structure cannot be extracted from a {} format file: the file is empty. You can specify the structure manually",
            PARQUET_FORMAT);

    try
    {
        auto reader = FormatFactory::instance().getSchemaReader(PARQUET_FORMAT, buffer, context, settings);
        return {reader->readSchema(), reader->readNumberOrRows()};
    }
    catch (...)
    {
        throw Exception(
            ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
            "The table structure cannot be extracted from a {} format file. "
            "Error:\n{}.\nYou can specify the structure manually",
            PARQUET_FORMAT,
            getCurrentExceptionMessage(false));
    }
}

using PendingSchema = std::future<std::optional<ParquetFileSchema>>;

struct ParquetSchemaBatch
{
    struct Item
    {
        ObjectInfoPtr object;
        std::optional<ColumnsDescription> cached_schema;
        PendingSchema pending_schema;
    };

    VectorWithMemoryTracking<Item> items;

    ~ParquetSchemaBatch()
    {
        /// On error, wait for outstanding reads before the reader settings go out of scope.
        for (auto & item : items)
            if (item.pending_schema.valid())
                item.pending_schema.wait();
    }
};
}

std::optional<size_t> ReadBufferIterator::tryAppendRemainingSchemas(FileSchemas & schemas)
{
    const auto local_context = getContext();
    const size_t max_threads = local_context->getSettingsRef()[Setting::max_download_threads];
    if (format != PARQUET_FORMAT || max_threads <= 1 || configuration->getType() != ObjectStorageType::S3
        || configuration->isArchive() || configuration->isDataLakeConfiguration())
        return std::nullopt;

    auto & pool = getIOThreadPool().get();
    const auto batch_size = std::min(max_threads, pool.getMaxThreads());
    if (batch_size <= 1)
        return std::nullopt;

    auto settings = format_settings;
    if (!settings)
        settings = getFormatSettings(local_context);
    settings->log_full_buffer_fallback_during_schema_inference = true;

    struct ReadParquetSchemaTask
    {
        const ReadBufferIterator & iterator;
        ObjectInfoPtr object;
        ContextPtr context;
        const std::optional<FormatSettings> & settings;

        std::optional<ParquetFileSchema> operator()() const
        {
            if (auto buffer = iterator.openReadBuffer(*object, iterator.query_settings.skip_empty_files))
                return readParquetSchema(*buffer, context, settings);
            return std::nullopt;
        }
    };

    size_t files_read = 0;
    auto schedule = threadPoolCallbackRunnerUnsafe<std::optional<ParquetFileSchema>, ReadParquetSchemaTask>(pool, ThreadName::PARALLEL_READ);
    ParquetSchemaBatch batch;
    do
    {
        batch.items.clear();

        std::exception_ptr next_file_error;
        try
        {
            while (batch.items.size() < batch_size)
            {
                current_object_info = file_iterator->next(0);
                if (!current_object_info)
                    break;
                if (query_settings.skip_empty_files && isKnownEmptyObject(*current_object_info))
                    continue;

                /// Allocate the slot before scheduling so the batch can always wait for a submitted task.
                auto & item = batch.items.emplace_back(current_object_info, tryGetColumnsFromCache({&current_object_info, 1}), PendingSchema{});
                if (!item.cached_schema)
                    item.pending_schema = schedule(
                        ReadParquetSchemaTask{*this, current_object_info->clone(), local_context, settings},
                        Priority{});
            }
        }
        catch (...)
        {
            /// Report errors from already scheduled files before a later listing or scheduling error.
            next_file_error = std::current_exception();
        }

        auto last_listed_object = std::move(current_object_info);
        for (auto & item : batch.items)
        {
            current_object_info = std::move(item.object);
            if (item.cached_schema)
            {
                schemas.emplace_back(item.cached_schema->getAll(), current_object_info->getPath());
                continue;
            }

            if (!item.pending_schema.valid())
                continue;

            if (auto schema = item.pending_schema.get())
            {
                if (schema->num_rows)
                    setNumRowsToLastFile(*schema->num_rows);
                if (!schema->columns.empty())
                    setSchemaToLastFile(ColumnsDescription(schema->columns));
                schemas.emplace_back(std::move(schema->columns), current_object_info->getPath());
                ++files_read;
            }
        }

        current_object_info = std::move(last_listed_object);
        if (next_file_error)
            std::rethrow_exception(next_file_error);
    } while (current_object_info);

    return files_read;
}

ReadBufferIterator::Data ReadBufferIterator::next()
{
    if (first)
    {
        /// If format is unknown we iterate through all currently read keys on first iteration and
        /// try to determine format by file name.
        if (!format)
        {
            for (const auto & object_info : read_keys)
            {
                auto format_from_file_name = FormatFactory::instance().tryGetFormatFromFileName(object_info->getFileName());
                /// Use this format only if we have a schema reader for it.
                if (format_from_file_name && FormatFactory::instance().checkIfFormatHasAnySchemaReader(*format_from_file_name))
                {
                    format = format_from_file_name;
                    break;
                }
            }
        }

        /// For default mode check cached columns for currently read keys on first iteration.
        if (first && getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::DEFAULT)
        {
            if (auto cached_columns = tryGetColumnsFromCache(read_keys))
            {
                return {nullptr, cached_columns, format};
            }
        }
    }

    while (true)
    {
        current_object_info = file_iterator->next(0);

        if (!current_object_info)
        {
            if (first)
            {
                if (format.has_value())
                {
                    throw Exception(
                        ErrorCodes::CANNOT_EXTRACT_TABLE_STRUCTURE,
                        "The table structure cannot be extracted from a {} format file, "
                        "because there are no files with provided path "
                        "in {} or all files are empty. You can specify table structure manually",
                        *format, object_storage->getName());
                }

                throw Exception(
                    ErrorCodes::CANNOT_DETECT_FORMAT,
                    "The data format cannot be detected by the contents of the files, "
                    "because there are no files with provided path "
                    "in {} or all files are empty. You can specify the format manually",
                    object_storage->getName());
            }

            return {nullptr, std::nullopt, format};
        }

        /// file iterator could get new keys after new iteration
        if (read_keys.size() > prev_read_keys_size)
        {
            /// If format is unknown we can try to determine it by new file names.
            if (!format)
            {
                for (auto it = read_keys.begin() + prev_read_keys_size; it != read_keys.end(); ++it)
                {
                    auto format_from_file_name = FormatFactory::instance().tryGetFormatFromFileName((*it)->getFileName());
                    /// Use this format only if we have a schema reader for it.
                    if (format_from_file_name && FormatFactory::instance().checkIfFormatHasAnySchemaReader(*format_from_file_name))
                    {
                        format = format_from_file_name;
                        break;
                    }
                }
            }

            /// Check new files in schema cache if schema inference mode is default.
            if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::DEFAULT)
            {
                auto columns_from_cache = tryGetColumnsFromCache(std::span{read_keys}.subspan(prev_read_keys_size));
                if (columns_from_cache)
                    return {nullptr, columns_from_cache, format};
            }

            prev_read_keys_size = read_keys.size();
        }

        if (query_settings.skip_empty_files && isKnownEmptyObject(*current_object_info))
            continue;

        /// In union mode, check cached columns only for current key.
        if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::UNION)
        {
            if (auto columns_from_cache = tryGetColumnsFromCache({&current_object_info, 1}))
            {
                first = false;
                return {nullptr, columns_from_cache, format};
            }
        }

        if (auto read_buf = openReadBuffer(*current_object_info, query_settings.skip_empty_files))
        {
            first = false;
            return {std::move(read_buf), std::nullopt, format};
        }
    }
}
}
