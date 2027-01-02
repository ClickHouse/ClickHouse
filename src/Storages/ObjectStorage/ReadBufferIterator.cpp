#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromFileBase.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/ReadBufferIterator.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Storages/ObjectStorage/Utils.h>

namespace DB
{
namespace Setting
{
    extern const SettingsSchemaInferenceMode schema_inference_mode;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsInt64 zstd_window_log_max;
}

namespace ErrorCodes
{
    extern const int CANNOT_EXTRACT_TABLE_STRUCTURE;
    extern const int CANNOT_DETECT_FORMAT;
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

SchemaCache::Key ReadBufferIterator::getKeyForSchemaCache(const ObjectInfoPtr & object_info, const String & format_name) const
{
    auto source = StorageObjectStorageSource::getUniqueStoragePathIdentifier(*configuration, object_info, object_storage);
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
        [&](const auto & elem) { return StorageObjectStorageSource::getUniqueStoragePathIdentifier(*configuration, elem, object_storage); });
    return DB::getKeysForSchemaCache(sources, *format, format_settings, getContext());
}

std::optional<ColumnsDescription> ReadBufferIterator::tryGetColumnsFromCache(
    const ObjectInfos::iterator & begin,
    const ObjectInfos::iterator & end)
{
    /// The cache key does not include the compression method, and a cache hit never opens the object.
    /// Under an explicit `compression_method` the same object can decode differently (or fail), so schemas
    /// are only cached and reused when the codec follows from the path, same as row counts.
    if (!query_settings.schema_inference_use_cache || !isCompressionMethodHintAuto(configuration->compression_method))
        return std::nullopt;

    for (auto it = begin; it < end; ++it)
    {
        const auto & object_info = (*it);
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
                if (!authorizeObjectRead(*object_info->getResolvedStorage(object_storage), metadata_object, /* must_exist */ false))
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
                auto storage_to_use = object_info->getResolvedStorage(object_storage);
                auto meta = tryGetObjectMetadataForRead(*storage_to_use, metadata_object, /*with_tags=*/ false);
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
            const auto cache_key = getKeyForSchemaCache(object_info, *format);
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
                const auto cache_key = getKeyForSchemaCache(object_info, format_name);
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
    /// A file of `sftp` is read only up to its size at the listing, see `ObjectInfo::read_bounded_by_listed_size`.
    if (query_settings.schema_inference_use_cache && isCompressionMethodHintAuto(configuration->compression_method)
        && object_storage->getType() != ObjectStorageType::SFTP)
        schema_cache.addNumRows(getKeyForSchemaCache(current_object_info, *format), num_rows);
}

void ReadBufferIterator::setSchemaToLastFile(const ColumnsDescription & columns)
{
    /// See `tryGetColumnsFromCache`. As for row counts, a file of `sftp` is read only up to its size at the listing:
    /// if it grew in the meantime, the schema was inferred from a prefix, and an entry registered after the append
    /// would still be considered valid against the file's modification time.
    if (query_settings.schema_inference_use_cache && isCompressionMethodHintAuto(configuration->compression_method)
        && object_storage->getType() != ObjectStorageType::SFTP)
        schema_cache.addColumns(getKeyForSchemaCache(current_object_info, *format), columns);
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
    auto context = getContext();

    const auto & path = current_object_info->isArchive() ? current_object_info->getPathToArchive() : current_object_info->getPath();
    std::unique_ptr<ReadBuffer> impl;
    using ObjectInfoInArchive = StorageObjectStorageSource::ArchiveIterator::ObjectInfoInArchive;
    CompressionMethod compression_method = {};
    if (const auto * object_info_in_archive = dynamic_cast<const ObjectInfoInArchive *>(current_object_info.get()))
    {
        impl = object_info_in_archive->readFile();
        compression_method = chooseCompressionMethod(current_object_info->getFileName(), configuration->compression_method);
    }
    else
    {
        const auto storage_to_use = current_object_info->getResolvedStorage(object_storage);
        impl = createReadBuffer(
            current_object_info->relative_path_with_metadata, storage_to_use, context, getLogger("ReadBufferIterator"));
        compression_method = chooseCompressionMethodForRead(
            current_object_info->relative_path_with_metadata, *storage_to_use, impl, current_object_info->getFileName(),
            configuration->compression_method);
    }

    const auto & settings_ref = context->getSettingsRef();
    const auto zstd_window = static_cast<int>(settings_ref[Setting::zstd_window_log_max]);

    return wrapReadBufferWithCompressionMethod(std::move(impl), compression_method, zstd_window, settings_ref[Setting::snappy_mode]);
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
            if (auto cached_columns = tryGetColumnsFromCache(read_keys.begin(), read_keys.end()))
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

        const auto filename = current_object_info->getFileName();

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
                auto columns_from_cache = tryGetColumnsFromCache(read_keys.begin() + prev_read_keys_size, read_keys.end());
                if (columns_from_cache)
                    return {nullptr, columns_from_cache, format};
            }

            prev_read_keys_size = read_keys.size();
        }

        if (query_settings.skip_empty_files && current_object_info->getObjectMetadata()
            && current_object_info->getObjectMetadata()->size_bytes == 0
            && current_object_info->getObjectMetadata()->is_size_known)
            continue;

        /// In union mode, check cached columns only for current key.
        if (getContext()->getSettingsRef()[Setting::schema_inference_mode] == SchemaInferenceMode::UNION)
        {
            ObjectInfos objects{current_object_info};
            if (auto columns_from_cache = tryGetColumnsFromCache(objects.begin(), objects.end()))
            {
                first = false;
                return {nullptr, columns_from_cache, format};
            }
        }

        std::unique_ptr<ReadBuffer> read_buf;
        CompressionMethod compression_method = {};
        using ObjectInfoInArchive = StorageObjectStorageSource::ArchiveIterator::ObjectInfoInArchive;
        if (const auto * object_info_in_archive = dynamic_cast<const ObjectInfoInArchive *>(current_object_info.get()))
        {
            compression_method = chooseCompressionMethod(filename, configuration->compression_method);
            read_buf = object_info_in_archive->readFile();
        }
        else
        {
            const auto storage_to_use = current_object_info->getResolvedStorage(object_storage);
            read_buf = createReadBuffer(
                current_object_info->relative_path_with_metadata, storage_to_use, getContext(), getLogger("ReadBufferIterator"));
            /// After `createReadBuffer`, which may fetch the metadata of the object.
            compression_method = chooseCompressionMethodForRead(
                current_object_info->relative_path_with_metadata, *storage_to_use, read_buf, filename, configuration->compression_method);
        }

        if (!query_settings.skip_empty_files || !read_buf->eof())
        {
            first = false;

            const auto & settings_ref = getContext()->getSettingsRef();
            read_buf = wrapReadBufferWithCompressionMethod(
                std::move(read_buf),
                compression_method,
                static_cast<int>(settings_ref[Setting::zstd_window_log_max]),
                settings_ref[Setting::snappy_mode]);

            return {std::move(read_buf), std::nullopt, format};
        }
    }
}
}
