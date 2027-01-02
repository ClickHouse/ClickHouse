#include <Disks/DiskObjectStorage/ObjectStorages/Cached/CachedObjectStorage.h>

#include <IO/BoundedReadBuffer.h>
#include <IO/ReadPipeline.h>
#include <Disks/IO/CachedOnDiskWriteBufferFromFile.h>
#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Interpreters/Context.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/FileCache/FileCacheSettings.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <filesystem>

namespace fs = std::filesystem;

namespace DB
{
namespace FileCacheSetting
{
    extern const FileCacheSettingsBool cache_on_write_operations;
}

CachedObjectStorage::CachedObjectStorage(
    ObjectStoragePtr object_storage_,
    FileCachePtr cache_,
    const FileCacheSettings & cache_settings_,
    const std::string & cache_config_name_,
    bool are_blob_paths_random_)
    : object_storage(object_storage_)
    , cache(cache_)
    , cache_settings(cache_settings_)
    , cache_config_name(cache_config_name_)
    , are_blob_paths_random(are_blob_paths_random_)
    , log(getLogger(getName()))
{
    cache->initialize();
}

String CachedObjectStorage::getStorageHashForCacheKey() const
{
    return are_blob_paths_random ? "" : object_storage->getStorageInfoHash();
}

FileCache::Key CachedObjectStorage::getCacheKey(const std::string & path) const
{
    return FileCacheKey::fromObject(getStorageHashForCacheKey(), path);
}

ReadSettings CachedObjectStorage::patchSettings(const ReadSettings & read_settings) const
{
    return object_storage->patchSettings(IObjectStorage::patchSettings(read_settings));
}

WriteSettings CachedObjectStorage::patchSettings(const WriteSettings & write_settings) const
{
    return object_storage->patchSettings(IObjectStorage::patchSettings(write_settings));
}

void CachedObjectStorage::startup()
{
    object_storage->startup();
}

bool CachedObjectStorage::exists(const StoredObject & object) const
{
    return object_storage->exists(object);
}

std::unique_ptr<ReadBufferFromFileBase> CachedObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t> read_hint,
    bool use_external_buffer,
    bool restrict_seek) const
{
    /// Filesystem cache is handled as a pipeline stage by DiskObjectStorage::prepareRead
    /// and StorageObjectStorageSource. This method delegates directly to the underlying storage.
    /// Callers that need caching should use ReadPipeline with needFilesystemCache().
    return object_storage->readObject(object, patchSettings(read_settings), read_hint, use_external_buffer, restrict_seek);
}

SmallObjectDataWithMetadata CachedObjectStorage::readSmallObjectAndGetObjectMetadata( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    size_t max_size_bytes,
    std::optional<size_t> read_hint) const
{
    /// Delegate to the underlying storage so its override populates `ObjectMetadata`
    /// (notably `etag`). The base `IObjectStorage` implementation only reads the bytes
    /// and leaves metadata empty, which silently breaks Iceberg `version-hint.text`
    /// CAS updates on cached S3/Azure storage.
    return object_storage->readSmallObjectAndGetObjectMetadata(object, patchSettings(read_settings), max_size_bytes, read_hint);
}

void CachedObjectStorage::prepareRead(
    ObjectStoragePtr /* storage */,
    const StoredObjects & objects,
    const ReadSettings & read_settings,
    std::optional<size_t> read_hint,
    ReadPipeline & pipeline) const
{
    /// Delegate to the underlying storage to set the source. Patch the settings
    /// first — the inner storage's `patchSettings` may apply mandatory tweaks
    /// (e.g. `LocalObjectStorage` forces `local_fs_method = pread` and disables
    /// `direct_io`). Those tweaks must be in effect when the inner storage builds
    /// the source, so we patch before delegating.
    object_storage->prepareRead(object_storage, objects, patchSettings(read_settings), read_hint, pipeline);

    /// Add the filesystem cache stage if filesystem cache is enabled.
    if (read_settings.enable_filesystem_cache)
    {
        if (cache->isInitialized())
        {
            auto global_context = Context::getGlobalContextInstance();
            pipeline.needFilesystemCache(
                cache,
                getStorageHashForCacheKey(),
                read_settings.filesystem_cache_settings,
                global_context->getFilesystemCacheLog());
        }
        else
        {
            cache->throwInitExceptionIfNeeded();
        }
    }
}

std::unique_ptr<WriteBufferFromFileBase> CachedObjectStorage::writeObject( /// NOLINT
    const StoredObject & object,
    WriteMode mode, // Cached doesn't support append, only rewrite
    std::optional<ObjectAttributes> attributes,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    /// Add cache relating settings to WriteSettings.
    auto modified_write_settings = IObjectStorage::patchSettings(write_settings);
    auto implementation_buffer = object_storage->writeObject(object, mode, attributes, buf_size, modified_write_settings);

    bool cache_on_write = modified_write_settings.enable_filesystem_cache_on_write_operations
        && FileCacheFactory::instance().getByName(cache_config_name)->getSettings()[FileCacheSetting::cache_on_write_operations]
        && fs::path(object.remote_path).extension() != ".tmp";

    /// Need to remove even if cache_on_write == false.
    removeCacheIfExists(object.remote_path);

    if (cache_on_write && cache->isInitialized())
    {
        auto key = getCacheKey(object.remote_path);
        return std::make_unique<CachedOnDiskWriteBufferFromFile>(
            std::move(implementation_buffer),
            cache,
            implementation_buffer->getFileName(),
            key,
            CurrentThread::isInitialized() && CurrentThread::get().tryGetQueryContext() ? std::string(CurrentThread::getQueryId()) : "",
            modified_write_settings,
            cache->getCommonOriginWithSegmentKeyType(object.local_path),
            Context::getGlobalContextInstance()->getFilesystemCacheLog(),
            /* is_distributed_cache */false);
    }

    return implementation_buffer;
}

void CachedObjectStorage::removeCacheIfExists(const std::string & path_key_for_cache)
{
    if (path_key_for_cache.empty())
        return;

    /// Add try catch?
    if (cache->isInitialized())
        cache->removeKeyIfExists(getCacheKey(path_key_for_cache), FileCache::getCommonOrigin().user_id);
}

void CachedObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    removeCacheIfExists(object.remote_path);
}

void CachedObjectStorage::removeObjectsIfExist( /// NOLINT
    const StoredObjects & objects,
    StoredObjects * successful_objects)
{
    for (const auto & object : objects)
    {
        removeCacheIfExists(object.remote_path);

        if (successful_objects)
            successful_objects->emplace_back(object);
    }
}

void CachedObjectStorage::copyObjectToAnotherObjectStorage( // NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    IObjectStorage & object_storage_to,
    std::optional<ObjectAttributes> object_to_attributes)
{
    object_storage->copyObjectToAnotherObjectStorage(object_from, object_to, read_settings, write_settings, object_storage_to, object_to_attributes);
}

void CachedObjectStorage::copyObject( // NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::optional<ObjectAttributes> object_to_attributes)
{
    object_storage->copyObject(object_from, object_to, read_settings, write_settings, object_to_attributes);
}

void CachedObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    object_storage->listObjects(path, children, max_keys);
}

ObjectStorageIteratorPtr CachedObjectStorage::iterate(
    const std::string & path_prefix,
    size_t max_keys,
    bool with_tags,
    const std::optional<std::string> & start_after) const
{
    return object_storage->iterate(path_prefix, max_keys, with_tags, start_after);
}

ObjectMetadata CachedObjectStorage::getObjectMetadata(const std::string & path, bool with_tags) const
{
    return object_storage->getObjectMetadata(path, with_tags);
}

std::optional<ObjectMetadata> CachedObjectStorage::tryGetObjectMetadata(const std::string & path, bool with_tags) const
{
    return object_storage->tryGetObjectMetadata(path, with_tags);
}

void CachedObjectStorage::shutdown()
{
    object_storage->shutdown();
}

void CachedObjectStorage::applyNewSettings(
    const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix,
    ContextPtr context, const ApplyNewSettingsOptions & options)
{
    object_storage->applyNewSettings(config, config_prefix, context, options);
}

ObjectStoragePtr CachedObjectStorage::cloneImpl() const
{
    /// The cache object itself is intentionally shared: caches are global objects keyed by name,
    /// so the copy keeps hitting the same cached data as the original.
    return std::make_shared<CachedObjectStorage>(object_storage->clone(), cache, cache_settings, cache_config_name, are_blob_paths_random);
}

String CachedObjectStorage::getObjectsNamespace() const
{
    return object_storage->getObjectsNamespace();
}

ObjectStorageKeyGeneratorPtr CachedObjectStorage::createKeyGenerator() const
{
    return object_storage->createKeyGenerator();
}

}
