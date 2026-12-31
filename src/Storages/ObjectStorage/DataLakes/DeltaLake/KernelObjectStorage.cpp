#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelObjectStorage.h>

#if USE_DELTA_KERNEL_RS

#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelPointerWrapper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIterator.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadPipeline.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <IO/ReadSettings.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/isValidUTF8.h>

#include <delta_kernel_ffi.hpp>

#include <Poco/URI.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <mutex>
#include <ranges>


namespace DB::Setting
{
    extern const SettingsString filesystem_cache_name;
    extern const SettingsBool s3_validate_etag_on_read;
    extern const SettingsBool azure_validate_etag_on_read;
}

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int NOT_IMPLEMENTED;
}

namespace DeltaLake
{

struct ObjectMetadataCache
{
    std::mutex mutex;
    DB::UnorderedMapWithMemoryTracking<std::string, DB::ObjectMetadata> metadata_by_key TSA_GUARDED_BY(mutex);
};

ObjectMetadataCachePtr createObjectMetadataCache()
{
    return std::make_shared<ObjectMetadataCache>();
}

namespace
{

struct ObjectStorageContext
{
    DB::ObjectStoragePtr object_storage;
    std::string table_path;
    std::string table_key;
    std::string root_path;
    std::string root_key;
    DB::ReadSettings read_settings;
    DB::FileCachePtr cache;
    std::shared_ptr<DB::FilesystemCacheLog> cache_log;
    std::weak_ptr<DB::ThreadGroup> thread_group;
    ObjectMetadataCachePtr metadata_cache;
    bool validate_etag_on_read = false;

    [[nodiscard]] bool isImmutable(std::string_view key) const
    {
        if (!key.starts_with(table_key))
            return false;
        const auto name = key.substr(table_key.size());
        constexpr std::string_view log_directory = "_delta_log/";
        return name.starts_with(log_directory) && name.size() > log_directory.size() && isNumericASCII(name[log_directory.size()])
            && name.find('/', log_directory.size()) == std::string_view::npos;
    }

    void remember(const std::string & key, const DB::ObjectMetadata & metadata) const
    {
        if (!isImmutable(key))
            return;
        std::lock_guard lock(metadata_cache->mutex);
        metadata_cache->metadata_by_key.try_emplace(key, metadata);
    }

    [[nodiscard]] DB::ObjectMetadata getObjectMetadata(const std::string & key) const
    {
        if (isImmutable(key))
        {
            std::lock_guard lock(metadata_cache->mutex);
            if (auto it = metadata_cache->metadata_by_key.find(key); it != metadata_cache->metadata_by_key.end())
                return it->second;
        }
        auto metadata = object_storage->tryGetObjectMetadata(key, /* with_tags */ false);
        if (!metadata)
            throw DB::Exception(DB::ErrorCodes::FILE_DOESNT_EXIST, "The object `{}` does not exist", key);
        remember(key, *metadata);
        return std::move(*metadata);
    }

    [[nodiscard]] std::unique_ptr<DB::ReadBufferFromFileBase> open(const std::string & key, const DB::ObjectMetadata & metadata) const
    {
        const auto token = cache ? metadata.getContentCacheToken() : std::nullopt;
        DB::StoredObject object(key, key, metadata.size_bytes);
        if (validate_etag_on_read || (token && metadata.isEtagUsableAsCacheKey()))
            object.etag = metadata.etag;

        DB::ReadPipeline pipeline;
        object_storage->prepareRead(object_storage, {object}, read_settings, {}, pipeline);
        if (token)
            pipeline.needFilesystemCache(
                cache,
                DB::getObjectStorageFileCacheKey(*object_storage, key, *token),
                DB::FileCache::getCommonOrigin(),
                read_settings.filesystem_cache_settings,
                cache_log);
        return pipeline.build();
    }

    [[nodiscard]] std::string toKey(std::string_view path) const
    {
        if (path.starts_with(table_path))
            return table_key + std::string(path.substr(table_path.size()));
        if (path.size() + 1 == table_path.size() && table_path.starts_with(path))
            return table_key.empty() ? table_key : table_key.substr(0, table_key.size() - 1);

        const std::string_view relative = path.starts_with(root_path) ? path.substr(root_path.size()) : std::string_view{};
        const bool has_unsafe_segment = std::ranges::any_of(std::views::split(relative, '/'), [](const auto & segment)
        {
            const std::string_view name(segment.begin(), segment.end());
            return name.empty() || name == "." || name == "..";
        });
        if (relative.empty() || has_unsafe_segment)
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                "The object `{}` read by the Delta Lake kernel is not in the storage `{}` of the table", path, root_path);
        return root_key + std::string(relative);
    }

    [[nodiscard]] std::string toPath(const std::string & key) const
    {
        if (!key.starts_with(table_key))
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                "The listed object `{}` is not in the directory `{}` of the Delta Lake table", key, table_key);
        return table_path + key.substr(table_key.size());
    }
};

std::string withTrailingSlash(std::string path)
{
    while (path.ends_with('/'))
        path.pop_back();
    if (!path.empty())
        path += '/';
    return path;
}

std::string tablePathOfLocation(const std::string & table_location)
{
    const auto scheme_end = table_location.find("://");
    if (scheme_end == std::string::npos)
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "The location `{}` of the Delta Lake table is not a URL", table_location);
    const auto path_begin = table_location.find('/', scheme_end + 3);
    std::string path;
    if (path_begin != std::string::npos)
        Poco::URI::decode(table_location.substr(path_begin), path);
    while (path.starts_with('/'))
        path.erase(0, 1);
    return withTrailingSlash(std::move(path));
}

size_t commonSuffixOfSegments(std::string_view path, std::string_view key)
{
    size_t common = 0;
    while (common < path.size() && common < key.size() && path[path.size() - common - 1] == key[key.size() - common - 1])
        ++common;
    auto starts_segment = [&](std::string_view s) { return common == s.size() || s[s.size() - common - 1] == '/'; };
    while (common != 0 && !(starts_segment(path) && starts_segment(key)))
        --common;
    return common;
}

int64_t toMilliseconds(const DB::ObjectMetadata & metadata)
{
    return metadata.last_modified.epochMicroseconds() / 1000;
}

template <typename Result>
struct ResultTags;

template <>
struct ResultTags<::ExternalReadResult>
{
    static constexpr auto success = ::ExternalReadResult::Tag::ExternalReadResultSuccess;
    static constexpr auto failure = ::ExternalReadResult::Tag::ExternalReadResultFailure;
};

template <>
struct ResultTags<::ExternalListResult>
{
    static constexpr auto success = ::ExternalListResult::Tag::ExternalListResultSuccess;
    static constexpr auto failure = ::ExternalListResult::Tag::ExternalListResultFailure;
};

template <typename Result>
void setFailure(Result * out, ::FFIKernelError etype, const std::string & message)
{
    std::string_view valid_message = message;
    if (!DB::UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(message.data()), message.size()))
        valid_message = "The message of the error of the object storage is not valid UTF-8";
    auto string = ::allocate_kernel_string(KernelUtils::toDeltaString(valid_message), &KernelUtils::allocateError);
    if (string.tag != ::ExternResult<::ExclusiveRustString *>::Tag::Ok)
        return;
    out->tag = ResultTags<Result>::failure;
    out->failure._0 = ::EngineExecError{.etype = etype, .message = string.ok._0};
}

template <typename Result>
void setCurrentExceptionAsFailure(const void * context, Result * out) noexcept
{
    try
    {
        auto message = DB::getCurrentExceptionMessage(/* with_stacktrace */ false);
        if (DB::getCurrentExceptionCode() == DB::ErrorCodes::FILE_DOESNT_EXIST)
        {
            setFailure(out, ::FFIKernelError::FileNotFoundError, message);
            return;
        }
        message += ' ';
        message += KernelUtils::rememberCallbackException(context, std::current_exception());
        setFailure(out, ::FFIKernelError::ObjectStoreError, message);
    }
    catch (...)
    {
        DB::tryLogCurrentException("KernelObjectStorage");
    }
}

template <typename Push, typename Item>
class Sink
{
public:
    Sink(void * sink_, Push push_) : sink(sink_), push(push_) {}

    auto operator()(Item item) const { return push(sink, item); }

private:
    void * sink;
    Push push;
};

template <typename Result, typename F>
void runCallback(void * context, Result * out, F && f)
{
    try
    {
        const auto & storage = *static_cast<const ObjectStorageContext *>(context);
        std::optional<DB::ThreadStatus> thread_status;
        if (!DB::hasThreadStatus())
            thread_status.emplace();
        DB::ThreadGroupSwitcher switcher(storage.thread_group.lock(), DB::ThreadName::UNKNOWN, /* allow_existing_group */ true);
        auto result = f(storage);
        out->tag = ResultTags<Result>::success;
        out->success._0 = result;
    }
    catch (...) // Ok: the exception is returned to the kernel
    {
        setCurrentExceptionAsFailure(context, out);
    }
}

::ExternalObjectMeta readObjectImpl(
    const ObjectStorageContext & storage,
    std::string_view path,
    uint64_t offset,
    uint64_t length,
    bool from_end,
    const Sink<::ExternalPushBytesFn, ::KernelBytesSlice> & emit)
{
    const auto key = storage.toKey(path);
    const auto metadata = storage.getObjectMetadata(key);

    const uint64_t size = metadata.size_bytes;
    const uint64_t begin = from_end ? size - std::min(length, size) : std::min(offset, size);
    const uint64_t end = from_end || size - begin < length ? size : begin + length;
    if (begin < end)
    {
        auto in = storage.open(key, metadata);
        if (begin != 0)
            in->seek(begin, SEEK_SET);
        in->setReadUntilPosition(end);

        uint64_t remaining = end - begin;
        while (remaining != 0 && !in->eof())
        {
            const size_t bytes = std::min<uint64_t>(remaining, in->available());
            emit(::KernelBytesSlice{.ptr = reinterpret_cast<const uint8_t *>(in->position()), .len = bytes});
            in->position() += bytes;
            remaining -= bytes;
        }
        if (remaining != 0)
            throw DB::Exception(DB::ErrorCodes::CANNOT_READ_ALL_DATA,
                "Read {} bytes instead of {} of the object `{}` from offset {}", end - begin - remaining, end - begin, key, begin);
    }

    return ::ExternalObjectMeta{.size = size, .last_modified_ms = toMilliseconds(metadata)};
}

bool listObjectsImpl(
    const ObjectStorageContext & storage,
    std::string_view prefix,
    std::string_view start_after,
    const Sink<::ExternalPushObjectsFn, ::ExternalObjects> & emit)
{
    const auto prefix_key = withTrailingSlash(storage.toKey(prefix));
    std::optional<std::string> start_after_key;
    if (!start_after.empty() && storage.object_storage->supportsStartAfterListing())
        start_after_key = storage.toKey(start_after);

    auto iterator = storage.object_storage->iterate(prefix_key, /* max_keys */ 0, /* with_tags */ false, start_after_key);
    while (auto batch = iterator->getCurrentBatchAndScheduleNext())
    {
        std::vector<std::string> paths;
        std::vector<::ExternalObject> objects;
        paths.reserve(batch->size());
        objects.reserve(batch->size());
        for (const auto & object : *batch)
        {
            const auto & metadata = object->metadata.has_value()
                ? *object->metadata
                : storage.object_storage->getObjectMetadata(object->relative_path, /* with_tags */ false);
            if (!storage.cache)
                storage.remember(object->relative_path, metadata);
            paths.push_back(storage.toPath(object->relative_path));
            objects.push_back(::ExternalObject{
                .path = KernelUtils::toDeltaString(paths.back()),
                .meta = ::ExternalObjectMeta{.size = metadata.size_bytes, .last_modified_ms = toMilliseconds(metadata)}});
        }
        if (!emit(::ExternalObjects{.ptr = objects.data(), .len = objects.size()}))
            break;
    }
    return true;
}

void readObject(
    void * context,
    ::KernelStringSlice path,
    uint64_t offset,
    uint64_t length,
    bool from_end,
    void * sink,
    ::ExternalPushBytesFn push,
    ::ExternalReadResult * out)
{
    runCallback(context, out, [&](const ObjectStorageContext & storage)
    {
        return readObjectImpl(storage, KernelUtils::fromDeltaString(path), offset, length, from_end, {sink, push});
    });
}

void listObjects(
    void * context,
    ::KernelStringSlice prefix,
    ::KernelStringSlice start_after,
    void * sink,
    ::ExternalPushObjectsFn push,
    ::ExternalListResult * out)
{
    runCallback(context, out, [&](const ObjectStorageContext & storage)
    {
        return listObjectsImpl(storage, KernelUtils::fromDeltaString(prefix), KernelUtils::fromDeltaString(start_after), {sink, push});
    });
}

void freeContext(void * context)
{
    KernelUtils::forgetCallbackExceptions(context);
    delete static_cast<ObjectStorageContext *>(context);
}

}

::ExclusiveEngineBuilder * builderWithObjectStorage(
    ::ExclusiveEngineBuilder * builder,
    DB::ObjectStoragePtr object_storage,
    const std::string & table_location,
    const std::string & table_directory_key,
    ObjectMetadataCachePtr metadata_cache)
{
    KernelPointerWrapper<::ExclusiveEngineBuilder, ::free_engine_builder> guard(builder);

    auto query_context = DB::CurrentThread::isInitialized() ? DB::CurrentThread::get().tryGetQueryContext() : nullptr;
    const auto & settings_context = query_context ? query_context : DB::Context::getGlobalContextInstance();
    auto read_settings = settings_context->getReadSettings();
    read_settings.remote_fs_settings.method = DB::RemoteFSReadMethod::read;
    read_settings.remote_fs_settings.prefetch = false;
    read_settings.local_fs_settings.method = DB::LocalFSReadMethod::pread;
    read_settings.local_fs_settings.prefetch = false;

    auto context = std::make_unique<ObjectStorageContext>(ObjectStorageContext{
        .object_storage = std::move(object_storage),
        .table_path = tablePathOfLocation(table_location),
        .table_key = withTrailingSlash(table_directory_key),
        .root_path = {},
        .root_key = {},
        .read_settings = std::move(read_settings),
        .cache = {},
        .cache_log = {},
        .thread_group = DB::CurrentThread::getGroup(),
        .metadata_cache = std::move(metadata_cache),
    });
    const size_t common_suffix = commonSuffixOfSegments(context->table_path, context->table_key);
    context->root_path = context->table_path.substr(0, context->table_path.size() - common_suffix);
    context->root_key = context->table_key.substr(0, context->table_key.size() - common_suffix);

    const auto & settings = settings_context->getSettingsRef();
    const auto & cache_name = settings[DB::Setting::filesystem_cache_name].value;
    const auto type = context->object_storage->getType();
    if (type == DB::ObjectStorageType::S3 || type == DB::ObjectStorageType::GCS)
        context->validate_etag_on_read = settings[DB::Setting::s3_validate_etag_on_read];
    else if (type == DB::ObjectStorageType::Azure)
        context->validate_etag_on_read = settings[DB::Setting::azure_validate_etag_on_read];
    if (context->read_settings.enable_filesystem_cache && !cache_name.empty()
        && (type == DB::ObjectStorageType::S3 || type == DB::ObjectStorageType::Azure || type == DB::ObjectStorageType::GCS))
    {
        context->cache = DB::FileCacheFactory::instance().get(cache_name);
        context->cache_log = settings_context->getFilesystemCacheLog();
    }

    const ::ExternalObjectStorage storage{
        .context = context.release(),
        .read = &readObject,
        .list = &listObjects,
        .free_context = &freeContext,
    };
    return KernelUtils::unwrapResult(
        ::builder_with_external_object_store(guard.release(), &storage),
        "builder_with_external_object_store");
}

}

#endif
