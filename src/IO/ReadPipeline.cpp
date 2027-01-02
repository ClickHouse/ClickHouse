#include <IO/ReadPipeline.h>

#include <Backups/IBackup.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/IO/AsynchronousBoundedReadBuffer.h>
#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Disks/IO/createReadBufferFromFileBase.h>
#include <IO/CachedInMemoryReadBufferFromFile.h>
#include <IO/ReadBufferFromEmptyFile.h>
#include <IO/ReadBufferFromEncryptedFile.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromFileDecorator.h>
#include <IO/ReadBufferFromFileDescriptor.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReaderExecutor.h>
#include <IO/DiskCacheProvider.h>
#include <IO/PageCacheProvider.h>
#include <IO/PipelineReadBuffer.h>
#include <IO/LocalSourceReader.h>
#include <IO/ObjectStorageSourceReader.h>
#include <IO/FileEncryptionCommon.h>
#include <Interpreters/Cache/EncryptionHeaderCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>

#include <algorithm>

#if ENABLE_DISTRIBUTED_CACHE
#include <DistributedCache/Utils.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

LoggerPtr getReadPipelineLogger()
{
    static LoggerPtr log = getLogger("ReadPipeline");
    return log;
}

namespace
{
    /// Helper for std::visit with multiple lambdas.
    template <class... Ts>
    struct Overloaded : Ts...
    {
        using Ts::operator()...;
    };
    template <class... Ts>
    Overloaded(Ts...) -> Overloaded<Ts...>;

    bool canUseFilesystemCache(const StoredObject & object)
    {
        return object.bytes_size != StoredObject::UnknownSize;
    }
}

void ReadPipeline::setSource(ObjectStoragePtr object_storage, StoredObjects objects, const ReadSettings & read_settings, std::optional<size_t> read_hint)
{
    chassert(!source.has_value(), "ReadPipeline: source is already set");
    source = SourceStage{
        .objects = std::move(objects),
        .source = ObjectStorageSource{.storage = std::move(object_storage), .read_hint = read_hint},
        .read_settings = read_settings};
}

void ReadPipeline::setLocalFileSource(
    String path,
    StoredObjects objects,
    const ReadSettings & read_settings,
    std::optional<size_t> read_hint,
    std::optional<PlatformFileVersion> version)
{
    chassert(!source.has_value(), "ReadPipeline: source is already set");
    source = SourceStage{
        .objects = std::move(objects),
        .source = LocalFileSource{.path = std::move(path), .read_hint = read_hint, .version = version},
        .read_settings = read_settings};
}

void ReadPipeline::setBackupSource(std::shared_ptr<IBackup> backup, String path, StoredObjects objects, const ReadSettings & read_settings)
{
    chassert(!source.has_value(), "ReadPipeline: source is already set");
    source = SourceStage{
        .objects = std::move(objects),
        .source = BackupSource{.backup = std::move(backup), .path = std::move(path)},
        .read_settings = read_settings};
}

void ReadPipeline::setSource(BufferCreator creator, StoredObjects objects, const ReadSettings & read_settings)
{
    chassert(!source.has_value(), "ReadPipeline: source is already set");
    source = SourceStage{
        .objects = std::move(objects),
        .source = CustomSource{.creator = std::move(creator)},
        .read_settings = read_settings};
}

void ReadPipeline::needGather()
{
    gather = true;
}

void ReadPipeline::needFilesystemCache(
    FileCachePtr cache,
    String storage_hash,
    FilesystemCacheSettings cache_settings,
    std::shared_ptr<FilesystemCacheLog> cache_log)
{
    filesystem_caches.push_back(FilesystemCacheStage{
        .cache = std::move(cache),
        .cache_log = std::move(cache_log),
        .cache_settings = std::move(cache_settings),
        .storage_hash = std::move(storage_hash),
        .custom_cache_key = std::nullopt,
        .custom_origin = std::nullopt});
}

void ReadPipeline::needFilesystemCache(
    FileCachePtr cache,
    FileCacheKey cache_key,
    FileCacheOriginInfo origin,
    FilesystemCacheSettings cache_settings,
    std::shared_ptr<FilesystemCacheLog> cache_log)
{
    filesystem_caches.push_back(FilesystemCacheStage{
        .cache = std::move(cache),
        .cache_log = std::move(cache_log),
        .cache_settings = std::move(cache_settings),
        .storage_hash = {},
        .custom_cache_key = std::move(cache_key),
        .custom_origin = std::move(origin)});
}

void ReadPipeline::needMemoryCache(String cache_path_prefix, PageCacheSettings page_cache_settings)
{
    memory_cache = MemoryCacheStage{
        .cache_path_prefix = std::move(cache_path_prefix),
        .page_cache_settings = std::move(page_cache_settings),
        .custom_cache_path = {},
        .custom_file_version = {}};
}

void ReadPipeline::needMemoryCache(
    String custom_cache_path,
    String custom_file_version,
    PageCacheSettings page_cache_settings)
{
    memory_cache = MemoryCacheStage{
        .cache_path_prefix = {},
        .page_cache_settings = std::move(page_cache_settings),
        .custom_cache_path = std::move(custom_cache_path),
        .custom_file_version = std::move(custom_file_version)};
}

void ReadPipeline::needDistributedCache(bool include_credentials_in_cache_key, bool include_etag_in_cache_key)
{
    distributed_cache = DistributedCacheStage{
        .include_credentials_in_cache_key = include_credentials_in_cache_key,
        .include_etag_in_cache_key = include_etag_in_cache_key};
}

void ReadPipeline::needAsyncPrefetch(
    IAsynchronousReader & reader,
    AsyncReadCountersPtr async_read_counters,
    FilesystemReadPrefetchesLogPtr prefetches_log)
{
    async_prefetch = AsyncPrefetchStage{
        .reader = &reader,
        .async_read_counters = std::move(async_read_counters),
        .prefetches_log = std::move(prefetches_log)};
}

void ReadPipeline::needDecryption(String path, size_t buffer_size, KeyFinderFunc key_finder)
{
    decryption_stages.push_back(DecryptionStage{
        .path = std::move(path),
        .buffer_size = buffer_size,
        .key_finder = std::move(key_finder)});
}

void ReadPipeline::needLongConnectionLimit(std::shared_ptr<LongConnectionLimit> limit)
{
    long_connection_limit = std::move(limit);
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::build() const
{
    if (!source)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ReadPipeline: source stage is not set, call setSource first");

    /// Empty objects = zero-blob file.
    if (source->objects.empty())
        return std::make_unique<ReadBufferFromEmptyFile>();

    /// The executor owns the whole read, so it returns before the `wrap*` stages.
    if (auto pipeline_buf = tryBuildReaderExecutor())
        return pipeline_buf;

    /// Capture the query id once here (on the calling thread, which has the
    /// query context). Subsequent cached-buffer creations happen lazily inside
    /// gather/impl creators that may run on threadpool workers without query
    /// context, so calling `CurrentThread::getQueryId` there would return "".
    const std::string query_id(CurrentThread::getQueryId());

    /// Resolved on this thread for the same reason as `query_id` above.
    QueryStatusPtr query_status;
    if (source->read_settings.remote_fs_settings.interruptible_reads)
    {
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_status = query_context->getProcessListElementSafe();
    }

    auto impl = gather
        ? buildGatherStage(query_id, query_status) // Stages 1+2+3 (+3.5 DC)
        : buildSingleObjectStage(query_id);        // Stages 1+2 (+2.5 DC)

    impl = wrapMemoryCache(std::move(impl));   // Stage 4
    impl = wrapAsyncPrefetch(std::move(impl)); // Stage 5
    impl = wrapDecryption(std::move(impl));    // Stage 6 (encryption)

    return impl;
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::tryBuildReaderExecutor() const
{
    const auto & settings = source->read_settings;
    if (!settings.reader_executor.enabled)
        return nullptr;

    /// The executor implements neither async prefetch nor the distributed cache, so fall back rather
    /// than silently drop those stages. Decryption, the filesystem cache, and the page (memory) cache
    /// ARE supported (fed below).
    if (distributed_cache || async_prefetch)
    {
        LOG_DEBUG(log,
            "use_reader_executor: falling back to the legacy read path "
            "(distributed cache or async prefetch not supported by the executor)");
        return nullptr;
    }

    /// Only local files and object storage are supported; other sources fall back.
    std::shared_ptr<IFileBasedSourceReader> source_reader;
    /// Read-through cache chain (front = fastest); populated below, once the source is chosen.
    CacheChain cache_chain;
    StoredObjects objects = source->objects;
    bool use_memory_cache = memory_cache && memory_cache->page_cache_settings.cache;
    if (const auto * local_src = std::get_if<LocalFileSource>(&source->source))
    {
        /// The executor needs the size of the file and positional reads, a pipe has neither.
        if (!local_src->version)
        {
            LOG_DEBUG(log, "use_reader_executor: falling back to the legacy read path (not a regular file)");
            return nullptr;
        }

        LOG_DEBUG(log, "build: using ReaderExecutor for local file, {} objects, path={}",
            objects.size(), local_src->path);
        auto local_reader = std::make_shared<LocalSourceReader>(settings);

        /// Another file can replace the one that `prepareRead` saw at the path. All requests of the executor read the
        /// file opened here, so its size ends the read, and the memory cache has its data only for the same version.
        chassert(objects.size() == 1);
        const PlatformFileVersion & version = local_reader->openFile(objects.front(), local_src->version);
        objects.front().bytes_size = version.is_regular_file ? version.size : StoredObject::UnknownSize;
        use_memory_cache = use_memory_cache && local_src->version == version;

        source_reader = std::move(local_reader);
    }
    else if (const auto * obj_src = std::get_if<ObjectStorageSource>(&source->source))
    {
        /// The executor has no interruption point, so serving this read would silently drop
        /// the caller's opt-in. Fall back to the gather path, which honors it.
        if (settings.remote_fs_settings.interruptible_reads)
        {
            LOG_DEBUG(log,
                "use_reader_executor: falling back to the legacy read path "
                "(interruptible reads not yet supported by the executor)");
            return nullptr;
        }

        /// An object of unknown size (HEAD without Content-Length) arrives with
        /// `bytes_size` 0 — indistinguishable from a genuinely empty object — and
        /// the executor cannot stream to EOF yet, so fall back rather than read it
        /// as empty.
        for (const auto & object : objects)
        {
            if (object.bytes_size == 0 || object.bytes_size == StoredObject::UnknownSize)
            {
                LOG_DEBUG(log,
                    "use_reader_executor: falling back to the legacy read path (object size unknown)");
                return nullptr;
            }
        }

        LOG_DEBUG(log, "build: using ReaderExecutor for object storage, {} objects, gather={}",
            objects.size(), gather);
        source_reader = std::make_shared<ObjectStorageSourceReader>(obj_src->storage, settings);
    }

    if (!source_reader)
    {
        LOG_DEBUG(log,
            "use_reader_executor: falling back to the legacy read path (source kind not supported by the executor)");
        return nullptr;
    }

    /// PageCache (memory) goes first in the chain (fastest). It's file-level: one `PageCacheFile`
    /// derived from the front object serves every lookup. Skipped when any object has unknown size —
    /// cells are sized to the file's real byte length (so the tail block has no past-EOF region),
    /// which needs the total size up front. Object storage with an unknown-size object already fell
    /// back above; this guard also covers any future unknown-size source.
    bool any_unknown_size = false;
    size_t total_file_size = 0;
    for (const auto & object : objects)
    {
        if (object.bytes_size == StoredObject::UnknownSize)
        {
            any_unknown_size = true;
            break;
        }
        total_file_size += object.bytes_size;
    }

    if (use_memory_cache && !any_unknown_size)
    {
        const auto & page_cache_settings = memory_cache->page_cache_settings;
        PageCacheFile cache_file;
        cache_file.path = memory_cache->custom_cache_path.value_or(
            memory_cache->cache_path_prefix + objects.front().remote_path);
        cache_file.file_version = memory_cache->custom_file_version.value_or("");
        cache_chain.push_back(std::make_shared<PageCacheProvider>(
            page_cache_settings.cache,
            std::move(cache_file),
            page_cache_settings.block_size,
            page_cache_settings.random_eviction_for_tests,
            page_cache_settings.read_if_exists_otherwise_bypass,
            total_file_size));
    }

    /// Cache chain of the filesystem cache(s). `filesystem_caches` is inner-to-outer; the executor
    /// queries the front first, so reverse it.
    for (auto it = filesystem_caches.rbegin(); it != filesystem_caches.rend(); ++it)
    {
        chassert(it->cache);
        cache_chain.push_back(std::make_shared<DiskCacheProvider>(
            it->cache, it->cache_settings, settings.local_throttler,
            it->storage_hash, it->custom_cache_key, it->custom_origin));
    }

    auto executor = std::make_unique<ReaderExecutor>(
        source_reader, objects, ReaderExecutor::Options{
            .window_size = settings.reader_executor.window_size,
            .min_bytes_for_seek = settings.reader_executor.min_bytes_for_seek,
            .block_size = settings.reader_executor.block_size,
            .max_tail_for_drain = settings.reader_executor.max_tail_for_drain,
            .plan_look_ahead = settings.reader_executor.plan_look_ahead,
            .long_connection_limit = long_connection_limit,
            /// Null unless a random-object-key encrypted disk allowed it (see DiskEncrypted::prepareRead).
            .encryption_header_cache = encryption_header_cache,
            .cache_chain = std::move(cache_chain)});

    /// Feed the decryption layers (if any): the executor owns decryption internally and serves
    /// plaintext, so it replaces the legacy `ReadBufferFromEncryptedFile` wrapping. `initDecryption`
    /// reads and parses the headers once, up front.
    for (const auto & dec : decryption_stages)
        executor->addDecryptionLayer(dec.path, dec.key_finder);
    executor->initDecryption();

    return std::make_unique<PipelineReadBuffer>(std::move(executor));
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::buildGatherStage(
    const std::string & query_id, const QueryStatusPtr & query_status) const
{
    /// -- Stages 1+2+3: Source + FilesystemCache + Gather --
    /// Object storage path: wrap per-object buffers with optional filesystem cache,
    /// then join all objects via ReadBufferFromRemoteFSGather.

    const auto & settings = source->read_settings;

    const auto * obj_source = std::get_if<ObjectStorageSource>(&source->source);
    const auto * custom_source = std::get_if<CustomSource>(&source->source);
    if (!obj_source && !custom_source)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "ReadPipeline: gather requires ObjectStorageSource or CustomSource");

    /// Step 1: Build base gather_creator that reads from the source.
    ReadBufferFromRemoteFSGather::ReadBufferCreator gather_creator;

    if (obj_source)
    {
        gather_creator =
            [storage = obj_source->storage, read_hint = obj_source->read_hint,
             captured_settings = settings](
                bool restricted_seek, const StoredObject & object) mutable
                -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return storage->readObject(object, captured_settings, read_hint, /* use_external_buffer */ true, restricted_seek);
        };
    }
    else
    {
        gather_creator =
            [pipeline_creator = custom_source->creator, captured_settings = settings](
                bool restricted_seek, const StoredObject & object) mutable
                -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return pipeline_creator(object, captured_settings, /* use_external_buffer */ true, restricted_seek);
        };
    }

    /// The links `readObject` gives to the readers of the source.
    IOSchedulingSettings cache_io_scheduling;
    if (!filesystem_caches.empty())
        cache_io_scheduling = obj_source ? obj_source->storage->patchSettings(settings).io_scheduling : settings.io_scheduling;

    /// Step 2: Wrap each filesystem cache layer around the source (innermost first).
    /// With stacked CachedObjectStorage (cache-on-cache), each layer calls needFilesystemCache
    /// in inner-to-outer order. The resulting per-object chain is:
    ///   OuterCache(InnerCache(Source))
    for (const auto & dc : filesystem_caches)
    {
        auto fs_cache_settings = dc.cache_settings;
        gather_creator =
            [prev_creator = std::move(gather_creator),
             captured_settings = settings,
             fs_cache_settings,
             cache_io_scheduling,
             cache = dc.cache,
             cache_log = dc.cache_log,
             storage_hash = dc.storage_hash,
             custom_key = dc.custom_cache_key,
             custom_origin = dc.custom_origin,
             query_id](
                bool restricted_seek, const StoredObject & object) mutable
                -> std::unique_ptr<ReadBufferFromFileBase>
        {
            if (!canUseFilesystemCache(object))
                return prev_creator(restricted_seek, object);

            auto cache_key = custom_key.value_or(FileCacheKey::fromObject(storage_hash, object.remote_path));
            auto origin = custom_origin.value_or(cache->getCommonOriginWithSegmentKeyType(object.local_path));

            /// Copy, not move: gather_creator may be called multiple times (once per object).
            auto impl_creator = [prev_copy = prev_creator, restricted_seek, object]() mutable
                -> std::unique_ptr<ReadBufferFromFileBase>
            {
                return prev_copy(restricted_seek, object);
            };

            return std::make_unique<CachedOnDiskReadBufferFromFile>(
                object.remote_path,
                cache_key,
                cache,
                origin,
                std::move(impl_creator),
                fs_cache_settings,
                captured_settings.remote_fs_settings.buffer_size,
                captured_settings.local_fs_settings.buffer_size,
                query_id,
                object.bytes_size,
                /* allow_seeks_after_first_read */ !restricted_seek,
                /* use_external_buffer */ true,
                /* read_until_position */ std::nullopt,
                cache_log,
                captured_settings.local_throttler,
                cache_io_scheduling);
        };
    }

    /// External buffer only when a downstream stage drives the reader via `set()`: the memory cache
    /// or async prefetch (distributed cache reads from TCP and manages its own buffer). `usesMemoryCache`
    /// (not `memory_cache.has_value`) skips unknown-size objects -- see its definition.
    bool use_external_buffer = usesMemoryCache() || async_prefetch.has_value();

    size_t total_objects_size = getTotalSize(source->objects);
    size_t effective_buffer_size = settings.remote_fs_settings.buffer_size;
    size_t buffer_size = use_external_buffer ? 0 : effective_buffer_size;
    if (!use_external_buffer && total_objects_size > 0)
        buffer_size = std::min(buffer_size, total_objects_size);

    /// -- Stage 3.5: Distributed cache --
    /// When enabled, reads go through distributed cache servers with fallback to
    /// direct object storage reads via a Gather reader.
#if ENABLE_DISTRIBUTED_CACHE
    if (distributed_cache)
    {
        const auto * dc_obj_source = std::get_if<ObjectStorageSource>(&source->source);
        if (!dc_obj_source)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ReadPipeline: distributed cache requires ObjectStorageSource");

        /// The fallback must be a full Gather reader — same chain as the non-DC path.
        /// `ReadBufferFromDistributedCache::readFromFallbackBuffer` calls
        /// `buffer->set(internal_buffer.begin(), internal_buffer.size())` on the fallback,
        /// so the fallback must accept an external buffer (use_external_buffer=true).
        /// Copy, not move: fallback may be called multiple times (e.g. after
        /// connection pool exhaustion on different read ranges).
        auto fallback_creator = [gather_creator, objects = source->objects,
                                 captured_settings = settings, query_status]() mutable
            -> std::unique_ptr<ReadBufferFromFileBase>
        {
            auto creator_copy = gather_creator;
            return std::make_unique<ReadBufferFromRemoteFSGather>(
                std::move(creator_copy),
                objects,
                captured_settings.remote_fs_settings.min_bytes_for_seek,
                /* use_external_buffer */ true,
                /* buffer_size */ 0,
                query_status);
        };

        auto impl = DistributedCache::readWithDistributedCache(
            source->objects.at(0).local_path,
            source->objects,
            settings,
            *dc_obj_source->storage,
            use_external_buffer,
            std::move(fallback_creator),
            distributed_cache->include_credentials_in_cache_key,
            distributed_cache->include_etag_in_cache_key);
        chassert(impl, "readWithDistributedCache must return a valid buffer or throw");
        return impl;
    }
#endif

    return std::make_unique<ReadBufferFromRemoteFSGather>(
        std::move(gather_creator),
        source->objects,
        settings.remote_fs_settings.min_bytes_for_seek,
        use_external_buffer,
        buffer_size,
        query_status);
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::buildSingleObjectStage(const std::string & query_id) const
{
    /// -- Stages 1+2 (+2.5 DC) without gather --
    /// Single-object path (e.g. StorageObjectStorageSource, local disk).
    /// No gather wrapping — preserves readBigAt support for the parquet prefetcher.
    ///
    /// Three mutually exclusive sub-paths, each returns its own final impl:
    ///   1. distributed_cache  → DC owns the chain, source impl is never built.
    ///   2. filesystem_caches  → stacked CachedOnDiskReadBufferFromFile wrapping source.
    ///   3. neither            → source impl directly.

    if (source->objects.size() != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "ReadPipeline without gather requires exactly 1 stored object, got {}",
            source->objects.size());

    const auto & settings = source->read_settings;
    const auto & object = source->objects[0];

    /// External buffer when a downstream stage (memory cache / async prefetch) drives the reader;
    /// inner cache layers always do (the outer cache calls `set()`). `usesMemoryCache` (not
    /// `memory_cache.has_value`) skips unknown-size objects -- see its definition.
    bool use_ext_buf = usesMemoryCache() || async_prefetch.has_value();

    /// -- Stage 2.5 (non-gather): Distributed cache --
    /// When DC is active it owns the whole chain and assigns `impl` outright.
    /// Filesystem cache + DC without gather is rejected: a filesystem-cache layer
    /// built above would be unreachable (DC would replace it). The gather path
    /// composes both naturally; callers that need both must call needGather().
#if ENABLE_DISTRIBUTED_CACHE
    if (distributed_cache)
    {
        const auto * dc_obj_source = std::get_if<ObjectStorageSource>(&source->source);
        if (!dc_obj_source)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ReadPipeline: distributed cache requires ObjectStorageSource");

        /// FIXME: lift this restriction. Filesystem cache should be reachable on the
        /// DC fallback path (DC miss → fallback → FS cache → source). Today the
        /// fallback creator below goes directly to `storage->readObject`, skipping
        /// any filesystem-cache layer; we'd need to feed the FS-cache-wrapped source
        /// into the fallback creator instead, mirroring how the gather path composes
        /// the two stages.
        if (!filesystem_caches.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ReadPipeline: filesystem cache + distributed cache without gather is not supported. "
                "Use needGather() to enable the gather path which handles both stages");

        /// Fallback: read directly from object storage (same as non-DC path).
        ///
        /// use_external_buffer=true: `ReadBufferFromDistributedCache::readFromFallbackBuffer`
        /// calls `buffer->set(internal_buffer.begin(), internal_buffer.size())` on the
        /// fallback to hand over DC's working buffer. The fallback must accept external
        /// memory.
        ///
        /// restrict_seek=false: DC calls `buffer->seek(file_offset_of_buffer_end, SEEK_SET)`
        /// on the fallback before reading. In the gather path the enclosing Gather handles
        /// seeks internally (per-object readers can have restricted seek). Here there is
        /// no Gather, so the underlying object reader must support seeks directly.
        auto fallback_creator = [storage = dc_obj_source->storage,
                                 read_hint = dc_obj_source->read_hint,
                                 captured_object = object,
                                 captured_settings = settings]()
            -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return storage->readObject(captured_object, captured_settings, read_hint,
                /* use_external_buffer */ true, /* restrict_seek */ false);
        };

        /// DC uses external buffer mode when a downstream stage (memory cache or
        /// async prefetch) wraps it — consistent with the gather path above.
        auto impl = DistributedCache::readWithDistributedCache(
            object.local_path,
            source->objects,
            settings,
            *dc_obj_source->storage,
            use_ext_buf,
            std::move(fallback_creator),
            distributed_cache->include_credentials_in_cache_key,
            distributed_cache->include_etag_in_cache_key);
        chassert(impl, "readWithDistributedCache must return a valid buffer or throw");
        return impl;
    }
#endif

    /// -- Stages 1+2: Source + FilesystemCache(s) (single-object, no DC, no gather) --
    if (!filesystem_caches.empty() && canUseFilesystemCache(object))
    {
        /// The impl buffer (source reader inside the cache) must always use external buffer mode.
        /// CachedOnDiskReadBufferFromFile couples with its impl via set() — passing the working
        /// buffer for each read and for predownload.
        static constexpr bool impl_use_external_buffer = true;

        /// Build innermost impl_creator (source reader).
        CachedOnDiskReadBufferFromFile::ImplementationBufferCreator impl_creator;

        /// The links `readObject` gives to the readers of the source.
        IOSchedulingSettings cache_io_scheduling = settings.io_scheduling;

        if (const auto * obj_src = std::get_if<ObjectStorageSource>(&source->source))
        {
            cache_io_scheduling = obj_src->storage->patchSettings(settings).io_scheduling;
            impl_creator = [storage = obj_src->storage, read_hint = obj_src->read_hint,
                            captured_object = object, captured_settings = settings]()
                -> std::unique_ptr<ReadBufferFromFileBase>
            {
                return storage->readObject(captured_object, captured_settings, read_hint,
                    impl_use_external_buffer, /* restrict_seek */ false);
            };
        }
        else if (const auto * cust_src = std::get_if<CustomSource>(&source->source))
        {
            impl_creator = [creator = cust_src->creator, captured_object = object, captured_settings = settings]()
                -> std::unique_ptr<ReadBufferFromFileBase>
            {
                return creator(captured_object, captured_settings, impl_use_external_buffer, /* restrict_seek */ false);
            };
        }
        else
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ReadPipeline: filesystem cache without gather requires ObjectStorageSource or CustomSource");
        }

        /// Wrap inner cache layers (all except the outermost). Each layer's
        /// impl_creator produces the previous layer's CachedOnDiskReadBufferFromFile.
        /// Inner layers always use use_external_buffer=true.
        for (size_t i = 0; i + 1 < filesystem_caches.size(); ++i)
        {
            const auto & dc = filesystem_caches[i];
            auto fs_cache_settings = dc.cache_settings;
            auto cache_key = dc.custom_cache_key.value_or(FileCacheKey::fromObject(dc.storage_hash, object.remote_path));
            auto origin = dc.custom_origin.value_or(dc.cache->getCommonOriginWithSegmentKeyType(object.local_path));

            impl_creator = [
                prev_creator = std::move(impl_creator),
                path = object.remote_path,
                cache_key, cache = dc.cache, origin,
                fs_cache_settings,
                remote_buf_size = settings.remote_fs_settings.buffer_size,
                local_buf_size = settings.local_fs_settings.buffer_size,
                object_size = object.bytes_size,
                cache_log = dc.cache_log,
                throttler = settings.local_throttler,
                cache_io_scheduling,
                query_id
            ]() mutable -> std::unique_ptr<ReadBufferFromFileBase>
            {
                /// Copy, not move: impl_creator may be called multiple times
                /// (tryGetFileSize, read, re-read after seek/reset).
                auto prev_copy = prev_creator;
                return std::make_unique<CachedOnDiskReadBufferFromFile>(
                    path, cache_key, cache, origin,
                    std::move(prev_copy),
                    fs_cache_settings,
                    remote_buf_size, local_buf_size,
                    query_id,
                    object_size,
                    /* allow_seeks_after_first_read */ true,
                    /* use_external_buffer */ true,
                    /* read_until_position */ std::nullopt,
                    cache_log, throttler, cache_io_scheduling);
            };
        }

        /// Build the outermost CachedOnDiskReadBufferFromFile.
        /// The impl_creator now produces the full inner cache chain.
        const auto & outermost = filesystem_caches.back();
        auto fs_cache_settings = outermost.cache_settings;
        auto cache_key = outermost.custom_cache_key.value_or(FileCacheKey::fromObject(outermost.storage_hash, object.remote_path));
        auto origin = outermost.custom_origin.value_or(outermost.cache->getCommonOriginWithSegmentKeyType(object.local_path));

        return std::make_unique<CachedOnDiskReadBufferFromFile>(
            object.remote_path,
            cache_key,
            outermost.cache,
            origin,
            std::move(impl_creator),
            fs_cache_settings,
            settings.remote_fs_settings.buffer_size,
            settings.local_fs_settings.buffer_size,
            query_id,
            object.bytes_size,
            /* allow_seeks_after_first_read */ true,
            use_ext_buf,
            /* read_until_position */ std::nullopt,
            outermost.cache_log,
            settings.local_throttler,
            cache_io_scheduling);
    }

    /// -- Stage 1 only: Source (no cache, no DC, no gather) --
    return std::visit(Overloaded{
        [&](const ObjectStorageSource & s) -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return s.storage->readObject(object, settings, s.read_hint, use_ext_buf, /* restrict_seek */ false);
        },
        [&](const LocalFileSource & s) -> std::unique_ptr<ReadBufferFromFileBase>
        {
            std::optional<size_t> file_size;
            /// Keep zero as unknown so the reader still opens the path and reports
            /// open-time errors, matching the behavior before the size was forwarded.
            if (object.bytes_size != StoredObject::UnknownSize && object.bytes_size != 0)
                file_size = object.bytes_size;

            /// `file_size` is a hint: the file can be replaced before it is opened. Only the caller's
            /// read_hint selects the reader (mmap / Direct I/O), `file_size` must not stand in for it.
            const auto selection_hint = s.read_hint.value_or(0);
            return createReadBufferFromFileBase(
                s.path, settings, selection_hint, file_size);
        },
        [&](const BackupSource & s) -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return s.backup->readFile(s.path);
        },
        [&](const CustomSource & s) -> std::unique_ptr<ReadBufferFromFileBase>
        {
            return s.creator(object, settings, use_ext_buf, /* restrict_seek */ false);
        }
    }, source->source);
}

bool ReadPipeline::usesMemoryCache() const
{
    if (!memory_cache || !memory_cache->page_cache_settings.cache)
        return false;

    /// The page cache addresses the file by absolute offset and needs a known size:
    /// `CachedInMemoryReadBufferFromFile` reads `in_->getFileSize()` up front and uses it for
    /// every range computation. An object served without `Content-Length` arrives with
    /// `UnknownSize`, so wrapping it would throw `UNKNOWN_FILE_SIZE` before any bytes are read.
    /// Skip the page cache for such objects and stream them directly, mirroring the
    /// `canUseFilesystemCache` guard applied to the filesystem cache stages. The object storage
    /// source already disables the page cache for unknown-size objects up front; this also covers
    /// the `DiskObjectStorage` read path (e.g. a `web_index` disk entry whose origin served no
    /// `Content-Length`), which enables the page cache without checking object size.
    for (const auto & object : source->objects)
    {
        if (object.bytes_size == StoredObject::UnknownSize)
            return false;
    }

    return true;
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::wrapMemoryCache(std::unique_ptr<ReadBufferFromFileBase> impl) const
{
    /// -- Stage 4: Memory cache --
    if (!usesMemoryCache())
        return impl;

    /// The key has the version of the file that `prepareRead` saw, and another file could replace it before the open.
    if (const auto * local_src = std::get_if<LocalFileSource>(&source->source))
    {
        const auto * file = dynamic_cast<const ReadBufferFromFileDescriptor *>(impl.get());
        PlatformFileVersion version;
        if (!file || 0 != platformFileVersionOfDescriptor(file->getFD(), version) || local_src->version != version)
            return impl;
    }

    PageCacheFile cache_file;
    if (memory_cache->custom_cache_path)
    {
        cache_file.path = *memory_cache->custom_cache_path;
        if (memory_cache->custom_file_version)
            cache_file.file_version = *memory_cache->custom_file_version;
    }
    else
    {
        const auto & first_object = source->objects.at(0);
        cache_file.path = memory_cache->cache_path_prefix + first_object.remote_path;
    }

    return std::make_unique<CachedInMemoryReadBufferFromFile>(
        cache_file, memory_cache->page_cache_settings.cache, std::move(impl), memory_cache->page_cache_settings);
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::wrapAsyncPrefetch(std::unique_ptr<ReadBufferFromFileBase> impl) const
{
    /// -- Stage 5: Async prefetch --
    /// Only applied when a caller explicitly requests it via `needAsyncPrefetch`.
    /// Today that's `DiskObjectStorage::prepareRead` (for remote reads with
    /// `remote_fs_method=threadpool` or distributed cache) and
    /// `StorageObjectStorageSource`. Local reads do not use this stage — they
    /// rely on `createReadBufferFromFileBase` (which can itself be async at the
    /// file-descriptor level via `pread_threadpool`/`io_uring`).
    if (!async_prefetch || !async_prefetch->reader)
        return impl;

    const auto & settings = source->read_settings;

    size_t total_size = getTotalSize(source->objects);
    size_t async_buffer_size = settings.remote_fs_settings.buffer_size;
    if (total_size > 0)
        async_buffer_size = std::min(async_buffer_size, total_size);

    size_t min_bytes_for_seek = settings.remote_fs_settings.min_bytes_for_seek;
#if ENABLE_DISTRIBUTED_CACHE
    /// When distributed cache is active, use its min_bytes_for_seek
    /// (typically larger, since seeks within the cache are cheaper).
    if (distributed_cache)
        min_bytes_for_seek = settings.distributed_cache_settings.min_bytes_for_seek;
#endif

    /// When the memory-cache stage is enabled, `AsynchronousBoundedReadBuffer`
    /// detects its `CachedInMemoryReadBufferFromFile` inner buffer and uses
    /// `page_cache_block_size` as the prefetch alignment. That alignment MUST
    /// match the block size the memory-cache stage was configured with,
    /// otherwise prefetches don't line up with cache blocks.
    size_t async_page_cache_block_size = memory_cache
        ? memory_cache->page_cache_settings.block_size
        : settings.page_cache_settings.block_size;

    return std::make_unique<AsynchronousBoundedReadBuffer>(
        std::move(impl),
        *async_prefetch->reader,
        async_buffer_size,
        min_bytes_for_seek,
        settings.priority,
        async_page_cache_block_size,
        settings.enable_filesystem_read_prefetches_log,
        async_prefetch->async_read_counters,
        async_prefetch->prefetches_log);
}

std::unique_ptr<ReadBufferFromFileBase> ReadPipeline::wrapDecryption(std::unique_ptr<ReadBufferFromFileBase> impl) const
{
    /// -- Stage 6: Decryption (may have multiple layers for double encryption) --
    const size_t layers = std::ranges::count_if(decryption_stages, [](const auto & dec) { return dec.key_finder != nullptr; });

    /// Bound the source before reading the headers. Every encryption layer adds a header in front of the data it wraps.
    /// Bounding the header reads to the headers keeps a filesystem cache below from creating a segment for the header
    /// read that spans the caller's range (it aligns segments outward to its boundary). Without such a cache the bound
    /// would only change which bytes a request covers, not the caching, and a view's reads of one file share no stream:
    /// a per-read header bound would make each read start at the file's beginning. So split the header read off only
    /// when a filesystem cache is below; without one, leave the header read as the plain case does.
    const bool cache_below = !filesystem_caches.empty();
    ReadBufferFromFileBase * bounded_source = nullptr;
    if (layers && bound_encryption_header_read && cache_below)
    {
        const size_t headers_size = layers * FileEncryption::Header::kSize;
        impl->setReadUntilPosition(headers_size);
        impl->setReadBounds(0, headers_size);
        bounded_source = impl.get();
    }
    else if (layers && initial_read_until_position)
    {
        impl->setReadUntilPosition(*initial_read_until_position + layers * FileEncryption::Header::kSize);
    }

    /// The header of a file never changes: the cache is only set for disks where every write creates a new blob, so it is
    /// keyed by the blob path. With a cached header the source is not read here, and `ReadBufferFromEncryptedFile` moves it
    /// past the header before its first read. Only for a single layer, whose header is at the front of the first blob, and
    /// for a blob known to hold a header.
    const String * header_cache_key = nullptr;
    if (encryption_header_cache && layers == 1 && source && !source->objects.empty())
    {
        const auto & blob = source->objects.front();
        if (!blob.remote_path.empty() && blob.bytes_size != StoredObject::UnknownSize && blob.bytes_size >= FileEncryption::Header::kSize)
            header_cache_key = &blob.remote_path;
    }

    for (const auto & dec : decryption_stages)
    {
        if (!dec.key_finder)
            continue;

        FileEncryption::Header header;
        if (header_cache_key)
        {
            /// Concurrent readers of a file wait for one of them to read its header, which is checked before it is cached.
            String header_bytes = encryption_header_cache->getOrSet(*header_cache_key, [&]
            {
                String bytes(FileEncryption::Header::kSize, '\0');
                impl->readStrict(bytes.data(), bytes.size());
                ReadBufferFromString in(bytes);
                header.read(in);
                return bytes;
            });
            ReadBufferFromString in(header_bytes);
            header.read(in);
        }
        else if (impl->eof())
        {
            /// Empty encrypted file — no header, return empty buffer.
            return std::make_unique<ReadBufferFromFileDecorator>(
                std::make_unique<ReadBufferFromString>(std::string_view{}), dec.path);
        }
        else
        {
            header.read(*impl);
        }

        auto key = dec.key_finder(header.key_fingerprint, dec.path);

        impl = std::make_unique<ReadBufferFromEncryptedFile>(
            dec.path,
            dec.buffer_size,
            std::move(impl),
            key,
            header);
    }

    /// The header bounds would otherwise stay for the buffer's lifetime and cut the cache's segments of later reads at
    /// their ends. Bounds of the whole file act as none, and a caller sets its own later.
    if (bounded_source)
        bounded_source->setReadBounds(0, bounded_source->getFileSize());
    return impl;
}

String ReadPipeline::describe() const
{
    String result;
    auto append = [&](const char * name)
    {
        if (!result.empty())
            result += " -> ";
        result += name;
    };

    if (source)
    {
        std::visit(Overloaded{
            [&](const ObjectStorageSource &) { append("Source(ObjectStorage)"); },
            [&](const LocalFileSource &) { append("Source(LocalFile)"); },
            [&](const BackupSource &) { append("Source(Backup)"); },
            [&](const CustomSource &) { append("Source(Custom)"); }
        }, source->source);
    }
    for (size_t i = 0; i < filesystem_caches.size(); ++i)
        append("FilesystemCache");
    if (gather)
        append("Gather");
    if (distributed_cache)
        append("DistributedCache");
    if (memory_cache)
        append("MemoryCache");
    if (async_prefetch)
        append("AsyncPrefetch");
    if (!decryption_stages.empty())
        append("Decrypt");

    return result.empty() ? "(empty)" : result;
}

ReadPipeline ReadPipeline::clone() const
{
    return *this;
}

const StoredObjects & ReadPipeline::getStoredObjects() const
{
    if (!source)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ReadPipeline: source stage is not set");
    return source->objects;
}

}
