#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Common/CurrentThread.h>
#include <Common/setThreadName.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ObjectStorageKey.h>
#include <Common/FullyQualifiedObjectPath.h>

#if USE_AWS_S3

#include <IO/S3Common.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIteratorAsync.h>

#include <Common/ProxyConfigurationResolverProvider.h>
#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Disks/IO/AsynchronousBoundedReadBuffer.h>
#include <Disks/IO/ThreadPoolRemoteFSReader.h>
#include <Disks/IO/getThreadPoolReader.h>
#include <IO/WriteBufferFromS3.h>
#include <IO/ReadBufferFromS3.h>
#include <IO/S3/getObjectInfo.h>
#include <IO/S3/copyS3File.h>
#include <IO/S3/deleteFileFromS3.h>
#include <Interpreters/Context.h>
#include <Common/quoteString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Core/Settings.h>
#include <Common/BlobStorageLogWriter.h>
#include <IO/WriteBufferFromString.h>
#include <IO/copyData.h>

#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>

#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/MultiVersion.h>
#include <Common/Macros.h>

#include <ranges>

#include <aws/s3/model/Tag.h>
#include <aws/s3/model/Tagging.h>

namespace ProfileEvents
{
    extern const Event S3ListObjects;
    extern const Event DiskS3DeleteObjects;
    extern const Event DiskS3ListObjects;
}

namespace CurrentMetrics
{
    extern const Metric ObjectStorageS3Threads;
    extern const Metric ObjectStorageS3ThreadsActive;
    extern const Metric ObjectStorageS3ThreadsScheduled;
}

namespace DB::FailPoints
{
    extern const char object_storage_force_refresh_callback_success[];
}


namespace DB
{
namespace Setting
{
    extern const SettingsBool s3_validate_request_settings;
}

namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsString region;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsUInt64 list_object_keys_size;
    extern const S3RequestSettingsUInt64 objects_chunk_size_to_delete;
}


namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

template <typename Result, typename Error>
void throwIfError(const Aws::Utils::Outcome<Result, Error> & response)
{
    if (!response.IsSuccess())
    {
        const auto & err = response.GetError();
        throw S3Exception(
            fmt::format("{} (Code: {}, S3 exception: '{}')",
                        err.GetMessage(), static_cast<size_t>(err.GetErrorType()), err.GetExceptionName()),
            err.GetErrorType());
    }
}

template <typename Result, typename Error, typename... Args>
void throwIfError(const Aws::Utils::Outcome<Result, Error> & response, fmt::format_string<Args...> context_fmt, Args &&... args)
{
    if (!response.IsSuccess())
    {
        const auto & err = response.GetError();
        throw S3Exception(
            fmt::format("{} (Code: {}, S3 exception: '{}'), {}",
                        err.GetMessage(), static_cast<size_t>(err.GetErrorType()), err.GetExceptionName(),
                        fmt::format(context_fmt, std::forward<Args>(args)...)),
            err.GetErrorType());
    }
}

template <typename Result, typename Error>
void logIfError(const Aws::Utils::Outcome<Result, Error> & response, std::function<String()> && msg)
{
    try
    {
        throwIfError(response);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, msg());
    }
}

}

namespace
{

class S3IteratorAsync final : public IObjectStorageIteratorAsync
{
public:
    S3IteratorAsync(
        const std::string & bucket_,
        const std::string & path_prefix,
        std::shared_ptr<const S3::Client> client_,
        size_t max_list_size,
        bool with_tags_,
        const std::optional<std::string> & start_after_,
        const std::string & version_id_)
        : IObjectStorageIteratorAsync(
            CurrentMetrics::ObjectStorageS3Threads,
            CurrentMetrics::ObjectStorageS3ThreadsActive,
            CurrentMetrics::ObjectStorageS3ThreadsScheduled,
            ThreadName::S3_LIST_POOL)
        , client(client_)
        , request(std::make_unique<S3::ListObjectsV2Request>())
        , with_tags(with_tags_)
        , reads_explicit_version(!version_id_.empty())
        , start_after_set(start_after_.has_value() && !start_after_->empty())
        , description(fmt::format("Bucket: {}, Prefix: {}", bucket_, path_prefix))
    {
        request->SetBucket(bucket_);
        request->SetPrefix(path_prefix);
        request->SetMaxKeys(static_cast<int>(max_list_size));
        if (start_after_set)
            request->SetStartAfter(*start_after_);
    }

    ~S3IteratorAsync() override
    {
        /// Deactivate background threads before resetting the request to avoid data race.
        deactivate();
        request.reset();
        client.reset();
    }

private:
    /// Not read off `request`: the listing worker mutates and sometimes replaces it while this runs.
    std::string describeListing() const override { return description; }

    bool getBatchAndCheckNext(RelativePathsWithMetadata & batch) override
    {
        ProfileEvents::increment(ProfileEvents::S3ListObjects);
        ProfileEvents::increment(ProfileEvents::DiskS3ListObjects);

        auto outcome = client->ListObjectsV2(*request);

        /// Outcome failure will be handled on the caller side.
        if (outcome.IsSuccess())
        {
            const auto next_continuation_token = outcome.GetResult().GetNextContinuationToken();
            if (start_after_set)
            {
                /// StartAfter should only be sent on the first request. AWS SDK doesn't provide
                /// a way to clear "has been set" flag, so we rebuild request for pagination.
                auto paginated_request = std::make_unique<S3::ListObjectsV2Request>();
                paginated_request->SetBucket(request->GetBucket());
                paginated_request->SetPrefix(request->GetPrefix());
                paginated_request->SetMaxKeys(request->GetMaxKeys());
                paginated_request->SetContinuationToken(next_continuation_token);
                request = std::move(paginated_request);
                start_after_set = false;
            }
            else
            {
                request->SetContinuationToken(next_continuation_token);
            }

            auto objects = outcome.GetResult().GetContents();
            for (const auto & object : objects)
            {
                /// The listing describes the current version of each object, but the objects are read at the version
                /// selected by `?versionId=`, whose size can differ (and the size bounds the read). So the metadata
                /// is left unset, to be requested with a `HEAD` of the selected version where it is needed.
                if (reads_explicit_version)
                {
                    batch.emplace_back(std::make_shared<RelativePathWithMetadata>(String(object.GetKey())));
                    continue;
                }

                ObjectMetadata metadata{
                    .size_bytes = static_cast<uint64_t>(object.GetSize()),
                    .last_modified = Poco::Timestamp::fromEpochTime(object.GetLastModified().Seconds()),
                    .etag = String(object.GetETag()),
                    .version_id = {},
                    .tags = {},
                    .attributes = {},
                };
                if (with_tags)
                    metadata.tags = S3::getObjectTags(*client, request->GetBucket(), object.GetKey());
                batch.emplace_back(std::make_shared<RelativePathWithMetadata>(String(object.GetKey()), std::move(metadata)));
            }

            /// It returns false when all objects were returned
            return outcome.GetResult().GetIsTruncated();
        }

        throw S3Exception(outcome.GetError().GetErrorType(),
                          "Could not list objects in bucket {} with prefix {}, S3 exception: {}, message: {}",
                          quoteString(request->GetBucket()), quoteString(request->GetPrefix()),
                          backQuote(outcome.GetError().GetExceptionName()), quoteString(outcome.GetError().GetMessage()));
    }

    std::shared_ptr<const S3::Client> client;
    std::unique_ptr<S3::ListObjectsV2Request> request;
    const bool with_tags;
    const bool reads_explicit_version;
    bool start_after_set;
    const std::string description;
};

}

std::pair<std::string, std::string> S3ObjectStorage::splitBucketAndKey(const std::string & remote_path) const
{
    if (auto qualified = trySplitFullyQualifiedObjectPath(remote_path))
        return {std::string(qualified->object_namespace), std::string(qualified->key)};

    return {uri.bucket, remote_path};
}

std::map<std::string, StoredObjects> S3ObjectStorage::groupByBucket(const StoredObjects & objects) const
{
    std::map<std::string, StoredObjects> result;
    for (const auto & object : objects)
    {
        auto [bucket, key] = splitBucketAndKey(object.remote_path);
        StoredObject in_bucket = object;
        in_bucket.remote_path = std::move(key);
        result[std::move(bucket)].push_back(std::move(in_bucket));
    }
    return result;
}

bool S3ObjectStorage::exists(const StoredObject & object) const
{
    auto settings_ptr = s3_settings.get();
    const auto [bucket, key] = splitBucketAndKey(object.remote_path);
    return S3::objectExists(*client.get(), bucket, key, {});
}

std::unique_ptr<ReadBufferFromFileBase> S3ObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t>,
    bool use_external_buffer,
    bool restrict_seek) const
{
    auto settings_ptr = s3_settings.get();

    /// A query can override request settings (from its SETTINGS clause or profile). Apply them to a
    /// local copy so they affect only this read and don't stick around for later queries, same as writeObject.
    S3::S3RequestSettings request_settings = settings_ptr->request_settings;
    if (auto query_context = CurrentThread::tryGetQueryContext();
        query_context && !query_context->isBackgroundContext())
    {
        const auto & settings = query_context->getSettingsRef();
        request_settings.updateFromSettings(settings, /* if_changed */ true, settings[Setting::s3_validate_request_settings]);
    }

    BlobStorageLogWriterPtr blob_storage_log;
    if (read_settings.remote_fs_settings.enable_blob_storage_log)
    {
        blob_storage_log = BlobStorageLogWriter::create(disk_name);
        if (blob_storage_log)
            blob_storage_log->local_path = object.local_path;
    }

    const auto [bucket, key] = splitBucketAndKey(object.remote_path);

    return std::make_unique<ReadBufferFromS3>(
        client.get(),
        bucket,
        key,
        uri.version_id,
        request_settings,
        patchSettings(read_settings),
        use_external_buffer,
        /* offset */0,
        /* read_until_position */0,
        restrict_seek,
        /// `bytes_size` may be `StoredObject::UnknownSize` for an object whose size is not known
        /// (for example an HTTP source that omits `Content-Length`). It is a sentinel, not a real
        /// size, so it must map to `std::nullopt` (read to EOF) just like the legacy `0` value —
        /// otherwise `ReadBufferFromS3` treats it as a real size and issues ranged reads forever.
        (object.bytes_size && object.bytes_size != StoredObject::UnknownSize) ? std::optional<size_t>(object.bytes_size) : std::nullopt,
        credentials_refresh_callback,
        std::move(blob_storage_log),
        object.etag);
}

SmallObjectDataWithMetadata S3ObjectStorage::readSmallObjectAndGetObjectMetadata( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    size_t max_size_bytes,
    std::optional<size_t> read_hint) const
{
    auto buffer = readObject(object, read_settings, read_hint);
    SmallObjectDataWithMetadata result;
    WriteBufferFromString out(result.data);
    copyDataMaxBytes(*buffer, out, max_size_bytes);
    out.finalize();

    result.metadata = dynamic_cast<ReadBufferFromS3 *>(buffer.get())->getObjectMetadataFromTheLastRequest();
    return result;
}

std::unique_ptr<WriteBufferFromFileBase> S3ObjectStorage::writeObject( /// NOLINT
    const StoredObject & object,
    WriteMode mode, // S3 doesn't support append, only rewrite
    std::optional<ObjectAttributes> attributes,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    WriteSettings disk_write_settings = IObjectStorage::patchSettings(write_settings);

    if (mode != WriteMode::Rewrite)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "S3 doesn't support append to files");

    S3::S3RequestSettings request_settings = s3_settings.get()->request_settings;
    /// NOTE: For background operations settings are not propagated from session or query. They are taken from
    /// default user's .xml config. It's obscure and unclear behavior. For them it's always better
    /// to rely on settings from disk.
    if (auto query_context = CurrentThread::tryGetQueryContext();
        query_context && !query_context->isBackgroundContext())
    {
        const auto & settings = query_context->getSettingsRef();
        request_settings.updateFromSettings(settings, /* if_changed */ true, settings[Setting::s3_validate_request_settings]);
    }
    else if (const auto global_context = Context::getGlobalContextInstance();
             !global_context || global_context->getSettingsRef()[Setting::s3_validate_request_settings])
    {
        /// A table merges its endpoint section into the stored settings without validating them.
        request_settings.validateUploadSettings();
    }

    ThreadPoolCallbackRunnerUnsafe<void> scheduler;
    if (write_settings.s3_allow_parallel_part_upload)
        scheduler = threadPoolCallbackRunnerUnsafe<void>(getThreadPoolWriter(), ThreadName::REMOTE_FS_WRITE_THREAD_POOL);

    auto blob_storage_log = BlobStorageLogWriter::create(disk_name);
    if (blob_storage_log)
        blob_storage_log->local_path = object.local_path;

    const auto [bucket, key] = splitBucketAndKey(object.remote_path);

    return std::make_unique<WriteBufferFromS3>(
        client.get(),
        bucket,
        key,
        write_settings.use_adaptive_write_buffer ? write_settings.adaptive_write_buffer_initial_size : buf_size,
        request_settings,
        std::move(blob_storage_log),
        attributes,
        std::move(scheduler),
        disk_write_settings);
}


ObjectStorageIteratorPtr S3ObjectStorage::iterate(
    const std::string & path_prefix,
    size_t max_keys,
    bool with_tags,
    const std::optional<std::string> & start_after) const
{
    auto settings_ptr = s3_settings.get();
    if (!max_keys)
        max_keys = settings_ptr->request_settings[S3RequestSetting::list_object_keys_size];
    return std::make_shared<S3IteratorAsync>(uri.bucket, path_prefix, client.get(), max_keys, with_tags, start_after, uri.version_id);
}

size_t S3ObjectStorage::getListObjectsDefaultPageSize() const
{
    return s3_settings.get()->request_settings[S3RequestSetting::list_object_keys_size];
}

size_t S3ObjectStorage::getListedObjectPayloadBytesUpperBound(bool with_tags) const
{
    static constexpr size_t max_key_bytes = 1024;
    /// A quoted 32-character MD5 plus a `-<parts>` suffix is 45 bytes at most; leave room for compatible
    /// storages with slightly longer ones.
    static constexpr size_t max_etag_bytes = 128;
    static constexpr size_t max_tags = 10;
    static constexpr size_t max_tag_bytes = sizeof(ObjectAttributes::value_type) + 4 * (128 + 256);

    size_t bytes = max_key_bytes + max_etag_bytes;
    if (with_tags)
        bytes += max_tags * max_tag_bytes;
    return bytes;
}

void S3ObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    auto settings_ptr = s3_settings.get();

    S3::ListObjectsV2Request request;
    request.SetBucket(uri.bucket);
    request.SetPrefix(path);
    if (max_keys)
        request.SetMaxKeys(static_cast<int>(max_keys));
    else
        request.SetMaxKeys(static_cast<int>(settings_ptr->request_settings[S3RequestSetting::list_object_keys_size]));

    Aws::S3::Model::ListObjectsV2Outcome outcome;
    do
    {
        ProfileEvents::increment(ProfileEvents::S3ListObjects);
        ProfileEvents::increment(ProfileEvents::DiskS3ListObjects);

        outcome = client.get()->ListObjectsV2(request);
        throwIfError(outcome, "while listing objects in bucket '{}' with prefix '{}' on disk '{}'", uri.bucket, path, disk_name);

        auto result = outcome.GetResult();
        auto objects = result.GetContents();

        /// A page can carry no objects while objects still remain: the scan may stop early
        /// inside a partition and report `IsTruncated` together with a continuation token.
        /// `IsTruncated` is the only thing that ends the listing - stopping on an empty page
        /// would silently drop every object after it.
        for (const auto & object : objects)
            children.emplace_back(std::make_shared<RelativePathWithMetadata>(
                String(object.GetKey()),
                ObjectMetadata{
                    .size_bytes = static_cast<uint64_t>(object.GetSize()),
                    .last_modified = Poco::Timestamp::fromEpochTime(object.GetLastModified().Seconds()),
                    .etag = String(object.GetETag()),
                    .version_id = {},
                    .tags = {},
                    .attributes = {},
                }));

        if (objects.empty() && outcome.GetResult().GetIsTruncated())
            LOG_INFO(
                LogFrequencyLimiter(log, 30),
                "Listing returned an empty page while reporting more to come. Bucket: {}, Prefix: {}, Disk: {}",
                uri.bucket, path, disk_name);

        if (max_keys)
        {
            /// `children.size()` is unsigned, so casting only the left operand would leave the
            /// subtraction in `size_t` and the `<= 0` test below would depend on the wrap.
            ssize_t keys_left = static_cast<ssize_t>(max_keys) - static_cast<ssize_t>(children.size());
            if (keys_left <= 0)
                break;
            request.SetMaxKeys(static_cast<int>(keys_left));
        }

        request.SetContinuationToken(outcome.GetResult().GetNextContinuationToken());
    } while (outcome.GetResult().GetIsTruncated());
}

ObjectStorageListResult S3ObjectStorage::listObjectsSingleLevel(
    const std::string & path_prefix,
    const std::string & delimiter,
    size_t max_keys,
    bool with_tags,
    const std::string & start_after,
    const std::string & continuation_token) const
{
    auto settings_ptr = s3_settings.get();

    S3::ListObjectsV2Request request;
    request.SetBucket(uri.bucket);
    request.SetPrefix(path_prefix);
    /// A recursive listing is the request without the `delimiter` parameter, the same one `iterate` sends,
    /// rather than a request with an empty `delimiter`: a bucket policy can depend on the parameter.
    if (!delimiter.empty())
        request.SetDelimiter(delimiter);
    if (max_keys)
        request.SetMaxKeys(static_cast<int>(max_keys));
    else
        request.SetMaxKeys(static_cast<int>(settings_ptr->request_settings[S3RequestSetting::list_object_keys_size]));
    /// `StartAfter` and `ContinuationToken` are mutually exclusive: the token already encodes the
    /// resume position, so `StartAfter` is only meaningful on the first request of a listing.
    if (!continuation_token.empty())
        request.SetContinuationToken(continuation_token);
    else if (!start_after.empty())
        request.SetStartAfter(start_after);

    ProfileEvents::increment(ProfileEvents::S3ListObjects);
    ProfileEvents::increment(ProfileEvents::DiskS3ListObjects);

    auto outcome = client.get()->ListObjectsV2(request);
    /// The message of the serial listing (`S3IteratorAsync`): a failure to list a globbed path reads the
    /// same whichever way the path is listed.
    if (!outcome.IsSuccess())
        throw S3Exception(outcome.GetError().GetErrorType(),
                          "Could not list objects in bucket {} with prefix {}, S3 exception: {}, message: {}",
                          quoteString(uri.bucket), quoteString(path_prefix),
                          backQuote(outcome.GetError().GetExceptionName()), quoteString(outcome.GetError().GetMessage()));

    const auto & result = outcome.GetResult();

    /// The same as in `S3IteratorAsync`: the listing describes the current version of each object, but the
    /// objects are read at the version selected by `?versionId=`, whose size, `ETag` and tags can differ
    /// (and the size bounds the read). So the metadata is left unset, to be requested with a `HEAD` of the
    /// selected version where it is needed.
    const bool reads_explicit_version = !uri.version_id.empty();

    ObjectStorageListResult res;
    for (const auto & object : result.GetContents())
    {
        if (reads_explicit_version)
        {
            res.objects.emplace_back(std::make_shared<RelativePathWithMetadata>(String(object.GetKey())));
            continue;
        }

        ObjectMetadata metadata{
            .size_bytes = static_cast<uint64_t>(object.GetSize()),
            .last_modified = Poco::Timestamp::fromEpochTime(object.GetLastModified().Seconds()),
            .etag = String(object.GetETag()),
            .version_id = {},
            .tags = {},
            .attributes = {},
        };
        if (with_tags)
            metadata.tags = S3::getObjectTags(*client.get(), uri.bucket, object.GetKey());
        res.objects.emplace_back(std::make_shared<RelativePathWithMetadata>(String(object.GetKey()), std::move(metadata)));
    }

    for (const auto & common_prefix : result.GetCommonPrefixes())
        res.common_prefixes.emplace_back(common_prefix.GetPrefix());

    res.is_truncated = result.GetIsTruncated();
    if (res.is_truncated)
        res.next_continuation_token = String(result.GetNextContinuationToken());

    return res;
}

void S3ObjectStorage::removeObjectImpl(const StoredObject & object, bool if_exists)
{
    auto blob_storage_log = BlobStorageLogWriter::create(disk_name);
    const auto [bucket, key] = splitBucketAndKey(object.remote_path);

    /// An `ETag` on the `StoredObject` pins the delete to that generation with `If-Match`, so an
    /// overwritten object is left in place with `FILE_CHANGED_DURING_READ`.
    deleteFileFromS3(client.get(), bucket, key, if_exists,
                      blob_storage_log, object.local_path, object.bytes_size,
                      ProfileEvents::DiskS3DeleteObjects, object.etag);
}

void S3ObjectStorage::removeObjectsImpl(const StoredObjects & objects, bool if_exists, StoredObjects * successful_objects)
{
    if (objects.empty())
        return;

    auto settings_ptr = s3_settings.get();

    Strings successful_keys;

    auto collect_results = [&]()
    {
        if (successful_objects)
        {
            UnorderedSetWithMemoryTracking<std::string_view> successful_keys_set(successful_keys.begin(), successful_keys.end());

            for (const auto & object : objects)
            {
                if (successful_keys_set.contains(object.remote_path))
                    successful_objects->emplace_back(object);
            }
        }
    };

    try
    {
        for (const auto & [bucket, objects_in_bucket] : groupByBucket(objects))
        {
            Strings keys = collectRemotePaths(objects_in_bucket);

            /// The objects that name a generation are deleted pinned to it, see `removeObjectImpl`.
            Strings etags_to_match;
            if (std::ranges::any_of(objects_in_bucket, [](const StoredObject & object) { return !object.etag.empty(); }))
            {
                etags_to_match.reserve(objects_in_bucket.size());
                for (const auto & object : objects_in_bucket)
                    etags_to_match.push_back(object.etag);
            }

            auto blob_storage_log = BlobStorageLogWriter::create(disk_name);
            Strings local_paths_for_blob_storage_log;
            VectorWithMemoryTracking<size_t> file_sizes_for_blob_storage_log;
            if (blob_storage_log)
            {
                local_paths_for_blob_storage_log.reserve(objects_in_bucket.size());
                file_sizes_for_blob_storage_log.reserve(objects_in_bucket.size());
                for (const auto & object : objects_in_bucket)
                {
                    local_paths_for_blob_storage_log.push_back(object.local_path);
                    file_sizes_for_blob_storage_log.push_back(object.bytes_size);
                }
            }

            deleteFilesFromS3(client.get(), bucket, keys, if_exists,
                              s3_capabilities, settings_ptr->request_settings, settings_ptr->request_settings[S3RequestSetting::objects_chunk_size_to_delete],
                              blob_storage_log, local_paths_for_blob_storage_log, file_sizes_for_blob_storage_log,
                              ProfileEvents::DiskS3DeleteObjects,
                              &successful_keys,
                              etags_to_match);
        }
    }
    catch (...)
    {
        collect_results();
        throw;
    }

    collect_results();
}

void S3ObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    removeObjectImpl(object, true);
}

void S3ObjectStorage::removeObjectVersionIfExists(const StoredObject & object, const String & version_id)
{
    auto blob_storage_log = BlobStorageLogWriter::create(disk_name);
    const auto [bucket, key] = splitBucketAndKey(object.remote_path);

    /// The version names one generation by itself, so the delete carries no `If-Match` of its own.
    deleteFileFromS3(client.get(), bucket, key, /*if_exists=*/true,
                     blob_storage_log, object.local_path, object.bytes_size,
                     ProfileEvents::DiskS3DeleteObjects, /*etag_to_match=*/{}, version_id);
}

void S3ObjectStorage::removeObjectsIfExist( /// NOLINT
    const StoredObjects & objects,
    StoredObjects * successful_objects)
{
    removeObjectsImpl(objects, true, successful_objects);
}

static void putObjectsTagOnS3(
    const std::shared_ptr<const S3::Client> & s3_client,
    const String & bucket,
    const StoredObjects & objects,
    const String & tag_key,
    const String & tag_value,
    StoredObjects * successful_objects
)
{
    auto log = getLogger("putObjectsTagOnS3");

    for (const StoredObject & object : objects)
    {
        const String & object_key = object.remote_path;

        S3::GetObjectTaggingRequest get_request;
        get_request.SetBucket(bucket);
        get_request.SetKey(object_key);

        auto get_outcome = s3_client->GetObjectTagging(get_request);
        if (!get_outcome.IsSuccess())
        {
            const auto & err = get_outcome.GetError();
            throw S3Exception(err.GetErrorType(), "{} (Code: {}) while getting tagging of S3 object path {}",
                              err.GetMessage(), static_cast<size_t>(err.GetErrorType()), object_key);
        }
        const auto & get_result = get_outcome.GetResult();
        const Aws::Vector<Aws::S3::Model::Tag> & existing_tag_set = get_result.GetTagSet();
        const bool present = (
            std::find_if(
                existing_tag_set.begin(),
                existing_tag_set.end(),
                [&] (const Aws::S3::Model::Tag& tag)
                {
                    return std::string_view(tag.GetKey()) == tag_key && std::string_view(tag.GetValue()) == tag_value;
                })
            != existing_tag_set.end());
        if (present)
        {
            if (successful_objects)
                successful_objects->emplace_back(object);

            LOG_TRACE(log, "S3 object path {} skipped as it already had the tag {}={}", object_key, tag_key, tag_value);
            continue;
        }
        Aws::Vector<Aws::S3::Model::Tag> tag_set = existing_tag_set;
        tag_set.push_back(Aws::S3::Model::Tag()
            .WithKey(tag_key)
            .WithValue(tag_value));

        S3::PutObjectTaggingRequest put_request;
        put_request.SetBucket(bucket);
        put_request.SetKey(object_key);
        put_request.SetTagging(Aws::S3::Model::Tagging().WithTagSet(tag_set));

        auto put_outcome = s3_client->PutObjectTagging(put_request);

        if (put_outcome.IsSuccess())
        {
            LOG_TRACE(log, "Tags of S3 object {} updated", object_key);

            if (successful_objects)
                successful_objects->emplace_back(object);
        }
        else
        {
            const auto & err = put_outcome.GetError();
            throw S3Exception(err.GetErrorType(), "{} (Code: {}) while putting tagging on S3 object {}",
                              err.GetMessage(), static_cast<size_t>(err.GetErrorType()), object_key);
        }
    }

}

void S3ObjectStorage::tagObjects( /// NOLINT
    const StoredObjects & objects,
    const std::string & tag_key,
    const std::string & tag_value,
    StoredObjects * successful_objects)
{
    for (const auto & [bucket, objects_in_bucket] : groupByBucket(objects))
        putObjectsTagOnS3(client.get(), bucket, objects_in_bucket, tag_key, tag_value, successful_objects);
}

std::optional<ObjectMetadata> S3ObjectStorage::tryGetObjectMetadata(const std::string & path, bool with_tags) const
{
    /// The metadata must describe the version that `readObject` reads (`?versionId=`), not the current one:
    /// its size bounds the read (e.g. with the small-file prefetch).
    return tryGetObjectVersionMetadata(path, uri.version_id, with_tags);
}

std::optional<ObjectMetadata> S3ObjectStorage::tryGetObjectVersionMetadata(const std::string & path, const String & version_id, bool with_tags) const
{
    auto settings_ptr = s3_settings.get();
    const auto [bucket, key] = splitBucketAndKey(path);
    auto object_info = S3::getObjectInfoIfExists(*client.get(), bucket, key, version_id, /* with_metadata= */ true, with_tags);

    if (object_info.size == 0 && object_info.last_modification_time == 0 && object_info.metadata.empty())
        return {};

    ObjectMetadata result;
    result.size_bytes = object_info.size;
    result.is_size_known = object_info.is_size_known;
    result.is_server_side_decompressed = object_info.is_server_side_decompressed;
    result.last_modified = Poco::Timestamp::fromEpochTime(object_info.last_modification_time);
    result.etag = object_info.etag;
    result.version_id = object_info.version_id;
    result.tags = object_info.tags;
    result.attributes = object_info.metadata;

    return result;
}

ObjectMetadata S3ObjectStorage::getObjectMetadata(const std::string & path, bool with_tags) const
{
    auto settings_ptr = s3_settings.get();
    const auto [bucket, key] = splitBucketAndKey(path);
    S3::ObjectInfo object_info;
    /// Of the version that `readObject` reads (`?versionId=`), see `tryGetObjectMetadata`.
    try
    {
        object_info = S3::getObjectInfo(*client.get(), bucket, key, uri.version_id, /*with_metadata=*/ true, /*with_tags=*/ with_tags);
    }
    catch (DB::Exception & e)
    {
        bool updated = false;
        if (credentials_refresh_callback)
        {
            auto new_client = credentials_refresh_callback();
            if (new_client)
            {
                client.set(std::move(new_client));
                object_info = S3::getObjectInfo(*client.get(), bucket, key, uri.version_id, /*with_metadata=*/ true, /*with_tags=*/ with_tags);
                updated = true;
            }
        }
        if (!updated)
        {
            e.addMessage("while reading '{}' in bucket '{}' on disk '{}'", key, bucket, disk_name);
            throw;
        }
    }

    ObjectMetadata result;
    result.size_bytes = object_info.size;
    result.is_size_known = object_info.is_size_known;
    result.is_server_side_decompressed = object_info.is_server_side_decompressed;
    result.last_modified = Poco::Timestamp::fromEpochTime(object_info.last_modification_time);
    result.etag = object_info.etag;
    result.version_id = object_info.version_id;
    result.tags = std::move(object_info.tags);
    result.attributes = object_info.metadata;

    return result;
}

void S3ObjectStorage::copyObjectToAnotherObjectStorage( // NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    IObjectStorage & object_storage_to,
    std::optional<ObjectAttributes> object_to_attributes)
{
    /// Shortcut for S3
    if (auto * dest_s3 = dynamic_cast<S3ObjectStorage * >(&object_storage_to); dest_s3 != nullptr)
    {
        auto current_client = dest_s3->client.get();
        auto settings_ptr = s3_settings.get();
        const auto [src_bucket, src_key] = splitBucketAndKey(object_from.remote_path);
        const auto [dest_bucket, dest_key] = dest_s3->splitBucketAndKey(object_to.remote_path);
        auto size = S3::getObjectSize(*client.get(), src_bucket, src_key, {});
        auto scheduler = threadPoolCallbackRunnerUnsafe<void>(getThreadPoolWriter(), ThreadName::S3_COPY_POOL);
        const auto read_settings_to_use = patchSettings(read_settings);
        auto blob_storage_log = BlobStorageLogWriter::create(dest_s3->disk_name);
        if (blob_storage_log)
            blob_storage_log->local_path = object_to.local_path;

        try
        {
            copyS3File(
                /*src_s3_client=*/current_client,
                /*src_bucket=*/src_bucket,
                /*src_key=*/src_key,
                /*src_size=*/size,
                /*dest_s3_client=*/current_client,
                /*dest_bucket=*/dest_bucket,
                /*dest_key=*/dest_key,
                settings_ptr->request_settings,
                read_settings_to_use,
                blob_storage_log,
                scheduler,
                [&, this]{ return readObject(object_from, read_settings_to_use);},
                object_to_attributes);
            return;
        }
        catch (S3Exception & exc)
        {
            /// If authentication/permissions error occurs then fallthrough to copy with buffer.
            if (exc.getS3ErrorCode() != Aws::S3::S3Errors::ACCESS_DENIED)
                throw;
            else
            {
                bool updated = false;
                if (credentials_refresh_callback)
                {
                    auto new_client = credentials_refresh_callback();
                    if (new_client)
                    {
                        updated = true;
                        client.set(std::move(new_client));
                    }
                }
                if (!updated)
                    throw;
            }
            LOG_WARNING(getLogger("S3ObjectStorage"),
                "S3-server-side copy object from the disk {} to the disk {} can not be performed: {}\n",
                getName(), dest_s3->getName(), exc.what());
        }
    }

    IObjectStorage::copyObjectToAnotherObjectStorage(object_from, object_to, read_settings, write_settings, object_storage_to, object_to_attributes);
}

void S3ObjectStorage::copyObject( // NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::optional<ObjectAttributes> object_to_attributes)
{
    auto current_client = client.get();
    auto settings_ptr = s3_settings.get();
    const bool guarded_copy = !write_settings.object_storage_write_if_none_match.empty();
    const auto [src_bucket, src_key] = splitBucketAndKey(object_from.remote_path);
    const auto [dest_bucket, dest_key] = splitBucketAndKey(object_to.remote_path);

    try
    {
        /// A caller that has already inspected the source names the version it saw, so this lookup and
        /// everything it feeds describe that generation rather than whatever the key points at now.
        const String & pinned_version_id = write_settings.object_storage_copy_source_version_id;
        /// A guarded copy always creates the destination anew. An unguarded one may still do so (the native copy is disabled,
        /// the file takes a multipart copy, or `CopyObject` falls back), which `copyS3File` decides, so it is given the
        /// properties of the source whenever the caller wants them kept and restates them only on those requests.
        const bool restates_source_properties = guarded_copy || write_settings.object_storage_copy_preserve_source_properties;
        auto source_info = S3::getObjectInfo(
            *current_client, src_bucket, src_key, pinned_version_id,
            /*with_metadata=*/restates_source_properties && !object_to_attributes.has_value(), /*with_tags=*/false);
        /// Everything below must describe the generation this HEAD saw, so a same-key re-upload cannot
        /// mix another version's bytes into a guarded copy. Empty on unversioned buckets.
        const String source_version_id
            = pinned_version_id.empty() ? (guarded_copy ? source_info.version_id : String{}) : pinned_version_id;
        /// Pin to the caller's provenance `ETag` if given, else the source's own `ETag`; one value, so the
        /// native copy and the read-and-write fallback use the same generation.
        const String source_if_match = write_settings.object_storage_copy_source_if_match.empty()
            ? object_from.etag
            : write_settings.object_storage_copy_source_if_match;
        /// A guarded copy re-uploads the object, so the tags are read explicitly rather than through the
        /// `HeadObject` tag count, which restricted credentials do not get to see.
        std::optional<ObjectAttributes> source_tags;
        if (guarded_copy && write_settings.object_storage_copy_preserve_source_tags)
            source_tags = S3::getObjectTags(*current_client, src_bucket, src_key, source_version_id);
        /// An unguarded copy reads them only if it gets to a request that has to restate them. By then it may hold the
        /// bytes of the object already, so the tags are checked to belong to the generation those bytes were read from.
        std::function<ObjectAttributes()> source_tags_reader;
        if (!guarded_copy && restates_source_properties && write_settings.object_storage_copy_preserve_source_tags)
            source_tags_reader = [&]
            {
                return S3::getObjectTagsOfGeneration(*current_client, src_bucket, src_key, source_version_id, source_if_match);
            };
        auto scheduler = threadPoolCallbackRunnerUnsafe<void>(getThreadPoolWriter(), ThreadName::S3_COPY_POOL);
        const auto read_settings_to_use = patchSettings(read_settings);
        auto blob_storage_log = BlobStorageLogWriter::create(disk_name);
        if (blob_storage_log)
            blob_storage_log->local_path = object_to.local_path;

        copyS3File(
            /*src_s3_client=*/current_client,
            /*src_bucket=*/src_bucket,
            /*src_key=*/src_key,
            /*src_size=*/source_info.size,
            /*dest_s3_client=*/current_client,
            /*dest_bucket=*/dest_bucket,
            /*dest_key=*/dest_key,
            settings_ptr->request_settings,
            read_settings_to_use,
            blob_storage_log,
            scheduler,
            [&, this]() -> std::unique_ptr<SeekableReadBuffer>
            {
                if (source_version_id.empty() && source_if_match.empty())
                    return readObject(object_from, read_settings_to_use);
                /// The read-write fallback carries no copy-source condition, so pin the read itself:
                /// `ReadBufferFromS3` checks every response ETag against the expected one.
                return std::make_unique<ReadBufferFromS3>(
                    current_client, src_bucket, src_key, source_version_id,
                    settings_ptr->request_settings, read_settings_to_use,
                    /*use_external_buffer=*/false, /*offset=*/0, /*read_until_position=*/0, /*restricted_seek=*/false,
                    /*file_size=*/std::nullopt, credentials_refresh_callback,
                    /*blob_storage_log=*/nullptr, /*expected_etag=*/source_if_match);
            },
            object_to_attributes,
            S3CopyFileSettings{
                .if_none_match = write_settings.object_storage_write_if_none_match,
                .source_headers = restates_source_properties ? std::optional<S3::ObjectHeaders>{source_info.headers}
                                                             : std::optional<S3::ObjectHeaders>{},
                .source_metadata = restates_source_properties && !object_to_attributes.has_value()
                    ? std::optional<ObjectAttributes>{source_info.metadata}
                    : std::optional<ObjectAttributes>{},
                .source_tags = std::move(source_tags),
                .source_tags_reader = std::move(source_tags_reader),
                .source_if_match = source_if_match,
                .source_version_id = source_version_id});
    }
    catch (Exception & e)
    {
        e.addMessage(fmt::format("While copying '{}' to '{}' on disk {}", object_from.remote_path, object_to.remote_path, disk_name));
        throw;
    }
}

void S3ObjectStorage::shutdown()
{
    /// This call stops any next retry attempts for ongoing S3 requests.
    /// If S3 request is failed and the method below is executed S3 client immediately returns the last failed S3 request outcome.
    /// If S3 is healthy nothing wrong will be happened and S3 requests will be processed in a regular way without errors.
    /// This should significantly speed up shutdown process if S3 is unhealthy.
    const_cast<S3::Client &>(*client.get()).DisableRequestProcessing();
}

void S3ObjectStorage::startup()
{
    /// Need to be enabled if it was disabled during shutdown() call.
    const_cast<S3::Client &>(*client.get()).EnableRequestProcessing();
}

void S3ObjectStorage::applyNewSettings(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    ContextPtr context,
    const ApplyNewSettingsOptions & options)
{
    /// The client is shared by all sessions and a query uses it after this call, so a session never changes its
    /// restriction mode (`s3_allow_server_credentials_in_user_queries`): a restricted session may not use a client
    /// built with the opt-in, and a client built restricted stays restricted. Only a forced rebuild (config reload,
    /// or a rebuild by the server itself) follows the given context. Server disks are never restricted.
    const bool session_restricts = !for_disk_s3 && context->shouldRestrictUserQueryS3Credentials();
    if (!options.force_client_rebuild)
        checkSessionMayUseServerCredentials(context);
    const bool restricts_now = options.force_client_rebuild ? session_restricts : (!for_disk_s3 && client_restricts_server_credentials);
    const bool restriction_mode_changed = client_restricts_server_credentials != restricts_now;

    std::unique_ptr<S3Settings> settings_from_config = std::make_unique<S3Settings>();
    const bool validate_settings = context->getSettingsRef()[Setting::s3_validate_request_settings];

    /// A table and a disk reload are validated below.
    settings_from_config->loadFromConfigForObjectStorage(
        config, config_prefix, context->getSettingsRef(), uri.uri.getScheme(),
        /* validate_settings */ for_disk_s3 && !options.server_disk_reload && validate_settings);

    auto modified_settings = std::make_unique<S3Settings>(*s3_settings.get());
    /// Merging below only adds the fields a layer sets, so credentials removed from the config would be kept.
    if (options.server_disk_reload)
        modified_settings->auth_settings = S3::S3AuthSettings();

    /// Static configurations keep their resolved authentication settings when a session change rebuilds the client.
    /// So does a restricted client: the parsing of a restricted query dropped the server's authentication material
    /// (`role_arn`, headers, GCP OAuth) from its settings, and the config must not bring it back.
    const bool merge_auth_from_config = options.allow_client_change && !restricts_now;
    auto apply_endpoint_settings = [&]
    {
        if (auto endpoint_settings = context->getStorageS3Settings().getSettings(uri.uri.toString(), context->getUserName()))
        {
            if (merge_auth_from_config)
                modified_settings->auth_settings.updateIfChanged(endpoint_settings->auth_settings);
            modified_settings->request_settings.updateIfChanged(endpoint_settings->request_settings);
        }
    };

    auto apply_config_settings = [&]
    {
        if (merge_auth_from_config)
            modified_settings->auth_settings.updateIfChanged(settings_from_config->auth_settings);
        modified_settings->request_settings.updateIfChanged(settings_from_config->request_settings);
    };

    /// When a setting is given both in the general config and for a specific endpoint, the more specific
    /// one should win. For a disk the config is the disk's own section (more specific than an endpoint
    /// block), so apply it last. For S3/S3Queue tables the config is the general <s3> section (less
    /// specific than an endpoint block), so apply the endpoint last instead. Whichever is applied last wins.
    if (for_disk_s3)
    {
        apply_endpoint_settings();
        apply_config_settings();
    }
    else
    {
        apply_config_settings();
        apply_endpoint_settings();
    }

    for (const auto & [name, value] : options.explicit_request_settings)
        modified_settings->request_settings.setByName(name, value);

    if (validate_settings)
    {
        if (options.server_disk_reload)
        {
            try
            {
                settings_from_config->request_settings.validateUploadSettings();
                modified_settings->request_settings.validateUploadSettings();
            }
            catch (const Exception & e)
            {
                /// Not rethrown: the rest of the config reload must still be applied, including the new authentication
                /// settings of this disk, so its client is rebuilt below.
                LOG_ERROR(log, "The new S3 request settings of disk {} were not applied, it keeps its current ones: {}", disk_name, e.message());
                modified_settings->request_settings = S3::S3RequestSettings(s3_settings.get()->request_settings);
            }
        }
        else if (!for_disk_s3 && context->hasQueryContext() && !context->isBackgroundContext())
        {
            /// The check of readObject and writeObject, done before the query settings are stored in the table.
            auto request_settings = modified_settings->request_settings;
            request_settings.updateFromSettings(context->getSettingsRef(), /* if_changed */ true);
        }
    }

    modified_settings->request_settings.proxy_resolver = DB::ProxyConfigurationResolverProvider::getFromOldSettingsFormat(
        ProxyConfiguration::protocolFromString(uri.uri.getScheme()), config_prefix, config);

    ContextPtr client_context = context;
    if (restricts_now && !session_restricts)
    {
        auto restricted_context = Context::createCopy(context);
        restricted_context->setSetting("s3_allow_server_credentials_in_user_queries", Field{false});
        client_context = std::move(restricted_context);
    }

    auto current_settings = s3_settings.get();
    /// The client is rebuilt only when a setting it is built from changes (see `S3Settings::hasChangesAffectingClient`):
    /// this method may run on every query of a table (see `StorageObjectStorageConfiguration::update`), including a
    /// table working on a copy of a server disk's object storage. Changes the settings comparison does not cover (the
    /// proxy resolver is re-created from the config on every call) reach the client only on a forced rebuild, which
    /// the config reload of a server disk requests (see `DiskObjectStorage::applyNewSettings`).
    ///
    /// The restriction mode changes only on a forced rebuild, or once for a server disk, whose initial mode is restricted.
    if ((options.allow_client_change && current_settings->hasChangesAffectingClient(*modified_settings))
        || restriction_mode_changed
        || options.force_client_rebuild)
    {
        auto new_client = getClient(uri, *modified_settings, client_context, for_disk_s3, disk_name);
        client.set(std::move(new_client));
        client_restricts_server_credentials = restricts_now;
    }
    s3_settings.set(std::move(modified_settings));
}

void S3ObjectStorage::checkSessionMayUseServerCredentials(const ContextPtr & context) const
{
    /// The settings of such a client may hold server-derived material (a `role_arn`, headers) that only the parsing
    /// of a restricted query drops, so it is refused as a whole.
    if (!for_disk_s3 && !client_restricts_server_credentials && context->shouldRestrictUserQueryS3Credentials())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "This S3 storage was created with `s3_allow_server_credentials_in_user_queries` enabled, so it may use the "
            "server's credentials, and the setting is disabled for this session");
}

ObjectStoragePtr S3ObjectStorage::cloneImpl() const
{
    /// `S3::Client::clone` builds an equivalent client sharing no mutable state with the
    /// original, so the copy can later rebuild its client without affecting this storage.
    return std::make_shared<S3ObjectStorage>(
        client.get()->clone(),
        std::make_unique<S3Settings>(*s3_settings.get()),
        uri,
        s3_capabilities,
        key_generator,
        disk_name,
        for_disk_s3,
        credentials_refresh_callback,
        client_restricts_server_credentials.load());
}

ObjectStorageKeyGeneratorPtr S3ObjectStorage::createKeyGenerator() const
{
    if (!key_generator)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Key generator is not set");

    return key_generator;
}

std::shared_ptr<const S3::Client> S3ObjectStorage::getS3StorageClient()
{
    return client.get();
}

std::shared_ptr<const S3::Client> S3ObjectStorage::tryGetS3StorageClient()
{
    return client.get();
}

std::unique_ptr<S3Settings> S3ObjectStorage::getS3SettingsForExternalClients() const
{
    auto client_ptr = client.get();
    auto credentials = client_ptr->getCredentials();

    auto result = std::make_unique<S3Settings>(*s3_settings.get());
    result->auth_settings = S3::S3AuthSettings();
    result->auth_settings[S3AuthSetting::access_key_id] = credentials.GetAWSAccessKeyId();
    result->auth_settings[S3AuthSetting::secret_access_key] = credentials.GetAWSSecretKey();
    result->auth_settings[S3AuthSetting::session_token] = credentials.GetSessionToken();
    result->auth_settings[S3AuthSetting::region] = client_ptr->getRegion();

    auto gcs_token = client_ptr->getGCSOAuthToken();
    if (!gcs_token.empty())
    {
        result->auth_settings.headers.push_back(
            {"Authorization", fmt::format("Bearer {}", gcs_token)});
    }

    return result;

}

bool S3ObjectStorage::tryRefreshCredentialsViaCallback()
{
    fiu_do_on(FailPoints::object_storage_force_refresh_callback_success, { return true; });

    if (!credentials_refresh_callback)
        return false;
    auto new_client = credentials_refresh_callback();
    if (!new_client)
        return false;
    client.set(std::move(new_client));
    return true;
}

}

#endif
