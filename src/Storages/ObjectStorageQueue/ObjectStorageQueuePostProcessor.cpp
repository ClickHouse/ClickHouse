#include <Common/DimensionalMetrics.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/FailPoint.h>
#include <Common/setThreadName.h>
#include <Common/SipHash.h>
#include <Common/ThreadPoolTaskTracker.h>
#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.h>
#include <IO/AzureBlobStorage/copyAzureBlobStorageFile.h>
#include <IO/ReadBufferFromS3.h>
#include <IO/ReadSettings.h>
#include <Common/BlobStorageLogWriter.h>
#include <IO/S3/copyS3File.h>
#include <IO/S3/getObjectInfo.h>
#include <IO/S3/Requests.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteSettings.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueuePostProcessor.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMoveDestinationAccess.h>
#include <base/scope_guard.h>
#include <Poco/String.h>

#include <chrono>
#include <thread>
#include <unordered_set>


namespace ProfileEvents
{
    extern const Event ObjectStorageQueueMovedObjects;
    extern const Event ObjectStorageQueueMoveCollisions;
    extern const Event ObjectStorageQueueMoveSourceRewritten;
    extern const Event ObjectStorageQueueRemovedObjects;
    extern const Event ObjectStorageQueueTaggedObjects;
}

namespace DimensionalMetrics
{
    extern MetricFamily & ObjectStorageQueueFailures;
}

namespace DB
{

namespace FailPoints
{
    extern const char object_storage_queue_fail_delete[];
    extern const char object_storage_queue_fail_after_move_copy[];
    extern const char object_storage_queue_pause_after_move_copy[];
    extern const char object_storage_queue_pause_after_move_source_lookup[];
    extern const char object_storage_queue_pause_before_post_process[];
}

#if USE_AWS_S3

namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsString role_arn;
    extern const S3AuthSettingsString role_session_name;
    extern const S3AuthSettingsString external_id;
    extern const S3AuthSettingsString http_client;
    extern const S3AuthSettingsString service_account;
    extern const S3AuthSettingsString metadata_service;
    extern const S3AuthSettingsString request_token_path;
    extern const S3AuthSettingsString google_adc_client_id;
    extern const S3AuthSettingsSecretString google_adc_client_secret;
    extern const S3AuthSettingsSecretString google_adc_refresh_token;
    extern const S3AuthSettingsSecretString google_service_account_key;
    extern const S3AuthSettingsS3UriStyle uri_style;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsBool allow_native_copy;
}

#endif

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int AZURE_BLOB_STORAGE_ERROR;
    extern const int AZURE_OBJECT_CHANGED_DURING_READ;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int FAULT_INJECTED;
    extern const int FILE_ALREADY_EXISTS;
    extern const int FILE_CHANGED_DURING_READ;
    extern const int S3_ERROR;
    extern const int S3_OBJECT_CHANGED_DURING_READ;
}

namespace
{

/// Provenance lets a later attempt recognize a committed copy after an interrupted move.
constexpr auto move_source_etag_attribute = "clickhouse_move_source_etag";
constexpr auto move_source_last_modified_attribute = "clickhouse_move_source_last_modified";
constexpr auto move_source_version_id_attribute = "clickhouse_move_source_version_id";
/// The source generation alone does not prove who copied it, as it can be restamped onto other bytes.
/// The token is a digest of it keyed by the queue's Keeper name and path, so only the same queue reproduces it.
constexpr auto move_token_attribute = "clickhouse_move_token";
/// The bytes of user metadata keys and values a copy may carry: Azure keeps 8 KiB, S3 2 KiB.
size_t userMetadataLimit(ObjectStorageType type)
{
    if (type == ObjectStorageType::Azure)
        return 8192;
#if USE_AWS_S3
    /// A multipart copy adds its idempotency id to the metadata.
    return 2048 - std::string_view(S3::IDEMPOTENCY_ID_METADATA_KEY).size() - S3::IDEMPOTENCY_ID_LENGTH;
#else
    return 2048;
#endif
}

String makeMoveToken(
    const String & keeper_identity,
    const String & source_path,
    const String & source_etag,
    time_t source_last_modified,
    const String & source_version_id)
{
    SipHash hash;
    /// Each string is length-prefixed, so two different field splits never hash the same bytes.
    for (const auto * field : {&keeper_identity, &source_path, &source_etag})
    {
        hash.update(field->size());
        hash.update(*field);
    }
    hash.update(source_last_modified);
    hash.update(source_version_id.size());
    hash.update(source_version_id);
    return getSipHash128AsHexString(hash);
}

std::optional<ObjectAttributes> makeMoveProvenance(
    ObjectAttributes source_attributes,
    const String & keeper_identity,
    const String & source_path,
    const String & source_etag,
    time_t source_last_modified,
    const String & source_version_id = {},
    size_t metadata_limit = 0)
{
    if (source_etag.empty())
        return std::nullopt;
    /// The token covers the source path, so the path itself is not stamped and long names fit.
    auto unstamped = source_attributes;
    source_attributes[move_source_etag_attribute] = source_etag;
    source_attributes[move_source_last_modified_attribute] = toString(size_t(source_last_modified));
    source_attributes[move_token_attribute]
        = makeMoveToken(keeper_identity, source_path, source_etag, source_last_modified, source_version_id);
    if (!source_version_id.empty())
        source_attributes[move_source_version_id_attribute] = source_version_id;

    /// A copy whose stamp would not fit keeps only the source metadata, and a later attempt cannot recognize it.
    size_t metadata_size = 0;
    for (const auto & [key, value] : source_attributes)
        metadata_size += key.size() + value.size();
    if (metadata_limit && metadata_size > metadata_limit)
    {
        for (const auto * key :
             {move_source_etag_attribute, move_source_last_modified_attribute, move_source_version_id_attribute, move_token_attribute})
            unstamped.erase(key);
        return unstamped;
    }
    return source_attributes;
}

bool destinationIsOwnCommittedCopy(const std::optional<ObjectAttributes> & provenance, const ObjectAttributes & destination_attributes)
{
    if (!provenance)
        return false;
    /// The token digests the source version id too, so a destination stamped for another generation
    /// of the same key does not match one built for this generation.
    for (const auto * key :
         {move_source_etag_attribute, move_source_last_modified_attribute, move_token_attribute})
    {
        auto expected = provenance->find(key);
        auto actual = destination_attributes.find(key);
        if (expected == provenance->end() || actual == destination_attributes.end() || actual->second != expected->second)
            return false;
    }
    return true;
}

}

/// The number of `objects` which are not in `successful_objects`: the objects for which the action did not complete.
static size_t countObjectsNotIn(const StoredObjects & objects, const StoredObjects & successful_objects)
{
    UnorderedSetWithMemoryTracking<std::string_view> successful_paths;
    successful_paths.reserve(successful_objects.size());
    for (const auto & object : successful_objects)
        successful_paths.insert(object.remote_path);

    size_t count = 0;
    for (const auto & object : objects)
        if (!successful_paths.contains(object.remote_path))
            ++count;
    return count;
}

/// Insert into `failed_object_paths` the paths of the `objects` which are not in `successful_objects`.
static void insertObjectsNotIn(
    const StoredObjects & objects,
    const StoredObjects & successful_objects,
    UnorderedSetWithMemoryTracking<String> & failed_object_paths)
{
    UnorderedSetWithMemoryTracking<std::string_view> successful_paths;
    successful_paths.reserve(successful_objects.size());
    for (const auto & object : successful_objects)
        successful_paths.insert(object.remote_path);

    for (const auto & object : objects)
        if (!successful_paths.contains(object.remote_path))
            failed_object_paths.insert(object.remote_path);
}

ObjectStorageQueuePostProcessor::ObjectStorageQueuePostProcessor(
    ContextPtr context_,
    ObjectStorageType type_,
    ObjectStoragePtr object_storage_,
    const StorageID & storage_id_,
    ObjectStorageQueueAction after_processing_,
    AfterProcessingSettings settings_,
    String keeper_identity_)
    : WithContext(context_)
    , type(type_)
    , object_storage(object_storage_)
    , storage_id(storage_id_)
    , after_processing(after_processing_)
    , settings(std::move(settings_))
    , keeper_identity(std::move(keeper_identity_))
    , log(getLogger("ObjectStorageQueuePostProcessor"))
{ }

bool ObjectStorageQueuePostProcessor::isChangedGeneration(int error_code)
{
    /// Each code means a replaced generation: Azure copy and delete, the Azure read buffer, and S3.
    return error_code == ErrorCodes::FILE_CHANGED_DURING_READ || error_code == ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ
        || error_code == ErrorCodes::S3_OBJECT_CHANGED_DURING_READ;
}

void ObjectStorageQueuePostProcessor::ChangedGeneration::rememberIfCurrentExceptionIsOne()
{
    if (!isChangedGeneration(getCurrentExceptionCode()))
        return;

    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueMoveSourceRewritten);
    std::lock_guard lock(mutex);
    if (!exception)
        exception = std::current_exception();
}

void ObjectStorageQueuePostProcessor::ChangedGeneration::rethrowIfAny() const
{
    std::lock_guard lock(mutex);
    if (exception)
        std::rethrow_exception(exception);
}

void ObjectStorageQueuePostProcessor::process(
    const StoredObjects & objects,
    UnorderedSetWithMemoryTracking<String> & failed_object_paths) const
{
    StoredObjects successful_objects;

    try
    {
        applyAfterProcessingAction(objects, successful_objects);
    }
    catch (...)
    {
        insertObjectsNotIn(objects, successful_objects, failed_object_paths);
        throw;
    }

    insertObjectsNotIn(objects, successful_objects, failed_object_paths);
}

void ObjectStorageQueuePostProcessor::applyAfterProcessingAction(const StoredObjects & objects, StoredObjects & successful_objects) const
{
    /// Park between the read and the after-processing action. No-op unless explicitly enabled.
    FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_before_post_process);

    const ObjectStorageQueueAction after_processing_action = after_processing;
    if (after_processing_action == ObjectStorageQueueAction::DELETE)
    {
        LOG_TRACE(log, "Removing {} objects", objects.size());

        /// The delete is pinned to the ingested generation (`ETag` as `If-Match`), so an object overwritten after it was read
        /// is left in place (`FILE_CHANGED_DURING_READ`). The source never hands over an untagged object.
        if (type == ObjectStorageType::Azure || type == ObjectStorageType::S3)
        {
            for (const auto & object : objects)
            {
                if (object.etag.empty())
                    throw Exception(
                        type == ObjectStorageType::Azure ? ErrorCodes::AZURE_BLOB_STORAGE_ERROR : ErrorCodes::S3_ERROR,
                        "Cannot delete {} object {}: the generation that was ingested is not known",
                        type, object.remote_path);
            }
        }

        /// We do need to apply after-processing action before committing requests to keeper.
        /// See explanation in ObjectStorageQueueSource::FileIterator::nextImpl().
        ChangedGeneration changed_generation;
        try
        {
            doWithRetries([&]{
                fiu_do_on(FailPoints::object_storage_queue_fail_delete, {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Failed to remove objects");
                });
                /// Two generations of one key can share an `ETag`, so on a versioned bucket only the version
                /// (reported by the read, never by a listing) names the ingested generation.
                std::exception_ptr versioned_error;
                const StoredObjects unversioned
                    = type == ObjectStorageType::S3 ? deleteVersionedS3Objects(objects, successful_objects, versioned_error) : objects;
                /// Deletes every object it can before reporting one that changed.
                if (!unversioned.empty())
                    object_storage->removeObjectsIfExist(unversioned, &successful_objects);
                if (versioned_error)
                    std::rethrow_exception(versioned_error);
            });
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueRemovedObjects, objects.size());
        }
        catch (...)
        {
            changed_generation.rememberIfCurrentExceptionIsOne();
            LOG_WARNING(
                log,
                "Failed to remove all {} objects with exception: {}",
                objects.size(),
                getExceptionMessage(std::current_exception(), /*with_stacktrace=*/ false)
            );
            countFailedObjects(countObjectsNotIn(objects, successful_objects));
        }
        changed_generation.rethrowIfAny();
    }
    else if (after_processing_action == ObjectStorageQueueAction::MOVE)
    {
        /// Objects whose failure was already counted one by one by the move functions.
        std::atomic<size_t> counted_failed_objects = 0;
        try
        {
            switch (type)
            {
                case ObjectStorageType::Azure:
                    moveAzureBlobs(objects, successful_objects, counted_failed_objects);
                    break;
                case ObjectStorageType::S3:
                    moveS3Objects(objects, successful_objects, counted_failed_objects);
                    break;
                default:
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "After processing move not allowed for storage type {}, only Azure and S3 supported",
                        type);
            }
        }
        catch (...)
        {
            /// The move stopped for the whole batch: count the objects that were not moved and not counted yet.
            const size_t not_moved = countObjectsNotIn(objects, successful_objects);
            const size_t already_counted = counted_failed_objects.load();
            countFailedObjects(not_moved > already_counted ? not_moved - already_counted : 0);
            throw;
        }
    }
    else if (after_processing_action == ObjectStorageQueueAction::TAG)
    {
#if USE_AWS_S3 || USE_AZURE_BLOB_STORAGE
        const String & tag_key = settings.after_processing_tag_key;
        const String & tag_value = settings.after_processing_tag_value;
        LOG_INFO(log, "Executing TAG action in ObjectStorage Queue commit stage, {} = {}", tag_key, tag_value);
        try
        {
            doWithRetries([&]{
                object_storage->tagObjects(objects, tag_key, tag_value, &successful_objects);
            });
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueTaggedObjects, objects.size());
        }
        catch (...)
        {
            LOG_WARNING(
                log,
                "Failed to tag all {} objects with exception: {}",
                objects.size(),
                getExceptionMessage(std::current_exception(), /*with_stacktrace=*/ false)
            );
            countFailedObjects(countObjectsNotIn(objects, successful_objects));
        }
#else
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Unsupported after_processing action for object storage type {}",
            type);
#endif
    }
    else if (after_processing_action != ObjectStorageQueueAction::KEEP)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Unsupported after_processing action {}",
            ObjectStorageQueueTableMetadata::actionToString(after_processing_action));
    }
}

void ObjectStorageQueuePostProcessor::countFailedObjects(size_t count) const
{
    if (!count)
        return;

    DimensionalMetrics::add(
        DimensionalMetrics::ObjectStorageQueueFailures,
        {storage_id.getDatabaseName(), storage_id.getTableName(), "after_processing", String(ErrorCodes::getName(getCurrentExceptionCode()))},
        static_cast<DimensionalMetrics::Value>(count));
}

static constexpr size_t post_process_initial_backoff_ms = 100;
static constexpr size_t post_process_max_backoff_ms = 5000;
static constexpr size_t post_process_max_inflight_object_moves = 20;

void ObjectStorageQueuePostProcessor::doWithRetries(std::function<void()> action) const
{
    size_t backoff_ms = post_process_initial_backoff_ms;
    size_t retries = settings.after_processing_retries;

    for (size_t try_no = 0; try_no <= retries; ++try_no)
    {
        try
        {
            action();
            break;
        }
        catch (...)
        {
            LOG_DEBUG(
                log,
                "Action attempt #{} out of {} failed with exception: {}",
                try_no + 1,
                retries + 1,
                getExceptionMessage(std::current_exception(), /*with_stacktrace=*/ false)
            );
            /// A changed generation does not heal with retries (they stay pinned to the gone generation),
            /// and a later unrelated error would hide it, so leave the object in place and rethrow.
            const int code = getCurrentExceptionCode();
            if (code == ErrorCodes::FILE_CHANGED_DURING_READ || code == ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ
                || code == ErrorCodes::S3_OBJECT_CHANGED_DURING_READ)
                throw;
            if (try_no >= retries)
            {
                // Letting the caller to catch the exception and log it with a meaningful message
                throw;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(backoff_ms));
            backoff_ms = std::min(backoff_ms * 2, post_process_max_backoff_ms);
        }
    }
}

ObjectStorageQueuePostProcessor::MoveResult ObjectStorageQueuePostProcessor::copyAndRemoveObject(
    const StoredObject & object, const std::function<CopyResult()> & copy_object) const
{
    bool copy_finished = false;
    CopyResult copy_result;
    doWithRetries(
        [&]
        {
            if (!copy_finished)
            {
                copy_result = copy_object();
                if (!copy_result.destination_is_ours)
                    return;

                fiu_do_on(FailPoints::object_storage_queue_fail_after_move_copy, {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Failed after copying the object");
                });
                copy_finished = true;
                /// Park between the copy and the delete. No-op unless explicitly enabled.
                FailPointInjection::pauseFailPoint(FailPoints::object_storage_queue_pause_after_move_copy);
            }

            LOG_INFO(log, "Removing object {}", object.remote_path);
            removeCopiedSource(object, copy_result.consumed);
        });
    if (!copy_result.destination_is_ours)
        return MoveResult::DestinationCollision;
    return MoveResult::Moved;
}

/// `consumed` names a version only on S3, so a build without it reads the object's own `ETag` alone.
void ObjectStorageQueuePostProcessor::removeCopiedSource(
    const StoredObject & object, [[maybe_unused]] const SourceGeneration & consumed) const
{
#if USE_AWS_S3
    /// The copy consumed exactly this version, so the delete takes exactly this version too and
    /// leaves any newer one (and its delete marker) alone.
    if (!consumed.version_id.empty())
    {
        if (auto * s3_storage = dynamic_cast<S3ObjectStorage *>(object_storage.get()); s3_storage != nullptr)
        {
            s3_storage->removeObjectVersionIfExists(object, consumed.version_id);
            return;
        }
    }
#endif
    /// Without a version to pin, the delete is pinned to the consumed generation via `If-Match`,
    /// so a source rewritten since the copy is refused with `FILE_CHANGED_DURING_READ`.
    object_storage->removeObjectIfExists(object);
}

void ObjectStorageQueuePostProcessor::reportMoveCollision(const StoredObject & source, const StoredObject & destination) const
{
    LOG_ERROR(
        log,
        "Not moving object {}: destination object {} already exists; leaving the source in place "
        "(consider setting `after_processing_move_preserve_path`)",
        source.remote_path,
        destination.remote_path);
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueMoveCollisions);
}

void ObjectStorageQueuePostProcessor::reportSelfMove(const StoredObject & source) const
{
    LOG_ERROR(
        log,
        "Not moving object {}: the move destination is the object itself; leaving it in place "
        "(set `after_processing_move_prefix` or move to another bucket or container)",
        source.remote_path);
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueMoveCollisions);
}

#if USE_AZURE_BLOB_STORAGE
/// Whether two blob clients may address the same blob. Only the path (the container and the blob name, and the
/// account for path-style endpoints such as Azurite) is compared: distinct hosts or ports do not prove that the
/// services are distinct (a private endpoint, a custom domain or an IP address can name the same account), and a
/// blob copied onto itself and then removed is lost.
static bool mayBeSameAzureBlob(const Azure::Core::Url & lhs, const Azure::Core::Url & rhs)
{
    return lhs.GetPath() == rhs.GetPath();
}
#endif

#if USE_AWS_S3
/// Whether the bucket of `uri` may be addressed through an access point rather than by its own name. An access point
/// alias (`...-s3alias`), an Object Lambda alias (`...--ol-s3`), an access point host (`...s3-accesspoint...`), an Object
/// Lambda host (`...s3-object-lambda...`) and a Multi-Region Access Point host (`....mrap.accesspoint.s3-global...`) all
/// name the objects of a bucket whose name they do not contain, so a comparison of bucket names cannot tell that the
/// two are distinct.
static bool mayBeS3AccessPoint(const S3::URI & uri)
{
    const String bucket = Poco::toLower(uri.bucket);
    const String host = Poco::toLower(uri.uri.getHost());
    return bucket.ends_with("-s3alias") || bucket.ends_with("--ol-s3") || host.contains("accesspoint")
        || host.contains("object-lambda") || host.contains(".mrap.");
}
#endif

/// The base name of an object-storage key. Not `fileName()`: an object key is not a filesystem path,
/// so `/` is its only separator and a backslash is an ordinary character of the key.
static String objectKeyBaseName(const String & remote_path)
{
    const auto separator_pos = remote_path.rfind('/');
    return separator_pos == String::npos ? remote_path : remote_path.substr(separator_pos + 1);
}

static StoredObject applyMovePrefixIfPresent(const StoredObject & src, const String & move_prefix, bool preserve_path)
{
    if (move_prefix.empty())
    {
        return src;
    }
    const String suffix = preserve_path ? src.remote_path : objectKeyBaseName(src.remote_path);
    chassert(!suffix.starts_with('/'));
    /// Joined by hand rather than through `std::filesystem::path`, which would append the host's
    /// preferred separator (a backslash on Windows) and re-encode a non-ASCII key through the
    /// active code page.
    String remote_path = move_prefix;
    if (!remote_path.ends_with('/'))
        remote_path += '/';
    remote_path += suffix;
    return StoredObject(remote_path);
}

/// A destination is not at the version that the URL of the source selects, so it is looked up without one.
static std::optional<ObjectMetadata>
tryGetCurrentObjectMetadata(const IObjectStorage & object_storage, const String & path)
{
#if USE_AWS_S3
    if (const auto * s3_storage = dynamic_cast<const S3ObjectStorage *>(&object_storage))
        return s3_storage->tryGetObjectVersionMetadata(path, /*version_id=*/{}, /*with_tags=*/false);
#endif
    return object_storage.tryGetObjectMetadata(path, /*with_tags=*/false);
}

#if USE_AZURE_BLOB_STORAGE

static AzureBlobStorage::ConnectionParams getAzureConnectionParams(
    const String & connection_url,
    const String & container_name,
    const ContextPtr & local_context)
{
    AzureBlobStorage::ConnectionParams connection_params;
    auto request_settings = AzureBlobStorage::getRequestSettings(local_context->getSettingsRef());

    AzureBlobStorage::processURL(connection_url, container_name, connection_params.endpoint, connection_params.auth_method);
    connection_params.client_options = AzureBlobStorage::getClientOptions(local_context, local_context->getSettingsRef(), *request_settings, /*for_disk=*/ false);

    return connection_params;
}

#endif

/// Two lookups of one object can quote an Azure `ETag` differently; on S3 the value compares as is.
static bool isSameGeneration([[maybe_unused]] ObjectStorageType type, const String & lhs, const String & rhs)
{
#if USE_AZURE_BLOB_STORAGE
    if (type == ObjectStorageType::Azure)
        return AzureBlobStorage::normalizeETag(lhs) == AzureBlobStorage::normalizeETag(rhs);
#endif
    return lhs == rhs;
}

/// The version of `source` that was read; only S3 records one, so anything else has none to look up.
static std::optional<ObjectMetadata>
tryGetIngestedVersionMetadata([[maybe_unused]] const IObjectStorage & object_storage, [[maybe_unused]] const StoredObject & source)
{
#if USE_AWS_S3
    if (const auto * s3_storage = dynamic_cast<const S3ObjectStorage *>(&object_storage))
        return s3_storage->tryGetObjectVersionMetadata(source.remote_path, source.version_id, /*with_tags=*/false);
#endif
    return {};
}

void ObjectStorageQueuePostProcessor::checkAzureMoveDestination(
    const String & move_connection_string, const String & move_container)
{
#if USE_AZURE_BLOB_STORAGE
    AzureBlobStorage::ConnectionParams params;
    AzureBlobStorage::processURL(move_connection_string, move_container, params.endpoint, params.auth_method);
    params.forbid_implicit_credentials = true;
    params.anonymous_fallback_for_server_credentials = true;
    if (params.checkOrDropServerManagedCredentials())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Moving processed blobs to another Azure container requires explicit credentials in "
            "`after_processing_move_connection_string`: a connection string or a SAS token. "
            "It may not use the server's own identity.");
#else
    UNUSED(move_connection_string, move_container);
#endif
}

bool ObjectStorageQueuePostProcessor::isFlattenedS3MoveToGCS(
    [[maybe_unused]] const String & move_uri,
    [[maybe_unused]] const String & move_prefix,
    [[maybe_unused]] bool preserve_path,
    [[maybe_unused]] IObjectStorage & source_storage)
{
#if USE_AWS_S3
    /// Only a move that drops the source directories writes with `If-None-Match`, see `moveS3Objects`.
    if (move_prefix.empty() || preserve_path)
        return false;

    if (!move_uri.empty())
        return S3::URI(move_uri).endpoint.contains("storage.googleapis.com"); /// The test `S3::Client` uses.
    if (auto * s3_storage = dynamic_cast<S3ObjectStorage *>(&source_storage))
        return s3_storage->getS3StorageClient()->isClientForGCS();
#endif
    return false;
}

void ObjectStorageQueuePostProcessor::checkS3MoveDestination(
    const String & move_uri,
    const String & move_prefix,
    bool preserve_path,
    IObjectStorage & source_storage)
{
    if (isFlattenedS3MoveToGCS(move_uri, move_prefix, preserve_path, source_storage))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "A move with `after_processing_move_prefix` and `after_processing_move_preserve_path` = 0 is not supported "
            "to GCS: GCS cannot refuse to overwrite an existing object, so one processed file could replace another. "
            "Set `after_processing_move_preserve_path` = 1");
}

void ObjectStorageQueuePostProcessor::moveWithinBucket(
    const StoredObjects & objects,
    const String & move_prefix,
    bool preserve_path,
    StoredObjects & successful_objects,
    std::atomic<size_t> & counted_failed_objects) const
{
    auto read_settings = getReadSettings();
    auto move_write_settings = getWriteSettings();

    /// Flattened moves need an atomic no-overwrite precondition.
    if (!preserve_path)
        move_write_settings.object_storage_write_if_none_match = "*";
    /// A preserved path is not guarded, but its copy may still upload the object again rather than send `CopyObject`
    /// (`allow_native_copy = 0`, a multipart copy), and a moved object keeps its properties whatever the route is.
    move_write_settings.object_storage_copy_preserve_source_properties = true;
    move_write_settings.object_storage_copy_preserve_source_tags = settings.after_processing_move_preserve_tags;

    auto schedule = threadPoolCallbackRunnerUnsafe<void>(
        IObjectStorage::getThreadPoolWriter(),
        ThreadName::REMOTE_FS_WRITE_THREAD_POOL);

    LogSeriesLimiterPtr limited_log = std::make_shared<LogSeriesLimiter>(log, 1, 5);
    TaskTracker task_tracker(schedule, post_process_max_inflight_object_moves, limited_log);

    std::atomic<size_t> moved_objects = 0;
    std::unordered_set<String> destinations;
    ChangedGeneration changed_generation;

    std::vector<UInt8> succeeded(objects.size(), 0);

    SCOPE_EXIT_SAFE({
        for (size_t i = 0; i < objects.size(); ++i)
            if (succeeded[i])
                successful_objects.emplace_back(objects[i]);
    });

    try
    {
        for (size_t objects_index = 0; objects_index < objects.size(); ++objects_index)
        {
            const auto & object_from = objects[objects_index];
            auto destination = applyMovePrefixIfPresent(object_from, move_prefix, preserve_path);
            /// A flattening prefix can map an object to its own key (`a/x` with the prefix `a`), and a copy onto itself
            /// followed by the removal of the source would lose it.
            const bool is_self_move = destination.remote_path == object_from.remote_path;
            /// Two objects of one batch can map to the same key while nothing is there yet, which no
            /// destination precondition can see: the second one is a collision all the same.
            if (is_self_move || !destinations.insert(destination.remote_path).second)
            {
                if (is_self_move)
                    reportSelfMove(object_from);
                else
                    reportMoveCollision(object_from, destination);
                /// The shortcut must not hide a source rewritten after it was ingested: the rewrite has to reach `process`.
                try
                {
                    auto source_metadata = object_storage->tryGetObjectMetadata(object_from.remote_path, /*with_tags=*/false);
                    if (source_metadata && !(settings.url_selects_version && !object_from.version_id.empty())
                        && !isSameGeneration(type, source_metadata->etag, object_from.etag))
                        throw Exception(
                            type == ObjectStorageType::Azure ? ErrorCodes::FILE_CHANGED_DURING_READ
                                                             : ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                            "Object {} was not moved: it changed after it was ingested "
                            "(its `ETag` is {} instead of {})",
                            object_from.remote_path, source_metadata->etag, object_from.etag);
                }
                catch (...)
                {
                    changed_generation.rememberIfCurrentExceptionIsOne();
                    LOG_WARNING(
                        log,
                        "Could not verify the generation of colliding object {}: {}",
                        object_from.remote_path,
                        getExceptionMessage(std::current_exception(), /*with_stacktrace=*/false));
                    countFailedObjects(1);
                    ++counted_failed_objects;
                }
                continue;
            }
            /// The task outlives this iteration, so it takes its own copy of the source object.
            task_tracker.add(
                [&, objects_index, source_object = object_from, object_to = std::move(destination)]
                {
                    try
                    {
                        auto copy_object = [&]() -> CopyResult
                        {
                            /// On Azure the move must be pinned to the ingested generation (see `moveAzureBlobs`), and the source
                            /// never hands over an untagged object, which `copyObject` would resolve to the current generation.
                            if (type == ObjectStorageType::Azure && source_object.etag.empty())
                                throw Exception(
                                    ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                                    "Cannot move Azure blob {}: the generation that was ingested is not known",
                                    source_object.remote_path);

                            LOG_TRACE(log, "Copying object {} to {}", source_object.remote_path, object_to.remote_path);
                            std::optional<ObjectAttributes> provenance;
                            SourceGeneration consumed{.version_id = {}, .etag = source_object.etag};
                            auto write_settings = move_write_settings;
                            /// A preserved path needs no destination guard, but the move still acts on the
                            /// generation that was ingested, so the source is looked up whatever the guard is.
                            auto source_metadata
                                = object_storage->tryGetObjectMetadata(source_object.remote_path, /*with_tags=*/false);
                            /// Only the generation the rows were read from may be moved; a newer one is ingested first.
                            /// A URL that selects a version never ingests a newer one, so the version lookup below decides.
                            if (source_metadata && !(settings.url_selects_version && !source_object.version_id.empty())
                                && !isSameGeneration(type, source_metadata->etag, source_object.etag))
                                throw Exception(
                                    type == ObjectStorageType::Azure ? ErrorCodes::FILE_CHANGED_DURING_READ
                                                                     : ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                                    "Object {} was not moved: it changed after it was ingested "
                                    "(its `ETag` is {} instead of {})",
                                    source_object.remote_path, source_metadata->etag, source_object.etag);
                            /// On a versioned bucket the key may hold a same-byte re-upload or nothing at all,
                            /// so everything below takes the version that was read, not whatever the key holds.
                            if (!source_object.version_id.empty()
                                && (!source_metadata || source_metadata->version_id != source_object.version_id))
                            {
                                /// Only a key that holds another version has a newer generation left to ingest.
                                const bool key_holds_another_version = source_metadata.has_value();
                                source_metadata = tryGetIngestedVersionMetadata(*object_storage, source_object);
                                if (!source_metadata)
                                    throw Exception(
                                        key_holds_another_version ? ErrorCodes::S3_OBJECT_CHANGED_DURING_READ : ErrorCodes::S3_ERROR,
                                        "Object {} was not moved: its version {} that was ingested is gone",
                                        source_object.remote_path, source_object.version_id);
                            }
                            if (source_metadata)
                            {
                                consumed.version_id = source_metadata->version_id;
                                /// Only a guarded move re-uploads the object, so only it stamps provenance for a
                                /// later attempt to recognise its own copy by.
                                if (!preserve_path)
                                    provenance = makeMoveProvenance(
                                        source_metadata->attributes,
                                        keeper_identity,
                                        source_object.remote_path,
                                        source_metadata->etag,
                                        source_metadata->last_modified.epochTime(),
                                        source_metadata->version_id,
                                        userMetadataLimit(type));
                                /// The backend looks the source up again, so pin it to the generation this lookup describes:
                                /// a rewrite in between fails the copy instead of copying newer bytes.
                                write_settings.object_storage_copy_source_if_match = source_metadata->etag;
                                /// Two generations of one key can share an `ETag`, so only the version names
                                /// the one this lookup, the copy and the delete all describe.
                                write_settings.object_storage_copy_source_version_id = source_metadata->version_id;
                                /// Park between the source lookup and the copy. No-op unless
                                /// explicitly enabled.
                                FailPointInjection::pauseFailPoint(
                                    FailPoints::object_storage_queue_pause_after_move_source_lookup);
                            }

                            try
                            {
                                object_storage->copyObject(
                                    source_object, object_to, read_settings, write_settings, provenance);
                            }
                            catch (const Exception & e)
                            {
                                if (e.code() != ErrorCodes::FILE_ALREADY_EXISTS)
                                    throw;

                                auto destination_metadata = tryGetCurrentObjectMetadata(*object_storage, object_to.remote_path);
                                return CopyResult{
                                    .destination_is_ours = destination_metadata
                                        && destinationIsOwnCommittedCopy(provenance, destination_metadata->attributes),
                                    .consumed = consumed};
                            }
                            return CopyResult{.destination_is_ours = true, .consumed = consumed};
                        };
                        switch (copyAndRemoveObject(source_object, copy_object))
                        {
                            case MoveResult::DestinationCollision:
                                reportMoveCollision(source_object, object_to);
                                return;
                            case MoveResult::Moved:
                                break;
                        }
                        succeeded[objects_index] = 1;
                        ++moved_objects;
                    }
                    catch (...)
                    {
                        changed_generation.rememberIfCurrentExceptionIsOne();
                        LOG_WARNING(
                            log,
                            "Failed to move object {} within its storage with exception: {}",
                            source_object.remote_path,
                            getExceptionMessage(std::current_exception(), /*with_stacktrace=*/false));
                        countFailedObjects(1);
                        ++counted_failed_objects;
                    }
                });
        }
        task_tracker.waitAll();

    }
    catch (...)
    {
        LOG_WARNING(
            log,
            "Exception while moving objects to prefix {}: {}",
            move_prefix,
            getExceptionMessage(std::current_exception(), /*with_stacktrace=*/ false)
        );

        task_tracker.safeWaitAll();

        std::erase_if(successful_objects, [](const StoredObject& object) { return object.remote_path.empty(); });

        throw;
    }
    ProfileEvents::increment(ProfileEvents::ObjectStorageQueueMovedObjects, moved_objects);
    changed_generation.rethrowIfAny();
}

StoredObjects ObjectStorageQueuePostProcessor::deleteVersionedS3Objects(
    const StoredObjects & objects, StoredObjects & successful_objects, std::exception_ptr & versioned_error) const
{
#if USE_AWS_S3
    auto * s3_storage = dynamic_cast<S3ObjectStorage *>(object_storage.get());
    if (!s3_storage)
        return objects;

    /// Delete the exact ingested version of each object directly without re-resolving the key.
    StoredObjects unversioned;
    for (const auto & object : objects)
    {
        if (object.version_id.empty())
        {
            unversioned.push_back(object);
            continue;
        }
        try
        {
            s3_storage->removeObjectVersionIfExists(object, object.version_id);
        }
        catch (...)
        {
            if (!versioned_error)
                versioned_error = std::current_exception();
            continue;
        }
        successful_objects.push_back(object);
    }
    return unversioned;
#else
    (void)successful_objects;
    (void)versioned_error;
    return objects;
#endif
}


void ObjectStorageQueuePostProcessor::moveS3Objects(
    const StoredObjects & objects, StoredObjects & successful_objects, std::atomic<size_t> & counted_failed_objects) const
{
#if USE_AWS_S3
    const String & move_uri = settings.after_processing_move_uri;
    const String & move_access_key_id = settings.after_processing_move_access_key_id;
    const SecretString & move_secret_access_key = settings.after_processing_move_secret_access_key;
    const String & move_prefix = settings.after_processing_move_prefix;

    /// `CREATE` and `ALTER` refuse this, but a table loaded from a stored definition may still have it.
    /// GCS cannot refuse to overwrite, so leave every source in place rather than risk replacing another file.
    if (isFlattenedS3MoveToGCS(move_uri, move_prefix, settings.after_processing_move_preserve_path, *object_storage))
    {
        LOG_ERROR(
            log,
            "Not moving {} objects: a move with `after_processing_move_prefix` and `after_processing_move_preserve_path` = 0 "
            "is not supported to GCS, because GCS cannot refuse to overwrite an existing object; leaving the sources in place "
            "(set `after_processing_move_preserve_path` = 1)",
            objects.size());
        return;
    }

    if (!move_uri.empty() || !move_access_key_id.empty() || !move_secret_access_key.empty())
    {
        if (move_uri.empty() || move_access_key_id.empty() || move_secret_access_key.empty())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not enough settings to move S3 objects");
        }

        /// The settings are checked at `CREATE` and `ALTER` too. This is defense in depth for a table that was created before
        /// those checks existed, or before the list of allowed hosts was tightened. If it throws, nothing is copied and nothing is removed.
        checkObjectStorageQueueS3MoveDestinationHost(move_uri, getContext()->getRemoteHostFilter());

        if (auto * s3_storage = dynamic_cast<S3ObjectStorage * >(object_storage.get()); s3_storage != nullptr)
        {
            auto src_client = s3_storage->getS3StorageClient();
            auto s3_settings = std::make_unique<S3Settings>();
            auto contextPtr = getContext();
            s3_settings->loadFromConfig(
                contextPtr->getConfigRefSlow(),
                /* config_prefix */ "s3",
                contextPtr->getSettingsRef()
            );
            s3_settings->auth_settings[S3AuthSetting::access_key_id] = move_access_key_id;
            s3_settings->auth_settings[S3AuthSetting::secret_access_key] = move_secret_access_key;
            /// The move uses its own explicit keys, so drop every server-managed mechanism inherited from
            /// `<s3>` config (role_arn STS, GCP OAuth, and the server's temporary session_token) that would
            /// otherwise use the server's identity on top of those keys.
            s3_settings->auth_settings[S3AuthSetting::session_token] = "";
            s3_settings->auth_settings[S3AuthSetting::role_arn] = "";
            s3_settings->auth_settings[S3AuthSetting::role_session_name] = "";
            s3_settings->auth_settings[S3AuthSetting::external_id] = "";
            s3_settings->auth_settings[S3AuthSetting::http_client] = "";
            s3_settings->auth_settings[S3AuthSetting::service_account] = "";
            s3_settings->auth_settings[S3AuthSetting::metadata_service] = "";
            s3_settings->auth_settings[S3AuthSetting::request_token_path] = "";
            s3_settings->auth_settings[S3AuthSetting::google_adc_client_id] = "";
            s3_settings->auth_settings[S3AuthSetting::google_adc_client_secret] = "";
            s3_settings->auth_settings[S3AuthSetting::google_adc_refresh_token] = "";
            s3_settings->auth_settings[S3AuthSetting::google_service_account_key] = "";
            /// The move uses its own explicit keys, so also drop the request-auth material (headers/access
            /// headers and SSE-C/SSE-KMS keys) merged from the server `<s3>` config: otherwise the server's
            /// headers or encryption keys would be sent to the user-supplied move destination.
            s3_settings->auth_settings.clearServerManagedRequestAuth();
            /// The host check and `dst_uri` below parse `move_uri` with automatic style detection. The client must use the same
            /// parse, so the URI style of the server `<s3>` config or of the `s3_uri_style` query setting must not apply here:
            /// otherwise the requests can go to a host that `checkObjectStorageQueueS3MoveDestinationHost` did not check.
            s3_settings->auth_settings[S3AuthSetting::uri_style] = S3UriStyle::AUTO;
            std::shared_ptr<S3::Client> dst_client = getClient(
                move_uri,
                *s3_settings,
                contextPtr,
                /* for_disk_s3 */ false
            );
            auto dst_uri = S3::URI(move_uri);
            /// Native copy sends `CopyObject` through the source client, so it writes to the source endpoint. That is the checked
            /// destination only if both clients use the same endpoint, otherwise use the buffered copy, which uploads with `dst_client`.
            if (src_client->getInitialEndpoint() != dst_client->getInitialEndpoint())
                s3_settings->request_settings[S3RequestSetting::allow_native_copy] = false;
            /// It also signs the write with the source keys, so it is allowed only when the move keys are the same.
            const auto src_credentials = src_client->getCredentials();
            if (std::string_view(src_credentials.GetAWSAccessKeyId()) != std::string_view(move_access_key_id)
                || std::string_view(src_credentials.GetAWSSecretKey()) != std::string_view(move_secret_access_key)
                || !src_credentials.GetSessionToken().empty())
                s3_settings->request_settings[S3RequestSetting::allow_native_copy] = false;
            auto read_settings = getReadSettings();
            const auto read_settings_to_use = s3_storage->patchSettings(read_settings);
            auto scheduler = threadPoolCallbackRunnerUnsafe<void>(
                IObjectStorage::getThreadPoolWriter(),
                ThreadName::S3_COPY_POOL);

            size_t moved_objects = 0;
            /// Prefixless moves do not flatten paths and need no guard.
            const String move_if_none_match
                = (!move_prefix.empty() && !settings.after_processing_move_preserve_path) ? "*" : "";
            /// `CopyObject` carries the user metadata, the headers and the tags of the source for free. Any other route creates
            /// the object anew and has to restate them, otherwise the moved object would silently lose them: a guarded copy,
            /// the buffered copy when the native one is not allowed (other endpoint, other keys, or `allow_native_copy = 0`),
            /// a multipart copy of a file above `max_single_operation_copy_size`, and a fallback from a refused `CopyObject`.
            /// Which of them a copy takes is known only to `copyS3File`, so every move hands it the properties of the source.
            std::unordered_set<String> destinations;
            ChangedGeneration changed_generation;
            const String src_bucket = s3_storage->getObjectsNamespace();
            /// The destination can be the source bucket (e.g. a prefixless move to it with other keys). An object moved onto
            /// its own key would be copied onto itself (the buffered copy re-uploads the same bytes, keeping its `ETag`) and
            /// then removed, so it is left in place instead. A bucket of the same name is taken as the source bucket whatever
            /// the endpoints are: distinct hosts or ports do not prove that the services are distinct (a host name and its IP
            /// address, a CNAME, regional and dual-stack AWS endpoints all name the same bucket). If either side is addressed
            /// through an access point, its name does not identify the bucket, so it may be the source bucket as well.
            const bool destination_may_be_source_bucket
                = dst_uri.bucket == src_bucket || mayBeS3AccessPoint(dst_uri) || mayBeS3AccessPoint(s3_storage->getURI());
            for (const auto & object_from : objects)
            {
                auto object_to = applyMovePrefixIfPresent(object_from, move_prefix, settings.after_processing_move_preserve_path);
                const bool is_self_move = destination_may_be_source_bucket && object_to.remote_path == object_from.remote_path;
                if (is_self_move || !destinations.insert(object_to.remote_path).second)
                {
                    if (is_self_move)
                        reportSelfMove(object_from);
                    else
                        reportMoveCollision(object_from, object_to);
                    /// The shortcut must not hide a source rewritten after it was ingested: the rewrite has to reach `process`.
                    try
                    {
                        const auto source_info = S3::getObjectInfo(
                            *src_client,
                            src_bucket,
                            object_from.remote_path,
                            /*version_id=*/object_from.version_id,
                            /*with_metadata=*/false,
                            /*with_tags=*/false);
                        if (source_info.etag != object_from.etag)
                            throw Exception(
                                ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                                "S3 object {} was not moved: it changed after it was ingested (its `ETag` is {} instead of {})",
                                object_from.remote_path, source_info.etag, object_from.etag);
                    }
                    catch (...)
                    {
                        changed_generation.rememberIfCurrentExceptionIsOne();
                        LOG_WARNING(
                            log,
                            "Could not verify the generation of colliding object {}: {}",
                            object_from.remote_path,
                            getExceptionMessage(std::current_exception(), /*with_stacktrace=*/false));
                    }
                    continue;
                }
                try
                {
                    auto copy_object = [&]() -> CopyResult
                    {
                        /// The source never hands over an untagged object for a move (its read was pinned to this generation),
                        /// so an untagged one here would be moved as whatever generation exists now.
                        if (object_from.etag.empty())
                            throw Exception(
                                ErrorCodes::S3_ERROR,
                                "Cannot move S3 object {}: the generation that was ingested is not known",
                                object_from.remote_path);

                        auto source_info = S3::getObjectInfo(
                            *src_client,
                            src_bucket,
                            object_from.remote_path,
                            /*version_id=*/object_from.version_id,
                            /*with_metadata=*/true,
                            /*with_tags=*/false);
                        /// Only the generation the rows were read from may be moved. Rethrown once the
                        /// batch is done, so the file is not committed and the newer generation is ingested.
                        if (source_info.etag != object_from.etag)
                            throw Exception(
                                ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                                "S3 object {} was not moved: it changed after it was ingested (its `ETag` is {} instead of {})",
                                object_from.remote_path, source_info.etag, object_from.etag);
                        /// Everything below must describe the generation this `HEAD` saw (tied by the check above to the one read);
                        /// the version pins the copy and the delete to it even for unguarded moves. Empty on unversioned buckets.
                        const String & source_version_id = source_info.version_id;
                        /// The tags are read explicitly rather than through the `HeadObject` tag count, which restricted
                        /// credentials do not get to see. A guarded move always re-uploads the object, so it reads them up
                        /// front; an unguarded one reads them only if its copy gets to a request that has to restate them.
                        std::optional<ObjectAttributes> source_tags;
                        std::function<ObjectAttributes()> source_tags_reader;
                        if (settings.after_processing_move_preserve_tags)
                        {
                            if (!move_if_none_match.empty())
                                source_tags = S3::getObjectTags(
                                    *src_client, src_bucket, object_from.remote_path, source_version_id);
                            else
                                source_tags_reader = [&]
                                {
                                    /// The copy may hold the bytes of the object by now, so the tags are checked
                                    /// to belong to the generation those bytes were read from.
                                    return S3::getObjectTagsOfGeneration(
                                        *src_client, src_bucket, object_from.remote_path, source_version_id, object_from.etag);
                                };
                        }
                        /// Only a guarded move stamps the provenance, which recognises its own committed copy after a refused one.
                        /// An unguarded move passes the user metadata of the source as `source_metadata` instead, which is
                        /// restated on a re-upload and leaves `CopyObject` with `MetadataDirective::COPY`.
                        std::optional<ObjectAttributes> destination_metadata;
                        if (!move_if_none_match.empty())
                            destination_metadata = makeMoveProvenance(
                                source_info.metadata,
                                keeper_identity,
                                object_from.remote_path,
                                source_info.etag,
                                source_info.last_modification_time,
                                source_version_id,
                                userMetadataLimit(ObjectStorageType::S3));
                        /// What the copy below consumes, and therefore the only generation the delete
                        /// that follows it may remove.
                        const SourceGeneration consumed{source_version_id, source_info.etag};

                        LOG_INFO(log, "Copying {} ({} Bytes) to bucket {}", object_from.remote_path, source_info.size, dst_uri.bucket);
                        try
                        {
                            copyS3File(
                                src_client,
                                /*src_bucket=*/src_bucket,
                                /*src_key=*/object_from.remote_path,
                                /*src_size=*/source_info.size,
                                /*dest_s3_client=*/dst_client,
                                /*dest_bucket=*/dst_uri.bucket,
                                /*dest_key=*/object_to.remote_path,
                                /*settings=*/s3_settings->request_settings,
                                /*read_settings=*/read_settings_to_use,
                                BlobStorageLogWriter::create(object_storage->getDiskName()),
                                scheduler,
                                /*fallback_file_reader=*/[&]() -> std::unique_ptr<SeekableReadBuffer>
                                {
                                    /// `readObject` pins the read to `object_from.etag`, which is the
                                    /// generation the copy is pinned to; a selected version needs its own reader.
                                    if (source_version_id.empty())
                                        return s3_storage->readObject(object_from, read_settings_to_use);
                                    return std::make_unique<ReadBufferFromS3>(
                                        src_client, src_bucket, object_from.remote_path, source_version_id,
                                        s3_settings->request_settings, read_settings_to_use,
                                        /*use_external_buffer=*/false, /*offset=*/0, /*read_until_position=*/0,
                                        /*restricted_seek=*/false, /*file_size=*/std::nullopt,
                                        s3_storage->getCredentialsRefreshCallback(),
                                        /*blob_storage_log=*/nullptr, /*expected_etag=*/object_from.etag);
                                },
                                /*object_metadata=*/destination_metadata,
                                S3CopyFileSettings{
                                    .if_none_match = move_if_none_match,
                                    .source_headers = source_info.headers,
                                    .source_metadata = destination_metadata.has_value()
                                        ? std::optional<ObjectAttributes>{}
                                        : std::optional<ObjectAttributes>{source_info.metadata},
                                    .source_tags = std::move(source_tags),
                                    .source_tags_reader = std::move(source_tags_reader),
                                    .source_if_match = object_from.etag,
                                    .source_version_id = source_version_id});
                        }
                        catch (const Exception & e)
                        {
                            if (e.code() != ErrorCodes::FILE_ALREADY_EXISTS)
                                throw;

                            const auto destination_info = S3::getObjectInfoIfExists(
                                *dst_client, dst_uri.bucket, object_to.remote_path, /*version_id=*/{}, /*with_metadata=*/true);
                            return CopyResult{
                                .destination_is_ours
                                = destinationIsOwnCommittedCopy(destination_metadata, destination_info.metadata),
                                .consumed = consumed};
                        }
                        return CopyResult{.destination_is_ours = true, .consumed = consumed};
                    };
                    switch (copyAndRemoveObject(object_from, copy_object))
                    {
                        case MoveResult::DestinationCollision:
                            reportMoveCollision(object_from, object_to);
                            continue;
                        case MoveResult::Moved:
                            break;
                    }

                    successful_objects.emplace_back(object_from);
                    moved_objects += 1;
                }
                catch (...)
                {
                    changed_generation.rememberIfCurrentExceptionIsOne();
                    LOG_WARNING(
                        log,
                        "Failed to move S3 object {} with exception: {}",
                        object_from.remote_path,
                        getExceptionMessage(std::current_exception(), /*with_stacktrace=*/ false)
                    );
                    countFailedObjects(1);
                    ++counted_failed_objects;
                }
            }
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueMovedObjects, moved_objects);
            changed_generation.rethrowIfAny();
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Underlying storage is not S3");
        }
    }
    else if (!move_prefix.empty())
    {
        moveWithinBucket(objects, move_prefix, settings.after_processing_move_preserve_path, successful_objects, counted_failed_objects);
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No settings to move S3 objects");
    }
#else
    UNUSED(objects);
    UNUSED(successful_objects);
    UNUSED(counted_failed_objects);
#endif
}

void ObjectStorageQueuePostProcessor::moveAzureBlobs(
    const StoredObjects & objects, StoredObjects & successful_objects, std::atomic<size_t> & counted_failed_objects) const
{
#if USE_AZURE_BLOB_STORAGE
    const String & move_connection_string = settings.after_processing_move_connection_string;
    const String & move_container = settings.after_processing_move_container;
    const String & move_prefix = settings.after_processing_move_prefix;

    if (!move_connection_string.empty() || !move_container.empty())
    {
        if (move_connection_string.empty() || move_container.empty())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Not enough settings to move Azure blobs");
        }

        /// See the comment in `moveS3Objects`: if it throws, nothing is copied and nothing is removed.
        checkObjectStorageQueueAzureMoveDestinationHost(move_connection_string, move_container, getContext()->getRemoteHostFilter());

        if (auto * azure_storage = dynamic_cast<AzureObjectStorage * >(object_storage.get()); azure_storage != nullptr)
        {
            auto contextPtr = getContext();
            std::shared_ptr<const AzureBlobStorage::ContainerClient> src_client = azure_storage->getAzureBlobStorageClient();
            const String src_container = azure_storage->getAzureBlobStorageConnectionParams()->getContainer();
            checkAzureMoveDestination(move_connection_string, move_container);
            auto connection_params = getAzureConnectionParams(
                move_connection_string,
                move_container,
                contextPtr);
            connection_params.forbid_implicit_credentials = true;
            connection_params.anonymous_fallback_for_server_credentials = false;
            const bool is_readonly = true;
            std::shared_ptr<AzureBlobStorage::ContainerClient> dst_client = AzureBlobStorage::getContainerClient(
                connection_params,
                is_readonly);

            size_t moved_objects = 0;
            /// Prefixless moves do not flatten paths and need no guard.
            const String move_if_none_match
                = (!move_prefix.empty() && !settings.after_processing_move_preserve_path) ? "*" : "";
            std::unordered_set<String> destinations;
            ChangedGeneration changed_generation;
            auto request_settings = azure_storage->getSettings();
            const auto read_settings = azure_storage->patchSettings(getReadSettings());
            auto scheduler = threadPoolCallbackRunnerUnsafe<void>(IObjectStorage::getThreadPoolWriter(), ThreadName::AZURE_COPY_POOL);
            for (const auto & object_from : objects)
            {
                auto object_to = applyMovePrefixIfPresent(object_from, move_prefix, settings.after_processing_move_preserve_path);
                /// See the comment in `moveS3Objects`: a blob moved onto itself would be lost.
                const bool is_self_move = mayBeSameAzureBlob(
                    Azure::Core::Url(src_client->GetBlobClient(object_from.remote_path).GetUrl()),
                    Azure::Core::Url(dst_client->GetBlobClient(object_to.remote_path).GetUrl()));
                if (is_self_move || !destinations.insert(object_to.remote_path).second)
                {
                    if (is_self_move)
                        reportSelfMove(object_from);
                    else
                        reportMoveCollision(object_from, object_to);
                    /// The shortcut must not hide a source rewritten after it was ingested: the rewrite has to reach `process`.
                    try
                    {
                        const String current_etag = AzureBlobStorage::getETagOrEmpty(
                            src_client->GetBlobClient(object_from.remote_path).GetProperties().Value.ETag);
                        if (AzureBlobStorage::normalizeETag(current_etag) != AzureBlobStorage::normalizeETag(object_from.etag))
                            throw Exception(
                                ErrorCodes::FILE_CHANGED_DURING_READ,
                                "Azure blob {} was not moved: it changed after it was ingested (its `ETag` is {} instead of {})",
                                object_from.remote_path, current_etag, object_from.etag);
                    }
                    catch (...)
                    {
                        changed_generation.rememberIfCurrentExceptionIsOne();
                        LOG_WARNING(
                            log,
                            "Could not verify the generation of colliding object {}: {}",
                            object_from.remote_path,
                            getExceptionMessage(std::current_exception(), /*with_stacktrace=*/false));
                    }
                    continue;
                }
                try
                {
                    auto copy_object = [&]() -> CopyResult
                    {
                        /// The source never hands over an untagged blob for a move (its read was pinned to this generation),
                        /// so an untagged one here would be moved as whatever generation exists now.
                        const String & src_etag = object_from.etag;
                        if (src_etag.empty())
                            throw Exception(
                                ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                                "Cannot move Azure blob {}: the generation that was ingested is not known",
                                object_from.remote_path);

                        auto properties = src_client->GetBlobClient(object_from.remote_path).GetProperties().Value;
                        const String current_etag = AzureBlobStorage::getETagOrEmpty(properties.ETag);
                        /// Only the generation the rows were read from may be moved. Rethrown once the
                        /// batch is done, so the file is not committed and the newer generation is ingested.
                        if (AzureBlobStorage::normalizeETag(current_etag) != AzureBlobStorage::normalizeETag(src_etag))
                            throw Exception(
                                ErrorCodes::FILE_CHANGED_DURING_READ,
                                "Azure blob {} was not moved: it changed after it was ingested (its `ETag` is {} instead of {})",
                                object_from.remote_path, current_etag, src_etag);
                        const auto blob_size = properties.BlobSize;
                        /// Blob deletes take no version, so the delete that follows the copy is pinned to
                        /// this `ETag` instead of removing whatever the name points at by then.
                        const SourceGeneration consumed{/*version_id=*/{}, src_etag};
                        const auto provenance = move_if_none_match.empty()
                            ? std::optional<ObjectAttributes>{}
                            : makeMoveProvenance(
                                  ObjectAttributes{properties.Metadata.begin(), properties.Metadata.end()},
                                  keeper_identity,
                                  object_from.remote_path,
                                  current_etag,
                                  std::chrono::system_clock::to_time_t(
                                      static_cast<std::chrono::system_clock::time_point>(properties.LastModified)),
                                  /*source_version_id=*/{},
                                  userMetadataLimit(ObjectStorageType::Azure));
                        LOG_INFO(log, "Copying {} ({} Bytes) to container {}", object_from.remote_path, blob_size, move_container);
                        try
                        {
                            copyAzureBlobStorageFile(
                                src_client,
                                dst_client,
                                src_container,
                                /* src_blob */ object_from.remote_path,
                                blob_size,
                                move_container,
                                /* dest_blob */ object_to.remote_path,
                                request_settings,
                                read_settings,
                                provenance,
                                scheduler,
                                BlobStorageLogWriter::create(object_storage->getDiskName()),
                                /* allow_copy_through_buffers= */ true,
                                /* dest_if_none_match */ move_if_none_match,
                                /* src_etag */ src_etag);
                        }
                        catch (const Azure::Core::RequestFailedException & e)
                        {
                            if (!move_if_none_match.empty() && isAzureDestinationAlreadyExistsError(e))
                            {
                                auto destination_properties = dst_client->GetBlobClient(object_to.remote_path).GetProperties().Value;
                                return CopyResult{
                                    .destination_is_ours = destinationIsOwnCommittedCopy(
                                        provenance,
                                        ObjectAttributes{
                                            destination_properties.Metadata.begin(), destination_properties.Metadata.end()}),
                                    .consumed = consumed};
                            }
                            throw;
                        }
                        return CopyResult{.destination_is_ours = true, .consumed = consumed};
                    };
                    switch (copyAndRemoveObject(object_from, copy_object))
                    {
                        case MoveResult::DestinationCollision:
                            reportMoveCollision(object_from, object_to);
                            continue;
                        case MoveResult::Moved:
                            break;
                    }

                    successful_objects.emplace_back(object_from);

                    moved_objects += 1;
                }
                catch (...)
                {
                    changed_generation.rememberIfCurrentExceptionIsOne();
                    LOG_WARNING(
                        log,
                        "Failed to move Azure object {} with exception: {}",
                        object_from.remote_path,
                        getExceptionMessage(std::current_exception(), /*with_stacktrace=*/ false)
                    );
                    countFailedObjects(1);
                    ++counted_failed_objects;
                }
            }
            ProfileEvents::increment(ProfileEvents::ObjectStorageQueueMovedObjects, moved_objects);
            changed_generation.rethrowIfAny();
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Underlying storage is not Azure");
        }
    }
    else if (!move_prefix.empty())
    {
        moveWithinBucket(objects, move_prefix, settings.after_processing_move_preserve_path, successful_objects, counted_failed_objects);
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No settings to move Azure blobs");
    }
#else
    UNUSED(objects);
    UNUSED(successful_objects);
    UNUSED(counted_failed_objects);
#endif
}

}
