#include <ranges>
#include <algorithm>
#include <exception>
#include <optional>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/setThreadName.h>
#include <Common/Exception.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>

#if USE_AZURE_BLOB_STORAGE

#include <Common/getRandomASCIIString.h>
#include <Common/HTTPConnectionInfo.h>
#include <Disks/IO/ReadBufferFromAzureBlobStorage.h>
#include <Disks/IO/WriteBufferFromAzureBlobStorage.h>
#include <Disks/IO/WriteBufferFromAzureDataLakeStorage.h>
#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Disks/IO/AsynchronousBoundedReadBuffer.h>
#include <IO/AzureBlobStorage/copyAzureBlobStorageFile.h>

#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_options.hpp>

#include <IO/WriteBufferFromString.h>
#include <IO/copyData.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageIteratorAsync.h>
#include <Interpreters/Context.h>
#include <Common/RemoteHostFilter.h>

#include <Poco/URI.h>


namespace CurrentMetrics
{
    extern const Metric ObjectStorageAzureThreads;
    extern const Metric ObjectStorageAzureThreadsActive;
    extern const Metric ObjectStorageAzureThreadsScheduled;
}

namespace ProfileEvents
{
    extern const Event AzureListObjects;
    extern const Event DiskAzureListObjects;
    extern const Event AzureDeleteObjects;
    extern const Event DiskAzureDeleteObjects;
    extern const Event AzureGetProperties;
    extern const Event DiskAzureGetProperties;
    extern const Event AzureCopyObject;
    extern const Event DiskAzureCopyObject;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int AZURE_BLOB_STORAGE_ERROR;
    extern const int AZURE_OBJECT_CHANGED_DURING_READ;
    extern const int FILE_ALREADY_EXISTS;
    extern const int UNSUPPORTED_METHOD;
    extern const int FILE_CHANGED_DURING_READ;
}

namespace
{

/// A failed `If-Match`. Azure answers 412 for other reasons too, such as a lease on the blob.
bool isETagConditionNotMet(const Azure::Storage::StorageException & e)
{
    return e.StatusCode == Azure::Core::Http::HttpStatusCode::PreconditionFailed && e.ErrorCode == "ConditionNotMet";
}

/// An account with a hierarchical namespace lists each directory as an empty blob with
/// `hdi_isfolder=true` metadata (the marker `DataLakePathClient::GetProperties` reads).
bool isDirectoryEntry(const Azure::Storage::Blobs::Models::BlobItem & blob)
{
    if (blob.BlobSize != 0)
        return false;
    auto it = blob.Details.Metadata.find("hdi_isfolder");
    return it != blob.Details.Metadata.end() && it->second == "true";
}

class AzureIteratorAsync final : public IObjectStorageIteratorAsync
{
public:
    AzureIteratorAsync(
        const std::string & path_prefix,
        std::shared_ptr<const AzureBlobStorage::ContainerClient> client_,
        size_t max_list_size)
        : IObjectStorageIteratorAsync(
            CurrentMetrics::ObjectStorageAzureThreads,
            CurrentMetrics::ObjectStorageAzureThreadsActive,
            CurrentMetrics::ObjectStorageAzureThreadsScheduled,
            ThreadName::AZURE_LIST_POOL)
        , client(client_)
    {
        options.Prefix = path_prefix;
        options.PageSizeHint = static_cast<int>(max_list_size);
        options.Include = Azure::Storage::Blobs::Models::ListBlobsIncludeFlags::Metadata;
    }

    ~AzureIteratorAsync() override
    {
        if (!deactivated)
            deactivate();
    }

private:
    bool getBatchAndCheckNext(RelativePathsWithMetadata & batch) override
    {
        ProfileEvents::increment(ProfileEvents::AzureListObjects);
        if (client->IsClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskAzureListObjects);

        chassert(batch.empty());
        auto blob_list_response = client->ListBlobs(options);
        auto blobs_list = blob_list_response.Blobs;
        batch.reserve(blobs_list.size());

        for (const auto & blob : blobs_list)
        {
            if (isDirectoryEntry(blob))
                continue;
            batch.emplace_back(std::make_shared<RelativePathWithMetadata>(
                blob.Name,
                ObjectMetadata{
                    .size_bytes = static_cast<uint64_t>(blob.BlobSize),
                    .last_modified = Poco::Timestamp::fromEpochTime(
                        std::chrono::duration_cast<std::chrono::seconds>(
                            static_cast<std::chrono::system_clock::time_point>(blob.Details.LastModified).time_since_epoch()).count()),
                    .etag = AzureBlobStorage::getETag(blob.Details.ETag, blob.Name),
                    .version_id = {},
                    .tags = {},
                    .attributes = {},
                }));
        }

        if (!blob_list_response.NextPageToken.HasValue() || blob_list_response.NextPageToken.Value().empty())
            return false;

        options.ContinuationToken = blob_list_response.NextPageToken;
        return true;
    }

    std::shared_ptr<const AzureBlobStorage::ContainerClient> client;
    Azure::Storage::Blobs::ListBlobsOptions options;
};

}


AzureObjectStorage::AzureObjectStorage(
    const String & name_,
    ClientPtr && client_,
    SettingsPtr && settings_,
    const AzureBlobStorage::ConnectionParams & connection_params_,
    const String & object_namespace_,
    const String & description_,
    const String & common_key_prefix_,
    const String & blob_version_id_)
    : name(name_)
    , client(std::move(client_))
    , settings(std::move(settings_))
    , objects_location(std::make_unique<ObjectsLocation>(ObjectsLocation{.objects_namespace = object_namespace_, .description = description_}))
    , common_key_prefix(common_key_prefix_)
    , blob_version_id(blob_version_id_)
    , connection_params(std::make_unique<AzureBlobStorage::ConnectionParams>(connection_params_))
    , log(getLogger("AzureObjectStorage"))
{
}

AzureObjectStorage::ObjectsLocation AzureObjectStorage::getObjectsLocation(const AzureBlobStorage::ConnectionParams & params)
{
    const auto & endpoint = params.endpoint;
    return ObjectsLocation{
        .objects_namespace = endpoint.prefix.empty() ? endpoint.container_name : endpoint.container_name + "/" + endpoint.prefix,
        /// As for the `AzureBlobStorage` table engine, a connection string is described by its blob service URL.
        .description = std::holds_alternative<AzureBlobStorage::ConnectionString>(params.auth_method)
            ? params.getConnectionURLWithoutQuery()
            : String(stripQueryAndFragment(endpoint.getServiceEndpoint())),
    };
}

AzureObjectStorage::ClientAndNamespace AzureObjectStorage::getClientAndNamespace() const
{
    std::lock_guard lock(client_inputs_mutex);
    return {.client = client.get(), .objects_namespace = objects_location.get()->objects_namespace};
}

ObjectStoragePtr AzureObjectStorage::cloneImpl() const
{
    /// Taken before reading the client and where it points, which `applyNewSettings` replaces together under it.
    std::lock_guard lock(client_inputs_mutex);

    /// `ContainerClient` is a thin copyable wrapper around the Azure SDK client, so the copy
    /// can later replace its client without affecting this storage.
    const auto location = objects_location.get();
    auto copy = std::make_shared<AzureObjectStorage>(
        name,
        std::make_unique<AzureBlobStorage::ContainerClient>(*client.get()),
        std::make_unique<AzureBlobStorage::RequestSettings>(*settings.get()),
        *connection_params.get(),
        location->objects_namespace,
        location->description,
        common_key_prefix,
        blob_version_id);

    /// The copy is not shared with anyone yet; its mutex is taken to satisfy the thread safety analysis.
    std::lock_guard copy_lock(copy->client_inputs_mutex);
    copy->client_inputs = client_inputs;
    return copy;
}

ObjectStorageKeyGeneratorPtr AzureObjectStorage::createKeyGenerator() const
{
    return createObjectStorageKeyGeneratorByTemplate("[a-z]{32}");
}

bool AzureObjectStorage::exists(const StoredObject & object) const
{
    auto client_ptr = client.get();

    ProfileEvents::increment(ProfileEvents::AzureGetProperties);
    if (client_ptr->IsClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskAzureGetProperties);

    try
    {
        auto blob_client = client_ptr->GetBlobClient(object.remote_path, blob_version_id);
        blob_client.GetProperties();
        return true;
    }
    catch (const Azure::Storage::StorageException & e)
    {
        if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
            return false;
        throw;
    }
}

ObjectStorageIteratorPtr AzureObjectStorage::iterate(
    const std::string & path_prefix,
    size_t max_keys,
    bool,
    const std::optional<std::string> &) const
{
    /// start_after is ignored; the resume-from-key optimization is only used for S3 for now.
    auto settings_ptr = settings.get();
    auto client_ptr = client.get();

    return std::make_shared<AzureIteratorAsync>(path_prefix, client_ptr, max_keys ? max_keys : settings_ptr->list_object_keys_size);
}

void AzureObjectStorage::listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const
{
    auto client_ptr = client.get();

    Azure::Storage::Blobs::ListBlobsOptions options;
    options.Prefix = path;
    options.Include = Azure::Storage::Blobs::Models::ListBlobsIncludeFlags::Metadata;
    if (max_keys)
        options.PageSizeHint = max_keys;
    else
        options.PageSizeHint = settings.get()->list_object_keys_size;

    /// Re-issue ListBlobs per page through the client wrapper (which strips the endpoint prefix); the SDK's
    /// MoveToNextPage refetches pages 2..N directly and would leave the raw Azure prefix on their blob names.
    while (true)
    {
        auto blob_list_response = client_ptr->ListBlobs(options);

        ProfileEvents::increment(ProfileEvents::AzureListObjects);
        if (client_ptr->IsClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskAzureListObjects);

        for (const auto & blob : blob_list_response.Blobs)
        {
            if (isDirectoryEntry(blob))
                continue;
            children.emplace_back(std::make_shared<RelativePathWithMetadata>(
                blob.Name,
                ObjectMetadata{
                    .size_bytes = static_cast<uint64_t>(blob.BlobSize),
                    .last_modified = Poco::Timestamp::fromEpochTime(
                        std::chrono::duration_cast<std::chrono::seconds>(
                            static_cast<std::chrono::system_clock::time_point>(blob.Details.LastModified).time_since_epoch()).count()),
                    .etag = AzureBlobStorage::getETag(blob.Details.ETag, blob.Name),
                    .version_id = {},
                    .tags = {},
                    .attributes = {},
                }));
        }

        if (max_keys && children.size() >= max_keys)
            break;

        if (!blob_list_response.NextPageToken.HasValue() || blob_list_response.NextPageToken.Value().empty())
            break;

        options.ContinuationToken = blob_list_response.NextPageToken;
    }
}

std::unique_ptr<ReadBufferFromFileBase> AzureObjectStorage::readObject( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    std::optional<size_t>,
    bool use_external_buffer,
    bool restrict_seek) const
{
    auto settings_ptr = settings.get();

    BlobStorageLogWriterPtr blob_storage_log;
    if (read_settings.remote_fs_settings.enable_blob_storage_log)
    {
        blob_storage_log = BlobStorageLogWriter::create(name);
        if (blob_storage_log)
            blob_storage_log->local_path = object.local_path;
    }

    /// An object whose size is known to be zero is read as empty without a single `Download`
    /// request, so no `If-Match` condition pins that read to the generation the caller has seen.
    /// A blob listed as empty and replaced with a non-empty one since must still be rejected rather
    /// than returned as a clean empty file, so its generation is checked on the properties instead.
    if (object.bytes_size == 0 && !object.etag.empty())
        getObjectMetadataOfListedGeneration(object);

    /// The size of the object recorded in the metadata is a locally known bound, so it is used
    /// as the right bound of the read rather than trusting the length of whatever the endpoint
    /// answers with. `UnknownSize` is the only sentinel for "the size was never determined":
    /// it is the default-constructed value, so a caller that does not know the size leaves it
    /// there, and `bytes_size == 0` means a genuinely empty object, which must read as empty
    /// rather than unbounded.
    /// `S3ObjectStorage::readObject` maps `0` to "no bound" as well, because
    /// `ReadBufferFromS3::read_until_position` is a plain `size_t` whose `0` already means
    /// "unbounded" and therefore cannot express the empty range at all.
    const std::optional<size_t> known_size = object.bytes_size != StoredObject::UnknownSize
        ? std::optional<size_t>(object.bytes_size)
        : std::nullopt;

    return std::make_unique<ReadBufferFromAzureBlobStorage>(
        client.get(),
        object.remote_path,
        patchSettings(read_settings),
        settings_ptr->max_single_read_retries,
        settings_ptr->max_single_download_retries,
        use_external_buffer,
        restrict_seek,
        /* read_until_position */ known_size,
        std::move(blob_storage_log),
        connection_params.get()->getContainer(),
        /// The size is only a correct bound for the generation of the object it was recorded for,
        /// so the read is pinned to that generation when the caller has recorded its `ETag`, and
        /// a replaced object is rejected instead of being truncated to the stale size.
        object.etag,
        /// The same size is what the buffer reports as the size of the file, so that a wrapper
        /// that sizes itself by `getFileSize` (`CachedInMemoryReadBufferFromFile` does, and treats
        /// an earlier end of the file as corruption) sees the bound the read has, and not the size
        /// of whatever generation a live `GetProperties` request would meet.
        /* file_size */ known_size,
        blob_version_id);
}

SmallObjectDataWithMetadata AzureObjectStorage::readSmallObjectAndGetObjectMetadata( /// NOLINT
    const StoredObject & object,
    const ReadSettings & read_settings,
    size_t max_size_bytes,
    std::optional<size_t> read_hint) const
{
    /// An object whose size is known to be zero is read as empty without issuing a single
    /// `Download` request, because `readObject` bounds the read by that size. There is then no
    /// response to take the metadata from, so it is requested explicitly, and the check that
    /// `readObject` performs on the `ETag` of the response is made on the properties instead.
    if (object.bytes_size == 0)
    {
        SmallObjectDataWithMetadata result;
        result.metadata = getObjectMetadataOfListedGeneration(object);
        return result;
    }

    auto buffer = readObject(object, read_settings, read_hint);
    SmallObjectDataWithMetadata result;
    WriteBufferFromString out(result.data);
    copyDataMaxBytes(*buffer, out, max_size_bytes);
    out.finalize();

    result.metadata = dynamic_cast<ReadBufferFromAzureBlobStorage *>(buffer.get())->getObjectMetadataFromTheLastRequest();
    return result;
}


bool AzureObjectStorage::supportsAtomicWrite() const
{
    return !isAdlsGen2Endpoint(connection_params.get()->endpoint);
}

std::vector<Poco::URI> AzureObjectStorage::getURIsForRemoteHostFilter(const AzureBlobStorage::ConnectionParams & params)
{
    std::vector<String> urls{params.getConnectionURL()};
    /// Writes to an ADLS Gen2 (OneLake) endpoint go to another host.
    if (isAdlsGen2Endpoint(params.endpoint))
        urls.push_back(getAdlsGen2Url(params.endpoint, params.auth_method));

    std::vector<Poco::URI> uris;
    uris.reserve(urls.size());
    for (const auto & url : urls)
    {
        Poco::URI uri(url);
        /// The query can carry a SAS token, which an error must not quote.
        uri.setPathEtc("");
        uris.push_back(std::move(uri));
    }
    return uris;
}

void AzureObjectStorage::checkRemoteHostFilter(const RemoteHostFilter & filter) const
{
    for (const auto & uri : getURIsForRemoteHostFilter(*connection_params.get()))
        filter.checkURL(uri);
}

std::unique_ptr<Azure::Storage::Files::DataLake::DataLakeFileClient>
AzureObjectStorage::buildDataLakeFileClient(const String & blob_path) const
{
    auto params = connection_params.get();
    return std::make_unique<Azure::Storage::Files::DataLake::DataLakeFileClient>(
        makeAdlsGen2FileClient(
            params->endpoint,
            params->auth_method,
            params->checkOrDropServerManagedCredentials(),
            params->client_options,
            blob_path));
}

void AzureObjectStorage::throwIfReadsBlobVersion(std::string_view operation) const
{
    if (!blob_version_id.empty())
        throw Exception(
            ErrorCodes::UNSUPPORTED_METHOD,
            "Cannot {} a blob with the `version_id` argument: a version of a blob can only be read", operation);
}

std::unique_ptr<WriteBufferFromFileBase> AzureObjectStorage::writeObject( /// NOLINT
    const StoredObject & object,
    WriteMode mode,
    std::optional<ObjectAttributes> attributes,
    size_t buf_size,
    const WriteSettings & write_settings)
{
    throwIfReadsBlobVersion("write");

    if (mode != WriteMode::Rewrite)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Azure storage doesn't support append");

    LOG_TEST(log, "Writing file: {}", object.remote_path);

    auto blob_storage_log = BlobStorageLogWriter::create(name);
    if (blob_storage_log)
        blob_storage_log->local_path = object.local_path;

    ThreadPoolCallbackRunnerUnsafe<void> scheduler;
    if (write_settings.azure_allow_parallel_part_upload)
        scheduler = threadPoolCallbackRunnerUnsafe<void>(getThreadPoolWriter(), ThreadName::REMOTE_FS_WRITE_THREAD_POOL);

    auto params = connection_params.get();

    Azure::Storage::Metadata metadata(params->blob_metadata.begin(), params->blob_metadata.end());
    if (attributes)
    {
        for (const auto & [key, value] : *attributes)
            metadata[key] = value;
    }

    if (isAdlsGen2Endpoint(params->endpoint))
    {
        return std::make_unique<WriteBufferFromAzureDataLakeStorage>(
            params->endpoint,
            params->auth_method,
            params->checkOrDropServerManagedCredentials(),
            params->client_options,
            object.remote_path,
            /// The adaptive initial size must not exceed buf_size (the maximum); this writer
            /// forwards the value straight to the allocator, so an out-of-range adaptive
            /// initial size would otherwise abort the server (see WriteBufferFromFileDescriptor).
            write_settings.use_adaptive_write_buffer ? std::min(write_settings.adaptive_write_buffer_initial_size, buf_size) : buf_size,
            patchSettings(write_settings),
            settings.get(),
            params->getContainer(),
            std::move(blob_storage_log),
            std::move(metadata));
    }

    return std::make_unique<WriteBufferFromAzureBlobStorage>(
        client.get(),
        object.remote_path,
        write_settings.use_adaptive_write_buffer ? write_settings.adaptive_write_buffer_initial_size : buf_size,
        patchSettings(write_settings),
        settings.get(),
        params->getContainer(),
        std::move(blob_storage_log),
        std::move(scheduler),
        std::move(metadata));
}

void AzureObjectStorage::removeObjectImpl(
    const StoredObject & object,
    const std::shared_ptr<const AzureBlobStorage::ContainerClient> & client_ptr,
    bool if_exists,
    BlobStorageLogWriterPtr blob_storage_log,
    StoredObjects * successful_objects)
{
    ProfileEvents::increment(ProfileEvents::AzureDeleteObjects);
    if (client_ptr->IsClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskAzureDeleteObjects);

    const auto & path = object.remote_path;
    LOG_TEST(log, "Removing single object: {}", path);

    auto params = connection_params.get();

    /// An `ETag` on the `StoredObject` pins the delete to that blob generation with `If-Match`,
    /// so a blob overwritten since the caller looked at it is left in place.
    const bool pinned_to_etag = !object.etag.empty();
    const Azure::ETag if_match = pinned_to_etag ? Azure::ETag(AzureBlobStorage::toQuotedETag(object.etag)) : Azure::ETag();

    HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
    Stopwatch watch;
    Int32 error_code = 0;
    String error_message;
    bool success = false;
    try
    {
        if (isAdlsGen2Endpoint(params->endpoint))
        {
            Azure::Storage::Files::DataLake::DeleteFileOptions options;
            options.AccessConditions.IfMatch = if_match;
            buildDataLakeFileClient(path)->Delete(options);
            success = true;
        }
        else
        {
            Azure::Storage::Blobs::DeleteBlobOptions options;
            options.AccessConditions.IfMatch = if_match;
            auto delete_info = client_ptr->GetBlobClient(path).Delete(options);
            success = delete_info.Value.Deleted;
            if (!if_exists && !delete_info.Value.Deleted)
                throw Exception(
                    ErrorCodes::AZURE_BLOB_STORAGE_ERROR, "Failed to delete file (path: {}) in AzureBlob Storage, reason: {}",
                    path, delete_info.RawResponse ? delete_info.RawResponse->GetReasonPhrase() : "Unknown");
        }
    }
    catch (const Azure::Storage::StorageException & e)
    {
        error_code = static_cast<Int32>(e.StatusCode);
        error_message = e.Message;

        /// A failed precondition means the blob is a different generation, not that it is missing,
        /// so it must not be swallowed by `if_exists`.
        if (pinned_to_etag && isETagConditionNotMet(e))
        {
            if (blob_storage_log)
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Delete,
                    /* bucket */ params->getContainer(),
                    /* remote_path */ path,
                    object.local_path,
                    object.bytes_size,
                    watch.elapsedMicroseconds(),
                    error_code,
                    error_message);
            throw Exception(
                ErrorCodes::FILE_CHANGED_DURING_READ,
                "Object {} was not deleted: it changed after it was selected (its `ETag` is no longer {})",
                path, object.etag);
        }

        if (!if_exists)
        {
            if (blob_storage_log)
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Delete,
                    /* bucket */ params->getContainer(),
                    /* remote_path */ path,
                    object.local_path,
                    object.bytes_size,
                    watch.elapsedMicroseconds(),
                    error_code,
                    error_message);
            throw;
        }

        /// If object doesn't exist.
        if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
        {
            auto elapsed = watch.elapsedMicroseconds();
            if (blob_storage_log)
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Delete,
                    /* bucket */ params->getContainer(),
                    /* remote_path */ path,
                    object.local_path,
                    object.bytes_size,
                    elapsed,
                    error_code,
                    error_message);

            if (successful_objects)
                successful_objects->emplace_back(object);

            return;
        }

        tryLogCurrentException(__PRETTY_FUNCTION__);
        throw;
    }

    if (successful_objects)
        successful_objects->emplace_back(object);

    auto elapsed = watch.elapsedMicroseconds();

    if (blob_storage_log)
        blob_storage_log->addEvent(
            BlobStorageLogElement::EventType::Delete,
            /* bucket */ params->getContainer(),
            /* remote_path */ path,
            object.local_path,
            object.bytes_size,
            elapsed,
            success ? 0 : error_code,
            success ? "" : error_message);
}

void AzureObjectStorage::removeObjectIfExists(const StoredObject & object)
{
    throwIfReadsBlobVersion("remove");
    auto blob_storage_log = BlobStorageLogWriter::create(name);
    removeObjectImpl(object, client.get(), true, std::move(blob_storage_log));
}

void AzureObjectStorage::removeObjectsBatchIfExists(
    const StoredObjects & objects,
    const std::shared_ptr<const AzureBlobStorage::ContainerClient> & client_ptr,
    BlobStorageLogWriterPtr blob_storage_log,
    StoredObjects * successful_objects)
{
    /// https://github.com/Azure/azure-sdk-for-python/issues/22821#issuecomment-1024753986
    static constexpr size_t AZURE_BATCH_MAX_SUBREQUESTS = 256;

    const String container = connection_params.get()->getContainer();
    const bool is_disk = client_ptr->IsClientForDisk();
    const auto add_log_entry = [&](const StoredObject & object, size_t elapsed_mu, int32_t error_code = 0, const std::string & error_message = "")
    {
        if (!blob_storage_log)
            return;

        try
        {
            blob_storage_log->addEvent(
                BlobStorageLogElement::EventType::Delete,
                container, object.remote_path, object.local_path, object.bytes_size,
                elapsed_mu, error_code, error_message);
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    };

    /// With pinned deletes an error is reported after the last batch, so a changed blob in a later batch is still found.
    const bool pinned = std::ranges::any_of(objects, [](const StoredObject & object) { return !object.etag.empty(); });
    std::exception_ptr throw_at_end;
    std::exception_ptr changed_generation_error;

    StoredObjectsSpan rest_objects = objects;
    while (!rest_objects.empty())
    {
        auto object_batch = rest_objects.first(std::min(rest_objects.size(), AZURE_BATCH_MAX_SUBREQUESTS));
        SCOPE_EXIT({ rest_objects = rest_objects.last(rest_objects.size() - object_batch.size()); });

        HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
        Stopwatch watch;
        AzureBlobStorage::BlobContainerBatch requests = client_ptr->CreateBatch();
        std::vector<AzureBlobStorage::DeleteBlobResultDeferredResponse> responses;
        for (const auto & object : object_batch)
        {
            /// As in `removeObjectImpl`: an object that carries an `ETag` is one generation of the
            /// blob, and only that generation is deleted.
            Azure::Storage::Blobs::DeleteBlobOptions options;
            if (!object.etag.empty())
                options.AccessConditions.IfMatch = Azure::ETag(AzureBlobStorage::toQuotedETag(object.etag));
            responses.push_back(requests.DeleteBlob(client_ptr->GetBlobPath(object.remote_path), options));
        }

        ProfileEvents::increment(ProfileEvents::AzureDeleteObjects, object_batch.size());
        if (is_disk)
            ProfileEvents::increment(ProfileEvents::DiskAzureDeleteObjects, object_batch.size());

        try
        {
            client_ptr->SubmitBatch(requests);
        }
        catch (const Azure::Storage::StorageException & e)
        {
            /// A batch-level failure skips the per-object response loop below, so record one Delete attempt
            /// per object before rethrowing. Preserve the real HTTP status (as the per-object path below
            /// does) so these failures stay queryable by error_code.
            const auto elapsed = watch.elapsedMicroseconds() / object_batch.size();
            for (const auto & object : object_batch)
                add_log_entry(object, elapsed, static_cast<Int32>(e.StatusCode), e.Message);
            if (!pinned)
                throw;
            if (!throw_at_end)
                throw_at_end = std::current_exception();
            continue;
        }
        catch (...)
        {
            /// Non-Azure failure (e.g. a credential AuthenticationException) carries no HTTP status.
            const auto elapsed = watch.elapsedMicroseconds() / object_batch.size();
            const auto batch_error = getCurrentExceptionMessage(false);
            for (const auto & object : object_batch)
                add_log_entry(object, elapsed, -1, batch_error);
            if (!pinned)
                throw;
            if (!throw_at_end)
                throw_at_end = std::current_exception();
            continue;
        }

        size_t avg_elapsed_us = watch.elapsedMicroseconds() / object_batch.size();
        for (const auto [object, deferred_response] : std::views::zip(object_batch, responses))
        {
            try
            {
                deferred_response.GetResponse();
                add_log_entry(object, avg_elapsed_us);

                if (successful_objects)
                    successful_objects->emplace_back(object);
            }
            catch (const Azure::Storage::StorageException & e)
            {
                if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
                {
                    add_log_entry(object, avg_elapsed_us);

                    if (successful_objects)
                        successful_objects->emplace_back(object);
                }
                else
                {
                    add_log_entry(object, avg_elapsed_us, static_cast<Int32>(e.StatusCode), e.Message);

                    /// The precondition did not hold: the blob is not the generation the caller
                    /// selected, and it stays in place. Reported as by `removeObjectImpl`.
                    if (!object.etag.empty() && isETagConditionNotMet(e))
                    {
                        if (!changed_generation_error)
                            changed_generation_error = std::make_exception_ptr(Exception(
                                ErrorCodes::FILE_CHANGED_DURING_READ,
                                "Object {} was not deleted: it changed after it was selected (its `ETag` is no longer {})",
                                object.remote_path, object.etag));
                    }
                    else if (!throw_at_end)
                        throw_at_end = std::current_exception();

                    continue;
                }
            }
        }

        if (!pinned && throw_at_end)
            std::rethrow_exception(throw_at_end);
    }

    /// A changed object must not look like an ordinary failure, which the caller may skip.
    if (changed_generation_error)
        std::rethrow_exception(changed_generation_error);
    if (throw_at_end)
        std::rethrow_exception(throw_at_end);
}

void AzureObjectStorage::removeObjectsIfExist( /// NOLINT
    const StoredObjects & objects,
    StoredObjects * successful_objects)
{
    if (objects.empty())
        return;

    throwIfReadsBlobVersion("remove");

    auto client_ptr = client.get();
    auto blob_storage_log = BlobStorageLogWriter::create(name);

    if (isAdlsGen2Endpoint(connection_params.get()->endpoint))
    {
        /// An object that is no longer the generation the caller selected is left in place, but
        /// that must not keep the other objects from being deleted.
        std::exception_ptr throw_at_end;
        /// With pinned deletes an ordinary error is reported at the end too, so a later changed object is still found.
        const bool pinned = std::ranges::any_of(objects, [](const StoredObject & object) { return !object.etag.empty(); });
        std::exception_ptr other_error;
        for (const auto & object : objects)
        {
            try
            {
                removeObjectImpl(object, client_ptr, /*if_exists=*/ true, blob_storage_log, successful_objects);
            }
            catch (...)
            {
                if (getCurrentExceptionCode() == ErrorCodes::FILE_CHANGED_DURING_READ)
                {
                    if (!throw_at_end)
                        throw_at_end = std::current_exception();
                    continue;
                }
                /// An Azure error, such as a denied delete, must not hide a changed object either.
                if (!pinned)
                {
                    if (throw_at_end)
                        std::rethrow_exception(throw_at_end);
                    throw;
                }
                if (!other_error)
                    other_error = std::current_exception();
            }
        }
        if (throw_at_end)
            std::rethrow_exception(throw_at_end);
        if (other_error)
            std::rethrow_exception(other_error);
        return;
    }

    removeObjectsBatchIfExists(objects, client_ptr, blob_storage_log, successful_objects);
}

static void setAzureBlobTag(
    const std::shared_ptr<const AzureBlobStorage::ContainerClient> & client_ptr,
    const StoredObjects & objects,
    const String & tag_key,
    const String & tag_value,
    StoredObjects * successful_objects)
{
    auto log = getLogger("setAzureBlobTag");
    for (const StoredObject & object : objects)
    {
        const String & blob_name = object.remote_path;

        auto blob_client = client_ptr->GetBlobClient(blob_name);
        auto get_response = blob_client.GetTags();
        auto & tags = get_response.Value;
        const auto tag_iter = tags.find(tag_key);

        if (tag_iter != tags.end() && tag_iter->second == tag_value)
        {
            LOG_TRACE(log, "Azure blob {} skipped as it already had the tag {}={}", blob_name, tag_key, tag_value);
        }
        else
        {
            tags[tag_key] = tag_value;
            blob_client.SetTags(tags);
            LOG_TRACE(log, "Tags of Azure blob {} updated", blob_name);
        }

        if (successful_objects)
            successful_objects->emplace_back(object);
    }
}

void AzureObjectStorage::tagObjects( /// NOLINT
    const StoredObjects & objects,
    const std::string & tag_key,
    const std::string & tag_value,
    StoredObjects * successful_objects)
{
    throwIfReadsBlobVersion("tag");

    auto client_ptr = client.get();
    setAzureBlobTag(client_ptr, objects, tag_key, tag_value, successful_objects);
}

ObjectMetadata AzureObjectStorage::getObjectMetadataOfListedGeneration(const StoredObject & object) const
{
    ObjectMetadata metadata = getObjectMetadata(object.remote_path, /* with_tags */ false);

    /// A listing spells the `ETag` without the quotes that the `ETag` header of the properties has.
    const String listed_etag = ReadBufferFromAzureBlobStorage::quotedETag(object.etag);
    const String current_etag = ReadBufferFromAzureBlobStorage::quotedETag(metadata.etag);
    if (!listed_etag.empty() && current_etag != listed_etag)
        throw Exception(
            ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ,
            "Azure blob {} was replaced during read (ETag changed from {} to {}); retry the query, or set azure_validate_etag_on_read=0 to disable this check for table reads",
            object.remote_path, listed_etag, current_etag);

    return metadata;
}

ObjectMetadata AzureObjectStorage::getObjectMetadata(const std::string & path, bool) const
{
    auto client_ptr = client.get();
    /// The metadata must describe the version that `readObject` reads, not the current one:
    /// the size bounds the read, and the current version can be absent (a deleted blob).
    auto blob_client = client_ptr->GetBlobClient(path, blob_version_id);
    auto properties = blob_client.GetProperties().Value;

    ProfileEvents::increment(ProfileEvents::AzureGetProperties);
    if (client_ptr->IsClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskAzureGetProperties);

    ObjectMetadata result;
    result.size_bytes = properties.BlobSize;
    result.etag = AzureBlobStorage::getETag(properties.ETag, path);
    /// `attributes` is a map, so `emplace()` with no arguments would insert an empty key here.
    for (const auto & [key, value] : properties.Metadata)
        result.attributes[key] = value;
    result.last_modified = static_cast<std::chrono::system_clock::time_point>(properties.LastModified).time_since_epoch().count();
    return result;
}

std::optional<ObjectMetadata> AzureObjectStorage::tryGetObjectMetadata(const std::string & path, bool with_tags) const
try
{
    return getObjectMetadata(path, with_tags);
}
catch (const Azure::Storage::StorageException & e)
{
    if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
        return {};
    throw;
}

void AzureObjectStorage::copyObject( /// NOLINT
    const StoredObject & object_from,
    const StoredObject & object_to,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    std::optional<ObjectAttributes> object_to_attributes)
{
    throwIfReadsBlobVersion("copy");

    auto settings_ptr = settings.get();
    auto client_ptr = client.get();

    /// A source `ETag` pins the copy to the generation the caller saw; if it or the size is missing,
    /// one `HEAD` supplies both, so they describe the same generation.
    String src_etag = object_from.etag;
    size_t src_size = object_from.bytes_size;
    if (src_etag.empty() || src_size == StoredObject::UnknownSize)
    {
        auto object_metadata = getObjectMetadata(object_from.remote_path, false);
        /// Without an `ETag` the copy would proceed unpinned, so fail; checked before the comparison below,
        /// because an endpoint that reports nothing has not reported a change.
        if (object_metadata.etag.empty())
            throw Exception(
                ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                "Object {} was not copied: the endpoint reports no `ETag` for it, so the copy cannot "
                "be pinned to the generation of the object that is being copied",
                object_from.remote_path);

        if (!src_etag.empty() && AzureBlobStorage::normalizeETag(object_metadata.etag) != AzureBlobStorage::normalizeETag(src_etag))
            throw Exception(
                ErrorCodes::FILE_CHANGED_DURING_READ,
                "Object {} was not copied: it changed after it was selected (its `ETag` is {} instead of {})",
                object_from.remote_path, object_metadata.etag, src_etag);
        src_etag = object_metadata.etag;
        src_size = object_metadata.size_bytes;
    }

    ProfileEvents::increment(ProfileEvents::AzureCopyObject);
    if (client_ptr->IsClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskAzureCopyObject);
    LOG_TRACE(log, "AzureObjectStorage::copyObject of size {}", src_size);

    auto scheduler = threadPoolCallbackRunnerUnsafe<void>(getThreadPoolWriter(), ThreadName::AZURE_COPY_POOL);

    const auto & if_none_match = write_settings.object_storage_write_if_none_match;
    auto blob_storage_log = BlobStorageLogWriter::create(name);
    if (blob_storage_log)
        blob_storage_log->local_path = object_to.local_path;

    const String container = connection_params.get()->getContainer();

    try
    {
        copyAzureBlobStorageFile(
            client_ptr,
            client_ptr,
            container,
            object_from.remote_path,
            src_size,
            container,
            object_to.remote_path,
            settings_ptr,
            read_settings,
            object_to_attributes,
            scheduler,
            blob_storage_log,
            /* allow_copy_through_buffers= */ true,
            if_none_match,
            src_etag);
    }
    catch (const Azure::Core::RequestFailedException & e)
    {
        /// Azure answers 409 `BlobAlreadyExists` / 412 for a rejected `If-None-Match`. Report it the way the
        /// other object storages do, so a caller can tell an existing destination from a failed copy.
        if (!if_none_match.empty() && isAzureDestinationAlreadyExistsError(e))
            throw Exception(ErrorCodes::FILE_ALREADY_EXISTS,
                "Object {} already exists in container {}", object_to.remote_path, container);
        throw;
    }
}

void AzureObjectStorage::applyNewSettings(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    ContextPtr context,
    const ApplyNewSettingsOptions & options)
{
    auto new_settings = AzureBlobStorage::getRequestSettings(config, config_prefix, context->getSettingsRef());
    ClientInputs new_inputs{
        .sdk_max_retries = new_settings->sdk_max_retries,
        .sdk_retry_initial_backoff_ms = new_settings->sdk_retry_initial_backoff_ms,
        .sdk_retry_max_backoff_ms = new_settings->sdk_retry_max_backoff_ms,
    };
    settings.set(std::move(new_settings));

    /// The storage of a table is built from the query, not from a config section. The client is shared by all sessions
    /// and a query uses it after this call, so, as in `S3ObjectStorage::applyNewSettings`, a session never switches it to
    /// the server's own identity: a concurrent restricted query that already passed here would use it. A restricted
    /// session is refused if the client uses that identity. Only a forced rebuild by the server follows the context.
    /// A disk, or a table on a disk, keeps its configuration from the server and goes on below.
    if (const auto params_snapshot = connection_params.get();
        params_snapshot->follows_session_restriction && params_snapshot->usesServerManagedCredentials())
    {
        const bool restrict_now = context->shouldRestrictUserQueryS3Credentials();
        params_snapshot->checkSessionMayUseServerIdentity(restrict_now);
        if (!options.force_client_rebuild)
            return;

        std::lock_guard lock(client_inputs_mutex);
        /// A restricted context fails with `ACCESS_DENIED`; only loading a table falls back to no credentials.
        auto params = std::make_unique<AzureBlobStorage::ConnectionParams>(*connection_params.get());
        params->forbid_implicit_credentials = restrict_now;
        params->anonymous_fallback_for_server_credentials = false;
        client.set(AzureBlobStorage::getContainerClient(*params, /*readonly=*/ true));
        connection_params.set(std::move(params));
        return;
    }

    if (!options.allow_client_change)
        return;

    new_inputs.endpoint = AzureBlobStorage::processEndpoint(config, config_prefix);
    new_inputs.auth_config = AzureBlobStorage::readAuthConfig(config, config_prefix);

    /// This method may run on every query of a table working on a copy of a disk's object storage (see
    /// `StorageObjectStorageConfiguration::update`), so the client is rebuilt only when something it is built
    /// from changed. The request throttlers are built from the session settings of the query that created the
    /// client and are deliberately not compared: the client of a disk must not follow user sessions. The config
    /// reload of a server disk forces the rebuild (see `DiskObjectStorage::applyNewSettings`).
    std::lock_guard lock(client_inputs_mutex);
    if (!options.force_client_rebuild && client_inputs == new_inputs)
        return;

    bool is_client_for_disk = client.get()->IsClientForDisk();

    auto params = std::make_unique<AzureBlobStorage::ConnectionParams>();
    params->endpoint = new_inputs.endpoint;
    params->auth_method = AzureBlobStorage::getAuthMethod(new_inputs.auth_config);
    params->client_options = AzureBlobStorage::getClientOptions(context, context->getSettingsRef(), *settings.get(), is_client_for_disk);
    /// Endpoint and credentials come from the server configuration here, not from user SQL.
    params->forbid_implicit_credentials = false;
    params->blob_metadata = connection_params.get()->blob_metadata;

    auto new_client = AzureBlobStorage::getContainerClient(*params, /*readonly=*/ true);
    objects_location.set(std::make_unique<ObjectsLocation>(getObjectsLocation(*params)));
    client.set(std::move(new_client));
    /// Publish the parameters the new client was built from: the ADLS write/delete paths and
    /// `buildDataLakeFileClient` construct their clients from `connection_params` per request,
    /// so they must follow the rotated credentials and endpoint together with the blob client.
    connection_params.set(std::move(params));
    client_inputs = std::move(new_inputs);
}

}

#endif
