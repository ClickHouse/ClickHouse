#include <Backups/BackupIO_AzureBlobStorage.h>
#include <Common/setThreadName.h>

#if USE_AZURE_BLOB_STORAGE
#include <Common/maskURIPassword.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Interpreters/Context.h>
#include <IO/SharedThreadPools.h>
#include <IO/HTTPHeaderEntries.h>
#include <Disks/IO/ReadBufferFromAzureBlobStorage.h>
#include <Disks/IO/WriteBufferFromAzureBlobStorage.h>
#include <IO/AzureBlobStorage/copyAzureBlobStorageFile.h>
#include <Disks/IDisk.h>
#include <Disks/DiskType.h>

#include <Poco/Util/AbstractConfiguration.h>
#include <boost/algorithm/string.hpp>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/core/context.hpp>
#include <azure/core/url.hpp>
#include <azure/storage/common/storage_credential.hpp>

#include <filesystem>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{
    std::map<String, String> serializeAzureRequestSettings(
        const AzureBlobStorage::RequestSettings & settings, const ReadSettings & read_settings)
    {
        /// Only settings that backup Azure IO actually consumes are reported. Disk/list-only fields
        /// (read_only, list_object_keys_size) are intentionally omitted, as are the http_keep_alive_*
        /// fields (which come from server settings, not RequestSettings), so the map is not misleading
        /// about what the backup engine effectively uses.
        return {
            {"use_native_copy", settings.use_native_copy ? "1" : "0"},
            {"check_objects_after_upload", settings.check_objects_after_upload ? "1" : "0"},
            {"max_single_part_upload_size", std::to_string(settings.max_single_part_upload_size)},
            /// Backup reads use ReadBufferFromAzureBlobStorage, whose seek coalescing uses the read
            /// setting (remote_read_min_bytes_for_seek), not RequestSettings::min_bytes_for_seek.
            {"min_bytes_for_seek", std::to_string(read_settings.remote_fs_settings.min_bytes_for_seek)},
            {"max_single_read_retries", std::to_string(settings.max_single_read_retries)},
            {"max_single_download_retries", std::to_string(settings.max_single_download_retries)},
            {"min_upload_part_size", std::to_string(settings.min_upload_part_size)},
            {"max_upload_part_size", std::to_string(settings.max_upload_part_size)},
            {"max_single_part_copy_size", std::to_string(settings.max_single_part_copy_size)},
            {"max_unexpected_write_error_retries", std::to_string(settings.max_unexpected_write_error_retries)},
            {"max_inflight_parts_for_one_file", std::to_string(settings.max_inflight_parts_for_one_file)},
            {"max_blocks_in_multipart_upload", std::to_string(settings.max_blocks_in_multipart_upload)},
            {"strict_upload_part_size", std::to_string(settings.strict_upload_part_size)},
            {"upload_part_size_multiply_factor", std::to_string(settings.upload_part_size_multiply_factor)},
            {"upload_part_size_multiply_parts_count_threshold", std::to_string(settings.upload_part_size_multiply_parts_count_threshold)},
            {"sdk_max_retries", std::to_string(settings.sdk_max_retries)},
            {"sdk_retry_initial_backoff_ms", std::to_string(settings.sdk_retry_initial_backoff_ms)},
            {"sdk_retry_max_backoff_ms", std::to_string(settings.sdk_retry_max_backoff_ms)},
        };
    }

    /// The other disk of a copy can be of any type, and its description can carry credentials, such as a password in a URL.
    String maskedDescription(const DataSourceDescription & description)
    {
        String result = description.description;
        maskAzureConnectionStringSecrets(result);
        return result;
    }

    /// A disk that authenticates with a SAS has it in the query of the URL of every blob. The native copy sends
    /// that URL to the destination, so it must not be used for such a source.
    bool blobURLHasQuery(const AzureBlobStorage::ContainerClient & client, const String & blob)
    {
        return !Azure::Core::Url(client.GetBlockBlobClient(blob).GetUrl()).GetQueryParameters().empty();
    }

#if CLICKHOUSE_CLOUD
    /// The recorded endpoint of a snapshot's source disk as a service URL: scheme, host, port and path, without
    /// query parameters and trailing slashes. A source disk that authenticates with a SAS records it in the
    /// query, and one configured with a connection string records the connection string itself; the snapshot
    /// is read with the backup's credential in any case, so only the service URL is kept.
    String snapshotServiceURL(const String & endpoint)
    {
        Azure::Core::Url parsed;
        try
        {
            parsed = endpoint.starts_with("http") ? Azure::Core::Url(endpoint)
                                                  : Azure::Storage::_internal::ParseConnectionString(endpoint).BlobServiceUrl;
        }
        catch (const std::exception & e)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the endpoint of a lightweight snapshot: {}", e.what());
        }
        if (parsed.GetScheme().empty() || parsed.GetHost().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The endpoint of a lightweight snapshot is not a service URL");

        String url = parsed.GetScheme() + "://" + parsed.GetHost();
        if (parsed.GetPort() != 0)
            url += ":" + std::to_string(parsed.GetPort());
        if (!parsed.GetPath().empty())
            url += "/" + parsed.GetPath();
        while (url.ends_with('/'))
            url.pop_back();
        return url;
    }

    /// The connection string with its blob endpoint replaced by `service_url`. `CreateFromConnectionString()`
    /// takes the endpoint from the connection string alone, so this is how a connection string is pointed at
    /// the recorded endpoint of a snapshot; the account key or SAS it carries then authorises the reads there,
    /// or Azure refuses them if it belongs to another account.
    String withBlobEndpoint(const String & connection_string, const String & service_url)
    {
        std::vector<String> parts;
        boost::split(parts, connection_string, boost::is_any_of(";"));
        String result;
        for (const auto & part : parts)
            if (!part.empty() && !part.starts_with("BlobEndpoint="))
                result += part + ";";
        return result + "BlobEndpoint=" + service_url;
    }
#endif
}

#if CLICKHOUSE_CLOUD
AzureBlobStorage::ConnectionParams makeSnapshotSourceConnectionParams(
    const AzureBlobStorage::ConnectionParams & backup_connection_params, const String & endpoint, const String & blob_namespace)
{
    auto connection_params = backup_connection_params;

    /// The objects are read from the recorded endpoint with the backup's credential, as the S3 reader does.
    const String service_url = snapshotServiceURL(endpoint);
    if (const auto * connection_string = std::get_if<AzureBlobStorage::ConnectionString>(&connection_params.auth_method))
    {
        const String repointed = withBlobEndpoint(connection_string->toUnderType(), service_url);
        connection_params.auth_method = AzureBlobStorage::ConnectionString{repointed};
        connection_params.endpoint.storage_account_url = repointed;
    }
    else
        connection_params.endpoint.storage_account_url = service_url;

    const auto slash_pos = blob_namespace.find('/');
    connection_params.endpoint.container_name = blob_namespace.substr(0, slash_pos);
    connection_params.endpoint.prefix = (slash_pos == String::npos) ? "" : blob_namespace.substr(slash_pos + 1);

    /// The snapshot was taken from this container, so it exists; the existence check is also a
    /// container-level request.
    connection_params.endpoint.container_already_exists = true;
    return connection_params;
}
#endif

BackupReaderAzureBlobStorage::BackupReaderAzureBlobStorage(
    const AzureBlobStorage::ConnectionParams & connection_params_,
    const String & blob_path_,
    bool allow_azure_native_copy,
    const ReadSettings & read_settings_,
    const WriteSettings & write_settings_,
    const ContextPtr & context_)
    : BackupReaderDefault(read_settings_, write_settings_, getLogger("BackupReaderAzureBlobStorage"))
    , data_source_description{DataSourceType::ObjectStorage, ObjectStorageType::Azure, MetadataStorageType::None, connection_params_.getConnectionURLWithoutQuery(), false, false, ""}
    , connection_params(connection_params_)
    , blob_path(blob_path_)
{
    auto client_ptr = AzureBlobStorage::getContainerClient(connection_params, /*readonly=*/ false);
    auto settings_ptr = AzureBlobStorage::getRequestSettingsForBackup(context_, connection_params.endpoint.storage_account_url, allow_azure_native_copy);

    object_storage = std::make_unique<AzureObjectStorage>(
        "BackupReaderAzureBlobStorage",
        std::move(client_ptr),
        std::move(settings_ptr),
        connection_params,
        connection_params.getContainer(),
        connection_params.getConnectionURL(),
        /*common_key_prefix*/ "");

    client = object_storage->getAzureBlobStorageClient();
    settings = object_storage->getSettings();
}

BackupReaderAzureBlobStorage::~BackupReaderAzureBlobStorage() = default;

std::map<String, String> BackupReaderAzureBlobStorage::getSerializedSettings() const
{
    return serializeAzureRequestSettings(*settings, read_settings);
}

bool BackupReaderAzureBlobStorage::fileExists(const String & file_name)
{
    String key = fs::path(blob_path) / file_name;
    return object_storage->exists(StoredObject(key));
}

UInt64 BackupReaderAzureBlobStorage::getFileSize(const String & file_name)
{
    String key = fs::path(blob_path) / file_name;
    ObjectMetadata object_metadata = object_storage->getObjectMetadata(key, /*with_tags=*/ false);
    return object_metadata.size_bytes;
}

std::unique_ptr<ReadBufferFromFileBase> BackupReaderAzureBlobStorage::readFile(const String & file_name)
{
    String key = fs::path(blob_path) / file_name;
    return std::make_unique<ReadBufferFromAzureBlobStorage>(
        client, key, read_settings, settings->max_single_read_retries,
        settings->max_single_download_retries);
}

void BackupReaderAzureBlobStorage::copyFileToDisk(const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
                                    DiskPtr destination_disk, const String & destination_path, WriteMode write_mode,
                                    const CopyFileToDiskWrapper & wrapper)
{
    auto destination_data_source_description = destination_disk->getDataSourceDescription();
    LOG_TRACE(log, "Source description {}, destination description {}", data_source_description.description, maskedDescription(destination_data_source_description));
    if (destination_data_source_description.object_storage_type == ObjectStorageType::Azure
        && destination_data_source_description.is_encrypted == encrypted_in_backup)
    {
        LOG_TRACE(log, "Copying {} from AzureBlobStorage to disk {}", path_in_backup, destination_disk->getName());
        auto write_blob_function = [&](const Strings & dst_blob_path, WriteMode mode, const std::optional<ObjectAttributes> &) -> size_t
        {
            /// Object storage always uses mode `Rewrite` because it simulates append using metadata and different files.
            if (dst_blob_path.size() != 2 || mode != WriteMode::Rewrite)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Blob writing function called with unexpected blob_path.size={} or mode={}",
                                dst_blob_path.size(), mode);

            auto copy_blob_storage_log = BlobStorageLogWriter::create(destination_disk->getName());
            if (copy_blob_storage_log)
                copy_blob_storage_log->local_path = destination_path;

            copyAzureBlobStorageFile(
                client,
                destination_disk->getObjectStorage()->getAzureBlobStorageClient(),
                connection_params.getContainer(),
                fs::path(blob_path) / path_in_backup,
                file_size,
                /* dest_container */ dst_blob_path[1],
                /* dest_path */ dst_blob_path[0],
                settings,
                read_settings,
                std::optional<ObjectAttributes>(),
                threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::AZURE_BACKUP_READER),
                copy_blob_storage_log);

            return file_size;
        };

        destination_disk->writeFileUsingBlobWritingFunction(destination_path, write_mode, write_blob_function);
        return; /// copied!
    }

    /// Fallback to copy through buffers.
    BackupReaderDefault::copyFileToDisk(path_in_backup, file_size, encrypted_in_backup, destination_disk, destination_path, write_mode, wrapper);
}


BackupWriterAzureBlobStorage::BackupWriterAzureBlobStorage(
    const AzureBlobStorage::ConnectionParams & connection_params_,
    const String & blob_path_,
    bool allow_azure_native_copy,
    const ReadSettings & read_settings_,
    const WriteSettings & write_settings_,
    const ContextPtr & context_,
    bool attempt_to_create_container)
    : BackupWriterDefault(read_settings_, write_settings_, getLogger("BackupWriterAzureBlobStorage"))
    , data_source_description{DataSourceType::ObjectStorage, ObjectStorageType::Azure, MetadataStorageType::None, connection_params_.getConnectionURLWithoutQuery(), false, false, ""}
    , connection_params(connection_params_)
    , blob_path(blob_path_)
{
    if (!attempt_to_create_container)
        connection_params.endpoint.container_already_exists = true;

    auto client_ptr = AzureBlobStorage::getContainerClient(connection_params, /*readonly=*/ false);
    auto settings_ptr = AzureBlobStorage::getRequestSettingsForBackup(context_, connection_params.endpoint.storage_account_url, allow_azure_native_copy);

    object_storage = std::make_unique<AzureObjectStorage>(
        "BackupWriterAzureBlobStorage",
        std::move(client_ptr),
        std::move(settings_ptr),
        connection_params,
        connection_params.getContainer(),
        connection_params.getConnectionURL(),
        /*common_key_prefix*/ "");


    client = object_storage->getAzureBlobStorageClient();
    settings = object_storage->getSettings();

    if (auto blob_storage_system_log = context_->getBlobStorageLog())
    {
        blob_storage_log = std::make_shared<BlobStorageLogWriter>(blob_storage_system_log);
        if (context_->hasQueryContext())
            blob_storage_log->query_id = context_->getQueryContext()->getCurrentQueryId();
    }
}

bool BackupWriterAzureBlobStorage::copyFileFromDiskNatively(
    const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
{
    /// Use the native copy as a more optimal way to copy a file from AzureBlobStorage to AzureBlobStorage if it's possible.
    auto source_data_source_description = src_disk->getDataSourceDescription();
    LOG_TRACE(log, "Source description {}, destination description {}", maskedDescription(source_data_source_description), data_source_description.description);
    if (source_data_source_description.object_storage_type == ObjectStorageType::Azure
        && source_data_source_description.is_encrypted == copy_encrypted)
    {
        /// getBlobPath() can return more than 2 elements if the file is stored as multiple objects in AzureBlobStorage container.
        /// In this case we can't use the native copy.
        if (auto src_blob_path = src_disk->getBlobPath(src_path); src_blob_path.size() == 2)
        {
            /// The Azure-to-Azure copy transfers the whole source blob, so it can be used only when the
            /// request covers the entire source. `start_pos != 0` is not a sound test, because a prefix
            /// [0, length) of a bigger file is a range too. `length` counts the bytes actually copied,
            /// so an encrypted source must be measured with its encrypted size.
            const size_t source_size
                = copy_encrypted ? src_disk->getEncryptedFileSize(src_path) : src_disk->getFileSize(src_path);

            if ((start_pos == 0) && (length == source_size))
            {
                auto src_client = src_disk->getObjectStorage()->getAzureBlobStorageClient();
                if (blobURLHasQuery(*src_client, src_blob_path[0]))
                {
                    LOG_TRACE(
                        log,
                        "Copying file {} from disk {} through buffers: the URL of its blob has a query, "
                        "which the native copy would send to the destination",
                        src_path, src_disk->getName());
                    return false;
                }

                LOG_TRACE(log, "Copying file {} from disk {} to AzureBlobStorage", src_path, src_disk->getName());
                return copyAzureBlobStorageFile(
                    src_client,
                    client,
                    /* src_container */ src_blob_path[1],
                    /* src_path */ src_blob_path[0],
                    length,
                    connection_params.getContainer(),
                    fs::path(blob_path) / path_in_backup,
                    settings,
                    read_settings,
                    std::optional<ObjectAttributes>(),
                    threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::AZURE_BACKUP_WRITER),
                    blob_storage_log,
                    /* allow_copy_through_buffers= */ false);
            }

            LOG_TRACE(
                log,
                "Copying the range [{}, {}) of file {} of size {} from disk {} through buffers: "
                "an Azure-to-Azure copy cannot copy a part of a blob",
                start_pos, start_pos + length, src_path, source_size, src_disk->getName());
        }
    }

    return false;
}

bool BackupWriterAzureBlobStorage::copyFileFromBlobPath(
    const String & path_in_backup,
    DiskPtr src_disk,
    const String & src_blob_key,
    const String & src_blob_namespace,
    bool copy_encrypted,
    UInt64 start_pos,
    UInt64 length,
    UInt64 src_object_size,
    const CreateReadBufferFunction & /* create_fallback_read_buffer */)
{
    if (src_disk->getDataSourceDescription().is_encrypted != copy_encrypted)
        return false;

    /// The copy reads from the container the client of the disk reaches (`src_blob_namespace` is passed to
    /// `copyAzureBlobStorageFile` only for logging), so the type and the namespace are checked on the object
    /// storage whose client the copy uses: a reload can replace the client, or switch the local location of the
    /// disk, between two separate reads. The account is checked earlier by the caller and can still change in between.
    auto src_object_storage = src_disk->getObjectStorage();
    while (auto inner = src_object_storage->getUnderlying())
        src_object_storage = std::move(inner);
    const auto * azure_object_storage = typeid_cast<const AzureObjectStorage *>(src_object_storage.get());
    if (!azure_object_storage)
        return false;
    const auto source = azure_object_storage->getClientAndNamespace();
    if (source.objects_namespace != src_blob_namespace)
        return false;

    if (blobURLHasQuery(*source.client, src_blob_key))
    {
        LOG_TRACE(
            log,
            "Cannot copy blob {} from disk {} with the Azure-to-Azure copy: the URL of the blob has a query, "
            "which the native copy would send to the destination",
            src_blob_key, src_disk->getName());
        return false;
    }

    /// The Azure-to-Azure copy transfers the whole source blob and cannot copy a byte range, so it is
    /// usable only when the request covers the entire source. `start_pos != 0` is not a sound test,
    /// because a prefix [0, length) of a bigger blob is a range too. Anything else must go through
    /// buffers, which the caller does when we return false.
    if ((start_pos != 0) || (length != src_object_size))
    {
        LOG_TRACE(
            log,
            "Cannot copy the range [{}, {}) of blob {} of size {} from disk {} with the Azure-to-Azure copy, "
            "which cannot copy a part of a blob",
            start_pos, start_pos + length, src_blob_key, src_object_size, src_disk->getName());
        return false;
    }

    LOG_TRACE(log, "Copying blob {} from disk {} to AzureBlobStorage", src_blob_key, src_disk->getName());

    return copyAzureBlobStorageFile(
        source.client,
        client,
        /* src_container */ src_blob_namespace,
        /* src_path */ src_blob_key,
        length,
        connection_params.getContainer(),
        fs::path(blob_path) / path_in_backup,
        settings,
        read_settings,
        std::optional<ObjectAttributes>(),
        threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::AZURE_BACKUP_WRITER),
        blob_storage_log,
        /* allow_copy_through_buffers= */ false);
}

void BackupWriterAzureBlobStorage::copyFile(const String & destination, const String & source, size_t size)
{
    LOG_TRACE(log, "Copying file inside backup from {} to {} ", source, destination);
    copyAzureBlobStorageFile(
       client,
       client,
       connection_params.getContainer(),
       fs::path(blob_path)/ source,
       size,
       /* dest_container */ connection_params.getContainer(),
       /* dest_path */ fs::path(blob_path) / destination,
       settings,
       read_settings,
       std::optional<ObjectAttributes>(),
       threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::AZURE_BACKUP_WRITER),
       blob_storage_log);
}

void BackupWriterAzureBlobStorage::copyDataToFile(
    const String & path_in_backup,
    const CreateReadBufferFunction & create_read_buffer,
    UInt64 start_pos,
    UInt64 length)
{
    copyDataToAzureBlobStorageFile(
        create_read_buffer,
        start_pos,
        length,
        client,
        connection_params.getContainer(),
        fs::path(blob_path) / path_in_backup,
        settings,
        threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(),
        ThreadName::AZURE_BACKUP_WRITER),
        blob_storage_log);
}

BackupWriterAzureBlobStorage::~BackupWriterAzureBlobStorage() = default;

std::map<String, String> BackupWriterAzureBlobStorage::getSerializedSettings() const
{
    return serializeAzureRequestSettings(*settings, read_settings);
}

bool BackupWriterAzureBlobStorage::fileExists(const String & file_name)
{
    String key = fs::path(blob_path) / file_name;
    return object_storage->exists(StoredObject(key));
}

UInt64 BackupWriterAzureBlobStorage::getFileSize(const String & file_name)
{
    String key = fs::path(blob_path) / file_name;
    ObjectMetadata object_metadata = object_storage->getObjectMetadata(key, /*with_tags=*/ false);
    return object_metadata.size_bytes;
}

std::unique_ptr<ReadBuffer> BackupWriterAzureBlobStorage::readFile(const String & file_name, size_t /*expected_file_size*/)
{
    String key = fs::path(blob_path) / file_name;
    return std::make_unique<ReadBufferFromAzureBlobStorage>(
        client, key, read_settings, settings->max_single_read_retries,
        settings->max_single_download_retries);
}

std::unique_ptr<WriteBuffer> BackupWriterAzureBlobStorage::writeFile(const String & file_name)
{
    return writeFileImpl(file_name, write_settings);
}

std::unique_ptr<WriteBuffer> BackupWriterAzureBlobStorage::writeFileIfNotExists(const String & file_name)
{
    WriteSettings conditional_write_settings = write_settings;
    conditional_write_settings.object_storage_write_if_none_match = "*";
    return writeFileImpl(file_name, conditional_write_settings);
}

std::unique_ptr<WriteBuffer> BackupWriterAzureBlobStorage::writeFileImpl(const String & file_name, const WriteSettings & file_write_settings)
{
    String key = fs::path(blob_path) / file_name;
    return std::make_unique<WriteBufferFromAzureBlobStorage>(
        client,
        key,
        DBMS_DEFAULT_BUFFER_SIZE,
        file_write_settings,
        settings,
        connection_params.getContainer(),
        blob_storage_log,
        threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::AZURE_BACKUP_WRITER));
}

void BackupWriterAzureBlobStorage::removeFile(const String & file_name)
{
    String key = fs::path(blob_path) / file_name;
    StoredObject object(key);
    object_storage->removeObjectIfExists(object);
}

void BackupWriterAzureBlobStorage::removeFiles(const Strings & file_names)
{
    StoredObjects objects;
    for (const auto & file_name : file_names)
        objects.emplace_back(fs::path(blob_path) / file_name);

    object_storage->removeObjectsIfExist(objects);

}

}

#endif
