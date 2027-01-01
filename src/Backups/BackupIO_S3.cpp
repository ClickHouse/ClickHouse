#include <Backups/BackupIO_S3.h>

#if USE_AWS_S3
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Throttler.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Interpreters/Context.h>
#include <IO/SharedThreadPools.h>
#include <IO/ReadBufferFromS3.h>
#include <IO/WriteBufferFromS3.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/S3/copyS3File.h>
#include <IO/S3/deleteFileFromS3.h>
#include <IO/S3/Client.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/getObjectInfo.h>
#include <Disks/IDisk.h>
#include <Disks/DiskEncrypted.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSCommon.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSObjectStorage.h>
#include <IO/copyData.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <aws/core/auth/AWSCredentials.h>

#include <boost/algorithm/string/predicate.hpp>

#include <filesystem>


namespace fs = std::filesystem;

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 backup_restore_s3_retry_attempts;
    extern const SettingsUInt64 backup_s3_expired_token_retry_timeout_ms;
    extern const SettingsUInt64 backup_restore_s3_retry_initial_backoff_ms;
    extern const SettingsUInt64 backup_restore_s3_retry_max_backoff_ms;
    extern const SettingsFloat backup_restore_s3_retry_jitter_factor;
    extern const SettingsBool enable_s3_requests_logging;
    extern const SettingsBool s3_slow_all_threads_after_network_error;
    extern const SettingsBool backup_slow_all_threads_after_retryable_s3_error;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 s3_max_redirects;
}

namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsUInt64 expiration_window_seconds;
    extern const S3AuthSettingsBool no_sign_request;
    extern const S3AuthSettingsString region;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsSecretString server_side_encryption_customer_key_base64;
    extern const S3AuthSettingsBool use_environment_credentials;
    extern const S3AuthSettingsBool use_insecure_imds_request;

    extern const S3AuthSettingsString role_arn;
    extern const S3AuthSettingsString role_session_name;
    extern const S3AuthSettingsString external_id;
    extern const S3AuthSettingsSecretString session_token;
    extern const S3AuthSettingsString http_client;
    extern const S3AuthSettingsString service_account;
    extern const S3AuthSettingsString metadata_service;
    extern const S3AuthSettingsString request_token_path;
    extern const S3AuthSettingsString google_adc_client_id;
    extern const S3AuthSettingsSecretString google_adc_client_secret;
    extern const S3AuthSettingsSecretString google_adc_refresh_token;
    extern const S3AuthSettingsSecretString google_service_account_key;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsBool allow_native_copy;
    extern const S3RequestSettingsBool check_objects_after_upload;
    extern const S3RequestSettingsString storage_class_name;
    extern const S3RequestSettingsUInt64 http_max_fields;
    extern const S3RequestSettingsUInt64 http_max_field_name_size;
    extern const S3RequestSettingsUInt64 http_max_field_value_size;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{
/// The retries of all requests of `BACKUP` and `RESTORE` to S3 and to GCS.
S3::PocoHTTPClientConfiguration::RetryStrategy getBackupRetryStrategy(const Settings & local_settings)
{
    return S3::PocoHTTPClientConfiguration::RetryStrategy{
        .max_retries = static_cast<unsigned>(local_settings[Setting::backup_restore_s3_retry_attempts]),
        .initial_delay_ms = static_cast<unsigned>(local_settings[Setting::backup_restore_s3_retry_initial_backoff_ms]),
        .max_delay_ms = static_cast<unsigned>(local_settings[Setting::backup_restore_s3_retry_max_backoff_ms]),
        .jitter_factor = static_cast<double>(local_settings[Setting::backup_restore_s3_retry_jitter_factor])};
}

class S3BackupClientCreator
{
public:
    explicit S3BackupClientCreator(const ContextPtr & context)
    {
        const Settings & local_settings = context->getSettingsRef();
        retry_strategy = getBackupRetryStrategy(local_settings);
        slow_all_threads_after_retryable_error = local_settings[Setting::backup_slow_all_threads_after_retryable_s3_error];
        expired_token_retry_timeout_ms = local_settings[Setting::backup_s3_expired_token_retry_timeout_ms];
    }

    S3BackupDiskClientFactory::Entry operator()(DiskPtr disk) const
    {
        auto disk_client = disk->getS3StorageClient();

        auto config = disk_client->getClientConfiguration();
        config.retry_strategy = retry_strategy;
        config.s3_slow_all_threads_after_retryable_error = slow_all_threads_after_retryable_error;
        config.expired_token_retry_timeout_ms = expired_token_retry_timeout_ms;

        return {disk_client->cloneWithConfigurationOverride(config), disk_client};
    }

private:
    S3::PocoHTTPClientConfiguration::RetryStrategy retry_strategy;
    bool slow_all_threads_after_retryable_error = false;
    UInt64 expired_token_retry_timeout_ms = 0;
};

    /// The S3 settings of a backup reader or writer: the server `<s3>` config, then the endpoint settings, then
    /// the credentials of a named collection, then the query settings.
    S3Settings resolveBackupS3Settings(
        const S3::URI & s3_uri,
        const std::optional<S3::S3AuthSettings> & named_collection_auth,
        bool allow_native_copy,
        const ContextPtr & context,
        bool is_internal_backup)
    {
        S3Settings settings;
        /// Validated by updateFromSettings below, after the endpoint and query settings.
        settings.loadFromConfig(context->getConfigRefSlow(), "s3", context->getSettingsRef(), /* validate_settings */ false);

        if (auto endpoint_settings = context->getStorageS3Settings().getSettings(
                s3_uri.uri.toString(), context->getUserName(), /*ignore_user=*/is_internal_backup))
        {
            settings.updateIfChanged(*endpoint_settings);
        }

        /// A backup named collection fully overrides the credential fields (so a URL-only collection stays
        /// anonymous); the explicit url/key form passes no override and keeps the server `<s3>` config values.
        if (named_collection_auth)
        {
            /// `updateIfChanged` cannot clear non-scalar fields, so under the restriction first drop the server
            /// `<s3>`/endpoint request-auth material (headers/access headers and SSE-C/SSE-KMS keys); a URL-only
            /// collection then stays anonymous and an explicit-key collection does not inherit the server SSE keys.
            if (context->shouldRestrictUserQueryS3Credentials())
                settings.auth_settings.clearServerManagedRequestAuth();
            settings.auth_settings.updateIfChanged(*named_collection_auth);
        }

        settings.request_settings.updateFromSettings(context->getSettingsRef(), /* if_changed */true);
        settings.request_settings[S3RequestSetting::allow_native_copy] = allow_native_copy;
        return settings;
    }

    std::shared_ptr<S3::Client> makeS3Client(
        const S3::URI & s3_uri,
        const String & access_key_id,
        std::string_view secret_access_key,
        String role_arn,
        String role_session_name,
        String external_id,
        const std::optional<S3::S3AuthSettings> & named_collection_auth,
        const S3Settings & settings,
        const ContextPtr & context)
    {
        s3_uri.checkRemoteHostFilter(context->getGlobalContext()->getRemoteHostFilter());

        const bool from_named_collection = named_collection_auth.has_value();
        /// A `gcp_oauth` is server-managed unless the named collection supplied it itself.
        const bool gcp_oauth_supplied_by_query = named_collection_auth
            && boost::iequals(String((*named_collection_auth)[S3AuthSetting::http_client]), "gcp_oauth");

        Aws::Auth::AWSCredentials credentials{Aws::String(access_key_id), Aws::String(secret_access_key)};
        NormalizedHTTPHeaderEntries headers;
        SecretString session_token = settings.auth_settings[S3AuthSetting::session_token];
        SecretString sse_customer_key = settings.auth_settings[S3AuthSetting::server_side_encryption_customer_key_base64];
        S3::ServerSideEncryptionKMSConfig sse_kms_config = settings.auth_settings.server_side_encryption_kms_config;
        /// Whether the base key pair came from the request rather than the server `<s3>` config fallback below.
        const bool base_keys_supplied_by_query = !access_key_id.empty();
        if (access_key_id.empty())
        {
            credentials = Aws::Auth::AWSCredentials(Aws::String(settings.auth_settings[S3AuthSetting::access_key_id].value), Aws::String(settings.auth_settings[S3AuthSetting::secret_access_key].value));
            headers = settings.auth_settings.headers;
        }

        /// The explicit `BACKUP ... TO S3(url, ak, sk)` form supplies its own keys but has no way to supply a
        /// session_token, so any token here was inherited from the server `<s3>`/endpoint config. Clear it so
        /// the server's temporary token is not sent with the query's keys (a named collection carries its own).
        if (base_keys_supplied_by_query && !from_named_collection)
            session_token.clear();

        /// Neither the explicit `url, ak, sk` form nor the bare `url` form can supply request-auth material, so
        /// under the restriction any headers / SSE-C / SSE-KMS here came from the server `<s3>`/endpoint config.
        /// Drop them: the explicit-key form must not send the server's material alongside the query's keys, and
        /// the bare-URL form that resolves to an anonymous/NOSIGN client must stay genuinely anonymous rather
        /// than still sending operator headers or encryption keys. A named collection is handled in `resolveBackupS3Settings`.
        if (!from_named_collection && context->shouldRestrictUserQueryS3Credentials())
        {
            sse_customer_key.clear();
            sse_kms_config = {};
            headers.clear();
        }

        /// `s3_request_payer` can come from the query, so its header must obey the HTTP header filter.
        auto request_payer_headers = settings.auth_settings.getRequestPayerHeaders();
        context->getHTTPHeaderFilter().checkHeaders(request_payer_headers);
        headers.append(request_payer_headers);

        const auto & request_settings = settings.request_settings;
        const auto & server_settings = context->getGlobalContext()->getServerSettings();
        const Settings & local_settings = context->getSettingsRef();

        /// The passed-in role_arn comes from the query/named collection; if empty, fall back to server config.
        const bool role_arn_supplied_by_query = !role_arn.empty();
        if (role_arn.empty())
        {
            role_arn = settings.auth_settings[S3AuthSetting::role_arn];
            role_session_name = settings.auth_settings[S3AuthSetting::role_session_name];
            external_id = settings.auth_settings[S3AuthSetting::external_id];
        }

        /// Under the restriction a query-supplied role_arn is honored (STS assume-role is the documented way
        /// to grant ClickHouse Cloud access to a private bucket), but it may be assumed only with the request's
        /// own base keys or the server's ambient identity, never the server `<s3>` static keys as the STS base;
        /// and a server-configured role is not applied to user requests at all. So drop a server-inherited
        /// role, and (positional/`extra_credentials` form only) drop server-config base keys that a query role
        /// would otherwise pick up, letting the assume-role call fall through to the ambient provider chain.
        /// A named-collection role keeps its keys from the collection (a query-overridden role is handled in
        /// registerBackupEngineS3).
        if (context->shouldRestrictUserQueryS3Credentials())
        {
            if (!role_arn.empty() && !role_arn_supplied_by_query)
            {
                role_arn.clear();
                role_session_name.clear();
                external_id.clear();
            }
            else if (!from_named_collection && role_arn_supplied_by_query && !base_keys_supplied_by_query)
            {
                credentials = Aws::Auth::AWSCredentials();
                session_token.clear();
            }
        }


        S3::PocoHTTPClientConfiguration client_configuration = S3::ClientFactory::instance().createClientConfiguration(
            settings.auth_settings[S3AuthSetting::region].value,
            context->getRemoteHostFilter(),
            static_cast<unsigned>(server_settings[ServerSetting::s3_max_redirects]),
            getBackupRetryStrategy(local_settings),

            local_settings[Setting::s3_slow_all_threads_after_network_error],
            local_settings[Setting::backup_slow_all_threads_after_retryable_s3_error],
            local_settings[Setting::enable_s3_requests_logging],
            /* group = */ HTTPConnectionGroupType::STORAGE,
            /* opt_disk_name = */ {},
            request_settings.request_throttler,
            s3_uri.uri.getScheme());

        client_configuration.endpointOverride = s3_uri.endpoint;
        client_configuration.expired_token_retry_timeout_ms = local_settings[Setting::backup_s3_expired_token_retry_timeout_ms];
        /// Increase connect timeout
        client_configuration.connectTimeoutMs = 10 * 1000;
        /// Requests in backups can be extremely long, set to one hour
        client_configuration.requestTimeoutMs = 60 * 60 * 1000;
        client_configuration.http_keep_alive_timeout = S3::DEFAULT_KEEP_ALIVE_TIMEOUT;
        client_configuration.http_keep_alive_max_requests = S3::DEFAULT_KEEP_ALIVE_MAX_REQUESTS;
        client_configuration.http_max_fields = request_settings[S3RequestSetting::http_max_fields];
        client_configuration.http_max_field_name_size = request_settings[S3RequestSetting::http_max_field_name_size];
        client_configuration.http_max_field_value_size = request_settings[S3RequestSetting::http_max_field_value_size];

        client_configuration.http_client = settings.auth_settings[S3AuthSetting::http_client];
        client_configuration.service_account = settings.auth_settings[S3AuthSetting::service_account];
        client_configuration.metadata_service = settings.auth_settings[S3AuthSetting::metadata_service];
        client_configuration.request_token_path = settings.auth_settings[S3AuthSetting::request_token_path];
        /// Propagate the explicit Google ADC triple or service account key so a user-supplied `gcp_oauth` is accepted by the restriction.
        client_configuration.google_adc_client_id = settings.auth_settings[S3AuthSetting::google_adc_client_id];
        client_configuration.google_adc_client_secret = settings.auth_settings[S3AuthSetting::google_adc_client_secret];
        client_configuration.google_adc_refresh_token = settings.auth_settings[S3AuthSetting::google_adc_refresh_token];
        client_configuration.google_service_account_key = settings.auth_settings[S3AuthSetting::google_service_account_key];

        /// Drop a server-inherited `gcp_oauth` (so the backup uses its explicit keys). The ADC triple or service
        /// account key is only ever supplied by a named collection, which also sets `gcp_oauth_supplied_by_query`; so
        /// when the `gcp_oauth` is not query-supplied, the credential here is server config too and must be dropped
        /// with it. Otherwise a server `<s3>` `gcp_oauth` plus a full ADC triple or a key would be treated as explicit and mint a
        /// server bearer token to the user-chosen endpoint. A query-supplied `gcp_oauth` is left in place (and
        /// reaches the central `getCredentialsProvider` rejection when it has no ADC triple).
        if (boost::iequals(client_configuration.http_client, "gcp_oauth")
            && !gcp_oauth_supplied_by_query && context->shouldRestrictUserQueryS3Credentials())
        {
            client_configuration.http_client.clear();
            client_configuration.service_account.clear();
            client_configuration.metadata_service.clear();
            client_configuration.request_token_path.clear();
            client_configuration.google_adc_client_id.clear();
            client_configuration.google_adc_client_secret.clear();
            client_configuration.google_adc_refresh_token.clear();
            client_configuration.google_service_account_key.clear();
        }

        S3::ClientSettings client_settings{
            .use_virtual_addressing = s3_uri.is_virtual_hosted_style,
            .gcs_issue_compose_request = context->getConfigRefSlow().getBool("s3.gcs_issue_compose_request", false),
            .is_s3express_bucket = S3::isS3ExpressEndpoint(s3_uri.endpoint),
        };

        S3::CredentialsConfiguration credentials_configuration
        {
            settings.auth_settings[S3AuthSetting::use_environment_credentials],
            settings.auth_settings[S3AuthSetting::use_insecure_imds_request],
            settings.auth_settings[S3AuthSetting::expiration_window_seconds],
            settings.auth_settings[S3AuthSetting::no_sign_request],
            std::move(role_arn),
            std::move(role_session_name),
            std::move(external_id),
            /*sts_endpoint_override=*/""
        };

        /// BACKUP/RESTORE TO S3 is driven by user SQL, so it must not be able to reuse the server's own
        /// S3 credentials.
        credentials_configuration.forbid_implicit_credentials = context->shouldRestrictUserQueryS3Credentials();

        /// `gcp_oauth` adds an `Authorization` header to every request, so it must obey the same filter.
        if (boost::iequals(client_configuration.http_client, "gcp_oauth"))
        {
            HTTPHeaderEntries gcp_oauth_headers{{"Authorization", "Bearer"}};
            context->getHTTPHeaderFilter().checkHeaders(gcp_oauth_headers);
        }

        auto shared_cache = S3::ClientCacheRegistry::instance().getOrCreateCacheForKey(s3_uri.endpoint, s3_uri.bucket);

        return S3::ClientFactory::instance().create(
            client_configuration,
            client_settings,
            credentials.GetAWSAccessKeyId(),
            credentials.GetAWSSecretKey(),
            sse_customer_key,
            sse_kms_config,
            std::move(headers),
            std::move(credentials_configuration),
            session_token,
            shared_cache);
    }

    /// A file of a disk on an object storage that is a single object: `IDisk::getBlobPath` returns `[key, bucket]` for
    /// it, and more elements for a file of several objects. The blob writing function gets the same.
    struct ObjectInBucket
    {
        String key;
        String bucket;
    };

    std::optional<ObjectInBucket> tryGetSingleObject(const Strings & blob_path)
    {
        if (blob_path.size() != 2)
            return std::nullopt;
        return ObjectInBucket{.key = blob_path[0], .bucket = blob_path[1]};
    }

    /// The number of bytes that a copy of a whole file reads from the disk. An encrypted copy transfers the file as it is
    /// stored, so it is measured with its encrypted size.
    size_t getSizeToCopy(const IDisk & disk, const String & path, bool copy_encrypted)
    {
        return copy_encrypted ? disk.getEncryptedFileSize(path) : disk.getFileSize(path);
    }

    /// The object that a blob writing function of `IDisk::writeFileUsingBlobWritingFunction` must write.
    ObjectInBucket getObjectToWrite(const Strings & blob_path, WriteMode mode)
    {
        /// Object storage always uses mode `Rewrite` because it simulates append using metadata and different files.
        auto object = tryGetSingleObject(blob_path);
        if (!object || mode != WriteMode::Rewrite)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Blob writing function called with unexpected blob_path.size={} or mode={}",
                            blob_path.size(), mode);
        return std::move(*object);
    }

#if USE_GOOGLE_CLOUD
    /// The number of `DiskEncrypted` layers of `disk`, each of which encrypts the data once more on its way to the objects.
    size_t countEncryptionLayers(const DiskPtr & disk)
    {
        size_t layers = 0;
        for (DiskPtr current = disk; current; current = current->getDelegateDiskIfExists())
            layers += (dynamic_cast<const DiskEncrypted *>(current.get()) != nullptr);
        return layers;
    }
#endif

    String getS3BackupObjectKey(const S3::URI & s3_uri, const String & file_name)
    {
        return fs::path{s3_uri.key} / file_name;
    }

    /// Serializes the S3 request settings effectively used by the backup. The HTTP-client-level values
    /// that makeS3Client overrides (retries, redirects, timeout, slow-thread/logging behavior) are
    /// replaced with the authoritative values from the client configuration; the throttle fields with the
    /// resolved client throttlers (S3RequestSettings::finishInit derives bursts from rps); and the seek
    /// threshold with the read setting (remote_read_min_bytes_for_seek) actually used by ReadBufferFromS3.
    std::map<String, String> serializeBackupS3RequestSettings(
        const S3::S3RequestSettings & request_settings, const S3::PocoHTTPClientConfiguration & client_config,
        const ReadSettings & read_settings)
    {
        auto res = request_settings.getSettingsRepresentation();

        res["retry_attempts"] = std::to_string(client_config.retry_strategy.max_retries);
        res["retry_initial_delay_ms"] = std::to_string(client_config.retry_strategy.initial_delay_ms);
        res["retry_max_delay_ms"] = std::to_string(client_config.retry_strategy.max_delay_ms);
        res["max_redirects"] = std::to_string(client_config.s3_max_redirects);
        res["request_timeout_ms"] = std::to_string(client_config.requestTimeoutMs);
        res["slow_all_threads_after_network_error"] = client_config.s3_slow_all_threads_after_network_error ? "1" : "0";
        res["slow_all_threads_after_retryable_error"] = client_config.s3_slow_all_threads_after_retryable_error ? "1" : "0";
        res["enable_request_logging"] = client_config.enable_s3_requests_logging ? "1" : "0";
        res["min_bytes_for_seek"] = std::to_string(read_settings.remote_fs_settings.min_bytes_for_seek);

        const auto & get_throttler = client_config.request_throttler.get_throttler;
        const auto & put_throttler = client_config.request_throttler.put_throttler;
        res["max_get_rps"] = std::to_string(get_throttler ? get_throttler->getMaxSpeed() : 0UL);
        res["max_get_burst"] = std::to_string(get_throttler ? get_throttler->getMaxBurst() : 0UL);
        res["max_put_rps"] = std::to_string(put_throttler ? put_throttler->getMaxSpeed() : 0UL);
        res["max_put_burst"] = std::to_string(put_throttler ? put_throttler->getMaxBurst() : 0UL);

        /// Drop request settings that backup S3 IO never consumes, so the map reflects only what the
        /// backup engine actually uses:
        ///  - objects_chunk_size_to_delete: `removeFiles` always deletes in chunks of 1000 (the S3
        ///    DeleteObjects API limit), ignoring this setting;
        ///  - list_object_keys_size: `fileExists`/`getFileSize` use HeadObject, backup never lists keys;
        ///  - read_only, throw_on_zero_files_match: disk/storage configuration not used by backup IO.
        for (const auto * key : {"objects_chunk_size_to_delete", "list_object_keys_size", "read_only", "throw_on_zero_files_match"})
            res.erase(key);

        return res;
    }
}


S3BackupDiskClientFactory::S3BackupDiskClientFactory(const S3BackupDiskClientFactory::CreateFn & create_fn_)
    : create_fn(create_fn_)
{
}

std::shared_ptr<S3::Client> S3BackupDiskClientFactory::getOrCreate(DiskPtr disk)
{
    std::lock_guard lock(clients_mutex);

    auto [it, inserted] = clients.try_emplace(disk->getName(), Entry{});
    auto log = getLogger("S3BackupDiskClientFactory");
    auto & entry = it->second;
    if (inserted)
        LOG_TRACE(log, "Creating S3 client for copy from disk '{}' to backup bucket", disk->getName());
    else if (const_pointer_cast<const S3::Client>(entry.disk_reported_client.lock()) != disk->getS3StorageClient())
        LOG_INFO(
            log, "Updating S3 client for copy from disk '{}' to the backup bucket because the disk client was updated", disk->getName());

    while (const_pointer_cast<const S3::Client>(entry.disk_reported_client.lock()) != disk->getS3StorageClient())
        entry = create_fn(disk);

    chassert(entry.backup_client);
    return entry.backup_client;
}

#if USE_GOOGLE_CLOUD
/// Copies whole objects between the S3-compatible backup and a disk using the native GCS API.
/// The reader and writer each keep one instance for the duration of the backup operation.
class GCSBackupCopy
{
public:
    GCSBackupCopy(
        const S3::URI & uri_, const S3Settings & settings_, const S3::Client & client_, const Settings & query_settings, const LoggerPtr & log_)
        : uri(uri_)
        , settings(settings_)
        , client(client_)
        , log(log_)
        , retry_options(makeRetryOptions(getBackupRetryStrategy(query_settings)))
    {
    }

    bool tryCopyToDisk(
        IBackupReader & reader, const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
        const DiskPtr & disk, const String & destination_path, WriteMode write_mode)
    {
        /// A rewrite would copy the live object even if the backup is pinned to an older version.
        if (!uri.version_id.empty())
            return false;

        /// Without a storage class, which a bucket with Autoclass or the credentials of the disk may not tell, every
        /// file would go through buffers anyway, so skip the `HEAD`. The class is cached per disk and bucket.
        auto storage = getStorageForCopy(disk, encrypted_in_backup);
        if (!storage || !getDefaultStorageClass(*disk, *storage, storage->getObjectsNamespace()))
            return false;

        /// The disk may have broader access than the backup. Only copy the generation that the
        /// backup credentials could read, even if the object is replaced after `HEAD`.
        const String src_key = getS3BackupObjectKey(uri, path_in_backup);
        const auto generation = S3::getGCSObjectGeneration(client, uri.bucket, src_key, file_size);
        if (!generation)
            return false;

        auto write_blob = [&](
            const Strings & blob_path, WriteMode mode, const std::optional<ObjectAttributes> & attributes, const ObjectStoragePtr & destination) -> size_t
        {
            const auto dest = getObjectToWrite(blob_path, mode);

            /// A reload can change the local location during `HEAD`. Both paths must write to the
            /// storage selected by the transaction that will commit this blob's metadata. For the same
            /// location the class comes from the cache, because `dest.bucket` is the namespace of the storage.
            auto dest_storage = getStorageAtEndpoint(destination);
            auto storage_class = dest_storage ? getDefaultStorageClass(*disk, *dest_storage, dest.bucket) : std::nullopt;
            if (storage_class)
            {
                LOG_TRACE(log, "Copying {} from Google Cloud Storage to disk {}", path_in_backup, disk->getName());
                auto blob_log = BlobStorageLogWriter::create(disk->getName());
                if (blob_log)
                    blob_log->local_path = destination_path;
                if (dest_storage->tryCopyObjectBetweenBuckets(
                        uri.endpoint, uri.bucket, src_key, generation, dest.bucket, dest.key, file_size,
                        *storage_class, attributes, blob_log, retry_options))
                    return file_size;
            }

            LOG_TRACE(log, "Falling back to copy file {} to disk {} through buffers", path_in_backup, disk->getName());
            auto read_buffer = reader.readFile(path_in_backup);
            auto write_buffer = destination->writeObject(
                StoredObject(dest.key, destination_path, file_size), WriteMode::Rewrite, attributes,
                std::min(file_size, reader.getWriteBufferSize()), reader.getWriteSettings());
            copyData(*read_buffer, *write_buffer, file_size);
            write_buffer->finalize();
            return file_size;
        };

        disk->writeFileUsingBlobWritingFunction(destination_path, write_mode, write_blob);
        return true;
    }

    bool tryCopyFromDisk(
        const String & path_in_backup, const DiskPtr & disk, const String & src_path, bool copy_encrypted,
        UInt64 size, const BlobStorageLogWriterPtr & blob_log)
    {
        /// Check eligibility before reading file metadata.
        auto storage = getStorageForCopy(disk, copy_encrypted);
        if (!storage)
            return false;
        auto storage_class = getBackupStorageClass(*disk, *storage);
        if (!storage_class)
            return false;

        /// A prefix of a larger file is a range too.
        if (size != getSizeToCopy(*disk, src_path, copy_encrypted))
            return false;
        /// `getBlobPath` also consults the current location, which may have changed since `getStorageForCopy`.
        auto src = tryGetSingleObject(disk->getBlobPath(src_path));
        return src && src->bucket == storage->getObjectsNamespace()
            && tryCopyObject(path_in_backup, *disk, *storage, *src, size, *storage_class, blob_log);
    }

    bool tryCopyFromBlob(
        const String & path_in_backup, const DiskPtr & disk, const ObjectInBucket & src, bool copy_encrypted,
        UInt64 size, const BlobStorageLogWriterPtr & blob_log)
    {
        auto storage = getStorageForCopy(disk, copy_encrypted);
        if (!storage)
            return false;
        auto storage_class = getBackupStorageClass(*disk, *storage);
        return storage_class && tryCopyObject(path_in_backup, *disk, *storage, src, size, *storage_class, blob_log);
    }

private:
    static google::cloud::Options makeRetryOptions(const S3::PocoHTTPClientConfiguration::RetryStrategy & strategy)
    {
        return makeGCSRetryOptions(strategy.max_retries, strategy.initial_delay_ms, strategy.max_delay_ms);
    }

    [[nodiscard]] std::shared_ptr<GCSObjectStorage> getStorageForCopy(const DiskPtr & disk, bool encrypted_in_backup) const
    {
        /// The disk client cannot apply backup headers (including GCS encryption headers), SSE-C or SSE-KMS.
        const auto & auth = settings.auth_settings;
        if (!settings.request_settings[S3RequestSetting::allow_native_copy] || !auth.headers.empty()
            || !auth[S3AuthSetting::server_side_encryption_customer_key_base64].value.empty()
            || auth.server_side_encryption_kms_config.key_id)
            return nullptr;

        /// `readEncryptedFile` exposes only the outermost encryption layer. Raw objects contain all layers.
        if (countEncryptionLayers(disk) != (encrypted_in_backup ? 1 : 0))
            return nullptr;

        return getStorageAtEndpoint(disk->getObjectStorage());
    }

    [[nodiscard]] std::shared_ptr<GCSObjectStorage> getStorageAtEndpoint(const ObjectStoragePtr & object_storage) const
    {
        auto storage = std::dynamic_pointer_cast<GCSObjectStorage>(getInnermostObjectStorage(object_storage));
        if (!storage || !storage->canCopyBetweenBucketsAt(uri.endpoint))
            return nullptr;
        return storage;
    }

    /// The storage class of a copy to the backup: `s3_storage_class`, or the default class of the backup bucket.
    std::optional<String> getBackupStorageClass(const IDisk & disk, const GCSObjectStorage & storage)
    {
        String storage_class = settings.request_settings[S3RequestSetting::storage_class_name].value;
        if (!storage_class.empty())
            return storage_class;
        return getDefaultStorageClass(disk, storage, uri.bucket);
    }

    bool tryCopyObject(
        const String & path_in_backup, const IDisk & disk, const GCSObjectStorage & storage, const ObjectInBucket & src,
        UInt64 size, const String & storage_class, const BlobStorageLogWriterPtr & blob_log)
    {
        LOG_TRACE(log, "Copying object {} from disk {} to Google Cloud Storage", src.key, disk.getName());
        const String dest_key = getS3BackupObjectKey(uri, path_in_backup);
        if (!storage.tryCopyObjectBetweenBuckets(
                uri.endpoint, src.bucket, src.key, /*src_generation=*/std::nullopt, uri.bucket, dest_key,
                size, storage_class, /*attributes=*/std::nullopt, blob_log, retry_options))
            return false;

        if (settings.request_settings[S3RequestSetting::check_objects_after_upload])
            S3::checkObjectExists(client, uri.bucket, dest_key, {}, "Immediately after upload");
        return true;
    }

    std::optional<String> getDefaultStorageClass(const IDisk & disk, const GCSObjectStorage & storage, const String & bucket)
    {
        const auto key = std::make_pair(disk.getName(), bucket);
        {
            std::lock_guard lock(mutex);
            if (auto it = default_storage_classes.find(key); it != default_storage_classes.end())
                return it->second;
        }

        /// Concurrent copies may look it up more than once. Do not hold the mutex during network I/O.
        auto storage_class = storage.tryGetDefaultStorageClass(uri.endpoint, bucket, retry_options);
        std::lock_guard lock(mutex);
        return default_storage_classes.emplace(key, storage_class).first->second;
    }

    const S3::URI & uri;
    const S3Settings & settings;
    const S3::Client & client;
    const LoggerPtr log;
    const google::cloud::Options retry_options;
    std::mutex mutex;
    MapWithMemoryTracking<std::pair<String, String>, std::optional<String>> default_storage_classes TSA_GUARDED_BY(mutex);
};
#endif

BackupReaderS3::BackupReaderS3(
    const S3::URI & s3_uri_,
    const String & access_key_id_,
    std::string_view secret_access_key_,
    const String & role_arn,
    const String & role_session_name,
    const String & external_id,
    const std::optional<S3::S3AuthSettings> & named_collection_auth,
    bool allow_s3_native_copy,
    const ReadSettings & read_settings_,
    const WriteSettings & write_settings_,
    const ContextPtr & context_,
    bool is_internal_backup)
    : BackupReaderDefault(read_settings_, write_settings_, getLogger("BackupReaderS3"))
    , s3_uri(s3_uri_)
    , data_source_description{DataSourceType::ObjectStorage, ObjectStorageType::S3, MetadataStorageType::None, s3_uri.endpoint, false, false, ""}
    , disk_client_factory(S3BackupClientCreator(context_))
{
    s3_settings = resolveBackupS3Settings(s3_uri, named_collection_auth, allow_s3_native_copy, context_, is_internal_backup);
    client = makeS3Client(s3_uri, access_key_id_, secret_access_key_, role_arn, role_session_name, external_id, named_collection_auth, s3_settings, context_);
#if USE_GOOGLE_CLOUD
    gcs_copy = std::make_unique<GCSBackupCopy>(s3_uri, s3_settings, *client, context_->getSettingsRef(), log);
#endif
}

BackupReaderS3::~BackupReaderS3() = default;

std::map<String, String> BackupReaderS3::getSerializedSettings() const
{
    return serializeBackupS3RequestSettings(s3_settings.request_settings, client->getClientConfiguration(), read_settings);
}

bool BackupReaderS3::fileExists(const String & file_name)
{
    return S3::objectExists(*client, s3_uri.bucket, getS3BackupObjectKey(s3_uri, file_name), s3_uri.version_id);
}

UInt64 BackupReaderS3::getFileSize(const String & file_name)
{
    return S3::getObjectSize(*client, s3_uri.bucket, getS3BackupObjectKey(s3_uri, file_name), s3_uri.version_id);
}

std::unique_ptr<ReadBufferFromFileBase> BackupReaderS3::readFile(const String & file_name)
{
    return std::make_unique<ReadBufferFromS3>(
        client, s3_uri.bucket, fs::path(s3_uri.key) / file_name, s3_uri.version_id, s3_settings.request_settings, read_settings);
}

void BackupReaderS3::copyFileToDisk(const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
                                    DiskPtr destination_disk, const String & destination_path, WriteMode write_mode)
{
    copyToDiskImpl(path_in_backup, /* offset= */ 0, file_size, file_size, /* is_range= */ false, encrypted_in_backup,
                   destination_disk, destination_path, write_mode);
}

void BackupReaderS3::copyFileRangeToDisk(const String & path_in_backup, size_t offset, size_t size, size_t file_size,
                                         bool encrypted_in_backup, DiskPtr destination_disk, const String & destination_path,
                                         WriteMode write_mode)
{
    copyToDiskImpl(path_in_backup, offset, size, file_size, /* is_range= */ true, encrypted_in_backup,
                   destination_disk, destination_path, write_mode);
}

void BackupReaderS3::copyToDiskImpl(const String & path_in_backup, size_t offset, size_t size, size_t file_size, bool is_range,
                                    bool encrypted_in_backup, DiskPtr destination_disk, const String & destination_path,
                                    WriteMode write_mode)
{
    /// Use the native copy as a more optimal way to copy a file from S3 to S3 if it's possible.
    /// We don't check for `has_throttling` here because the native copy almost doesn't use network.
    auto destination_data_source_description = destination_disk->getDataSourceDescription();
    if (destination_data_source_description.sameKind(data_source_description)
        && (destination_data_source_description.is_encrypted == encrypted_in_backup))
    {
        LOG_TRACE(log, "Copying {} from S3 to disk {}", path_in_backup, destination_disk->getName());
        auto write_blob_function = [&](
            const Strings & blob_path, WriteMode mode, const std::optional<ObjectAttributes> & object_attributes, const ObjectStoragePtr &) -> size_t
        {
            const auto dest = getObjectToWrite(blob_path, mode);
            const auto src_key = fs::path(s3_uri.key) / path_in_backup;
            /// The native copy below issues its requests with the backup client, so `backup_restore_s3_retry_*`
            /// already covers it. `dest_client` uploads to the destination in the fallback and checks the copied
            /// object, so it is cloned with the same settings instead of keeping the ones of the disk.
            auto dest_client = disk_client_factory.getOrCreate(destination_disk);
            auto runner = threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::S3_BACKUP_READER);
            auto create_read_buffer = [&, this]
            {
                LOG_TRACE(log, "Falling back to copy file {} from S3 to disk {} through buffers", path_in_backup, destination_disk->getName());
                return readFile(path_in_backup);
            };
            auto copy_blob_storage_log = BlobStorageLogWriter::create(destination_disk->getName());
            if (copy_blob_storage_log)
                copy_blob_storage_log->local_path = destination_path;

            if (is_range)
                copyS3FileRange(
                    client, s3_uri.bucket, src_key, offset, size, /* src_object_size= */ file_size,
                    dest_client, dest.bucket, dest.key,
                    s3_settings.request_settings, read_settings, copy_blob_storage_log, runner, create_read_buffer, object_attributes);
            else
                copyS3File(
                    client, s3_uri.bucket, src_key, size,
                    dest_client, dest.bucket, dest.key,
                    s3_settings.request_settings, read_settings, copy_blob_storage_log, runner, create_read_buffer, object_attributes);

            return size;
        };

        destination_disk->writeFileUsingBlobWritingFunction(destination_path, write_mode, write_blob_function);
        return; /// copied!
    }

#if USE_GOOGLE_CLOUD
    if (!is_range && destination_data_source_description.object_storage_type == ObjectStorageType::GCS
        && gcs_copy->tryCopyToDisk(*this, path_in_backup, file_size, encrypted_in_backup, destination_disk, destination_path, write_mode))
        return;
#endif

    /// Fallback to copy through buffers.
    if (is_range)
        BackupReaderDefault::copyFileRangeToDisk(path_in_backup, offset, size, file_size, encrypted_in_backup, destination_disk, destination_path, write_mode);
    else
        BackupReaderDefault::copyFileToDisk(path_in_backup, size, encrypted_in_backup, destination_disk, destination_path, write_mode);
}

BackupWriterS3::BackupWriterS3(
    const S3::URI & s3_uri_,
    const String & access_key_id_,
    std::string_view secret_access_key_,
    const String & role_arn,
    const String & role_session_name,
    const String & external_id,
    const std::optional<S3::S3AuthSettings> & named_collection_auth,
    bool allow_s3_native_copy,
    const String & storage_class_name,
    bool use_conditional_write_for_lock_,
    const ReadSettings & read_settings_,
    const WriteSettings & write_settings_,
    const ContextPtr & context_,
    bool is_internal_backup)
    : BackupWriterDefault(read_settings_, write_settings_, getLogger("BackupWriterS3"))
    , s3_uri(s3_uri_)
    , data_source_description{DataSourceType::ObjectStorage, ObjectStorageType::S3, MetadataStorageType::None, s3_uri.endpoint, false, false, ""}
    , use_conditional_write_for_lock(use_conditional_write_for_lock_)
    , s3_capabilities(getCapabilitiesFromConfig(context_->getConfigRefSlow(), "s3"))
    , disk_client_factory(S3BackupClientCreator(context_))
{
    s3_settings = resolveBackupS3Settings(s3_uri, named_collection_auth, allow_s3_native_copy, context_, is_internal_backup);
    s3_settings.request_settings[S3RequestSetting::storage_class_name] = storage_class_name;
    client = makeS3Client(s3_uri, access_key_id_, secret_access_key_, role_arn, role_session_name, external_id, named_collection_auth, s3_settings, context_);
#if USE_GOOGLE_CLOUD
    gcs_copy = std::make_unique<GCSBackupCopy>(s3_uri, s3_settings, *client, context_->getSettingsRef(), log);
#endif

    if (auto blob_storage_system_log = context_->getBlobStorageLog())
    {
        blob_storage_log = std::make_shared<BlobStorageLogWriter>(blob_storage_system_log);
        if (context_->hasQueryContext())
            blob_storage_log->query_id = context_->getQueryContext()->getCurrentQueryId();
    }
}

bool BackupWriterS3::copyFileFromDiskNatively(
    const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
{
    /// Use the native copy as a more optimal way to copy a file from S3 to S3 if it's possible.
    /// We don't check for `has_throttling` here because the native copy almost doesn't use network.
    auto source_data_source_description = src_disk->getDataSourceDescription();
    if (source_data_source_description.sameKind(data_source_description) && (source_data_source_description.is_encrypted == copy_encrypted))
    {
        /// getBlobPath() can return more than 2 elements if the file is stored as multiple objects in S3 bucket.
        /// In this case we can't use the native copy.
        if (auto src = tryGetSingleObject(src_disk->getBlobPath(src_path)))
        {
            LOG_TRACE(log, "Copying file {} from disk {} to S3", src_path, src_disk->getName());

            auto src_client = disk_client_factory.getOrCreate(src_disk);
            auto runner = threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::S3_BACKUP_WRITER);
            /// A copy is whole-object only if it covers the entire source; `start_pos != 0` is not a sound
            /// test, because a prefix [0, length) of a bigger file is a range too.
            const size_t source_size = getSizeToCopy(*src_disk, src_path, copy_encrypted);
            const bool whole_object = (start_pos == 0) && (length == source_size);

            if (whole_object)
                return copyS3File(
                    src_client, src->bucket, src->key, length,
                    /* dest_s3_client */ client, /* dest_bucket */ s3_uri.bucket,
                    /* dest_key */ fs::path(s3_uri.key) / path_in_backup,
                    s3_settings.request_settings, read_settings, blob_storage_log, runner, {});
            else
                return copyS3FileRange(
                    src_client, src->bucket, src->key, start_pos, length,
                    /* src_object_size= */ source_size,
                    /* dest_s3_client */ client, /* dest_bucket */ s3_uri.bucket,
                    /* dest_key */ fs::path(s3_uri.key) / path_in_backup,
                    s3_settings.request_settings, read_settings, blob_storage_log, runner, {});
        }
    }
#if USE_GOOGLE_CLOUD
    else if (source_data_source_description.object_storage_type == ObjectStorageType::GCS && start_pos == 0)
        return gcs_copy->tryCopyFromDisk(path_in_backup, src_disk, src_path, copy_encrypted, length, blob_storage_log);
#endif

    return false;
}

void BackupWriterS3::copyFileFromDiskWithFallback(
    const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
{
    LOG_TRACE(log, "Falling back to copy file {} from disk {} to S3 through buffers", src_path, src_disk->getName());
    BackupWriterDefault::copyFileFromDiskWithFallback(path_in_backup, src_disk, src_path, copy_encrypted, start_pos, length);
}

bool BackupWriterS3::copyFileFromBlobPath(
    const String & path_in_backup,
    DiskPtr src_disk,
    const String & src_blob_key,
    const String & src_blob_namespace,
    bool copy_encrypted,
    UInt64 start_pos,
    UInt64 length,
    UInt64 src_object_size,
    const CreateReadBufferFunction & create_fallback_read_buffer)
{
    auto source_data_source_description = src_disk->getDataSourceDescription();

#if USE_GOOGLE_CLOUD
    if (source_data_source_description.object_storage_type == ObjectStorageType::GCS)
        return start_pos == 0 && length == src_object_size
            && gcs_copy->tryCopyFromBlob(
                path_in_backup, src_disk, {.key = src_blob_key, .bucket = src_blob_namespace}, copy_encrypted, length, blob_storage_log);
#endif

    /// Check if we can use native S3 copy
    if (!source_data_source_description.sameKind(data_source_description)
        || (source_data_source_description.is_encrypted != copy_encrypted))
        return false;

    LOG_TRACE(log, "Copying blob {} from disk {} to S3", src_blob_key, src_disk->getName());

    auto runner = threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::S3_BACKUP_WRITER);
    auto create_read_buffer = [&, this]
    {
        LOG_TRACE(log, "Native copy of blob {} to S3 failed; falling back to copy through buffers", src_blob_key);
        return create_fallback_read_buffer();
    };

    /// A copy is whole-object only if it covers the entire source; `start_pos != 0` is not a sound
    /// test, because a prefix [0, length) of a bigger blob is a range too.
    const bool whole_object = (start_pos == 0) && (length == src_object_size);

    auto src_client = disk_client_factory.getOrCreate(src_disk);

    if (whole_object)
        return copyS3File(
            /* src_s3_client */ src_client,
            /* src_bucket */ src_blob_namespace,
            /* src_key */ src_blob_key,
            length,
            /* dest_s3_client */ client,
            /* dest_bucket */ s3_uri.bucket,
            /* dest_key */ fs::path(s3_uri.key) / path_in_backup,
            s3_settings.request_settings,
            read_settings,
            blob_storage_log,
            runner,
            create_read_buffer);
    else
        return copyS3FileRange(
            /* src_s3_client */ src_client,
            /* src_bucket */ src_blob_namespace,
            /* src_key */ src_blob_key,
            start_pos,
            length,
            src_object_size,
            /* dest_s3_client */ client,
            /* dest_bucket */ s3_uri.bucket,
            /* dest_key */ fs::path(s3_uri.key) / path_in_backup,
            s3_settings.request_settings,
            read_settings,
            blob_storage_log,
            runner,
            create_read_buffer);
}

void BackupWriterS3::copyFile(const String & destination, const String & source, size_t size)
{
    LOG_TRACE(log, "Copying file inside backup from {} to {}", source, destination);

    const auto source_key = fs::path(s3_uri.key) / source;
    copyS3File(
        client,
        /* src_bucket */ s3_uri.bucket,
        /* src_key= */ source_key,
        size,
        /* dest_s3_client= */ client,
        /* dest_bucket= */ s3_uri.bucket,
        /* dest_key= */ fs::path(s3_uri.key) / destination,
        s3_settings.request_settings,
        read_settings,
        blob_storage_log,
        threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::S3_BACKUP_WRITER),
        [&, this]
        {
            LOG_TRACE(log, "Falling back to copy file inside backup from {} to {} through direct buffers", source, destination);
            return std::make_unique<ReadBufferFromS3>(
                client, s3_uri.bucket, source_key, s3_uri.version_id, s3_settings.request_settings, read_settings);
        });
}

void BackupWriterS3::copyDataToFile(const String & path_in_backup, const CreateReadBufferFunction & create_read_buffer, UInt64 start_pos, UInt64 length)
{
    copyDataToS3File(create_read_buffer, start_pos, length, client, s3_uri.bucket, fs::path(s3_uri.key) / path_in_backup,
                     s3_settings.request_settings, blob_storage_log,
                     threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::S3_BACKUP_WRITER));
}

BackupWriterS3::~BackupWriterS3() = default;

std::map<String, String> BackupWriterS3::getSerializedSettings() const
{
    return serializeBackupS3RequestSettings(s3_settings.request_settings, client->getClientConfiguration(), read_settings);
}

bool BackupWriterS3::fileExists(const String & file_name)
{
    return S3::objectExists(*client, s3_uri.bucket, getS3BackupObjectKey(s3_uri, file_name), s3_uri.version_id);
}

UInt64 BackupWriterS3::getFileSize(const String & file_name)
{
    return S3::getObjectSize(*client, s3_uri.bucket, getS3BackupObjectKey(s3_uri, file_name), s3_uri.version_id);
}

std::unique_ptr<ReadBuffer> BackupWriterS3::readFile(const String & file_name, size_t expected_file_size)
{
    return std::make_unique<ReadBufferFromS3>(
            client, s3_uri.bucket, fs::path(s3_uri.key) / file_name, s3_uri.version_id, s3_settings.request_settings, read_settings,
            false, 0, 0, false, expected_file_size);
}

std::unique_ptr<WriteBuffer> BackupWriterS3::writeFile(const String & file_name)
{
    return writeFileImpl(file_name, write_settings);
}

std::unique_ptr<WriteBuffer> BackupWriterS3::writeFileIfNotExists(const String & file_name)
{
    if (!supportsAtomicCreateIfNotExists())
        return writeFile(file_name);

    WriteSettings conditional_write_settings = write_settings;
    conditional_write_settings.object_storage_write_if_none_match = "*";
    return writeFileImpl(file_name, conditional_write_settings);
}

std::unique_ptr<WriteBuffer> BackupWriterS3::writeFileImpl(const String & file_name, const WriteSettings & file_write_settings)
{
    return std::make_unique<WriteBufferFromS3>(
        client,
        s3_uri.bucket,
        fs::path(s3_uri.key) / file_name,
        DBMS_DEFAULT_BUFFER_SIZE,
        s3_settings.request_settings,
        blob_storage_log,
        std::nullopt,
        threadPoolCallbackRunnerUnsafe<void>(getBackupsIOThreadPool().get(), ThreadName::S3_BACKUP_WRITER),
        file_write_settings);
}

void BackupWriterS3::removeFile(const String & file_name)
{
    deleteFileFromS3(client, s3_uri.bucket, fs::path(s3_uri.key) / file_name, /* if_exists = */ true,
                     blob_storage_log);
}

void BackupWriterS3::removeFiles(const Strings & file_names)
{
    Strings keys;
    keys.reserve(file_names.size());
    for (const String & file_name : file_names)
        keys.push_back(fs::path(s3_uri.key) / file_name);

    /// One call of DeleteObjects() cannot remove more than 1000 keys.
    size_t batch_size = 1000;

    deleteFilesFromS3(client, s3_uri.bucket, keys, /* if_exists = */ true,
                      s3_capabilities, s3_settings.request_settings, batch_size, blob_storage_log);
}

}

#endif
