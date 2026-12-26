#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <Disks/IO/WriteBufferFromAzureDataLakeStorage.h>

#if USE_AZURE_BLOB_STORAGE

#include <azure/identity/managed_identity_credential.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/storage/blobs/blob_responses.hpp>

#endif

#include <Core/ServerSettings.h>
#include <Common/ProxyConfigurationResolverProvider.h>
#include <IO/AzureBlobStorage/PocoHTTPClient.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/formatReadable.h>
#include <base/arithmeticOverflow.h>
#include <Common/re2.h>
#include <Core/Settings.h>
#include <Poco/Exception.h>
#include <Poco/String.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Interpreters/Context.h>
#include <Common/logger_useful.h>
#include <Common/Throttler.h>

namespace ProfileEvents
{
    extern const Event AzureGetProperties;
    extern const Event DiskAzureGetProperties;
    extern const Event AzureCreateContainer;
    extern const Event AzureClients;
    extern const Event DiskAzureCreateContainer;

    extern const Event AzureGetRequestThrottlerCount;
    extern const Event AzureGetRequestThrottlerBlocked;
    extern const Event AzureGetRequestThrottlerSleepMicroseconds;
    extern const Event AzurePutRequestThrottlerCount;
    extern const Event AzurePutRequestThrottlerBlocked;
    extern const Event AzurePutRequestThrottlerSleepMicroseconds;

    extern const Event DiskAzureGetRequestThrottlerCount;
    extern const Event DiskAzureGetRequestThrottlerBlocked;
    extern const Event DiskAzureGetRequestThrottlerSleepMicroseconds;
    extern const Event DiskAzurePutRequestThrottlerCount;
    extern const Event DiskAzurePutRequestThrottlerBlocked;
    extern const Event DiskAzurePutRequestThrottlerSleepMicroseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 azure_max_single_part_upload_size;
    extern const SettingsUInt64 azure_max_single_read_retries;
    extern const SettingsUInt64 azure_list_object_keys_size;
    extern const SettingsUInt64 azure_min_upload_part_size;
    extern const SettingsUInt64 azure_max_upload_part_size;
    extern const SettingsUInt64 azure_max_single_part_copy_size;
    extern const SettingsUInt64 azure_max_put_blob_from_url_size;
    extern const SettingsNonZeroUInt64 azure_max_blocks_in_multipart_upload;
    extern const SettingsUInt64 azure_max_unexpected_write_error_retries;
    extern const SettingsUInt64 azure_max_inflight_parts_for_one_file;
    extern const SettingsUInt64 azure_strict_upload_part_size;
    extern const SettingsUInt64 azure_upload_part_size_multiply_factor;
    extern const SettingsUInt64 azure_upload_part_size_multiply_parts_count_threshold;
    extern const SettingsUInt64 azure_sdk_max_retries;
    extern const SettingsUInt64 azure_sdk_retry_initial_backoff_ms;
    extern const SettingsUInt64 azure_sdk_retry_max_backoff_ms;
    extern const SettingsBool azure_check_objects_after_upload;
    extern const SettingsBool azure_use_adaptive_timeouts;
    extern const SettingsUInt64 azure_max_redirects;
    extern const SettingsUInt64 azure_connect_timeout_ms;
    extern const SettingsUInt64 azure_request_timeout_ms;
    extern const SettingsSeconds tcp_keep_alive_timeout;
    extern const SettingsUInt64 http_max_fields;
    extern const SettingsUInt64 http_max_field_name_size;
    extern const SettingsUInt64 http_max_field_value_size;
    extern const SettingsUInt64 azure_max_get_rps;
    extern const SettingsUInt64 azure_max_get_burst;
    extern const SettingsUInt64 azure_max_put_rps;
    extern const SettingsUInt64 azure_max_put_burst;

}

namespace ServerSetting
{
    extern const ServerSettingsSeconds keep_alive_timeout;
    extern const ServerSettingsUInt64 max_keep_alive_requests;
}


namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_SETTING_VALUE;
}

namespace AzureBlobStorage
{

static void validateStorageAccountUrl(const String & storage_account_url)
{
    const auto * storage_account_url_pattern_str = R"(http(()|s)://[a-z0-9-.:]+(()|/)[a-z0-9]*(()|/))";
    static const RE2 storage_account_url_pattern(storage_account_url_pattern_str);

    if (!re2::RE2::FullMatch(storage_account_url, storage_account_url_pattern))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Blob Storage URL is not valid, should follow the format: {}, got: {}", storage_account_url_pattern_str, storage_account_url);
}

static void validateContainerName(const String & container_name)
{
    auto len = container_name.length();
    if (len < 3 || len > 64)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "AzureBlob Storage container name is not valid, should have length between 3 and 64, but has length: {}", len);

    const auto * container_name_pattern_str = R"([a-z][a-z0-9-]+)";
    static const RE2 container_name_pattern(container_name_pattern_str);

    if (!re2::RE2::FullMatch(container_name, container_name_pattern))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "AzureBlob Storage container name is not valid, should follow the format: {}, got: {}",
                        container_name_pattern_str, container_name);
}

#if USE_AZURE_BLOB_STORAGE

static bool isConnectionString(const std::string & candidate)
{
    return !candidate.starts_with("http");
}

/// As ManagedIdentityCredential is related to the machine/pod, it's ok to have it as a singleton.
/// It is beneficial because creating this object can take a lot of time and lead to throttling.
static std::shared_ptr<Azure::Identity::ManagedIdentityCredential> getManagedIdentityCredential()
{
    static auto credential = std::make_shared<Azure::Identity::ManagedIdentityCredential>();
    return credential;
}

ContainerClientWrapper::ContainerClientWrapper(RawContainerClient client_, String blob_prefix_)
    : client(std::move(client_)), blob_prefix(std::move(blob_prefix_))
{
    if (!blob_prefix.empty() && !blob_prefix.ends_with('/'))
        blob_prefix += '/';
}

BlobClient ContainerClientWrapper::GetBlobClient(const String & blob_name) const
{
    return client.GetBlobClient(blob_prefix + blob_name);
}

BlobClient ContainerClientWrapper::GetBlobClient(const String & blob_name, const String & version_id) const
{
    auto blob_client = GetBlobClient(blob_name);
    if (version_id.empty())
        return blob_client;
    return blob_client.WithVersionId(version_id);
}

BlockBlobClient ContainerClientWrapper::GetBlockBlobClient(const String & blob_name) const
{
    return client.GetBlockBlobClient(blob_prefix + blob_name);
}

BlobContainerPropertiesRespones ContainerClientWrapper::GetProperties() const
{
    return client.GetProperties();
}

ListBlobsPagedResponse ContainerClientWrapper::ListBlobs(const ListBlobsOptions & options) const
{
    auto new_options = options;
    new_options.Prefix = blob_prefix + options.Prefix.ValueOr("");

    auto response = client.ListBlobs(new_options);

    for (auto & blob : response.Blobs)
    {
        if (!blob.Name.starts_with(blob_prefix))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected prefix '{}' in blob name '{}'", blob_prefix, blob.Name);

        blob.Name = blob.Name.substr(blob_prefix.size());
    }

    return response;
}

bool ContainerClientWrapper::IsClientForDisk() const
{
    return client.GetClickhouseOptions().IsClientForDisk;
}

BlobContainerBatch ContainerClientWrapper::CreateBatch() const
{
    return client.CreateBatch();
}

BlobBatchResultResponse ContainerClientWrapper::SubmitBatch(const BlobContainerBatch & batch) const
{
    return client.SubmitBatch(batch);
}

String ContainerClientWrapper::GetBlobPath(const String & blob_name) const
{
    return blob_prefix + blob_name;
}

/// The Azure SDK throws std::logic_error subtypes (std::invalid_argument from
/// std::stoi for malformed ports, std::out_of_range for port overflow) when a
/// connection string or blob URL has malformed components. These are user-input
/// errors but must be translated to DB::Exception, otherwise they propagate to
/// getCurrentExceptionMessageAndPattern, which catches std::logic_error and calls
/// abortOnFailedAssertion in debug/sanitizer builds — turning a user typo into a
/// "Logical error" abort.
[[noreturn]] static void translateAzureSdkParseError(const std::logic_error & e)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Failed to parse Azure connection string or blob URL: {}", e.what());
}

/// The connection string the clients are created from. A disk can set it together with an `endpoint`, whose host
/// the clients then do not use. The default-constructed `auth_method` of a SAS or catalog path is empty.
static const String & getClientConnectionString(const ConnectionParams & params)
{
    const auto & connection_string = std::get<ConnectionString>(params.auth_method).toUnderType();
    return connection_string.empty() ? params.endpoint.storage_account_url : connection_string;
}

String ConnectionParams::getConnectionURL() const
{
    if (std::holds_alternative<ConnectionString>(auth_method))
    {
        try
        {
            auto parsed_connection_string = Azure::Storage::_internal::ParseConnectionString(getClientConnectionString(*this));
            return parsed_connection_string.BlobServiceUrl.GetAbsoluteUrl();
        }
        catch (const std::logic_error & e)
        {
            translateAzureSdkParseError(e);
        }
    }

    return endpoint.storage_account_url;
}

static bool isServerManagedCredential(const AuthMethod & auth_method)
{
    return std::holds_alternative<std::shared_ptr<Azure::Identity::WorkloadIdentityCredential>>(auth_method)
        || std::holds_alternative<std::shared_ptr<Azure::Identity::ManagedIdentityCredential>>(auth_method);
}

[[noreturn]] static void throwServerCredentialsRestricted()
{
    throw Exception(
        ErrorCodes::ACCESS_DENIED,
        "Azure access from user queries is not allowed to use the server's own identity (AKS workload identity "
        "or the machine's managed identity). Provide explicit credentials: an `account_name` and `account_key`, "
        "a connection string, or a SAS token"
#if !CLICKHOUSE_CLOUD
        ", or enable the setting `s3_allow_server_credentials_in_user_queries`"
#endif
        ".");
}

bool ConnectionParams::usesServerManagedCredentials() const
{
    /// A request authorized by SAS does not use `auth_method`.
    return endpoint.sas_auth.empty() && endpoint.additional_params.empty() && isServerManagedCredential(auth_method);
}

bool ConnectionParams::checkOrDropServerManagedCredentials() const
{
    if (!forbid_implicit_credentials || !usesServerManagedCredentials())
        return false;

    if (anonymous_fallback_for_server_credentials)
        return true;

    throwServerCredentialsRestricted();
}

void ConnectionParams::checkSessionMayUseServerIdentity(bool restrict_server_credentials) const
{
    if (restrict_server_credentials && follows_session_restriction && !forbid_implicit_credentials && usesServerManagedCredentials())
        throwServerCredentialsRestricted();
}

void ConnectionParams::checkSessionMayUseServerIdentityIgnoringSharedFlag(bool restrict_server_credentials) const
{
    if (restrict_server_credentials && follows_session_restriction && usesServerManagedCredentials())
        throwServerCredentialsRestricted();
}

AuthMethod ConnectionParams::getPermittedAuthMethod() const
{
    if (checkOrDropServerManagedCredentials())
        throwServerCredentialsRestricted();
    return auth_method;
}

static String getURLWithoutQuery(Azure::Core::Url url)
{
    const auto query = url.GetQueryParameters();
    for (const auto & [key, value] : query)
        url.RemoveQueryParameter(key);
    return url.GetAbsoluteUrl();
}

String ConnectionParams::getConnectionURLWithoutQuery() const
{
    if (std::holds_alternative<ConnectionString>(auth_method))
    {
        try
        {
            /// `ParseConnectionString` appends the SAS of the connection string to `BlobServiceUrl` as its query.
            return getURLWithoutQuery(Azure::Storage::_internal::ParseConnectionString(getClientConnectionString(*this)).BlobServiceUrl);
        }
        catch (const std::logic_error & e)
        {
            translateAzureSdkParseError(e);
        }
    }

    return String(stripQueryAndFragment(endpoint.storage_account_url));
}

String ConnectionParams::getContainerURLWithoutSAS() const
{
    /// Both branches must give the URL that `createForContainer` uses.
    if (endpoint.sas_auth.empty() && endpoint.additional_params.empty() && std::holds_alternative<ConnectionString>(auth_method))
    {
        try
        {
            auto parts = Azure::Storage::_internal::ParseConnectionString(std::get<ConnectionString>(auth_method).toUnderType());
            const String container = Azure::Storage::_internal::UrlEncodePath(endpoint.container_name);
            parts.BlobServiceUrl.AppendPath(container);
            const bool is_adls_gen2 = [&]
            {
                try
                {
                    return isAdlsGen2Endpoint(endpoint);
                }
                catch (const Poco::URISyntaxException &)
                {
                    /// It parses the whole connection string, which fails e.g. when a port is not followed by `/`.
                    return false;
                }
            }();
            if (is_adls_gen2)
            {
                /// Writes go to the DFS endpoint, which a connection string names apart from the blob endpoint.
                parts.DataLakeServiceUrl.AppendPath(container);
                parts.DataLakeServiceUrl.SetHost(Poco::toLower(parts.DataLakeServiceUrl.GetHost()));
                Azure::Core::Url expected_dfs_url = parts.BlobServiceUrl;
                expected_dfs_url.SetHost(getAdlsGen2WriteHost(Poco::toLower(expected_dfs_url.GetHost())));
                if (getURLWithoutQuery(expected_dfs_url) != getURLWithoutQuery(parts.DataLakeServiceUrl))
                    return {};
            }
            return getURLWithoutQuery(std::move(parts.BlobServiceUrl));
        }
        catch (const std::logic_error & e)
        {
            translateAzureSdkParseError(e);
        }
    }

    return endpoint.getContainerEndpointWithoutQuery();
}

std::unique_ptr<ServiceClient> ConnectionParams::createForService() const
{
    try
    {
        if (checkOrDropServerManagedCredentials())
            return std::make_unique<ServiceClient>(endpoint.getServiceEndpoint(), client_options);

        return std::visit([this]<typename T>(const T & auth)
        {
            if constexpr (std::is_same_v<T, ConnectionString>)
                return std::make_unique<ServiceClient>(ServiceClient::CreateFromConnectionString(auth.toUnderType(), client_options));
            else
                return std::make_unique<ServiceClient>(endpoint.getServiceEndpoint(), auth, client_options);
        }, auth_method);
    }
    catch (const std::logic_error & e)
    {
        translateAzureSdkParseError(e);
    }
}

std::unique_ptr<ContainerClient> ConnectionParams::createForContainer() const
{
    try
    {
        /// A SAS token authorizes the request by itself, so `auth_method` is unused on this path.
        if (!endpoint.sas_auth.empty() || !endpoint.additional_params.empty())
        {
            RawContainerClient raw_client{endpoint.getContainerEndpoint(), client_options};
            return std::make_unique<ContainerClient>(std::move(raw_client), endpoint.prefix);
        }

        if (checkOrDropServerManagedCredentials())
        {
            RawContainerClient raw_client{endpoint.getContainerEndpoint(), client_options};
            return std::make_unique<ContainerClient>(std::move(raw_client), endpoint.prefix);
        }

        return std::visit([this]<typename T>(const T & auth)
        {
            if constexpr (std::is_same_v<T, ConnectionString>)
            {
                auto raw_client = RawContainerClient::CreateFromConnectionString(auth.toUnderType(), endpoint.container_name, client_options);
                return std::make_unique<ContainerClient>(std::move(raw_client), endpoint.prefix);
            }
            else
            {
                RawContainerClient raw_client{endpoint.getContainerEndpoint(), auth, client_options};
                return std::make_unique<ContainerClient>(std::move(raw_client), endpoint.prefix);
            }
        }, auth_method);
    }
    catch (const std::logic_error & e)
    {
        translateAzureSdkParseError(e);
    }
}

void processURL(const String & url, const String & container_name, Endpoint & endpoint, AuthMethod & auth_method)
{
    endpoint.container_name = container_name;

    if (isConnectionString(url))
    {
        endpoint.storage_account_url = url;
        auth_method = ConnectionString{url};
        return;
    }

    auto pos = url.find('?');

    /// If conneciton_url does not have '?', then its not SAS
    if (pos == std::string::npos)
    {
        endpoint.storage_account_url = url;
        auth_method = std::make_shared<Azure::Identity::WorkloadIdentityCredential>();
    }
    else
    {
        endpoint.storage_account_url = url.substr(0, pos);
        endpoint.sas_auth = url.substr(pos + 1);
        auth_method = getManagedIdentityCredential();
    }
}

static bool containerExists(const ContainerClient & client)
{
    ProfileEvents::increment(ProfileEvents::AzureGetProperties);
    if (client.IsClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskAzureGetProperties);

    try
    {
        (void)client.GetProperties();
        return true;
    }
    catch (const Azure::Storage::StorageException & e)
    {
        if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
            return false;

        /// A generic/unexpected server error shouldn't block startup — assume the container exists; real I/O fails later with a clear error.
        if (e.StatusCode == Azure::Core::Http::HttpStatusCode::InternalServerError)
        {
            LOG_WARNING(getLogger("AzureBlobStorageCommon"),
                "Failed to check container existence: {}. Assuming the container exists.",
                e.Message);
            return true;
        }

        throw;
    }
    catch (const Azure::Core::Http::TransportException & e)
    {
        /// Transport failure (DNS/connection/timeout) is retryable and shouldn't block startup — assume the container exists, like the 500 case above.
        LOG_WARNING(getLogger("AzureBlobStorageCommon"),
            "Transport error while checking container existence: {}. Assuming the container exists.", e.Message);
        return true;
    }
}

std::unique_ptr<ContainerClient> getContainerClient(const ConnectionParams & params, bool readonly)
{
    ProfileEvents::increment(ProfileEvents::AzureClients);

    if (!params.endpoint.sas_auth.empty() || !params.endpoint.additional_params.empty())
        return params.createForContainer();

    if (params.endpoint.container_already_exists.value_or(false) || readonly)
    {
        return params.createForContainer();
    }

    if (!params.endpoint.container_already_exists.has_value())
    {
        auto container_client = params.createForContainer();
        if (containerExists(*container_client))
            return container_client;
    }

    try
    {
        auto service_client = params.createForService();

        ProfileEvents::increment(ProfileEvents::AzureCreateContainer);
        if (params.client_options.ClickhouseOptions.IsClientForDisk)
            ProfileEvents::increment(ProfileEvents::DiskAzureCreateContainer);

        auto raw_client = service_client->CreateBlobContainer(params.endpoint.container_name).Value;
        /// `CreateBlobContainer` returns a client without `ClickhouseOptions`.
        raw_client.SetClickhouseOptions(params.client_options.ClickhouseOptions);
        return std::make_unique<ContainerClient>(std::move(raw_client), params.endpoint.prefix);
    }
    catch (const Azure::Storage::StorageException & e)
    {
        /// If container_already_exists is not set (in config), ignore already exists error. Conflict - The specified container already exists.
        /// To avoid race with creation of container, handle this error despite that we have already checked the existence of container.
        if (!params.endpoint.container_already_exists.has_value() && e.StatusCode == Azure::Core::Http::HttpStatusCode::Conflict)
            return params.createForContainer();
        throw;
    }
}

AuthConfig readAuthConfig(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    AuthConfig auth_config;
    if (config.has(config_prefix + ".account_name"))
        auth_config.account_name = config.getString(config_prefix + ".account_name");
    if (config.has(config_prefix + ".account_key"))
        auth_config.account_key = config.getString(config_prefix + ".account_key");
    if (config.has(config_prefix + ".connection_string"))
        auth_config.connection_string = config.getString(config_prefix + ".connection_string");
    auth_config.use_workload_identity = config.getBool(config_prefix + ".use_workload_identity", false);
    return auth_config;
}

String getETag(const Azure::ETag & etag, const String & blob_path)
{
    if (!etag.HasValue() || etag.ToString().empty())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Azure Blob Storage endpoint did not return a non-empty ETag for blob {}; a conforming endpoint always sends it", blob_path);
    return etag.ToString();
}

AuthMethod getAuthMethod(const AuthConfig & auth_config)
{
    if (auth_config.account_key.has_value() && auth_config.account_name.has_value())
        return std::make_shared<Azure::Storage::StorageSharedKeyCredential>(*auth_config.account_name, *auth_config.account_key);

    if (auth_config.connection_string.has_value())
        return ConnectionString{*auth_config.connection_string};

    if (auth_config.use_workload_identity)
        return std::make_shared<Azure::Identity::WorkloadIdentityCredential>();

    return getManagedIdentityCredential();
}

AuthMethod getAuthMethod(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    return getAuthMethod(readAuthConfig(config, config_prefix));
}

BlobClientOptions getClientOptions(
    const ContextPtr & context,
    const Settings & settings,
    const RequestSettings & request_settings,
    bool for_disk)
{
    Azure::Core::Http::Policies::RetryOptions retry_options;
    retry_options.MaxRetries = static_cast<Int32>(request_settings.sdk_max_retries);
    retry_options.RetryDelay = std::chrono::milliseconds(request_settings.sdk_retry_initial_backoff_ms);
    retry_options.MaxRetryDelay = std::chrono::milliseconds(request_settings.sdk_retry_max_backoff_ms);
    /// Add 403 to the SDK retry set — RBAC propagation returns a transient 403 the SDK won't otherwise retry.
    retry_options.StatusCodes.insert(Azure::Core::Http::HttpStatusCode::Forbidden);
    Azure::Storage::Blobs::BlobClientOptions client_options;
    client_options.Retry = retry_options;
    client_options.ClickhouseOptions = Azure::Storage::Blobs::ClickhouseClientOptions{.IsClientForDisk=for_disk};

    // Initialize HTTP request throttling
    HTTPRequestThrottler request_throttler;

    if (settings[Setting::azure_max_get_rps] > 0 || settings[Setting::azure_max_get_burst] > 0)
    {
        request_throttler.get_throttler = std::make_shared<Throttler>(
            settings[Setting::azure_max_get_rps],
            settings[Setting::azure_max_get_burst],
            ProfileEvents::AzureGetRequestThrottlerCount,
            ProfileEvents::AzureGetRequestThrottlerSleepMicroseconds);
        request_throttler.get_blocked = ProfileEvents::AzureGetRequestThrottlerBlocked;

        // Update additional profile events for DiskAzure
        if (for_disk)
        {
            request_throttler.disk_get_amount = ProfileEvents::DiskAzureGetRequestThrottlerCount;
            request_throttler.disk_get_blocked = ProfileEvents::DiskAzureGetRequestThrottlerBlocked;
            request_throttler.disk_get_sleep_us = ProfileEvents::DiskAzureGetRequestThrottlerSleepMicroseconds;
        }
    }

    if (settings[Setting::azure_max_put_rps] > 0 || settings[Setting::azure_max_put_burst] > 0)
    {
        request_throttler.put_throttler = std::make_shared<Throttler>(
            settings[Setting::azure_max_put_rps],
            settings[Setting::azure_max_put_burst],
            ProfileEvents::AzurePutRequestThrottlerCount,
            ProfileEvents::AzurePutRequestThrottlerSleepMicroseconds);
        request_throttler.put_blocked = ProfileEvents::AzurePutRequestThrottlerBlocked;

        // Update additional profile events for DiskAzure
        if (for_disk)
        {
            request_throttler.disk_put_amount = ProfileEvents::DiskAzurePutRequestThrottlerCount;
            request_throttler.disk_put_blocked = ProfileEvents::DiskAzurePutRequestThrottlerBlocked;
            request_throttler.disk_put_sleep_us = ProfileEvents::DiskAzurePutRequestThrottlerSleepMicroseconds;
        }
    }

    auto http_keep_alive_seconds = static_cast<size_t>(context->getServerSettings()[ServerSetting::keep_alive_timeout].totalSeconds());
    auto tcp_keep_alive_milliseconds = static_cast<size_t>(settings[Setting::tcp_keep_alive_timeout].totalMilliseconds());

    PocoAzureHTTPClientConfiguration conf
    {
        .remote_host_filter = context->getRemoteHostFilter(),
        .max_redirects = settings[Setting::azure_max_redirects],
        .for_disk_azure = for_disk,
        .request_throttler = request_throttler,
        .extra_headers = HTTPHeaderEntries{}, /// No extra headers so far
        .connect_timeout_ms = settings[Setting::azure_connect_timeout_ms],
        .request_timeout_ms = settings[Setting::azure_request_timeout_ms],
        .tcp_keep_alive_interval_ms = tcp_keep_alive_milliseconds,
        .use_adaptive_timeouts = settings[Setting::azure_use_adaptive_timeouts],
        .http_keep_alive_timeout = http_keep_alive_seconds, // Convert seconds to milliseconds
        .http_keep_alive_max_requests = context->getServerSettings()[ServerSetting::max_keep_alive_requests],
        .http_max_fields = settings[Setting::http_max_fields],
        .http_max_field_name_size = settings[Setting::http_max_field_name_size],
        .http_max_field_value_size = settings[Setting::http_max_field_value_size]};

    client_options.Transport.Transport = std::make_shared<PocoAzureHTTPClient>(conf);
    return client_options;
}

#endif

Endpoint processEndpoint(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    String storage_url;
    String account_name;
    String account_key;
    String container_name;
    String prefix;
    bool endpoint_contains_account_name = false;

    auto get_container_name = [&]
    {
        if (config.has(config_prefix + ".container_name"))
            return config.getString(config_prefix + ".container_name");

        if (config.has(config_prefix + ".container"))
            return config.getString(config_prefix + ".container");

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Expected either `container` or `container_name` parameter in config");
    };

    if (config.has(config_prefix + ".endpoint"))
    {
        String endpoint = config.getString(config_prefix + ".endpoint");

        /// For some authentication methods account name is not present in the endpoint
        /// 'endpoint_contains_account_name' bool is used to understand how to split the endpoint (default : true)
        endpoint_contains_account_name = config.getBool(config_prefix + ".endpoint_contains_account_name", true);

        size_t pos = endpoint.find("//");
        if (pos == std::string::npos)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected '//' in endpoint");

        if (endpoint_contains_account_name)
        {
            size_t acc_pos_begin = endpoint.find('/', pos + 2);
            if (acc_pos_begin == std::string::npos)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected account_name in endpoint");

            storage_url = endpoint.substr(0, acc_pos_begin);
            size_t acc_pos_end = endpoint.find('/', acc_pos_begin + 1);

            if (acc_pos_end == std::string::npos)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected container_name in endpoint");

            account_name = endpoint.substr(acc_pos_begin + 1, acc_pos_end - acc_pos_begin - 1);

            size_t cont_pos_end = endpoint.find('/', acc_pos_end + 1);

            if (cont_pos_end != std::string::npos)
            {
                container_name = endpoint.substr(acc_pos_end + 1, cont_pos_end - acc_pos_end - 1);
                prefix = endpoint.substr(cont_pos_end + 1);
            }
            else
            {
                container_name = endpoint.substr(acc_pos_end + 1);
            }
        }
        else
        {
            size_t cont_pos_begin = endpoint.find('/', pos + 2);

            if (cont_pos_begin == std::string::npos)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected container_name in endpoint");

            storage_url = endpoint.substr(0, cont_pos_begin);
            size_t cont_pos_end = endpoint.find('/', cont_pos_begin + 1);

            if (cont_pos_end != std::string::npos)
            {
                container_name = endpoint.substr(cont_pos_begin + 1,cont_pos_end - cont_pos_begin - 1);
                prefix = endpoint.substr(cont_pos_end + 1);
            }
            else
            {
                container_name = endpoint.substr(cont_pos_begin + 1);
            }

            /// When the account name is not embedded in the endpoint path, read it
            /// from the explicit `account_name` config key if provided.
            /// It will not be appended to service/container URLs (add_account_name_to_url = false),
            /// but is stored for use by external systems such as delta-kernel-rs.
            if (config.has(config_prefix + ".account_name"))
                account_name = config.getString(config_prefix + ".account_name");
        }
        if (config.has(config_prefix + ".account_key"))
                account_key = config.getString(config_prefix + ".account_key");
        if (config.has(config_prefix + ".endpoint_subpath"))
        {
            String endpoint_subpath = config.getString(config_prefix + ".endpoint_subpath");
            if (!prefix.empty() && !prefix.ends_with('/'))
                prefix += '/';
            prefix += endpoint_subpath;
        }
    }
    else if (config.has(config_prefix + ".connection_string"))
    {
        storage_url = config.getString(config_prefix + ".connection_string");
        if (storage_url.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Azure Blob Storage connection string is empty. "
                "If it is specified via an environment variable, please check that the variable is set");
        container_name = get_container_name();
    }
    else if (config.has(config_prefix + ".storage_account_url"))
    {
        storage_url = config.getString(config_prefix + ".storage_account_url");
        validateStorageAccountUrl(storage_url);
        container_name = get_container_name();

        /// The account name is not part of the URL here; read it from config if provided.
        /// It will not be appended to service/container URLs (add_account_name_to_url defaults
        /// to false for this path), but is stored for use by external systems such as delta-kernel-rs.
        if (config.has(config_prefix + ".account_name"))
            account_name = config.getString(config_prefix + ".account_name");
        if (config.has(config_prefix + ".account_key"))
            account_key = config.getString(config_prefix + ".account_key");
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected either `storage_account_url` or `connection_string` or `endpoint` in config");

    if (!container_name.empty())
        validateContainerName(container_name);

    std::optional<bool> container_already_exists {};
    if (config.has(config_prefix + ".container_already_exists"))
        container_already_exists = {config.getBool(config_prefix + ".container_already_exists")};

    return {storage_url, account_name, account_key, container_name, prefix, /* sas_auth */"", /* additional_params */"", container_already_exists, endpoint_contains_account_name};
}

void RequestSettings::capPutBlobFromUrlSize()
{
    if (max_put_blob_from_url_size <= MAX_PUT_BLOB_FROM_URL_SIZE)
        return;

    LOG_WARNING(
        getLogger("AzureBlobStorageCommon"),
        "Setting azure_max_put_blob_from_url_size ({}) is greater than the {} that one Put Blob From URL request "
        "accepts, capping it at that size",
        ReadableSize(max_put_blob_from_url_size), ReadableSize(MAX_PUT_BLOB_FROM_URL_SIZE));

    max_put_blob_from_url_size = MAX_PUT_BLOB_FROM_URL_SIZE;
}

void RequestSettings::validateUploadSettings() const
{
    if (max_blocks_in_multipart_upload == 0)
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting azure_max_blocks_in_multipart_upload cannot be zero");

    /// When strict_upload_part_size is set, a fixed-size allocation policy is used and the
    /// exponential-growth settings below are irrelevant. The maximum part size, however, is a
    /// contract of its own and must hold for the fixed size too.
    if (strict_upload_part_size > max_upload_part_size)
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting azure_strict_upload_part_size ({}) can't be greater than setting azure_max_upload_part_size ({})",
            ReadableSize(strict_upload_part_size), ReadableSize(max_upload_part_size));

    if (min_upload_part_size == 0)
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting azure_min_upload_part_size ({}) cannot be zero",
            ReadableSize(min_upload_part_size));
    }

    if (max_upload_part_size < min_upload_part_size)
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "Setting azure_max_upload_part_size ({}) can't be less than setting azure_min_upload_part_size ({})",
            ReadableSize(max_upload_part_size), ReadableSize(min_upload_part_size));
    }

    if (strict_upload_part_size == 0)
    {
        if (upload_part_size_multiply_factor == 0)
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting azure_upload_part_size_multiply_factor cannot be zero");

        if (upload_part_size_multiply_parts_count_threshold == 0)
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting azure_upload_part_size_multiply_parts_count_threshold cannot be zero");

        size_t maybe_overflow = 0;
        if (common::mulOverflow(max_upload_part_size, upload_part_size_multiply_factor, maybe_overflow))
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting azure_upload_part_size_multiply_factor is too big ({}). "
                "Multiplication to azure_max_upload_part_size ({}) will cause integer overflow",
                upload_part_size_multiply_factor, ReadableSize(max_upload_part_size));
    }
}

std::unique_ptr<RequestSettings> getRequestSettings(const Settings & query_settings)
{
    auto settings = std::make_unique<RequestSettings>();

    settings->max_single_part_upload_size = query_settings[Setting::azure_max_single_part_upload_size];
    settings->max_single_read_retries = query_settings[Setting::azure_max_single_read_retries];
    settings->max_single_download_retries = query_settings[Setting::azure_max_single_read_retries];
    settings->list_object_keys_size = query_settings[Setting::azure_list_object_keys_size];
    settings->min_upload_part_size = query_settings[Setting::azure_min_upload_part_size];
    settings->max_upload_part_size = query_settings[Setting::azure_max_upload_part_size];
    settings->max_single_part_copy_size = query_settings[Setting::azure_max_single_part_copy_size];
    settings->max_blocks_in_multipart_upload = query_settings[Setting::azure_max_blocks_in_multipart_upload];
    settings->max_unexpected_write_error_retries = query_settings[Setting::azure_max_unexpected_write_error_retries];
    settings->max_inflight_parts_for_one_file = query_settings[Setting::azure_max_inflight_parts_for_one_file];
    settings->strict_upload_part_size = query_settings[Setting::azure_strict_upload_part_size];
    settings->upload_part_size_multiply_factor = query_settings[Setting::azure_upload_part_size_multiply_factor];
    settings->upload_part_size_multiply_parts_count_threshold = query_settings[Setting::azure_upload_part_size_multiply_parts_count_threshold];
    settings->sdk_max_retries = query_settings[Setting::azure_sdk_max_retries];
    settings->sdk_retry_initial_backoff_ms = query_settings[Setting::azure_sdk_retry_initial_backoff_ms];
    settings->sdk_retry_max_backoff_ms = query_settings[Setting::azure_sdk_retry_max_backoff_ms];
    settings->check_objects_after_upload = query_settings[Setting::azure_check_objects_after_upload];
    settings->max_put_blob_from_url_size = query_settings[Setting::azure_max_put_blob_from_url_size];

    settings->capPutBlobFromUrlSize();

    return settings;
}

std::unique_ptr<RequestSettings> getRequestSettingsForBackup(ContextPtr context, const String & endpoint, bool use_native_copy)
{
    auto settings = getRequestSettings(context->getSettingsRef());

    settings->use_native_copy = use_native_copy;

    /// A configured endpoint takes priority over the backup setting, ...
    auto endpoint_settings = context->getStorageAzureSettings().getSettings(endpoint);
    if (endpoint_settings)
    {
        settings->use_native_copy = endpoint_settings->use_native_copy;
        settings->max_put_blob_from_url_size = endpoint_settings->max_put_blob_from_url_size;
    }

    /// ... except that the backup setting can always veto native copy.
    if (!use_native_copy)
        settings->use_native_copy = false;

    return settings;
}

std::unique_ptr<RequestSettings> getRequestSettings(const Poco::Util::AbstractConfiguration & config, const String & config_prefix, const Settings & settings_ref)
{
    auto settings = std::make_unique<RequestSettings>();

    settings->min_bytes_for_seek = config.getUInt64(config_prefix + ".min_bytes_for_seek", 1024 * 1024);
    settings->use_native_copy = config.getBool(config_prefix + ".use_native_copy", false);
    settings->max_put_blob_from_url_size
        = config.getUInt64(config_prefix + ".max_put_blob_from_url_size", settings_ref[Setting::azure_max_put_blob_from_url_size]);
    settings->read_only = config.getBool(config_prefix + ".readonly", false);

    settings->max_single_part_upload_size = config.getUInt64(config_prefix + ".max_single_part_upload_size", settings_ref[Setting::azure_max_single_part_upload_size]);
    settings->max_single_read_retries = config.getUInt64(config_prefix + ".max_single_read_retries", settings_ref[Setting::azure_max_single_read_retries]);
    settings->max_single_download_retries = config.getUInt64(config_prefix + ".max_single_download_retries", settings_ref[Setting::azure_max_single_read_retries]);
    settings->list_object_keys_size = config.getUInt64(config_prefix + ".list_object_keys_size", settings_ref[Setting::azure_list_object_keys_size]);
    settings->min_upload_part_size = config.getUInt64(config_prefix + ".min_upload_part_size", settings_ref[Setting::azure_min_upload_part_size]);
    settings->max_upload_part_size = config.getUInt64(config_prefix + ".max_upload_part_size", settings_ref[Setting::azure_max_upload_part_size]);
    settings->max_single_part_copy_size = config.getUInt64(config_prefix + ".max_single_part_copy_size", settings_ref[Setting::azure_max_single_part_copy_size]);
    settings->max_blocks_in_multipart_upload = config.getUInt64(config_prefix + ".max_blocks_in_multipart_upload", settings_ref[Setting::azure_max_blocks_in_multipart_upload]);
    settings->max_unexpected_write_error_retries = config.getUInt64(config_prefix + ".max_unexpected_write_error_retries", settings_ref[Setting::azure_max_unexpected_write_error_retries]);
    settings->max_inflight_parts_for_one_file = config.getUInt64(config_prefix + ".max_inflight_parts_for_one_file", settings_ref[Setting::azure_max_inflight_parts_for_one_file]);
    settings->strict_upload_part_size = config.getUInt64(config_prefix + ".strict_upload_part_size", settings_ref[Setting::azure_strict_upload_part_size]);
    settings->upload_part_size_multiply_factor = config.getUInt64(config_prefix + ".upload_part_size_multiply_factor", settings_ref[Setting::azure_upload_part_size_multiply_factor]);
    settings->upload_part_size_multiply_parts_count_threshold = config.getUInt64(config_prefix + ".upload_part_size_multiply_parts_count_threshold", settings_ref[Setting::azure_upload_part_size_multiply_parts_count_threshold]);

    settings->sdk_max_retries = config.getUInt64(config_prefix + ".max_tries", settings_ref[Setting::azure_sdk_max_retries]);
    settings->sdk_retry_initial_backoff_ms = config.getUInt64(config_prefix + ".retry_initial_backoff_ms", settings_ref[Setting::azure_sdk_retry_initial_backoff_ms]);
    settings->sdk_retry_max_backoff_ms = config.getUInt64(config_prefix + ".retry_max_backoff_ms", settings_ref[Setting::azure_sdk_retry_max_backoff_ms]);

    settings->check_objects_after_upload = config.getBool(config_prefix + ".check_objects_after_upload", settings_ref[Setting::azure_check_objects_after_upload]);

    settings->capPutBlobFromUrlSize();

    return settings;
}

}


void AzureSettingsByEndpoint::loadFromConfig(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    const DB::Settings & settings)
{
    std::lock_guard lock(mutex);
    azure_settings.clear();
    if (!config.has(config_prefix))
        return;


    Poco::Util::AbstractConfiguration::Keys config_keys;
    config.keys(config_prefix, config_keys);

    for (const String & key : config_keys)
    {
        /// Accept both the modern `<object_storage_type>azure</object_storage_type>` and the legacy
        /// `<type>azure_blob_storage</type>` declaration forms. Without the latter, an endpoint
        /// declared the legacy way is never loaded into the map, so its settings are silently lost.
        String disk_type;
        if (config.has(config_prefix + "." + key + ".object_storage_type"))
            disk_type = config.getString(config_prefix + "." + key + ".object_storage_type");
        else if (config.has(config_prefix + "." + key + ".type"))
            disk_type = config.getString(config_prefix + "." + key + ".type");

        if (disk_type == "azure" || disk_type == "azure_blob_storage")
        {
            const auto key_path = config_prefix + "." + key;
            String endpoint_path = key_path + ".connection_string";

            if (!config.has(endpoint_path))
            {
                endpoint_path = key_path + ".storage_account_url";

                if (!config.has(endpoint_path))
                {
                    endpoint_path = key_path + ".endpoint";

                    if (!config.has(endpoint_path))
                    {
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "URL not provided for azure blob storage disk {}",
                                        disk_type);
                    }
                }
            }

            auto endpoint = AzureBlobStorage::processEndpoint(config, key_path);
            auto request_settings = AzureBlobStorage::getRequestSettings(config, key_path, settings);

            azure_settings.emplace(
                    endpoint.storage_account_url,
                    std::move(*request_settings));
        }
    }
}

std::optional<AzureBlobStorage::RequestSettings> AzureSettingsByEndpoint::getSettings(
    const String & endpoint) const
{
    std::lock_guard lock(mutex);
    auto next_prefix_setting = azure_settings.upper_bound(endpoint);

    /// Linear time algorithm may be replaced with logarithmic with prefix tree map.
    for (auto possible_prefix_setting = next_prefix_setting; possible_prefix_setting != azure_settings.begin();)
    {
        std::advance(possible_prefix_setting, -1);
        const auto & [endpoint_prefix, settings] = *possible_prefix_setting;
        if (endpoint.starts_with(endpoint_prefix))
            return possible_prefix_setting->second;
    }

    return {};
}

}
