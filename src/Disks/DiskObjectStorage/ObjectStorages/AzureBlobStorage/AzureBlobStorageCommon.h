#pragma once
#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <azure/storage/blobs.hpp>
#include <azure/core/etag.hpp>
#include <azure/core/response.hpp>
#include <azure/storage/blobs/blob_client.hpp>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/storage/blobs/blob_service_client.hpp>

#endif

#include <Poco/Util/AbstractConfiguration.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <mutex>
#include <string_view>

namespace DB
{

struct Settings;

namespace AzureBlobStorage
{

struct RequestSettings
{
    RequestSettings() = default;

    size_t max_single_part_upload_size = 100 * 1024 * 1024; /// NOTE: on 32-bit machines it will be at most 4GB, but size_t is also used in BufferBase for offset
    size_t min_bytes_for_seek = 1024 * 1024;
    size_t max_single_read_retries = 3;
    size_t max_single_download_retries = 3;
    size_t list_object_keys_size = 1000;
    size_t min_upload_part_size = 16 * 1024 * 1024;
    size_t max_upload_part_size = 5ULL * 1024 * 1024 * 1024;
    size_t max_single_part_copy_size = 256 * 1024 * 1024;
    size_t max_unexpected_write_error_retries = 4;
    size_t max_inflight_parts_for_one_file = 20;
    size_t max_blocks_in_multipart_upload = 50000;
    size_t strict_upload_part_size = 0;
    size_t upload_part_size_multiply_factor = 2;
    size_t upload_part_size_multiply_parts_count_threshold = 500;
    size_t sdk_max_retries = 10;
    size_t sdk_retry_initial_backoff_ms = 10;
    size_t sdk_retry_max_backoff_ms = 1000;
    bool use_native_copy = false;
    bool check_objects_after_upload = false;
    bool read_only = false;
    size_t http_keep_alive_timeout = DEFAULT_HTTP_KEEP_ALIVE_TIMEOUT;
    size_t http_keep_alive_max_requests = DEFAULT_HTTP_KEEP_ALIVE_MAX_REQUEST;

    /// Reject upload size settings that would otherwise produce an internal error
    /// (e.g. a failed assertion in `BufferAllocationPolicy`) deep inside the write path.
    /// Invoked only when the multipart blob writer (`WriteBufferFromAzureBlobStorage`) is
    /// constructed, so it is never applied to endpoints that route to
    /// `WriteBufferFromAzureDataLakeStorage` (ADLS Gen2 / OneLake), which ignore these settings.
    void validateUploadSettings() const;
};

struct Endpoint
{
    String storage_account_url;
    String account_name;
    String account_key;
    String container_name;
    String prefix;
    String sas_auth;
    String additional_params;
    std::optional<bool> container_already_exists;
    std::optional<bool> add_account_name_to_url;

    /// Without `sas_auth` and `additional_params`.
    [[nodiscard]] String getContainerEndpointWithoutQuery() const
    {
        String url = storage_account_url;
        if (url.ends_with('/'))
          url.pop_back();

        if (!account_name.empty() && add_account_name_to_url.value_or(true))
            url += "/" + account_name;

        if (!container_name.empty())
            url += "/" + container_name;

        return url;
    }

    [[nodiscard]] String getContainerEndpoint() const
    {
        String url = getContainerEndpointWithoutQuery();

        if (!sas_auth.empty())
            url += "?" + sas_auth;

        if (!additional_params.empty())
            url += "?" + additional_params;

        return url;
    }

    [[nodiscard]] String getServiceEndpoint() const
    {
        String url = storage_account_url;

        if (!account_name.empty() && add_account_name_to_url.value_or(true))
            url += "/" + account_name;

        if (!sas_auth.empty())
            url += "?" + sas_auth;

        if (!additional_params.empty())
            url += "?" + additional_params;

        return url;
    }

    bool operator==(const Endpoint &) const = default;
};

#if USE_AZURE_BLOB_STORAGE

using BlobClient = Azure::Storage::Blobs::BlobClient;
using BlockBlobClient = Azure::Storage::Blobs::BlockBlobClient;
using RawContainerClient = Azure::Storage::Blobs::BlobContainerClient;

using Azure::Storage::Blobs::ListBlobsOptions;
using Azure::Storage::Blobs::ListBlobsPagedResponse;
using Azure::Storage::Blobs::BlobContainerBatch;
using BlobContainerPropertiesRespones = Azure::Response<Azure::Storage::Blobs::Models::BlobContainerProperties>;
using BlobBatchResultResponse = Azure::Response<Azure::Storage::Blobs::Models::SubmitBlobBatchResult>;
using DeleteBlobResultDeferredResponse = Azure::Storage::DeferredResponse<Azure::Storage::Blobs::Models::DeleteBlobResult>;

/// A wrapper for ContainerClient that correctly handles the prefix of blobs.
/// See AzureBlobStorageEndpoint and processAzureBlobStorageEndpoint for details.
class ContainerClientWrapper
{
public:
    ContainerClientWrapper(RawContainerClient client_, String blob_prefix_);

    [[nodiscard]] bool IsClientForDisk() const;
    [[nodiscard]] BlobClient GetBlobClient(const String & blob_name) const;
    /// A client for the version `version_id` of the blob, or for its current version if `version_id` is empty.
    /// It is for reading only: a `Delete` through it would remove that version permanently.
    [[nodiscard]] BlobClient GetBlobClient(const String & blob_name, const String & version_id) const;
    [[nodiscard]] BlockBlobClient GetBlockBlobClient(const String & blob_name) const;
    [[nodiscard]] BlobContainerPropertiesRespones GetProperties() const;
    [[nodiscard]] ListBlobsPagedResponse ListBlobs(const ListBlobsOptions & options) const;

    [[nodiscard]] BlobContainerBatch CreateBatch() const;
    BlobBatchResultResponse SubmitBatch(const BlobContainerBatch & batch) const; /// NOLINT(modernize-use-nodiscard): often called only for its side effect
    [[nodiscard]] String GetBlobPath(const String & blob_name) const;

private:
    RawContainerClient client;
    String blob_prefix;
};

using ContainerClient = ContainerClientWrapper;
using ServiceClient = Azure::Storage::Blobs::BlobServiceClient;
using BlobClientOptions = Azure::Storage::Blobs::BlobClientOptions;

struct ConnectionParams
{
    Endpoint endpoint;
    AuthMethod auth_method;
    BlobClientOptions client_options;
    std::map<String, String> blob_metadata;

    /// When true, the client must not authenticate with the AKS workload identity or the machine's managed identity.
    bool forbid_implicit_credentials = true;

    /// With `forbid_implicit_credentials`, build a client with no credentials instead of throwing.
    bool anonymous_fallback_for_server_credentials = false;

    /// A storage defined in user SQL, whose client follows the restriction of each accessing session. Not a disk, or a
    /// table on a disk, whose configuration comes from the server.
    bool follows_session_restriction = false;

    /// `client_id` and `tenant_id` of a `WorkloadIdentityCredential` in `auth_method` given in `extra_credentials`,
    /// which the credential does not expose. Empty when the credential takes them from the environment
    /// (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`). Used to pass the same identity to `delta-kernel-rs`.
    String workload_identity_client_id;
    String workload_identity_tenant_id;

    [[nodiscard]] String getContainer() const { return endpoint.container_name; }
    [[nodiscard]] String getConnectionURL() const;
    /// Without the query, which can be a SAS, for where the url only names the endpoint (logs, errors, cache keys).
    [[nodiscard]] String getConnectionURLWithoutQuery() const;
    /// The URL of the container that `createForContainer` builds the client from, without the query, which can be a SAS.
    /// Empty for a OneLake connection string whose DFS endpoint, where writes go, is not the one of its blob endpoint.
    [[nodiscard]] String getContainerURLWithoutSAS() const;

    [[nodiscard]] std::unique_ptr<ServiceClient> createForService() const;
    [[nodiscard]] std::unique_ptr<ContainerClient> createForContainer() const;

    /// Throws `ACCESS_DENIED` when the credential is off limits and the anonymous fallback is not allowed.
    bool checkOrDropServerManagedCredentials() const; /// NOLINT(modernize-use-nodiscard): often called only for its side effect

    /// Whether requests would authenticate with the server's own identity: no SAS token and a server-managed `auth_method`.
    [[nodiscard]] bool usesServerManagedCredentials() const;

    /// `auth_method` for a caller that obtains tokens from it directly; throws `ACCESS_DENIED` if it is off limits.
    [[nodiscard]] AuthMethod getPermittedAuthMethod() const;

    /// Throws `ACCESS_DENIED` if a storage defined in user SQL uses the server's own identity and the accessing session
    /// is restricted. Does not change the parameters, so a client kept for others is not affected.
    void checkSessionMayUseServerIdentity(bool restrict_server_credentials) const;

    /// Like `checkSessionMayUseServerIdentity`, but does not read `forbid_implicit_credentials`, which every session
    /// overwrites in `applyNewSettings`. For delta-kernel, which builds its credentials from these parameters.
    void checkSessionMayUseServerIdentityIgnoringSharedFlag(bool restrict_server_credentials) const;
};

void processURL(const String & url, const String & container_name, Endpoint & endpoint, AuthMethod & auth_method);

std::unique_ptr<ContainerClient> getContainerClient(const ConnectionParams & params, bool readonly);

BlobClientOptions getClientOptions(
    const ContextPtr & context,
    const Settings & settings,
    const RequestSettings & request_settings,
    bool for_disk);

/// The config keys the credential is built from. Kept apart from `AuthMethod` because the credential objects of
/// the Azure SDK cannot be compared (e.g. the shared key cannot be read back), while
/// `AzureObjectStorage::applyNewSettings` has to know whether the credential changed.
struct AuthConfig
{
    std::optional<String> account_name;
    std::optional<String> account_key;
    std::optional<String> connection_string;
    bool use_workload_identity = false;

    bool operator==(const AuthConfig &) const = default;
};

AuthConfig readAuthConfig(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);
AuthMethod getAuthMethod(const AuthConfig & auth_config);
AuthMethod getAuthMethod(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);

/// `ETag` is an optional response header, and `Azure::ETag::ToString` aborts the process when the
/// tag is absent - in release builds too, because `AZURE_ASSERT_MSG` expands to a bare `std::abort`
/// under `NDEBUG`. Never call it directly on a value that comes from a remote endpoint; use this
/// function instead.
///
/// Azure Blob Storage and every known compatible implementation send a non-empty header in every
/// `GetProperties`, `ListBlobs` and `Download` answer, so an absent or empty header means the endpoint
/// is not behaving correctly.
String getETag(const Azure::ETag & etag, const String & blob_path);

/// `Azure::ETag::ToString` aborts when the optional `ETag` header is absent (even in release builds),
/// so never call it directly on a value from a remote endpoint.
inline String getETagOrEmpty(const Azure::ETag & etag)
{
    return etag.HasValue() ? etag.ToString() : "";
}

/// A listing gives the bare tag (`0x8D...`) while a download or `HEAD` gives it quoted, so compare
/// only the opaque part: the quotes and a `W/` weak prefix are dropped.
inline String normalizeETag(const String & etag)
{
    std::string_view tag = etag;
    if (tag.starts_with("W/"))
        tag.remove_prefix(2);
    if (tag.size() >= 2 && tag.front() == '"' && tag.back() == '"')
    {
        tag.remove_prefix(1);
        tag.remove_suffix(1);
    }
    return String(tag);
}

/// The quoted form of `etag`, as conditional headers such as `If-Match` require (a listing gives it bare).
inline String toQuotedETag(const String & etag)
{
    return "\"" + normalizeETag(etag) + "\"";
}

#endif

Endpoint processEndpoint(const Poco::Util::AbstractConfiguration & config, const String & config_prefix);

std::unique_ptr<RequestSettings> getRequestSettings(const Settings & query_settings);
std::unique_ptr<RequestSettings> getRequestSettingsForBackup(ContextPtr context, const String & endpoint, bool use_native_copy);
std::unique_ptr<RequestSettings> getRequestSettings(const Poco::Util::AbstractConfiguration & config, const String & config_prefix, const Settings & settings_ref);

}


/// AzureSettingsByEndpoint contains a map of AzureBlobStorage endpoints and their settings, used in Context level
/// When any endpoint is used, the settings are looked up in this map and applied
class AzureSettingsByEndpoint
{
public:
    void loadFromConfig(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        const DB::Settings & settings);

    std::optional<AzureBlobStorage::RequestSettings> getSettings(
        const std::string & endpoint) const;

private:
    mutable std::mutex mutex;
    std::map<const String, const AzureBlobStorage::RequestSettings> azure_settings;
};


}
