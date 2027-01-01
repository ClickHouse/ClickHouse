#include "config.h"

#if USE_DELTA_KERNEL_RS
#include <Storages/ObjectStorage/S3/Configuration.h>
#include <IO/S3Settings.h>
#include <Storages/ObjectStorage/Local/Configuration.h>
#include <Disks/DiskObjectStorage/ObjectStorages/Local/LocalObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <Common/FailPoint.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/FullyQualifiedObjectPath.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/SipHash.h>
#include <Common/escapeForFileName.h>
#include <Common/isValidUTF8.h>
#include <Common/logger_useful.h>
#include <base/defines.h>

#include <IO/S3/Client.h>

#include <algorithm>
#include <filesystem>
#include <mutex>
#include <ranges>

#include <boost/algorithm/string/predicate.hpp>

#include <Poco/URI.h>

#if USE_AZURE_BLOB_STORAGE
#include <Storages/ObjectStorage/Azure/Configuration.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <azure/storage/common/storage_credential.hpp>
#include <azure/identity/client_secret_credential.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <azure/identity/managed_identity_credential.hpp>
#endif


namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
}

namespace DB::S3AuthSetting
{
    extern const S3AuthSettingsBool no_sign_request;
    extern const S3AuthSettingsUInt64 connect_timeout_ms;
    extern const S3AuthSettingsUInt64 request_timeout_ms;
}

namespace DB::FailPoints
{
    extern const char delta_kernel_force_credentials_fingerprint_drift[];
    extern const char delta_kernel_force_credentials_refresh_success[];
}

namespace DeltaLake
{

namespace
{

/// RAII guard that frees an engine builder unless released.
/// `::builder_build` consumes the builder on success; if configuring the builder throws before
/// that (invalid option, unsupported auth, malformed connection string), the builder must be freed
/// via `::free_engine_builder` to avoid leaking it.
class BuilderGuard
{
public:
    explicit BuilderGuard(::ExclusiveEngineBuilder * builder_) : builder(builder_) {}
    ~BuilderGuard() { if (builder) ::free_engine_builder(builder); }
    BuilderGuard(const BuilderGuard &) = delete;
    BuilderGuard & operator=(const BuilderGuard &) = delete;
    ::ExclusiveEngineBuilder * release() { auto * b = builder; builder = nullptr; return b; }
    void reset(::ExclusiveEngineBuilder * builder_) { chassert(!builder); builder = builder_; }
private:
    ::ExclusiveEngineBuilder * builder = nullptr;
};

/// Forwards to `::builder_with_option`, translating a kernel error into a `DB::Exception`.
/// The Rust FFI decodes the `(ptr, len)` slices as `&str`. Validate the value up front so a
/// user supplied credential, region, endpoint or SAS token that is not valid UTF-8 (e.g. raw
/// `MD5(...)` bytes) is rejected with a clear `BAD_ARGUMENTS` naming the option, instead of the
/// opaque `DELTA_KERNEL_ERROR` the FFI would otherwise return. The FFI also propagates the error
/// (rather than aborting), so `unwrapResult` still guards keys and any future decode failure.
void setBuilderOption(BuilderGuard & guard, const std::string & name, std::string_view value)
{
    if (!DB::UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(value.data()), value.size()))
        throw DB::Exception(
            DB::ErrorCodes::BAD_ARGUMENTS,
            "Option '{}' for the DeltaLake engine contains invalid UTF-8 bytes; "
            "the delta-kernel-rs FFI requires valid UTF-8 input.",
            name);

    /// `::builder_with_option` takes the builder and returns it, or frees it on an error.
    guard.reset(KernelUtils::unwrapResult(
        ::builder_with_option(guard.release(), KernelUtils::toDeltaString(name), KernelUtils::toDeltaString(value)),
        "builder_with_option"));
}

/// The kernel parses the location as a URL, where `#` would start a fragment.
std::string escapeForKernelUrl(std::string path)
{
    /// It also decodes `%XX`, drops tabs and newlines and, in a `file` URL, splits at `\`.
    std::string escaped;
    Poco::URI::encode(path, "?#", escaped);
    return escaped;
}

/// The task executor of all kernel engines. By default every engine owns a runtime with its own thread,
/// so a server with thousands of tables would keep thousands of idle threads.
/// Created on first use; a failed creation is not remembered, so the next engine tries again.
std::mutex task_executor_mutex;
::SharedTaskExecutor * task_executor TSA_GUARDED_BY(task_executor_mutex) = nullptr;

/// The blocking pool runs the reads through the object storage of ClickHouse, local file I/O and DNS lookups.
/// A read holds a blocking thread, and a listing holds one until its stream is consumed, so a small limit shared
/// by all tables would queue the reads of one table behind the listings of others. The default of Tokio;
/// idle threads exit after 10 seconds, so the limit bounds only the peak.
constexpr size_t task_executor_max_blocking_threads = 512;

}

::SharedExternEngine * buildEngine(::ExclusiveEngineBuilder * builder)
{
    BuilderGuard guard(builder);
    {
        std::lock_guard lock(task_executor_mutex);
        if (!task_executor)
            task_executor = KernelUtils::unwrapResult(
                ::get_multithreaded_task_executor(
                    getNumberOfCPUCoresToUse(), task_executor_max_blocking_threads, &KernelUtils::allocateError),
                "get_multithreaded_task_executor");
        /// The builder takes its own reference to the executor, and the engine keeps it.
        guard.reset(::builder_with_task_executor(guard.release(), task_executor));
    }
    /// `builder_build` consumes the builder.
    return KernelUtils::unwrapResult(::builder_build(guard.release()), "builder_build");
}

void shutdownKernelTaskExecutor()
{
    ::SharedTaskExecutor * executor = nullptr;
    {
        std::lock_guard lock(task_executor_mutex);
        std::swap(executor, task_executor);
    }
    /// If no engine is left, this stops the runtime, which must not happen on one of its own threads.
    if (executor)
        ::free_task_executor(executor);
}

::ExclusiveEngineBuilder * IKernelHelper::createReadBuilder(ObjectMetadataCachePtr metadata_cache, DB::UInt128 * credentials_fingerprint) const
{
    auto * builder = credentials_fingerprint ? createBuilderWithFingerprint(*credentials_fingerprint) : createBuilder();
    if (!read_object_storage)
        return builder;
    return builderWithObjectStorage(
        builder,
        read_object_storage,
        getTableLocation(),
        getTableDirectoryKey(),
        metadata_cache ? std::move(metadata_cache) : createObjectMetadataCache());
}

std::string IKernelHelper::resolveDataFilePath(const std::string & path, const DB::ContextPtr &) const
{
    return DB::resolvePathInsideTable(getDataPath(), DB::unescapeForFileName(path));
}

/// A helper class to manage S3-compatible storage types.
class S3KernelHelper final : public IKernelHelper
{
public:
    S3KernelHelper(
        const DB::S3::URI & url_,
        DB::ObjectStoragePtr object_storage_,
        const DB::S3::S3AuthSettings & auth_settings)
        : url(url_)
        , table_location(getTableLocation(url_))
        , object_storage(std::move(object_storage_))
    {
        /// Resolve the bucket's region once at construction. Region is bucket-bound and
        /// doesn't rotate; credentials do — fetch the live client every time we need them.
        auto client = object_storage->getS3StorageClient();
        is_gcs = client->isClientForGCS();
        region = client->getRegion();
        if (region.empty() || region == Aws::Region::AWS_GLOBAL)
            region = client->getRegionForBucket(url.bucket, /* force_detect */true);

        /// Check if user didn't mention any region.
        /// Same as in S3/Client.cpp (stripping len("https://s3.")).
        if (url.endpoint.size() > 11 && url.endpoint.substr(11) == "amazonaws.com")
            url.addRegionToURI(region);

        no_sign = auth_settings[DB::S3AuthSetting::no_sign_request];
        connect_timeout_ms = auth_settings[DB::S3AuthSetting::connect_timeout_ms];
        request_timeout_ms = auth_settings[DB::S3AuthSetting::request_timeout_ms];
    }

    [[nodiscard]] const std::string & getTableLocation() const override { return table_location; }

    [[nodiscard]] const std::string & getDataPath() const override { return url.key; }

    /// The S3 object storage resolves a fully-qualified path to its own bucket and key. The table's checks
    /// (`remote_url_allow_hosts`, the credentials, the source grant) cover the table's location only.
    [[nodiscard]] std::string resolveDataFilePath(const std::string & path, const DB::ContextPtr & context) const override
    {
        auto qualified = DB::trySplitFullyQualifiedObjectPath(path);
        if (!qualified)
            return IKernelHelper::resolveDataFilePath(path, context);

        const bool is_own_scheme = qualified->scheme == "s3" || qualified->scheme == "s3a" || qualified->scheme == "s3n"
            || (is_gcs && (qualified->scheme == "gs" || qualified->scheme == "gcs"));
        if (!is_own_scheme || qualified->object_namespace != url.bucket)
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                "Data file `{}` of the Delta Lake table is not in the bucket `{}` of the table", path, url.bucket);
        context->getAccess()->checkAccessWithFilter(
            DB::AccessType::READ, DB::AccessTypeObjects::toStringSource(DB::AccessTypeObjects::Source::S3), /* filter */ "");
        return DB::unescapeForFileName(path);
    }

    [[nodiscard]] DB::UInt128 getCredentialsFingerprint() const override
    {
        /// Take the current client and its current credentials: `S3ObjectStorage::applyNewSettings` can replace
        /// the client, and the credentials change when they are refreshed.
        const auto client = object_storage->getS3StorageClient();
        return fingerprintOf(client->getCredentials());
    }

    template <typename Credentials>
    static DB::UInt128 fingerprintOf(const Credentials & credentials)
    {
        SipHash hash;
        hash.update(std::string_view(credentials.GetAWSAccessKeyId()));
        hash.update(std::string_view(credentials.GetAWSSecretKey()));
        hash.update(std::string_view(credentials.GetSessionToken()));
        auto fp = hash.get128();
        /// Simulates a credentials rotation between consecutive reads of the same cached
        /// snapshot. Deterministic XOR keeps the perturbed value stable while the failpoint
        /// is armed, so exactly one rebuild fires before the system re-stabilizes.
        fiu_do_on(DB::FailPoints::delta_kernel_force_credentials_fingerprint_drift,
        {
            fp ^= DB::UInt128(1);
        });
        return fp;
    }

    bool refreshCredentials() override
    {
        fiu_do_on(DB::FailPoints::delta_kernel_force_credentials_refresh_success, { return true; });

        const auto provider = object_storage->getCredentialsProvider();
        return provider && provider->refreshRejected(provider->getGeneration());
    }

    [[nodiscard]] ::ExclusiveEngineBuilder * createBuilder() const override
    {
        DB::UInt128 credentials_fingerprint;
        return createBuilderWithFingerprint(credentials_fingerprint);
    }

    [[nodiscard]] ::ExclusiveEngineBuilder * createBuilderWithFingerprint(DB::UInt128 & credentials_fingerprint) const override
    {
        /// The object store of the kernel does not send its requests through `PocoHTTPClient::MakeRequest`, which checks
        /// the headers of the client against the current `http_forbid_headers`.
        /// One read of the live client, so the fingerprint matches the credentials the engine is built with.
        const auto client = object_storage->getS3StorageClient();
        const auto & client_configuration = client->getClientConfiguration();
        if (client_configuration.http_header_filter)
            client_configuration.http_header_filter->checkHeaders(client_configuration.headers_to_check);

        /// Without the token, the kernel would send anonymous requests.
        if (client_configuration.bearer_token_provider)
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED, "The DeltaLake engine does not support the authentication with an OAuth token of GCS");

        BuilderGuard guard(KernelUtils::unwrapResult(
            ::get_engine_builder(
                KernelUtils::toDeltaString(table_location),
                &KernelUtils::allocateError),
            "get_engine_builder"));

        auto set_option = [&](const std::string & name, std::string_view value)
        {
            setBuilderOption(guard, name, value);
        };

        const auto & credentials = client->getCredentials();
        credentials_fingerprint = fingerprintOf(credentials);
        auto access_key_id = credentials.GetAWSAccessKeyId();
        auto secret_access_key = credentials.GetAWSSecretKey();
        auto token = credentials.GetSessionToken();

        /// Supported options
        /// https://github.com/apache/arrow-rs-object-store/blob/main/src/aws/builder.rs#L446
        if (!access_key_id.empty())
            set_option("aws_access_key_id", access_key_id);
        /// TODO(mstetsyuk): the kernel copies the value into an owned Rust `String` that `object_store`
        /// keeps for the engine's lifetime, so the secret is dumpable here. Needs a credential callback
        /// in the delta-kernel-rs FFI (`AmazonS3Builder::with_credentials`) to keep only per-request copies.
        if (!secret_access_key.empty())
            set_option("aws_secret_access_key", secret_access_key);

        /// Set even if token is empty to prevent delta-kernel
        /// from trying to access token api.
        set_option("aws_token", token);

        if (no_sign || (access_key_id.empty() && secret_access_key.empty()))
            set_option("aws_skip_signature", "true");

        if (!region.empty())
            set_option("aws_region", region);

        set_option("aws_bucket", url.bucket);

        if (std::string_view(url.uri_str).starts_with("http"))
        {
            set_option("allow_http", "true");
            set_option("aws_endpoint", url.endpoint);
        }

        /// The kernel's object_store client does not see the server's S3 settings, so pass the timeouts the
        /// storage's own S3 client uses now (`applyNewSettings` keeps them current). `0` (no timeout) cannot be
        /// expressed there and keeps object_store's defaults (30 s / 5 s).
        UInt64 effective_connect_timeout_ms = connect_timeout_ms;
        UInt64 effective_request_timeout_ms = request_timeout_ms;
        if (const auto live_settings = object_storage->tryGetS3StorageSettings())
        {
            effective_connect_timeout_ms = live_settings->auth_settings[DB::S3AuthSetting::connect_timeout_ms];
            effective_request_timeout_ms = live_settings->auth_settings[DB::S3AuthSetting::request_timeout_ms];
        }

        if (effective_connect_timeout_ms)
            set_option("connect_timeout", fmt::format("{}ms", effective_connect_timeout_ms));
        else
            LOG_WARNING(
                log,
                "s3_connect_timeout_ms = 0 (no timeout) cannot be forwarded to the delta-kernel "
                "object store client; its default connect timeout stays in effect");
        if (effective_request_timeout_ms)
            set_option("timeout", fmt::format("{}ms", effective_request_timeout_ms));
        else
            LOG_WARNING(
                log,
                "s3_request_timeout_ms = 0 (no timeout) cannot be forwarded to the delta-kernel "
                "object store client; its default request timeout stays in effect");

        /// The object store of the kernel is a separate client, so the request options of the S3 client that
        /// ClickHouse uses for the data files must be passed to it as well. The extra headers of that client
        /// already contain the SSE-C headers (see `ClientFactory::create`) and the explicit request headers.
        /// The object store does not take arbitrary headers, only the options that it knows: the SSE-C key
        /// (it then sends the key with every request, including the reads of `_delta_log`) and requester pays.
        bool has_sse_customer_key = false;
        bool request_payer = false;
        for (const auto & header : object_storage->getS3StorageClient()->getClientConfiguration().extra_headers)
        {
            if (boost::iequals(header.name, "x-amz-server-side-encryption-customer-key"))
            {
                set_option("aws_server_side_encryption", "sse-c");
                set_option("aws_sse_customer_key_base64", header.value);
                has_sse_customer_key = true;
            }
            else if (boost::iequals(header.name, "x-amz-request-payer") && boost::iequals(std::string_view(header.value), "requester"))
            {
                set_option("aws_request_payer", "true");
                request_payer = true;
            }
        }

        LOG_TRACE(
            log,
            "Using endpoint: {}, uri: {}, region: {}, bucket: {}, no sign: {}, "
            "has access_key_id: {}, has secret_access_key: {}, has token: {}, SSE-C: {}, requester pays: {}, "
            "connect timeout: {} ms, request timeout: {} ms",
            url.endpoint, url.uri_str, region, url.bucket, no_sign,
            !access_key_id.empty(), !secret_access_key.empty(), !token.empty(), has_sse_customer_key, request_payer,
            effective_connect_timeout_ms, effective_request_timeout_ms);

        return guard.release();
    }

private:
    DB::S3::URI url;
    const std::string table_location;
    const DB::ObjectStoragePtr object_storage;
    const LoggerPtr log = getLogger("S3KernelHelper");

    std::string region;
    bool no_sign;
    UInt64 connect_timeout_ms;
    UInt64 request_timeout_ms;
    bool is_gcs = false;

    static std::string getTableLocation(const DB::S3::URI & url)
    {
        return "s3://" + url.bucket + "/" + escapeForKernelUrl(url.key);
    }
};

#if USE_AZURE_BLOB_STORAGE
std::vector<std::pair<std::string, std::string>> getAzureBuilderOptions(
    const DB::AzureBlobStorage::ConnectionParams & connection_params)
{
    std::vector<std::pair<std::string, std::string>> options;
    auto set_option = [&](const std::string & name, const std::string & value)
    {
        options.emplace_back(name, value);
    };

    const auto & endpoint = connection_params.endpoint;

    /// Given no credentials, the kernel's object store falls back to the machine's managed identity by itself.
    const bool drop_credentials = connection_params.checkOrDropServerManagedCredentials();

    /// Supported options
    /// https://github.com/apache/arrow-rs-object-store/blob/main/src/azure/builder.rs#L390
    set_option("azure_container_name", endpoint.container_name);

    /// Extracts the storage account name from the hostname of storage_account_url.
    /// Standard Azure Blob endpoints have the form https://<account>.blob.core.windows.net,
    /// so the subdomain before the first '.' is the account name.
    auto get_account_name = [&]() -> std::string
    {
        const auto & url = endpoint.storage_account_url;
        auto scheme_end = url.find("://");
        if (scheme_end == std::string::npos)
            return {};

        auto host_start = scheme_end + 3;
        auto dot_pos = url.find('.', host_start);
        if (dot_pos == std::string::npos)
            return {};

        return url.substr(host_start, dot_pos - host_start);
    };

    switch (connection_params.auth_method.index())
    {
        case 0: /// ConnectionString
        {
            const auto & auth = std::get<DB::AzureBlobStorage::ConnectionString>(connection_params.auth_method);

            /// An empty ConnectionString is the default-constructed variant alternative used
            /// by the vended-credentials / SAS path (e.g. a Delta table read through Unity
            /// catalog). There is no connection string to parse: the account name lives in the
            /// storage_account_url hostname and the SAS token is carried in endpoint.sas_auth,
            /// which is applied after this switch. Without this branch we would parse an empty
            /// connection string, leave azure_storage_account_name unset, and the object_store
            /// Azure builder would fail with "Account must be specified (in builder_build)".
            if (auth.toUnderType().empty())
            {
                const auto & name = endpoint.account_name.empty() ? get_account_name() : endpoint.account_name;
                if (!name.empty())
                    set_option("azure_storage_account_name", name);
                break;
            }

            /// delta-kernel-rs does not support azure_storage_connection_string directly.
            /// Parse the connection string into individual components instead.
            /// Translate Azure SDK std::logic_error subtypes (e.g. std::invalid_argument
            /// from std::stoi for malformed ports inside the connection string's
            /// BlobEndpoint URL) to DB::Exception so they don't trigger
            /// abortOnFailedAssertion in debug/sanitizer builds.
            Azure::Storage::_internal::ConnectionStringParts parsed;
            try
            {
                parsed = Azure::Storage::_internal::ParseConnectionString(auth.toUnderType());
            }
            catch (const std::logic_error & e)
            {
                throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS,
                    "Failed to parse Azure connection string: {}", e.what());
            }

            if (!parsed.AccountName.empty())
                set_option("azure_storage_account_name", parsed.AccountName);

            if (!parsed.AccountKey.empty())
            {
                set_option("azure_storage_account_key", parsed.AccountKey);
            }
            else
            {
                /// SAS-based connection string: extract the SAS token from the
                /// blob service URL query parameters (appended by ParseConnectionString).
                auto query_params = parsed.BlobServiceUrl.GetQueryParameters();
                if (!query_params.empty())
                {
                    std::string sas;
                    for (const auto & [k, v] : query_params)
                    {
                        if (!sas.empty())
                            sas += '&';
                        sas += k + '=' + v;
                    }
                    set_option("azure_storage_sas_key", sas);
                }
            }

            /// Set the blob service endpoint URL (without SAS query parameters).
            const auto & blob_url = parsed.BlobServiceUrl;
            const auto & scheme = blob_url.GetScheme();
            set_option("azure_endpoint", connection_params.getConnectionURL());
            if (!scheme.empty() && scheme == "http")
                set_option("azure_allow_http", "true");
            break;
        }
        case 2: /// StorageSharedKeyCredential
        case 4: /// ManagedIdentityCredential
        {
            const auto & name = endpoint.account_name.empty() ? get_account_name() : endpoint.account_name;
            if (!name.empty())
                set_option("azure_storage_account_name", name);
            if (!connection_params.endpoint.account_key.empty())
                set_option("azure_storage_account_key", connection_params.endpoint.account_key);
            break;
        }
        case 3: /// WorkloadIdentityCredential
        {
            const auto & name = endpoint.account_name.empty() ? get_account_name() : endpoint.account_name;
            if (!name.empty())
                set_option("azure_storage_account_name", name);

            /// Without the credentials the request is unsigned, see `azure_skip_signature` below.
            if (drop_credentials)
                break;

            /// The same parameters as the Azure SDK credential uses: the defaults of the options come from the
            /// environment (`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE`, `AZURE_AUTHORITY_HOST`),
            /// and `client_id` and `tenant_id` from `extra_credentials` override them.
            Azure::Identity::WorkloadIdentityCredentialOptions workload_identity_options;
            if (!connection_params.workload_identity_client_id.empty())
                workload_identity_options.ClientId = connection_params.workload_identity_client_id;
            if (!connection_params.workload_identity_tenant_id.empty())
                workload_identity_options.TenantId = connection_params.workload_identity_tenant_id;

            /// The object store of the kernel uses the workload identity only if all three are set, and otherwise
            /// silently falls back to the managed identity of the machine.
            if (workload_identity_options.ClientId.empty() || workload_identity_options.TenantId.empty()
                || workload_identity_options.TokenFilePath.empty())
                throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS,
                    "Azure workload identity requires a client id, a tenant id and a federated token file "
                    "(environment variables `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_FEDERATED_TOKEN_FILE`), "
                    "but the {} is not set",
                    workload_identity_options.ClientId.empty() ? "client id"
                        : (workload_identity_options.TenantId.empty() ? "tenant id" : "federated token file"));

            set_option("azure_client_id", workload_identity_options.ClientId);
            set_option("azure_tenant_id", workload_identity_options.TenantId);
            set_option("azure_federated_token_file", workload_identity_options.TokenFilePath);
            /// The SDK default is `https://login.microsoftonline.com/`, while the object store appends `/<tenant>/...` itself.
            std::string authority_host = workload_identity_options.AuthorityHost;
            while (authority_host.ends_with('/'))
                authority_host.pop_back();
            if (!authority_host.empty())
                set_option("azure_authority_host", authority_host);
            break;
        }
        case 1: /// ClientSecretCredential
        case 5: /// StaticCredential
        case 6: /// TokenProviderCredential
        default:
            /// Other variants are not supported yet
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                            "Unsupported authentication type for azure: {}", connection_params.auth_method.index());
    }

    if (!endpoint.sas_auth.empty())
        set_option("azure_storage_sas_key", endpoint.sas_auth);

    /// Given no key or SAS token, the kernel would use the managed identity. A connection string without them is
    /// anonymous for the Azure SDK, so it is unsigned whatever the session; the helper outlives the session that built it.
    const bool has_credential = std::ranges::any_of(options, [](const auto & option)
        { return option.first == "azure_storage_account_key" || option.first == "azure_storage_sas_key"; });
    const bool is_connection_string = std::holds_alternative<DB::AzureBlobStorage::ConnectionString>(connection_params.auth_method);

    if (drop_credentials || (!has_credential && (is_connection_string || connection_params.forbid_implicit_credentials)))
        set_option("azure_skip_signature", "true");

    /// If the configuration carries an endpoint URL, pass it to the kernel explicitly, which
    /// otherwise derives the public `<account>.blob.core.windows.net` host from the account
    /// name (wrong for Azurite, sovereign clouds, private links). For ConnectionString auth
    /// `storage_account_url` holds the raw connection string, not a URL, and the endpoint was
    /// already set above from the parsed connection string. Plain HTTP must be allowed
    /// explicitly, since the object-store builder is https-only by default.
    if (endpoint.storage_account_url.starts_with("http://") || endpoint.storage_account_url.starts_with("https://"))
    {
        std::string azure_endpoint = endpoint.storage_account_url;
        /// Endpoint-style disk configurations (`<endpoint>http://host:port/account/container/prefix</endpoint>`)
        /// keep only the scheme and host in `storage_account_url` and carry the account name as a
        /// separate path segment (`add_account_name_to_url` is true), the same way
        /// `Endpoint::getServiceEndpoint` re-assembles the URL for the SDK client. All other
        /// configuration forms set `add_account_name_to_url` to false or leave it unset, keeping the
        /// account either in the URL path already or in the host name, so nothing is appended for them.
        if (!endpoint.account_name.empty() && endpoint.add_account_name_to_url.value_or(false))
        {
            if (!azure_endpoint.ends_with('/'))
                azure_endpoint += '/';
            azure_endpoint += endpoint.account_name;
        }
        set_option("azure_endpoint", azure_endpoint);
        if (endpoint.storage_account_url.starts_with("http://"))
            set_option("azure_allow_http", "true");
    }

    return options;
}

/// A helper class to manage Azure Blob Storage.
class AzureKernelHelper final : public IKernelHelper
{
public:
    AzureKernelHelper(
        DB::ObjectStoragePtr object_storage_,
        const std::string & blob_path_)
        : object_storage(std::move(object_storage_))
        , table_location(buildTableLocation(*object_storage->getAzureBlobStorageConnectionParams(), blob_path_))
        , data_path(normalizeBlobPath(blob_path_))
    {}

    [[nodiscard]] const std::string & getTableLocation() const override { return table_location; }

    [[nodiscard]] const std::string & getDataPath() const override { return data_path; }

    [[nodiscard]] DB::UInt128 getCredentialsFingerprint() const override
    {
        /// A storage that uses the server's identity follows the restriction of the accessing session
        /// (see `AzureObjectStorage::applyNewSettings`), so a cached engine is rebuilt when it changes.
        SipHash hash;
        hash.update(object_storage->getAzureBlobStorageConnectionParams()->forbid_implicit_credentials);
        return hash.get128();
    }

    /// The Azure object storage resolves a key inside the container and the endpoint prefix of the table. The table's
    /// checks (the credentials, the source grant) cover the table's location only.
    std::string resolveDataFilePath(const std::string & path, const DB::ContextPtr & context) const override
    {
        auto qualified = DB::trySplitFullyQualifiedObjectPath(path);
        if (!qualified)
            return IKernelHelper::resolveDataFilePath(path, context);

        /// `<container>@<account>.<host>`, as Hadoop writes `abfss://` and `wasbs://` URIs.
        const std::string_view authority = qualified->object_namespace;
        const size_t at = authority.find('@');
        const std::string_view container = authority.substr(0, at);
        const std::string_view account
            = at == std::string_view::npos ? "" : authority.substr(at + 1, authority.find('.', at) - at - 1);

        const auto connection_params = object_storage->getAzureBlobStorageConnectionParams();
        std::string prefix = connection_params->endpoint.prefix;
        if (!prefix.empty() && !prefix.ends_with('/'))
            prefix += '/';
        const std::string key = DB::unescapeForFileName(std::string(qualified->key));
        /// Azure may resolve dot and empty segments on access.
        const bool has_unsafe_segment = std::ranges::any_of(std::views::split(std::string_view(key), '/'), [](const auto & segment)
        {
            const std::string_view name(segment.begin(), segment.end());
            return name.empty() || name == "." || name == "..";
        });

        const std::string_view scheme = qualified->scheme;
        const bool is_own_scheme = scheme == "abfss" || scheme == "abfs" || scheme == "wasbs" || scheme == "wasb";
        if (!is_own_scheme || container != connection_params->endpoint.container_name || account.empty()
            || account != getAccountName() || !key.starts_with(prefix) || has_unsafe_segment)
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                "Data file `{}` of the Delta Lake table is not in the container `{}` of the table",
                path, connection_params->endpoint.container_name);
        context->getAccess()->checkAccessWithFilter(
            DB::AccessType::READ, DB::AccessTypeObjects::toStringSource(DB::AccessTypeObjects::Source::AZURE), /* filter */ "");
        return key.substr(prefix.size());
    }

    [[nodiscard]] ::ExclusiveEngineBuilder * createBuilder() const override
    {
        BuilderGuard guard(KernelUtils::unwrapResult(
            ::get_engine_builder(
                KernelUtils::toDeltaString(table_location),
                &KernelUtils::allocateError),
            "get_engine_builder"));

        /// Read the *current* params, which follow the restriction of the accessing session, not a copy from table creation.
        const auto connection_params = object_storage->getAzureBlobStorageConnectionParams();
        for (const auto & [name, value] : getAzureBuilderOptions(*connection_params))
            setBuilderOption(guard, name, value);

        LOG_TRACE(
            log,
            "Using azure container: {}, data_path: {}",
            connection_params->endpoint.container_name, data_path);

        return guard.release();
    }

private:
    const DB::ObjectStoragePtr object_storage;
    const std::string table_location;
    const std::string data_path;
    const LoggerPtr log = getLogger("AzureKernelHelper");

    mutable std::once_flag account_name_once;
    mutable std::string account_name;

    /// The account the kernel reads the table from, empty when the configuration names none.
    const std::string & getAccountName() const
    {
        std::call_once(account_name_once, [this]
        {
            for (const auto & [name, value] : getAzureBuilderOptions(*object_storage->getAzureBlobStorageConnectionParams()))
                if (name == "azure_storage_account_name")
                    account_name = value;
        });
        return account_name;
    }

    /// `blob_path` may carry a leading slash (e.g. from a disk-based configuration),
    /// which Azure would keep as a part of the blob name. Strip it so that the data
    /// path agrees with the normalized table location committed to the Delta log.
    static std::string normalizeBlobPath(const std::string & blob_path)
    {
        if (!blob_path.empty() && blob_path.front() == '/')
            return blob_path.substr(1);
        return blob_path;
    }

    static std::string buildTableLocation(
        const DB::AzureBlobStorage::ConnectionParams & params,
        const std::string & blob_path)
    {
        auto path = normalizeBlobPath(blob_path);

        const auto & prefix = params.endpoint.prefix;
        std::string full_path = prefix.empty() ? path : (std::filesystem::path(prefix) / path).string();

        return "az://" + params.endpoint.container_name + "/" + escapeForKernelUrl(full_path);
    }
};
#endif

/// A helper class to manage local fs storage.
class LocalKernelHelper final : public IKernelHelper
{
public:
    /// `resolved_path` is `path_` resolved the same way the local object storage resolves the keys of data files.
    LocalKernelHelper(const std::string & path_, const std::string & resolved_path)
        : absolute_path(getAbsolutePath(resolved_path))
        , table_location("file://" + escapeForKernelUrl(absolute_path) + "/")
        , path(path_)
        , directory(resolved_path)
    {
    }

    [[nodiscard]] const std::string & getTableLocation() const override { return table_location; }

    /// A catalog reader passes a local path to the engine verbatim (`DatabaseDataLake::getStorageEndpointForTable`).
    [[nodiscard]] std::string getCatalogLocation() const override { return "file://" + absolute_path + "/"; }

    [[nodiscard]] const std::string & getDataPath() const override { return path; }

    /// The local object storage confines an absolute path to its root like any other key. The source grant was
    /// checked for the table's location only, so an absolute path needs it on the whole source.
    [[nodiscard]] std::string resolveDataFilePath(const std::string & data_file_path, const DB::ContextPtr & context) const override
    {
        if (!data_file_path.starts_with("file:"))
            return IKernelHelper::resolveDataFilePath(data_file_path, context);

        std::string_view file_path = std::string_view(data_file_path).substr(std::string_view("file:").size());
        /// `file:///abs`; an authority (`file://host/abs`) is not a local file.
        if (file_path.starts_with("//"))
            file_path.remove_prefix(2);
        if (!file_path.starts_with('/'))
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                "Data file `{}` of the Delta Lake table is not a local absolute path", data_file_path);
        context->getAccess()->checkAccessWithFilter(
            DB::AccessType::READ, DB::AccessTypeObjects::toStringSource(DB::AccessTypeObjects::Source::FILE), /* filter */ "");
        return DB::unescapeForFileName(std::string(file_path));
    }

    [[nodiscard]] ::ExclusiveEngineBuilder * createBuilder() const override
    {
        return KernelUtils::unwrapResult(
            ::get_engine_builder(
                KernelUtils::toDeltaString(table_location),
                &KernelUtils::allocateError),
            "get_engine_builder");
    }

    [[nodiscard]] std::string getTableDirectoryKey() const override
    {
        return std::filesystem::absolute(directory).lexically_normal().string();
    }

    /// The kernel's local `object_store` backend requires the table directory to exist before `get_engine_builder`; create it here.
    void prepareForTableCreation() const override
    {
        std::filesystem::create_directories(directory);
    }

private:
    const std::string absolute_path;
    const std::string table_location;
    const std::string path;
    const std::string directory;

    /// The kernel accepts only an absolute `file://` URL. A relative path stays relative to the directory
    /// the local object storage reads from (the current directory in `clickhouse-local`).
    static std::string getAbsolutePath(const std::string & resolved_path)
    {
        std::string normalized = std::filesystem::absolute(resolved_path).lexically_normal().string();
        while (normalized.size() > 1 && normalized.ends_with('/'))
            normalized.pop_back();
        return normalized;
    }
};
}

namespace DB
{

namespace S3AuthSetting
{
    extern const S3AuthSettingsString access_key_id;
    extern const S3AuthSettingsSecretString secret_access_key;
    extern const S3AuthSettingsString region;
}

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsBool delta_lake_read_through_object_storage;
}

namespace
{

DeltaLake::KernelHelperPtr createKernelHelper(
    const StorageObjectStorageConfigurationPtr & configuration,
    const ObjectStoragePtr & object_storage)
{
    switch (configuration->getType())
    {
        case DB::ObjectStorageType::S3:
        {
            const auto * s3_conf = dynamic_cast<const DB::StorageS3Configuration *>(configuration.get());
            return std::make_shared<DeltaLake::S3KernelHelper>(
                s3_conf->url,
                object_storage,
                s3_conf->getAuthSettings());
        }
#if USE_AZURE_BLOB_STORAGE
        case DB::ObjectStorageType::Azure:
        {
            return std::make_shared<DeltaLake::AzureKernelHelper>(
                object_storage,
                configuration->getRawPath().path);
        }
#endif
        case DB::ObjectStorageType::Local:
        {
            const auto * local_conf = dynamic_cast<const DB::StorageLocalConfiguration *>(configuration.get());
            const auto & path = local_conf->getPathForRead().path;
            return std::make_shared<DeltaLake::LocalKernelHelper>(
                path, DB::resolvePathRelativelyToBase(path, object_storage->getCommonKeyPrefix()));
        }
        default:
        {
            throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED,
                                "Unsupported storage type: {}", configuration->getType());
        }
    }
}

}

DeltaLake::KernelHelperPtr getKernelHelper(
    const StorageObjectStorageConfigurationPtr & configuration,
    const ObjectStoragePtr & object_storage)
{
    auto helper = createKernelHelper(configuration, object_storage);
    if ((*configuration->getDataLakeSettings())[DataLakeStorageSetting::delta_lake_read_through_object_storage])
        helper->readThroughObjectStorage(object_storage);
    return helper;
}

}

#endif
