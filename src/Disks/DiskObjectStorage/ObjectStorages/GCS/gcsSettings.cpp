#include <Disks/DiskObjectStorage/ObjectStorages/GCS/gcsSettings.h>
#include <base/clickhouseGetEnv.h>

#if USE_GOOGLE_CLOUD

#include <google/cloud/common_options.h>
#include <google/cloud/credentials.h>
#include <google/cloud/internal/compute_engine_util.h>
#include <google/cloud/internal/curl_options.h>
#include <google/cloud/internal/oauth2_credential_constants.h>
#include <google/cloud/internal/oauth2_service_account_credentials.h>
#include <google/cloud/internal/rest_options.h>
#include <google/cloud/options.h>
#include <google/cloud/storage/options.h>
#include <google/cloud/storage/retry_policy.h>

#include <poco_rest_options.h>

#include <algorithm>
#include <array>
#include <string_view>
#include <Poco/Net/IPAddress.h>
#include <Poco/Net/SSLManager.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <Common/Exception.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/Macros.h>
#include <Common/NameResolutionFilter.h>
#include <Common/ProfileEvents.h>
#include <Common/ProxyConfigurationResolverProvider.h>
#include <Common/RemoteHostFilter.h>
#include <Common/proxyConfigurationToPocoProxyConfig.h>
#include <Common/re2.h>
#include <Common/Throttler.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <IO/HTTPRequestThrottler.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/SocketPeerClosed.h>
#include <Interpreters/Context.h>

namespace gcs = ::google::cloud::storage;
namespace gc = ::google::cloud;

namespace ProfileEvents
{
    extern const Event GCSListObjects;
    extern const Event DiskGCSListObjects;
    extern const Event GCSGetRequestThrottlerCount;
    extern const Event GCSGetRequestThrottlerBlocked;
    extern const Event GCSGetRequestThrottlerSleepMicroseconds;
    extern const Event GCSPutRequestThrottlerCount;
    extern const Event GCSPutRequestThrottlerBlocked;
    extern const Event GCSPutRequestThrottlerSleepMicroseconds;
    extern const Event DiskGCSGetRequestThrottlerCount;
    extern const Event DiskGCSGetRequestThrottlerBlocked;
    extern const Event DiskGCSGetRequestThrottlerSleepMicroseconds;
    extern const Event DiskGCSPutRequestThrottlerCount;
    extern const Event DiskGCSPutRequestThrottlerBlocked;
    extern const Event DiskGCSPutRequestThrottlerSleepMicroseconds;
}

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 s3_max_get_rps;
    extern const SettingsUInt64 s3_max_get_burst;
    extern const SettingsUInt64 s3_max_put_rps;
    extern const SettingsUInt64 s3_max_put_burst;
    extern const SettingsUInt64 s3_max_single_part_upload_size;
}

namespace
{

/// The JSON API addresses a listing as `GET /storage/v1/b/<bucket>/o` (`objects.list`), with the
/// prefix, page size and page token in the query string. Every other object request carries the
/// object name after `/o/`, and a bucket request has no `/o` at all, so matching the resource path
/// exactly identifies a listing page, including the ones the library fetches on its own.
bool isGCSListObjectsRequest(const std::string & method, const std::string & path_and_query)
{
    if (method != "GET")
        return false;
    const std::string_view path = std::string_view(path_and_query).substr(0, path_and_query.find('?'));
    return path.ends_with("/o");
}

}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_CONFIG_PARAMETER;
}

static constexpr auto DEFAULT_GCS_HOST = "storage.googleapis.com";

/// The bucket a JSON API request of the native client addresses: the client sends its requests to
/// `<endpoint>/storage/v1/b/<bucket>/...`, uploads to `<endpoint>/upload/storage/v1/b/<bucket>/...`
/// (including the session URL of a resumable upload) and media downloads possibly to
/// `<endpoint>/download/storage/v1/b/<bucket>/...`. Empty when the URL has another shape.
static String gcsBucketOfRequestURL(const Poco::URI & uri, std::string_view endpoint_path)
{
    while (endpoint_path.ends_with('/'))
        endpoint_path.remove_suffix(1);

    std::string_view path = uri.getPath();
    if (!path.starts_with(endpoint_path))
        return {};
    path.remove_prefix(endpoint_path.size());

    for (std::string_view prefix : {"/storage/v1/b/", "/upload/storage/v1/b/", "/download/storage/v1/b/"})
    {
        if (path.starts_with(prefix))
        {
            path.remove_prefix(prefix.size());
            return String(path.substr(0, path.find('/')));
        }
    }
    return {};
}

bool isGCSRequestURLAllowed(const RemoteHostFilter & filter, const Poco::URI & uri, std::string_view endpoint_path)
{
    if (const String bucket = gcsBucketOfRequestURL(uri, endpoint_path);
        !bucket.empty() && filter.isBucketAllowed(uri.getHost(), uri.getPort(), bucket))
        return true;
    return filter.checkURL(uri, /* throw_on_error */ false);
}

bool isDefaultGCSHost(const String & host)
{
    static const String default_suffix = String(".") + DEFAULT_GCS_HOST;
    return host == DEFAULT_GCS_HOST || host.ends_with(default_suffix);
}

bool isDefaultGCSEndpoint(const String & endpoint)
{
    const Poco::URI uri(endpoint);
    const auto scheme = Poco::toLower(uri.getScheme());
    const auto port = uri.getPort();
    return scheme == "https" && isDefaultGCSHost(uri.getHost()) && (port == 0 || port == 443);
}

void parseGCSEndpoint(const String & endpoint, String & bucket, String & key_prefix, String & endpoint_override)
{
    bucket.clear();
    key_prefix.clear();
    endpoint_override.clear();

    Poco::URI uri(endpoint);
    const auto scheme = Poco::toLower(uri.getScheme());

    if (scheme == "gs")
    {
        /// gs://bucket/prefix — the bucket is the authority component.
        bucket = uri.getHost();
        key_prefix = uri.getPath();
    }
    else if (scheme == "http" || scheme == "https")
    {
        const auto & host = uri.getHost();
        String path = uri.getPath();

        static const String default_suffix = String(".") + DEFAULT_GCS_HOST;
        if (!isDefaultGCSEndpoint(endpoint))
        {
            /// A non-default endpoint means an emulator / private endpoint: keep it as an override. `getHost` returns an
            /// IPv6 literal without its brackets, which the URL needs again (`http://[::1]:4443`).
            endpoint_override = uri.getScheme() + "://" + (host.contains(':') ? "[" + host + "]" : host);
            if (uri.getPort() != 0)
                endpoint_override += ":" + std::to_string(uri.getPort());
        }

        if (host.ends_with(default_suffix))
        {
            /// Virtual-hosted style: bucket.storage.googleapis.com/key.
            bucket = host.substr(0, host.size() - default_suffix.size());
            key_prefix = path;
        }
        else
        {
            /// Path style: <host>/bucket/key.
            if (!path.empty() && path.front() == '/')
                path = path.substr(1);
            const auto slash = path.find('/');
            if (slash == String::npos)
            {
                bucket = path;
            }
            else
            {
                bucket = path.substr(0, slash);
                key_prefix = path.substr(slash + 1);
            }
        }
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unsupported GCS endpoint scheme '{}' in '{}'. Expected gs://, https:// or http://", scheme, endpoint);
    }

    if (bucket.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot extract bucket name from GCS endpoint '{}'", endpoint);

    /// Normalize key prefix: no leading slash, trailing slash if non-empty.
    while (!key_prefix.empty() && key_prefix.front() == '/')
        key_prefix = key_prefix.substr(1);
    if (!key_prefix.empty() && !key_prefix.ends_with('/'))
        key_prefix.push_back('/');
}

/// `<header>Name: value</header>` entries of a config section, in the same form the `<s3>` sections
/// accept them (`IO/S3Common.h`'s `getHTTPHeaders`, which the native backend cannot use because it
/// must build without the S3 library).
static HTTPHeaderEntries parseGCSHeaders(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    HTTPHeaderEntries headers;
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);
    for (const auto & key : keys)
    {
        if (!key.starts_with("header"))
            continue;

        const auto header = config.getString(config_prefix + "." + key);
        const auto delimiter = header.find(':');
        if (delimiter == String::npos)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Malformed header value in {}.{}", config_prefix, key);
        headers.emplace_back(header.substr(0, delimiter), header.substr(delimiter + 1));
    }
    return headers;
}

static bool hasGCSAccessHeaders(const Poco::Util::AbstractConfiguration & config, const String & config_prefix)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(config_prefix, keys);
    return std::any_of(keys.begin(), keys.end(), [](const auto & key) { return key.starts_with("access_header"); });
}

/// The protocol a proxy has to be resolved for: the scheme the client will actually speak, which is
/// the scheme of the endpoint override when there is one and `https` (the default GCS endpoint)
/// otherwise. It selects between the `<proxy><http>` and `<proxy><https>` sections, exactly as the
/// scheme of the S3 endpoint does for an S3 disk.
static ProxyConfiguration::Protocol gcsProxyProtocol(const String & endpoint_override)
{
    if (endpoint_override.empty())
        return ProxyConfiguration::Protocol::HTTPS;
    return ProxyConfiguration::protocolFromString(Poco::toLower(Poco::URI(endpoint_override).getScheme()));
}

static ProxyConfiguration::Protocol otherGCSProxyProtocol(ProxyConfiguration::Protocol protocol)
{
    return protocol == ProxyConfiguration::Protocol::HTTPS ? ProxyConfiguration::Protocol::HTTP : ProxyConfiguration::Protocol::HTTPS;
}

/// The REST endpoint the SDK actually sends the storage requests to. `CLOUD_STORAGE_EMULATOR_ENDPOINT`
/// (or its legacy name `CLOUD_STORAGE_TESTBENCH_ENDPOINT`) in the server's environment takes precedence
/// over any `RestEndpointOption`, an explicit endpoint override included (see `GetEmulator` and
/// `MakeOptions` in `google/cloud/storage/client_options.cc`), so the host filter and the choice of the
/// proxy have to look at the same value, or they would vet a destination the requests never go to.
String resolveGCSEndpoint(const String & endpoint_override)
{
    for (const char * name : {"CLOUD_STORAGE_EMULATOR_ENDPOINT", "CLOUD_STORAGE_TESTBENCH_ENDPOINT"})
    {
        if (const char * value = clickhouseGetEnv(name))
            return value;
    }
    if (!endpoint_override.empty())
        return endpoint_override;
    return String("https://") + DEFAULT_GCS_HOST;
}

/// The SDK derives its default endpoint from `GOOGLE_CLOUD_UNIVERSE_DOMAIN` in the server's environment as
/// well. That one does not take precedence over a `RestEndpointOption`, so `getGCSClient` always sets the
/// option to the value of `resolveGCSEndpoint`: the endpoint vetted by the host filter is then the one used.

std::function<Poco::Net::HTTPClientSession::ProxyConfig(const Poco::URI &)> makeGCSProxyConfigProvider(
    const std::shared_ptr<ProxyConfigurationResolver> & resolver)
{
    if (!resolver)
        return {};

    return [resolver](const Poco::URI &) { return proxyConfigurationToPocoProxyConfig(resolver->resolve()); };
}

bool isGCSDirectOnlyMetadataHost(const String & host, const String & gce_metadata_host)
{
    if (Poco::icompare(host, gce_metadata_host) == 0)
        return true;

    /// A metadata service on a link-local address (169.254.169.254 of GCE, EC2, Azure, ..., and the
    /// `fe80::/10` range) exists only on the instance's own link, so a proxy cannot reach it.
    Poco::Net::IPAddress address;
    if (!Poco::Net::IPAddress::tryParse(host, address))
        return false;
    if (address.isLinkLocal())
        return true;

    /// The IPv6 endpoint of the EC2 instance metadata service is a unique-local address, not a link-local one.
    Poco::Net::IPAddress aws_imds_ipv6;
    return Poco::Net::IPAddress::tryParse("fd00:ec2::254", aws_imds_ipv6) && address == aws_imds_ipv6;
}

std::function<Poco::Net::HTTPClientSession::ProxyConfig(const Poco::URI &)> makeGCSApplicationDefaultProxyConfigProvider(
    const std::shared_ptr<ProxyConfigurationResolver> & https_resolver,
    const std::shared_ptr<ProxyConfigurationResolver> & http_resolver,
    const String & gce_metadata_host)
{
    if (!https_resolver && !http_resolver)
        return {};

    return [https_resolver, http_resolver, gce_metadata_host](const Poco::URI & uri) -> Poco::Net::HTTPClientSession::ProxyConfig
    {
        if (isGCSDirectOnlyMetadataHost(uri.getHost(), gce_metadata_host))
            return {};

        /// The proxy of the scheme the request actually speaks, as for every other request: an AWS
        /// `external_account` file, for one, talks plain HTTP to the instance metadata service and HTTPS
        /// to the Google token endpoints.
        const auto & resolver = Poco::icompare(uri.getScheme(), "http") == 0 ? http_resolver : https_resolver;
        if (!resolver)
            return {};
        return proxyConfigurationToPocoProxyConfig(resolver->resolve());
    };
}

/// The other half of the proxy plumbing: a request that failed is reported back to the resolver that
/// handed the proxy out. `RemoteProxyConfigurationResolver` caches the proxy it fetched for the whole
/// TTL of its list, and this is what makes it drop that cache and ask again, so a proxy that went down
/// is failed over from rather than retried until the TTL expires. The transport speaks Poco's
/// `ProxyConfig`, so the fields `errorReport` matches the cached entry on -- protocol, host and port --
/// are translated back here.
std::function<void(const Poco::Net::HTTPClientSession::ProxyConfig &)> makeGCSProxyErrorReporter(
    const std::shared_ptr<ProxyConfigurationResolver> & resolver)
{
    if (!resolver)
        return {};

    return [resolver](const Poco::Net::HTTPClientSession::ProxyConfig & poco_proxy)
    {
        if (poco_proxy.host.empty())
            return;

        ProxyConfiguration proxy_configuration;
        proxy_configuration.host = poco_proxy.host;
        proxy_configuration.port = poco_proxy.port;
        /// Only the two protocols `proxyConfigurationToPocoProxyConfig` ever writes can identify a
        /// resolved proxy; anything else cannot match a cached entry, so there is nothing to invalidate.
        if (poco_proxy.protocol == "http")
            proxy_configuration.protocol = ProxyConfiguration::Protocol::HTTP;
        else if (poco_proxy.protocol == "https")
            proxy_configuration.protocol = ProxyConfiguration::Protocol::HTTPS;
        else
            return;

        resolver->errorReport(proxy_configuration);
    };
}

GCSObjectStorageSettings GCSObjectStorageSettings::loadFromConfig(
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix,
    const ContextPtr & context)
{
    GCSObjectStorageSettings result;

    const String endpoint = context->getMacros()->expand(config.getString(config_prefix + ".endpoint"));
    parseGCSEndpoint(endpoint, result.bucket, result.key_prefix, result.endpoint_override);

    if (config.has(config_prefix + ".endpoint_override"))
        result.endpoint_override = config.getString(config_prefix + ".endpoint_override");

    result.no_sign_request = config.getBool(config_prefix + ".no_sign_request", false);
    result.service_account_key = config.getString(config_prefix + ".service_account_key", "");
    result.service_account_key_file = config.getString(config_prefix + ".service_account_key_file", "");
    result.access_token = config.getString(config_prefix + ".access_token", "");
    result.google_adc_client_id = config.getString(config_prefix + ".google_adc_client_id", "");
    result.google_adc_client_secret = config.getString(config_prefix + ".google_adc_client_secret", "");
    result.google_adc_refresh_token = config.getString(config_prefix + ".google_adc_refresh_token", "");
    result.google_adc_token_uri = config.getString(config_prefix + ".google_adc_token_uri", "");

    if (!result.access_token.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The native GCS disk does not support `access_token` because a bearer token cannot be renewed for its long-lived client. "
            "Use `google_adc_*` refresh-token credentials, Application Default Credentials, or a service-account key instead");

    if (hasGCSAccessHeaders(config, config_prefix))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The native GCS disk does not support `access_header` because its credentials must be managed by the GCS client. "
            "Use Application Default Credentials or a service-account key instead");

    /// A disk section shares its key namespace with the `s3` disk type -- a dynamic
    /// `disk(object_storage_type = gcs, ...)` inherits the whole `s3` argument grammar -- so it can carry
    /// authentication that only the S3-compatibility path understands. The native client cannot use any of
    /// it, and accepting it silently would leave the disk authenticating as something the operator did not
    /// ask for (or writing unencrypted where they asked for SSE): the same trap as dropping
    /// `use_environment_credentials = 0` below. Name every such key and fail closed, as the SQL surface
    /// does in `StorageGCSConfiguration::createObjectStorage`.
    static constexpr std::array s3_only_auth_keys = {
        "access_key_id",
        "secret_access_key",
        "session_token",
        "role_arn",
        "role_session_name",
        "external_id",
        "http_client",
        "service_account",
        "metadata_service",
        "request_token_path",
        "server_side_encryption_customer_key_base64",
        "server_side_encryption_kms_key_id",
        "server_side_encryption_kms_encryption_context",
    };
    /// An empty value means "unset", as it does on the SQL surface -- and `forceAnonymousS3DiskConfig`
    /// writes an empty `http_client` into the resolved configuration of a disk it forces anonymous, whose
    /// backend can be a `gcs` one (`type = s3` next to `object_storage_type = gcs`, or a backend that an
    /// `include` selects). Only a value the operator actually set counts.
    for (const auto * s3_only_key : s3_only_auth_keys)
        if (!config.getString(config_prefix + "." + s3_only_key, "").empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The native GCS disk does not support `{}`, which only the S3-compatibility path understands. "
                "Use `service_account_key`, `google_adc_*` refresh-token credentials, Application Default Credentials "
                "or `no_sign_request` instead, or configure an `s3` disk to reach the bucket through the "
                "S3-compatibility API", s3_only_key);

    /// The storage class of an `s3` disk (`s3_storage_class_name`, or its alias `s3_storage_class`) is an S3
    /// storage class sent with every upload. The native client does not set one, so the disk would silently
    /// write in the bucket's default class instead of the requested tier.
    for (const auto * storage_class_key : {"s3_storage_class_name", "s3_storage_class"})
        if (!config.getString(config_prefix + "." + storage_class_key, "").empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The native GCS disk does not support `{}`: it uploads objects in the bucket's default storage class. "
                "Remove it, or configure an `s3` disk to reach the bucket through the S3-compatibility API",
                storage_class_key);

    /// `use_environment_credentials = 0` is part of the shared argument grammar a dynamic
    /// `disk(object_storage_type = gcs, ...)` inherits, and an operator may equally write it in a
    /// server-configured section. It means "do not resolve an ambient, server-managed identity",
    /// which on the native path is Application Default Credentials. Honour it as anonymous access
    /// rather than dropping it, so it cannot silently turn into "authenticate as the server".
    /// As on the S3 path, it only decides what happens in the *absence* of an explicit credential.
    if (config.has(config_prefix + ".use_environment_credentials")
        && !config.getBool(config_prefix + ".use_environment_credentials", true)
        && chooseGCSCredentialSource(result) == GCSCredentialSource::ApplicationDefault)
        result.no_sign_request = true;

    result.headers = parseGCSHeaders(config, config_prefix);
    result.connect_timeout_ms = config.getUInt64(config_prefix + ".connect_timeout_ms", DEFAULT_GCS_CONNECT_TIMEOUT_MS);
    result.request_timeout_ms = config.getUInt64(config_prefix + ".request_timeout_ms", DEFAULT_GCS_REQUEST_TIMEOUT_MS);
    result.max_connections = config.getUInt64(config_prefix + ".max_connections", DEFAULT_GCS_MAX_CONNECTIONS);
    result.retry_attempts = config.getUInt64(config_prefix + ".retry_attempts", DEFAULT_GCS_RETRY_ATTEMPTS);
    result.http_keep_alive_timeout
        = config.getUInt64(config_prefix + ".http_keep_alive_timeout", DEFAULT_GCS_KEEP_ALIVE_TIMEOUT);
    result.http_keep_alive_max_requests
        = config.getUInt64(config_prefix + ".http_keep_alive_max_requests", DEFAULT_GCS_KEEP_ALIVE_MAX_REQUESTS);

    /// The request-rate limits are read from the same keys an `s3` disk reads them from, with the same
    /// fallback to the query-level settings of the context that creates the disk, so moving a disk
    /// between the `s3` and `gcs` types keeps its limits.
    const auto & settings = context->getSettingsRef();
    auto get_optional = [&](const char * key) -> std::optional<UInt64>
    {
        const String path = config_prefix + "." + key;
        if (!config.has(path))
            return std::nullopt;
        return config.getUInt64(path);
    };
    resolveGCSRequestRateLimit(
        get_optional("s3_max_get_rps"), get_optional("s3_max_get_burst"),
        settings[Setting::s3_max_get_rps], settings[Setting::s3_max_get_burst],
        result.max_get_rps, result.max_get_burst);
    resolveGCSRequestRateLimit(
        get_optional("s3_max_put_rps"), get_optional("s3_max_put_burst"),
        settings[Setting::s3_max_put_rps], settings[Setting::s3_max_put_burst],
        result.max_put_rps, result.max_put_burst);

    /// The same lookup order an S3 disk uses (`S3Settings::loadFromConfigForObjectStorage`): the
    /// disk-local `<proxy>` section first, then the server-wide `<proxy>` configuration, then the
    /// `http_proxy` / `https_proxy` / `no_proxy` environment variables.
    const auto proxy_protocol = gcsProxyProtocol(resolveGCSEndpoint(result.endpoint_override));
    result.proxy_resolver = ProxyConfigurationResolverProvider::getFromOldSettingsFormat(
        proxy_protocol, config_prefix, config);
    /// The token endpoint is a second destination with its own scheme (Google's default one is `https`).
    const auto token_proxy_protocol = gcsProxyProtocol(result.google_adc_token_uri);
    result.token_proxy_resolver = token_proxy_protocol == proxy_protocol
        ? result.proxy_resolver
        : ProxyConfigurationResolverProvider::getFromOldSettingsFormat(token_proxy_protocol, config_prefix, config);
    /// A service-account key may name a `token_uri` of either scheme, so the disk-local proxy of the
    /// other scheme is resolved too.
    const auto other_token_proxy_protocol = otherGCSProxyProtocol(token_proxy_protocol);
    result.other_scheme_token_proxy_resolver = other_token_proxy_protocol == proxy_protocol
        ? result.proxy_resolver
        : ProxyConfigurationResolverProvider::getFromOldSettingsFormat(other_token_proxy_protocol, config_prefix, config);

    result.for_disk = true;
    result.read_only = config.getBool(config_prefix + ".readonly", false);
    /// The marker is written on the disk root, so a `locations.<name>` child takes it from there.
    const auto locations_pos = config_prefix.rfind(".locations.");
    const String disk_prefix = locations_pos == String::npos ? config_prefix : config_prefix.substr(0, locations_pos);
    result.server_credentials_allowed = config.getBool(disk_prefix + "._server_credentials_allowed", false);
    result.list_object_keys_size = config.getUInt64(config_prefix + ".list_object_keys_size", 1000);
    result.max_single_part_upload_size = config.getUInt64(
        config_prefix + ".max_single_part_upload_size", settings[Setting::s3_max_single_part_upload_size]);

    validateGCSRefreshTokenTriple(result);

    return result;
}

void resolveGCSRequestRateLimit(
    std::optional<UInt64> configured_rps, std::optional<UInt64> configured_burst,
    UInt64 setting_rps, UInt64 setting_burst,
    UInt64 & rps, UInt64 & burst)
{
    rps = configured_rps.value_or(setting_rps);
    if (!rps)
    {
        burst = 0;
        return;
    }
    if (configured_burst)
        burst = *configured_burst;
    else if (setting_burst)
        burst = setting_burst;
    else
        burst = Throttler::default_burst_seconds * rps;
}

bool GCSObjectStorageSettings::describesSameClientAs(const GCSObjectStorageSettings & other) const
{
    /// A service-account key *file* identifies the credentials only indirectly: `getGCSClient` reads
    /// its contents when it builds the client, so two snapshots naming the same path can still hold
    /// clients of two different service accounts if the key was rotated in place between the two
    /// client constructions. Refuse to treat them as interchangeable — the cost is that a
    /// cross-storage copy falls back to read + write instead of a server-side `RewriteObject`.
    if (!service_account_key_file.empty() || !other.service_account_key_file.empty())
        return false;

    /// Application Default Credentials are also read from external mutable state when the client is
    /// constructed. The same settings snapshot can therefore produce clients for different
    /// identities after that state changes. Keep cross-storage copies on the read + write path.
    if (chooseGCSCredentialSource(*this) == GCSCredentialSource::ApplicationDefault
        || chooseGCSCredentialSource(other) == GCSCredentialSource::ApplicationDefault)
        return false;

    /// The refresh-token triple, by contrast, *is* the identity: the access token minted from it varies
    /// over time but always belongs to the same authorized user, so two storages carrying the same
    /// triple (and the same token endpoint) genuinely share a client.
    if (google_adc_token_uri != other.google_adc_token_uri)
        return false;

    /// Exactly the fields consumed by `getGCSClient` to build the client: the endpoint, the
    /// credentials, and the transport knobs. `bucket` / `key_prefix` are intentionally excluded: two
    /// storages sharing a client may point at different buckets (that is precisely the cross-bucket
    /// rewrite case).
    return endpoint_override == other.endpoint_override
        && no_sign_request == other.no_sign_request
        && service_account_key == other.service_account_key
        && service_account_key_file == other.service_account_key_file
        && access_token == other.access_token
        && google_adc_client_id == other.google_adc_client_id
        && google_adc_client_secret == other.google_adc_client_secret
        && google_adc_refresh_token == other.google_adc_refresh_token
        && headers == other.headers
        && connect_timeout_ms == other.connect_timeout_ms
        && request_timeout_ms == other.request_timeout_ms
        && max_connections == other.max_connections
        && retry_attempts == other.retry_attempts
        && http_keep_alive_timeout == other.http_keep_alive_timeout
        && http_keep_alive_max_requests == other.http_keep_alive_max_requests
        && max_get_rps == other.max_get_rps
        && max_get_burst == other.max_get_burst
        && max_put_rps == other.max_put_rps
        && max_put_burst == other.max_put_burst
        /// Resolvers are compared by identity: two of them can hand out different proxies (and a
        /// remote one cannot be asked what it would answer without querying it), so only the very
        /// same resolver object is known to describe the same transport. The cost of the
        /// conservative answer is a copy that falls back to read + write.
        && proxy_resolver == other.proxy_resolver
        && token_proxy_resolver == other.token_proxy_resolver
        && other_scheme_token_proxy_resolver == other.other_scheme_token_proxy_resolver;
}

bool GCSObjectStorageSettings::hasChangesAffectingClient(const GCSObjectStorageSettings & other) const
{
    /// The fields consumed by `getGCSClient` to build the client, except the proxy resolvers.
    return endpoint_override != other.endpoint_override
        || no_sign_request != other.no_sign_request
        || service_account_key != other.service_account_key
        || service_account_key_file != other.service_account_key_file
        || access_token != other.access_token
        || google_adc_client_id != other.google_adc_client_id
        || google_adc_client_secret != other.google_adc_client_secret
        || google_adc_refresh_token != other.google_adc_refresh_token
        || google_adc_token_uri != other.google_adc_token_uri
        || headers != other.headers
        || connect_timeout_ms != other.connect_timeout_ms
        || request_timeout_ms != other.request_timeout_ms
        || max_connections != other.max_connections
        || retry_attempts != other.retry_attempts
        || http_keep_alive_timeout != other.http_keep_alive_timeout
        || http_keep_alive_max_requests != other.http_keep_alive_max_requests
        || max_get_rps != other.max_get_rps
        || max_get_burst != other.max_get_burst
        || max_put_rps != other.max_put_rps
        || max_put_burst != other.max_put_burst
        || for_disk != other.for_disk;
}

GCSCredentialSource chooseGCSCredentialSource(const GCSObjectStorageSettings & settings)
{
    if (settings.no_sign_request)
        return GCSCredentialSource::Anonymous;
    if (!settings.service_account_key.empty())
        return GCSCredentialSource::ServiceAccountKey;
    if (!settings.service_account_key_file.empty())
        return GCSCredentialSource::ServiceAccountKeyFile;
    if (!settings.access_token.empty())
        return GCSCredentialSource::AccessToken;
    if (!settings.google_adc_refresh_token.empty())
        return GCSCredentialSource::RefreshToken;
    return GCSCredentialSource::ApplicationDefault;
}

void checkGCSCredentialsAllowedInUserQuery(const GCSObjectStorageSettings & settings, const ContextPtr & context)
{
    /// Only the SQL surface (`gcs(...)` and the object storage table engine) reaches this check, and its
    /// credential carriers there are `NOSIGN` and the `google_adc_*` refresh-token triple:
    /// `StorageGCSConfiguration::createObjectStorage` rejects HMAC keys, `role_arn` and the metadata-service
    /// OAuth settings before it gets here, and a service-account key is a disk-only setting. Name only the
    /// fixes that surface actually has.
    if (chooseGCSCredentialSource(settings) == GCSCredentialSource::ApplicationDefault
        && context->shouldRestrictUserQueryS3Credentials())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Native GCS access from a user query may not use Application Default Credentials because they can "
            "resolve the server's identity. Use `NOSIGN` for a public bucket, supply your own `google_adc_*` "
            "refresh-token credentials, disable `use_native_gcs` to reach the bucket through the "
            "S3-compatibility API with your own HMAC keys, or enable `s3_allow_server_credentials_in_user_queries`");
}

void validateGCSRefreshTokenTriple(const GCSObjectStorageSettings & settings)
{
    const size_t configured_adc_fields = !settings.google_adc_client_id.empty()
        + !settings.google_adc_client_secret.empty()
        + !settings.google_adc_refresh_token.empty();
    if (configured_adc_fields != 0 && configured_adc_fields != 3)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The native GCS `google_adc_client_id`, `google_adc_client_secret`, and `google_adc_refresh_token` settings must be specified together");

    /// A token endpoint on its own selects nothing: without the triple there is no refresh token to
    /// exchange there, so accepting it would silently do nothing.
    if (!settings.google_adc_token_uri.empty() && settings.google_adc_refresh_token.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The native GCS `google_adc_token_uri` setting only applies together with the `google_adc_*` refresh-token credentials");
}

static String readFileToString(const String & path)
{
    ReadBufferFromFile in(path);
    String contents;
    readStringUntilEOF(contents, in);
    return contents;
}

std::shared_ptr<gc::Credentials> makeGCSCredentials(
    const GCSObjectStorageSettings & settings, const String & service_account_key, gc::Options token_request_options)
{
    switch (chooseGCSCredentialSource(settings))
    {
        case GCSCredentialSource::Anonymous:
            return gc::MakeInsecureCredentials();
        case GCSCredentialSource::ServiceAccountKey:
        case GCSCredentialSource::ServiceAccountKeyFile:
            return gc::MakeServiceAccountCredentials(service_account_key, std::move(token_request_options));
        case GCSCredentialSource::AccessToken:
        {
            const auto expiry = std::chrono::system_clock::now()
                + std::chrono::seconds(std::max<Int64>(settings.access_token_expires_in_seconds, 1));
            return gc::MakeAccessTokenCredentials(settings.access_token, expiry);
        }
        case GCSCredentialSource::RefreshToken:
            /// The refresh-token triple has no counterpart in the SDK's public credential factories, so
            /// it is carried to the transport as `ClickHouse::PocoRestAuthorizedUserOption` (see
            /// `getGCSClient`), which supersedes whatever is returned here. Return the anonymous
            /// credentials rather than the Application Default ones so that if the option were ever
            /// dropped, the requests would go out unsigned and be refused — rather than silently
            /// authenticating as the server's ambient Google identity.
            return gc::MakeInsecureCredentials();
        case GCSCredentialSource::ApplicationDefault:
            /// Application Default Credentials, the first of: the file that `GOOGLE_APPLICATION_CREDENTIALS`
            /// names, the credentials file of `gcloud` under `$HOME/.config/gcloud/` if the server can see
            /// that it exists, the GCE/GKE metadata server (Workload Identity). A server usually keeps the
            /// `HOME` of the user that started it and may not search that directory (`/root` in the
            /// official image): that is no file rather than an error, see `MaybeLoadCredsFromAdcPaths`
            /// in the SDK.
            /// A file of the type `impersonated_service_account` (`gcloud` writes one with
            /// `--impersonate-service-account`) is service account impersonation: the SDK exchanges a
            /// token of the `source_credentials` of the file in the IAM Credentials API for a short-lived
            /// token of the service account that the file names, through the `delegates` of the file if
            /// there are any, and asks for the next token before that one expires
            /// (see `LoadCredsFromString` in the SDK).
            return gc::MakeGoogleDefaultCredentials(std::move(token_request_options));
    }
    UNREACHABLE();
}

std::shared_ptr<gc::Credentials> makeGCSCredentials(const GCSObjectStorageSettings & settings)
{
    String service_account_key;
    const auto credential_source = chooseGCSCredentialSource(settings);
    if (credential_source == GCSCredentialSource::ServiceAccountKey)
        service_account_key = settings.service_account_key;
    else if (credential_source == GCSCredentialSource::ServiceAccountKeyFile)
        service_account_key = readFileToString(settings.service_account_key_file);
    return makeGCSCredentials(settings, service_account_key);
}

namespace
{

/// Registration of a session of the native transport in a connection group of `HTTPConnectionPools`.
class GCSSessionRegistration final : public ::ClickHouse::PocoRestSessionAccountingOption::Registration
{
public:
    explicit GCSSessionRegistration(std::unique_ptr<HTTPConnectionPools::ExternalConnection> connection_)
        : connection(std::move(connection_))
    {
    }

    void onConnected(Poco::Net::HTTPClientSession & session) override { connection->onConnected(session); }
    bool tryReserveIdle() override { return connection->tryReserveStored(); }
    void releaseIdle() noexcept override { connection->releaseStored(); }

private:
    std::unique_ptr<HTTPConnectionPools::ExternalConnection> connection;
};

/// The probe the transport's session pool consults before reusing an idle keep-alive session: a
/// session whose socket is not known to be idle (the peer closed it, or sent an unsolicited response)
/// is dropped instead of being handed to the next request.
::ClickHouse::PocoRestSessionStaleCheckOption::Type makeGCSSessionStaleCheck()
{
    return [](Poco::Net::HTTPClientSession & session) -> bool
    {
        try
        {
            return getSocketState(session.socket()) != SocketState::Idle;
        }
        catch (const Poco::Exception &)
        {
            return true;
        }
    };
}

}

std::unique_ptr<gcs::Client> getGCSClient(const GCSObjectStorageSettings & settings, const ContextPtr & context)
{
    /// Fail-closed validation of the actual network destination against `remote_url_allow_hosts`,
    /// mirroring what the S3, Azure and web object storage transports do before a user-configurable
    /// endpoint is used. Throws when a filter is configured and the host is not allowed.
    /// A `<s3_bucket>` entry grants one bucket at the endpoint, as for the S3-compatibility path
    /// (`S3::URI::checkRemoteHostFilter`), without granting the whole host.
    const String resolved_endpoint = resolveGCSEndpoint(settings.endpoint_override);
    const Poco::URI resolved_endpoint_uri(resolved_endpoint);
    if (settings.bucket.empty()
        || !context->getRemoteHostFilter().isBucketAllowed(resolved_endpoint_uri.getHost(), resolved_endpoint_uri.getPort(), settings.bucket))
        context->getRemoteHostFilter().checkURL(resolved_endpoint_uri);

    gc::Options options;

    /// The transport is the Poco-based one from `contrib/google-cloud-cpp-cmake/poco_rest_client.cc`:
    /// there, the stall timeouts are the send and receive timeouts of the request, which is what the
    /// S3-compatibility path means by `request_timeout_ms`. The upstream options are whole seconds, so
    /// round up to keep a sub-second timeout from becoming "no timeout".
    const auto request_timeout = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::milliseconds(settings.request_timeout_ms) + std::chrono::milliseconds(999));

    /// HTTPS requests use the client TLS context configured in `openSSL.client`, as the S3 transport does, so
    /// that its CA configuration (a private CA, `loadDefaultCAFile`), client certificate and key apply to the
    /// storage endpoint and to the token endpoints alike. It is looked up for every request, so a context
    /// replaced at runtime applies to the connections opened afterwards.
    const auto ssl_context_provider = [] { return Poco::Net::SSLManager::instance().defaultClientContext(); };
    options.set<::ClickHouse::PocoRestSslContextProviderOption>(ssl_context_provider);

    /// The proxy comes from the server configuration (or the disk), so it is exempt from `check_name_resolution`,
    /// as for the sessions of `HTTPConnectionPool`. The transport connects its sessions itself, so it resolves
    /// the proxy inside this scope. The target of a request through a proxy is resolved by the proxy, and it is
    /// checked against `remote_url_allow_hosts` before the request (`PocoRestUrlCheckOption`).
    const ::ClickHouse::PocoRestProxyConnectScopeOption::Type proxy_connect_scope = []
    {
        return std::static_pointer_cast<void>(std::make_shared<NameResolutionFilter::InternalScope>());
    };
    options.set<::ClickHouse::PocoRestProxyConnectScopeOption>(proxy_connect_scope);

    /// The transport keeps its own sessions rather than borrowing them from `HTTPConnectionPools`, so it
    /// registers each of them in the connection group the S3 client of the same surface would use --
    /// `DISK` for a disk, `STORAGE` for a table function or a table engine -- and the server-wide
    /// `disk_connections_*` / `storage_connections_*` limits (`hard_limit`, the limit on idle
    /// connections) and socket buffer sizes (`rcvbuf`, `sndbuf`) apply to them as well.
    /// The group is also part of the transport's session pool key, so a session pooled by a table function is never
    /// reused by a disk (or vice versa) without being registered in the disk's group.
    const auto connection_group = settings.for_disk ? HTTPConnectionGroupType::DISK : HTTPConnectionGroupType::STORAGE;
    const ::ClickHouse::PocoRestSessionAccountingOption::Type session_accounting{
        .group = settings.for_disk ? "DISK" : "STORAGE",
        .factory = [connection_group](
            Poco::Net::HTTPClientSession & session) -> std::unique_ptr<::ClickHouse::PocoRestSessionAccountingOption::Registration>
        {
            return std::make_unique<GCSSessionRegistration>(
                HTTPConnectionPools::instance().registerExternalConnection(connection_group, session));
        }};

    const auto credential_source = chooseGCSCredentialSource(settings);
    /// The SDK builds the REST clients of the token requests of Application Default Credentials and of
    /// a service-account key from the options handed to the credentials, not from the storage client's
    /// options below. So these options carry everything that has to apply to those requests as well:
    /// the TLS context, the connect timeout, the stall timeouts (rather than the transport's default of
    /// 120 seconds, so a stalled token endpoint cannot hold a query far beyond `request_timeout_ms`),
    /// the accounting in the connection group, so token exchanges are subject to the same connection
    /// limits and socket buffer sizes as the storage requests, and the staleness check of pooled sessions.
    gc::Options token_request_options;
    token_request_options.set<::ClickHouse::PocoRestSslContextProviderOption>(ssl_context_provider);
    token_request_options.set<::ClickHouse::PocoRestProxyConnectScopeOption>(proxy_connect_scope);
    token_request_options.set<::ClickHouse::PocoRestConnectTimeoutOption>(std::chrono::milliseconds(settings.connect_timeout_ms));
    token_request_options.set<gc::rest_internal::TransferStallTimeoutOption>(request_timeout);
    token_request_options.set<gc::rest_internal::DownloadStallTimeoutOption>(request_timeout);
    token_request_options.set<::ClickHouse::PocoRestSessionAccountingOption>(session_accounting);
    /// The token requests share the transport's session pool, so their sessions need the same staleness
    /// check before reuse as the storage requests' ones.
    token_request_options.set<::ClickHouse::PocoRestSessionStaleCheckOption>(makeGCSSessionStaleCheck());
    /// The key file is read once: the `token_uri` checks below and the credentials have to see the same
    /// contents, even if the file is rewritten in between.
    String service_account_key;
    if (credential_source == GCSCredentialSource::ServiceAccountKey)
        service_account_key = settings.service_account_key;
    else if (credential_source == GCSCredentialSource::ServiceAccountKeyFile)
        service_account_key = readFileToString(settings.service_account_key_file);
    if (credential_source == GCSCredentialSource::ServiceAccountKey || credential_source == GCSCredentialSource::ServiceAccountKeyFile)
    {
        /// A service-account key normally mints self-signed JWTs locally, but the SDK exchanges a signed
        /// assertion at the key's own `token_uri` instead in some cases (e.g. a key whose
        /// `private_key_id` is the P12 marker), and the key is a value the configuration supplies -- for a
        /// dynamic disk, the query does. So a `token_uri` other than Google's own endpoint is a second
        /// network destination the configuration picks, and it goes through the same filter as the
        /// storage endpoint, exactly as `google_adc_token_uri` does below. Its requests also get a proxy
        /// resolved for the scheme of the token endpoint, as the refresh-token exchange does. A key that
        /// does not parse is left for the SDK to report: it then makes no request at all.
        const auto key_info = gc::oauth2_internal::ParseServiceAccountCredentials(service_account_key, "service_account_key");
        if (key_info)
        {
            if (key_info->token_uri != gc::oauth2_internal::GoogleOAuthRefreshEndpoint())
                context->getRemoteHostFilter().checkURL(Poco::URI(key_info->token_uri));

            const auto token_proxy_protocol = gcsProxyProtocol(key_info->token_uri);
            /// The disk resolved its proxies for both schemes, so the disk-local `<proxy>` is honoured
            /// whichever scheme the key's `token_uri` has.
            auto token_proxy_resolver = token_proxy_protocol == gcsProxyProtocol(settings.google_adc_token_uri)
                ? settings.token_proxy_resolver
                : settings.other_scheme_token_proxy_resolver;
            if (!token_proxy_resolver)
                token_proxy_resolver = ProxyConfigurationResolverProvider::get(token_proxy_protocol, context->getConfigRefSlow());
            token_request_options.set<::ClickHouse::PocoRestProxyConfigProviderOption>(makeGCSProxyConfigProvider(token_proxy_resolver));
            token_request_options.set<::ClickHouse::PocoRestProxyErrorReportOption>(makeGCSProxyErrorReporter(token_proxy_resolver));
        }
    }
    else if (credential_source == GCSCredentialSource::ApplicationDefault)
    {
        /// The SDK builds the token REST client of an ADC file (`authorized_user`, `service_account`,
        /// `external_account`, `impersonated_service_account`) from these options, so without a proxy
        /// here a deployment whose external connections must go through the proxy could not obtain a
        /// token at all. Such a file can send requests of either scheme (an AWS `external_account` file
        /// asks the EC2 instance metadata service over plain HTTP before the Google token exchange over
        /// HTTPS), and to more than one service (an `impersonated_service_account` file asks the token
        /// endpoint of its source credentials and then the IAM Credentials API), so the proxy is chosen
        /// per request by its scheme, from the disk-local `<proxy>` of that scheme when the disk has
        /// one. Metadata services (the GCE/GKE metadata server, or a link-local one such as the EC2
        /// instance metadata service) are reached directly.
        const bool token_scheme_is_https = gcsProxyProtocol(settings.google_adc_token_uri) == ProxyConfiguration::Protocol::HTTPS;
        auto https_resolver = token_scheme_is_https ? settings.token_proxy_resolver : settings.other_scheme_token_proxy_resolver;
        auto http_resolver = token_scheme_is_https ? settings.other_scheme_token_proxy_resolver : settings.token_proxy_resolver;
        if (!https_resolver)
            https_resolver = ProxyConfigurationResolverProvider::get(ProxyConfiguration::Protocol::HTTPS, context->getConfigRefSlow());
        if (!http_resolver)
            http_resolver = ProxyConfigurationResolverProvider::get(ProxyConfiguration::Protocol::HTTP, context->getConfigRefSlow());
        token_request_options.set<::ClickHouse::PocoRestProxyConfigProviderOption>(
            makeGCSApplicationDefaultProxyConfigProvider(https_resolver, http_resolver, gc::internal::GceMetadataHostname()));
        /// A failure is reported to both resolvers: each one invalidates only a cached proxy it handed out itself.
        auto report_https = makeGCSProxyErrorReporter(https_resolver);
        auto report_http = http_resolver != https_resolver ? makeGCSProxyErrorReporter(http_resolver) : nullptr;
        token_request_options.set<::ClickHouse::PocoRestProxyErrorReportOption>(
            [report_https, report_http](const Poco::Net::HTTPClientSession::ProxyConfig & proxy)
            {
                if (report_https)
                    report_https(proxy);
                if (report_http)
                    report_http(proxy);
            });
    }

    options.set<gc::UnifiedCredentialsOption>(makeGCSCredentials(settings, service_account_key, std::move(token_request_options)));

    if (credential_source == GCSCredentialSource::RefreshToken)
    {
        /// Hand the triple itself to the transport, which builds the SDK's `AuthorizedUserCredentials`
        /// from it. That is what renews the access token, so a long-lived disk keeps working past the
        /// first token's expiry instead of minting one token for good.
        ::ClickHouse::PocoRestAuthorizedUserOption::Type authorized_user;
        authorized_user.client_id = settings.google_adc_client_id;
        authorized_user.client_secret = settings.google_adc_client_secret;
        authorized_user.refresh_token = settings.google_adc_refresh_token;
        authorized_user.token_uri = settings.google_adc_token_uri;
        /// The refresh token is POSTed to this endpoint, so an overridden one is a second network
        /// destination the configuration picks and it goes through the same filter as the storage
        /// endpoint above. Google's own endpoint is not filtered: it is the built-in default rather
        /// than a destination the configuration chose.
        if (!authorized_user.token_uri.empty())
            context->getRemoteHostFilter().checkURL(Poco::URI(authorized_user.token_uri));
        options.set<::ClickHouse::PocoRestAuthorizedUserOption>(std::move(authorized_user));

        /// The proxy is chosen by the scheme of the request, and the token endpoint may use another
        /// scheme than the storage endpoint, so its requests get a resolver of their own. Resolved as
        /// for the storage requests below: from the disk, else from the server-wide configuration.
        auto token_proxy_resolver = settings.token_proxy_resolver;
        if (!token_proxy_resolver)
            token_proxy_resolver = ProxyConfigurationResolverProvider::get(
                gcsProxyProtocol(settings.google_adc_token_uri), context->getConfigRefSlow());
        options.set<::ClickHouse::PocoRestTokenProxyConfigProviderOption>(makeGCSProxyConfigProvider(token_proxy_resolver));
        options.set<::ClickHouse::PocoRestTokenProxyErrorReportOption>(makeGCSProxyErrorReporter(token_proxy_resolver));
    }

    /// Set even without an override, so the SDK does not derive another default endpoint (see `resolveGCSEndpoint`).
    options.set<gcs::RestEndpointOption>(resolved_endpoint);

    if (!settings.headers.empty())
    {
        /// The server-wide `<http_forbid_headers>` filter applies to every header the client will
        /// send, whatever surface supplied it — `headers(...)` in a query, an endpoint `<header>` /
        /// `<access_header>` entry, or a disk `<header>` entry. The S3 transports validate their
        /// final header set before the client is built; do the same here so switching to the native
        /// backend cannot smuggle a forbidden header past the filter.
        auto headers = settings.headers;
        context->getHTTPHeaderFilter().checkHeaders(headers);

        gc::CustomHeadersOption::Type custom_headers;
        for (const auto & header : headers)
            custom_headers.emplace(header.name, header.value);
        options.set<gc::CustomHeadersOption>(std::move(custom_headers));
    }

    options.set<gc::rest_internal::TransferStallTimeoutOption>(request_timeout);
    options.set<gc::rest_internal::DownloadStallTimeoutOption>(request_timeout);
    options.set<::ClickHouse::PocoRestConnectTimeoutOption>(std::chrono::milliseconds(settings.connect_timeout_ms));

    /// `max_connections` of a `gcs` disk section bounds the per-endpoint session pool of the native
    /// transport.
    if (settings.max_connections)
        options.set<gc::rest_internal::ConnectionPoolSizeOption>(static_cast<std::size_t>(settings.max_connections));

    /// `http_keep_alive_timeout` / `http_keep_alive_max_requests` of the shared argument grammar. They
    /// are read from the same `<s3>` endpoint section and the same disk section the S3-compatibility
    /// path reads them from, so an operator who bounded the lifetime of a pooled connection -- because
    /// a load balancer in front of the endpoint closes long-lived connections, or to spread the
    /// requests over the backends behind it -- keeps that bound after switching `use_native_gcs` on
    /// instead of silently falling back to the transport's own defaults.
    options.set<::ClickHouse::PocoRestKeepAliveOption>(
        {std::chrono::seconds(settings.http_keep_alive_timeout),
         static_cast<std::size_t>(settings.http_keep_alive_max_requests)});

    /// Bound the SDK's retry loop. It sits above the per-request timeouts set just above and does not
    /// observe query cancellation, so its default -- `LimitedTimeRetryPolicy(15 minutes)` -- would let a
    /// transient failure keep a cancelled query or a disk operation retrying long after the caller gave
    /// up. A limited number of attempts with a capped exponential backoff keeps the worst case a small
    /// multiple of `request_timeout_ms`, which is what ClickHouse expects of remote I/O.
    options.set<gcs::RetryPolicyOption>(
        gcs::LimitedErrorCountRetryPolicy(static_cast<int>(settings.retry_attempts)).clone());
    options.set<gcs::BackoffPolicyOption>(
        gcs::ExponentialBackoffPolicy(std::chrono::milliseconds(100), std::chrono::seconds(5), 2.0).clone());

    options.set<::ClickHouse::PocoRestSessionAccountingOption>(session_accounting);

    /// Whether a pooled keep-alive session is still usable is decided by ClickHouse's own TLS-aware
    /// probe, the one `HTTPConnectionPool` uses: a session that is merely `connected()` may already
    /// carry an unsolicited response the peer queued before closing (a `408 Request Timeout`), or a
    /// `close_notify`, and reusing it would fail the next request spuriously or make it parse leftover
    /// bytes as its own response. The transport cannot call this itself -- it is a contrib translation
    /// unit that must not depend on the ClickHouse libraries -- so the probe is handed to it here.
    /// The client is configured with one endpoint, but the server can send it to others: the session URL
    /// of a resumable upload is the `Location` header of the response that started it, and the transport
    /// requests it verbatim. So every URL a storage request goes to is checked, not only the endpoint.
    /// The filter lives in the shared part of the context, for the lifetime of the server.
    /// A `<s3_bucket>` entry allows the requests to that bucket at that host and port, and nothing else:
    /// the client may be shared by storages of different buckets, so the bucket is taken from every URL
    /// rather than from the settings of the storage that built the client.
    const RemoteHostFilter * remote_host_filter = &context->getRemoteHostFilter();
    options.set<::ClickHouse::PocoRestUrlCheckOption>(
        [remote_host_filter, endpoint_path = resolved_endpoint_uri.getPath()](const std::string & url) -> std::string
        {
            const Poco::URI uri(url, /* enable_url_encoding */ false);
            if (isGCSRequestURLAllowed(*remote_host_filter, uri, endpoint_path))
                return {};
            return fmt::format("URL \"{}\" is not allowed in configuration file, see <remote_url_allow_hosts>", uri.getHost());
        });

    /// The IO scheduling of the current thread (`WriteBufferFromGCS` installs it with
    /// `CurrentThread::IOSchedulingScope`) is applied to the socket I/O of the requests, as for the
    /// sessions of `HTTPConnectionPool`.
    options.set<::ClickHouse::PocoRestSessionHooksOption>(
        [](Poco::Net::HTTPClientSession & session, const Poco::Net::HTTPRequest & request)
        {
            setIOSchedulingSessionHooks(session, request);
        });

    options.set<::ClickHouse::PocoRestSessionStaleCheckOption>(makeGCSSessionStaleCheck());

    /// A disk carries its own resolver (the disk section can override the server-wide proxy); the
    /// SQL surface does not, and resolves the server-wide configuration here, which is what an S3
    /// client built outside of a disk does too (`S3::ClientFactory::create`).
    auto proxy_resolver = settings.proxy_resolver;
    if (!proxy_resolver)
        proxy_resolver = ProxyConfigurationResolverProvider::get(
            gcsProxyProtocol(resolved_endpoint), context->getConfigRefSlow());
    options.set<::ClickHouse::PocoRestProxyConfigProviderOption>(makeGCSProxyConfigProvider(proxy_resolver));
    options.set<::ClickHouse::PocoRestProxyErrorReportOption>(makeGCSProxyErrorReporter(proxy_resolver));

    /// The request-rate throttlers, applied per HTTP request (every attempt of a retried one) and by
    /// method, exactly as `PocoHTTPClient` applies them to S3 requests: GET and HEAD consume the GET
    /// budget, PUT, POST and PATCH (uploads, rewrites) the PUT budget, and DELETE neither.
    if (settings.max_get_rps || settings.max_put_rps)
    {
        auto request_throttler = std::make_shared<HTTPRequestThrottler>();
        if (settings.max_get_rps)
        {
            request_throttler->get_throttler = std::make_shared<Throttler>(
                settings.max_get_rps,
                settings.max_get_burst,
                ProfileEvents::GCSGetRequestThrottlerCount,
                ProfileEvents::GCSGetRequestThrottlerSleepMicroseconds);
            request_throttler->get_blocked = ProfileEvents::GCSGetRequestThrottlerBlocked;
            if (settings.for_disk)
            {
                request_throttler->disk_get_amount = ProfileEvents::DiskGCSGetRequestThrottlerCount;
                request_throttler->disk_get_blocked = ProfileEvents::DiskGCSGetRequestThrottlerBlocked;
                request_throttler->disk_get_sleep_us = ProfileEvents::DiskGCSGetRequestThrottlerSleepMicroseconds;
            }
        }
        if (settings.max_put_rps)
        {
            request_throttler->put_throttler = std::make_shared<Throttler>(
                settings.max_put_rps,
                settings.max_put_burst,
                ProfileEvents::GCSPutRequestThrottlerCount,
                ProfileEvents::GCSPutRequestThrottlerSleepMicroseconds);
            request_throttler->put_blocked = ProfileEvents::GCSPutRequestThrottlerBlocked;
            if (settings.for_disk)
            {
                request_throttler->disk_put_amount = ProfileEvents::DiskGCSPutRequestThrottlerCount;
                request_throttler->disk_put_blocked = ProfileEvents::DiskGCSPutRequestThrottlerBlocked;
                request_throttler->disk_put_sleep_us = ProfileEvents::DiskGCSPutRequestThrottlerSleepMicroseconds;
            }
        }
        options.set<::ClickHouse::PocoRestRequestThrottleOption>(
            [request_throttler](const std::string & method)
            {
                if (method == "GET" || method == "HEAD")
                    request_throttler->throttleHTTPGet();
                else if (method == "PUT" || method == "POST" || method == "PATCH")
                    request_throttler->throttleHTTPPut();
            });
    }

    /// A listing is paged lazily inside `ListObjectsReader`, so the call site sees one call while the
    /// library issues one `objects.list` request per page. Count them where they are actually sent,
    /// so the counter means the same thing as the S3 and Azure per-request listing counters.
    options.set<::ClickHouse::PocoRestRequestObserverOption>(
        [for_disk = settings.for_disk](const std::string & method, const std::string & path_and_query)
        {
            if (isGCSListObjectsRequest(method, path_and_query))
            {
                ProfileEvents::increment(ProfileEvents::GCSListObjects);
                if (for_disk)
                    ProfileEvents::increment(ProfileEvents::DiskGCSListObjects);
            }
        });

    return std::make_unique<gcs::Client>(std::move(options));
}

ObjectStorageKeyGeneratorPtr getGCSKeyGenerator(
    const String & key_prefix,
    const Poco::Util::AbstractConfiguration & config,
    const String & config_prefix)
{
    String object_key_compatibility_prefix = config.getString(config_prefix + ".key_compatibility_prefix", String());
    String object_key_template = config.getString(config_prefix + ".key_template", String());

    Macros::MacroExpansionInfo info;
    info.ignore_unknown = true;
    info.expand_special_macros_only = true;
    info.replica = Context::getGlobalContextInstance()->getMacros()->tryGetValue("replica");
    object_key_compatibility_prefix = Context::getGlobalContextInstance()->getMacros()->expand(object_key_compatibility_prefix, info);
    info.level = 0;
    object_key_template = Context::getGlobalContextInstance()->getMacros()->expand(object_key_template, info);

    if (object_key_template.empty())
    {
        if (!object_key_compatibility_prefix.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Wrong configuration in {}. "
                            "Setting 'key_compatibility_prefix' can be defined only with setting 'key_template'.",
                            config_prefix);

        return createObjectStorageKeyGeneratorByPrefix(key_prefix);
    }

    if (!key_prefix.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Wrong configuration in {}. "
                        "Object-key prefix is forbidden with setting 'key_template', use 'key_compatibility_prefix' instead. "
                        "Prefix: '{}'.",
                        config_prefix, key_prefix);

    return createObjectStorageKeyGeneratorByTemplate(object_key_template);
}

}

#endif
