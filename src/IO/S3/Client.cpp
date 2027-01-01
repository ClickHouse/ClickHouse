#include <IO/S3/Client.h>

#if USE_AWS_S3

#include <algorithm>
#include <random>
#include <utility>

#include <Poco/Exception.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetException.h>
#include <Poco/String.h>
#include <Poco/URI.h>

#include <Common/Base64.h>
#include <Common/Crypto/OpenSSLInitializer.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/MD5.h>
#include <Common/ProxyConfigurationResolverProvider.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>

#include <Core/LogsLevel.h>
#include <Core/Settings.h>

#include <IO/AWS/HTTP.h>
#include <IO/AWS/ServiceClient.h>
#include <IO/Expect404ResponseScope.h>
#include <IO/ReadBuffer.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/Requests.h>
#include <IO/S3Common.h>
#include <IO/S3Defines.h>
#include <IO/S3NoSlowDownRetryScope.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>

#include <base/sleep.h>


namespace ProfileEvents
{
    extern const Event S3WriteRequestsErrors;
    extern const Event S3WriteRequestAttempts;
    extern const Event S3WriteRequestRetryableErrors;

    extern const Event S3ReadRequestsErrors;
    extern const Event S3ReadRequestAttempts;
    extern const Event S3ReadRequestRetryableErrors;

    extern const Event DiskS3WriteRequestsErrors;
    extern const Event DiskS3WriteRequestAttempts;
    extern const Event DiskS3WriteRequestRetryableErrors;

    extern const Event DiskS3ReadRequestsErrors;
    extern const Event DiskS3ReadRequestAttempts;
    extern const Event DiskS3ReadRequestRetryableErrors;

    extern const Event S3Clients;
    extern const Event TinyS3Clients;

    extern const Event S3HeadObject;
    extern const Event DiskS3HeadObject;
}

namespace CurrentMetrics
{
    extern const Metric DiskS3NoSuchKeyErrors;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool s3_use_adaptive_timeouts;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TOO_MANY_REDIRECTS;
}

namespace FailPoints
{
    extern const char s3_send_request_throw_expired_token[];
}

namespace S3
{

static constexpr size_t MAX_CACHES_BY_ENDPOINT_AND_BUCKET = 10000;

namespace
{

/// An error with a code that the client does not know is not retryable by itself, whatever the HTTP status is,
/// and S3-compatible storages send codes of their own (e.g. `GetQosTokenException` with 503).
bool isRetryableError(const AWS::Error & error)
{
    return error.retryable || (error.type == AWS::ErrorType::UNKNOWN && AWS::isRetryableHTTPStatus(error.http_status));
}

}

Client::RetryStrategy::RetryStrategy(const PocoHTTPClientConfiguration::RetryStrategy & config_)
    : config(config_)
    , log(getLogger("S3ClientRetryStrategy"))
{
    chassert(config.max_delay_ms <= (1.0 + config.jitter_factor) * config.initial_delay_ms * (1ul << 31l));
    chassert(config.jitter_factor >= 0 && config.jitter_factor <= 1);
}

bool Client::RetryStrategy::shouldRetry(const AWS::Error & error, size_t attempted_retries) const
{
    if (error.http_status == Poco::Net::HTTPResponse::HTTP_MOVED_PERMANENTLY)
        return false;

    if (S3NoSlowDownRetryScope::isActive() && isSlowDownError(error.type, error.http_status))
        return false;

    if (attempted_retries >= config.max_retries)
        return false;

    if (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled())
        return false;

    /// It does not make sense to retry when GCS suggest to use Rewrite
    if (useGCSRewrite(error))
        return false;

    return isRetryableError(error);
}

bool Client::RetryStrategy::useGCSRewrite(const AWS::Error & error)
{
    return error.http_status == Poco::Net::HTTPResponse::HTTP_GATEWAY_TIMEOUT
        && error.code == "InternalError"
        && error.message.contains("use the Rewrite method in the JSON API");
}

std::chrono::milliseconds Client::RetryStrategy::getDelayBeforeNextRetry(const AWS::Error &, size_t attempted_retries) const
{
    uint64_t backoff_limited_pow = 1ul << std::min<size_t>(attempted_retries, 31);

    uint64_t res = 0;
    if (config.jitter_factor > 0)
    {
        auto dist = std::uniform_real_distribution<double>(1.0, 1.0 + config.jitter_factor);
        double jitter = dist(thread_local_rng);
        res = static_cast<std::uint64_t>(
            std::min(jitter * static_cast<double>(config.initial_delay_ms) * static_cast<double>(backoff_limited_pow), static_cast<double>(config.max_delay_ms)));
    }
    else
        res = std::min<uint64_t>(config.initial_delay_ms * backoff_limited_pow, config.max_delay_ms);

    LOG_TEST(log, "Next retry in {} ms", res);
    return std::chrono::milliseconds(res);
}

size_t Client::RetryStrategy::getMaxAttempts() const
{
    return config.max_retries + 1;
}

/// Where a request goes and how it is signed: what the rules of S3 for the endpoint, the bucket and the region give.
struct Client::RequestTarget
{
    String scheme;
    /// An IPv6 address is in square brackets.
    String host;
    /// Zero means the default port of the scheme.
    UInt16 port = 0;
    /// The segments of the path in front of the key, not encoded: the path of the endpoint,
    /// and the bucket if it is addressed by the path and not by the name of the host.
    VectorWithMemoryTracking<String> path_segments;
    /// Whether the path of a request without a key ends with a slash.
    bool path_has_trailing_slash = false;

    AWS::SigningParameters signing;
    /// The request is signed with the credentials of a session of S3 Express One Zone.
    bool s3express_session = false;

    [[nodiscard]] String getAuthority() const { return port ? host + ":" + std::to_string(port) : host; }

    /// Without the key.
    [[nodiscard]] String getURL() const
    {
        String url = scheme + "://" + getAuthority();
        for (const auto & segment : path_segments)
        {
            url += '/';
            url += AWS::encodeURIComponent(segment);
        }
        if (path_segments.empty() || path_has_trailing_slash)
            url += '/';
        return url;
    }
};

namespace
{

/// The retries of a client: when the retries are coordinated across the threads,
/// the loop of a single request gives way to that coordination. A budget of no retries stays one of no retries.
AWS::RetryStrategyPtr makeRetryStrategy(const PocoHTTPClientConfiguration & client_configuration)
{
    auto config = client_configuration.retry_strategy;
    if (client_configuration.s3_slow_all_threads_after_retryable_error)
        config.max_retries = std::min<decltype(config.max_retries)>(config.max_retries, 1);
    return std::make_shared<Client::RetryStrategy>(config);
}

std::shared_ptr<PocoHTTPClient> makeHTTPClient(const PocoHTTPClientConfiguration & client_configuration)
{
    if (Poco::toLower(client_configuration.http_client) == "gcp_oauth")
        return std::make_shared<PocoHTTPClientGCPOAuth>(client_configuration);
    return std::make_shared<PocoHTTPClient>(client_configuration);
}

String withScheme(const String & endpoint, const String & default_scheme)
{
    if (endpoint.starts_with("http://") || endpoint.starts_with("https://"))
        return endpoint;
    return default_scheme + "://" + endpoint;
}

void addAdditionalAMZHeadersToCanonicalHeadersList(Request & request, const NormalizedHTTPHeaderEntries & extra_headers)
{
    for (const auto & header : extra_headers)
    {
        if (header.name.starts_with("x-amz-"))
            request.setAdditionalHeader(header.name, String(std::string_view(header.value)));
    }
}

template <bool IsReadMethod>
void incrementProfileEvents(ProfileEvents::Event read_event, ProfileEvents::Event write_event)
{
    if constexpr (IsReadMethod)
        ProfileEvents::increment(read_event);
    else
        ProfileEvents::increment(write_event);
}

ProviderType deduceProviderType(std::string_view url)
{
    if (url.contains(".amazonaws.com"))
        return ProviderType::AWS;

    if (url.contains("storage.googleapis.com"))
        return ProviderType::GCS;

    return ProviderType::UNKNOWN;
}

std::optional<S3::URI> getRegionalURIForGlobalEndpoint(
    std::string_view initial_endpoint, std::string_view bucket, std::string_view region, bool use_virtual_addressing)
{
    if (region.empty() || !std::ranges::all_of(region, [](char c) { return isLowerAlphaASCII(c) || isNumericASCII(c) || c == '-'; }))
        return std::nullopt;

    Poco::URI endpoint{std::string(initial_endpoint)};
    if (endpoint.getHost() != "s3.amazonaws.com")
        return std::nullopt;
    endpoint.setHost(fmt::format("s3.{}.amazonaws.com", region));

    S3::URI result;
    result.endpoint = S3::URI::makeEndpoint(endpoint);
    result.bucket = bucket;
    result.is_virtual_hosted_style = use_virtual_addressing;
    result.uri = endpoint;
    if (use_virtual_addressing)
        result.uri.setHost(fmt::format("{}.{}", bucket, endpoint.getHost()));
    else
        result.uri.setPath(fmt::format("/{}", bucket));
    return result;
}

/// The functions below are the conditions of the endpoint rules of S3, which every AWS SDK applies the same way.

/// A label of a host name: letters, digits and hyphens, begins with a letter or a digit.
bool isValidHostLabel(std::string_view label)
{
    if (label.empty() || label.size() > 63 || !isAlphaNumericASCII(label[0]))
        return false;
    return std::ranges::all_of(label, [](char c) { return isAlphaNumericASCII(c) || c == '-'; });
}

bool isIPv4Address(std::string_view host)
{
    size_t parts = 0;
    while (true)
    {
        size_t dot = host.find('.');
        std::string_view part = host.substr(0, dot);
        if (part.empty() || part.size() > 3 || !std::ranges::all_of(part, isNumericASCII))
            return false;
        UInt32 value = 0;
        for (char c : part)
            value = value * 10 + (c - '0');
        if (value > 255)
            return false;
        ++parts;
        if (dot == std::string_view::npos)
            break;
        host.remove_prefix(dot + 1);
    }
    return parts == 4;
}

/// Whether a bucket can be addressed as `bucket.endpoint`: its name has to be a part of a host name then.
/// A name with dots is not accepted over TLS, because the wildcard certificate of the endpoint does not match it.
bool isVirtualHostableBucket(std::string_view bucket, bool allow_dots)
{
    if (bucket.size() < 3 || bucket.size() > 63)
        return false;
    if (std::ranges::any_of(bucket, isUpperAlphaASCII))
        return false;
    if (!allow_dots)
        return isValidHostLabel(bucket);

    if (isIPv4Address(bucket))
        return false;
    while (true)
    {
        size_t dot = bucket.find('.');
        if (!isValidHostLabel(bucket.substr(0, dot)))
            return false;
        if (dot == std::string_view::npos)
            return true;
        bucket.remove_prefix(dot + 1);
    }
}

/// A directory bucket of S3 Express One Zone, or an access point of one. Its name tells that: `name--zone--x-s3`.
bool isS3ExpressBucketName(std::string_view bucket)
{
    return bucket.ends_with("--x-s3") || bucket.ends_with("--xa-s3");
}

/// The zone from the name of a directory bucket: `usw2-az1` of `name--usw2-az1--x-s3`.
std::optional<String> getS3ExpressZone(std::string_view bucket)
{
    size_t suffix = bucket.rfind("--");
    if (suffix == std::string_view::npos || suffix == 0)
        return {};
    size_t zone = bucket.rfind("--", suffix - 1);
    if (zone == std::string_view::npos || zone + 2 >= suffix)
        return {};
    return String(bucket.substr(zone + 2, suffix - zone - 2));
}

void appendPathSegments(VectorWithMemoryTracking<String> & segments, std::string_view path)
{
    while (!path.empty())
    {
        size_t slash = path.find('/');
        if (slash != 0)
            segments.emplace_back(path.substr(0, slash));
        if (slash == std::string_view::npos)
            break;
        path.remove_prefix(slash + 1);
    }
}

struct EndpointURL
{
    String scheme;
    String host;
    UInt16 port = 0;
    VectorWithMemoryTracking<String> path_segments;
    bool path_has_trailing_slash = false;
    bool is_ip = false;
};

EndpointURL parseEndpointURL(const String & endpoint, const String & default_scheme)
{
    Poco::URI uri(withScheme(endpoint, default_scheme));

    EndpointURL res;
    res.scheme = uri.getScheme();
    res.host = uri.getHost();
    const bool is_ipv6 = res.host.contains(':');
    if (is_ipv6)
        res.host = "[" + res.host + "]";
    res.is_ip = is_ipv6 || isIPv4Address(res.host);

    const UInt16 default_port = res.scheme == "https" ? 443 : 80;
    res.port = uri.getPort() == default_port ? 0 : uri.getPort();

    const String & path = uri.getPath();
    appendPathSegments(res.path_segments, path);
    res.path_has_trailing_slash = !res.path_segments.empty() && path.ends_with('/');
    return res;
}

/// The endpoint that S3 tells to send the request to instead: in the `Location` header of a redirect,
/// or in the document of the error. Only the host is taken from it, as the AWS SDK did: the request goes on
/// with the scheme and the port of the endpoint of the client. The endpoints of S3 are named by their hosts,
/// and a response must not be able to change the scheme of a request.
String extractEndpoint(const Error & error)
{
    if (auto it = error.headers.find("location"); it != error.headers.end())
        return AWS::getHostOfURL(it->second);
    return AWS::getHostOfURL(error.getDetail("Endpoint"));
}

String findRegionInError(const Error & error)
{
    if (auto it = error.headers.find("x-amz-bucket-region"); it != error.headers.end())
        return it->second;

    if (const auto & region = error.getDetail("Region"); !region.empty())
        return region;

    /// The last resort: the region in the name of the host of the redirect.
    /// `bucket.s3.region.amazonaws.com`, `bucket.s3-region.amazonaws.com`, or `s3.region.amazonaws.com/bucket`.
    if (auto it = error.headers.find("location"); it != error.headers.end())
    {
        String host = AWS::getHostOfURL(it->second);
        size_t pos = host.find(".amazonaws.com");
        if (pos == 0 || pos == String::npos)
            return {};
        size_t end = pos;
        while (pos > 0 && host[pos - 1] != '.')
            --pos;
        std::string_view region = std::string_view(host).substr(pos, end - pos);
        /// The global endpoint, `bucket.s3.amazonaws.com`, has no region in its name.
        if (region == "s3")
            return {};
        if (region.starts_with("s3-"))
            region.remove_prefix(3);
        if (region.starts_with("fips-"))
            region.remove_prefix(5);
        return String(region);
    }

    return {};
}

/// The region of the bucket if the response of S3 tells it.
/// It goes to the signature and to the name of a host, so only a name that can be a region is taken from a response.
String extractRegion(const Error & error)
{
    String region = findRegionInError(error);
    if (!isValidHostLabel(region))
        return {};
    return region;
}

Error makeEndpointResolutionError(String message)
{
    return Error(ErrorType::ENDPOINT_RESOLUTION_FAILURE, "ENDPOINT_RESOLUTION_FAILURE", std::move(message), /*retryable*/ false);
}

template <typename RequestType>
const String * getKeyOfRequest(const RequestType & request)
{
    if constexpr (requires { request.key; })
        return &request.key;
    else
        return nullptr;
}

/// The requests that S3 does not take without a digest of the body.
template <typename RequestType>
constexpr bool is_body_checksum_required = std::is_same_v<RequestType, PutObjectTaggingRequest> || std::is_same_v<RequestType, DeleteObjectsRequest>;

/// The requests to a directory bucket of S3 Express One Zone that are signed with the credentials of the client instead of
/// the credentials of a session: the one that creates a session, and the copies, which S3 does not accept with a session
/// (the AWS SDK set `DisableS3ExpressSessionAuth` for them). See https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
/// `HeadBucket` of a directory bucket also takes only the credentials of the client, see https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html
template <typename RequestType>
constexpr bool is_signed_without_s3express_session = std::is_same_v<RequestType, CreateSessionRequest>
    || std::is_same_v<RequestType, CopyObjectRequest> || std::is_same_v<RequestType, UploadPartCopyRequest>
    || std::is_same_v<RequestType, HeadBucketRequest>;

}

std::unique_ptr<Client> Client::create(
    size_t max_redirects_,
    ServerSideEncryptionKMSConfig sse_kms_config_,
    const AWS::CredentialsProviderPtr & credentials_provider,
    const PocoHTTPClientConfiguration & client_configuration,
    const ClientSettings & client_settings,
    const std::shared_ptr<ClientCache> & shared_cache,
    StorageCredentialsProviderPtr storage_credentials_provider)
{
    return std::unique_ptr<Client>(new Client(
        max_redirects_, std::move(sse_kms_config_), credentials_provider, client_configuration, client_settings, shared_cache,
        std::move(storage_credentials_provider)));
}

std::unique_ptr<Client> Client::clone() const
{
    return cloneWithConfigurationOverride(this->client_configuration);
}

std::unique_ptr<Client> Client::cloneWithConfigurationOverride(const PocoHTTPClientConfiguration & client_configuration_override) const
{
    /// The new client makes its retry strategy and its HTTP client from the configuration it is given.
    auto config = client_configuration_override;
    config.validateRetryStrategy();
    return std::unique_ptr<Client>(new Client(*this, config));
}

Client::Client(
    size_t max_redirects_,
    ServerSideEncryptionKMSConfig sse_kms_config_,
    const AWS::CredentialsProviderPtr & credentials_provider_,
    const PocoHTTPClientConfiguration & client_configuration_,
    const ClientSettings & client_settings_,
    const std::shared_ptr<ClientCache> & shared_cache,
    StorageCredentialsProviderPtr storage_credentials_provider_)
    : credentials_provider(credentials_provider_)
    , storage_credentials_provider(std::move(storage_credentials_provider_))
    , client_configuration(client_configuration_)
    , client_settings(client_settings_)
    , http_client(makeHTTPClient(client_configuration))
    , retry_strategy(makeRetryStrategy(client_configuration))
    , explicit_region(client_configuration.region)
    , max_redirects(max_redirects_)
    , sse_kms_config(std::move(sse_kms_config_))
    , log(getLogger("S3Client"))
{
    obtainCredentialsOnCreation();

    if (!client_configuration.endpoint_override.empty())
        initial_endpoint = withScheme(client_configuration.endpoint_override, client_configuration.scheme);

    provider_type = deduceProviderType(initial_endpoint);
    LOG_TRACE(log, "Provider type: {}", toString(provider_type));
    LOG_TRACE(log, "Client configured with s3_retry_attempts: {}", client_configuration.retry_strategy.max_retries);
    if (provider_type == ProviderType::GCS)
    {
        /// GCS can operate in 2 modes for header and query params names:
        /// - with both x-amz and x-goog prefixes allowed (but cannot mix different prefixes in same request)
        /// - only with x-goog prefix
        /// first mode is allowed only with HMAC (or unsigned requests) so when we
        /// find credential keys we can simply behave as the underlying storage is S3
        /// otherwise, we need to be aware we are making requests to GCS
        /// and replace all headers with a valid prefix when needed
        if (credentials_provider)
        {
            auto credentials = credentials_provider->getCredentials();
            if (credentials.isEmpty())
                api_mode = ApiMode::GCS;
        }
    }

    LOG_TRACE(log, "API mode of the S3 client: {}", toString(api_mode));

    logConfiguration();

    detect_region = provider_type == ProviderType::AWS && explicit_region == AWS_GLOBAL_REGION;

    if (shared_cache)
        cache = shared_cache;
    else
        cache = std::make_shared<ClientCache>();
    ClientCacheRegistry::instance().registerClient(cache);

    ProfileEvents::increment(ProfileEvents::S3Clients);
}

Client::Client(
    const Client & other, const PocoHTTPClientConfiguration & client_configuration_)
    : initial_endpoint(other.initial_endpoint)
    , credentials_provider(other.credentials_provider)
    , storage_credentials_provider(other.storage_credentials_provider)
    , client_configuration(client_configuration_)
    , client_settings(other.client_settings)
    , http_client(makeHTTPClient(client_configuration))
    , retry_strategy(makeRetryStrategy(client_configuration))
    , explicit_region(other.explicit_region)
    , detect_region(other.detect_region)
    , provider_type(other.provider_type)
    , api_mode(other.api_mode)
    , max_redirects(other.max_redirects)
    , clock_skew_ms(other.clock_skew_ms.load(std::memory_order_relaxed))
    , sse_kms_config(other.sse_kms_config)
    , log(getLogger("S3Client"))
{
    obtainCredentialsOnCreation();

    cache = other.cache;
    ClientCacheRegistry::instance().registerClient(cache);

    logConfiguration();

    ProfileEvents::increment(ProfileEvents::TinyS3Clients);
}

void Client::obtainCredentialsOnCreation() const
{
    if (credentials_provider)
        [[maybe_unused]] const auto credentials = credentials_provider->getCredentials();
}


Client::~Client()
{
    try
    {
        ClientCacheRegistry::instance().unregisterClient(cache.get());
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

AWS::Credentials Client::getCredentials() const
{
    return credentials_provider ? credentials_provider->getCredentials() : AWS::Credentials{};
}

void Client::enableRequestProcessing() const
{
    http_client->enableRequestProcessing();
}

void Client::disableRequestProcessing() const
{
    http_client->disableRequestProcessing();
}

bool Client::checkIfCredentialsChanged(const Error & error) const
{
    return error.code == "AuthenticationRequired" || error.code == "ExpiredToken";
}

UInt64 Client::getStorageCredentialsGeneration() const
{
    return storage_credentials_provider ? storage_credentials_provider->getGeneration() : 0;
}

bool Client::refreshCredentialsIfRejected(const Error & error, UInt64 generation) const
{
    if (!storage_credentials_provider || !isCredentialsRejectedError(error))
        return false;

    LOG_INFO(log, "S3 rejected the credentials (HTTP status {}, error '{}'), refreshing them",
        error.http_status, error.code);
    return storage_credentials_provider->refreshRejected(generation);
}

std::optional<String> Client::getCredentialsIdentityForCacheKey() const
{
    /// A client with its own HTTP client (`gcp_oauth`) authenticates requests outside of the AWS credentials
    /// (with a bearer token), so the identity is not known.
    if (!client_configuration.http_client.empty())
        return std::nullopt;

    SipHash hash;
    auto update = [&](std::string_view value)
    {
        hash.update(value);
        hash.update('\0');
    };

    /// Anonymous credentials (`NOSIGN`) are empty, and all such readers share the same identity, unless they
    /// authenticate with headers (`Authorization`, or a key of `SSE-C`), which are also part of the identity.
    const auto credentials = getCredentials();
    update(credentials.access_key_id);
    update(credentials.secret_access_key);
    update(credentials.session_token);
    for (const auto & header : client_configuration.extra_headers)
    {
        update(header.name);
        update(header.value);
    }

    /// It is sent as an `Authorization` header too, but it is not in `extra_headers`.
    if (client_configuration.bearer_token_provider)
    {
        const auto token = std::get<BearerToken>(client_configuration.bearer_token_provider->get().value);
        /// An empty token does not authenticate, so it must not give one identity to all such readers.
        if (token.empty())
            return std::nullopt;
        update("Authorization");
        update("Bearer");
        update(token.token);
    }

    return DB::toString(hash.get128());
}

bool Client::checkIfWrongRegionDefined(std::string_view bucket, const Error & error, String & region) const
{
    if (detect_region)
        return false;

    if (error.http_status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST && error.code == "AuthorizationHeaderMalformed")
    {
        region = extractRegion(error);

        if (region.empty())
            region = getRegionForBucket(bucket, /*force_detect*/ true);

        chassert(!explicit_region.empty());
        if (region == explicit_region)
            return false;

        insertRegionOverride(bucket, region);
        return true;
    }

    return false;
}

void Client::insertRegionOverride(std::string_view bucket, std::string_view region) const
{
    std::lock_guard lock(cache->region_cache_mutex);
    auto [it, inserted] = cache->region_for_bucket_cache.insert_or_assign(String(bucket), String(region));
    if (inserted)
        LOG_INFO(log, "Detected different region ('{}') for bucket {} than the one defined ('{}')", region, bucket, explicit_region);
}

template <typename RequestType>
void Client::setKMSHeaders(RequestType & request) const
{
    // Don't do anything unless a key ID was specified
    if (sse_kms_config.key_id)
    {
        request.server_side_encryption = "aws:kms";
        // If the key ID was specified but is empty, treat it as using the AWS managed key and omit the header
        if (!sse_kms_config.key_id->empty())
            request.sse_kms_key_id = *sse_kms_config.key_id;
        if (sse_kms_config.encryption_context)
            request.sse_kms_encryption_context = *sse_kms_config.encryption_context;
        if (sse_kms_config.bucket_key_enabled)
            request.bucket_key_enabled = *sse_kms_config.bucket_key_enabled;
    }
}

// Explicitly instantiate this method only for the request types that support KMS headers
template void Client::setKMSHeaders<CreateMultipartUploadRequest>(CreateMultipartUploadRequest & request) const;
template void Client::setKMSHeaders<CopyObjectRequest>(CopyObjectRequest & request) const;
template void Client::setKMSHeaders<PutObjectRequest>(PutObjectRequest & request) const;


Outcome<Client::RequestTarget> Client::resolveRequestTarget(
    const String & bucket, const String & region_override, const S3::URI * uri_override, bool without_s3express_session) const
{
    const String & region = region_override.empty() ? explicit_region : region_override;
    const String & endpoint = uri_override ? uri_override->endpoint : initial_endpoint;
    const bool force_path_style = uri_override ? !uri_override->is_virtual_hosted_style : !client_settings.use_virtual_addressing;
    const bool has_custom_endpoint = !endpoint.empty();

    RequestTarget target;
    /// S3 verifies the signature against the path as it is sent, and requires the hash of the payload in a header.
    target.signing.double_encode_path = false;
    target.signing.sign_payload = true;
    target.signing.add_content_sha256_header = true;

    EndpointURL url;
    if (has_custom_endpoint)
        url = parseEndpointURL(endpoint, client_configuration.scheme);

    /// The FIPS variant of a region (`fips-us-east-1` or `us-east-1-fips`) selects the FIPS endpoint,
    /// but the requests are signed for the region itself.
    const auto [unqualified_region, is_fips_region] = AWS::splitFIPSRegion(region);

    /// The FIPS endpoints are the ones of AWS: a custom endpoint would silently drop the restriction.
    if (has_custom_endpoint && is_fips_region)
        return std::unexpected(makeEndpointResolutionError(fmt::format(
            "A custom endpoint ({}) cannot be used with the FIPS endpoints, which are asked for by the FIPS region ({})",
            endpoint, region)));

    if (isS3ExpressBucketName(bucket))
    {
        /// A directory bucket is always addressed by the name of the host, whatever the addressing style is,
        /// and its requests are signed with the credentials of a session, except for the ones that cannot be.
        target.signing.service = "s3express";
        target.signing.region = String(unqualified_region);
        if (!without_s3express_session)
        {
            target.s3express_session = true;
            target.signing.session_token_header = "x-amz-s3session-token";
        }

        if (has_custom_endpoint && url.is_ip)
        {
            target.scheme = url.scheme;
            target.host = url.host;
            target.port = url.port;
            target.path_segments.push_back(bucket);
            for (auto & segment : url.path_segments)
                target.path_segments.push_back(std::move(segment));
            target.path_has_trailing_slash = url.path_has_trailing_slash;
            return target;
        }

        if (!isVirtualHostableBucket(bucket, /*allow_dots*/ false))
            return std::unexpected(makeEndpointResolutionError("S3Express bucket name is not a valid virtual hostable name."));

        if (has_custom_endpoint)
        {
            target.scheme = url.scheme;
            target.host = bucket + "." + url.host;
            target.port = url.port;
            target.path_segments = std::move(url.path_segments);
            target.path_has_trailing_slash = url.path_has_trailing_slash;
            return target;
        }

        auto zone = getS3ExpressZone(bucket);
        if (!zone)
            return std::unexpected(makeEndpointResolutionError("Unrecognized S3Express bucket name format."));

        /// The host `s3.region.amazonaws.com` gives `bucket.s3express-zone.region.amazonaws.com`,
        /// or `bucket.s3express-fips-zone.region.amazonaws.com` for the FIPS variant of the region.
        url = parseEndpointURL(expandRegionToAmazonPath(String(unqualified_region)), "https");
        target.scheme = url.scheme;
        target.host = fmt::format(
            "{}.s3express-{}{}{}",
            bucket,
            is_fips_region ? "fips-" : "",
            *zone,
            std::string_view(url.host).substr(std::min<size_t>(2, url.host.size())));
        return target;
    }

    target.signing.service = "s3";
    target.signing.region = unqualified_region == AWS_GLOBAL_REGION ? "us-east-1" : String(unqualified_region);

    if (!has_custom_endpoint)
        url = parseEndpointURL(expandRegionToAmazonPath(region), "https");

    /// A bucket is addressed as `bucket.endpoint` if its name can be a part of a name of a host,
    /// and as `endpoint/bucket` otherwise, or if the path style is asked for.
    const bool is_addressable_by_host = !force_path_style
        && (isVirtualHostableBucket(bucket, /*allow_dots*/ false)
            || (has_custom_endpoint && url.scheme == "http" && isVirtualHostableBucket(bucket, /*allow_dots*/ true)));

    if (is_addressable_by_host && !isValidHostLabel(region))
        return std::unexpected(makeEndpointResolutionError("Invalid region: region was not a valid DNS name."));

    /// There are no subdomains of an IP address.
    const bool virtual_hosted = is_addressable_by_host && !(has_custom_endpoint && url.is_ip);

    target.scheme = url.scheme;
    target.port = url.port;
    target.path_segments = std::move(url.path_segments);
    if (virtual_hosted)
    {
        target.host = bucket + "." + url.host;
        target.path_has_trailing_slash = url.path_has_trailing_slash;
    }
    else
    {
        target.host = url.host;
        if (!bucket.empty())
            target.path_segments.push_back(bucket);
        else
            target.path_has_trailing_slash = !target.path_segments.empty();
    }
    return target;
}

void Client::prepareHTTPRequest(
    AWS::HTTPRequest & http_request,
    const Request & request,
    const RequestTarget & target,
    const String * key,
    bool body_checksum_required,
    bool translate_to_gcs) const
{
    http_request.scheme = target.scheme;
    http_request.host = target.host;
    http_request.port = target.port;

    /// The bucket and the key are percent-encoded here, once: the path is sent and signed as it is.
    String path;
    for (const auto & segment : target.path_segments)
    {
        path += '/';
        path += AWS::encodeURIComponent(segment);
    }

    bool has_trailing_slash = target.path_has_trailing_slash;
    if (key)
    {
        /// The empty segments of a key are not sent, so `a//b` is the object `a/b`. The existing data is written
        /// that way: this is what the AWS SDK did, and the keys of the objects must not change.
        VectorWithMemoryTracking<String> key_segments;
        appendPathSegments(key_segments, *key);
        for (const auto & segment : key_segments)
        {
            path += '/';
            path += AWS::encodeURIComponent(segment);
        }
        has_trailing_slash = key->ends_with('/');
    }

    if (path.empty())
        path = "/";
    else if (has_trailing_slash)
        path += '/';
    http_request.path = std::move(path);

    for (const auto & [name, value] : request.getAdditionalHeaders())
        http_request.headers[name] = value;

    if (!client_configuration.user_agent.empty() && !http_request.headers.contains("user-agent"))
        http_request.headers["user-agent"] = client_configuration.user_agent;

    switch (request.getBodyChecksum())
    {
        case BodyChecksum::None:
            break;
        case BodyChecksum::ContentMD5:
        {
            if (OpenSSLInitializer::instance().isMD5Available())
            {
                http_request.headers["content-md5"] = RequestChecksum::calculateContentMD5(http_request.body.get());
            }
            else if (body_checksum_required)
            {
                /// MD5 is not allowed (FIPS), and S3 does not take the request without a digest.
                http_request.headers["x-amz-sdk-checksum-algorithm"]
                    = String(RequestChecksum::getFlexibleChecksumName(RequestChecksum::Algorithm::SHA256));
                http_request.headers["x-amz-checksum-sha256"]
                    = RequestChecksum::calculateFlexibleChecksum(http_request.body.get(), RequestChecksum::Algorithm::SHA256);
            }
            break;
        }
        case BodyChecksum::Flexible:
        {
            const auto algorithm = request.getUploadChecksumAlgorithm();
            const std::string_view header_name
                = algorithm == RequestChecksum::Algorithm::CRC32 ? "x-amz-checksum-crc32" : "x-amz-checksum-sha256";
            /// The request can have the checksum already, e.g. the one that was calculated while the data was written.
            if (!http_request.headers.contains(header_name))
                http_request.headers[String(header_name)] = RequestChecksum::calculateFlexibleChecksum(http_request.body.get(), algorithm);
            break;
        }
    }

    http_request.setContentLength();

    if (translate_to_gcs)
        translateHeadersToGCS(http_request);
}

Outcome<AWS::Credentials> Client::getS3ExpressSessionCredentials(const Request & request) const
{
    /// The credentials that are about to expire are not used: a request can take a while.
    static constexpr auto expiration_margin = std::chrono::minutes(1);
    static constexpr size_t max_sessions = 100;

    const auto now = std::chrono::system_clock::now();
    const auto is_usable = [&](const AWS::Credentials & credentials)
    {
        return !credentials.expiration || *credentials.expiration - expiration_margin > now;
    };

    {
        std::lock_guard lock(s3express_sessions_mutex);
        auto it = s3express_sessions.find(request.bucket);
        if (it != s3express_sessions.end() && is_usable(it->second))
            return it->second;
    }

    /// The session is created outside of the lock: it is a request to the service.
    /// The threads that find no session at the same time create one each, and the last one stays.
    CreateSessionRequest create_session_request;
    create_session_request.bucket = request.bucket;
    create_session_request.overrideRegion(request.getRegionOverride());
    if (const auto & uri_override = request.getURIOverride())
        create_session_request.overrideURI(*uri_override);

    auto outcome = makeRequest<CreateSessionRequest, CreateSessionResult>(create_session_request);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));

    std::lock_guard lock(s3express_sessions_mutex);
    if (s3express_sessions.size() >= max_sessions)
    {
        std::erase_if(s3express_sessions, [&](const auto & session) { return !is_usable(session.second); });
        if (s3express_sessions.size() >= max_sessions)
            s3express_sessions.clear();
    }
    s3express_sessions.insert_or_assign(request.bucket, outcome->credentials);
    return std::move(outcome->credentials);
}

Outcome<AWS::HTTPResponse> Client::sendHTTPRequest(AWS::HTTPRequest & http_request, const RequestTarget & target, const Request & request) const
{
    /// The region that a response tells is tried this many times for one request, so that a server
    /// that names another region every time cannot keep the request going forever.
    static constexpr size_t max_region_switches = 2;

    if (!AWS::isValidHost(http_request.host))
        return std::unexpected(Error(ErrorType::VALIDATION, "", "Invalid DNS Label found in URI host", /*retryable*/ false));

    /// The same for all the attempts of the request.
    http_request.headers["amz-sdk-invocation-id"] = AWS::generateInvocationId();
    AWS::setTraceHeader(http_request);

    const size_t max_attempts = retry_strategy->getMaxAttempts();
    const String original_host = http_request.host;

    AWS::SigningParameters signing = target.signing;
    size_t region_switches = 0;
    bool is_signed = false;
    std::optional<Error> previous_error;

    for (size_t retries = 0;; ++retries)
    {
        AWS::setAttemptHeader(http_request, retries + 1, max_attempts);
        http_request.headers["host"] = http_request.getAuthority();

        const auto sent_time = std::chrono::system_clock::now();
        const auto used_clock_skew = std::chrono::milliseconds(clock_skew_ms.load(std::memory_order_relaxed));
        std::optional<std::chrono::milliseconds> measured_clock_skew;

        Error error;
        try
        {
            /// The request is signed anew for every attempt: the signature has the time in it,
            /// the credentials could have been refreshed, and the region or the host could have changed.
            AWS::Credentials credentials;
            if (target.s3express_session)
            {
                auto session_credentials = getS3ExpressSessionCredentials(request);
                if (!session_credentials)
                    return std::unexpected(std::move(session_credentials.error()));
                credentials = std::move(*session_credentials);
            }
            else
                credentials = getCredentials();

            /// The previous attempt could have been signed with a session token and this one without it,
            /// or this one could have no credentials at all: then it is sent anonymous, not with the old signature.
            if (std::exchange(is_signed, false))
                AWS::removeSignature(http_request, signing);

            signing.time = sent_time + used_clock_skew;
            is_signed = AWS::signRequest(http_request, credentials, signing);

            AWS::HTTPResponse response = http_client->makeRequest(http_request);

            if (!response.client_error)
            {
                measured_clock_skew = AWS::ClockSkew::measure(response.headers, sent_time, std::chrono::system_clock::now());
                if (measured_clock_skew)
                    clock_skew_ms.store(measured_clock_skew->count(), std::memory_order_relaxed);
            }

            if (response.isSuccess())
            {
                if (previous_error)
                    LOG_TRACE(
                        log,
                        "Attempt {}/{} succeeded with HTTP response code: {}; the previous attempt failed with HTTP response code: {}, error: {}",
                        retries + 1,
                        max_attempts,
                        response.status,
                        httpResponseCodeToString(previous_error->http_status),
                        previous_error->message);
                return response;
            }

            error = AWS::makeErrorFromResponse(response, AWS::ServiceClient::ErrorFormat::XML);
            if (!response.client_error)
                error.http_status = response.status;
        }
        catch (...)
        {
            /// A failure of the network while the credentials were obtained or while the body of the error was read.
            /// Ok: it becomes the error of the attempt, and an exception of another kind is thrown again.
            error = AWS::makeErrorFromCurrentNetworkException();
        }

        /// The session could have been revoked: the next request to the bucket creates a new one.
        if (target.s3express_session && error.http_status == Poco::Net::HTTPResponse::HTTP_FORBIDDEN)
        {
            std::lock_guard lock(s3express_sessions_mutex);
            s3express_sessions.erase(request.bucket);
        }

        /// A signature that was made at a time that is too far from the time of the service is rejected.
        /// The time of the service is known from the response by now, so the next attempt can be made at once.
        bool sleep_before_retry = true;
        if (AWS::ClockSkew::isCauseOf(error, measured_clock_skew, used_clock_skew))
        {
            error.retryable = true;
            sleep_before_retry = false;
        }

        if (isRetryableError(error))
            LOG_TRACE(
                log,
                "Attempt {}/{} failed with a retryable error, HTTP response code: {}, error: {}",
                retries + 1,
                max_attempts,
                httpResponseCodeToString(error.http_status),
                error.message);

        if (!http_client->isRequestProcessingEnabled())
            return std::unexpected(std::move(error));

        /// A client that has no region of its own learns the region of the bucket from the response,
        /// and signs the request for that region.
        bool retry_with_another_region = false;
        if (explicit_region == AWS_GLOBAL_REGION && region_switches < max_region_switches
            && (error.http_status == Poco::Net::HTTPResponse::HTTP_MOVED_PERMANENTLY
                || error.http_status == Poco::Net::HTTPResponse::HTTP_TEMPORARY_REDIRECT
                || error.http_status == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST
                || error.http_status == Poco::Net::HTTPResponse::HTTP_FORBIDDEN))
        {
            if (auto region = extractRegion(error); !region.empty() && region != signing.region)
            {
                signing.region = std::move(region);
                ++region_switches;
                retry_with_another_region = true;
                sleep_before_retry = false;
            }
        }

        if (!retry_with_another_region && !retry_strategy->shouldRetry(error, retries))
            return std::unexpected(std::move(error));

        /// A redirect names the endpoint of the bucket, and the next attempt goes there.
        /// Without it, the next attempt goes where the request was going at first.
        String next_host = extractEndpoint(error);
        if (next_host.empty())
        {
            next_host = original_host;
        }
        else if (next_host != http_request.host)
        {
            /// The name comes from a response, so it is checked the way the URLs of a user are.
            AWS::HTTPRequest next_request;
            next_request.scheme = http_request.scheme;
            next_request.host = next_host;
            next_request.port = http_request.port;
            if (!AWS::isValidHost(next_host)
                || !client_configuration.remote_host_filter.checkURL(Poco::URI(next_request.getURL()), /*throw_on_error*/ false))
            {
                LOG_INFO(log, "Not following a redirect to host {}: it is not allowed by remote_url_allow_hosts", next_host);
                return std::unexpected(std::move(error));
            }
        }
        http_request.host = std::move(next_host);

        if (sleep_before_retry)
            http_client->sleepBeforeRetry(retry_strategy->getDelayBeforeNextRetry(error, retries));

        previous_error = std::move(error);
    }
}

namespace
{

template <typename ResultType>
Outcome<ResultType> parseResult(AWS::HTTPResponse & response)
{
    auto result = ResultType::parse(response);

    /// What is left of the body is read to its end: this is what returns the connection to the pool.
    /// The result of `GetObject` takes the body with it instead.
    if (response.body)
        response.body->ignoreAll();

    return result;
}

}

template <typename RequestType>
Outcome<AWS::HTTPResponse> Client::sendRequest(const RequestType & request) const
{
    const auto & uri_override = request.getURIOverride();
    auto target = resolveRequestTarget(
        request.bucket,
        request.getRegionOverride(),
        uri_override ? &*uri_override : nullptr,
        /*without_s3express_session*/ is_signed_without_s3express_session<RequestType>);
    if (!target)
        return std::unexpected(std::move(target.error()));

    AWS::HTTPRequest http_request;
    request.toHTTPRequest(http_request);
    prepareHTTPRequest(
        http_request, request, *target, getKeyOfRequest(request), is_body_checksum_required<RequestType>, api_mode == ApiMode::GCS);

    return sendHTTPRequest(http_request, *target, request);
}

template <typename RequestType, typename ResultType>
Outcome<ResultType> Client::makeRequest(const RequestType & request) const
{
    auto response = sendRequest(request);
    if (!response)
        return std::unexpected(std::move(response.error()));

    return parseResult<ResultType>(*response);
}

/// One request to the service each. The public functions below add the choice of the endpoint and of the region,
/// the retries of the network errors, and the checks of the idempotency id on top of these.

Outcome<HeadObjectResult> Client::headObjectImpl(const HeadObjectRequest & request) const
{
    return makeRequest<HeadObjectRequest, HeadObjectResult>(request);
}

Outcome<GetObjectResult> Client::getObjectImpl(const GetObjectRequest & request) const
{
    return makeRequest<GetObjectRequest, GetObjectResult>(request);
}

Outcome<ListObjectsV2Result> Client::listObjectsV2Impl(const ListObjectsV2Request & request) const
{
    return makeRequest<ListObjectsV2Request, ListObjectsV2Result>(request);
}

Outcome<PutObjectResult> Client::putObjectImpl(const PutObjectRequest & request) const
{
    return makeRequest<PutObjectRequest, PutObjectResult>(request);
}

Outcome<CreateMultipartUploadResult> Client::createMultipartUploadImpl(const CreateMultipartUploadRequest & request) const
{
    return makeRequest<CreateMultipartUploadRequest, CreateMultipartUploadResult>(request);
}

Outcome<UploadPartResult> Client::uploadPartImpl(const UploadPartRequest & request) const
{
    return makeRequest<UploadPartRequest, UploadPartResult>(request);
}

Outcome<UploadPartCopyResult> Client::uploadPartCopyImpl(const UploadPartCopyRequest & request) const
{
    return makeRequest<UploadPartCopyRequest, UploadPartCopyResult>(request);
}

Outcome<CompleteMultipartUploadResult> Client::completeMultipartUploadImpl(const CompleteMultipartUploadRequest & request) const
{
    return makeRequest<CompleteMultipartUploadRequest, CompleteMultipartUploadResult>(request);
}

Outcome<AbortMultipartUploadResult> Client::abortMultipartUploadImpl(const AbortMultipartUploadRequest & request) const
{
    return makeRequest<AbortMultipartUploadRequest, AbortMultipartUploadResult>(request);
}

Outcome<CopyObjectResult> Client::copyObjectImpl(const CopyObjectRequest & request) const
{
    return makeRequest<CopyObjectRequest, CopyObjectResult>(request);
}

Outcome<HeadObjectResult> Client::headObject(HeadObjectRequest & request) const
{
    /// One exit for all attempts (initial, wrong-region, redirected), so a killed query is reported
    /// as a cancellation instead of the stale S3/network outcome.
    const auto credentials_generation = getStorageCredentialsGeneration();
    auto outcome = headObjectInternal(request);
    if (!outcome && refreshCredentialsIfRejected(outcome.error(), credentials_generation))
        outcome = headObjectInternal(request);
    if (!outcome)
        CurrentThread::checkIfNotCancelled();
    return outcome;
}

std::optional<S3::URI> Client::getURIForRequest(const Request & request) const
{
    const auto & bucket = request.bucket;
    if (auto uri = getURIForBucket(bucket); uri.has_value())
        return uri;

    auto regional_uri = getRegionalURIForGlobalEndpoint(
        initial_endpoint, bucket, request.getRegionOverride(), client_settings.use_virtual_addressing);
    if (!regional_uri)
        return std::nullopt;

    /// Checks the URL the request is resolved to: a bucket that is not a valid host label is sent path style.
    const auto & remote_host_filter = client_configuration.remote_host_filter;
    const Poco::URI regional_endpoint(regional_uri->endpoint);
    if (!remote_host_filter.isBucketAllowed(regional_endpoint.getHost(), regional_endpoint.getPort(), bucket))
    {
        auto target = resolveRequestTarget(bucket, request.getRegionOverride(), &*regional_uri, /*without_s3express_session*/ false);
        if (!target)
        {
            LOG_DEBUG(log, "Sending requests for bucket {} to the global endpoint: cannot resolve the regional endpoint: {}",
                bucket, target.error().message);
            return std::nullopt;
        }
        const Poco::URI resolved_url(target->getURL());
        if (!remote_host_filter.checkURL(resolved_url, /*throw_on_error*/ false))
        {
            LOG_DEBUG(log, "Sending requests for bucket {} to the global endpoint: host {} is not allowed by remote_url_allow_hosts",
                bucket, resolved_url.getHost());
            return std::nullopt;
        }
    }

    return regional_uri;
}

Outcome<HeadObjectResult> Client::headObjectInternal(HeadObjectRequest & request) const
{
    const auto & bucket = request.bucket;

    request.setApiMode(api_mode);

    if (isS3ExpressBucket())
        request.setIsS3ExpressBucket();

    addAdditionalAMZHeadersToCanonicalHeadersList(request, client_configuration.extra_headers);

    if (auto region = getRegionForBucket(bucket); !region.empty())
    {
        if (!detect_region)
            LOG_INFO(log, "Using region override {} for bucket {}", region, bucket);
        request.overrideRegion(region);
    }

    if (auto uri = getURIForRequest(request); uri.has_value())
        request.overrideURI(std::move(*uri));

    auto result = headObjectImpl(request);
    if (result)
        return result;

    const auto & error = result.error();

    String new_region;
    if (checkIfWrongRegionDefined(bucket, error, new_region))
    {
        request.overrideRegion(new_region);
        return headObjectImpl(request);
    }

    if (error.http_status != Poco::Net::HTTPResponse::HTTP_MOVED_PERMANENTLY)
        return result;

    // maybe we detect a correct region
    if (!detect_region)
    {
        if (auto region = extractRegion(error); !region.empty())
        {
            /// Also the explicit region: `getURIForRequest` takes the bucket's region from the request.
            request.overrideRegion(region);
            if (region != explicit_region)
                insertRegionOverride(bucket, region);
        }
    }

    auto bucket_uri = getURIForRequest(request);
    if (!bucket_uri)
    {
        if (auto maybe_error = updateURIForBucketForHead(bucket); maybe_error.has_value())
            return std::unexpected(std::move(*maybe_error));

        if (auto region = getRegionForBucket(bucket); !region.empty())
        {
            if (!detect_region)
                LOG_INFO(log, "Using region override {} for bucket {}", region, bucket);
            request.overrideRegion(region);
        }

        bucket_uri = getURIForRequest(request);
        if (!bucket_uri)
        {
            LOG_ERROR(log, "Missing resolved URI for bucket {}, maybe the cache was cleaned", bucket);
            return result;
        }
    }

    const auto & current_uri_override = request.getURIOverride();
    /// we already tried with this URI
    if (current_uri_override && current_uri_override->uri == bucket_uri->uri)
    {
        LOG_INFO(log, "Getting redirected to the same invalid location {}", bucket_uri->uri.toString());
        return result;
    }

    request.overrideURI(std::move(*bucket_uri));

    return processRequestResult(headObjectImpl(request));
}

/// For each request, the function that sends it is wrapped with `doRequest`,
/// which chooses the endpoint and the region of the bucket and follows the redirects.

Outcome<GetObjectTaggingResult> Client::getObjectTagging(GetObjectTaggingRequest & request) const
{
    return processRequestResult(
        doRequest(request, [this](const GetObjectTaggingRequest & req) { return makeRequest<GetObjectTaggingRequest, GetObjectTaggingResult>(req); }));
}

Outcome<ListObjectsV2Result> Client::listObjectsV2(ListObjectsV2Request & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ true>(
        request, [this](const ListObjectsV2Request & req) { return listObjectsV2Impl(req); });
}

Outcome<ListObjectsResult> Client::listObjects(ListObjectsRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ true>(
        request, [this](const ListObjectsRequest & req) { return makeRequest<ListObjectsRequest, ListObjectsResult>(req); });
}

Outcome<GetObjectResult> Client::getObject(GetObjectRequest & request) const
{
    return processRequestResult(
        doRequest(request, [this](const GetObjectRequest & req) -> Outcome<GetObjectResult>
        {
            /// Simulates `ExpiredToken` from S3 for all kinds of reads.
            fiu_do_on(FailPoints::s3_send_request_throw_expired_token,
            {
                return std::unexpected(Error(
                    ErrorType::UNKNOWN,
                    "ExpiredToken",
                    "Unable to parse ExceptionName: ExpiredToken Message: The provided token has expired.",
                    /*retryable*/ false));
            });
            return getObjectImpl(req);
        }));
}

Outcome<AbortMultipartUploadResult> Client::abortMultipartUpload(AbortMultipartUploadRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const AbortMultipartUploadRequest & req) { return abortMultipartUploadImpl(req); });
}

Outcome<CreateMultipartUploadResult> Client::createMultipartUpload(CreateMultipartUploadRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const CreateMultipartUploadRequest & req) { return createMultipartUploadImpl(req); });
}

bool Client::isWriteAlreadyApplied(
    const String & bucket, const String & key, const String & idempotency_id, bool warn_if_unproven,
    const PutObjectRequest * body_only_put) const
{
    if (idempotency_id.empty() && !body_only_put)
        return false;

    Expect404ResponseScope scope; /// The object is absent whenever the write did not land.

    ProfileEvents::increment(ProfileEvents::S3HeadObject);
    if (isClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskS3HeadObject);

    HeadObjectRequest head_request;
    head_request.bucket = bucket;
    head_request.key = key;

    auto head_outcome = headObject(head_request);

    const auto logs_level = warn_if_unproven ? LogsLevel::warning : LogsLevel::information;
    const auto priority = warn_if_unproven ? Poco::Message::PRIO_WARNING : Poco::Message::PRIO_INFORMATION;

    if (!head_outcome)
    {
        LOG_IMPL(
            log, logs_level, priority,
            "There is no readable object at the key to prove the write by. Key: {}, Bucket: {}, HeadObject error: {}",
            key, bucket, head_outcome.error().message);
        return false;
    }

    const auto & metadata = head_outcome->metadata;
    auto it = metadata.find(IDEMPOTENCY_ID_METADATA_KEY);
    if (!idempotency_id.empty() && it != metadata.end() && it->second == idempotency_id)
        return true;

    if (body_only_put)
    {
        /// The bytes the request sends: the first `content_length` bytes of the body.
        auto & body = *body_only_put->body;
        body.seek(0, SEEK_SET);
        MD5Hasher hasher;
        char chunk[4096];
        size_t total = 0;
        while (total < body_only_put->content_length)
        {
            const size_t n = body.read(chunk, std::min(sizeof(chunk), body_only_put->content_length - total));
            if (n == 0)
                break;
            hasher.update(chunk, n);
            total += n;
        }
        body.seek(0, SEEK_SET);
        const auto digest = hasher.finalize();
        const String md5 = hexString(digest.data(), digest.size());
        const auto & head = *head_outcome;
        const std::string_view content_type = body_only_put->content_type.empty()
            ? DEFAULT_CONTENT_TYPE_OF_DATA : std::string_view(body_only_put->content_type);
        /// The ETag of an object written by one PUT is the MD5 of its bytes. S3 quotes it.
        if (total == body_only_put->content_length && (head.etag == md5 || head.etag == "\"" + md5 + "\"")
            && head.content_type == content_type)
            return true;
    }

    LOG_IMPL(log, logs_level, priority, "The object at the key is another write's. Key: {}, Bucket: {}", key, bucket);
    return false;
}

Outcome<CompleteMultipartUploadResult> Client::completeMultipartUpload(CompleteMultipartUploadRequest & request) const
{
    auto outcome = doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const CompleteMultipartUploadRequest & req) { return completeMultipartUploadImpl(req); });

    const auto & key = request.key;
    const auto & bucket = request.bucket;

    /// A replayed completion reports NO_SUCH_UPLOAD, its upload id consumed, or a 412 when it was
    /// conditional -- and so does an abort over somebody else's object. Only the stamped id separates them.
    const bool may_be_replay_of_a_landed_completion = !outcome
        && (outcome.error().type == ErrorType::NO_SUCH_UPLOAD || outcome.error().code == "PreconditionFailed");

    if (may_be_replay_of_a_landed_completion)
    {
        /// A 412 can be an ordinary lost race for the key; an upload id the server no longer has cannot.
        const bool warn_if_unproven = outcome.error().type == ErrorType::NO_SUCH_UPLOAD;

        if (isWriteAlreadyApplied(bucket, key, request.getIdempotencyId(), warn_if_unproven))
        {
            LOG_INFO(
                log,
                "Multipart upload was completed by an earlier attempt of this upload ({}). Key: {}, Bucket: {}",
                outcome.error().code, key, bucket);
            outcome = CompleteMultipartUploadResult{};
        }
    }

    if (outcome && provider_type == ProviderType::GCS && client_settings.gcs_issue_compose_request)
    {
        /// For GCS we will try to compose object at the end, otherwise we cannot do a native copy
        /// for the object (e.g. for backups)
        /// We don't care if the compose fails, because the upload was still successful, only the
        /// performance for copying the object will be affected
        S3::ComposeObjectRequest compose_req;
        compose_req.bucket = bucket;
        compose_req.key = key;
        compose_req.component_names = {key};
        compose_req.content_type = "binary/octet-stream";
        auto compose_outcome = composeObject(compose_req);

        if (compose_outcome)
            LOG_TRACE(log, "Composing object was successful");
        else
            LOG_INFO(
                log,
                "Failed to compose object. Message: {}, Key: {}, Bucket: {}",
                compose_outcome.error().message, key, bucket);
    }

    return outcome;
}

Outcome<CopyObjectResult> Client::copyObject(CopyObjectRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const CopyObjectRequest & req) { return copyObjectImpl(req); });
}

Outcome<PutObjectResult> Client::putObject(PutObjectRequest & request) const
{
    auto outcome = doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request,
        [this](const PutObjectRequest & req)
        {
            if (isGCSCreateIfAbsentWithHMAC(req))
                return putObjectWithGOOG4Signature(req);
            return putObjectImpl(req);
        });

    /// A replayed conditional PUT fails its own condition; only the stamped id tells that from a lost race.
    /// A store that does not overwrite objects (Amazon S3 Tables) fails a replayed unconditional PUT too.
    if (!outcome && outcome.error().code == "PreconditionFailed")
    {
        const auto & key = request.key;
        const auto & bucket = request.bucket;

        /// Anything else sets a property of the object: metadata, a condition, encryption, a checksum...
        const bool body_only = request.body && client_configuration.extra_headers.empty()
            && std::ranges::all_of(request.getAdditionalHeaders(), [](const auto & header) { return header.first == "clickhouse-request"; })
            && request.metadata.empty() && request.storage_class.empty()
            && request.if_match.empty() && request.if_none_match.empty() && request.server_side_encryption.empty()
            && request.sse_kms_key_id.empty() && request.sse_kms_encryption_context.empty() && !request.bucket_key_enabled
            && request.checksum_crc32.empty() && request.checksum_sha256.empty() && !request.hasFlexibleChecksum();

        if (isWriteAlreadyApplied(
                bucket, key, request.getIdempotencyId(), /* warn_if_unproven= */ false, body_only ? &request : nullptr))
        {
            LOG_INFO(log, "Object was put by an earlier attempt of this write. Key: {}, Bucket: {}", key, bucket);
            outcome = PutObjectResult{};
        }
    }

    return outcome;
}

Outcome<PutObjectTaggingResult> Client::putObjectTagging(PutObjectTaggingRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const PutObjectTaggingRequest & req) { return makeRequest<PutObjectTaggingRequest, PutObjectTaggingResult>(req); });
}

Outcome<UploadPartResult> Client::uploadPart(UploadPartRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const UploadPartRequest & req) { return uploadPartImpl(req); });
}

Outcome<UploadPartCopyResult> Client::uploadPartCopy(UploadPartCopyRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const UploadPartCopyRequest & req) { return uploadPartCopyImpl(req); });
}

Outcome<DeleteObjectResult> Client::deleteObject(DeleteObjectRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request,
        [this](const DeleteObjectRequest & req)
        {
            Expect404ResponseScope scope;
            return makeRequest<DeleteObjectRequest, DeleteObjectResult>(req);
        });
}

Outcome<DeleteObjectsResult> Client::deleteObjects(DeleteObjectsRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request,
        [this](const DeleteObjectsRequest & req)
        {
            Expect404ResponseScope scope;
            return makeRequest<DeleteObjectsRequest, DeleteObjectsResult>(req);
        });
}

Client::ComposeObjectOutcome Client::composeObject(ComposeObjectRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const ComposeObjectRequest & req) { return makeRequest<ComposeObjectRequest, ComposeObjectResult>(req); });
}

template <typename RequestType, typename RequestFn>
std::invoke_result_t<RequestFn, RequestType &>
Client::doRequest(RequestType & request, RequestFn request_fn) const
{
    /// A request with an empty key would address the bucket itself, e.g. `DeleteObject` would become `DeleteBucket`.
    if constexpr (requires { request.key; })
    {
        if (request.key.empty())
            return std::unexpected(Error(
                ErrorType::MISSING_PARAMETER,
                "MISSING_PARAMETER",
                fmt::format("The object key is empty, so the request would address bucket {} itself", request.bucket),
                /*retryable*/ false));
    }

    addAdditionalAMZHeadersToCanonicalHeadersList(request, client_configuration.extra_headers);
    const auto & bucket = request.bucket;
    request.setApiMode(api_mode);

    if (client_settings.is_s3express_bucket)
        request.setIsS3ExpressBucket();

    if (auto region = getRegionForBucket(bucket); !region.empty())
    {
        if (!detect_region)
            LOG_INFO(log, "Using region override {} for bucket {}", region, bucket);

        request.overrideRegion(region);
    }

    if (auto uri = getURIForRequest(request); uri.has_value())
        request.overrideURI(std::move(*uri));


    bool found_new_endpoint = false;

    std::optional<Stopwatch> expired_token_retry_watch;
    size_t expired_token_retries = 0;
    /// New credentials may not help, e.g. with `AccessDenied`, so they are requested only once for a request.
    bool credentials_refreshed = false;
    for (size_t attempt = 0; ; ++attempt)
    {
        chassert(attempt >= expired_token_retries + credentials_refreshed);
        const size_t effective_redirect_attempt = attempt - expired_token_retries - credentials_refreshed;
        if (effective_redirect_attempt > max_redirects)
            break;

        const auto credentials_generation = getStorageCredentialsGeneration();
        auto result = request_fn(request);
        if (result)
        {
            if (found_new_endpoint)
            {
                auto uri_override = request.getURIOverride();
                chassert(uri_override.has_value());
                updateURIForBucket(bucket, std::move(*uri_override));
            }
            return result;
        }

        CurrentThread::checkIfNotCancelled();

        const auto & error = result.error();

        if (!credentials_refreshed && refreshCredentialsIfRejected(error, credentials_generation))
        {
            credentials_refreshed = true;
            continue;
        }

        if (!storage_credentials_provider && checkIfCredentialsChanged(error))
        {
            if (error.code != "ExpiredToken")
            {
                if (credentials_provider)
                    credentials_provider->setNeedRefresh();
                if (effective_redirect_attempt == max_redirects)
                    return result;

                LOG_INFO(log, "Credentials changed, attempting again");
                continue;
            }

            const auto timeout_ms = client_configuration.expired_token_retry_timeout_ms;
            if (timeout_ms == 0)
                return result;

            if (!expired_token_retry_watch)
                expired_token_retry_watch.emplace(CLOCK_MONOTONIC);

            const auto elapsed_ms = expired_token_retry_watch->elapsedMilliseconds();
            if (expired_token_retries >= client_configuration.retry_strategy.max_retries || elapsed_ms >= timeout_ms)
                return result;

            RetryStrategy expired_token_retry_strategy(client_configuration.retry_strategy);
            const auto retry_delay_ms
                = static_cast<UInt64>(expired_token_retry_strategy.getDelayBeforeNextRetry(error, expired_token_retries).count());
            if (retry_delay_ms >= timeout_ms - elapsed_ms)
                return result;

            if (expired_token_retries == 0)
                LOG_INFO(log, "ExpiredToken on S3 request, refreshing credentials and retrying");
            ++expired_token_retries;
            if (credentials_provider)
                credentials_provider->setNeedRefresh();
            sleepForMilliseconds(retry_delay_ms);
            if (expired_token_retry_watch->elapsedMilliseconds() >= timeout_ms)
                return result;
            continue;
        }

        String new_region;
        if (checkIfWrongRegionDefined(bucket, error, new_region))
        {
            request.overrideRegion(new_region);
            if (auto uri = getURIForRequest(request); uri.has_value())
                request.overrideURI(std::move(*uri));
            continue;
        }

        /// IllegalLocationConstraintException may indicate that we are working with an opt-in region (e.g. me-south-1)
        /// In that case, we need to update the region and try again
        bool is_illegal_constraint_exception = error.code == "IllegalLocationConstraintException";
        if (error.http_status != Poco::Net::HTTPResponse::HTTP_MOVED_PERMANENTLY && !is_illegal_constraint_exception)
        {
            /// Zero status: the request was not made or there was no response, so the endpoint is not proven.
            if (found_new_endpoint && error.http_status != 0)
            {
                auto uri_override = request.getURIOverride();
                chassert(uri_override.has_value());
                updateURIForBucket(bucket, std::move(*uri_override));
            }
            return result;
        }

        // maybe we detect a correct region
        if (!detect_region || is_illegal_constraint_exception)
        {
            if (auto region = extractRegion(error); !region.empty())
            {
                /// Also the explicit region: the endpoint below takes the bucket's region from the request.
                request.overrideRegion(region);
                if (region != explicit_region)
                {
                    LOG_INFO(log, "Detected new region: {}", region);
                    insertRegionOverride(bucket, region);
                }
            }
        }

        // we possibly got new location, need to try with that one
        auto new_uri = is_illegal_constraint_exception ? std::optional<S3::URI>(std::in_place, initial_endpoint) : getURIFromError(error);
        if (!new_uri)
            return result;

        if (Poco::URI(initial_endpoint.c_str()).getHost() == "s3.amazonaws.com") // Check if user didn't mention any region
            new_uri->addRegionToURI(request.getRegionOverride());

        if (!is_illegal_constraint_exception)
        {
            /// The addressing style of the retry is not necessarily the one of the redirect target (e.g. path-style
            /// for a bucket name that is not a valid host label), so resolve the target of the actual retry and validate that.
            checkURIForBucket(bucket, *new_uri, request.getRegionOverride());
        }

        const auto & current_uri_override = request.getURIOverride();
        /// we already tried with this URI
        if (current_uri_override && current_uri_override->uri == new_uri->uri)
        {
            LOG_INFO(log, "Getting redirected to the same invalid location {}", new_uri->uri.toString());
            return result;
        }

        found_new_endpoint = true;
        request.overrideURI(*new_uri);
    }

    throw Exception(ErrorCodes::TOO_MANY_REDIRECTS, "Too many redirects");
}

template <bool IsReadMethod, typename RequestType, typename RequestFn>
std::invoke_result_t<RequestFn, RequestType &>
Client::doRequestWithRetryNetworkErrors(RequestType & request, RequestFn request_fn) const
{
    /// The attempt loop of a request retries the network errors already.
    /// But it does matter when errors occur.
    /// This code retries a specific case when
    /// network error happens when XML document is being read from the response body.
    /// Hence, the response body is a stream, network errors are possible at reading.
    /// The attempt loop of a request doesn't retry them.

    /// Not all requests can be retried in that way.
    /// Requests that read out response body to build the result are possible to retry.
    /// Requests that expose the response stream as an answer are not retried with that code. E.g. GetObject.

    addAdditionalAMZHeadersToCanonicalHeadersList(request, client_configuration.extra_headers);
    auto with_retries = [this, request_fn_ = std::move(request_fn)] (RequestType & request_)
    {
        chassert(retry_strategy);
        const Int64 max_attempts = client_configuration.retry_strategy.max_retries + 1;

        Int64 attempt_no = 1;
        std::invoke_result_t<RequestFn, RequestType &> outcome;

        auto net_exception_handler = [&]() -> bool /// return true if we should retry
        {
            incrementProfileEvents<IsReadMethod>(ProfileEvents::S3ReadRequestsErrors, ProfileEvents::S3WriteRequestsErrors);
            if (isClientForDisk())
                incrementProfileEvents<IsReadMethod>(ProfileEvents::DiskS3ReadRequestsErrors, ProfileEvents::DiskS3WriteRequestsErrors);

            tryLogCurrentException(log, fmt::format("Network error on S3 request, attempt {} of {}", attempt_no, max_attempts));

            outcome = std::unexpected(Error(
                ErrorType::NETWORK_CONNECTION,
                /*code*/ "",
                /*message*/ fmt::format("All {} retry attempts failed. Last exception: {}", max_attempts, getCurrentExceptionMessage(false)),
                /*retryable*/ true));

            // network exceptions are always retryable, we could just return true here
            // but we have to check cancellation points for query, shouldRetry method does it already
            /// Retry attempts are managed by the loop below, so the number of the attempted retries is zero.
            return retry_strategy->shouldRetry(outcome.error(), /*attempted_retries*/ 0);
        };

        for (attempt_no = 1; attempt_no <= max_attempts; ++attempt_no)
        {
            incrementProfileEvents<IsReadMethod>(ProfileEvents::S3ReadRequestAttempts, ProfileEvents::S3WriteRequestAttempts);
            if (isClientForDisk())
                incrementProfileEvents<IsReadMethod>(ProfileEvents::DiskS3ReadRequestAttempts, ProfileEvents::DiskS3WriteRequestAttempts);

            if (attempt_no > 1)
            {
                incrementProfileEvents<IsReadMethod>(ProfileEvents::S3ReadRequestRetryableErrors, ProfileEvents::S3WriteRequestRetryableErrors);
                if (isClientForDisk())
                    incrementProfileEvents<IsReadMethod>(ProfileEvents::DiskS3ReadRequestRetryableErrors, ProfileEvents::DiskS3WriteRequestRetryableErrors);

                // use previously attempt number to calculate delay
                updateNextTimeToRetryAfterRetryableError(outcome.error(), attempt_no - 1);

                // update ClickHouse-specific attempt number in the request
                // to help choose the right timeouts on the HTTP client which depends on retry attempt number
                auto clickhouse_request_attempt = request_.getClickHouseAttemptNumber();
                request_.setClickHouseAttemptNumber(clickhouse_request_attempt + attempt_no);
            }

            /// Slowing down due to a previously encountered retryable error, possibly from another thread.
            slowDownAfterRetryableError();

            try
            {
                outcome = request_fn_(request_);

                if (outcome)
                    break;

                // do not increment S3ReadRequestsErrors/S3WriteRequestsErrors here, it has been accounted in IO/S3/PocoHTTPClient.cpp

                /// Unless retries are coordinated across threads, the attempt loop of the request has already retried this error.
                if (!client_configuration.s3_slow_all_threads_after_retryable_error)
                    break;

                /// Retry attempts are managed by the outer loop, so the number of the attempted retries is zero.
                if (!retry_strategy->shouldRetry(outcome.error(), /*attempted_retries*/ 0))
                    break;
            }
            catch (Poco::Net::NetException &)
            {
                /// This includes "connection reset", "malformed message", and possibly other exceptions.
                if (!net_exception_handler())
                    break;
            }
            catch (Poco::TimeoutException &)
            {
                /// This includes "Timeout"
                if (!net_exception_handler())
                    break;
            }
        }

        return outcome;
    };

    return doRequest(request, with_retries);
}

template <typename RequestResult>
RequestResult Client::processRequestResult(RequestResult && outcome) const
{
    if (outcome || !isClientForDisk())
        return std::forward<RequestResult>(outcome);

    if (outcome.error().type == ErrorType::NO_SUCH_KEY && !Expect404ResponseScope::is404Expected())
        CurrentMetrics::add(CurrentMetrics::DiskS3NoSuchKeyErrors);

    auto error = outcome.error();
    error.message = fmt::format(
        "{} {}",
        error.message,
        Expect404ResponseScope::is404Expected() ? "This error is expected for S3 disk."  : "This error happened for S3 disk.");

    return std::unexpected(std::move(error));
}

void Client::updateNextTimeToRetryAfterRetryableError(const Error & error, Int64 attempt_no) const
{
    if (!client_configuration.s3_slow_all_threads_after_network_error && !client_configuration.s3_slow_all_threads_after_retryable_error)
        return;

    UInt64 sleep_ms = retry_strategy->getDelayBeforeNextRetry(error, attempt_no).count();
    /// Other S3 requests must wait until this time.
    UInt64 current_time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    UInt64 next_time_ms = current_time_ms + sleep_ms;
    UInt64 stored_next_time = next_time_to_retry_after_retryable_error;
    /// Update to a later retry time, but only if it's further in the future.
    while (stored_next_time < next_time_ms)
    {
        if (next_time_to_retry_after_retryable_error.compare_exchange_weak(stored_next_time, next_time_ms))
        {
            LOG_TRACE(log, "Updated next retry time to {} ms forward after a retryable error, HTTP response code: {}",
                sleep_ms, httpResponseCodeToString(error.http_status));
            break;
        }
    }
}

void Client::slowDownAfterRetryableError() const
{
    if (!client_configuration.s3_slow_all_threads_after_network_error && !client_configuration.s3_slow_all_threads_after_retryable_error)
        return;

    /// Wait until `next_time_to_retry_after_retryable_error`.
    for (;;)
    {
        UInt64 current_time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
        UInt64 next_time_ms = next_time_to_retry_after_retryable_error.load();
        if (current_time_ms >= next_time_ms)
        {
            if (next_time_ms != 0)
                LOG_TRACE(log, "Retry time has passed; proceeding without delay");
            break;
        }
        UInt64 sleep_ms = next_time_ms - current_time_ms;

        /// Adds jitter: a random factor in the range [100%, 110%] to the delay.
        /// This prevents synchronized retries, reducing the risk of overwhelming the S3 server.
        std::uniform_real_distribution<double> dist(1.0, 1.1);
        double jitter = dist(thread_local_rng);
        sleep_ms = static_cast<UInt64>(jitter * static_cast<double>(sleep_ms));

        LOG_TRACE(log, "Request failed from a retryable error, now waiting {} ms before retrying", sleep_ms);
        sleepForMilliseconds(sleep_ms);
    }
}

void Client::logConfiguration() const
{
    if (client_configuration.group == HTTPConnectionGroupType::DISK)
    {
        LOG_TRACE(
            log,
            "S3 client for disk '{}' initialized with s3_retry_attempts: {}",
            client_configuration.opt_disk_name.value_or(""),
            client_configuration.retry_strategy.max_retries);
        LOG_TRACE(
            log,
            "S3 client for disk '{}': slowing down threads on retryable errors is {}",
            client_configuration.opt_disk_name.value_or(""),
            client_configuration.s3_slow_all_threads_after_retryable_error ? "enabled" : "disabled");
    }
    else
    {
        LOG_TRACE(log, "S3 client initialized with s3_retry_attempts: {}", client_configuration.retry_strategy.max_retries);
        LOG_TRACE(
            log,
            "S3 client: slowing down threads on retryable errors is {}",
            client_configuration.s3_slow_all_threads_after_retryable_error ? "enabled" : "disabled");
    }
}

bool Client::supportsMultiPartCopy() const
{
    return provider_type != ProviderType::GCS;
}

SecretString Client::getGCSOAuthToken() const
{
    if (provider_type != ProviderType::GCS)
        return {};

    auto * gcp_oauth_client = dynamic_cast<PocoHTTPClientGCPOAuth *>(http_client.get());

    if (!gcp_oauth_client)
        return {};

    return gcp_oauth_client->getBearerToken();
}

std::string Client::getRegionForBucket(std::string_view bucket, bool force_detect) const
{
    std::lock_guard lock(cache->region_cache_mutex);
    if (auto it = cache->region_for_bucket_cache.find(bucket); it != cache->region_for_bucket_cache.end())
        return it->second;

    if (!force_detect && !detect_region)
        return "";

    LOG_INFO(log, "Resolving region for bucket {}", bucket);
    HeadBucketRequest req;
    req.bucket = bucket;

    addAdditionalAMZHeadersToCanonicalHeadersList(req, client_configuration.extra_headers);

    std::string region;
    auto outcome = makeRequest<HeadBucketRequest, HeadBucketResult>(req);
    if (outcome)
    {
        region = outcome->bucket_region;
    }
    else
    {
        const auto & headers = outcome.error().headers;
        if (auto it = headers.find("x-amz-bucket-region"); it != headers.end())
            region = it->second;
    }

    if (region.empty())
    {
        LOG_INFO(log, "Failed resolving region for bucket {}", bucket);
        return "";
    }

    LOG_INFO(log, "Found region {} for bucket {}", region, bucket);

    auto [it, _] = cache->region_for_bucket_cache.emplace(String(bucket), std::move(region));

    return it->second;
}

std::optional<S3::URI> Client::getURIFromError(const Error & error) const
{
    auto endpoint = extractEndpoint(error);
    if (endpoint.empty())
        return std::nullopt;

    /// The endpoint of the client, with the host that the response names instead of its own.
    Poco::URI uri(initial_endpoint.empty() ? expandRegionToAmazonPath(explicit_region) : initial_endpoint);
    if (endpoint.starts_with('[') && endpoint.ends_with(']'))
        endpoint = endpoint.substr(1, endpoint.size() - 2);
    uri.setHost(endpoint);
    if (uri.getPath() == "/")
        uri.setPath("");

    S3::URI result(uri.toString());

    /// The endpoint is taken from an attacker-controllable 301 response (Location header or
    /// <Endpoint> XML), so validate it against RemoteHostFilter before following the redirect,
    /// otherwise a malicious S3 server can redirect us to internal hosts (SSRF). Unlike the Poco 307
    /// path in PocoHTTPClient, this also accepts `<s3_bucket>` entries. Throws UNACCEPTABLE_URL.
    result.checkRemoteHostFilter(client_configuration.remote_host_filter);

    return result;
}

// Do a list request because head requests don't have body in response
std::optional<Error> Client::updateURIForBucketForHead(std::string_view bucket) const
{
    ListObjectsV2Request req;
    req.bucket = bucket;
    req.max_keys = 1;
    auto result = listObjectsV2(req);
    if (result)
        return std::nullopt;
    return result.error();
}

std::optional<S3::URI> Client::getURIForBucket(std::string_view bucket) const
{
    std::lock_guard lock(cache->uri_cache_mutex);
    if (auto it = cache->uri_for_bucket_cache.find(bucket); it != cache->uri_for_bucket_cache.end())
        return it->second;

    return std::nullopt;
}

void Client::checkURIForBucket(const String & bucket, const S3::URI & uri, const String & region_override) const
{
    Poco::URI endpoint_uri(uri.endpoint);
    if (client_configuration.remote_host_filter.isBucketAllowed(endpoint_uri.getHost(), endpoint_uri.getPort(), bucket))
        return;

    auto target = resolveRequestTarget(bucket, region_override, &uri, /*without_s3express_session*/ false);
    /// The retry fails the same resolution of the target before sending anything.
    if (!target)
        return;

    client_configuration.remote_host_filter.checkURL(Poco::URI(target->getURL()));
}

void Client::updateURIForBucket(std::string_view bucket, S3::URI new_uri) const
{
    std::lock_guard lock(cache->uri_cache_mutex);
    if (auto it = cache->uri_for_bucket_cache.find(bucket); it != cache->uri_for_bucket_cache.end())
    {
        if (it->second.uri == new_uri.uri)
            return;

        LOG_INFO(log, "Updating URI for bucket {} to {}", bucket, new_uri.uri.toString());
        it->second = std::move(new_uri);

        return;
    }

    LOG_INFO(log, "Updating URI for bucket {} to {}", bucket, new_uri.uri.toString());
    cache->uri_for_bucket_cache.emplace(String(bucket), std::move(new_uri));
}

ClientCache::ClientCache(const ClientCache & other)
{
    {
        std::lock_guard lock(other.region_cache_mutex);
        region_for_bucket_cache = other.region_for_bucket_cache;
    }
    {
        std::lock_guard lock(other.uri_cache_mutex);
        uri_for_bucket_cache = other.uri_for_bucket_cache;
    }
}

void ClientCache::clearCache()
{
    {
        std::lock_guard lock(region_cache_mutex);
        region_for_bucket_cache.clear();
    }
    {
        std::lock_guard lock(uri_cache_mutex);
        uri_for_bucket_cache.clear();
    }
}

ClientCacheRegistry & ClientCacheRegistry::instance()
{
    /// Never destroyed: an `S3::Client` owned by a static can outlive static destruction, and
    /// `~Client` would then unregister from a destroyed registry. Reachable, so not a leak.
    static ClientCacheRegistry * registry = new ClientCacheRegistry;
    return *registry;
}

void ClientCacheRegistry::registerClient(const std::shared_ptr<ClientCache> & client_cache)
{
    std::lock_guard lock(clients_mutex);
    auto it = client_caches.find(client_cache.get());
    if (it != client_caches.end())
    {
        ++it->second.second;
        return;
    }
    client_caches.emplace(client_cache.get(), std::pair{std::weak_ptr<ClientCache>(client_cache), size_t(1)});
}

void ClientCacheRegistry::unregisterClient(ClientCache * client)
{
    std::lock_guard lock(clients_mutex);
    auto it = client_caches.find(client);
    if (it == client_caches.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't unregister S3 client, either it was already unregistered or not registered at all");
    --it->second.second;
    if (it->second.second == 0)
        client_caches.erase(it);
}

size_t ClientCacheRegistry::getClientRefcountForTesting(ClientCache * client)
{
    std::lock_guard lock(clients_mutex);
    auto it = client_caches.find(client);
    if (it == client_caches.end())
        return 0;
    return it->second.second;
}

void ClientCacheRegistry::pruneUnusedCachesLocked()
{
    /// The registry itself is the only owner left, so no client can observe the cache disappearing.
    std::erase_if(cache_by_endpoint_bucket, [](const auto & pair) { return pair.second.use_count() == 1; });
}

std::shared_ptr<ClientCache> ClientCacheRegistry::getOrCreateCacheForKey(const std::string & endpoint, const std::string & bucket)
{
    SipHash hash;
    hash.update(endpoint.size());
    hash.update(endpoint);
    hash.update(bucket);
    UInt128 key = hash.get128();

    std::lock_guard lock(cache_by_key_mutex);

    if (cache_by_endpoint_bucket.size() >= MAX_CACHES_BY_ENDPOINT_AND_BUCKET)
        pruneUnusedCachesLocked();

    if (auto it = cache_by_endpoint_bucket.find(key); it != cache_by_endpoint_bucket.end())
        return it->second;

    auto cache = std::make_shared<ClientCache>();
    cache_by_endpoint_bucket.emplace(key, cache);

    return cache;
}

void ClientCacheRegistry::clearCacheForAll()
{
    {
        std::lock_guard lock(clients_mutex);

        for (auto it = client_caches.begin(); it != client_caches.end();)
        {
            if (auto locked_client = it->second.first.lock(); locked_client)
            {
                locked_client->clearCache();
                ++it;
            }
            else
            {
                LOG_INFO(getLogger("ClientCacheRegistry"), "Deleting leftover S3 client cache");
                it = client_caches.erase(it);
            }
        }
    }

    {
        std::lock_guard lock(cache_by_key_mutex);
        pruneUnusedCachesLocked();
        for (const auto & [_, cache] : cache_by_endpoint_bucket)
            cache->clearCache();
    }
}

ClientFactory::ClientFactory() = default;

ClientFactory & ClientFactory::instance()
{
    static ClientFactory ret;
    return ret;
}

std::unique_ptr<S3::Client> ClientFactory::create( // NOLINT
    const PocoHTTPClientConfiguration & cfg_,
    ClientSettings client_settings,
    std::string_view access_key_id,
    std::string_view secret_access_key,
    std::string_view server_side_encryption_customer_key_base64,
    ServerSideEncryptionKMSConfig sse_kms_config,
    NormalizedHTTPHeaderEntries headers,
    CredentialsConfiguration credentials_configuration,
    std::string_view session_token,
    const std::shared_ptr<ClientCache> & shared_cache)
{
    PocoHTTPClientConfiguration client_configuration = cfg_;
    client_configuration.updateSchemeAndRegion();

    if (!server_side_encryption_customer_key_base64.empty())
    {
        /// `base64Decode` throws on characters outside the alphabet but skips whitespace and ignores padding bits,
        /// so the round trip below accepts only the canonical base64 of an AES-256 key, the only key SSE-C takes.
        String customer_key;
        try
        {
            customer_key = base64Decode(String(server_side_encryption_customer_key_base64));
        }
        catch (const Poco::DataFormatException &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`server_side_encryption_customer_key_base64` must be a base64-encoded 256-bit key");
        }

        if (customer_key.size() != AES256_KEY_BYTES || base64Encode(customer_key) != server_side_encryption_customer_key_base64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "`server_side_encryption_customer_key_base64` must be a base64-encoded 256-bit key");

        /// The headers of the server-side encryption with a key of the customer (SSE-C): the algorithm,
        /// the key, and the MD5 of the key, by which S3 checks that the key has arrived intact.
        MD5Hasher hasher;
        hasher.update(customer_key.data(), customer_key.size());
        const auto customer_key_md5 = hasher.finalize();

        headers.push_back({"x-amz-server-side-encryption-customer-algorithm", "AES256"});
        headers.push_back({"x-amz-server-side-encryption-customer-key", server_side_encryption_customer_key_base64});
        headers.push_back({"x-amz-server-side-encryption-customer-key-md5",
            base64Encode(String(reinterpret_cast<const char *>(customer_key_md5.data()), customer_key_md5.size()))});
    }

    // These will be added after request signing
    client_configuration.extra_headers = std::move(headers);

    AWS::Credentials credentials(access_key_id, secret_access_key, session_token);

    // we need to force environment credentials if explicit credentials are empty and we have role_arn
    // this is a crutch because we know that we have environment credentials on our Cloud.
    // For user-facing requests (forbid_implicit_credentials) the same is done by getCredentialsProvider
    // itself, which allows the role_arn STS base while refusing the other server-managed sources.
    if (!credentials_configuration.forbid_implicit_credentials)
        credentials_configuration.use_environment_credentials =
            credentials_configuration.use_environment_credentials || (credentials.isEmpty() && !credentials_configuration.role_arn.empty());

    /// The web identity credentials provider calls STS in the region of this S3 client,
    /// which `updateSchemeAndRegion` took from the `region` setting or from the endpoint.
    credentials_configuration.s3_client_region = client_configuration.region;

    auto credentials_provider = getCredentialsProvider(client_configuration, credentials, credentials_configuration);

    /// Only after the credentials providers have taken their copies of the configuration: their
    /// requests are helper traffic and must not be reported as the connection of a logged request.
    client_configuration.publish_connection_info = true;
    /// The token is for the storage only, so it must not get into the requests of those providers either.
    if (usesBearerToken(credentials_configuration.credentials_provider))
        client_configuration.bearer_token_provider = credentials_configuration.credentials_provider;

    /// Use virtual addressing if endpoint is not specified.
    if (client_configuration.endpoint_override.empty())
        client_settings.use_virtual_addressing = true;

    return Client::create(
        client_configuration.s3_max_redirects,
        std::move(sse_kms_config),
        credentials_provider,
        client_configuration, // Client configuration.
        client_settings,
        shared_cache,
        credentials_configuration.credentials_provider);
}

PocoHTTPClientConfiguration ClientFactory::createClientConfiguration( // NOLINT
    std::string_view force_region,
    const RemoteHostFilter & remote_host_filter,
    unsigned int s3_max_redirects,
    const PocoHTTPClientConfiguration::RetryStrategy & retry_strategy,
    bool s3_slow_all_threads_after_network_error,
    bool s3_slow_all_threads_after_retryable_error,
    bool enable_s3_requests_logging,
    HTTPConnectionGroupType group,
    std::optional<std::string> opt_disk_name,
    const HTTPRequestThrottler & request_throttler,
    const String & protocol)
{
    auto context = Context::getGlobalContextInstance();
    chassert(context);
    auto proxy_configuration_resolver = ProxyConfigurationResolverProvider::get(ProxyConfiguration::protocolFromString(protocol), context->getConfigRefSlow());

    auto per_request_configuration = [=]{ return proxy_configuration_resolver->resolve(); };
    auto error_report = [=](const ProxyConfiguration & req) { proxy_configuration_resolver->errorReport(req); };

    auto config = PocoHTTPClientConfiguration(
        per_request_configuration,
        force_region,
        remote_host_filter,
        s3_max_redirects,
        retry_strategy,
        s3_slow_all_threads_after_network_error,
        s3_slow_all_threads_after_retryable_error,
        enable_s3_requests_logging,
        group,
        std::move(opt_disk_name),
        context->getGlobalContext()->getSettingsRef()[Setting::s3_use_adaptive_timeouts],
        request_throttler,
        error_report);

    /// Anything that is not `http` is `https`.
    config.scheme = Poco::toLower(protocol) == "http" ? "http" : "https";

    return config;
}

bool Client::isGCSCreateIfAbsentWithHMAC(const PutObjectRequest & request) const
{
    return provider_type == ProviderType::GCS && api_mode == ApiMode::AWS && request.if_none_match == "*";
}

Outcome<PutObjectResult> Client::putObjectWithGOOG4Signature(const PutObjectRequest & request) const
{
    if (!getCredentials().isComplete())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "GCS conditional create of {} requires HMAC credentials", request.key);

    /// The object is addressed by the path, at the endpoint of the client.
    auto url = parseEndpointURL(initial_endpoint, client_configuration.scheme);

    RequestTarget target;
    target.scheme = url.scheme;
    target.host = url.host;
    target.port = url.port;
    target.path_segments = std::move(url.path_segments);
    target.path_segments.push_back(request.bucket);

    /// `auto` / `s3` / `goog4_request` is the scope GCS accepts for an HMAC key.
    target.signing.region = "auto";
    target.signing.service = "s3";
    target.signing.double_encode_path = false;
    target.signing.sign_payload = true;
    target.signing.add_content_sha256_header = true;
    target.signing.google = true;

    /// The signature of Google covers the headers in the spelling of Google only.
    AWS::HTTPRequest http_request;
    request.toHTTPRequest(http_request);
    prepareHTTPRequest(http_request, request, target, &request.key, /*body_checksum_required*/ false, /*translate_to_gcs*/ true);

    auto response = sendHTTPRequest(http_request, target, request);
    if (!response)
        return std::unexpected(std::move(response.error()));

    return parseResult<PutObjectResult>(*response);
}

bool isS3ExpressEndpoint(const std::string & endpoint)
{
    /// On one hand this check isn't 100% reliable, on the other - all it will change is whether we attach checksums to the requests.
    return endpoint.contains("s3express");
}
}

}

#endif
