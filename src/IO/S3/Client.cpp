#include <IO/S3/Client.h>
#include <IO/S3/AwsFormat.h>

#if USE_AWS_S3

#include <algorithm>
#include <ctime>
#include <iterator>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <Poco/URI.h>
#include <aws/core/utils/crypto/Hash.h>
#include <Common/FailPoint.h>
#include <Common/FiberLocal.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/Stopwatch.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/MD5.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>

#include <aws/core/Aws.h>
#include <aws/core/external/cjson/cJSON.h>
#include <aws/core/utils/memory/AWSMemory.h>
#include <aws/common/allocator.h>
#include <aws/core/client/CoreErrors.h>
#include <aws/core/utils/cbor/CborValue.h>
#include <aws/s3/model/HeadBucketRequest.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/GetObjectTaggingRequest.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <aws/core/endpoint/EndpointParameter.h>
#include <aws/core/utils/HashingUtils.h>
#include <aws/core/utils/logging/ErrorMacros.h>
#include <aws/core/utils/logging/LogLevel.h>
#include <aws/core/utils/memory/MemorySystemInterface.h>

#include <Poco/Net/NetException.h>
#include <Poco/Exception.h>

#include <IO/Expect404ResponseScope.h>
#include <IO/S3NoSlowDownRetryScope.h>
#include <IO/S3/Requests.h>
#include <IO/S3/PocoHTTPClientFactory.h>
#include <IO/S3/AWSLogger.h>
#include <IO/S3/Credentials.h>
#include <Common/JemallocNoDumpArenas.h>
#include <Interpreters/Context.h>

#include <Common/assert_cast.h>
#include <Common/Base64.h>
#include <Common/logger_useful.h>
#include <Common/OpenSSLHelpers.h>
#include <IO/S3Common.h>

#include <aws/core/http/HttpClient.h>
#include <aws/core/http/HttpRequest.h>
#include <aws/core/http/HttpResponse.h>
#include <aws/core/utils/memory/stl/AWSStringStream.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProxyConfigurationResolverProvider.h>

#include <Core/Settings.h>

#include <base/sleep.h>

#include <Common/thread_local_rng.h>
#include <Common/WriteOutcome.h>
#include <random>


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
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int TOO_MANY_REDIRECTS;
}

namespace FailPoints
{
    extern const char s3_client_throw_in_network_error_handler[];
}

namespace S3
{

static constexpr size_t MAX_CACHES_BY_ENDPOINT_AND_BUCKET = 10000;

bool isConditionalWriteAttempt(const Aws::Http::HttpRequest & request)
{
    const auto method = request.GetMethod();
    const bool is_write = method == Aws::Http::HttpMethod::HTTP_PUT || method == Aws::Http::HttpMethod::HTTP_POST;
    return is_write && std::ranges::any_of(CONDITIONAL_WRITE_HEADERS, [&](const char * header) { return request.HasHeader(header); });
}

bool attemptMayHaveBeenApplied(Aws::Http::HttpResponseCode code, const Aws::String & exception_name)
{
    using Aws::Http::HttpResponseCode;
    switch (code)
    {
        /// A redirect: the server that answered did not process the request.
        case HttpResponseCode::MOVED_PERMANENTLY:
        case HttpResponseCode::FOUND:
        case HttpResponseCode::SEE_OTHER:
        case HttpResponseCode::TEMPORARY_REDIRECT:
        case HttpResponseCode::PERMANENT_REDIRECT:
        /// The checks that S3 makes before the commit.
        case HttpResponseCode::BAD_REQUEST:
        case HttpResponseCode::UNAUTHORIZED:
        case HttpResponseCode::FORBIDDEN:
        case HttpResponseCode::METHOD_NOT_ALLOWED:
        case HttpResponseCode::CONFLICT:
        case HttpResponseCode::LENGTH_REQUIRED:
        case HttpResponseCode::PRECONDITION_FAILED:
        case HttpResponseCode::REQUEST_ENTITY_TOO_LARGE:
        case HttpResponseCode::TOO_MANY_REQUESTS:
            return false;
        /// The target does not exist. A `NoSuchKey` to a write has no known cause (at least MinIO gives it).
        case HttpResponseCode::NOT_FOUND:
            return exception_name != "NoSuchBucket" && exception_name != "NoSuchUpload";
        case HttpResponseCode::SERVICE_UNAVAILABLE:
            return exception_name != "SlowDown";
        /// No answer, a code that stands for none (e.g. 408, 444 or 499 of some proxies), a broken answer, or a server error.
        default:
            return true;
    }
}

namespace
{

constinit FiberLocal<Client::RequestScope *, FiberLocalSlot::S3_REQUEST_SCOPE> current_request_scope;

}

Client::RequestScope::RequestScope(AttemptsRecord * attempts_record_)
    : attempts_record(attempts_record_)
    , previous(current_request_scope)
{
    current_request_scope = this;
}

Client::RequestScope::~RequestScope()
{
    current_request_scope = previous;
}

Client::RequestScope * Client::RequestScope::current()
{
    return current_request_scope;
}

namespace
{

/// Another request of the thread inside the scope, e.g. of a credentials provider, is recorded too: it can only make the
/// outcome more careful.
void recordAttemptThatMayHaveBeenApplied()
{
    if (auto * scope = Client::RequestScope::current(); scope && scope->attempts_record)
        scope->attempts_record->may_have_been_applied = true;
}

template <typename ErrorType>
bool isPreconditionFailure(const Aws::Client::AWSError<ErrorType> & error)
{
    return error.GetResponseCode() == Aws::Http::HttpResponseCode::PRECONDITION_FAILED || error.GetExceptionName() == "PreconditionFailed";
}

template <typename ErrorType>
void recordFailedAttempt(const Aws::Client::AWSError<ErrorType> & error)
{
    auto * scope = Client::RequestScope::current();
    if (!scope || !scope->attempts_record)
        return;
    if (attemptMayHaveBeenApplied(error.GetResponseCode(), error.GetExceptionName()))
        scope->attempts_record->may_have_been_applied = true;
    scope->attempts_record->precondition_refused = isPreconditionFailure(error);
}

}

namespace
{

/// The SDK marks an error whose code it does not know as not retryable whatever the HTTP status is,
/// and S3-compatible storages send codes of their own (e.g. `GetQosTokenException` with 503).
bool isRetryableError(const Aws::Client::AWSError<Aws::Client::CoreErrors> & error)
{
    return error.ShouldRetry()
        || (error.GetErrorType() == Aws::Client::CoreErrors::UNKNOWN && Aws::Http::IsRetryableHttpResponseCode(error.GetResponseCode()));
}

}

Client::RetryStrategy::RetryStrategy(const PocoHTTPClientConfiguration::RetryStrategy & config_)
    : config(config_)
    , log(getLogger("S3ClientRetryStrategy"))
{
    chassert(config.max_delay_ms <= (1.0 + config.jitter_factor) * config.initial_delay_ms * (1ul << 31l));
    chassert(config.jitter_factor >= 0 && config.jitter_factor <= 1);
}

/// NOLINTNEXTLINE(google-runtime-int)
bool Client::RetryStrategy::ShouldRetry(const Aws::Client::AWSError<Aws::Client::CoreErrors>& error, long attemptedRetries) const
{
    if (error.GetResponseCode() == Aws::Http::HttpResponseCode::MOVED_PERMANENTLY)
        return false;

    if (S3NoSlowDownRetryScope::isActive() && isSlowDownError(static_cast<Aws::S3::S3Errors>(error.GetErrorType()), error.GetResponseCode()))
        return false;

    if (attemptedRetries >= config.max_retries)
        return false;

    if (CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled())
        return false;

    /// It does not make sense to retry when GCS suggest to use Rewrite
    if (useGCSRewrite(error))
        return false;

    return isRetryableError(error);
}

bool Client::RetryStrategy::useGCSRewrite(const Aws::Client::AWSError<Aws::Client::CoreErrors>& error)
{
    return error.GetResponseCode() == Aws::Http::HttpResponseCode::GATEWAY_TIMEOUT
        && error.GetExceptionName() == "InternalError"
        && error.GetMessage().contains("use the Rewrite method in the JSON API");
}


/// NOLINTNEXTLINE(google-runtime-int)
long Client::RetryStrategy::CalculateDelayBeforeNextRetry(const Aws::Client::AWSError<Aws::Client::CoreErrors>&, long attemptedRetries) const
{
    chassert(attemptedRetries >= 0);
    uint64_t backoff_limited_pow = 1ul << std::clamp(attemptedRetries, 0l, 31l);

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
    return res;
}

/// NOLINTNEXTLINE(google-runtime-int)
long Client::RetryStrategy::GetMaxAttempts() const
{
    return config.max_retries + 1;
}

void Client::RetryStrategy::RequestBookkeeping(const Aws::Client::HttpResponseOutcome & httpResponseOutcome)
{
    if (!httpResponseOutcome.IsSuccess())
    {
        const auto & error = httpResponseOutcome.GetError();
        recordFailedAttempt(error);
        if (isRetryableError(error))
            LOG_TRACE(
                log,
                "Attempt {}/{} failed with a retryable error, HTTP response code: {}, error: {}",
                httpResponseOutcome.GetRetryCount() + 1,
                GetMaxAttempts(),
                error.GetResponseCode(),
                error.GetMessage());
    }
}

void Client::RetryStrategy::RequestBookkeeping(
    const Aws::Client::HttpResponseOutcome & httpResponseOutcome, const Aws::Client::AWSError<Aws::Client::CoreErrors> & lastError)
{
    if (httpResponseOutcome.IsSuccess())
        LOG_TRACE(
            log,
            "Attempt {}/{} succeeded with HTTP response code: {}; the previous attempt failed with HTTP response code: {}, error: {}",
            httpResponseOutcome.GetRetryCount() + 1,
            GetMaxAttempts(),
            httpResponseOutcome.GetResult()->GetResponseCode(),
            lastError.GetResponseCode(),
            lastError.GetMessage());
    RequestBookkeeping(httpResponseOutcome);
}

namespace
{

void verifyClientConfiguration(const Aws::Client::ClientConfiguration & client_config)
{
    if (!client_config.retryStrategy)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The S3 client can only be used with Client::RetryStrategy, define it in the client configuration");

    assert_cast<const Client::RetryStrategy &>(*client_config.retryStrategy);
}

void addAdditionalAMZHeadersToCanonicalHeadersList(
    Aws::AmazonWebServiceRequest & request,
    const NormalizedHTTPHeaderEntries & extra_headers
)
{
    for (const auto & header : extra_headers)
    {
        if (header.name.starts_with("x-amz-"))
        {
            request.SetAdditionalCustomHeaderValue(Aws::String(header.name), Aws::String(header.value));
        }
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
}

std::unique_ptr<Client> Client::create(
    size_t max_redirects_,
    ServerSideEncryptionKMSConfig sse_kms_config_,
    const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
    const PocoHTTPClientConfiguration & client_configuration,
    Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy sign_payloads,
    const ClientSettings & client_settings,
    const std::shared_ptr<ClientCache> & shared_cache)
{
    verifyClientConfiguration(client_configuration);
    return std::unique_ptr<Client>(
        new Client(max_redirects_, std::move(sse_kms_config_), credentials_provider, client_configuration, sign_payloads, client_settings, shared_cache));
}

std::unique_ptr<Client> Client::clone() const
{
    return cloneWithConfigurationOverride(this->client_configuration);
}

std::unique_ptr<Client> Client::cloneWithConfigurationOverride(const PocoHTTPClientConfiguration & client_configuration_override) const
{
    /// `retryStrategy` is the object the SDK retries with, and `ClientFactory::create` builds it from
    /// `retry_strategy`, so overriding only the latter would keep the retries of the client being cloned.
    auto config = client_configuration_override;
    config.validateRetryStrategy();
    auto retry_strategy = config.retry_strategy;
    /// As in `ClientFactory::create`: per-thread retries give way to the global coordination.
    if (config.s3_slow_all_threads_after_retryable_error)
        retry_strategy.max_retries = 1;
    config.retryStrategy = std::make_shared<Client::RetryStrategy>(retry_strategy);

    return std::unique_ptr<Client>(new Client(*this, config));
}

namespace
{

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

}

Client::Client(
    size_t max_redirects_,
    ServerSideEncryptionKMSConfig sse_kms_config_,
    const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider_,
    const PocoHTTPClientConfiguration & client_configuration_,
    Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy sign_payloads_,
    const ClientSettings & client_settings_,
    const std::shared_ptr<ClientCache> & shared_cache)
    : Aws::S3::S3Client(credentials_provider_, client_configuration_, sign_payloads_, client_settings_.use_virtual_addressing)
    , credentials_provider(credentials_provider_)
    , client_configuration(client_configuration_)
    , sign_payloads(sign_payloads_)
    , client_settings(client_settings_)
    , max_redirects(max_redirects_)
    , sse_kms_config(std::move(sse_kms_config_))
    , log(getLogger("S3Client"))
{
    auto * endpoint_provider = dynamic_cast<Aws::S3::Endpoint::S3DefaultEpProviderBase *>(accessEndpointProvider().get());
    endpoint_provider->GetBuiltInParameters().GetParameter("Region").GetString(explicit_region);
    endpoint_provider->GetBuiltInParameters().GetParameter("Endpoint").GetString(initial_endpoint);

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
            auto credentials = credentials_provider->GetAWSCredentials();
            if (credentials.IsEmpty())
                api_mode = ApiMode::GCS;
        }
    }

    LOG_TRACE(log, "API mode of the S3 client: {}", api_mode);

    logConfiguration();

    detect_region = provider_type == ProviderType::AWS && explicit_region == Aws::Region::AWS_GLOBAL;

    if (shared_cache)
        cache = shared_cache;
    else
        cache = std::make_shared<ClientCache>();
    ClientCacheRegistry::instance().registerClient(cache);

    ProfileEvents::increment(ProfileEvents::S3Clients);
}

Client::Client(
    const Client & other, const PocoHTTPClientConfiguration & client_configuration_)
    : Aws::S3::S3Client(other.credentials_provider, client_configuration_, other.sign_payloads,
                        other.client_settings.use_virtual_addressing)
    , initial_endpoint(other.initial_endpoint)
    , credentials_provider(other.credentials_provider)
    , client_configuration(client_configuration_)
    , sign_payloads(other.sign_payloads)
    , client_settings(other.client_settings)
    , explicit_region(other.explicit_region)
    , detect_region(other.detect_region)
    , provider_type(other.provider_type)
    , api_mode(other.api_mode)
    , max_redirects(other.max_redirects)
    , sse_kms_config(other.sse_kms_config)
    , log(getLogger("S3Client"))
{
    cache = other.cache;
    ClientCacheRegistry::instance().registerClient(cache);

    logConfiguration();

    ProfileEvents::increment(ProfileEvents::TinyS3Clients);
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

Aws::Auth::AWSCredentials Client::getCredentials() const
{
    return credentials_provider->GetAWSCredentials();
}

bool Client::checkIfCredentialsChanged(const Aws::S3::S3Error & error) const
{
    return error.GetExceptionName() == "AuthenticationRequired" || error.GetExceptionName() == "ExpiredToken";
}

bool Client::checkIfWrongRegionDefined(std::string_view bucket, const Aws::S3::S3Error & error, Aws::String & region) const
{
    if (detect_region)
        return false;

    if (error.GetResponseCode() == Aws::Http::HttpResponseCode::BAD_REQUEST && error.GetExceptionName() == "AuthorizationHeaderMalformed")
    {
        region = GetErrorMarshaller()->ExtractRegion(error);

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
        request.SetServerSideEncryption(Model::ServerSideEncryption::aws_kms);
        // If the key ID was specified but is empty, treat it as using the AWS managed key and omit the header
        if (!sse_kms_config.key_id->empty())
            request.SetSSEKMSKeyId(*sse_kms_config.key_id);
        if (sse_kms_config.encryption_context)
            request.SetSSEKMSEncryptionContext(*sse_kms_config.encryption_context);
        if (sse_kms_config.bucket_key_enabled)
            request.SetBucketKeyEnabled(*sse_kms_config.bucket_key_enabled);
    }
}

// Explicitly instantiate this method only for the request types that support KMS headers
template void Client::setKMSHeaders<CreateMultipartUploadRequest>(CreateMultipartUploadRequest & request) const;
template void Client::setKMSHeaders<CopyObjectRequest>(CopyObjectRequest & request) const;
template void Client::setKMSHeaders<PutObjectRequest>(PutObjectRequest & request) const;

Model::HeadObjectOutcome Client::HeadObject(HeadObjectRequest & request) const
{
    /// One exit for all attempts (initial, wrong-region, redirected), so a killed query is reported
    /// as a cancellation instead of the stale S3/network outcome.
    auto outcome = headObjectInternal(request);
    if (!outcome.IsSuccess())
        CurrentThread::checkIfNotCancelled();
    return outcome;
}

template <typename RequestType>
std::optional<S3::URI> Client::getURIForRequest(const RequestType & request) const
{
    const auto & bucket = request.GetBucket();
    if (auto uri = getURIForBucket(bucket); uri.has_value())
        return uri;

    auto regional_uri = getRegionalURIForGlobalEndpoint(
        initial_endpoint, bucket, request.getRegionOverride(), client_settings.use_virtual_addressing);
    if (!regional_uri)
        return std::nullopt;

    /// Checks the URL the request is resolved to: the SDK sends a bucket that is not a valid host label path style.
    const auto & remote_host_filter = client_configuration.remote_host_filter;
    const Poco::URI regional_endpoint(regional_uri->endpoint);
    if (!remote_host_filter.isBucketAllowed(regional_endpoint.getHost(), regional_endpoint.getPort(), String(bucket)))
    {
        auto resolved_request = request; // NOLINT(performance-unnecessary-copy-initialization): modified by overrideURI
        resolved_request.overrideURI(*regional_uri);
        auto & endpoint_provider = const_cast<Client &>(*this).accessEndpointProvider();
        auto resolved = endpoint_provider->ResolveEndpoint(resolved_request.GetEndpointContextParams());
        if (!resolved.IsSuccess())
        {
            LOG_DEBUG(log, "Sending requests for bucket {} to the global endpoint: cannot resolve the regional endpoint: {}",
                bucket, resolved.GetError().GetMessage());
            return std::nullopt;
        }
        const Poco::URI resolved_url(resolved.GetResult().GetURL().c_str());
        if (!remote_host_filter.checkURL(resolved_url, /*throw_on_error*/ false))
        {
            LOG_DEBUG(log, "Sending requests for bucket {} to the global endpoint: host {} is not allowed by remote_url_allow_hosts",
                bucket, resolved_url.getHost());
            return std::nullopt;
        }
    }

    return regional_uri;
}

Model::HeadObjectOutcome Client::headObjectInternal(HeadObjectRequest & request) const
{
    const auto & bucket = request.GetBucket();

    request.setApiMode(api_mode);

    if (isS3ExpressBucket())
        request.setIsS3ExpressBucket();

    addAdditionalAMZHeadersToCanonicalHeadersList(request, client_configuration.extra_headers);

    if (auto region = getRegionForBucket(bucket); !region.empty())
    {
        if (!detect_region)
            LOG_INFO(log, "Using region override {} for bucket {}", region, bucket);
        request.overrideRegion(std::move(region));
    }

    if (auto uri = getURIForRequest(request); uri.has_value())
        request.overrideURI(std::move(*uri));

    auto result = HeadObject(static_cast<const Model::HeadObjectRequest&>(request));
    if (result.IsSuccess())
        return result;

    const auto & error = result.GetError();

    Aws::String new_region;
    if (checkIfWrongRegionDefined(bucket, error, new_region))
    {
        request.overrideRegion(new_region);
        return Aws::S3::S3Client::HeadObject(request);
    }

    if (error.GetResponseCode() != Aws::Http::HttpResponseCode::MOVED_PERMANENTLY)
        return result;

    // maybe we detect a correct region
    if (!detect_region)
    {
        if (auto region = GetErrorMarshaller()->ExtractRegion(error); !region.empty())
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
            return *maybe_error;

        if (auto region = getRegionForBucket(bucket); !region.empty())
        {
            if (!detect_region)
                LOG_INFO(log, "Using region override {} for bucket {}", region, bucket);
            request.overrideRegion(std::move(region));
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

    /// The next call is NOT a recurcive call
    /// This is a virtuall call Aws::S3::S3Client::HeadObject(const Model::HeadObjectRequest&)
    return processRequestResult(
        HeadObject(static_cast<const Model::HeadObjectRequest&>(request)));
}

/// For each request, we wrap the request functions from Aws::S3::Client with doRequest
/// doRequest calls virtuall function from Aws::S3::Client while DB::S3::Client has not virtual calls for each request type

Model::GetObjectTaggingOutcome Client::GetObjectTagging(GetObjectTaggingRequest & request) const
{
    return processRequestResult(
        doRequest(request, [this](const Model::GetObjectTaggingRequest & req) { return GetObjectTagging(req); }));
}

Model::ListObjectsV2Outcome Client::ListObjectsV2(ListObjectsV2Request & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ true>(
        request, [this](Model::ListObjectsV2Request & req) { return ListObjectsV2(req); });
}

Model::ListObjectsOutcome Client::ListObjects(ListObjectsRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ true>(
        request, [this](Model::ListObjectsRequest & req) { return ListObjects(req); });
}

Model::GetObjectOutcome Client::GetObject(GetObjectRequest & request) const
{
    return processRequestResult(
        doRequest(request, [this](Model::GetObjectRequest & req) { return GetObject(req); }));
}

Model::AbortMultipartUploadOutcome Client::AbortMultipartUpload(AbortMultipartUploadRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::AbortMultipartUploadRequest & req) { return AbortMultipartUpload(req); });
}

Model::CreateMultipartUploadOutcome Client::CreateMultipartUpload(CreateMultipartUploadRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::CreateMultipartUploadRequest & req) { return CreateMultipartUpload(req); });
}

Client::ObjectWriter Client::findObjectWriter(
    const Aws::String & bucket, const Aws::String & key, const Aws::String & idempotency_id, bool warn_if_unproven,
    const PutObjectRequest * body_only_put) const
{
    if (idempotency_id.empty() && !body_only_put)
        return ObjectWriter::Unproven;

    Expect404ResponseScope scope; /// The object is absent whenever the write did not land.

    ProfileEvents::increment(ProfileEvents::S3HeadObject);
    if (isClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskS3HeadObject);

    /// Not `HeadObjectRequest().WithBucket(...)`: that returns the SDK's base, so `auto` drops our wrapper.
    HeadObjectRequest head_request;
    head_request.SetBucket(bucket);
    head_request.SetKey(key);

    auto head_outcome = HeadObject(head_request);

    const auto logs_level = warn_if_unproven ? LogsLevel::warning : LogsLevel::information;
    const auto priority = warn_if_unproven ? Poco::Message::PRIO_WARNING : Poco::Message::PRIO_INFORMATION;

    if (!head_outcome.IsSuccess())
    {
        LOG_IMPL(
            log, logs_level, priority,
            "There is no readable object at the key to prove the write by. Key: {}, Bucket: {}, HeadObject error: {}",
            key, bucket, head_outcome.GetError().GetMessage());
        return ObjectWriter::Unproven;
    }

    const auto & metadata = head_outcome.GetResult().GetMetadata();
    auto it = metadata.find(IDEMPOTENCY_ID_METADATA_KEY);
    if (!idempotency_id.empty() && it != metadata.end() && it->second == idempotency_id)
        return ObjectWriter::ThisWrite;

    if (body_only_put)
    {
        /// The HTTP client has read the body to its end, which leaves the stream failed.
        auto & body = *body_only_put->GetBody();
        body.clear();
        body.seekg(0);
        /// Not the SDK's MD5: it is unavailable under FIPS.
        MD5Hasher hasher;
        char chunk[4096];
        while (const size_t n = static_cast<size_t>(body.read(chunk, sizeof(chunk)).gcount()))
            hasher.update(chunk, n);
        const auto digest = hasher.finalize();
        const auto md5 = Aws::Utils::HashingUtils::HexEncode(
            Aws::Utils::ByteBuffer(reinterpret_cast<const unsigned char *>(digest.data()), digest.size()));
        const auto & head = head_outcome.GetResult();
        /// The ETag of an object written by one PUT is the MD5 of its bytes. S3 quotes it.
        if (body.eof() && (head.GetETag() == md5 || head.GetETag() == "\"" + md5 + "\"")
            && head.GetContentType() == body_only_put->GetContentType())
            return ObjectWriter::ThisWrite;
    }

    LOG_IMPL(log, logs_level, priority, "The object at the key is another write's. Key: {}, Bucket: {}", key, bucket);
    return ObjectWriter::AnotherWrite;
}

namespace
{

/// Whether a `HeadObject` of the key can prove the outcome of a failed write, and is worth its request.
template <typename RequestType>
bool shouldFindObjectWriter(const RequestType & request, const Aws::S3::S3Error & error)
{
    /// A replay over a landed attempt fails its own precondition, or finds its upload id consumed.
    if (isPreconditionFailure(error) || error.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_UPLOAD)
        return true;
    /// After another error only a conditional write checks, so that an unconditional write costs no request.
    return request.getAttemptsRecord().may_have_been_applied && (request.IfNoneMatchHasBeenSet() || request.IfMatchHasBeenSet());
}

}

template <typename RequestType, typename OutcomeType>
AttemptsRecord::Proof Client::proveFailedWrite(const RequestType & request, const OutcomeType & outcome, bool warn_if_unproven) const
{
    using Proof = AttemptsRecord::Proof;
    const auto & error = outcome.GetError();
    if (shouldFindObjectWriter(request, error))
    {
        /// A store that does not overwrite objects (Amazon S3 Tables) fails a replayed `PutObject` without conditions too,
        /// and a `PutObject` that sets nothing but the body is proven by its bytes.
        const PutObjectRequest * body_only_put = nullptr;
        if constexpr (std::is_same_v<RequestType, PutObjectRequest>)
        {
            /// Any other header sets a property of the object: metadata, a condition, encryption, a checksum...
            if (request.GetBody() && client_configuration.extra_headers.empty()
                && std::ranges::all_of(
                    request.GetRequestSpecificHeaders(), [](const auto & header) { return header.first == "content-length"; }))
                body_only_put = &request;
        }
        switch (findObjectWriter(request.GetBucket(), request.GetKey(), request.getIdempotencyId(), warn_if_unproven, body_only_put))
        {
            case ObjectWriter::ThisWrite:
                return Proof::Applied;
            case ObjectWriter::AnotherWrite:
                /// Only one write can create a key with `If-None-Match: *`, so this one cannot be applied, now or later.
                if (request.IfNoneMatchHasBeenSet())
                    return Proof::ConditionFailed;
                break;
            case ObjectWriter::Unproven:
                break;
        }
    }
    return Proof::None;
}

template <typename RequestType, typename RequestFn>
std::invoke_result_t<RequestFn, RequestType &> Client::publish(RequestType & request, RequestFn request_fn) const
{
    auto & attempts_record = request.getAttemptsRecord();
    attempts_record.startCall();
    auto outcome = [&]
    {
        RequestScope scope(&attempts_record);
        return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(request, std::move(request_fn));
    }();

    if (outcome.IsSuccess())
    {
        attempts_record.proof = AttemptsRecord::Proof::Applied;
        return outcome;
    }

    /// A replay of an applied attempt fails its own condition, or finds its upload id consumed, and so does a write over
    /// the object of another writer: only the stamped id tells them apart. A 412 can be an ordinary lost race, but an
    /// upload id that the server no longer has cannot, so its failed proof is a warning.
    const auto & error = outcome.GetError();
    attempts_record.proof = proveFailedWrite(request, outcome, error.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_UPLOAD);
    if (attempts_record.proof == AttemptsRecord::Proof::Applied)
    {
        LOG_INFO(
            log,
            "The object was written by an earlier attempt of this write ({}). Key: {}, Bucket: {}",
            error.GetExceptionName(), request.GetKey(), request.GetBucket());
        outcome = decltype(outcome)(std::decay_t<decltype(outcome.GetResult())>());
    }
    return outcome;
}

Model::CompleteMultipartUploadOutcome Client::CompleteMultipartUpload(CompleteMultipartUploadRequest & request) const
{
    auto outcome = publish(
        request, [this](Model::CompleteMultipartUploadRequest & req) { return CompleteMultipartUpload(req); });

    const auto & key = request.GetKey();
    const auto & bucket = request.GetBucket();

    if (outcome.IsSuccess() && provider_type == ProviderType::GCS && client_settings.gcs_issue_compose_request)
    {
        /// For GCS we will try to compose object at the end, otherwise we cannot do a native copy
        /// for the object (e.g. for backups)
        /// We don't care if the compose fails, because the upload was still successful, only the
        /// performance for copying the object will be affected
        S3::ComposeObjectRequest compose_req;
        compose_req.SetBucket(bucket);
        compose_req.SetKey(key);
        compose_req.SetComponentNames({key});
        compose_req.SetContentType("binary/octet-stream");
        auto compose_outcome = ComposeObject(compose_req);

        if (compose_outcome.IsSuccess())
            LOG_TRACE(log, "Composing object was successful");
        else
            LOG_INFO(
                log,
                "Failed to compose object. Message: {}, Key: {}, Bucket: {}",
                compose_outcome.GetError().GetMessage(), key, bucket);
    }

    return outcome;
}

Model::CopyObjectOutcome Client::CopyObject(CopyObjectRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::CopyObjectRequest & req) { return CopyObject(req); });
}

Model::PutObjectOutcome Client::PutObject(PutObjectRequest & request) const
{
    return publish(
        request,
        [this](Model::PutObjectRequest & req)
        {
            if (isGCSCreateIfAbsentWithHMAC(req))
                return putObjectWithGOOG4Signature(req);
            return PutObject(req);
        });
}

Model::PutObjectTaggingOutcome Client::PutObjectTagging(PutObjectTaggingRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](const Model::PutObjectTaggingRequest & req) { return PutObjectTagging(req); });
}

Model::UploadPartOutcome Client::UploadPart(UploadPartRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::UploadPartRequest & req) { return UploadPart(req); });
}

Model::UploadPartCopyOutcome Client::UploadPartCopy(UploadPartCopyRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::UploadPartCopyRequest & req) { return UploadPartCopy(req); });
}

Model::DeleteObjectOutcome Client::DeleteObject(DeleteObjectRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::DeleteObjectRequest & req) { Expect404ResponseScope scope; return DeleteObject(req); });
}

Model::DeleteObjectsOutcome Client::DeleteObjects(DeleteObjectsRequest & request) const
{
    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, [this](Model::DeleteObjectsRequest & req) { Expect404ResponseScope scope; return DeleteObjects(req); });
}

Client::ComposeObjectOutcome Client::ComposeObject(ComposeObjectRequest & request) const
{
    auto request_fn = [this](ComposeObjectRequest & req)
    {
        auto & endpoint_provider = const_cast<Client &>(*this).accessEndpointProvider();
        AWS_OPERATION_CHECK_PTR(endpoint_provider, ComposeObject, Aws::Client::CoreErrors, Aws::Client::CoreErrors::ENDPOINT_RESOLUTION_FAILURE);

        if (!req.BucketHasBeenSet())
        {
            AWS_LOGSTREAM_ERROR("ComposeObject", "Required field: Bucket, is not set")
            return ComposeObjectOutcome(Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::MISSING_PARAMETER, "MISSING_PARAMETER", "Missing required field [Bucket]", false));
        }

        if (!req.KeyHasBeenSet())
        {
            AWS_LOGSTREAM_ERROR("ComposeObject", "Required field: Key, is not set")
            return ComposeObjectOutcome(Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::MISSING_PARAMETER, "MISSING_PARAMETER", "Missing required field [Key]", false));
        }

        auto endpointResolutionOutcome = endpoint_provider->ResolveEndpoint(req.GetEndpointContextParams());
        AWS_OPERATION_CHECK_SUCCESS(endpointResolutionOutcome, ComposeObject, Aws::Client::CoreErrors, Aws::Client::CoreErrors::ENDPOINT_RESOLUTION_FAILURE, endpointResolutionOutcome.GetError().GetMessage());
        endpointResolutionOutcome.GetResult().AddPathSegments(req.GetKey());
        endpointResolutionOutcome.GetResult().SetQueryString("?compose");
        return ComposeObjectOutcome(MakeRequest(req, endpointResolutionOutcome.GetResult(), Aws::Http::HttpMethod::HTTP_PUT));
    };

    return doRequestWithRetryNetworkErrors</*IsReadMethod*/ false>(
        request, request_fn);
}

template <typename RequestType, typename RequestFn>
std::invoke_result_t<RequestFn, RequestType &>
Client::doRequest(RequestType & request, RequestFn request_fn) const
{
    /// With an empty key the SDK addresses the bucket itself, e.g. `DeleteObject` becomes `DeleteBucket`.
    if constexpr (requires { request.GetKey(); })
    {
        if (request.GetKey().empty())
            return std::invoke_result_t<RequestFn, RequestType &>(Aws::Client::AWSError<Aws::S3::S3Errors>(
                Aws::S3::S3Errors::MISSING_PARAMETER,
                "MISSING_PARAMETER",
                awsFormat("The object key is empty, so the request would address bucket {} itself", request.GetBucket()),
                /*isRetryable*/ false));
    }

    addAdditionalAMZHeadersToCanonicalHeadersList(request, client_configuration.extra_headers);
    const auto & bucket = request.GetBucket();
    request.setApiMode(api_mode);

    if (client_settings.is_s3express_bucket)
        request.setIsS3ExpressBucket();

    if (auto region = getRegionForBucket(bucket); !region.empty())
    {
        if (!detect_region)
            LOG_INFO(log, "Using region override {} for bucket {}", region, bucket);

        request.overrideRegion(std::move(region));
    }

    if (auto uri = getURIForRequest(request); uri.has_value())
        request.overrideURI(std::move(*uri));


    bool found_new_endpoint = false;

    std::optional<Stopwatch> expired_token_retry_watch;
    size_t expired_token_retries = 0;
    for (size_t attempt = 0; ; ++attempt)
    {
        chassert(attempt >= expired_token_retries);
        const size_t effective_redirect_attempt = attempt - expired_token_retries;
        if (effective_redirect_attempt > max_redirects)
            break;

        auto result = request_fn(request);
        if (result.IsSuccess())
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

        const auto & error = result.GetError();

        if (checkIfCredentialsChanged(error))
        {
            if (error.GetExceptionName() != "ExpiredToken")
            {
                credentials_provider->SetNeedRefresh();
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

            RetryStrategy retry_strategy(client_configuration.retry_strategy);
            const auto retry_delay_ms = static_cast<UInt64>(retry_strategy.CalculateDelayBeforeNextRetry(error, expired_token_retries));
            if (retry_delay_ms >= timeout_ms - elapsed_ms)
                return result;

            if (expired_token_retries == 0)
                LOG_INFO(log, "ExpiredToken on S3 request, refreshing credentials and retrying");
            ++expired_token_retries;
            credentials_provider->SetNeedRefresh();
            sleepForMilliseconds(retry_delay_ms);
            if (expired_token_retry_watch->elapsedMilliseconds() >= timeout_ms)
                return result;
            continue;
        }

        Aws::String new_region;
        if (checkIfWrongRegionDefined(bucket, error, new_region))
        {
            request.overrideRegion(new_region);
            if (auto uri = getURIForRequest(request); uri.has_value())
                request.overrideURI(std::move(*uri));
            continue;
        }

        /// IllegalLocationConstraintException may indicate that we are working with an opt-in region (e.g. me-south-1)
        /// In that case, we need to update the region and try again
        bool is_illegal_constraint_exception = error.GetExceptionName() == "IllegalLocationConstraintException";
        if (error.GetResponseCode() != Aws::Http::HttpResponseCode::MOVED_PERMANENTLY && !is_illegal_constraint_exception)
        {
            if (found_new_endpoint
                && error.GetResponseCode() != Aws::Http::HttpResponseCode::REQUEST_NOT_MADE
                && error.GetResponseCode() != Aws::Http::HttpResponseCode::NO_RESPONSE)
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
            if (auto region = GetErrorMarshaller()->ExtractRegion(error); !region.empty())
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
        auto new_uri = is_illegal_constraint_exception ? std::optional<S3::URI>(initial_endpoint) : getURIFromError(error);
        if (!new_uri)
            return result;

        if (Poco::URI(initial_endpoint.c_str()).getHost() == "s3.amazonaws.com") // Check if user didn't mention any region
            new_uri->addRegionToURI(request.getRegionOverride());

        if (!is_illegal_constraint_exception)
        {
            /// The SDK picks the addressing style of the retry itself (e.g. path-style for a bucket name
            /// that is not a valid host label, or a dotted one over HTTPS), so resolve the endpoint of
            /// the actual retry and validate that.
            auto redirected_request = request;
            redirected_request.overrideURI(*new_uri);
            checkURIForBucket(bucket, *new_uri, redirected_request.GetEndpointContextParams());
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
    /// S3 does retries network errors actually.
    /// But it does matter when errors occur.
    /// This code retries a specific case when
    /// network error happens when XML document is being read from the response body.
    /// Hence, the response body is a stream, network errors are possible at reading.
    /// S3 doesn't retry them.

    /// Not all requests can be retried in that way.
    /// Requests that read out response body to build the result are possible to retry.
    /// Requests that expose the response stream as an answer are not retried with that code. E.g. GetObject.

    addAdditionalAMZHeadersToCanonicalHeadersList(request, client_configuration.extra_headers);
    auto with_retries = [this, request_fn_ = std::move(request_fn)] (RequestType & request_)
    {
        chassert(client_configuration.retryStrategy);
        const Int64 max_attempts = client_configuration.retry_strategy.max_retries + 1;

        Int64 attempt_no = 1;
        std::invoke_result_t<RequestFn, RequestType &> outcome;

        auto net_exception_handler = [&]() -> bool /// return true if we should retry
        {
            /// First, and without allocating: the error handling below can throw, e.g. of memory, and the request may be
            /// applied already.
            recordAttemptThatMayHaveBeenApplied();
            fiu_do_on(FailPoints::s3_client_throw_in_network_error_handler,
                { throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Memory limit exceeded in the error handling (injected by failpoint)"); });

            incrementProfileEvents<IsReadMethod>(ProfileEvents::S3ReadRequestsErrors, ProfileEvents::S3WriteRequestsErrors);
            if (isClientForDisk())
                incrementProfileEvents<IsReadMethod>(ProfileEvents::DiskS3ReadRequestsErrors, ProfileEvents::DiskS3WriteRequestsErrors);

            tryLogCurrentException(log, fmt::format("Network error on S3 request, attempt {} of {}", attempt_no, max_attempts));

            outcome = Aws::Client::AWSError<Aws::Client::CoreErrors>(
                Aws::Client::CoreErrors::NETWORK_CONNECTION,
                /*name*/ "",
                /*message*/ awsFormat("All {} retry attempts failed. Last exception: {}", max_attempts, getCurrentExceptionMessage(false)),
                /*retryable*/ true);
            recordFailedAttempt(outcome.GetError());

            // network exceptions are always retryable, we could just return true here
            // but we have to check cancellation points for query, ShouldRetry method does it already
            return client_configuration.retryStrategy->ShouldRetry(outcome.GetError(), /*attemptedRetries*/ -1);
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
                updateNextTimeToRetryAfterRetryableError(outcome.GetError(), attempt_no - 1);

                // update ClickHouse-specific attempt number in the request
                // to help choose the right timeouts on the HTTP client which depends on retry attempt number
                auto clickhouse_request_attempt = getClickHouseAttemptNumber(request_);
                setClickHouseAttemptNumber(request_, clickhouse_request_attempt + attempt_no);
            }

            /// Slowing down due to a previously encountered retryable error, possibly from another thread.
            slowDownAfterRetryableError();

            try
            {
                outcome = request_fn_(request_);

                if (outcome.IsSuccess())
                    break;

                /// The SDK reported its attempts already. A client without the SDK loop (e.g. in tests) reports here.
                recordFailedAttempt(outcome.GetError());

                // do not increment S3ReadRequestsErrors/S3WriteRequestsErrors here, it has been accounted in IO/S3/PocoHTTPClient.cpp

                /// Unless retries are coordinated across threads, the SDK has already retried this error.
                if (!client_configuration.s3_slow_all_threads_after_retryable_error)
                    break;

                /// Retry attempts are managed by the outer loop, so the attemptedRetries argument can be ignored.
                if (!client_configuration.retryStrategy->ShouldRetry(outcome.GetError(), /*attemptedRetries*/ -1))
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
            catch (...)
            {
                /// Any other exception from inside an attempt, e.g. of memory, can come after its body was sent.
                recordAttemptThatMayHaveBeenApplied();
                throw;
            }
        }

        return outcome;
    };

    return doRequest(request, with_retries);
}

template <typename RequestResult>
RequestResult Client::processRequestResult(RequestResult && outcome) const
{
    if (outcome.IsSuccess() || !isClientForDisk())
        return std::forward<RequestResult>(outcome);

    if (outcome.GetError().GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY && !Expect404ResponseScope::is404Expected())
        CurrentMetrics::add(CurrentMetrics::DiskS3NoSuchKeyErrors);

    Aws::String enriched_message = awsFormat(
        "{} {}",
        outcome.GetError().GetMessage(),
        Expect404ResponseScope::is404Expected() ? "This error is expected for S3 disk."  : "This error happened for S3 disk.");

    auto error = outcome.GetError();
    error.SetMessage(enriched_message);

    return RequestResult(error);
}

void Client::updateNextTimeToRetryAfterRetryableError(const Aws::Client::AWSError<Aws::Client::CoreErrors> & error, Int64 attempt_no) const
{
    if (!client_configuration.s3_slow_all_threads_after_network_error && !client_configuration.s3_slow_all_threads_after_retryable_error)
        return;

    auto sleep_ms = client_configuration.retryStrategy->CalculateDelayBeforeNextRetry(error, attempt_no);
    /// Other S3 requests must wait until this time.
    UInt64 current_time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    UInt64 next_time_ms = current_time_ms + sleep_ms;
    UInt64 stored_next_time = next_time_to_retry_after_retryable_error;
    /// Update to a later retry time, but only if it's further in the future.
    while (stored_next_time < next_time_ms)
    {
        if (next_time_to_retry_after_retryable_error.compare_exchange_weak(stored_next_time, next_time_ms))
        {
            LOG_TRACE(log, "Updated next retry time to {} ms forward after a retryable error, HTTP response code: {}", sleep_ms, error.GetResponseCode());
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

void Client::BuildHttpRequest(const Aws::AmazonWebServiceRequest& request,
                      const std::shared_ptr<Aws::Http::HttpRequest>& httpRequest) const
{
    Aws::S3::S3Client::BuildHttpRequest(request, httpRequest);

    checkHttpRequestDestination(request, *httpRequest);

    if (api_mode == ApiMode::GCS)
        translateHeadersToGCS(*httpRequest);
}

SecretString Client::getGCSOAuthToken() const
{
    if (provider_type != ProviderType::GCS)
        return {};

    const auto & http_client = GetHttpClient();

    if (!http_client)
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
    Aws::S3::Model::HeadBucketRequest req;
    req.SetBucket(bucket);

    addAdditionalAMZHeadersToCanonicalHeadersList(req, client_configuration.extra_headers);

    std::string region;
    auto outcome = HeadBucket(req);
    if (outcome.IsSuccess())
    {
        const auto & result = outcome.GetResult();
        region = result.GetBucketRegion();
    }
    else
    {
        static const Aws::String region_header = "x-amz-bucket-region";
        const auto & headers = outcome.GetError().GetResponseHeaders();
        if (auto it = headers.find(region_header); it != headers.end())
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

std::optional<S3::URI> Client::getURIFromError(const Aws::S3::S3Error & error) const
{
    auto endpoint = GetErrorMarshaller()->ExtractEndpoint(error);
    if (endpoint.empty())
        return std::nullopt;

    auto & s3_client = const_cast<Client &>(*this);
    const auto * endpoint_provider = dynamic_cast<Aws::S3::Endpoint::S3DefaultEpProviderBase *>(s3_client.accessEndpointProvider().get());
    auto resolved_endpoint = endpoint_provider->ResolveEndpoint({});

    if (!resolved_endpoint.IsSuccess())
        return std::nullopt;

    auto uri = resolved_endpoint.GetResult().GetURI();
    uri.SetAuthority(endpoint);

    return S3::URI(uri.GetURIString());
}

// Do a list request because head requests don't have body in response
std::optional<Aws::S3::S3Error> Client::updateURIForBucketForHead(std::string_view bucket) const
{
    ListObjectsV2Request req;
    req.SetBucket(bucket);
    req.SetMaxKeys(1);
    auto result = ListObjectsV2(req);
    if (result.IsSuccess())
        return std::nullopt;

    return result.GetError();
}

std::optional<S3::URI> Client::getURIForBucket(std::string_view bucket) const
{
    std::lock_guard lock(cache->uri_cache_mutex);
    if (auto it = cache->uri_for_bucket_cache.find(bucket); it != cache->uri_for_bucket_cache.end())
        return it->second;

    return std::nullopt;
}

void Client::checkURIForBucket(
    std::string_view bucket, const S3::URI & uri, const Aws::Endpoint::EndpointParameters & endpoint_params) const
{
    Poco::URI endpoint_uri(uri.endpoint);
    if (client_configuration.remote_host_filter.isBucketAllowed(endpoint_uri.getHost(), endpoint_uri.getPort(), String(bucket)))
        return;

    auto & endpoint_provider = const_cast<Client &>(*this).accessEndpointProvider();
    auto resolved_endpoint = endpoint_provider->ResolveEndpoint(endpoint_params);
    /// The retry fails the same endpoint resolution before sending anything.
    if (!resolved_endpoint.IsSuccess())
        return;

    client_configuration.remote_host_filter.checkURL(Poco::URI(resolved_endpoint.GetResult().GetURL().c_str()));
}

void Client::checkHttpRequestDestination(const Aws::AmazonWebServiceRequest & request, const Aws::Http::HttpRequest & http_request) const
{
    const auto & remote_host_filter = client_configuration.remote_host_filter;
    /// Parse the destination exactly as `PocoHTTPClient::makeRequestInternalImpl` does, rather than
    /// copying the SDK's authority: the SDK does not stop the authority at characters such as `#`,
    /// so e.g. `127.0.0.2#s3.amazonaws.com` is a single SDK authority, but the transport connects to `127.0.0.2`.
    const Poco::URI destination(String(http_request.GetUri().GetURIString()));
    const String & host = destination.getHost();
    const UInt16 port = destination.getPort();

    if (remote_host_filter.checkURL(destination, /*throw_on_error*/ false))
        return;

    const auto endpoint_params = request.GetEndpointContextParams();

    String bucket;
    for (const auto & param : endpoint_params)
    {
        if (param.GetName() == "Bucket")
        {
            Aws::String value;
            param.GetString(value);
            bucket = value;
            break;
        }
    }

    if (!bucket.empty())
    {
        /// A path-style request goes to `<endpoint host>/<bucket>/<key>`. Accept it only when the bucket
        /// on the wire is the bucket of the request: an SDK authority rewrite keeps the original path, so a
        /// virtual-hosted request for `root` with key `secret/key` becomes a request for bucket `secret`.
        const String & path = destination.getPath();
        const String path_bucket_prefix = "/" + bucket;
        const bool path_addresses_bucket = path.starts_with(path_bucket_prefix)
            && (path.size() == path_bucket_prefix.size() || path[path_bucket_prefix.size()] == '/');
        if (path_addresses_bucket && remote_host_filter.isBucketAllowed(host, port, bucket))
            return;

        /// A virtual-hosted style request goes to `<bucket>.<endpoint host>`.
        if (host.starts_with(bucket + ".") && remote_host_filter.isBucketAllowed(host.substr(bucket.size() + 1), port, bucket))
            return;
    }

    /// The endpoint resolved for the request is either the configured one or a redirect target
    /// that `doRequest` has already validated. The SDK rewrites the authority of a retry itself
    /// when it follows a 301 response with a region hint (`AWSClient::AttemptExhaustively`),
    /// taking the new authority from an attacker-controllable `Location` header or `<Endpoint>`,
    /// so any other destination must pass `RemoteHostFilter` before the request is sent.
    auto & endpoint_provider = const_cast<Client &>(*this).accessEndpointProvider();
    auto resolved_endpoint = endpoint_provider->ResolveEndpoint(endpoint_params);
    if (resolved_endpoint.IsSuccess())
    {
        const Poco::URI resolved_uri(String(resolved_endpoint.GetResult().GetURL()));
        if (resolved_uri.getHost() == host && resolved_uri.getPort() == port)
            return;
    }

    remote_host_filter.checkURL(destination);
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

namespace
{

class NoDumpMemoryManager : public Aws::Utils::Memory::MemorySystemInterface
{
public:
    NoDumpMemoryManager() { Aws::Utils::Memory::InitializeAWSMemorySystem(*this); }

    void Begin() override {}
    void End() override {}
    void * AllocateMemory(std::size_t block_size, std::size_t alignment, const char *) override { return JemallocNoDumpArenas::allocate(block_size, alignment); }
    void FreeMemory(void * ptr) override { JemallocNoDumpArenas::deallocate(ptr); }
};

void * awsAllocatorAcquire(aws_allocator *, size_t size) noexcept
{
    return JemallocNoDumpArenas::allocate(size, 0, std::nothrow);
}

void awsAllocatorRelease(aws_allocator *, void * ptr) noexcept
{
    JemallocNoDumpArenas::deallocate(ptr);
}

void * cJSONMalloc(size_t size) noexcept
{
    return JemallocNoDumpArenas::allocate(size, 0, std::nothrow);
}

void cJSONFree(void * ptr) noexcept
{
    JemallocNoDumpArenas::deallocate(ptr);
}

NoDumpMemoryManager no_dump_memory_manager;

}

ClientFactory::ClientFactory()
{
    aws_options = Aws::SDKOptions{};

    aws_options.memoryManagementOptions.memoryManager = &no_dump_memory_manager;
    Aws::get_aws_allocator()->mem_acquire = awsAllocatorAcquire;
    Aws::get_aws_allocator()->mem_release = awsAllocatorRelease;

    aws_options.cryptoOptions = Aws::CryptoOptions{};
    aws_options.cryptoOptions.initAndCleanupOpenSSL = false;

    aws_options.httpOptions = Aws::HttpOptions{};
    aws_options.httpOptions.initAndCleanupCurl = false;
    aws_options.httpOptions.httpClientFactory_create_fn = []() { return std::make_shared<PocoHTTPClientFactory>(); };

    aws_options.loggingOptions = Aws::LoggingOptions{};
    /// Log level is set to Off by default, skipping calling logger_create_fn entirely.
    /// https://github.com/ClickHouse/aws-sdk-cpp/blob/22f694afbdc7e9766894998c3745e23f004f8b86/src/aws-cpp-sdk-core/include/aws/core/Aws.h#L31
    aws_options.loggingOptions.logLevel = Aws::Utils::Logging::LogLevel::Trace;
    aws_options.loggingOptions.logger_create_fn = []() { return std::make_shared<AWSLogger>(false); };

    aws_options.ioOptions = Aws::IoOptions{};
    /// We don't need to initialize TLS, because we use PocoHTTPClientFactory
    aws_options.ioOptions.tlsConnectionOptions_create_fn = []() { return nullptr; };

    Aws::InitAPI(aws_options);

    cJSON_AS4CPP_Hooks cjson_hooks{.malloc_fn = cJSONMalloc, .free_fn = cJSONFree};
    cJSON_AS4CPP_InitHooks(&cjson_hooks);
}

ClientFactory::~ClientFactory()
{
    Aws::ShutdownAPI(aws_options);
    Aws::Utils::Memory::InitializeAWSMemorySystem(no_dump_memory_manager);
}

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

        /// See Client::GeneratePresignedUrlWithSSEC().

        headers.push_back({Aws::S3::SSEHeaders::SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM,
            Aws::S3::Model::ServerSideEncryptionMapper::GetNameForServerSideEncryption(Aws::S3::Model::ServerSideEncryption::AES256)});

        headers.push_back({Aws::S3::SSEHeaders::SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY,
            server_side_encryption_customer_key_base64});

        headers.push_back({Aws::S3::SSEHeaders::SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5,
            Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateMD5(Aws::String(customer_key)))});
    }

    // These will be added after request signing
    client_configuration.extra_headers = std::move(headers);

    Aws::Auth::AWSCredentials credentials{Aws::String(access_key_id), Aws::String(secret_access_key), Aws::String(session_token)};

    // we need to force environment credentials if explicit credentials are empty and we have role_arn
    // this is a crutch because we know that we have environment credentials on our Cloud.
    // For user-facing requests (forbid_implicit_credentials) the same is done by getCredentialsProvider
    // itself, which allows the role_arn STS base while refusing the other server-managed sources.
    if (!credentials_configuration.forbid_implicit_credentials)
        credentials_configuration.use_environment_credentials =
            credentials_configuration.use_environment_credentials || (credentials.IsEmpty() && !credentials_configuration.role_arn.empty());

    /// The web identity credentials provider calls STS in the region of this S3 client,
    /// which `updateSchemeAndRegion` took from the `region` setting or from the endpoint.
    credentials_configuration.s3_client_region = client_configuration.region;

    auto credentials_provider = getCredentialsProvider(client_configuration, credentials, credentials_configuration);

    /// Only after the credentials providers have taken their copies of the configuration: their
    /// requests are helper traffic and must not be reported as the connection of a logged request.
    client_configuration.publish_connection_info = true;

    /// Disable per-thread retry loops if global retry coordination is in use.
    if (client_configuration.s3_slow_all_threads_after_retryable_error)
    {
        auto configuration = client_configuration.retry_strategy;
        configuration.max_retries = 1;
        client_configuration.retryStrategy = std::make_shared<Client::RetryStrategy>(configuration);
    }
    else
        client_configuration.retryStrategy = std::make_shared<Client::RetryStrategy>(client_configuration.retry_strategy);

    /// Use virtual addressing if endpoint is not specified.
    if (client_configuration.endpointOverride.empty())
        client_settings.use_virtual_addressing = true;

    return Client::create(
        client_configuration.s3_max_redirects,
        std::move(sse_kms_config),
        credentials_provider,
        client_configuration, // Client configuration.
        client_settings.is_s3express_bucket ? Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::RequestDependent
                                            : Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
        client_settings,
        shared_cache);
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

    config.scheme = Aws::Http::SchemeMapper::FromString(protocol.c_str());

    return config;
}

bool Client::isGCSCreateIfAbsentWithHMAC(const Model::PutObjectRequest & request) const
{
    return provider_type == ProviderType::GCS && api_mode == ApiMode::AWS && request.GetIfNoneMatch() == "*";
}

Model::PutObjectOutcome Client::putObjectWithGOOG4Signature(const Model::PutObjectRequest & request) const
{
    String body;
    if (const auto & body_stream = request.GetBody())
    {
        body_stream->clear();
        body_stream->seekg(0);
        body.assign(std::istreambuf_iterator<char>(*body_stream), std::istreambuf_iterator<char>());
    }

    const auto credentials = getCredentials();
    const auto & secret = credentials.GetAWSSecretKey();
    const auto & access_key = credentials.GetAWSAccessKeyId();
    if (secret.empty() || access_key.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "GCS conditional create of {} requires HMAC credentials", request.GetKey());

    std::time_t now = std::time(nullptr);
    struct tm tm_buf{};
    if (!gmtime_r(&now, &tm_buf))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "gmtime_r failed while signing a GCS create");

    char goog_date[32];
    if (strftime(goog_date, sizeof(goog_date), "%Y%m%dT%H%M%SZ", &tm_buf) == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "strftime failed while signing a GCS create");
    const String datestamp(goog_date, 8);

    const String payload_sha256 = encodeSHA256(body);
    const String payload_hash = hexString(payload_sha256.data(), payload_sha256.size());

    /// Only the host and the port of the endpoint, without user information.
    Poco::URI endpoint(initial_endpoint.c_str());
    endpoint.setUserInfo("");
    const String host = endpoint.getAuthority();
    const String path = fmt::format("/{}/{}", request.GetBucket(), request.GetKey());

    Aws::Http::HeaderValueCollection request_headers = request.GetHeaders();
    for (const auto & [name, value] : request.GetAdditionalCustomHeaders())
        request_headers.emplace(name, value);

    MapWithMemoryTracking<String, String> headers;
    for (const auto & [name, value] : translateHeadersToGCS(std::move(request_headers)))
        headers[boost::algorithm::to_lower_copy(String(name))] = boost::algorithm::trim_copy(String(value));

    headers.erase("content-length");
    headers["host"] = host;
    headers["x-goog-content-sha256"] = payload_hash;
    headers["x-goog-date"] = goog_date;

    String canonical_headers;
    String signed_headers;
    for (const auto & [name, value] : headers)
    {
        canonical_headers += fmt::format("{}:{}\n", name, value);
        if (!signed_headers.empty())
            signed_headers += ';';
        signed_headers += name;
    }

    const String canonical_request = fmt::format(
        "PUT\n{}\n\n{}\n{}\n{}",
        S3::encodeRequestPath(path),
        canonical_headers,
        signed_headers,
        payload_hash);

    /// `auto` / `s3` / `goog4_request` is the scope GCS accepts for an HMAC key.
    const String scope = fmt::format("{}/auto/s3/goog4_request", datestamp);
    const String canonical_request_sha256 = encodeSHA256(canonical_request);
    const String string_to_sign = fmt::format(
        "GOOG4-HMAC-SHA256\n{}\n{}\n{}",
        goog_date,
        scope,
        hexString(canonical_request_sha256.data(), canonical_request_sha256.size()));

    std::string key_secret = "GOOG4";
    key_secret.append(secret.data(), secret.size());
    const auto date_key = hmacSHA256(VectorWithMemoryTracking<uint8_t>(key_secret.begin(), key_secret.end()), datestamp);
    const auto region_key = hmacSHA256(date_key, "auto");
    const auto service_key = hmacSHA256(region_key, "s3");
    const auto signing_key = hmacSHA256(service_key, "goog4_request");
    const auto signature_bytes = hmacSHA256(signing_key, string_to_sign);

    const String authorization = fmt::format(
        "GOOG4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        access_key,
        scope,
        signed_headers,
        hexString(signature_bytes.data(), signature_bytes.size()));

    auto http_request = Aws::Http::CreateHttpRequest(
        Aws::String(endpoint.getScheme() + "://" + host + path),
        Aws::Http::HttpMethod::HTTP_PUT,
        Aws::Utils::Stream::DefaultResponseStreamFactoryMethod);

    auto payload = Aws::MakeShared<Aws::StringStream>("GCSCreateIfAbsent");
    payload->write(body.data(), static_cast<std::streamsize>(body.size()));
    payload->seekg(0);
    http_request->AddContentBody(payload);
    http_request->SetContentLength(Aws::String(std::to_string(body.size())));
    for (const auto & [name, value] : headers)
        if (name != "host")
            http_request->SetHeaderValue(Aws::String(name), Aws::String(value));
    http_request->SetHeaderValue("authorization", Aws::String(authorization));

    const auto & retry_strategy = client_configuration.retryStrategy;
    for (long retries = 0;; ++retries) // NOLINT(google-runtime-int)
    {
        /// `PocoHTTPClient` picks the adaptive timeouts from the attempt number, as `AWSClient` sets it. Not part of the signature.
        http_request->SetHeaderValue(Aws::Http::SDK_REQUEST_HEADER, awsFormat("attempt={}", retries + 1));
        auto response = GetHttpClient()->MakeRequest(http_request);
        Aws::Client::AWSError<Aws::Client::CoreErrors> error;
        if (!response)
        {
            error = Aws::Client::AWSError<Aws::Client::CoreErrors>(
                Aws::Client::CoreErrors::NETWORK_CONNECTION, "", awsFormat("GCS create of {} returned no response", request.GetKey()), true);
        }
        else if (!response->HasClientError() && response->GetResponseCode() == Aws::Http::HttpResponseCode::OK)
        {
            Model::PutObjectResult result;
            if (response->HasHeader("etag"))
                result.SetETag(response->GetHeader("etag"));
            return result;
        }
        else
        {
            error = BuildAWSError(response);
        }

        /// This loop bypasses `RetryStrategy::RequestBookkeeping`, so it records its attempts itself.
        recordFailedAttempt(error);
        if (!retry_strategy->ShouldRetry(error, retries))
            return Aws::S3::S3Error(error);

        GetHttpClient()->RetryRequestSleep(std::chrono::milliseconds(retry_strategy->CalculateDelayBeforeNextRetry(error, retries)));
    }
}

bool isS3ExpressEndpoint(const std::string & endpoint)
{
    /// On one hand this check isn't 100% reliable, on the other - all it will change is whether we attach checksums to the requests.
    return endpoint.contains("s3express");
}
}

}

#endif
