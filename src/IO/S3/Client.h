#pragma once

#include <optional>
#include <base/types.h>

#include "config.h"

namespace DB::S3
{

/// See https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-kms-encryption.html
/// Needed by S3Common.h even if USE_AWS_S3 is 0
struct ServerSideEncryptionKMSConfig
{
    // If key_id is non-null, enable SSE-KMS. If key_id is "", use the AWS managed key
    std::optional<String> key_id = std::nullopt;
    std::optional<String> encryption_context = std::nullopt;
    std::optional<bool> bucket_key_enabled = std::nullopt;

    bool operator==(const ServerSideEncryptionKMSConfig & other) const = default;
};

}

#if USE_AWS_S3

#include <Common/assert_cast.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/scope_guard.h>

#include <IO/S3/URI.h>
#include <IO/S3/Requests.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/ProviderType.h>
#include <Common/HashTable/Hash.h>

#include <aws/core/Aws.h>
#include <aws/core/client/DefaultRetryStrategy.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/S3ServiceClientModel.h>
#include <aws/core/client/AWSErrorMarshaller.h>
#include <aws/core/client/RetryStrategy.h>

namespace DB::S3
{

namespace Model = Aws::S3::Model;

struct ClientCache
{
    ClientCache() = default;

    ClientCache(const ClientCache & other);

    ClientCache(ClientCache && other) = delete;

    ClientCache & operator=(const ClientCache &) = delete;
    ClientCache & operator=(ClientCache &&) = delete;

    void clearCache();

    mutable std::mutex region_cache_mutex;
    UnorderedMapWithMemoryTracking<std::string, std::string, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>
        region_for_bucket_cache TSA_GUARDED_BY(region_cache_mutex);

    mutable std::mutex uri_cache_mutex;
    UnorderedMapWithMemoryTracking<std::string, URI, StringHashForHeterogeneousLookup, StringHashForHeterogeneousLookup::transparent_key_equal>
        uri_for_bucket_cache TSA_GUARDED_BY(uri_cache_mutex);
};

class ClientCacheRegistry
{
public:
    /// Defined out of line: a static local in a header-defined function gives every shared
    /// object its own copy.
    static ClientCacheRegistry & instance();

    void registerClient(const std::shared_ptr<ClientCache> & client_cache);
    void unregisterClient(ClientCache * client);
    void clearCacheForAll();
    std::shared_ptr<ClientCache> getOrCreateCacheForKey(const std::string & endpoint, const std::string & bucket);

    /// Returns the registered refcount for `client`, or 0 if it is not registered. For tests only.
    size_t getClientRefcountForTesting(ClientCache * client);

private:
    ClientCacheRegistry() = default;

    void pruneUnusedCachesLocked() TSA_REQUIRES(cache_by_key_mutex);

    std::mutex clients_mutex;
    UnorderedMapWithMemoryTracking<ClientCache *, std::pair<std::weak_ptr<ClientCache>, size_t>> client_caches TSA_GUARDED_BY(clients_mutex);
    std::mutex cache_by_key_mutex;
    UnorderedMapWithMemoryTracking<UInt128, std::shared_ptr<ClientCache>, UInt128Hash> cache_by_endpoint_bucket TSA_GUARDED_BY(cache_by_key_mutex);
};

bool isS3ExpressEndpoint(const std::string & endpoint);

/// Whether a failed attempt of a write can have been applied. Only a known answer that refuses the request before it is
/// applied proves that it was not. Any other answer, or no answer, proves nothing.
bool attemptMayHaveBeenApplied(Aws::Http::HttpResponseCode code, const Aws::String & exception_name);

/// Whether an attempt on the wire is a write with a precondition: a `PUT` or a `POST` with `If-None-Match`, `If-Match`, or
/// the GCS `x-goog-if-generation-match`.
bool isConditionalWriteAttempt(const Aws::Http::HttpRequest & request);

struct ClientSettings
{
    bool use_virtual_addressing = false;
    /// Should client send ComposeObject request after upload to GCS.
    ///
    /// Previously ComposeObject request was required to make Copy possible,
    /// but not anymore (see [1]).
    ///
    ///   [1]: https://cloud.google.com/storage/docs/release-notes#June_23_2023
    ///
    /// Ability to enable it preserved since likely it is required for old
    /// files.
    bool gcs_issue_compose_request = false;
    bool is_s3express_bucket = false;
};

/// Client that improves the client from the AWS SDK
/// - inject region and URI into requests so they are rerouted to the correct destination if needed
/// - automatically detect endpoint and regions for each bucket and cache them
///
/// For this client to work correctly both Client::RetryStrategy and Requests defined in <IO/S3/Requests.h> should be used.
///
/// To add support for new type of request
/// - ExtendedRequest should be defined inside IO/S3/Requests.h
/// - new method accepting that request should be defined in this Client (check other requests for reference)
/// - method handling the request from Aws::S3::S3Client should be left to private so we don't use it by accident
class Client : private Aws::S3::S3Client
{
public:
    class RetryStrategy;

    /// The state of one call of a request. The SDK reports every attempt of a call to the retry strategy on the fiber
    /// that sends it, but all requests share the strategy, and it gets no request, so it finds the state through the
    /// fiber, or the thread outside fibers. A fiber that waits for I/O lets other fibers run on its thread, so the state
    /// is fiber-local. `PocoHTTPClient` refuses a conditional attempt that runs without a record of its attempts. Scopes
    /// nest.
    class RequestScope
    {
    public:
        explicit RequestScope(AttemptsRecord * attempts_record_);
        ~RequestScope();

        RequestScope(const RequestScope &) = delete;
        RequestScope & operator=(const RequestScope &) = delete;

        /// The scope of the call that the current fiber sends, or null.
        static RequestScope * current();

        /// Where the attempts of a write that publishes an object are recorded, or null.
        AttemptsRecord * const attempts_record;

    private:
        RequestScope * const previous;
    };

    /// we use a factory method to verify arguments before creating a client because
    /// there are certain requirements on arguments for it to work correctly
    /// e.g. Client::RetryStrategy should be used
    static std::unique_ptr<Client> create(
            size_t max_redirects_,
            ServerSideEncryptionKMSConfig sse_kms_config_,
            const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
            const PocoHTTPClientConfiguration & client_configuration,
            Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy sign_payloads,
            const ClientSettings & client_settings,
            const std::shared_ptr<ClientCache> & shared_cache = nullptr);

    std::unique_ptr<Client> clone() const;

    std::unique_ptr<Client> cloneWithConfigurationOverride(const PocoHTTPClientConfiguration & client_configuration_override) const;

    Client & operator=(const Client &) = delete;

    Client(Client && other) = delete;
    Client & operator=(Client &&) = delete;

    ~Client() override;

    /// Returns the initial endpoint.
    const Aws::String & getInitialEndpoint() const { return initial_endpoint; }
    const Aws::String & getRegion() const { return explicit_region; }

    Aws::Auth::AWSCredentials getCredentials() const;

    /// We want to manually handle permanent moves (status code 301) because:
    /// - redirect location is written in XML format inside the response body something that doesn't exist for HEAD
    ///   requests so we need to manually find the correct location
    /// - we want to cache the new location to decrease number of roundtrips for future requests
    /// Other retries are processed with exponential backoff timeout
    /// which is limited and rundomly spread
    class RetryStrategy : public Aws::Client::RetryStrategy
    {
    public:
        explicit RetryStrategy(const PocoHTTPClientConfiguration::RetryStrategy & config_);

        /// NOLINTNEXTLINE(google-runtime-int)
        [[nodiscard]] bool ShouldRetry(const Aws::Client::AWSError<Aws::Client::CoreErrors>& error, long attemptedRetries) const override;

        /// NOLINTNEXTLINE(google-runtime-int)
        [[nodiscard]] long CalculateDelayBeforeNextRetry(const Aws::Client::AWSError<Aws::Client::CoreErrors>& error, long attemptedRetries) const override;

        /// NOLINTNEXTLINE(google-runtime-int)
        [[nodiscard]] long GetMaxAttempts() const override;

        void RequestBookkeeping(const Aws::Client::HttpResponseOutcome & httpResponseOutcome) override;
        void RequestBookkeeping(
            const Aws::Client::HttpResponseOutcome & httpResponseOutcome,
            const Aws::Client::AWSError<Aws::Client::CoreErrors> & lastError) override;

        /// Sometimes [1] GCS may suggest to use Rewrite over CopyObject, i.e.:
        ///
        ///     AWSError 'InternalError': Copy spanning locations and/or storage classes could not complete within 30 seconds. Please use the Rewrite method in the JSON API (https://cloud.google.com/storage/docs/json_api/v1/objects/rewrite) instead.
        ///
        /// Note, that GCS may return other errors (like EntityTooLarge), but
        /// those are not retriable by default S3 RetryStrategy.
        ///
        ///   [1]: https://github.com/ClickHouse/ClickHouse/issues/59660
        static bool useGCSRewrite(const Aws::Client::AWSError<Aws::Client::CoreErrors>& error);

    private:
        PocoHTTPClientConfiguration::RetryStrategy config;
        LoggerPtr log;
    };

    /// SSE-KMS headers MUST be signed, so they need to be added before the SDK signs the message
    /// (before sending the request with one of the methods below).
    /// Per the docs (https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-kms-encryption.html),
    /// the headers should only be set for PutObject, CopyObject, POST Object, and CreateMultipartUpload.
    template <typename RequestType>
    void setKMSHeaders(RequestType & request) const;

    Model::HeadObjectOutcome HeadObject(HeadObjectRequest & request) const;
    Model::GetObjectTaggingOutcome GetObjectTagging(GetObjectTaggingRequest & request) const;
    Model::ListObjectsV2Outcome ListObjectsV2(ListObjectsV2Request & request) const;
    Model::ListObjectsOutcome ListObjects(ListObjectsRequest & request) const;
    Model::GetObjectOutcome GetObject(GetObjectRequest & request) const;

    Model::AbortMultipartUploadOutcome AbortMultipartUpload(AbortMultipartUploadRequest & request) const;
    Model::CreateMultipartUploadOutcome CreateMultipartUpload(CreateMultipartUploadRequest & request) const;
    Model::CompleteMultipartUploadOutcome CompleteMultipartUpload(CompleteMultipartUploadRequest & request) const;

    Model::UploadPartOutcome UploadPart(UploadPartRequest & request) const;
    Model::UploadPartCopyOutcome UploadPartCopy(UploadPartCopyRequest & request) const;

    Model::CopyObjectOutcome CopyObject(CopyObjectRequest & request) const;
    Model::PutObjectOutcome PutObject(PutObjectRequest & request) const;
    Model::PutObjectTaggingOutcome PutObjectTagging(PutObjectTaggingRequest & request) const;
    Model::DeleteObjectOutcome DeleteObject(DeleteObjectRequest & request) const;
    Model::DeleteObjectsOutcome DeleteObjects(DeleteObjectsRequest & request) const;

    using ComposeObjectOutcome = Aws::Utils::Outcome<Aws::NoResult, Aws::S3::S3Error>;

    using Aws::S3::S3Client::EnableRequestProcessing;
    using Aws::S3::S3Client::DisableRequestProcessing;

    void BuildHttpRequest(const Aws::AmazonWebServiceRequest& request,
                          const std::shared_ptr<Aws::Http::HttpRequest>& httpRequest) const override;

    bool supportsMultiPartCopy() const;

    bool isS3ExpressBucket() const { return client_settings.is_s3express_bucket; }

    bool isClientForDisk() const
    {
        return client_configuration.group == HTTPConnectionGroupType::DISK;
    }

    ProviderType getProviderType() const { return provider_type; }

    bool isClientForGCS() const { return provider_type == ProviderType::GCS; }

    SecretString getGCSOAuthToken() const;

    ThrottlerPtr getPutRequestThrottler() const { return client_configuration.request_throttler.put_throttler; }
    ThrottlerPtr getGetRequestThrottler() const { return client_configuration.request_throttler.get_throttler; }

    std::string getRegionForBucket(std::string_view bucket, bool force_detect = false) const;

    const PocoHTTPClientConfiguration & getClientConfiguration() const { return client_configuration; }

    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> getCredentialsProvider() const { return credentials_provider; }

    /// For testing purposes only
    ClientCache * getRawCache() const { return cache.get(); }

    /// For testing purposes only
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> getCredentialsProviderForTesting() const { return credentials_provider; }

protected:
    // visible for testing
    Client(size_t max_redirects_,
           ServerSideEncryptionKMSConfig sse_kms_config_,
           const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider_,
           const PocoHTTPClientConfiguration & client_configuration,
           Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy sign_payloads,
           const ClientSettings & client_settings_,
           const std::shared_ptr<ClientCache> & shared_cache = nullptr);

private:
    Client(
        const Client & other, const PocoHTTPClientConfiguration & client_configuration);

    /// Leave regular functions private so we don't accidentally use them
    /// otherwise region and endpoint redirection won't work
    using Aws::S3::S3Client::HeadObject;
    using Aws::S3::S3Client::GetObjectTagging;
    using Aws::S3::S3Client::ListObjectsV2;
    using Aws::S3::S3Client::ListObjects;
    using Aws::S3::S3Client::GetObject;

    using Aws::S3::S3Client::AbortMultipartUpload;
    using Aws::S3::S3Client::CreateMultipartUpload;
    using Aws::S3::S3Client::CompleteMultipartUpload;
    using Aws::S3::S3Client::UploadPart;
    using Aws::S3::S3Client::UploadPartCopy;

    using Aws::S3::S3Client::CopyObject;
    using Aws::S3::S3Client::PutObject;
    using Aws::S3::S3Client::PutObjectTagging;
    using Aws::S3::S3Client::DeleteObject;
    using Aws::S3::S3Client::DeleteObjects;

    ComposeObjectOutcome ComposeObject(ComposeObjectRequest & request) const;

    template <typename RequestType, typename RequestFn>
    std::invoke_result_t<RequestFn, RequestType &>
    doRequest(RequestType & request, RequestFn request_fn) const;

    template <bool IsReadMethod, typename RequestType, typename RequestFn>
    std::invoke_result_t<RequestFn, RequestType &>
    doRequestWithRetryNetworkErrors(RequestType & request, RequestFn request_fn) const;

    void updateURIForBucket(std::string_view bucket, S3::URI new_uri) const;
    std::optional<S3::URI> getURIFromError(const Aws::S3::S3Error & error) const;
    std::optional<Aws::S3::S3Error> updateURIForBucketForHead(std::string_view bucket) const;

    Model::HeadObjectOutcome headObjectInternal(HeadObjectRequest & request) const;

    /// GCS ignores `If-None-Match` on PUT, and an AWS4-signed request cannot also carry
    /// `x-goog-if-generation-match` (GCS rejects the mix). So an HMAC create-if-absent is
    /// signed with GOOG4 instead, with generation 0, which succeeds only when the object does not exist.
    bool isGCSCreateIfAbsentWithHMAC(const Model::PutObjectRequest & request) const;
    Model::PutObjectOutcome putObjectWithGOOG4Signature(const Model::PutObjectRequest & request) const;

    /// Who wrote the object at `key`: this write, told by the `idempotency_id` in its metadata, or by the bytes and the
    /// content type of `body_only_put`, a request that sets nothing else on the object.
    enum class ObjectWriter : uint8_t
    {
        ThisWrite,
        AnotherWrite,
        /// No id and no body to compare, a failed `HeadObject`, or no object.
        Unproven,
    };

    /// One HeadObject. Logs a failed proof, at warning level if asked.
    ObjectWriter findObjectWriter(
        const Aws::String & bucket, const Aws::String & key, const Aws::String & idempotency_id,
        bool warn_if_unproven, const PutObjectRequest * body_only_put = nullptr) const;

    /// What the id proves about a failed write. `Applied` means that an earlier attempt of this write is applied.
    template <typename RequestType, typename OutcomeType>
    AttemptsRecord::Proof proveFailedWrite(const RequestType & request, const OutcomeType & outcome, bool warn_if_unproven) const;

    /// Sends a request that publishes an object, and records its outcome on the request. A failure that the id proves to
    /// answer an applied earlier attempt of this write is a success.
    template <typename RequestType, typename RequestFn>
    std::invoke_result_t<RequestFn, RequestType &> publish(RequestType & request, RequestFn request_fn) const;

    std::optional<S3::URI> getURIForBucket(std::string_view bucket) const;
    void checkURIForBucket(
        std::string_view bucket, const S3::URI & uri, const Aws::Endpoint::EndpointParameters & endpoint_params) const;
    /// Validates the destination of every transport attempt, including retries whose authority
    /// the SDK rewrote itself, against `RemoteHostFilter`. Throws `UNACCEPTABLE_URL`.
    void checkHttpRequestDestination(const Aws::AmazonWebServiceRequest & request, const Aws::Http::HttpRequest & http_request) const;

    /// The URI learned for the bucket of `request`, or else the regional endpoint for its region.
    template <typename RequestType>
    std::optional<S3::URI> getURIForRequest(const RequestType & request) const;

    bool checkIfWrongRegionDefined(std::string_view bucket, const Aws::S3::S3Error & error, Aws::String & region) const;
    void insertRegionOverride(std::string_view bucket, std::string_view region) const;

    /// Returns true if a specified error means that the credentials used are expired or may have changed.
    bool checkIfCredentialsChanged(const Aws::S3::S3Error & error) const;

    template <typename RequestResult>
    RequestResult processRequestResult(RequestResult && outcome) const;

    void updateNextTimeToRetryAfterRetryableError(const Aws::Client::AWSError<Aws::Client::CoreErrors> & error, Int64 attempt_no) const;
    void slowDownAfterRetryableError() const;

    void logConfiguration() const;
    Aws::String initial_endpoint;
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider;
    PocoHTTPClientConfiguration client_configuration;
    Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy sign_payloads;
    ClientSettings client_settings;

    Aws::String explicit_region;
    mutable bool detect_region = true;

    /// provider type can determine if some functionality is supported
    /// but for same provider, we would need to generate different headers depending on the
    /// mode
    /// E.g. GCS can work in AWS mode in some cases and accept headers with x-amz prefix
    ProviderType provider_type{ProviderType::UNKNOWN};
    ApiMode api_mode{ApiMode::AWS};

    mutable std::shared_ptr<ClientCache> cache;

    const size_t max_redirects;

    /// S3 requests must wait until this time because some s3 request fails with a retryable error.
    mutable std::atomic<UInt64> next_time_to_retry_after_retryable_error = 0;

    const ServerSideEncryptionKMSConfig sse_kms_config;

    LoggerPtr log;
};

class ClientFactory
{
public:
    static constexpr size_t AES256_KEY_BYTES = 32;

    ~ClientFactory();

    static ClientFactory & instance();

    std::unique_ptr<S3::Client> create(
        const PocoHTTPClientConfiguration & cfg,
        ClientSettings client_settings,
        std::string_view access_key_id,
        std::string_view secret_access_key,
        std::string_view server_side_encryption_customer_key_base64,
        ServerSideEncryptionKMSConfig sse_kms_config,
        NormalizedHTTPHeaderEntries headers,
        CredentialsConfiguration credentials_configuration,
        std::string_view session_token = {},
        const std::shared_ptr<ClientCache> & shared_cache = nullptr);

    PocoHTTPClientConfiguration createClientConfiguration(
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
        const String & protocol = "https");

    /// The configuration keeps a reference to the filter, so the filter must not be a temporary.
    PocoHTTPClientConfiguration createClientConfiguration(
        const String & force_region,
        const RemoteHostFilter && remote_host_filter,
        unsigned int s3_max_redirects,
        const PocoHTTPClientConfiguration::RetryStrategy & retry_strategy,
        bool s3_slow_all_threads_after_network_error,
        bool s3_slow_all_threads_after_retryable_error,
        bool enable_s3_requests_logging,
        HTTPConnectionGroupType group,
        std::optional<std::string> opt_disk_name,
        const HTTPRequestThrottler & request_throttler,
        const String & protocol = "https") = delete;

private:
    ClientFactory();

    Aws::SDKOptions aws_options;
    std::atomic<bool> s3_requests_logging_enabled;
};

}

#endif
