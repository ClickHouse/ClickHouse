#pragma once

#include <optional>
#include <Common/MapWithMemoryTracking.h>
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
#include <IO/StorageCredentialsProvider.h>
#include <Common/StringHashForHeterogeneousLookup.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/scope_guard.h>

#include <IO/S3/URI.h>
#include <IO/S3/Requests.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/ProviderType.h>
#include <Common/HashTable/Hash.h>
#include <Common/Logger_fwd.h>
#include <Common/IThrottler.h>

#include <IO/AWS/Credentials.h>
#include <IO/AWS/HTTPClient.h>
#include <IO/AWS/Signer.h>

namespace DB::S3
{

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

/// The client of S3 and of the object storages that are compatible with it.
/// - builds, signs and sends the requests that are defined in <IO/S3/Requests.h>, and parses their results
/// - retries the errors that are worth it, with `Client::RetryStrategy`
/// - injects region and URI into requests so they are rerouted to the correct destination if needed
/// - automatically detects endpoint and regions for each bucket and caches them
///
/// To add support for new type of request
/// - the request and its result should be defined inside IO/S3/Requests.h
/// - new method accepting that request should be defined in this Client (check other requests for reference)
class Client
{
public:
    /// We want to manually handle permanent moves (status code 301) because:
    /// - redirect location is written in XML format inside the response body something that doesn't exist for HEAD
    ///   requests so we need to manually find the correct location
    /// - we want to cache the new location to decrease number of roundtrips for future requests
    /// Other retries are processed with exponential backoff timeout
    /// which is limited and rundomly spread
    class RetryStrategy : public AWS::IRetryStrategy
    {
    public:
        explicit RetryStrategy(const PocoHTTPClientConfiguration::RetryStrategy & config_);

        [[nodiscard]] bool shouldRetry(const AWS::Error & error, size_t attempted_retries) const override;
        [[nodiscard]] std::chrono::milliseconds getDelayBeforeNextRetry(const AWS::Error & error, size_t attempted_retries) const override;
        [[nodiscard]] size_t getMaxAttempts() const override;

        /// Sometimes [1] GCS may suggest to use Rewrite over CopyObject, i.e.:
        ///
        ///     AWSError 'InternalError': Copy spanning locations and/or storage classes could not complete within 30 seconds. Please use the Rewrite method in the JSON API (https://cloud.google.com/storage/docs/json_api/v1/objects/rewrite) instead.
        ///
        /// Note, that GCS may return other errors (like EntityTooLarge), but
        /// those are not retriable by default S3 RetryStrategy.
        ///
        ///   [1]: https://github.com/ClickHouse/ClickHouse/issues/59660
        static bool useGCSRewrite(const AWS::Error & error);

    private:
        PocoHTTPClientConfiguration::RetryStrategy config;
        LoggerPtr log;
    };

    /// we use a factory method to verify arguments before creating a client because
    /// there are certain requirements on arguments for it to work correctly
    static std::unique_ptr<Client> create(
            size_t max_redirects_,
            ServerSideEncryptionKMSConfig sse_kms_config_,
            const AWS::CredentialsProviderPtr & credentials_provider,
            const PocoHTTPClientConfiguration & client_configuration,
            const ClientSettings & client_settings,
            const std::shared_ptr<ClientCache> & shared_cache = nullptr,
            StorageCredentialsProviderPtr storage_credentials_provider = nullptr);

    std::unique_ptr<Client> clone() const;

    std::unique_ptr<Client> cloneWithConfigurationOverride(const PocoHTTPClientConfiguration & client_configuration_override) const;

    Client & operator=(const Client &) = delete;

    Client(Client && other) = delete;
    Client & operator=(Client &&) = delete;

    virtual ~Client();

    /// Returns the initial endpoint.
    const String & getInitialEndpoint() const { return initial_endpoint; }
    const String & getRegion() const { return explicit_region; }

    AWS::Credentials getCredentials() const;

    /// SSE-KMS headers MUST be signed, so they need to be added before the request is signed
    /// (before sending the request with one of the methods below).
    /// Per the docs (https://docs.aws.amazon.com/AmazonS3/latest/userguide/specifying-kms-encryption.html),
    /// the headers should only be set for PutObject, CopyObject, POST Object, and CreateMultipartUpload.
    template <typename RequestType>
    void setKMSHeaders(RequestType & request) const;

    Outcome<HeadObjectResult> headObject(HeadObjectRequest & request) const;
    Outcome<GetObjectTaggingResult> getObjectTagging(GetObjectTaggingRequest & request) const;
    Outcome<ListObjectsV2Result> listObjectsV2(ListObjectsV2Request & request) const;
    Outcome<ListObjectsResult> listObjects(ListObjectsRequest & request) const;
    Outcome<GetObjectResult> getObject(GetObjectRequest & request) const;

    Outcome<AbortMultipartUploadResult> abortMultipartUpload(AbortMultipartUploadRequest & request) const;
    Outcome<CreateMultipartUploadResult> createMultipartUpload(CreateMultipartUploadRequest & request) const;
    Outcome<CompleteMultipartUploadResult> completeMultipartUpload(CompleteMultipartUploadRequest & request) const;

    Outcome<UploadPartResult> uploadPart(UploadPartRequest & request) const;
    Outcome<UploadPartCopyResult> uploadPartCopy(UploadPartCopyRequest & request) const;

    Outcome<CopyObjectResult> copyObject(CopyObjectRequest & request) const;
    Outcome<PutObjectResult> putObject(PutObjectRequest & request) const;
    Outcome<PutObjectTaggingResult> putObjectTagging(PutObjectTaggingRequest & request) const;
    Outcome<DeleteObjectResult> deleteObject(DeleteObjectRequest & request) const;
    Outcome<DeleteObjectsResult> deleteObjects(DeleteObjectsRequest & request) const;

    /// While the processing is disabled, the requests fail at once and the waits between the attempts end.
    void enableRequestProcessing() const;
    void disableRequestProcessing() const;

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

    AWS::CredentialsProviderPtr getCredentialsProvider() const { return credentials_provider; }

    /// A hash of everything that authenticates the requests of the client. `std::nullopt` if it is not known.
    std::optional<String> getCredentialsIdentityForCacheKey() const;

    /// For testing purposes only
    ClientCache * getRawCache() const { return cache.get(); }

    /// For testing purposes only
    AWS::CredentialsProviderPtr getCredentialsProviderForTesting() const { return credentials_provider; }

protected:
    // visible for testing
    Client(size_t max_redirects_,
           ServerSideEncryptionKMSConfig sse_kms_config_,
           const AWS::CredentialsProviderPtr & credentials_provider_,
           const PocoHTTPClientConfiguration & client_configuration,
           const ClientSettings & client_settings_,
           const std::shared_ptr<ClientCache> & shared_cache = nullptr,
           StorageCredentialsProviderPtr storage_credentials_provider_ = nullptr);

    /// One request to the service and its parsed result, without what the public functions do around it:
    /// the choice of the endpoint and of the region, the retries of the network errors, the checks of
    /// the idempotency id. Virtual, so that a test can stand in for the service.
    virtual Outcome<HeadObjectResult> headObjectImpl(const HeadObjectRequest & request) const;
    virtual Outcome<GetObjectResult> getObjectImpl(const GetObjectRequest & request) const;
    virtual Outcome<ListObjectsV2Result> listObjectsV2Impl(const ListObjectsV2Request & request) const;
    virtual Outcome<PutObjectResult> putObjectImpl(const PutObjectRequest & request) const;
    virtual Outcome<CreateMultipartUploadResult> createMultipartUploadImpl(const CreateMultipartUploadRequest & request) const;
    virtual Outcome<UploadPartResult> uploadPartImpl(const UploadPartRequest & request) const;
    virtual Outcome<UploadPartCopyResult> uploadPartCopyImpl(const UploadPartCopyRequest & request) const;
    virtual Outcome<CompleteMultipartUploadResult> completeMultipartUploadImpl(const CompleteMultipartUploadRequest & request) const;
    virtual Outcome<AbortMultipartUploadResult> abortMultipartUploadImpl(const AbortMultipartUploadRequest & request) const;
    virtual Outcome<CopyObjectResult> copyObjectImpl(const CopyObjectRequest & request) const;

private:
    Client(
        const Client & other, const PocoHTTPClientConfiguration & client_configuration);

    using ComposeObjectOutcome = Outcome<ComposeObjectResult>;
    ComposeObjectOutcome composeObject(ComposeObjectRequest & request) const;

    /// Where a request goes and how it is signed.
    struct RequestTarget;

    /// Applies the rules of S3 for the endpoint: the host and the path for the bucket (as a part of the name
    /// of the host or as the first segment of the path), and the region and the service of the signature.
    /// `uri_override` is the endpoint that was learned for the bucket, instead of the one of the client.
    /// `without_s3express_session`: a request to a directory bucket is signed with the credentials of the client,
    /// not with the credentials of a session, see `is_signed_without_s3express_session`.
    Outcome<RequestTarget> resolveRequestTarget(
        const String & bucket, const String & region_override, const S3::URI * uri_override, bool without_s3express_session) const;

    /// Completes the HTTP request that a request of S3 made of itself: the host and the path, with the bucket
    /// and the key (nullptr if the request has no key) percent-encoded once, the additional headers,
    /// the digest of the body, and the length of the body. Everything but the signature.
    void prepareHTTPRequest(
        AWS::HTTPRequest & http_request,
        const Request & request,
        const RequestTarget & target,
        const String * key,
        bool body_checksum_required,
        bool translate_to_gcs) const;

    /// Signs the request, sends it, and retries it as the retry strategy tells: one request of S3 from its first
    /// attempt to the last one. Returns the response if its status tells a success; the body is not read yet.
    Outcome<AWS::HTTPResponse> sendHTTPRequest(AWS::HTTPRequest & http_request, const RequestTarget & target, const Request & request) const;

    /// Makes the HTTP request of a request of S3 and sends it with `sendHTTPRequest`.
    template <typename RequestType>
    Outcome<AWS::HTTPResponse> sendRequest(const RequestType & request) const;

    /// The same, and parses the result.
    template <typename RequestType, typename ResultType>
    Outcome<ResultType> makeRequest(const RequestType & request) const;

    template <typename RequestType, typename RequestFn>
    std::invoke_result_t<RequestFn, RequestType &>
    doRequest(RequestType & request, RequestFn request_fn) const;

    template <bool IsReadMethod, typename RequestType, typename RequestFn>
    std::invoke_result_t<RequestFn, RequestType &>
    doRequestWithRetryNetworkErrors(RequestType & request, RequestFn request_fn) const;

    void updateURIForBucket(std::string_view bucket, S3::URI new_uri) const;
    std::optional<S3::URI> getURIFromError(const Error & error) const;
    std::optional<Error> updateURIForBucketForHead(std::string_view bucket) const;

    Outcome<HeadObjectResult> headObjectInternal(HeadObjectRequest & request) const;

    /// GCS ignores `If-None-Match` on PUT, and an AWS4-signed request cannot also carry
    /// `x-goog-if-generation-match` (GCS rejects the mix). So an HMAC create-if-absent is
    /// signed with GOOG4 instead, with generation 0, which succeeds only when the object does not exist.
    bool isGCSCreateIfAbsentWithHMAC(const PutObjectRequest & request) const;
    Outcome<PutObjectResult> putObjectWithGOOG4Signature(const PutObjectRequest & request) const;

    /// True only if the object at `key` already is what this write leaves there: it carries `idempotency_id`, i.e.
    /// whoever set it wrote the object, or it has the bytes and the content type of `body_only_put`, a request that
    /// sets nothing else on the object. One HeadObject. Logs a failed proof, at warning level if asked.
    bool isWriteAlreadyApplied(
        const String & bucket, const String & key, const String & idempotency_id,
        bool warn_if_unproven, const PutObjectRequest * body_only_put = nullptr) const;

    std::optional<S3::URI> getURIForBucket(std::string_view bucket) const;
    /// Validates the target that a retry of a request for `bucket` to the redirect target `uri` is sent to,
    /// against `RemoteHostFilter`. Throws `UNACCEPTABLE_URL`.
    void checkURIForBucket(const String & bucket, const S3::URI & uri, const String & region_override) const;

    /// The URI learned for the bucket of `request`, or else the regional endpoint for its region.
    std::optional<S3::URI> getURIForRequest(const Request & request) const;

    bool checkIfWrongRegionDefined(std::string_view bucket, const Error & error, String & region) const;
    void insertRegionOverride(std::string_view bucket, std::string_view region) const;

    /// Returns true if a specified error means that the credentials used are expired or may have changed.
    bool checkIfCredentialsChanged(const Error & error) const;
    /// The generation of the credentials with which the next request is made, see `StorageCredentialsProvider`.
    UInt64 getStorageCredentialsGeneration() const;
    /// Returns whether to repeat the request because there are new credentials after S3 rejected the ones of `generation`.
    bool refreshCredentialsIfRejected(const Error & error, UInt64 generation) const;

    template <typename RequestResult>
    RequestResult processRequestResult(RequestResult && outcome) const;

    void updateNextTimeToRetryAfterRetryableError(const Error & error, Int64 attempt_no) const;
    void slowDownAfterRetryableError() const;

    /// The credentials of a session with a directory bucket of S3 Express One Zone. They are obtained with
    /// `CreateSession`, are kept until they are about to expire, and sign the requests to the bucket.
    /// `request` is the request that needs them: the session is created at the same endpoint and region.
    Outcome<AWS::Credentials> getS3ExpressSessionCredentials(const Request & request) const;

    void logConfiguration() const;

    /// Asks the provider for the credentials when the client is made, not when it sends its first request
    /// (the signer of the AWS SDK did the same to prepare its signing key). A provider that has to ask a service,
    /// such as STS or the instance metadata, asks it here, on the thread that makes the client: the first request,
    /// which can be sent from a fiber or close to the deadline of a query, finds the credentials ready.
    void obtainCredentialsOnCreation() const;

    String initial_endpoint;
    AWS::CredentialsProviderPtr credentials_provider;
    /// If set, the credentials of the client come from it, and the client refreshes them when S3 rejects them.
    const StorageCredentialsProviderPtr storage_credentials_provider;
    PocoHTTPClientConfiguration client_configuration;
    ClientSettings client_settings;

    /// Sends the requests. Every client has its own, so that disabling the processing of requests
    /// of one client does not stop the others.
    std::shared_ptr<PocoHTTPClient> http_client;
    AWS::RetryStrategyPtr retry_strategy;

    String explicit_region;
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

    /// The difference between the clock of the service and the local one, as the last response has shown it.
    /// The requests are signed for the time of the service: a signature for another time is rejected.
    mutable std::atomic<Int64> clock_skew_ms = 0;

    const ServerSideEncryptionKMSConfig sse_kms_config;

    /// The session credentials of S3 Express One Zone by the name of the bucket.
    mutable std::mutex s3express_sessions_mutex;
    mutable MapWithMemoryTracking<String, AWS::Credentials, std::less<>> s3express_sessions TSA_GUARDED_BY(s3express_sessions_mutex);

    LoggerPtr log;
};

class ClientFactory
{
public:
    static constexpr size_t AES256_KEY_BYTES = 32;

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
};

}

#endif
