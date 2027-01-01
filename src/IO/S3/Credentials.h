#pragma once

#include "config.h"
#include <base/types.h>
#include <IO/S3/getAvailabilityZone.h>
#include <optional>

#if USE_AWS_S3

#    include <aws/core/auth/AWSCredentials.h>
#    include <aws/core/http/HttpRequest.h>
#    include <aws/core/endpoint/AWSEndpoint.h>
#    include <aws/core/AmazonSerializableWebServiceRequest.h>
#    include <aws/core/client/AWSErrorMarshaller.h>
#    include <aws/core/NoResult.h>
#    include <aws/s3/S3Errors.h>
#    include <aws/core/client/AWSXmlClient.h>
#    include <aws/core/auth/AWSCredentialsProvider.h>

#    include <aws/core/client/ClientConfiguration.h>
#    include <aws/core/internal/AWSHttpResourceClient.h>
#    include <aws/core/config/AWSProfileConfigLoader.h>
#    include <aws/core/auth/AWSCredentialsProviderChain.h>
#    include <aws/core/auth/GeneralHTTPCredentialsProvider.h>
#    include <aws/core/auth/bearer-token-provider/SSOBearerTokenProvider.h>

#    include <IO/S3/PocoHTTPClient.h>
#    include <IO/S3Defines.h>
#    include <IO/StorageCredentialsProvider.h>

class SipHash;
namespace DB::S3
{

/// In GCP metadata service can be accessed via DNS regardless of IPv4 or IPv6.
static inline constexpr char GCP_METADATA_SERVICE_ENDPOINT[] = "http://metadata.google.internal";


void setCredentialsProviderCacheMaxSize(size_t cache_size);

class AWSEC2MetadataClient : public Aws::Internal::AWSHttpResourceClient
{
public:
    static constexpr char EC2_SECURITY_CREDENTIALS_RESOURCE[] = "/latest/meta-data/iam/security-credentials";
    static constexpr char EC2_AVAILABILITY_ZONE_RESOURCE[] = "/latest/meta-data/placement/availability-zone";
    static constexpr char EC2_AVAILABILITY_ZONE_ID_RESOURCE[] = "/latest/meta-data/placement/availability-zone-id";
    static constexpr char EC2_IMDS_TOKEN_RESOURCE[] = "/latest/api/token";
    static constexpr char EC2_IMDS_TOKEN_HEADER[] = "x-aws-ec2-metadata-token";
    static constexpr char EC2_IMDS_TOKEN_TTL_DEFAULT_VALUE[] = "21600";
    static constexpr char EC2_IMDS_TOKEN_TTL_HEADER[] = "x-aws-ec2-metadata-token-ttl-seconds";

    /// See EC2MetadataClient.

    explicit AWSEC2MetadataClient(const Aws::Client::ClientConfiguration & client_configuration, const char * endpoint_);

    AWSEC2MetadataClient& operator =(const AWSEC2MetadataClient & rhs) = delete;
    AWSEC2MetadataClient(const AWSEC2MetadataClient & rhs) = delete;
    AWSEC2MetadataClient& operator =(const AWSEC2MetadataClient && rhs) = delete;
    AWSEC2MetadataClient(const AWSEC2MetadataClient && rhs) = delete;

    ~AWSEC2MetadataClient() override = default;

    using Aws::Internal::AWSHttpResourceClient::GetResource;

    virtual Aws::String GetResource(const char * resource_path) const;
    virtual Aws::String getDefaultCredentials() const;

    static Aws::String awsComputeUserAgentString();

    virtual Aws::String getDefaultCredentialsSecurely() const;

    virtual Aws::String getCurrentRegion() const;

    friend String getRunningAvailabilityZone(AZFacilities az_facility);

private:
    std::pair<Aws::String, Aws::Http::HttpResponseCode> getEC2MetadataToken(const Aws::String & user_agent_string) const;
    static String getAWSZoneID();
    static String getAWSZoneName();


    const Aws::String endpoint;
    mutable std::mutex token_mutex;
    mutable Aws::String token;
    LoggerPtr logger;
};

std::shared_ptr<AWSEC2MetadataClient> createEC2MetadataClient(const Aws::Client::ClientConfiguration & client_configuration);

class AWSEC2InstanceProfileConfigLoader : public Aws::Config::AWSProfileConfigLoader
{
public:
    explicit AWSEC2InstanceProfileConfigLoader(const std::shared_ptr<AWSEC2MetadataClient> & client_, bool use_secure_pull_);

    ~AWSEC2InstanceProfileConfigLoader() override = default;

protected:
    bool LoadInternal() override;

private:
    std::shared_ptr<AWSEC2MetadataClient> client;
    bool use_secure_pull;
    LoggerPtr logger;
};

class AWSInstanceProfileCredentialsProvider : public Aws::Auth::AWSCredentialsProvider
{
public:
    /// See InstanceProfileCredentialsProvider.

    static std::shared_ptr<Aws::Auth::AWSCredentialsProvider>
    create(const Aws::Client::ClientConfiguration & client_configuration, bool use_secure_pull);

    explicit AWSInstanceProfileCredentialsProvider(const std::shared_ptr<AWSEC2InstanceProfileConfigLoader> & config_loader);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

    struct CacheKey
    {
        String endpoint;
        bool use_secure_pull;

        bool operator==(const CacheKey & rhs) const = default;

        void updateHash(SipHash & hash) const;
    };

protected:
    void Reload() override;

private:
    Aws::Auth::AWSCredentials GetAWSCredentialsImpl();

    std::shared_ptr<AWSEC2InstanceProfileConfigLoader> ec2_metadata_config_loader;
    Int64 load_frequency_ms;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;
};

struct ResolvedWebIdentitySettings
{
    /// `AWS_ROLE_ARN`
    Aws::String role_arn;
    /// `AWS_WEB_IDENTITY_TOKEN_FILE`
    Aws::String token_file;
    /// `AWS_ROLE_SESSION_NAME`
    Aws::String session_name;
    /// `AWS_DEFAULT_REGION`
    Aws::String tmp_region;
};

/// Web identity of the server, from the environment. A value that is not there comes from the AWS profile.
/// A `role_arn_` that is not empty replaces `AWS_ROLE_ARN`.
ResolvedWebIdentitySettings resolveWebIdentitySettingsFromEnvironmentAndProfile(std::string_view role_arn_);

class AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider : public Aws::Auth::AWSCredentialsProvider
{
    /// See STSAssumeRoleWebIdentityCredentialsProvider.

public:
    static std::shared_ptr<Aws::Auth::AWSCredentialsProvider>
    create(DB::S3::PocoHTTPClientConfiguration & aws_client_configuration, uint64_t expiration_window_seconds_, std::string_view role_arn_ = {});

    /// True when a role ARN or `web_identity_token_file` is set (environment, profile, or non-empty `role_arn_` override).
    /// Used to decide whether to add web identity to the credentials chain so partial misconfiguration still surfaces `create` warnings.
    static bool isWebIdentityConfigured(std::string_view role_arn_ = {});

    /// The region of the STS endpoint: the region from `AWS_DEFAULT_REGION` or from the AWS profile if it is set,
    /// otherwise the region of the S3 client if it has the form of a region name, otherwise `us-east-1`.
    /// `client_region` is empty if the credentials are not for an S3 client, see `CredentialsConfiguration::s3_client_region`.
    static Aws::String resolveStsRegion(std::string_view configured_region, std::string_view client_region);

    explicit AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider(
        DB::S3::PocoHTTPClientConfiguration & aws_client_configuration,
        uint64_t expiration_window_seconds_,
        Aws::String role_arn_,
        Aws::String token_file_,
        Aws::String session_name_,
        Aws::String tmp_region,
        bool sts_region_is_from_s3_client);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

    /// The STS endpoint which the next request for credentials is sent to.
    Aws::String getStsEndpoint() const;

    struct CacheKey
    {
        Aws::String role_arn;
        Aws::String token_file;
        Aws::String session_name;
        Aws::String region;
        /// A provider keeps the filter of the S3 client which it was created for: it checks the STS endpoint against it,
        /// and so does its HTTP client with redirects. S3 clients with different filters do not share a provider,
        /// otherwise the one with a restricted list of hosts could get a provider which checks an unrestricted one,
        /// such as the filter of the S3 client for Keeper snapshots. Only the address is used, as the identity of the filter.
        const RemoteHostFilter * remote_host_filter = nullptr;

        bool operator==(const CacheKey & rhs) const = default;

        void updateHash(SipHash & hash) const;
    };

protected:
    bool IsTimeToRefresh(long reload_frequency) override; // NOLINT(google-runtime-int)
    bool IsSetNeedRefresh() override;
    void Reload() override;

private:
    /// The client to send the next request for credentials with.
    Aws::Internal::STSCredentialsClient & getClient() const;

    std::unique_ptr<Aws::Internal::STSCredentialsClient> client;

    /// Set if the region of the STS endpoint is taken from the S3 client. Then `client` is used only while
    /// `remote_url_allow_hosts` allows its endpoint, and this client, which calls STS in `us-east-1`, is used otherwise.
    std::unique_ptr<Aws::Internal::STSCredentialsClient> client_for_default_region;
    const RemoteHostFilter * remote_host_filter = nullptr;

    Aws::Auth::AWSCredentials credentials;
    Aws::String role_arn;
    Aws::String token_file;
    Aws::String session_name;
    Aws::String token;
    LoggerPtr logger;
    uint64_t expiration_window_seconds;
    std::atomic<Int64> last_loaded_ms{0};
    std::mutex get_aws_credentials_mutex;
};

class SSOCredentialsProvider : public Aws::Auth::AWSCredentialsProvider
{
public:
    SSOCredentialsProvider(DB::S3::PocoHTTPClientConfiguration aws_client_configuration_, uint64_t expiration_window_seconds_);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

private:
    /// Access is serialized by the enclosing provider's `get_aws_credentials_mutex`.
    class BearerTokenProvider : public Aws::Auth::SSOBearerTokenProvider
    {
    public:
        Aws::Auth::AWSBearerToken GetAWSBearerToken() override;
    };

    Aws::UniquePtr<Aws::Internal::SSOCredentialsClient> client;
    Aws::Auth::AWSCredentials credentials;

    // Profile description variables
    Aws::String profile_to_use;

    // The AWS account ID that temporary AWS credentials are resolved for.
    Aws::String sso_account_id;
    // The AWS region where the SSO directory for the given sso_start_url is hosted.
    // This is independent of the general region configuration and MUST NOT be conflated.
    Aws::String sso_region;
    // The expiration time of the accessToken.
    Aws::Utils::DateTime expires_at;
    // The SSO Token Provider
    BearerTokenProvider bearer_token_provider;

    DB::S3::PocoHTTPClientConfiguration aws_client_configuration;
    uint64_t expiration_window_seconds;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;

    void Reload() override;
    Aws::String loadAccessTokenFile(const Aws::String & sso_access_token_path);
};

struct CredentialsConfiguration
{
    bool use_environment_credentials = false;
    bool use_insecure_imds_request = false;
    uint64_t expiration_window_seconds = DEFAULT_EXPIRATION_WINDOW_SECONDS;
    bool no_sign_request = false;
    std::string role_arn{};
    std::string role_session_name{};
    std::string external_id{};
    std::string sts_endpoint_override{};
    std::string kms_role_arn{};

    /// When true, no server-managed credential source is resolved (environment/IMDS/IRSA/instance-profile/
    /// AWS-config providers and role_arn-based STS); only explicit credentials are honored. Defaults to true
    /// (fail closed): server-internal callers that legitimately use the server's credentials opt out explicitly.
    bool forbid_implicit_credentials = true;

    /// With `forbid_implicit_credentials`, build an anonymous client instead of throwing when a request would
    /// be refused. Set only when loading a persistent table from existing metadata (so it becomes inaccessible
    /// rather than aborting startup); never for user-issued queries, which must still be rejected.
    bool anonymous_fallback_for_server_credentials = false;

    /// Web identity of the server is `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`.
    /// All other credential sources are ignored. Overrides `forbid_implicit_credentials`.
    bool use_server_web_identity = false;

    /// The region of the S3 client: its `region` setting, or the region from its endpoint. Only `ClientFactory::create`
    /// sets it. If neither `AWS_DEFAULT_REGION` nor the AWS profile sets a region, the web identity credentials
    /// provider calls STS in this region instead of `us-east-1`.
    ///
    /// The other users of the credentials providers (the Glue and S3 Tables catalogs, `AWS_MSK_IAM` for Kafka) leave it
    /// empty, so STS is called in `us-east-1` for them. The `region` of their client configuration cannot be used
    /// instead: they do not set it, and it is what the AWS SDK picks, such as `AWS_REGION` or the region of the EC2 instance.
    std::string s3_client_region{};

    /// When set, the credentials come only from this provider, or are the base for `role_arn`.
    /// The client refreshes them and repeats the request when S3 rejects them.
    StorageCredentialsProviderPtr credentials_provider{};
};

class GeneralHTTPCredentialsProvider : public Aws::Auth::GeneralHTTPCredentialsProvider
{
public:
    using Aws::Auth::GeneralHTTPCredentialsProvider::GeneralHTTPCredentialsProvider;

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
};

class S3CredentialsProviderChain : public Aws::Auth::AWSCredentialsProviderChain
{
public:
    S3CredentialsProviderChain(
        const DB::S3::PocoHTTPClientConfiguration & configuration,
        const Aws::Auth::AWSCredentials & credentials,
        const CredentialsConfiguration & credentials_configuration);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

private:
    std::mutex mutex;
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> cached_provider;
};

/// STS `AssumeRole` or `AssumeRoleWithWebIdentity`.
class AssumeRoleRequest : public Aws::AmazonSerializableWebServiceRequest
{
public:
    AssumeRoleRequest(
        Aws::String role_arn_,
        Aws::String role_session_name_,
        Aws::String external_id_,
        Aws::String policy_,
        std::optional<Aws::String> web_identity_token_);

    Aws::Http::HeaderValueCollection GetHeaders() const override;

    const char * GetServiceRequestName() const override { return usesWebIdentity() ? "AssumeRoleWithWebIdentity" : "AssumeRole"; }

    /// The token authenticates the request, so the request is sent unsigned.
    bool usesWebIdentity() const { return web_identity_token.has_value(); }

    /// The parameters go into a form-encoded POST body, as the AWS SDK does. A session policy is too long for a URL.
    Aws::String SerializePayload() const override;

private:
    Aws::String role_arn;
    Aws::String role_session_name;
    Aws::String external_id;
    Aws::String policy;
    std::optional<Aws::String> web_identity_token;
};

class AssumeRoleResult
{
public:
    AssumeRoleResult() = default;

    /// `result_node_name` is the request name plus `Result`.
    AssumeRoleResult(const Aws::AmazonWebServiceResult<Aws::Utils::Xml::XmlDocument> & result, const std::string & result_node_name);

    [[nodiscard]] const Aws::String & getAccessKeyID() const { return access_key_id; }

    [[nodiscard]] const Aws::String & getSecretAccessKey() const { return secret_access_key; }

    [[nodiscard]] const Aws::String & getSessionToken() const { return session_token; }

    [[nodiscard]] const Aws::Utils::DateTime & getExpiration() const { return expiration; }

private:
    Aws::String access_key_id;
    Aws::String secret_access_key;
    Aws::String session_token;
    Aws::Utils::DateTime expiration;

    LoggerPtr log{getLogger("AssumeRoleResult")};
};

using AssumeRoleOutcome = Aws::Utils::Outcome<AssumeRoleResult, Aws::S3::S3Error>;

class AWSAssumeRoleClient : public Aws::Client::AWSXMLClient
{
public:
    /// Builds a client with bounded retries and timeouts for the credential request.
    static std::shared_ptr<AWSAssumeRoleClient> create(
        const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
        const DB::S3::PocoHTTPClientConfiguration & client_configuration,
        std::string_view sts_endpoint_override = "");

    AWSAssumeRoleClient(
        const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
        const Aws::Client::ClientConfiguration & client_configuration,
        std::string_view sts_endpoint_override = "");

    AssumeRoleOutcome assumeRole(const AssumeRoleRequest & request) const;

    const auto & getEndpoint() const { return endpoint; }

private:
    Aws::Endpoint::AWSEndpoint endpoint;
};

class AwsAuthSTSAssumeRoleCredentialsProvider : public Aws::Auth::AWSCredentialsProvider
{
public:
    static std::shared_ptr<Aws::Auth::AWSCredentialsProvider> create(
            std::string_view role_arn_,
            std::string_view session_name_,
            std::string_view external_id_,
            uint64_t expiration_window_seconds_,
            std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider,
            const DB::S3::PocoHTTPClientConfiguration & client_configuration,
            std::string_view sts_endpoint_override = {},
            StorageCredentialsProviderPtr base_credentials = nullptr);

    /// If `base_credentials_` is set, it has the credentials that sign the `AssumeRole` request. They are refreshed when STS
    /// rejects them, and the role is assumed again after each refresh.
    AwsAuthSTSAssumeRoleCredentialsProvider(
            Aws::String role_arn_,
            Aws::String session_name_,
            Aws::String external_id_,
            uint64_t expiration_window_seconds_,
            std::shared_ptr<AWSAssumeRoleClient> client_,
            StorageCredentialsProviderPtr base_credentials_ = nullptr);

    Aws::Auth::AWSCredentials GetAWSCredentials() override;
    void SetNeedRefresh() override;

    struct CacheKey
    {
        Aws::String role_arn;
        Aws::String session_name;
        Aws::String external_id;
        Aws::String endpoint;
        Aws::Auth::AWSCredentials credentials;

        bool operator==(const CacheKey & rhs) const = default;

        void updateHash(SipHash & hash) const;
    };

protected:
    void Reload() override;
private:
    Aws::String role_arn;
    Aws::String session_name;
    Aws::String external_id;
    uint64_t expiration_window_seconds;
    std::shared_ptr<AWSAssumeRoleClient> client;
    const StorageCredentialsProviderPtr base_credentials;
    /// The generation of `base_credentials` with which the role was assumed.
    UInt64 base_credentials_generation = 0;
    Aws::Auth::AWSCredentials credentials;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;
};

StorageCredentials toStorageCredentials(const Aws::Auth::AWSCredentials & credentials);

/// New credentials from a provider of the AWS SDK, such as a provider chain that assumes a role.
class AWSCredentialsSource final : public ICredentialsSource
{
public:
    explicit AWSCredentialsSource(std::shared_ptr<Aws::Auth::AWSCredentialsProvider> provider_)
        : provider(std::move(provider_))
    {
    }

    std::optional<StorageCredentials> fetch() override;

private:
    const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> provider;
};

/// Whether the requests are authenticated with a token in the `Authorization` header, and so are not signed. The kind of the credentials never changes.
inline bool usesBearerToken(const StorageCredentialsProviderPtr & provider)
{
    return provider && std::holds_alternative<BearerToken>(provider->get().value);
}

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> getCredentialsProvider(
    const DB::S3::PocoHTTPClientConfiguration & configuration,
    const Aws::Auth::AWSCredentials & credentials,
    const CredentialsConfiguration & credentials_configuration);
}

#endif
