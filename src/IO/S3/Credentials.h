#pragma once

#include "config.h"
#include <base/types.h>
#include <IO/S3/getAvailabilityZone.h>
#include <optional>

#if USE_AWS_S3

#    include <IO/AWS/Credentials.h>
#    include <IO/AWS/Error.h>
#    include <IO/AWS/ResourceClient.h>
#    include <IO/AWS/ServiceClient.h>

#    include <IO/S3/PocoHTTPClient.h>
#    include <IO/S3Defines.h>
#    include <IO/StorageCredentialsProvider.h>

#    include <Common/Logger_fwd.h>
#    include <Common/VectorWithMemoryTracking.h>
#    include <Common/SecretString.h>

#    include <mutex>
#    include <vector>

class SipHash;
namespace DB::S3
{

/// In GCP metadata service can be accessed via DNS regardless of IPv4 or IPv6.
static inline constexpr char GCP_METADATA_SERVICE_ENDPOINT[] = "http://metadata.google.internal";


void setCredentialsProviderCacheMaxSize(size_t cache_size);

/// The endpoint of AWS STS in a region, such as `https://sts.eu-west-1.amazonaws.com`,
/// with the domain of the partition that the region belongs to.
String getSTSEndpointForRegion(std::string_view region, std::string_view scheme = "https");

/// When a provider has obtained its credentials, to tell when it is time to obtain them anew.
/// A provider guards it with its own mutex.
class CredentialsRefreshState
{
public:
    /// The credentials have just been obtained.
    void setLoaded();

    void setNeedRefresh() { last_loaded_ms = 0; }
    [[nodiscard]] bool isSetNeedRefresh() const { return last_loaded_ms == 0; }

    /// Also true if the credentials have not been obtained yet, or after `setNeedRefresh`.
    [[nodiscard]] bool isTimeToRefresh(Int64 reload_frequency_ms) const;

private:
    Int64 last_loaded_ms = 0;
};

/// The client of the instance metadata service of EC2 (IMDS).
class AWSEC2MetadataClient
{
public:
    static constexpr char EC2_SECURITY_CREDENTIALS_RESOURCE[] = "/latest/meta-data/iam/security-credentials";
    static constexpr char EC2_AVAILABILITY_ZONE_RESOURCE[] = "/latest/meta-data/placement/availability-zone";
    static constexpr char EC2_AVAILABILITY_ZONE_ID_RESOURCE[] = "/latest/meta-data/placement/availability-zone-id";
    static constexpr char EC2_IMDS_TOKEN_RESOURCE[] = "/latest/api/token";
    static constexpr char EC2_IMDS_TOKEN_HEADER[] = "x-aws-ec2-metadata-token";
    static constexpr char EC2_IMDS_TOKEN_TTL_DEFAULT_VALUE[] = "21600";
    static constexpr char EC2_IMDS_TOKEN_TTL_HEADER[] = "x-aws-ec2-metadata-token-ttl-seconds";

    AWSEC2MetadataClient(const PocoHTTPClientConfiguration & client_configuration, const char * endpoint_);

    AWSEC2MetadataClient & operator=(const AWSEC2MetadataClient & rhs) = delete;
    AWSEC2MetadataClient(const AWSEC2MetadataClient & rhs) = delete;

    /// The content of a resource, such as `/latest/meta-data/placement/availability-zone`.
    /// An empty string if the service has not given it.
    String getResource(const char * resource_path) const;

    /// The credentials of the role of the instance, as a JSON document, without a session token of the service (IMDSv1).
    /// An empty string if the service has not given them.
    String getDefaultCredentials() const;

    /// The same with a session token (IMDSv2). If the service responds but gives no token,
    /// the credentials are asked for without it.
    String getDefaultCredentialsSecurely() const;

    friend String getRunningAvailabilityZone(AZFacilities az_facility);

private:
    /// The token and the status of the response.
    std::pair<SecretString, int> getEC2MetadataToken() const;
    static String getAWSZoneID();
    static String getAWSZoneName();

    const String endpoint;
    const AWS::ResourceClient client;
    mutable std::mutex token_mutex;
    LoggerPtr logger;
};

std::shared_ptr<AWSEC2MetadataClient> createEC2MetadataClient(const PocoHTTPClientConfiguration & client_configuration);

/// Gets the credentials of the role of an EC2 instance from the metadata service, and keeps the last ones it has got.
class AWSEC2InstanceProfileConfigLoader
{
public:
    explicit AWSEC2InstanceProfileConfigLoader(const std::shared_ptr<AWSEC2MetadataClient> & client_, bool use_secure_pull_);

    /// Returns false if the service has given no credentials. The previous ones are kept then.
    bool load();

    [[nodiscard]] const AWS::Credentials & getCredentials() const { return credentials; }

private:
    std::shared_ptr<AWSEC2MetadataClient> client;
    bool use_secure_pull;
    AWS::Credentials credentials;
    LoggerPtr logger;
};

class AWSInstanceProfileCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    static AWS::CredentialsProviderPtr create(const PocoHTTPClientConfiguration & client_configuration, bool use_secure_pull);

    explicit AWSInstanceProfileCredentialsProvider(const std::shared_ptr<AWSEC2InstanceProfileConfigLoader> & config_loader);

    AWS::Credentials getCredentials() override;
    void setNeedRefresh() override;

    struct CacheKey
    {
        String endpoint;
        bool use_secure_pull;

        bool operator==(const CacheKey & rhs) const = default;

        void updateHash(SipHash & hash) const;
    };

private:
    void reload();

    std::shared_ptr<AWSEC2InstanceProfileConfigLoader> ec2_metadata_config_loader;
    Int64 load_frequency_ms;
    CredentialsRefreshState refresh_state;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;
};

struct ResolvedWebIdentitySettings
{
    /// `AWS_ROLE_ARN`
    String role_arn;
    /// `AWS_WEB_IDENTITY_TOKEN_FILE`
    String token_file;
    /// `AWS_ROLE_SESSION_NAME`
    String session_name;
    /// `AWS_DEFAULT_REGION`
    String tmp_region;
};

/// Web identity of the server, from the environment. A value that is not there comes from the AWS profile.
/// A `role_arn_` that is not empty replaces `AWS_ROLE_ARN`.
ResolvedWebIdentitySettings resolveWebIdentitySettingsFromEnvironmentAndProfile(std::string_view role_arn_);

/// Assumes a role with a web identity token, which is in a file that the platform keeps up to date:
/// this is how a pod of Kubernetes gets the role of its service account (IRSA).
class AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    static AWS::CredentialsProviderPtr
    create(DB::S3::PocoHTTPClientConfiguration & aws_client_configuration, uint64_t expiration_window_seconds_, std::string_view role_arn_ = {});

    /// True when a role ARN or `web_identity_token_file` is set (environment, profile, or non-empty `role_arn_` override).
    /// Used to decide whether to add web identity to the credentials chain so partial misconfiguration still surfaces `create` warnings.
    static bool isWebIdentityConfigured(std::string_view role_arn_ = {});

    /// The region of the STS endpoint: the region from `AWS_DEFAULT_REGION` or from the AWS profile if it is set,
    /// otherwise the region of the S3 client if it has the form of a region name, otherwise `us-east-1`.
    /// `client_region` is empty if the credentials are not for an S3 client, see `CredentialsConfiguration::s3_client_region`.
    static String resolveStsRegion(std::string_view configured_region, std::string_view client_region);

    /// Writes what it has resolved into `aws_client_configuration`: the scheme, the region,
    /// the endpoint from `AWS_ENDPOINT_URL_STS` and the retry strategy.
    explicit AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider(
        DB::S3::PocoHTTPClientConfiguration & aws_client_configuration,
        uint64_t expiration_window_seconds_,
        String role_arn_,
        String token_file_,
        String session_name_,
        String tmp_region,
        bool sts_region_is_from_s3_client);

    AWS::Credentials getCredentials() override;
    void setNeedRefresh() override;

    /// The STS endpoint which the next request for credentials is sent to.
    [[nodiscard]] String getStsEndpoint() const;

    struct CacheKey
    {
        String role_arn;
        String token_file;
        String session_name;
        String region;
        /// A provider keeps the filter of the S3 client which it was created for: it checks the STS endpoint against it,
        /// and so does its HTTP client with redirects. S3 clients with different filters do not share a provider,
        /// otherwise the one with a restricted list of hosts could get a provider which checks an unrestricted one,
        /// such as the filter of the S3 client for Keeper snapshots. Only the address is used, as the identity of the filter.
        const RemoteHostFilter * remote_host_filter = nullptr;

        bool operator==(const CacheKey & rhs) const = default;

        void updateHash(SipHash & hash) const;
    };

private:
    void reload();

    /// Sends `AssumeRoleWithWebIdentity` to the endpoint. Returns empty credentials if STS has not given any.
    [[nodiscard]] AWS::Credentials requestCredentials(const String & sts_endpoint, std::string_view token) const;

    std::unique_ptr<AWS::ResourceClient> client;

    String endpoint;

    /// Set if the region of the STS endpoint is taken from the S3 client. Then `endpoint` is used only while
    /// `remote_url_allow_hosts` allows it, and this endpoint, which is STS in `us-east-1`, is used otherwise.
    String endpoint_for_default_region;
    const RemoteHostFilter * remote_host_filter = nullptr;

    AWS::Credentials credentials;
    String role_arn;
    String token_file;
    String session_name;
    LoggerPtr logger;
    uint64_t expiration_window_seconds;
    CredentialsRefreshState refresh_state;
    std::mutex get_aws_credentials_mutex;
};

/// The credentials of a role of AWS IAM Identity Center (the former AWS SSO), for the profile that is signed in
/// with `aws sso login`: that command leaves an access token in a file, and the token is exchanged for the credentials.
class SSOCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    SSOCredentialsProvider(DB::S3::PocoHTTPClientConfiguration aws_client_configuration_, uint64_t expiration_window_seconds_);

    AWS::Credentials getCredentials() override;
    void setNeedRefresh() override;

private:
    struct BearerToken
    {
        SecretString token;
        AWS::TimePoint expiration;
    };

    /// The file that `aws sso login` writes for a session (`[sso-session name]`).
    struct CachedToken
    {
        SecretString access_token;
        AWS::TimePoint expires_at;
        SecretString refresh_token;
        String client_id;
        SecretString client_secret;
        String registration_expires_at;
        String region;
        String start_url;
    };

    void reload();

    /// The access token of a session. It is read from the file of the session once, and it is refreshed at the
    /// service, and written back to the file, when it is about to expire. An empty token if there is no usable one.
    BearerToken getSessionToken(const String & session_name);
    void refreshSessionToken(const String & session_name);

    /// A fiber reads and writes the file in thread mode.
    CachedToken loadSessionTokenFile(const String & session_name) const;
    bool writeSessionTokenFile(const String & session_name, const CachedToken & token) const;

    /// The access token of a profile without a session: the legacy format, which is not refreshed.
    SecretString loadAccessTokenFile(const String & sso_access_token_path);

    AWS::ResourceClient & getClient();

    std::unique_ptr<AWS::ResourceClient> client;
    AWS::Credentials credentials;

    // Profile description variables
    String profile_to_use;

    // The AWS region where the SSO directory for the given sso_start_url is hosted.
    // This is independent of the general region configuration and MUST NOT be conflated.
    String sso_region;
    // The expiration time of the accessToken.
    AWS::TimePoint expires_at;

    /// Access is serialized by `get_aws_credentials_mutex`.
    BearerToken session_token;
    AWS::TimePoint last_session_token_refresh_attempt;

    DB::S3::PocoHTTPClientConfiguration aws_client_configuration;
    uint64_t expiration_window_seconds;
    CredentialsRefreshState refresh_state;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;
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
    /// instead: they do not set it, and it is the default one, such as `AWS_REGION` or the region of the profile.
    std::string s3_client_region{};

    /// When set, the credentials come only from this provider, or are the base for `role_arn`.
    /// The client refreshes them and repeats the request when S3 rejects them.
    StorageCredentialsProviderPtr credentials_provider{};
};

/// The credentials that a container gets from an HTTP endpoint which the environment names: the task role of ECS
/// (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`) and the pod identity of EKS (`AWS_CONTAINER_CREDENTIALS_FULL_URI`).
class GeneralHTTPCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    static constexpr char AWS_ECS_CONTAINER_HOST[] = "169.254.170.2";
    static constexpr char AWS_EKS_CONTAINER_HOST[] = "169.254.170.23";
    static constexpr char AWS_EKS_CONTAINER_HOST_IPV6[] = "fd00:ec2::23";

    /// `relative_uri` is a path at the address of ECS; `absolute_uri` is used if `relative_uri` is empty.
    /// `auth_token` is sent in the `Authorization` header. If `auth_token_file_path` is not empty,
    /// the token is read from that file before every request instead.
    GeneralHTTPCredentialsProvider(
        const PocoHTTPClientConfiguration & client_configuration,
        const String & relative_uri,
        const String & absolute_uri,
        const String & auth_token = {},
        const String & auth_token_file_path = {});

    AWS::Credentials getCredentials() override;
    void setNeedRefresh() override;

    /// Whether the credentials may be asked for at this address: a token must not be sent to any address
    /// that the environment names. An address without TLS has to be the one of ECS or EKS, or a loopback one.
    static bool isEndpointAllowed(const String & relative_uri, const String & absolute_uri, const String & auth_token);

private:
    void reload();
    [[nodiscard]] bool expiresSoon() const;

    /// nullptr if the endpoint is not allowed. Then the provider has no credentials.
    std::unique_ptr<AWS::ResourceClient> client;
    String url;
    SecretString auth_token;
    String auth_token_file_path;

    AWS::Credentials credentials;
    CredentialsRefreshState refresh_state;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;
};

/// Asks its providers one by one, and remembers the one that has credentials.
class S3CredentialsProviderChain : public AWS::ICredentialsProvider
{
public:
    S3CredentialsProviderChain(
        const DB::S3::PocoHTTPClientConfiguration & configuration,
        const AWS::Credentials & credentials,
        const CredentialsConfiguration & credentials_configuration);

    AWS::Credentials getCredentials() override;
    void setNeedRefresh() override;

    [[nodiscard]] const VectorWithMemoryTracking<AWS::CredentialsProviderPtr> & getProviders() const { return providers; }

private:
    void addProvider(AWS::CredentialsProviderPtr provider);

    /// Not changed after the constructor.
    VectorWithMemoryTracking<AWS::CredentialsProviderPtr> providers;

    std::mutex mutex;
    AWS::CredentialsProviderPtr cached_provider;
};

/// STS `AssumeRole` or `AssumeRoleWithWebIdentity`.
class AssumeRoleRequest
{
public:
    AssumeRoleRequest(String role_arn_, String role_session_name_, String external_id_, String policy_, std::optional<String> web_identity_token_);

    [[nodiscard]] const char * getServiceRequestName() const { return usesWebIdentity() ? "AssumeRoleWithWebIdentity" : "AssumeRole"; }

    /// The token authenticates the request, so the request is sent unsigned.
    [[nodiscard]] bool usesWebIdentity() const { return web_identity_token.has_value(); }

    /// The parameters go into a form-encoded POST body. A session policy is too long for a URL.
    [[nodiscard]] String serializePayload() const;

private:
    String role_arn;
    String role_session_name;
    String external_id;
    String policy;
    std::optional<String> web_identity_token;
};

class AssumeRoleResult
{
public:
    /// Parses the XML document of a response. `result_node_name` is the request name plus `Result`.
    AssumeRoleResult(const String & response_body, const String & result_node_name);

    [[nodiscard]] const String & getAccessKeyID() const { return credentials.access_key_id; }

    [[nodiscard]] const SecretString & getSecretAccessKey() const { return credentials.secret_access_key; }

    [[nodiscard]] const SecretString & getSessionToken() const { return credentials.session_token; }

    /// The beginning of the epoch if the response had no expiration time: such credentials are obtained anew every time.
    [[nodiscard]] AWS::TimePoint getExpiration() const { return *credentials.expiration; }

    [[nodiscard]] const AWS::Credentials & getCredentials() const { return credentials; }

private:
    AWS::Credentials credentials;
};

using AssumeRoleOutcome = AWS::Outcome<AssumeRoleResult>;

/// The client of AWS STS for `AssumeRole`: a request that is signed with the credentials of the caller.
class AWSAssumeRoleClient
{
public:
    /// Builds a client with bounded retries and timeouts for the credential request.
    static std::shared_ptr<AWSAssumeRoleClient> create(
        const AWS::CredentialsProviderPtr & credentials_provider,
        const DB::S3::PocoHTTPClientConfiguration & client_configuration,
        std::string_view sts_endpoint_override = "");

    AWSAssumeRoleClient(
        const AWS::CredentialsProviderPtr & credentials_provider,
        const DB::S3::PocoHTTPClientConfiguration & client_configuration,
        std::string_view sts_endpoint_override = "");

    [[nodiscard]] AssumeRoleOutcome assumeRole(const AssumeRoleRequest & request) const;

    [[nodiscard]] const String & getEndpoint() const { return endpoint; }

private:
    String endpoint;
    /// Signs `AssumeRole` with the credentials of the caller.
    std::unique_ptr<AWS::ServiceClient> client;
    /// Sends `AssumeRoleWithWebIdentity` unsigned: the token authenticates it.
    std::unique_ptr<AWS::ServiceClient> unsigned_client;
};

class AwsAuthSTSAssumeRoleCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    static AWS::CredentialsProviderPtr create(
            std::string_view role_arn_,
            std::string_view session_name_,
            std::string_view external_id_,
            uint64_t expiration_window_seconds_,
            AWS::CredentialsProviderPtr credentials_provider,
            const DB::S3::PocoHTTPClientConfiguration & client_configuration,
            std::string_view sts_endpoint_override = {},
            StorageCredentialsProviderPtr base_credentials = nullptr);

    /// If `base_credentials_` is set, it has the credentials that sign the `AssumeRole` request. They are refreshed when STS
    /// rejects them, and the role is assumed again after each refresh.
    AwsAuthSTSAssumeRoleCredentialsProvider(
            String role_arn_,
            String session_name_,
            String external_id_,
            uint64_t expiration_window_seconds_,
            std::shared_ptr<AWSAssumeRoleClient> client_,
            StorageCredentialsProviderPtr base_credentials_ = nullptr);

    AWS::Credentials getCredentials() override;
    void setNeedRefresh() override;

    struct CacheKey
    {
        String role_arn;
        String session_name;
        String external_id;
        String endpoint;
        AWS::Credentials credentials;

        bool operator==(const CacheKey & rhs) const = default;

        void updateHash(SipHash & hash) const;
    };

private:
    void reload();

    String role_arn;
    String session_name;
    String external_id;
    uint64_t expiration_window_seconds;
    std::shared_ptr<AWSAssumeRoleClient> client;
    const StorageCredentialsProviderPtr base_credentials;
    /// The generation of `base_credentials` with which the role was assumed.
    UInt64 base_credentials_generation = 0;
    AWS::Credentials credentials;
    CredentialsRefreshState refresh_state;
    LoggerPtr logger;
    std::mutex get_aws_credentials_mutex;
};

StorageCredentials toStorageCredentials(AWS::Credentials credentials);

/// New credentials from an AWS credentials provider, such as a provider chain that assumes a role.
class AWSCredentialsSource final : public ICredentialsSource
{
public:
    explicit AWSCredentialsSource(AWS::CredentialsProviderPtr provider_)
        : provider(std::move(provider_))
    {
    }

    std::optional<StorageCredentials> fetch() override;

private:
    const AWS::CredentialsProviderPtr provider;
};

/// Whether the requests are authenticated with a token in the `Authorization` header, and so are not signed. The kind of the credentials never changes.
inline bool usesBearerToken(const StorageCredentialsProviderPtr & provider)
{
    return provider && std::holds_alternative<BearerToken>(provider->get().value);
}

AWS::CredentialsProviderPtr getCredentialsProvider(
    const DB::S3::PocoHTTPClientConfiguration & configuration,
    const AWS::Credentials & credentials,
    const CredentialsConfiguration & credentials_configuration);
}

#endif
