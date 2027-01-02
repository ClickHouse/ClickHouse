#include <atomic>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/getAvailabilityZone.h>
#include <IO/S3Common.h>
#include <Common/Exception.h>
#include <Common/NameResolutionFilter.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/NoDumpAllocator.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/EnumReflection.h>
#include <base/clickhouseGetEnv.h>
#include <boost/algorithm/string/join.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <Server/CloudPlacementInfo.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
}

namespace S3
{
    std::string tryGetRunningAvailabilityZone(AZFacilities az_facility)
    {
        try
        {
            return getRunningAvailabilityZone(az_facility);
        }
        catch (...)
        {
            tryLogCurrentException("tryGetRunningAvailabilityZone");
            return "";
        }
    }
}

}

#if USE_AWS_S3

#    include <fmt/format.h>

#    include <aws/core/Region.h>
#    include <aws/core/client/ClientConfiguration.h>
#    include <aws/s3/S3ErrorMarshaller.h>
#    include <aws/core/endpoint/AWSEndpoint.h>
#    include <aws/core/utils/xml/XmlSerializer.h>
#    include <aws/core/Version.h>
#    include <aws/core/platform/OSVersionInfo.h>
#    include <aws/core/auth/STSCredentialsProvider.h>
#    include <aws/core/auth/signer/AWSNullSigner.h>
#    include <aws/core/platform/Environment.h>
#    include <aws/core/client/SpecifiedRetryableErrorsRetryStrategy.h>
#    include <aws/core/utils/json/JsonSerializer.h>
#    include <aws/core/utils/logging/LogMacros.h>
#    include <aws/core/utils/UUID.h>
#    include <aws/core/utils/DateTime.h>
#    include <aws/core/http/HttpClientFactory.h>

#    include <aws/core/utils/HashingUtils.h>
#    include <aws/core/utils/StringUtils.h>
#    include <aws/core/utils/memory/stl/AWSStringStream.h>
#    include <aws/core/platform/FileSystem.h>

#    include <Common/logger_useful.h>
#    include <Common/Concepts.h>
#    include <Common/SipHash.h>
#    include <Common/ProfileEvents.h>
#    include <Common/re2.h>
#    include <IO/S3/PocoHTTPClient.h>
#    include <IO/S3/Client.h>
#    include <Common/Silk/FiberScheduler.h>

#    include <fstream>

#    include <boost/algorithm/string/split.hpp>
#    include <boost/algorithm/string/classification.hpp>
#    include <Poco/Exception.h>
#    include <Poco/URI.h>
#    include <Poco/Net/HTTPClientSession.h>
#    include <Poco/Net/HTTPRequest.h>
#    include <Poco/Net/HTTPResponse.h>

namespace ProfileEvents
{
    extern const Event S3CachedCredentialsProvidersReused;
    extern const Event S3CachedCredentialsProvidersAdded;
}

namespace CurrentMetrics
{
    extern const Metric S3CachedCredentialsProviders;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int AWS_ERROR;
    extern const int GCP_ERROR;
    extern const int ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
    extern const int S3_ERROR;
}

namespace S3
{

ResolvedWebIdentitySettings resolveWebIdentitySettingsFromEnvironmentAndProfile(std::string_view role_arn_)
{
    ResolvedWebIdentitySettings resolved;
    // check environment variables
    resolved.tmp_region = Aws::Environment::GetEnv("AWS_DEFAULT_REGION");
    if (role_arn_.empty())
        resolved.role_arn = Aws::Environment::GetEnv("AWS_ROLE_ARN");
    else
        resolved.role_arn = role_arn_;
    resolved.token_file = Aws::Environment::GetEnv("AWS_WEB_IDENTITY_TOKEN_FILE");
    resolved.session_name = Aws::Environment::GetEnv("AWS_ROLE_SESSION_NAME");

    // check profile_config if either m_roleArn or m_tokenFile is not loaded from environment variable
    // region source is not enforced, but we need it to construct sts endpoint, if we can't find from environment, we should check if it's set in config file.
    if (resolved.role_arn.empty() || resolved.token_file.empty() || resolved.tmp_region.empty())
    {
        auto profile = Aws::Config::GetCachedConfigProfile(Aws::Auth::GetConfigProfileName());
        if (resolved.tmp_region.empty())
            resolved.tmp_region = profile.GetRegion();
        // If either of these two were not found from environment, use whatever found for all three in config file
        if (resolved.role_arn.empty() || resolved.token_file.empty())
        {
            resolved.role_arn = profile.GetRoleArn();
            resolved.token_file = profile.GetValue("web_identity_token_file");
            resolved.session_name = profile.GetValue("role_session_name");
        }
    }

    return resolved;
}

namespace
{

bool areCredentialsEmptyOrExpired(const Aws::Auth::AWSCredentials & credentials, uint64_t expiration_window_seconds)
{
    if (credentials.IsEmpty())
        return true;

    const Aws::Utils::DateTime now = Aws::Utils::DateTime::Now();
    return now >= credentials.GetExpiration() - std::chrono::seconds(expiration_window_seconds);
}

/// Whether the string has the form of a name of an AWS region, such as `eu-central-1`, `us-gov-west-1` or `eusc-de-east-1`.
bool hasFormOfRegionName(std::string_view region)
{
    static const RE2 region_name_pattern(R"([a-z]{2,}(?:-[a-z]+)+-[0-9]+)");
    return RE2::FullMatch(region, region_name_pattern);
}

const char SSO_CREDENTIALS_PROVIDER_LOG_TAG[] = "SSOCredentialsProvider";
constexpr int AVAILABILITY_ZONE_REQUEST_TIMEOUT_SECONDS = 3;

class CredentialsProviderCache : boost::noncopyable
{
    using CredentialsProviderKey
        = std::variant<AWSInstanceProfileCredentialsProvider::CacheKey, AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::CacheKey, AwsAuthSTSAssumeRoleCredentialsProvider::CacheKey>;

    struct CredentialsKeyHash
    {
        size_t operator()(const CredentialsProviderKey & key) const
        {
            SipHash hash;
            hash.update(key.index());
            std::visit([&](auto const & info) { info.updateHash(hash); }, key);
            return hash.get64();
        }
    };

public:

    using CredentialsProviderPtr = std::shared_ptr<Aws::Auth::AWSCredentialsProvider>;

    explicit CredentialsProviderCache(size_t max_credentials_)
        : max_credentials(max_credentials_)
    {
    }

    static CredentialsProviderCache & instance()
    {
        static CredentialsProviderCache ret(/*max_credentials*/ 100);
        return ret;
    }

    void setSize(size_t max_credentials_) { max_credentials.store(max_credentials_, std::memory_order::relaxed); }

    template <typename T>
    CredentialsProviderPtr getOrSet(T && cache_key, std::function<CredentialsProviderPtr()> creator)
    {
        static_assert(InVariant<T, CredentialsProviderKey>, "Cache key must be part of variant CredentialsKey");

        auto current_max_credentials = max_credentials.load(std::memory_order::relaxed);

        if (current_max_credentials == 0)
            return creator();

        CredentialsProviderKey key = std::forward<T>(cache_key);
        std::lock_guard lock(mutex);
        if (auto it = cached_credentials.find(key);
            it == cached_credentials.end() || it->second == credentials_lru.end())
        {
            LOG_TEST(
                getLogger("CredentialsProviderCache"),
                "Total cached credentials size: {}, adding new credentials provider to cache",
                cached_credentials.size());

            if (it != cached_credentials.end())
                cached_credentials.erase(it);

            while (credentials_lru.size() >= current_max_credentials)
            {
                auto & credentials_value = credentials_lru.front();
                cached_credentials.erase(*credentials_value.key);
                credentials_lru.pop_front();
            }

            ProfileEvents::increment(ProfileEvents::S3CachedCredentialsProvidersAdded);
            auto credentials = creator();
            auto [credentials_it, inserted] = cached_credentials.emplace(std::move(key), credentials_lru.end());
            chassert(inserted);
            credentials_lru.emplace_back(CacheValue{&credentials_it->first, credentials});
            credentials_it->second = std::prev(credentials_lru.end());
            CurrentMetrics::set(CurrentMetrics::S3CachedCredentialsProviders,credentials_lru.size());
            return credentials;
        }
        else
        {
            LOG_TEST(getLogger("CredentialsProviderCache"), "Total credentials size: {}, reusing credentials provider", cached_credentials.size());

            ProfileEvents::increment(ProfileEvents::S3CachedCredentialsProvidersReused);
            credentials_lru.splice(credentials_lru.end(), credentials_lru, it->second);
            return it->second->credentials;
        }
    }

private:
    struct CacheValue
    {
        const CredentialsProviderKey * key;
        CredentialsProviderPtr credentials;
    };

    using CredentialsLRUQueue = ListWithMemoryTracking<CacheValue>;

    std::atomic<size_t> max_credentials;
    std::mutex mutex;
    std::unordered_map< // STYLE_CHECK_ALLOW_STD_CONTAINERS
        CredentialsProviderKey,
        typename CredentialsLRUQueue::iterator,
        CredentialsKeyHash,
        std::equal_to<>,
        NoDumpAllocator<std::pair<const CredentialsProviderKey, typename CredentialsLRUQueue::iterator>>>
        cached_credentials;
    CredentialsLRUQueue credentials_lru;
};

}

void setCredentialsProviderCacheMaxSize(size_t cache_size)
{
    CredentialsProviderCache::instance().setSize(cache_size);
}

AWSEC2MetadataClient::AWSEC2MetadataClient(const Aws::Client::ClientConfiguration & client_configuration, const char * endpoint_)
    : Aws::Internal::AWSHttpResourceClient(client_configuration)
    , endpoint(endpoint_)
    , logger(getLogger("AWSEC2InstanceProfileConfigLoader"))
{
}

Aws::String AWSEC2MetadataClient::GetResource(const char * resource_path) const
{
    return GetResource(endpoint.c_str(), resource_path, nullptr/*authToken*/);
}

Aws::String AWSEC2MetadataClient::getDefaultCredentials() const
{
    Aws::String credentials_string;
    {
        std::lock_guard locker(token_mutex);

        LOG_TRACE(logger, "Getting default credentials for ec2 instance from {}", endpoint);
        auto result = GetResourceWithAWSWebServiceResult(endpoint.c_str(), EC2_SECURITY_CREDENTIALS_RESOURCE, nullptr);
        credentials_string = result.GetPayload();
        if (result.GetResponseCode() == Aws::Http::HttpResponseCode::UNAUTHORIZED)
        {
            return {};
        }
    }

    auto trimmed_credentials_string = Aws::Utils::StringUtils::Trim(credentials_string.c_str());
    if (trimmed_credentials_string.empty())
        return {};

    auto security_credentials = Aws::Utils::StringUtils::Split(trimmed_credentials_string, '\n');

    LOG_DEBUG(logger, "Calling EC2MetadataService resource, {} returned credential string {}.",
            EC2_SECURITY_CREDENTIALS_RESOURCE, trimmed_credentials_string);

    if (security_credentials.empty())
    {
        LOG_WARNING(logger, "Initial call to EC2MetadataService to get credentials failed.");
        return {};
    }

    Aws::StringStream ss;
    ss << EC2_SECURITY_CREDENTIALS_RESOURCE << "/" << security_credentials[0];
    LOG_DEBUG(logger, "Calling EC2MetadataService resource {}.", ss.str());
    return GetResource(ss.str().c_str());
}

Aws::String AWSEC2MetadataClient::awsComputeUserAgentString()
{
    Aws::StringStream ss;
    ss << "aws-sdk-cpp/" << Aws::Version::GetVersionString() << " " << Aws::OSVersionInfo::ComputeOSVersionString()
            << " " << Aws::Version::GetCompilerVersionString();
    return ss.str();
}

Aws::String AWSEC2MetadataClient::getDefaultCredentialsSecurely() const
{
    auto user_agent_string = awsComputeUserAgentString();
    auto [new_token, response_code] = getEC2MetadataToken(user_agent_string);
    if (response_code == Aws::Http::HttpResponseCode::BAD_REQUEST
        || response_code == Aws::Http::HttpResponseCode::REQUEST_NOT_MADE)
    {
        /// At least the host should be available and reply, otherwise neither IMDSv2 nor IMDSv1 are usable.
        return {};
    }
    if (response_code != Aws::Http::HttpResponseCode::OK || new_token.empty())
    {
        LOG_TRACE(
            logger,
            "Calling EC2MetadataService to get token failed, "
            "falling back to a less secure way. HTTP response code: {}",
            response_code);
        return getDefaultCredentials();
    }

    token = std::move(new_token);
    auto url = endpoint + EC2_SECURITY_CREDENTIALS_RESOURCE;
    std::shared_ptr<Aws::Http::HttpRequest> profile_request(Aws::Http::CreateHttpRequest(url,
            Aws::Http::HttpMethod::HTTP_GET,
            Aws::Utils::Stream::DefaultResponseStreamFactoryMethod));
    profile_request->SetHeaderValue(EC2_IMDS_TOKEN_HEADER, token);
    profile_request->SetUserAgent(user_agent_string);
    auto profile_string = GetResourceWithAWSWebServiceResult(profile_request).GetPayload();

    auto trimmed_profile_string = Aws::Utils::StringUtils::Trim(profile_string.c_str());
    auto security_credentials = Aws::Utils::StringUtils::Split(trimmed_profile_string, '\n');

    LOG_DEBUG(logger, "Calling EC2MetadataService resource, {} with token returned profile string {}.",
            EC2_SECURITY_CREDENTIALS_RESOURCE, trimmed_profile_string);

    if (security_credentials.empty())
    {
        LOG_WARNING(logger, "Calling EC2Metadataservice to get profiles failed.");
        return {};
    }

    Aws::StringStream ss;
    ss << endpoint << EC2_SECURITY_CREDENTIALS_RESOURCE << "/" << security_credentials[0];
    std::shared_ptr<Aws::Http::HttpRequest> credentials_request(Aws::Http::CreateHttpRequest(ss.str(),
            Aws::Http::HttpMethod::HTTP_GET,
            Aws::Utils::Stream::DefaultResponseStreamFactoryMethod));
    credentials_request->SetHeaderValue(EC2_IMDS_TOKEN_HEADER, token);
    credentials_request->SetUserAgent(user_agent_string);
    LOG_DEBUG(logger, "Calling EC2MetadataService resource {} with token.", ss.str());
    return GetResourceWithAWSWebServiceResult(credentials_request).GetPayload();
}

std::pair<Aws::String, Aws::Http::HttpResponseCode> AWSEC2MetadataClient::getEC2MetadataToken(const Aws::String & user_agent_string) const
{
    std::lock_guard locker(token_mutex);

    Aws::StringStream ss;
    ss << endpoint << EC2_IMDS_TOKEN_RESOURCE;
    std::shared_ptr<Aws::Http::HttpRequest> token_request(
        Aws::Http::CreateHttpRequest(
            ss.str(), Aws::Http::HttpMethod::HTTP_PUT,
            Aws::Utils::Stream::DefaultResponseStreamFactoryMethod));
    token_request->SetHeaderValue(EC2_IMDS_TOKEN_TTL_HEADER, EC2_IMDS_TOKEN_TTL_DEFAULT_VALUE);
    token_request->SetUserAgent(user_agent_string);

    LOG_TRACE(logger, "Calling EC2MetadataService to get token.");
    const auto result = GetResourceWithAWSWebServiceResult(token_request);
    const auto & token_string = result.GetPayload();
    return { Aws::Utils::StringUtils::Trim(token_string.c_str()), result.GetResponseCode() };
}

Aws::String AWSEC2MetadataClient::getCurrentRegion() const
{
    return Aws::Region::AWS_GLOBAL;
}

static String getAWSMetadataEndpoint()
{
    auto logger = getLogger("AWSEC2InstanceProfileConfigLoader");
    const char * endpoint_env = clickhouseGetEnv("AWS_EC2_METADATA_SERVICE_ENDPOINT");
    String ec2_metadata_service_endpoint = endpoint_env ? endpoint_env : "";
    if (ec2_metadata_service_endpoint.empty())
    {
        const char * mode_env = clickhouseGetEnv("AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE");
        String ec2_metadata_service_endpoint_mode = mode_env ? mode_env : "";
        if (ec2_metadata_service_endpoint_mode.empty())
        {
            ec2_metadata_service_endpoint = "http://169.254.169.254"; //default to IPv4 default endpoint
        }
        else
        {
            if (ec2_metadata_service_endpoint_mode.length() == 4)
            {
                if (Poco::icompare(ec2_metadata_service_endpoint_mode, "ipv4") == 0)
                {
                    ec2_metadata_service_endpoint = "http://169.254.169.254"; //default to IPv4 default endpoint
                }
                else if (Poco::icompare(ec2_metadata_service_endpoint_mode, "ipv6") == 0)
                {
                    ec2_metadata_service_endpoint = "http://[fd00:ec2::254]";
                }
                else
                {
                    LOG_ERROR(logger, "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE can only be set to ipv4 or ipv6, received: {}", ec2_metadata_service_endpoint_mode);
                }
            }
            else
            {
                LOG_ERROR(logger, "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE can only be set to ipv4 or ipv6, received: {}", ec2_metadata_service_endpoint_mode);
            }
        }
    }
    return ec2_metadata_service_endpoint;
}

std::shared_ptr<AWSEC2MetadataClient> createEC2MetadataClient(const Aws::Client::ClientConfiguration & client_configuration)
{
    auto endpoint = getAWSMetadataEndpoint();
    return std::make_shared<AWSEC2MetadataClient>(client_configuration, endpoint.c_str());
}

namespace
{

String getAvailabilityZoneOrException(bool is_zone_id)
{
    auto logger = getLogger("AWSEC2MetadataClient");
    String token_str;
    static std::mutex t_mutex;

    /// IMDSv2
    {
        /// Let's serialize token retrieval as we do in AWSEC2MetadataClient::getEC2MetadataToken
        std::lock_guard<std::mutex> lock(t_mutex);

        Poco::URI token_uri(getAWSMetadataEndpoint() + AWSEC2MetadataClient::EC2_IMDS_TOKEN_RESOURCE);
        /// The session connects by itself, and the default endpoint is a literal IP address, which does not reach
        /// `getaddrinfo`: check it here. The lookup for the placement of the server is inside
        /// `NameResolutionFilter::InternalScope`; the lookup for a user setting (`kafka_autodetect_client_rack`) is not.
        DB::NameResolutionFilter::check(token_uri.getHost(), token_uri.getPort());
        Poco::Net::HTTPClientSession token_session(token_uri.getHost(), token_uri.getPort());
        token_session.setTimeout(Poco::Timespan(AVAILABILITY_ZONE_REQUEST_TIMEOUT_SECONDS, 0));

        Poco::Net::HTTPRequest token_request(Poco::Net::HTTPRequest::HTTP_PUT, token_uri.getPath(), Poco::Net::HTTPMessage::HTTP_1_1);
        token_request.set(AWSEC2MetadataClient::EC2_IMDS_TOKEN_TTL_HEADER, AWSEC2MetadataClient::EC2_IMDS_TOKEN_TTL_DEFAULT_VALUE);
        token_request.setContentLength(0);

        sendHTTPRequest(token_session, token_request)->finalize();

        Poco::Net::HTTPResponse token_response;
        auto token_body = receiveHTTPResponse(token_session, token_response);
        if (token_response.getStatus() == Poco::Net::HTTPResponse::HTTP_OK)
            readStringUntilEOF(token_str, *token_body);
        else
            LOG_WARNING(
                logger,
                "Failed to get AWS availability zone token. HTTP response code: {}. Falling back to token-less flow IMDSv1",
                token_response.getStatus());
    }

    Poco::URI uri(getAWSMetadataEndpoint() + (is_zone_id ? AWSEC2MetadataClient::EC2_AVAILABILITY_ZONE_ID_RESOURCE : AWSEC2MetadataClient::EC2_AVAILABILITY_ZONE_RESOURCE));
    DB::NameResolutionFilter::check(uri.getHost(), uri.getPort());
    Poco::Net::HTTPClientSession session(uri.getHost(), uri.getPort());
    session.setTimeout(Poco::Timespan(AVAILABILITY_ZONE_REQUEST_TIMEOUT_SECONDS, 0));

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, uri.getPath());

    if (!token_str.empty())
        request.set(AWSEC2MetadataClient::EC2_IMDS_TOKEN_HEADER, token_str);
    sendHTTPRequest(session, request)->finalize();

    Poco::Net::HTTPResponse response;
    auto response_body = receiveHTTPResponse(session, response);
    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
        throw DB::Exception(ErrorCodes::AWS_ERROR, "Failed to get AWS availability zone. HTTP response code: {}", response.getStatus());
    String response_data;
    readStringUntilEOF(response_data, *response_body);
    return response_data;
}
}


String AWSEC2MetadataClient::getAWSZoneID()
{
    return getAvailabilityZoneOrException(true);
}

String AWSEC2MetadataClient::getAWSZoneName()
{
    return getAvailabilityZoneOrException(false);
}


static String getGCPAvailabilityZoneOrException()
{
    Poco::URI uri(String(GCP_METADATA_SERVICE_ENDPOINT) + "/computeMetadata/v1/instance/zone");
    /// See `getAvailabilityZoneOrException`.
    DB::NameResolutionFilter::check(uri.getHost(), uri.getPort());
    Poco::Net::HTTPClientSession session(uri.getHost(), uri.getPort());
    session.setTimeout(Poco::Timespan(AVAILABILITY_ZONE_REQUEST_TIMEOUT_SECONDS, 0));

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, uri.getPath());
    Poco::Net::HTTPResponse response;
    request.set("Metadata-Flavor", "Google");

    sendHTTPRequest(session, request)->finalize();
    auto response_body = receiveHTTPResponse(session, response);
    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
        throw DB::Exception(ErrorCodes::GCP_ERROR, "Failed to get GCP availability zone. HTTP response code: {}", response.getStatus());
    String response_data;
    readStringUntilEOF(response_data, *response_body);
    Strings zone_info;
    boost::split(zone_info, response_data, boost::is_any_of("/"));
    /// We expect GCP returns a string as "projects/123456789/zones/us-central1a".
    if (zone_info.size() != 4)
        throw DB::Exception(ErrorCodes::GCP_ERROR, "Invalid format of GCP zone information, expect projects/<project-number>/zones/<zone-value>");
    return zone_info[3];
}


String getRunningAvailabilityZone(AZFacilities az_facility)
{
    LOG_INFO(getLogger("Application"), "Trying to detect the availability zone.");

    using AZGetter = std::function<String()>;

    VectorWithMemoryTracking<std::pair<bool /* used if AWS_ZONE_NAME_THEN_GCP_ZONE */, AZGetter>> az_getters =
    {
        /// mimics original behavior Placement logic relies on
        ///   skip AWS_ZONE_ID (in favour of AWS_ZONE_NAME) and CLICKHOUSE
        {false, [](){return AWSEC2MetadataClient::getAWSZoneID();}},                          /// AWS_ZONE_ID
        {true,  [](){return AWSEC2MetadataClient::getAWSZoneName();}},                        /// AWS_ZONE_NAME
        {true,  getGCPAvailabilityZoneOrException},                                           /// GCP_ZONE
        {false, [](){return PlacementInfo::PlacementInfo::instance().getAvailabilityZone();}} /// CLICKHOUSE
    };

    if (az_facility == AZFacilities::AWS_ZONE_NAME_THEN_GCP_ZONE)
    {
        Strings ex_msgs;

        /// it is expected that some facilities do not work, we are prepared for exceptions
        for (auto & getter : az_getters)
        {
            try
            {
                if (getter.first)
                    return getter.second();
            }
            catch (...)
            {
                auto ex_msg = getExceptionMessage(std::current_exception(), false);
                LOG_INFO(getLogger("Application"), "Trying to detect the availability zone via {}. Error: {}",
                    magic_enum::enum_name(az_facility), ex_msg);
                ex_msgs.push_back(ex_msg);
            }
        }
        throw DB::Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Failed to find the availability zone. Errors: {}", boost::algorithm::join(ex_msgs, ", "));
    }
    else
    {
        try
        {
            auto getter_index = magic_enum::enum_integer(az_facility) - 1;
            return az_getters[getter_index].second();
        }
        catch (...)
        {
            auto ex_msg = getExceptionMessage(std::current_exception(), false);
            throw DB::Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Failed to find the availability zone via {}. Error: {}", magic_enum::enum_name(az_facility), ex_msg);
        }
    }
}


AWSEC2InstanceProfileConfigLoader::AWSEC2InstanceProfileConfigLoader(const std::shared_ptr<AWSEC2MetadataClient> & client_, bool use_secure_pull_)
    : client(client_)
    , use_secure_pull(use_secure_pull_)
    , logger(getLogger("AWSEC2InstanceProfileConfigLoader"))
{
}

bool AWSEC2InstanceProfileConfigLoader::LoadInternal()
{
    auto credentials_str = use_secure_pull ? client->getDefaultCredentialsSecurely() : client->getDefaultCredentials();

    /// See EC2InstanceProfileConfigLoader.
    if (credentials_str.empty())
        return false;

    Aws::Utils::Json::JsonValue credentials_doc(credentials_str);
    if (!credentials_doc.WasParseSuccessful())
    {
        LOG_ERROR(logger, "Failed to parse output from EC2MetadataService.");
        return false;
    }
    auto credentials_view = credentials_doc.View();
    auto access_key = credentials_view.GetString("AccessKeyId");
    LOG_TRACE(logger, "Successfully pulled credentials from EC2MetadataService with access key.");

    auto secret_key = credentials_view.GetString("SecretAccessKey");
    auto token = credentials_view.GetString("Token");

    auto region = client->getCurrentRegion();

    Aws::Config::Profile profile;
    profile.SetCredentials(Aws::Auth::AWSCredentials(access_key, secret_key, token));
    profile.SetRegion(region);
    profile.SetName(Aws::Config::INSTANCE_PROFILE_KEY);

    m_profiles[Aws::Config::INSTANCE_PROFILE_KEY] = profile;

    return true;
}

AWSInstanceProfileCredentialsProvider::AWSInstanceProfileCredentialsProvider(const std::shared_ptr<AWSEC2InstanceProfileConfigLoader> & config_loader)
    : ec2_metadata_config_loader(config_loader)
    , load_frequency_ms(Aws::Auth::REFRESH_THRESHOLD)
    , logger(getLogger("AWSInstanceProfileCredentialsProvider"))
{
    LOG_INFO(logger, "Creating Instance with injected EC2MetadataClient and refresh rate.");
}

Aws::Auth::AWSCredentials AWSInstanceProfileCredentialsProvider::GetAWSCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (IsTimeToRefresh(load_frequency_ms))
    {
        /// The endpoint of the instance metadata service comes from the environment, not from a user.
        DB::NameResolutionFilter::InternalScope internal_scope;
        Reload();
    }
    return GetAWSCredentialsImpl();
}

void AWSInstanceProfileCredentialsProvider::SetNeedRefresh()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    AWSCredentialsProvider::SetNeedRefresh();
}

Aws::Auth::AWSCredentials AWSInstanceProfileCredentialsProvider::GetAWSCredentialsImpl()
{
    auto profile_it = ec2_metadata_config_loader->GetProfiles().find(Aws::Config::INSTANCE_PROFILE_KEY);

    if (profile_it != ec2_metadata_config_loader->GetProfiles().end())
    {
        return profile_it->second.GetCredentials();
    }

    return Aws::Auth::AWSCredentials();
}

void AWSInstanceProfileCredentialsProvider::Reload()
{
    LOG_INFO(logger, "Credentials have expired, attempting to repull from EC2 Metadata Service.");
    auto old_credentials = GetAWSCredentialsImpl();

    ec2_metadata_config_loader->Load();
    AWSCredentialsProvider::Reload();

    auto new_credentials = GetAWSCredentialsImpl();
    LOG_INFO(logger, "Got {}credentials from EC2 Metadata Service",
             new_credentials.IsEmpty() ? "empty " : ((new_credentials == old_credentials) ? "same " : ""));
}

void AWSInstanceProfileCredentialsProvider::CacheKey::updateHash(SipHash & hash) const
{
    hash.update(endpoint);
    hash.update(use_secure_pull);
}

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> AWSInstanceProfileCredentialsProvider::create(
    const Aws::Client::ClientConfiguration & client_configuration, bool use_secure_pull)
{
    auto endpoint = getAWSMetadataEndpoint();

    return CredentialsProviderCache::instance().getOrSet(
        AWSInstanceProfileCredentialsProvider::CacheKey{endpoint, use_secure_pull},
        [&]
        {
            auto ec2_metadata_client = std::make_shared<AWSEC2MetadataClient>(client_configuration, endpoint.c_str());
            auto config_loader = std::make_shared<AWSEC2InstanceProfileConfigLoader>(ec2_metadata_client, use_secure_pull);
            return Aws::MakeShared<AWSInstanceProfileCredentialsProvider>("S3Credentials", config_loader);
        });
}

void AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::CacheKey::updateHash(SipHash & hash) const
{
    hash.update(std::string_view(role_arn));
    hash.update(std::string_view(token_file));
    hash.update(std::string_view(session_name));
    hash.update(std::string_view(region));
    hash.update(reinterpret_cast<std::uintptr_t>(remote_host_filter));
}

Aws::String AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::resolveStsRegion(std::string_view configured_region, std::string_view client_region)
{
    if (!configured_region.empty())
        return Aws::String(configured_region);

    /// Neither `AWS_DEFAULT_REGION` nor the AWS profile sets a region: call STS in the region of the S3 client,
    /// so that a server which runs outside of AWS and writes to buckets in several regions does not depend on one of them.
    ///
    /// The region becomes a part of the host name of the STS endpoint, which the web identity token is sent to,
    /// and what an S3 client has as its region is not always a region:
    /// - `aws-global` for an endpoint without a region;
    /// - a part of the host name for endpoints such as `s3-accelerate.amazonaws.com` (`accelerate`),
    ///   see `PocoHTTPClientConfiguration::updateSchemeAndRegion`;
    /// - any string from the `region` setting, for example, of an S3-compatible storage.
    /// So only a string in the form of a region name is used, and STS is called in `us-east-1` otherwise, as before.
    if (hasFormOfRegionName(client_region))
        return Aws::String(client_region);

    return Aws::Region::US_EAST_1;
}

bool AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::isWebIdentityConfigured(std::string_view role_arn_)
{
    auto resolved = resolveWebIdentitySettingsFromEnvironmentAndProfile(role_arn_);
    // Either field set means that the operator likely intends web identity, so we still add the provider to warn about misconf. later
    return !resolved.token_file.empty() || !resolved.role_arn.empty();
}

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::create(
    DB::S3::PocoHTTPClientConfiguration & aws_client_configuration, uint64_t expiration_window_seconds_, std::string_view role_arn_)
{
    auto logger = getLogger("AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider");

    auto resolved = resolveWebIdentitySettingsFromEnvironmentAndProfile(role_arn_);
    Aws::String role_arn = std::move(resolved.role_arn);
    Aws::String token_file = std::move(resolved.token_file);
    Aws::String session_name = std::move(resolved.session_name);
    Aws::String tmp_region = std::move(resolved.tmp_region);

    auto empty_credentials = Aws::MakeShared<Aws::Auth::AnonymousAWSCredentialsProvider>("S3Credentials");
    if (token_file.empty())
    {
        LOG_WARNING(logger, "Token file must be specified to use STS AssumeRole web identity creds provider.");
        return empty_credentials;
    }

    LOG_DEBUG(logger, "Resolved token_file from profile_config or environment variable to be {}", token_file);


    if (role_arn.empty())
    {
        LOG_WARNING(logger, "RoleArn must be specified to use STS AssumeRole web identity creds provider.");
        return empty_credentials;
    }

    LOG_DEBUG(logger, "Resolved role_arn from profile_config or environment variable to be {}", role_arn);


    /// `S3CredentialsProviderChain` puts the region of the S3 client into `force_region`, and leaves it empty if the
    /// credentials are not for an S3 client. It is not in `region`: `createClientConfiguration` leaves there what
    /// the AWS SDK picks, such as `AWS_REGION` or the region of the EC2 instance.
    const bool sts_region_is_from_s3_client = tmp_region.empty();
    tmp_region = resolveStsRegion(tmp_region, aws_client_configuration.force_region);
    LOG_DEBUG(logger, "Resolved STS region to be {}", tmp_region);

    bool cache_on_session_name = true;
    if (session_name.empty())
    {
        session_name = Aws::Utils::UUID::RandomUUID();
        cache_on_session_name = false;
    }
    else
    {
        LOG_DEBUG(logger, "Resolved session_name from profile_config or environment variable to be {}", session_name);
    }

    return CredentialsProviderCache::instance().getOrSet(
        AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::CacheKey{
            role_arn, token_file, cache_on_session_name ? session_name : "", tmp_region, &aws_client_configuration.remote_host_filter},
        [&]
        {
            return Aws::MakeShared<AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider>("S3Credentials",
                aws_client_configuration,
                expiration_window_seconds_,
                std::move(role_arn),
                std::move(token_file),
                std::move(session_name),
                std::move(tmp_region),
                sts_region_is_from_s3_client);
        });
}

AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider(
    DB::S3::PocoHTTPClientConfiguration & aws_client_configuration,
    uint64_t expiration_window_seconds_,
    Aws::String role_arn_,
    Aws::String token_file_,
    Aws::String session_name_,
    Aws::String tmp_region,
    bool sts_region_is_from_s3_client)
    : role_arn(std::move(role_arn_))
    , token_file(std::move(token_file_))
    , session_name(std::move(session_name_))
    , logger(getLogger("AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider"))
    , expiration_window_seconds(expiration_window_seconds_)
{
    aws_client_configuration.scheme = Aws::Http::Scheme::HTTPS;
    aws_client_configuration.region = std::move(tmp_region);

    /// The SDK resolver `EndpointResolver::EndpointSource` also falls back to the global `AWS_ENDPOINT_URL`.
    /// On-prem setups sometimes point that at MinIO. So read only the STS-specific variable here.
    if (auto sts_endpoint = Aws::Environment::GetEnv("AWS_ENDPOINT_URL_STS"); !sts_endpoint.empty())
    {
        LOG_INFO(logger, "Using STS endpoint {} from AWS_ENDPOINT_URL_STS", sts_endpoint);
        aws_client_configuration.endpointOverride = std::move(sts_endpoint);
    }

    /// Use ClickHouse's retry strategy so the STS web-identity client stays bounded and respects query
    /// cancellation / max_execution_time (its ShouldRetry checks isQueryCanceled), instead of the AWS SDK
    /// strategy which is not cancellation-aware.
    auto credentials_retry_strategy = aws_client_configuration.retry_strategy;
    credentials_retry_strategy.max_retries = 3;
    aws_client_configuration.retryStrategy = std::make_shared<Client::RetryStrategy>(credentials_retry_strategy);

    client = std::make_unique<Aws::Internal::STSCredentialsClient>(aws_client_configuration);

    /// The STS endpoint of the region of the S3 client is a host which the server did not access before that region
    /// was taken into account, and `remote_url_allow_hosts` may list only the hosts which it accessed: the S3 endpoint
    /// and `sts.us-east-1.amazonaws.com`. So this endpoint is used only while it is allowed, see `getClient`.
    if (sts_region_is_from_s3_client && aws_client_configuration.endpointOverride.empty()
        && aws_client_configuration.region != Aws::Region::US_EAST_1)
    {
        auto configuration_for_default_region = aws_client_configuration;
        configuration_for_default_region.region = Aws::Region::US_EAST_1;
        client_for_default_region = std::make_unique<Aws::Internal::STSCredentialsClient>(configuration_for_default_region);
        remote_host_filter = &aws_client_configuration.remote_host_filter;
    }

    LOG_INFO(logger, "Creating STS AssumeRole with web identity creds provider.");
}

Aws::Internal::STSCredentialsClient & AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::getClient() const
{
    /// It is checked for every request, because the list of the allowed hosts is reloaded with the configuration.
    /// If the endpoint is not allowed, STS is called in `us-east-1`, as before the region of the S3 client was taken into account.
    if (client_for_default_region && !remote_host_filter->checkURL(Poco::URI(client->GetEndpoint().c_str()), /* throw_on_error = */ false))
        return *client_for_default_region;
    return *client;
}

Aws::String AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::getStsEndpoint() const
{
    return getClient().GetEndpoint();
}

Aws::Auth::AWSCredentials AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::GetAWSCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (!IsSetNeedRefresh() && !areCredentialsEmptyOrExpired(credentials, expiration_window_seconds))
        return credentials;

    /// The role and the STS endpoint come from the environment, not from a user.
    DB::NameResolutionFilter::InternalScope internal_scope;
    Reload();
    return credentials;
}

void AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::SetNeedRefresh()
{
    /// Wait for an ongoing refresh so its completion cannot clear this invalidation.
    std::lock_guard lock(get_aws_credentials_mutex);
    last_loaded_ms.store(0, std::memory_order_relaxed);
}

bool AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::IsTimeToRefresh(long reload_frequency) // NOLINT(google-runtime-int)
{
    return Aws::Utils::DateTime::Now().Millis() - last_loaded_ms.load(std::memory_order_relaxed) > reload_frequency;
}

bool AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::IsSetNeedRefresh()
{
    return last_loaded_ms.load(std::memory_order_relaxed) == 0;
}

void AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::Reload()
{
    LOG_INFO(logger, "Credentials have expired, attempting to renew from STS.");

    /// In a fiber a failed refresh without usable credentials is reported, as for `AssumeRole`: an unsigned request
    /// would be answered with `AccessDenied`, which hides the real cause.
    auto throw_in_fiber_without_usable_credentials = [&](std::string_view reason)
    {
        if (Silk::isInsideFiber() && (IsSetNeedRefresh() || areCredentialsEmptyOrExpired(credentials, 0)))
            throw DB::Exception(ErrorCodes::S3_ERROR, "Failed to get credentials using AssumeRoleWithWebIdentity: {}", reason);
    };

    {
        Silk::ThreadModeScope thread_mode;
        std::ifstream token_stream(token_file.data());
        if (token_stream)
        {
            String token_string((std::istreambuf_iterator<char>(token_stream)), std::istreambuf_iterator<char>());
            token = token_string;
        }
        else
        {
            throw_in_fiber_without_usable_credentials(fmt::format("can't open token file {}", token_file));
            LOG_INFO(logger, "Can't open token file: {}", token_file);
            return;
        }
    }
    Aws::Internal::STSCredentialsClient::STSAssumeRoleWithWebIdentityRequest request{session_name, role_arn, token};

    auto & sts_client = getClient();
    if (&sts_client != client.get())
        LOG_INFO(logger, "STS endpoint {} is not allowed by `remote_url_allow_hosts`, using {}", client->GetEndpoint(), sts_client.GetEndpoint());

    auto result = sts_client.GetAssumeRoleWithWebIdentityCredentials(request);
    if (result.creds.IsEmpty() && Silk::isInsideFiber())
    {
        throw_in_fiber_without_usable_credentials("STS returned no credentials");
        /// Keep the base refresh state and cached `credentials` so the next call retries STS.
        LOG_WARNING(logger, "Failed to get credentials from STS, keeping the cached credentials");
        return;
    }
    last_loaded_ms.store(Aws::Utils::DateTime::Now().Millis(), std::memory_order_relaxed);

    LOG_INFO(logger, "Got {}credentials from STS",
             result.creds.IsEmpty() ? "empty " : ((result.creds == credentials) ? "same " : ""));

    credentials = result.creds;
}


SSOCredentialsProvider::SSOCredentialsProvider(DB::S3::PocoHTTPClientConfiguration aws_client_configuration_, uint64_t expiration_window_seconds_)
    : profile_to_use(Aws::Auth::GetConfigProfileName())
    , aws_client_configuration(std::move(aws_client_configuration_))
    , expiration_window_seconds(expiration_window_seconds_)
    , logger(getLogger(SSO_CREDENTIALS_PROVIDER_LOG_TAG))
{
    LOG_TRACE(logger, "Setting sso credentials provider to read config from {}", profile_to_use);
}

Aws::Auth::AWSCredentials SSOCredentialsProvider::GetAWSCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (IsSetNeedRefresh() || areCredentialsEmptyOrExpired(credentials, expiration_window_seconds))
    {
        /// The SSO profile comes from the AWS configuration files of the server, not from a user.
        DB::NameResolutionFilter::InternalScope internal_scope;
        Reload();
    }
    return credentials;
}

void SSOCredentialsProvider::SetNeedRefresh()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    AWSCredentialsProvider::SetNeedRefresh();
}

Aws::Auth::AWSBearerToken SSOCredentialsProvider::BearerTokenProvider::GetAWSBearerToken()
{
    /// A copy of `Aws::Auth::SSOBearerTokenProvider::GetAWSBearerToken` without its `ReaderWriterLock`, which it holds
    /// across file and network I/O: the SDK cache and refresh policy are kept.
    if (m_token.IsEmpty())
        Reload();

    if (!m_token.IsEmpty())
    {
        const auto now = Aws::Utils::DateTime::Now();
        if (now >= m_token.GetExpiration() - std::chrono::seconds(REFRESH_WINDOW_BEFORE_EXPIRATION_S)
            && m_lastUpdateAttempt + std::chrono::seconds(REFRESH_ATTEMPT_INTERVAL_S) < now)
            RefreshFromSso();
    }

    if (m_token.IsExpiredOrEmpty())
    {
        AWS_LOGSTREAM_ERROR("SSOBearerTokenProvider", "SSOBearerTokenProvider is unable to provide a token")
        return Aws::Auth::AWSBearerToken("", Aws::Utils::DateTime(0.0));
    }
    return m_token;
}

void SSOCredentialsProvider::Reload()
{
    auto profile = Aws::Config::GetCachedConfigProfile(profile_to_use);
    const auto access_token = [&]
    {
        /// The SDK reads the token files here and may refresh the token of an SSO session, so this runs in thread mode,
        /// while the request for the credentials below uses the cooperative transport of the fiber.
        Silk::ThreadModeScope thread_mode;

        // If we have an SSO Session set, use the refreshed token.
        if (profile.IsSsoSessionSet())
        {
            sso_region = profile.GetSsoSession().GetSsoRegion();
            auto token = bearer_token_provider.GetAWSBearerToken();
            expires_at = token.GetExpiration();
            return token.GetToken();
        }

        Aws::String hashed_start_url = Aws::Utils::HashingUtils::HexEncode(Aws::Utils::HashingUtils::CalculateSHA1(profile.GetSsoStartUrl()));
        auto profile_directory = Aws::Auth::ProfileConfigFileAWSCredentialsProvider::GetProfileDirectory();
        Aws::StringStream ss_token;
        ss_token << profile_directory;
        ss_token << Aws::FileSystem::PATH_DELIM << "sso"  << Aws::FileSystem::PATH_DELIM << "cache" << Aws::FileSystem::PATH_DELIM << hashed_start_url << ".json";
        auto sso_token_path = ss_token.str();
        LOG_TEST(logger, "Loading token from: {}", sso_token_path);
        sso_region = profile.GetSsoRegion();
        return loadAccessTokenFile(sso_token_path);
    }();

    if (access_token.empty())
        return;

    if (expires_at < Aws::Utils::DateTime::Now())
    {
        LOG_TRACE(logger, "Cached Token expired at {}", expires_at.ToGmtString(Aws::Utils::DateFormat::ISO_8601));
        return;
    }

    Aws::Internal::SSOCredentialsClient::SSOGetRoleCredentialsRequest request;
    request.m_ssoAccountId = profile.GetSsoAccountId();
    request.m_ssoRoleName = profile.GetSsoRoleName();
    request.m_accessToken = access_token;

    aws_client_configuration.scheme = Aws::Http::Scheme::HTTPS;
    aws_client_configuration.region = sso_region;
    LOG_TEST(logger, "Passing config to client for region: {}", sso_region);

    /// Use ClickHouse's retry strategy so the SSO client stays bounded and respects query cancellation /
    /// max_execution_time (its ShouldRetry checks isQueryCanceled), instead of the AWS SDK strategy which is
    /// not cancellation-aware.
    auto credentials_retry_strategy = aws_client_configuration.retry_strategy;
    credentials_retry_strategy.max_retries = 3;
    aws_client_configuration.retryStrategy = std::make_shared<Client::RetryStrategy>(credentials_retry_strategy);
    client = Aws::MakeUnique<Aws::Internal::SSOCredentialsClient>(SSO_CREDENTIALS_PROVIDER_LOG_TAG, aws_client_configuration);

    LOG_TRACE(logger, "Requesting credentials with AWS_ACCESS_KEY: {}", sso_account_id);
    auto result = client->GetSSOCredentials(request);
    AWSCredentialsProvider::Reload();

    LOG_INFO(logger, "Got {}credentials with AWS_ACCESS_KEY: {}",
             result.creds.IsEmpty() ? "empty " : ((credentials == result.creds) ? "same " : ""),
             result.creds.GetAWSAccessKeyId());

    credentials = result.creds;
}

Aws::String SSOCredentialsProvider::loadAccessTokenFile(const Aws::String & sso_access_token_path)
{
    LOG_TEST(logger, "Preparing to load token from: {}", sso_access_token_path);

    Aws::IFStream input_file(sso_access_token_path.c_str());

    if (input_file)
    {
        LOG_TEST(logger, "Reading content from token file: {}", sso_access_token_path);

        Aws::Utils::Json::JsonValue token_doc(input_file);
        if (!token_doc.WasParseSuccessful())
        {
            LOG_TRACE(logger, "Failed to parse token file: {}", sso_access_token_path);
            return "";
        }
        Aws::Utils::Json::JsonView token_view(token_doc);
        Aws::String tmp_access_token;
        Aws::String expiration_str;
        tmp_access_token = token_view.GetString("accessToken");
        expiration_str = token_view.GetString("expiresAt");
        Aws::Utils::DateTime expiration(expiration_str, Aws::Utils::DateFormat::ISO_8601);

        /// Do not log the value of the access token for security purposes.
        LOG_TEST(logger, "Token cache file contains an access token with expiration [{}]", expiration_str);

        if (tmp_access_token.empty() || !expiration.WasParseSuccessful())
        {
            LOG_TRACE(
                logger,
                "Token cache file failed because {}{}",
                (tmp_access_token.empty() ? "AccessToken was empty " : ""),
                (!expiration.WasParseSuccessful() ? "failed to parse expiration" : ""));
            return "";
        }
        expires_at = expiration;
        return tmp_access_token;
    }

    LOG_TEST(logger, "Unable to open token file on path: {}", sso_access_token_path);
    return "";
}

namespace
{

/// `Aws::Auth::ProfileConfigFileAWSCredentialsProvider` that reads the credentials file inside `Silk::ThreadModeScope`.
class ProfileConfigFileAWSCredentialsProvider : public Aws::Auth::ProfileConfigFileAWSCredentialsProvider
{
    void Reload() override
    {
        Silk::ThreadModeScope thread_mode;
        Aws::Auth::ProfileConfigFileAWSCredentialsProvider::Reload();
    }
};

}

Aws::Auth::AWSCredentials GeneralHTTPCredentialsProvider::GetAWSCredentials()
{
    if (Silk::isInsideFiber())
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "ECS container credentials are not implemented for fibers");
    /// The endpoint of the container credentials comes from the environment, not from a user.
    DB::NameResolutionFilter::InternalScope internal_scope;
    return Aws::Auth::GeneralHTTPCredentialsProvider::GetAWSCredentials();
}

static std::shared_ptr<Aws::Auth::AWSCredentialsProvider> createWebIdentityProvider(
    const DB::S3::PocoHTTPClientConfiguration & configuration,
    const CredentialsConfiguration & credentials_configuration,
    const std::string & role_arn)
{
    /// The provider takes the region of the S3 client from here. Not `configuration.region`: the provider chain is also
    /// used for the Glue and S3 Tables catalogs and for `AWS_MSK_IAM`, and there it is not a region of theirs,
    /// see `CredentialsConfiguration::s3_client_region`.
    DB::S3::PocoHTTPClientConfiguration aws_client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        credentials_configuration.s3_client_region,
        configuration.remote_host_filter,
        configuration.s3_max_redirects,
        configuration.retry_strategy,
        configuration.s3_slow_all_threads_after_network_error,
        configuration.s3_slow_all_threads_after_retryable_error,
        configuration.enable_s3_requests_logging,
        configuration.group,
        configuration.opt_disk_name,
        configuration.request_throttler);
    return AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::create(
        aws_client_configuration, credentials_configuration.expiration_window_seconds, role_arn);
}

S3CredentialsProviderChain::S3CredentialsProviderChain(
        const DB::S3::PocoHTTPClientConfiguration & configuration,
        const Aws::Auth::AWSCredentials & credentials,
        const CredentialsConfiguration & credentials_configuration)
{
    auto logger = getLogger("S3CredentialsProviderChain");

    /// we don't provide any credentials to avoid signing
    if (credentials_configuration.no_sign_request || boost::iequals(configuration.http_client, "gcp_oauth"))
        return;

    /// add explicit credentials to the front of the chain
    /// because it's manually defined by the user
    if (!credentials.IsEmpty())
    {
        AddProvider(Aws::MakeShared<Aws::Auth::SimpleAWSCredentialsProvider>("S3Credentials", credentials));
        return;
    }

    /// Under the restriction there are no explicit credentials, and every remaining provider in this chain
    /// (environment, IMDS/IRSA, ECS, instance profile, SSO, and the AWS config/credentials file) resolves the
    /// server's own credentials. Add none of them.
    if (credentials_configuration.forbid_implicit_credentials)
        return;

    if (credentials_configuration.use_environment_credentials)
    {
        static const char AWS_ECS_CONTAINER_CREDENTIALS_RELATIVE_URI[] = "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI";
        static const char AWS_ECS_CONTAINER_CREDENTIALS_FULL_URI[] = "AWS_CONTAINER_CREDENTIALS_FULL_URI";
        static const char AWS_ECS_CONTAINER_AUTHORIZATION_TOKEN[] = "AWS_CONTAINER_AUTHORIZATION_TOKEN";
        static const char AWS_ECS_CONTAINER_AUTHORIZATION_TOKEN_FILE[] = "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE";
        static const char AWS_EC2_METADATA_DISABLED[] = "AWS_EC2_METADATA_DISABLED";

        /// The only difference from DefaultAWSCredentialsProviderChain::DefaultAWSCredentialsProviderChain()
        /// is that this chain uses custom ClientConfiguration. Also we removed process provider because it's useless in our case.
        ///
        /// AWS API tries credentials providers one by one. Some of providers (like ProfileConfigFileAWSCredentialsProvider) can be
        /// quite verbose even if nobody configured them. So we use our provider first and only after it use default providers.
        /// STS web identity is added only when role ARN or token file are configured (likely a misconfiguration)
        //  additionally, plain EC2/IMDS setups avoid extra warning
        if (AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::isWebIdentityConfigured(credentials_configuration.kms_role_arn))
        {
            AddProvider(createWebIdentityProvider(configuration, credentials_configuration, credentials_configuration.kms_role_arn));
        }

        AddProvider(Aws::MakeShared<Aws::Auth::EnvironmentAWSCredentialsProvider>("S3Credentials"));

        {
            DB::S3::PocoHTTPClientConfiguration aws_client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
                configuration.region,
                configuration.remote_host_filter,
                configuration.s3_max_redirects,
                configuration.retry_strategy,
                configuration.s3_slow_all_threads_after_network_error,
                configuration.s3_slow_all_threads_after_retryable_error,
                configuration.enable_s3_requests_logging,
                configuration.group,
                configuration.opt_disk_name,
                configuration.request_throttler);
            AddProvider(Aws::MakeShared<SSOCredentialsProvider>("S3Credentials",
                std::move(aws_client_configuration), credentials_configuration.expiration_window_seconds));
        }

        /// ECS TaskRole Credentials only available when ENVIRONMENT VARIABLE is set.
        const auto relative_uri = Aws::Environment::GetEnv(AWS_ECS_CONTAINER_CREDENTIALS_RELATIVE_URI);
        LOG_DEBUG(logger, "The environment variable value {} is {}", AWS_ECS_CONTAINER_CREDENTIALS_RELATIVE_URI,
                relative_uri);

        const auto absolute_uri = Aws::Environment::GetEnv(AWS_ECS_CONTAINER_CREDENTIALS_FULL_URI);
        LOG_DEBUG(logger, "The environment variable value {} is {}", AWS_ECS_CONTAINER_CREDENTIALS_FULL_URI,
                absolute_uri);

        const auto ec2_metadata_disabled = Aws::Environment::GetEnv(AWS_EC2_METADATA_DISABLED);
        LOG_DEBUG(logger, "The environment variable value {} is {}", AWS_EC2_METADATA_DISABLED,
                ec2_metadata_disabled);

        if (!relative_uri.empty())
        {
            AddProvider(Aws::MakeShared<GeneralHTTPCredentialsProvider>("S3Credentials", relative_uri.c_str()));
            LOG_INFO(logger, "Added ECS metadata service credentials provider with relative path: [{}] to the provider chain.",
                    relative_uri);
        }
        else if (!absolute_uri.empty())
        {
            auto token = Aws::Environment::GetEnv(AWS_ECS_CONTAINER_AUTHORIZATION_TOKEN);
            const auto token_path = Aws::Environment::GetEnv(AWS_ECS_CONTAINER_AUTHORIZATION_TOKEN_FILE);

            AddProvider(Aws::MakeShared<GeneralHTTPCredentialsProvider>("S3Credentials",
                relative_uri,
                absolute_uri,
                token,
                token_path
            ));

            /// DO NOT log the value of the authorization token for security purposes.
            LOG_INFO(logger, "Added ECS credentials provider with URI: [{}] to the provider chain with a{} authorization token.",
                    absolute_uri, token.empty() ? "n empty" : " non-empty");
        }
        else if (Aws::Utils::StringUtils::ToLower(ec2_metadata_disabled.c_str()) != "true")
        {
            DB::S3::PocoHTTPClientConfiguration aws_client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
                configuration.region,
                configuration.remote_host_filter,
                configuration.s3_max_redirects,
                configuration.retry_strategy,
                configuration.s3_slow_all_threads_after_network_error,
                configuration.s3_slow_all_threads_after_retryable_error,
                configuration.enable_s3_requests_logging,
                configuration.group,
                configuration.opt_disk_name,
                configuration.request_throttler,
                Aws::Http::SchemeMapper::ToString(Aws::Http::Scheme::HTTP));

            /// Explicitly set the proxy settings to empty/zero to avoid relying on defaults that could potentially change
            /// in the future.
            aws_client_configuration.proxyHost = "";
            aws_client_configuration.proxyUserName = "";
            aws_client_configuration.proxyPassword = "";
            aws_client_configuration.proxyPort = 0;

            /// EC2MetadataService throttles by delaying the response so the service client should set a large read timeout.
            /// EC2MetadataService delay is in order of seconds so it only make sense to retry after a couple of seconds.
            /// But the connection timeout should be small because there is the case when there is no IMDS at all,
            /// like outside of the cloud, on your own machines.
            aws_client_configuration.connectTimeoutMs = 50;
            aws_client_configuration.requestTimeoutMs = 1000;

            /// Cancellation-aware, bounded retry (IMDS is local and fast; keep a single retry as before).
            auto credentials_retry_strategy = aws_client_configuration.retry_strategy;
            credentials_retry_strategy.max_retries = 1;
            aws_client_configuration.retryStrategy = std::make_shared<Client::RetryStrategy>(credentials_retry_strategy);

            AddProvider(AWSInstanceProfileCredentialsProvider::create(
                aws_client_configuration, !credentials_configuration.use_insecure_imds_request));
            LOG_INFO(logger, "Added EC2 metadata service credentials provider to the provider chain.");
        }

        /// The AWS config/credentials file is a server-ambient credential source just like the environment
        /// and IMDS providers above, so it is gated by `use_environment_credentials` too: with the setting
        /// disabled the chain stays empty and the request goes out unsigned (anonymous).
        /// Quite verbose provider (argues if file with credentials doesn't exist) so it's the last one
        /// in chain.
        AddProvider(Aws::MakeShared<ProfileConfigFileAWSCredentialsProvider>("S3Credentials"));
    }
}

Aws::Auth::AWSCredentials S3CredentialsProviderChain::GetAWSCredentials()
{
    auto has_key_pair = [](const Aws::Auth::AWSCredentials & credentials)
    {
        return !credentials.GetAWSAccessKeyId().empty() && !credentials.GetAWSSecretKey().empty();
    };

    std::lock_guard lock(mutex);
    if (cached_provider)
    {
        auto credentials = cached_provider->GetAWSCredentials();
        if (has_key_pair(credentials))
            return credentials;
    }

    for (const auto & provider : GetProviders())
    {
        auto credentials = provider->GetAWSCredentials();
        if (has_key_pair(credentials))
        {
            cached_provider = provider;
            return credentials;
        }
    }

    return {};
}

void S3CredentialsProviderChain::SetNeedRefresh()
{
    for (const auto & provider : GetProviders())
        provider->SetNeedRefresh();

    std::lock_guard lock(mutex);
    cached_provider.reset();
}

AssumeRoleRequest::AssumeRoleRequest(
    Aws::String role_arn_, Aws::String role_session_name_, Aws::String external_id_, Aws::String policy_, std::optional<Aws::String> web_identity_token_)
    : role_arn(std::move(role_arn_))
    , role_session_name(std::move(role_session_name_))
    , external_id(std::move(external_id_))
    , policy(std::move(policy_))
    , web_identity_token(std::move(web_identity_token_))
{
}

Aws::Http::HeaderValueCollection AssumeRoleRequest::GetHeaders() const
{
    return {{Aws::Http::HeaderValuePair(Aws::Http::CONTENT_TYPE_HEADER, Aws::FORM_CONTENT_TYPE)}};
}

Aws::String AssumeRoleRequest::SerializePayload() const
{
    Aws::StringStream ss;
    ss << "Action=" << GetServiceRequestName() << "&Version=2011-06-15";
    ss << "&RoleArn=" << Aws::Utils::StringUtils::URLEncode(role_arn.c_str());
    ss << "&RoleSessionName=" << Aws::Utils::StringUtils::URLEncode(role_session_name.c_str());
    /// ExternalId is optional; STS rejects an empty value, so only send it when configured.
    if (!external_id.empty())
        ss << "&ExternalId=" << Aws::Utils::StringUtils::URLEncode(external_id.c_str());
    if (usesWebIdentity())
        ss << "&WebIdentityToken=" << Aws::Utils::StringUtils::URLEncode(web_identity_token->c_str());
    /// Policy is optional.
    if (!policy.empty())
        ss << "&Policy=" << Aws::Utils::StringUtils::URLEncode(policy.c_str());
    return ss.str();
}

AssumeRoleResult::AssumeRoleResult(const Aws::AmazonWebServiceResult<Aws::Utils::Xml::XmlDocument> & result, const std::string & result_node_name)
{
    using namespace Aws::Utils::Xml;
    const auto & xml_document = result.GetPayload();
    auto response_node = xml_document.GetRootElement();

    if (response_node.IsNull())
    {
        LOG_WARNING(log, "Response is empty");
        return;
    }

    auto assume_role_result_node = response_node.FirstChild(result_node_name.c_str());
    if (assume_role_result_node.IsNull())
    {
        LOG_WARNING(log, "{} node is missing", result_node_name);
        return;
    }

    auto credentials_node = assume_role_result_node.FirstChild("Credentials");
    if (credentials_node.IsNull())
    {
        LOG_WARNING(log, "Credentials node is missing");
        return;
    }

    const auto get_credential_value_from_node = [&](auto & dest, const char * node_name)
    {
        if (auto node = credentials_node.FirstChild(node_name);
            !node.IsNull())
            dest = DecodeEscapedXmlText(node.GetText());
        else
            LOG_WARNING(log, "{} node is missing", node_name);
    };

    get_credential_value_from_node(access_key_id, "AccessKeyId");
    get_credential_value_from_node(secret_access_key, "SecretAccessKey");
    get_credential_value_from_node(session_token, "SessionToken");
    get_credential_value_from_node(expiration, "Expiration");
}

AWSAssumeRoleClient::AWSAssumeRoleClient(
    const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
    const Aws::Client::ClientConfiguration & client_configuration,
    std::string_view sts_endpoint_override)
    : Aws::Client::AWSXMLClient(
        client_configuration,
        std::make_shared<Aws::Auth::DefaultAuthSignerProvider>(
            credentials_provider,
            "sts",
            Aws::Region::ComputeSignerRegion(client_configuration.region),
            Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Always,
            /*doubleEncodeValue*/ false),
        std::make_shared<Aws::Client::S3ErrorMarshaller>())
{
    /// Only the STS-specific variable: `AWS_ENDPOINT_URL` may point at an S3-compatible store.
    Aws::String sts_endpoint(sts_endpoint_override);
    if (sts_endpoint.empty())
        sts_endpoint = Aws::Environment::GetEnv("AWS_ENDPOINT_URL_STS");

    if (!sts_endpoint.empty())
    {
        endpoint.SetURL(sts_endpoint);
        return;
    }

    Aws::String endpoint_str;
    if (client_configuration.scheme == Aws::Http::Scheme::HTTP)
        endpoint_str = "http://sts.";
    else
        endpoint_str = "https://sts.";


    if (client_configuration.region != "aws-global")
        endpoint_str += client_configuration.region + ".";

    endpoint_str += "amazonaws.com";

    endpoint.SetURL(endpoint_str);
}

std::shared_ptr<AWSAssumeRoleClient> AWSAssumeRoleClient::create(
    const std::shared_ptr<Aws::Auth::AWSCredentialsProvider> & credentials_provider,
    const DB::S3::PocoHTTPClientConfiguration & client_configuration,
    std::string_view sts_endpoint_override)
{
    /// The STS AssumeRole client uses the AWS SDK's own retry loop, so give it ClickHouse's bounded,
    /// cancellation-aware retry strategy and per-attempt timeout (never longer than the caller's) so an
    /// AssumeRole against a slow/unreachable STS endpoint stays bounded and respects query cancellation.
    auto sts_client_configuration = client_configuration;

    /// At most 3 retries.
    auto sts_retry_strategy = sts_client_configuration.retry_strategy;
    sts_retry_strategy.max_retries = std::min(sts_retry_strategy.max_retries, static_cast<unsigned int>(3));
    sts_client_configuration.retryStrategy = std::make_shared<Client::RetryStrategy>(sts_retry_strategy);

    /// Keep the caller's timeouts only if they are set and within the caps.
    static constexpr auto connect_cap_ms = static_cast<decltype(sts_client_configuration.connectTimeoutMs)>(DEFAULT_CONNECT_TIMEOUT_MS);
    static constexpr auto request_cap_ms
        = static_cast<decltype(sts_client_configuration.requestTimeoutMs)>(DEFAULT_CREDENTIAL_REQUEST_TIMEOUT_MS);
    if (sts_client_configuration.connectTimeoutMs <= 0 || sts_client_configuration.connectTimeoutMs > connect_cap_ms)
        sts_client_configuration.connectTimeoutMs = connect_cap_ms;
    if (sts_client_configuration.requestTimeoutMs <= 0 || sts_client_configuration.requestTimeoutMs > request_cap_ms)
        sts_client_configuration.requestTimeoutMs = request_cap_ms;

    return std::make_shared<AWSAssumeRoleClient>(credentials_provider, sts_client_configuration, sts_endpoint_override);
}

AssumeRoleOutcome AWSAssumeRoleClient::assumeRole(const AssumeRoleRequest & request) const
{
    const auto * signer = request.usesWebIdentity() ? Aws::Auth::NULL_SIGNER : Aws::Auth::SIGV4_SIGNER;
    auto outcome = MakeRequest(request, endpoint, Aws::Http::HttpMethod::HTTP_POST, signer);
    if (!outcome.IsSuccess())
        return AssumeRoleOutcome(Aws::S3::S3Error(outcome.GetError()));
    return AssumeRoleOutcome(AssumeRoleResult(outcome.GetResultWithOwnership(), fmt::format("{}Result", request.GetServiceRequestName())));
}

void AwsAuthSTSAssumeRoleCredentialsProvider::CacheKey::updateHash(SipHash & hash) const
{
    hash.update(std::string_view(role_arn));
    hash.update(std::string_view(session_name));
    hash.update(std::string_view(external_id));
    hash.update(std::string_view(endpoint));
    hash.update(std::string_view(credentials.GetAWSAccessKeyId()));
    hash.update(std::string_view(credentials.GetAWSSecretKey()));
    hash.update(std::string_view(credentials.GetSessionToken()));
}

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> AwsAuthSTSAssumeRoleCredentialsProvider::create(
    std::string_view role_arn_,
    std::string_view session_name_,
    std::string_view external_id_,
    uint64_t expiration_window_seconds_,
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider,
    const DB::S3::PocoHTTPClientConfiguration & client_configuration,
    std::string_view sts_endpoint_override,
    StorageCredentialsProviderPtr base_credentials)
{
    auto client = AWSAssumeRoleClient::create(credentials_provider, client_configuration, sts_endpoint_override);
    Aws::String role_arn(role_arn_);
    Aws::String session_name(session_name_.empty() ? "ClickHouseSession" : session_name_);
    Aws::String external_id(external_id_);

    /// Not cached: the base credentials change, and the cache would keep their source (e.g. a catalog) alive.
    if (base_credentials)
        return Aws::MakeShared<AwsAuthSTSAssumeRoleCredentialsProvider>("S3Credentials",
            std::move(role_arn), std::move(session_name), std::move(external_id), expiration_window_seconds_, std::move(client),
            std::move(base_credentials));

    return CredentialsProviderCache::instance().getOrSet(
        AwsAuthSTSAssumeRoleCredentialsProvider::CacheKey{
            role_arn, session_name, external_id, client->getEndpoint().GetURL(), credentials_provider->GetAWSCredentials()},
        [&]
        {
            return Aws::MakeShared<AwsAuthSTSAssumeRoleCredentialsProvider>("S3Credentials",
                std::move(role_arn), std::move(session_name), std::move(external_id), expiration_window_seconds_, std::move(client));
        });
}

AwsAuthSTSAssumeRoleCredentialsProvider::AwsAuthSTSAssumeRoleCredentialsProvider(
    Aws::String role_arn_,
    Aws::String session_name_,
    Aws::String external_id_,
    uint64_t expiration_window_seconds_,
    std::shared_ptr<AWSAssumeRoleClient> client_,
    StorageCredentialsProviderPtr base_credentials_)
    : role_arn(std::move(role_arn_))
    , session_name(session_name_.empty() ? "ClickHouseSession" : std::move(session_name_))
    , external_id(std::move(external_id_))
    , expiration_window_seconds(expiration_window_seconds_)
    , client(std::move(client_))
    , base_credentials(std::move(base_credentials_))
    , logger(getLogger("AwsAuthSTSAssumeRoleCredentialsProvider"))
{}

Aws::Auth::AWSCredentials AwsAuthSTSAssumeRoleCredentialsProvider::GetAWSCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (base_credentials && base_credentials->getGeneration() != base_credentials_generation)
        AWSCredentialsProvider::SetNeedRefresh();
    if (!IsSetNeedRefresh() && !areCredentialsEmptyOrExpired(credentials, expiration_window_seconds))
        return credentials;

    Reload();
    return credentials;
}

void AwsAuthSTSAssumeRoleCredentialsProvider::SetNeedRefresh()
{
    /// Wait for an ongoing refresh so its completion cannot clear this invalidation.
    std::lock_guard lock(get_aws_credentials_mutex);
    AWSCredentialsProvider::SetNeedRefresh();
}

void AwsAuthSTSAssumeRoleCredentialsProvider::Reload()
{
    LOG_INFO(logger, "Credentials are empty or expired, attempting to renew with AssumeRole");

    AssumeRoleRequest request(role_arn, session_name, external_id, /* policy_ */ "", /* web_identity_token_ */ std::nullopt);
    UInt64 generation = base_credentials ? base_credentials->getGeneration() : 0;
    auto outcome = client->assumeRole(request);
    /// The base credentials can expire before the role session, e.g. the keys of a catalog. In a fiber nothing else
    /// refreshes them, because the request fails before S3 can reject it. So refresh them and repeat the request once.
    if (!outcome.IsSuccess() && base_credentials && isCredentialsRejectedError(outcome.GetError()))
    {
        LOG_INFO(logger, "STS rejected the base credentials (HTTP status {}, error '{}'), refreshing them",
            static_cast<int>(outcome.GetError().GetResponseCode()), outcome.GetError().GetExceptionName());
        if (base_credentials->refreshRejected(generation))
        {
            generation = base_credentials->getGeneration();
            outcome = client->assumeRole(request);
        }
    }

    if (!outcome.IsSuccess())
    {
        /// Keep the base refresh state and cached `credentials` so the next call retries STS.
        const auto & error = outcome.GetError();
        if (Silk::isInsideFiber() && (IsSetNeedRefresh() || areCredentialsEmptyOrExpired(credentials, 0)))
            throw DB::Exception(
                ErrorCodes::S3_ERROR,
                "Failed to get credentials using AssumeRole. Error: {} ({}): {}",
                error.GetExceptionName(), static_cast<int>(error.GetErrorType()), error.GetMessage());

        LOG_WARNING(logger, "Failed to get credentials using AssumeRole. Error: {}", error.GetMessage());
        return;
    }

    const auto & result = outcome.GetResult();
    credentials.SetAWSAccessKeyId(result.getAccessKeyID());
    credentials.SetAWSSecretKey(result.getSecretAccessKey());
    credentials.SetSessionToken(result.getSessionToken());
    credentials.SetExpiration(result.getExpiration());
    base_credentials_generation = generation;

    AWSCredentialsProvider::Reload();

    LOG_TRACE(logger, "Successfully retrieved credentials");
}

namespace
{

/// The keys of a `StorageCredentialsProvider` for the AWS SDK, which signs the requests with them.
class StorageKeysCredentialsProvider final : public Aws::Auth::AWSCredentialsProvider
{
public:
    explicit StorageKeysCredentialsProvider(StorageCredentialsProviderPtr provider_)
        : provider(std::move(provider_))
    {
    }

    Aws::Auth::AWSCredentials GetAWSCredentials() override
    {
        const auto keys = std::get<AWSKeys>(provider->get().value);
        return Aws::Auth::AWSCredentials(
            Aws::String(keys.access_key_id),
            Aws::String(std::string_view(keys.secret_access_key)),
            Aws::String(std::string_view(keys.session_token)));
    }

private:
    const StorageCredentialsProviderPtr provider;
};

}

StorageCredentials toStorageCredentials(const Aws::Auth::AWSCredentials & credentials)
{
    StorageCredentials result{AWSKeys{
        .access_key_id = String(credentials.GetAWSAccessKeyId()),
        .secret_access_key = SecretString(credentials.GetAWSSecretKey()),
        .session_token = SecretString(credentials.GetSessionToken())}};

    /// The SDK uses the maximum for credentials that do not expire.
    const auto expiration = credentials.GetExpiration().UnderlyingTimestamp();
    if (expiration != std::chrono::system_clock::time_point::max())
        result.expires_at = expiration;
    return result;
}

std::optional<StorageCredentials> AWSCredentialsSource::fetch()
{
    LOG_DEBUG(getLogger("AWSCredentialsSource"), "Refreshing AWS credentials");
    provider->SetNeedRefresh();
    return toStorageCredentials(provider->GetAWSCredentials());
}

/// Actionable tail of the "server-managed credentials refused" messages. In ClickHouse Cloud the
/// setting is fixed by a profile constraint and cannot be enabled per query, so the Cloud build points
/// to the supported access method (an IAM role) instead of naming a setting the user cannot change.
#if CLICKHOUSE_CLOUD
#define S3_SERVER_CREDENTIALS_HINT \
    "Grant access through an IAM role passed as extra_credentials(role_arn = '...'), or provide explicit " \
    "credentials (use NOSIGN for public buckets). See " \
    "https://clickhouse.com/docs/products/cloud/guides/data-sources/accessing-s3-data-securely"
#else
#define S3_SERVER_CREDENTIALS_HINT \
    "Provide explicit credentials, use NOSIGN for public buckets, grant access through an IAM role passed " \
    "as extra_credentials(role_arn = '...'), or enable the setting `s3_allow_server_credentials_in_user_queries`."
#endif

std::shared_ptr<Aws::Auth::AWSCredentialsProvider> getCredentialsProvider(
    const DB::S3::PocoHTTPClientConfiguration & configuration,
    const Aws::Auth::AWSCredentials & credentials,
    const CredentialsConfiguration & credentials_configuration_)
{
    if (credentials_configuration_.use_server_web_identity)
    {
        auto provider = createWebIdentityProvider(configuration, credentials_configuration_, /*role_arn*/ "");
        /// Provider is the only credential source here. With empty credentials S3 requests are sent anonymously.
        const auto server_credentials = provider->GetAWSCredentials();
        if (server_credentials.GetAWSAccessKeyId().empty() || server_credentials.GetAWSSecretKey().empty())
            throw DB::Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot get credentials of web identity of server from STS. See the server log for the STS error");
        return provider;
    }

    CredentialsConfiguration credentials_configuration = credentials_configuration_;

    /// Set when a refused server-managed request is downgraded to anonymous instead of throwing (only on a
    /// metadata load, via `anonymous_fallback_for_server_credentials`). Treated like `no_sign_request` below.
    bool force_anonymous_fallback = false;

    /// For S3 access originating from user SQL, refuse the server-managed credential sources. Explicit
    /// credentials, NOSIGN, and `role_arn`-based STS assume-role are still allowed. A server-configured
    /// `role_arn` is stripped by the storage/backup layers before this point, so any `role_arn` reaching
    /// here was supplied by the query or named collection.
    if (credentials_configuration.forbid_implicit_credentials)
    {
        /// Only a complete key pair counts as explicit user credentials.
        const bool has_explicit_credentials
            = !credentials.GetAWSAccessKeyId().empty() && !credentials.GetAWSSecretKey().empty();

        /// `gcp_oauth` mints a bearer token from an explicit ADC triple if given, otherwise from the server's
        /// GCP metadata service. Matched case-insensitively, the same as PocoHTTPClientFactory.
        const bool uses_gcp_oauth = boost::iequals(configuration.http_client, "gcp_oauth");
        const bool has_explicit_gcp_adc = (!configuration.google_adc_client_id.empty()
            && !configuration.google_adc_client_secret.empty()
            && !configuration.google_adc_refresh_token.empty())
            || !configuration.google_service_account_key.empty();

        /// `role_arn`-based STS assume-role stays allowed even under the restriction: the target role must
        /// explicitly trust the identity the server runs under, and only the assumed role's credentials ever
        /// sign the query's S3 requests, so the server's own credentials are not exposed to the query. This
        /// is the documented way to grant ClickHouse Cloud access to a private bucket.
        const bool uses_sts_assume_role = !credentials_configuration.role_arn.empty() && !uses_gcp_oauth
            && !credentials_configuration.no_sign_request;

        if (uses_gcp_oauth)
        {
            if (!has_explicit_gcp_adc)
            {
                if (credentials_configuration.anonymous_fallback_for_server_credentials)
                    force_anonymous_fallback = true;
                else
                    throw DB::Exception(
                        DB::ErrorCodes::ACCESS_DENIED,
                        "S3 access from user queries is not allowed to use `http_client = gcp_oauth` without an "
                        "explicit Google Application Default Credentials triple (google_adc_client_id, "
                        "google_adc_client_secret, google_adc_refresh_token) or google_service_account_key, because it would otherwise mint a "
                        "token from the server's GCP metadata service. " S3_SERVER_CREDENTIALS_HINT);
            }
        }
        else if (!credentials_configuration.no_sign_request && !has_explicit_credentials)
        {
            if (uses_sts_assume_role)
            {
                /// The STS AssumeRole call itself must be signed with the server's ambient credentials, so let
                /// the provider chain resolve them. The chain only serves as the base of the assume-role
                /// provider added below; the resulting client signs S3 requests with the assumed role.
                credentials_configuration.forbid_implicit_credentials = false;
                credentials_configuration.use_environment_credentials = true;
            }
            else if (credentials_configuration.use_environment_credentials)
            {
                /// Refuse only when a server-managed mechanism is explicitly requested. Otherwise the request
                /// is sent unsigned (the provider chain below adds no implicit provider), keeping public-bucket
                /// access working.
                if (credentials_configuration.anonymous_fallback_for_server_credentials)
                    force_anonymous_fallback = true;
                else
                    throw DB::Exception(
                        DB::ErrorCodes::ACCESS_DENIED,
                        "S3 access from user queries is not allowed to use the server's own credentials "
                        "(environment variables, instance metadata, IRSA, instance profile, or AWS config files). "
                        S3_SERVER_CREDENTIALS_HINT);
            }
        }

        if (force_anonymous_fallback)
            LOG_WARNING(
                getLogger("AWSClient"),
                "Loading this table with an anonymous S3 client: it resolves server-managed credentials that "
                "are restricted for user queries (s3_allow_server_credentials_in_user_queries = 0). The table "
                "will be inaccessible until its credentials resolve to a permitted source. Set the server "
                "setting s3_load_table_anonymously_if_credentials_restricted = 0 to fail loading instead.");

        /// Belt and suspenders: never let the provider chain fall back to the server's environment credentials.
        if (credentials_configuration.forbid_implicit_credentials)
            credentials_configuration.use_environment_credentials = false;
    }

    /// `PocoHTTPClient` sends the token, so the requests are not signed.
    if (usesBearerToken(credentials_configuration.credentials_provider))
        return Aws::MakeShared<Aws::Auth::AnonymousAWSCredentialsProvider>("S3Credentials");

    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> credentials_provider;
    if (credentials_configuration.credentials_provider)
    {
        credentials_provider = std::make_shared<StorageKeysCredentialsProvider>(credentials_configuration.credentials_provider);
    }
    /// Match `gcp_oauth` case-insensitively (as PocoHTTPClientFactory does), so a differently-cased value
    /// cannot build the AWS provider chain here while the HTTP layer still sends a GCP OAuth token.
    else if (credentials_configuration.no_sign_request || force_anonymous_fallback || boost::iequals(configuration.http_client, "gcp_oauth"))
    {
        credentials_provider = Aws::MakeShared<Aws::Auth::AnonymousAWSCredentialsProvider>("S3Credentials");
    }
    else
    {
        credentials_provider
            = std::make_shared<S3CredentialsProviderChain>(configuration, credentials, credentials_configuration);
    }

    /// Skip the STS assume-role wrapper for anonymous / `gcp_oauth` / fallback clients, so a stray `role_arn`
    /// alongside them does not trigger credential resolution on top of the anonymous provider.
    if (!credentials_configuration.no_sign_request && !force_anonymous_fallback
        && !boost::iequals(configuration.http_client, "gcp_oauth")
        && !credentials_configuration.role_arn.empty())
    {
        credentials_provider = AwsAuthSTSAssumeRoleCredentialsProvider::create(
            credentials_configuration.role_arn,
            credentials_configuration.role_session_name,
            credentials_configuration.external_id,
            credentials_configuration.expiration_window_seconds,
            std::move(credentials_provider),
            configuration,
            credentials_configuration.sts_endpoint_override,
            credentials_configuration.credentials_provider);
    }

    return credentials_provider;
}

#undef S3_SERVER_CREDENTIALS_HINT

}

}

#else

namespace DB
{

namespace S3
{

std::string getRunningAvailabilityZone(AZFacilities az_facility)
{
    if (az_facility == AZFacilities::CLICKHOUSE)
        return PlacementInfo::PlacementInfo::instance().getAvailabilityZone();

    throw DB::Exception(ErrorCodes::UNSUPPORTED_METHOD, "Does not support availability zone detection for non-cloud environment");
}

}

}

#endif
