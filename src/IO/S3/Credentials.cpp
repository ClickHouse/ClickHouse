#include <atomic>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/getAvailabilityZone.h>
#include <IO/S3Common.h>
#include <Common/Exception.h>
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

#    include <IO/AWS/DateTime.h>
#    include <IO/AWS/HTTP.h>
#    include <IO/AWS/ProfileConfig.h>
#    include <IO/AWS/XML.h>
#    include <IO/HTTPCommon.h>
#    include <IO/S3/Client.h>
#    include <IO/S3/PocoHTTPClient.h>
#    include <IO/WriteBufferFromFile.h>
#    include <IO/WriteBufferFromString.h>
#    include <IO/WriteHelpers.h>
#    include <Formats/FormatSettings.h>
#    include <Core/UUID.h>
#    include <base/errnoToString.h>
#    include <Common/Concepts.h>
#    include <Common/CurrentMetrics.h>
#    include <Common/DNSResolver.h>
#    include <Common/Hex.h>
#    include <Common/OpenSSLHelpers.h>
#    include <Common/ProfileEvents.h>
#    include <Common/Silk/FiberScheduler.h>
#    include <Common/SipHash.h>
#    include <Common/StringUtils.h>
#    include <Common/logger_useful.h>
#    include <Common/re2.h>

#    include <filesystem>
#    include <functional>
#    include <variant>

#    include <fcntl.h>
#    include <unistd.h>

#    include <boost/algorithm/string/classification.hpp>
#    include <boost/algorithm/string/split.hpp>
#    include <boost/noncopyable.hpp>
#    include <Poco/Exception.h>
#    include <Poco/JSON/Object.h>
#    include <Poco/JSON/Parser.h>
#    include <Poco/Net/HTTPClientSession.h>
#    include <Poco/Net/HTTPRequest.h>
#    include <Poco/Net/HTTPResponse.h>
#    include <Poco/Net/IPAddress.h>
#    include <Poco/String.h>
#    include <Poco/URI.h>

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
    extern const int S3_ERROR;
}

namespace S3
{

namespace
{

/// The credentials that tell no expiration time, and the credentials from a file, are obtained anew after this time.
constexpr Int64 CREDENTIALS_REFRESH_THRESHOLD_MS = 1000 * 60 * 5;

/// The credentials of a container are obtained anew this long before they expire.
constexpr Int64 CREDENTIALS_EXPIRATION_GRACE_PERIOD_MS = 5 * 1000;

/// The access token of an SSO session is refreshed this long before it expires, but not more often than at this interval.
constexpr auto SSO_TOKEN_REFRESH_WINDOW = std::chrono::seconds(600);
constexpr auto SSO_TOKEN_REFRESH_ATTEMPT_INTERVAL = std::chrono::seconds(30);

const char US_EAST_1_REGION[] = "us-east-1";

Int64 getCurrentTimeMs()
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

bool areCredentialsEmptyOrExpired(const AWS::Credentials & credentials, uint64_t expiration_window_seconds)
{
    if (credentials.isEmpty())
        return true;

    /// The credentials that have no expiration time do not expire.
    if (!credentials.expiration)
        return false;

    return std::chrono::system_clock::now() >= *credentials.expiration - std::chrono::seconds(expiration_window_seconds);
}

/// Whether the string has the form of a name of an AWS region, such as `eu-central-1`, `us-gov-west-1` or `eusc-de-east-1`.
bool hasFormOfRegionName(std::string_view region)
{
    static const RE2 region_name_pattern(R"([a-z]{2,}(?:-[a-z]+)+-[0-9]+)");
    return RE2::FullMatch(region, region_name_pattern);
}

/// The name of a region becomes a label of the host name of an endpoint, so it has to be one.
bool isValidRegionName(std::string_view region)
{
    return !region.empty() && std::ranges::all_of(region, [](char c) { return isAlphaNumericASCII(c) || c == '-'; });
}

/// The domain of the endpoints of the partition that a region belongs to.
std::string_view getPartitionDomain(std::string_view region)
{
    if (region == "cn-north-1" || region == "cn-northwest-1")
        return "amazonaws.com.cn";
    if (region.starts_with("eusc-"))
        return "amazonaws.eu";
    return "amazonaws.com";
}

/// The region that the requests to an endpoint are signed for: the endpoints that are not bound to a region
/// belong to `us-east-1`, and a FIPS endpoint belongs to the region whose name it extends.
String getSignerRegion(std::string_view region)
{
    if (region == AWS_GLOBAL_REGION || region == "fips-aws-global" || region == "s3-external-1")
        return US_EAST_1_REGION;
    if (region.starts_with("fips-"))
        region.remove_prefix(5);
    else if (region.ends_with("-fips"))
        region.remove_suffix(5);
    return String(region);
}

/// The retry strategy of the client of a credentials provider: the one that the configuration names,
/// or else the strategy of the S3 client, which is bounded and stops when the query is cancelled.
AWS::RetryStrategyPtr getRetryStrategy(const PocoHTTPClientConfiguration & client_configuration)
{
    if (client_configuration.retry_strategy_override)
        return client_configuration.retry_strategy_override;
    return std::make_shared<Client::RetryStrategy>(client_configuration.retry_strategy);
}

/// The content of a small file. Nothing if the file does not exist or if this process is not allowed to read it.
/// A fiber reads the file in thread mode.
std::optional<String> tryReadFile(const String & path)
{
    Silk::ThreadModeScope thread_mode;

    if (path.empty() || ::access(path.c_str(), R_OK) != 0)
        return {};

    String content;
    ReadBufferFromFile in(path);
    readStringUntilEOF(content, in);
    return content;
}

/// nullptr if the text is not a JSON object.
Poco::JSON::Object::Ptr tryParseJSONObject(const String & text)
{
    try
    {
        Poco::JSON::Parser parser;
        return parser.parse(text).extract<Poco::JSON::Object::Ptr>();
    }
    catch (const Poco::Exception &)
    {
        return nullptr;
    }
}

/// An empty string if the object has no such field.
String getJSONString(const Poco::JSON::Object::Ptr & object, const char * name)
{
    return object->optValue<String>(name, {});
}

/// Writes a JSON object whose values are strings. The fields with empty values are left out.
void writeJSONObjectOfStrings(WriteBuffer & out, std::initializer_list<std::pair<std::string_view, std::string_view>> fields)
{
    FormatSettings format_settings;
    format_settings.json.escape_forward_slashes = false;

    bool is_first = true;
    for (const auto & [name, value] : fields)
    {
        if (value.empty())
            continue;

        writeCString(is_first ? "{\n  " : ",\n  ", out);
        is_first = false;
        writeJSONString(name, out, format_settings);
        writeCString(": ", out);
        writeJSONString(value, out, format_settings);
    }
    writeCString(is_first ? "{}\n" : "\n}\n", out);
}

/// The file where `aws sso login` keeps a token. It is named after the SHA-1 of the name of the SSO session,
/// or of the start URL if the profile has no session, and it is next to the credentials file.
/// An empty string if there is no directory of the credentials file: then there is no such file,
/// and it must not be looked for in the current directory.
String getSSOTokenFilePath(std::string_view session_name_or_start_url)
{
    const String profile_directory = AWS::getProfileDirectory();
    if (profile_directory.empty())
        return {};

    const String digest = encodeSHA1(session_name_or_start_url);
    return (std::filesystem::path(profile_directory) / "sso" / "cache" / (hexString(digest.data(), digest.size()) + ".json")).string();
}

}

ResolvedWebIdentitySettings resolveWebIdentitySettingsFromEnvironmentAndProfile(std::string_view role_arn_)
{
    ResolvedWebIdentitySettings resolved;
    // check environment variables
    resolved.tmp_region = AWS::getEnvironmentVariable("AWS_DEFAULT_REGION");
    if (role_arn_.empty())
        resolved.role_arn = AWS::getEnvironmentVariable("AWS_ROLE_ARN");
    else
        resolved.role_arn = role_arn_;
    resolved.token_file = AWS::getEnvironmentVariable("AWS_WEB_IDENTITY_TOKEN_FILE");
    resolved.session_name = AWS::getEnvironmentVariable("AWS_ROLE_SESSION_NAME");

    // check the profile of the configuration file if either the role ARN or the token file is not loaded from environment variable
    // region source is not enforced, but we need it to construct sts endpoint, if we can't find from environment, we should check if it's set in config file.
    if (resolved.role_arn.empty() || resolved.token_file.empty() || resolved.tmp_region.empty())
    {
        auto profile = AWS::getCachedConfigProfile(AWS::getProfileName());
        if (resolved.tmp_region.empty())
            resolved.tmp_region = profile.getValue("region");
        // If either of these two were not found from environment, use whatever found for all three in config file
        if (resolved.role_arn.empty() || resolved.token_file.empty())
        {
            resolved.role_arn = profile.getValue("role_arn");
            resolved.token_file = profile.getValue("web_identity_token_file");
            resolved.session_name = profile.getValue("role_session_name");
        }
    }

    return resolved;
}

namespace
{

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

    using CredentialsProviderPtr = AWS::CredentialsProviderPtr;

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

String getSTSEndpointForRegion(std::string_view region, std::string_view scheme)
{
    return fmt::format("{}://sts.{}.{}", scheme, region, getPartitionDomain(region));
}

void CredentialsRefreshState::setLoaded()
{
    last_loaded_ms = getCurrentTimeMs();
}

bool CredentialsRefreshState::isTimeToRefresh(Int64 reload_frequency_ms) const
{
    return getCurrentTimeMs() - last_loaded_ms > reload_frequency_ms;
}

/// The paths of the resources begin with a slash. The AWS SDK dropped the empty segments of a path,
/// so an endpoint with a trailing slash, such as `http://metadata-proxy:8080/`, worked, and it still has to.
static String removeTrailingSlashes(std::string_view endpoint)
{
    while (endpoint.ends_with('/'))
        endpoint.remove_suffix(1);
    return String(endpoint);
}

AWSEC2MetadataClient::AWSEC2MetadataClient(const PocoHTTPClientConfiguration & client_configuration, const char * endpoint_)
    : endpoint(removeTrailingSlashes(endpoint_))
    , client(std::make_shared<PocoHTTPClient>(client_configuration), getRetryStrategy(client_configuration), client_configuration.user_agent)
    , logger(getLogger("AWSEC2InstanceProfileConfigLoader"))
{
}

String AWSEC2MetadataClient::getResource(const char * resource_path) const
{
    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, endpoint + resource_path);
    return client.send(request).body;
}

String AWSEC2MetadataClient::getDefaultCredentials() const
{
    String credentials_string;
    {
        std::lock_guard locker(token_mutex);

        LOG_TRACE(logger, "Getting default credentials for ec2 instance from {}", endpoint);
        auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, endpoint + EC2_SECURITY_CREDENTIALS_RESOURCE);
        auto response = client.send(request);
        credentials_string = std::move(response.body);
        if (response.status == Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED)
        {
            return {};
        }
    }

    /// The service lists the names of the roles of the instance, one per line. There is one role.
    auto trimmed_credentials_string = trimWhitespace(credentials_string);
    if (trimmed_credentials_string.empty())
        return {};

    LOG_DEBUG(logger, "Calling EC2MetadataService resource, {} returned credential string {}.",
            EC2_SECURITY_CREDENTIALS_RESOURCE, trimmed_credentials_string);

    auto role_name = trimWhitespace(trimmed_credentials_string.substr(0, trimmed_credentials_string.find('\n')));

    String resource_path = fmt::format("{}/{}", EC2_SECURITY_CREDENTIALS_RESOURCE, role_name);
    LOG_DEBUG(logger, "Calling EC2MetadataService resource {}.", resource_path);
    return getResource(resource_path.c_str());
}

String AWSEC2MetadataClient::getDefaultCredentialsSecurely() const
{
    auto [token, response_code] = getEC2MetadataToken();
    if (response_code == Poco::Net::HTTPResponse::HTTP_BAD_REQUEST || response_code == 0)
    {
        /// At least the host should be available and reply, otherwise neither IMDSv2 nor IMDSv1 are usable.
        return {};
    }
    if (response_code != Poco::Net::HTTPResponse::HTTP_OK || token.empty())
    {
        LOG_TRACE(
            logger,
            "Calling EC2MetadataService to get token failed, "
            "falling back to a less secure way. HTTP response code: {}",
            response_code);
        return getDefaultCredentials();
    }

    auto profile_request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, endpoint + EC2_SECURITY_CREDENTIALS_RESOURCE);
    profile_request.setHeader(EC2_IMDS_TOKEN_HEADER, String(std::string_view(token)));
    auto profile_string = client.send(profile_request).body;

    auto trimmed_profile_string = trimWhitespace(profile_string);

    LOG_DEBUG(logger, "Calling EC2MetadataService resource, {} with token returned profile string {}.",
            EC2_SECURITY_CREDENTIALS_RESOURCE, trimmed_profile_string);

    if (trimmed_profile_string.empty())
    {
        LOG_WARNING(logger, "Calling EC2Metadataservice to get profiles failed.");
        return {};
    }

    auto role_name = trimWhitespace(trimmed_profile_string.substr(0, trimmed_profile_string.find('\n')));

    String url = fmt::format("{}{}/{}", endpoint, EC2_SECURITY_CREDENTIALS_RESOURCE, role_name);
    auto credentials_request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, url);
    credentials_request.setHeader(EC2_IMDS_TOKEN_HEADER, String(std::string_view(token)));
    LOG_DEBUG(logger, "Calling EC2MetadataService resource {} with token.", url);
    return client.send(credentials_request).body;
}

std::pair<SecretString, int> AWSEC2MetadataClient::getEC2MetadataToken() const
{
    std::lock_guard locker(token_mutex);

    auto token_request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Put, endpoint + EC2_IMDS_TOKEN_RESOURCE);
    token_request.setHeader(EC2_IMDS_TOKEN_TTL_HEADER, EC2_IMDS_TOKEN_TTL_DEFAULT_VALUE);

    LOG_TRACE(logger, "Calling EC2MetadataService to get token.");
    const auto response = client.send(token_request);
    return {SecretString(trimWhitespace(response.body)), response.status};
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

/// Whether requests can be sent to the endpoint of the instance metadata service. A bad value of
/// `AWS_EC2_METADATA_SERVICE_ENDPOINT` or `AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE` gives an endpoint without a host,
/// and then the provider is not added to the chain, so that the providers after it are asked.
static bool isUsableAWSMetadataEndpoint(const String & endpoint)
{
    if (endpoint.empty())
        return false;

    try
    {
        /// Validate it as the metadata client takes it: an endpoint without a scheme, such as `host:port`, is an `http` one.
        AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, endpoint);
        return true;
    }
    catch (const Poco::Exception & e)
    {
        /// Both ours and the one of `Poco::URI` for a malformed URL.
        LOG_ERROR(getLogger("AWSEC2InstanceProfileConfigLoader"),
            "The endpoint of the EC2 instance metadata service is unusable (check AWS_EC2_METADATA_SERVICE_ENDPOINT "
            "and AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE): {}", e.displayText());
        return false;
    }
}

std::shared_ptr<AWSEC2MetadataClient> createEC2MetadataClient(const PocoHTTPClientConfiguration & client_configuration)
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

bool AWSEC2InstanceProfileConfigLoader::load()
{
    auto credentials_str = use_secure_pull ? client->getDefaultCredentialsSecurely() : client->getDefaultCredentials();

    /// The service has given nothing, for example because it is throttled. The credentials that are already here stay.
    if (credentials_str.empty())
        return false;

    auto credentials_doc = tryParseJSONObject(credentials_str);
    if (!credentials_doc)
    {
        LOG_ERROR(logger, "Failed to parse output from EC2MetadataService.");
        return false;
    }

    /// The expiration time of the response is not used: the credentials are asked for again
    /// every five minutes, and the service renews them well before they expire.
    AWS::Credentials candidate(
        getJSONString(credentials_doc, "AccessKeyId"), getJSONString(credentials_doc, "SecretAccessKey"), getJSONString(credentials_doc, "Token"));

    /// A response without the key pair does not replace the credentials that are already here.
    if (!candidate.isComplete())
    {
        LOG_ERROR(logger, "The response of EC2MetadataService has no access key or secret key.");
        return false;
    }

    credentials = std::move(candidate);
    LOG_TRACE(logger, "Successfully pulled credentials from EC2MetadataService with access key.");

    return true;
}

AWSInstanceProfileCredentialsProvider::AWSInstanceProfileCredentialsProvider(const std::shared_ptr<AWSEC2InstanceProfileConfigLoader> & config_loader)
    : ec2_metadata_config_loader(config_loader)
    , load_frequency_ms(CREDENTIALS_REFRESH_THRESHOLD_MS)
    , logger(getLogger("AWSInstanceProfileCredentialsProvider"))
{
    LOG_INFO(logger, "Creating Instance with injected EC2MetadataClient and refresh rate.");
}

AWS::Credentials AWSInstanceProfileCredentialsProvider::getCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (refresh_state.isTimeToRefresh(load_frequency_ms))
        reload();
    return ec2_metadata_config_loader->getCredentials();
}

void AWSInstanceProfileCredentialsProvider::setNeedRefresh()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    refresh_state.setNeedRefresh();
}

void AWSInstanceProfileCredentialsProvider::reload()
{
    LOG_INFO(logger, "Credentials have expired, attempting to repull from EC2 Metadata Service.");
    auto old_credentials = ec2_metadata_config_loader->getCredentials();

    ec2_metadata_config_loader->load();
    refresh_state.setLoaded();

    const auto & new_credentials = ec2_metadata_config_loader->getCredentials();
    LOG_INFO(logger, "Got {}credentials from EC2 Metadata Service",
             new_credentials.isEmpty() ? "empty " : ((new_credentials == old_credentials) ? "same " : ""));
}

void AWSInstanceProfileCredentialsProvider::CacheKey::updateHash(SipHash & hash) const
{
    hash.update(endpoint);
    hash.update(use_secure_pull);
}

AWS::CredentialsProviderPtr AWSInstanceProfileCredentialsProvider::create(
    const PocoHTTPClientConfiguration & client_configuration, bool use_secure_pull)
{
    auto endpoint = getAWSMetadataEndpoint();

    return CredentialsProviderCache::instance().getOrSet(
        AWSInstanceProfileCredentialsProvider::CacheKey{endpoint, use_secure_pull},
        [&]
        {
            auto ec2_metadata_client = std::make_shared<AWSEC2MetadataClient>(client_configuration, endpoint.c_str());
            auto config_loader = std::make_shared<AWSEC2InstanceProfileConfigLoader>(ec2_metadata_client, use_secure_pull);
            return std::make_shared<AWSInstanceProfileCredentialsProvider>(config_loader);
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

String AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::resolveStsRegion(std::string_view configured_region, std::string_view client_region)
{
    if (!configured_region.empty())
        return String(configured_region);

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
        return String(client_region);

    return US_EAST_1_REGION;
}

bool AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::isWebIdentityConfigured(std::string_view role_arn_)
{
    auto resolved = resolveWebIdentitySettingsFromEnvironmentAndProfile(role_arn_);
    // Either field set means that the operator likely intends web identity, so we still add the provider to warn about misconf. later
    return !resolved.token_file.empty() || !resolved.role_arn.empty();
}

AWS::CredentialsProviderPtr AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::create(
    DB::S3::PocoHTTPClientConfiguration & aws_client_configuration, uint64_t expiration_window_seconds_, std::string_view role_arn_)
{
    auto logger = getLogger("AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider");

    auto resolved = resolveWebIdentitySettingsFromEnvironmentAndProfile(role_arn_);
    String role_arn = std::move(resolved.role_arn);
    String token_file = std::move(resolved.token_file);
    String session_name = std::move(resolved.session_name);
    String tmp_region = std::move(resolved.tmp_region);

    auto empty_credentials = std::make_shared<AWS::AnonymousCredentialsProvider>();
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
    /// credentials are not for an S3 client. It is not in `region`: `createClientConfiguration` leaves there
    /// the default region, such as `AWS_REGION` or the region of the AWS profile.
    const bool sts_region_is_from_s3_client = tmp_region.empty();
    tmp_region = resolveStsRegion(tmp_region, aws_client_configuration.force_region);
    LOG_DEBUG(logger, "Resolved STS region to be {}", tmp_region);

    bool cache_on_session_name = true;
    if (session_name.empty())
    {
        session_name = toString(UUIDHelpers::generateV4());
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
            return std::make_shared<AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider>(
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
    String role_arn_,
    String token_file_,
    String session_name_,
    String tmp_region,
    bool sts_region_is_from_s3_client)
    : role_arn(std::move(role_arn_))
    , token_file(std::move(token_file_))
    , session_name(std::move(session_name_))
    , logger(getLogger("AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider"))
    , expiration_window_seconds(expiration_window_seconds_)
{
    aws_client_configuration.scheme = "https";
    aws_client_configuration.region = std::move(tmp_region);

    /// `AWS_ENDPOINT_URL` names an endpoint for every service, and on-prem setups sometimes point it at MinIO.
    /// So only the variable of STS is read here.
    if (auto sts_endpoint = AWS::getEnvironmentVariable("AWS_ENDPOINT_URL_STS"); !sts_endpoint.empty())
    {
        LOG_INFO(logger, "Using STS endpoint {} from AWS_ENDPOINT_URL_STS", sts_endpoint);
        aws_client_configuration.endpoint_override = std::move(sts_endpoint);
    }

    /// Use ClickHouse's retry strategy so the STS web-identity client stays bounded and respects query
    /// cancellation / max_execution_time (its `shouldRetry` checks whether the query is cancelled).
    auto credentials_retry_strategy = aws_client_configuration.retry_strategy;
    credentials_retry_strategy.max_retries = 3;
    aws_client_configuration.retry_strategy_override = std::make_shared<Client::RetryStrategy>(credentials_retry_strategy);

    /// An error of STS is an XML document, which tells whether the request is worth sending again.
    client = std::make_unique<AWS::ResourceClient>(
        std::make_shared<PocoHTTPClient>(aws_client_configuration),
        aws_client_configuration.retry_strategy_override,
        aws_client_configuration.user_agent,
        AWS::ServiceClient::ErrorFormat::XML);

    endpoint = aws_client_configuration.endpoint_override.empty()
        ? getSTSEndpointForRegion(aws_client_configuration.region)
        : aws_client_configuration.endpoint_override;

    /// The STS endpoint of the region of the S3 client is a host which the server did not access before that region
    /// was taken into account, and `remote_url_allow_hosts` may list only the hosts which it accessed: the S3 endpoint
    /// and `sts.us-east-1.amazonaws.com`. So this endpoint is used only while it is allowed, see `getStsEndpoint`.
    if (sts_region_is_from_s3_client && aws_client_configuration.endpoint_override.empty()
        && aws_client_configuration.region != US_EAST_1_REGION)
    {
        endpoint_for_default_region = getSTSEndpointForRegion(US_EAST_1_REGION);
        remote_host_filter = &aws_client_configuration.remote_host_filter;
    }

    LOG_INFO(logger, "Creating STS AssumeRole with web identity creds provider.");
}

String AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::getStsEndpoint() const
{
    /// It is checked for every request, because the list of the allowed hosts is reloaded with the configuration.
    /// If the endpoint is not allowed, STS is called in `us-east-1`, as before the region of the S3 client was taken into account.
    if (!endpoint_for_default_region.empty() && !remote_host_filter->checkURL(Poco::URI(endpoint), /* throw_on_error = */ false))
        return endpoint_for_default_region;
    return endpoint;
}

AWS::Credentials AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::getCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (!refresh_state.isSetNeedRefresh() && !areCredentialsEmptyOrExpired(credentials, expiration_window_seconds))
        return credentials;

    reload();
    return credentials;
}

void AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::setNeedRefresh()
{
    /// Wait for an ongoing refresh so its completion cannot clear this invalidation.
    std::lock_guard lock(get_aws_credentials_mutex);
    refresh_state.setNeedRefresh();
}

AWS::Credentials AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::requestCredentials(const String & sts_endpoint, std::string_view token) const
{
    /// The request is not signed: the token is what proves the identity.
    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Post, sts_endpoint);
    request.setHeader("content-type", "application/x-www-form-urlencoded");
    request.setBody(fmt::format(
        "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleSessionName={}&RoleArn={}&WebIdentityToken={}",
        AWS::encodeURIComponent(session_name),
        AWS::encodeURIComponent(role_arn),
        AWS::encodeURIComponent(token)));

    auto response = client->send(request);
    if (response.body.empty())
    {
        LOG_WARNING(logger, "Got no credentials from STS at {}. HTTP response code: {}. {}", sts_endpoint, response.status, response.error_message);
        return {};
    }

    const auto document = AWS::XML::tryParse(response.body);
    const auto * root_node = AWS::XML::getRoot(document);
    const auto * result_node = root_node;
    if (root_node && AWS::XML::getName(root_node) != "AssumeRoleWithWebIdentityResult")
        result_node = AWS::XML::getChild(root_node, "AssumeRoleWithWebIdentityResult");

    const auto * credentials_node = AWS::XML::getChild(result_node, "Credentials");
    if (!credentials_node)
    {
        LOG_WARNING(logger, "The response of STS at {} has no credentials", sts_endpoint);
        return {};
    }

    AWS::Credentials res(
        AWS::XML::getChildText(credentials_node, "AccessKeyId"),
        AWS::XML::getChildText(credentials_node, "SecretAccessKey"),
        AWS::XML::getChildText(credentials_node, "SessionToken"));

    /// An expiration time that is missing or cannot be read is the beginning of the epoch:
    /// such credentials are obtained anew every time, as with the AWS SDK.
    res.expiration = AWS::TimePoint{};
    if (const auto * expiration_node = AWS::XML::getChild(credentials_node, "Expiration"))
        res.expiration = AWS::tryParseDateTime(trimWhitespace(AWS::XML::getText(expiration_node))).value_or(AWS::TimePoint{});

    return res;
}

void AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::reload()
{
    LOG_INFO(logger, "Credentials have expired, attempting to renew from STS.");

    /// In a fiber a failed refresh without usable credentials is reported, as for `AssumeRole`: an unsigned request
    /// would be answered with `AccessDenied`, which hides the real cause.
    auto throw_in_fiber_without_usable_credentials = [&](std::string_view reason)
    {
        if (Silk::isInsideFiber() && (refresh_state.isSetNeedRefresh() || areCredentialsEmptyOrExpired(credentials, 0)))
            throw DB::Exception(ErrorCodes::S3_ERROR, "Failed to get credentials using AssumeRoleWithWebIdentity: {}", reason);
    };

    /// The platform replaces the token in the file from time to time, so the file is read for every request.
    const auto token = tryReadFile(token_file);
    if (!token)
    {
        throw_in_fiber_without_usable_credentials(fmt::format("can't open token file {}", token_file));
        LOG_INFO(logger, "Can't open token file: {}", token_file);
        return;
    }

    const String sts_endpoint = getStsEndpoint();
    if (sts_endpoint != endpoint)
        LOG_INFO(logger, "STS endpoint {} is not allowed by `remote_url_allow_hosts`, using {}", endpoint, sts_endpoint);

    auto new_credentials = requestCredentials(sts_endpoint, *token);
    if (new_credentials.isEmpty() && Silk::isInsideFiber())
    {
        throw_in_fiber_without_usable_credentials("STS returned no credentials");
        /// Keep the refresh state and cached `credentials` so the next call retries STS.
        LOG_WARNING(logger, "Failed to get credentials from STS, keeping the cached credentials");
        return;
    }
    refresh_state.setLoaded();

    LOG_INFO(logger, "Got {}credentials from STS",
             new_credentials.isEmpty() ? "empty " : ((new_credentials == credentials) ? "same " : ""));

    credentials = std::move(new_credentials);
}


SSOCredentialsProvider::SSOCredentialsProvider(DB::S3::PocoHTTPClientConfiguration aws_client_configuration_, uint64_t expiration_window_seconds_)
    : profile_to_use(AWS::getProfileName())
    , aws_client_configuration(std::move(aws_client_configuration_))
    , expiration_window_seconds(expiration_window_seconds_)
    , logger(getLogger(SSO_CREDENTIALS_PROVIDER_LOG_TAG))
{
    LOG_TRACE(logger, "Setting sso credentials provider to read config from {}", profile_to_use);
}

AWS::Credentials SSOCredentialsProvider::getCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (refresh_state.isSetNeedRefresh() || areCredentialsEmptyOrExpired(credentials, expiration_window_seconds))
        reload();

    /// The credentials that a service has rejected are not given out again, also when they could not be replaced.
    if (refresh_state.isSetNeedRefresh())
        return {};
    return credentials;
}

void SSOCredentialsProvider::setNeedRefresh()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    refresh_state.setNeedRefresh();
}

AWS::ResourceClient & SSOCredentialsProvider::getClient()
{
    if (!client)
    {
        aws_client_configuration.scheme = "https";

        /// The requests carry the bearer token of the session or the refresh token of the client: a redirect, which would
        /// repeat them at another origin, is not followed. The services of IAM Identity Center answer where they are asked.
        aws_client_configuration.follow_redirects = false;

        /// Use ClickHouse's retry strategy so the SSO client stays bounded and respects query cancellation /
        /// max_execution_time (its `shouldRetry` checks whether the query is cancelled).
        auto credentials_retry_strategy = aws_client_configuration.retry_strategy;
        credentials_retry_strategy.max_retries = 3;
        aws_client_configuration.retry_strategy_override = std::make_shared<Client::RetryStrategy>(credentials_retry_strategy);

        /// An error of the service is a JSON document, which tells whether the request is worth sending again.
        client = std::make_unique<AWS::ResourceClient>(
            std::make_shared<PocoHTTPClient>(aws_client_configuration),
            aws_client_configuration.retry_strategy_override,
            aws_client_configuration.user_agent,
            AWS::ServiceClient::ErrorFormat::JSON);
    }
    return *client;
}

SSOCredentialsProvider::CachedToken SSOCredentialsProvider::loadSessionTokenFile(const String & session_name) const
{
    CachedToken res;

    const String path = getSSOTokenFilePath(session_name);
    LOG_TEST(logger, "Preparing to load token from: {}", path);

    const auto content = tryReadFile(path);
    if (!content)
    {
        LOG_TEST(logger, "Unable to open token file on path: {}", path);
        return res;
    }

    const auto document = tryParseJSONObject(*content);
    if (!document)
    {
        LOG_TRACE(logger, "Failed to parse token file: {}", path);
        return res;
    }

    res.access_token = getJSONString(document, "accessToken");
    res.expires_at = AWS::tryParseDateTime(getJSONString(document, "expiresAt")).value_or(AWS::TimePoint{});
    res.refresh_token = getJSONString(document, "refreshToken");
    res.client_id = getJSONString(document, "clientId");
    res.client_secret = getJSONString(document, "clientSecret");
    res.registration_expires_at = getJSONString(document, "registrationExpiresAt");
    res.region = getJSONString(document, "region");
    res.start_url = getJSONString(document, "startUrl");
    return res;
}

bool SSOCredentialsProvider::writeSessionTokenFile(const String & session_name, const CachedToken & token) const
{
    const String path = getSSOTokenFilePath(session_name);
    if (path.empty())
        return false;

    LOG_TEST(logger, "Preparing to write token to: {}", path);

    Silk::ThreadModeScope thread_mode;

    /// The file is shared with the AWS CLI and with other processes: it is replaced at once by a complete one,
    /// which is written next to it first, so that nobody reads it empty or half-written, and a failed write leaves the old one.
    const String temporary_path = fmt::format("{}.{}.tmp", path, toString(UUIDHelpers::generateV4()));

    /// The file has secrets in it: only its owner gets access to it.
    int fd = ::open(temporary_path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
    {
        LOG_INFO(logger, "Unable to create a temporary token file for writing: {}", temporary_path);
        return false;
    }

    try
    {
        WriteBufferFromFile out(fd, temporary_path);
        writeJSONObjectOfStrings(
            out,
            {
                {"accessToken", token.access_token},
                {"expiresAt", token.expires_at == AWS::TimePoint{} ? String{} : AWS::formatISO8601(token.expires_at)},
                {"refreshToken", token.refresh_token},
                {"clientId", token.client_id},
                {"clientSecret", token.client_secret},
                {"registrationExpiresAt", token.registration_expires_at},
                {"region", token.region},
                {"startUrl", token.start_url},
            });
        out.finalize();
        out.close();
    }
    catch (...)
    {
        /// The descriptor is still ours if the constructor of `WriteBufferFromFile` threw before taking it.
        if (fd >= 0)
            [[maybe_unused]] int err = ::close(fd);
        /// Not to leave the secrets in a file that nobody reads.
        ::unlink(temporary_path.c_str());
        /// As when the file cannot be created or replaced: the caller keeps using the token it has.
        /// The message is about the file and does not contain the token.
        LOG_INFO(logger, "Unable to write the temporary token file {}: {}", temporary_path, getCurrentExceptionMessage(false));
        return false;
    }

    if (0 != ::rename(temporary_path.c_str(), path.c_str()))
    {
        LOG_INFO(logger, "Unable to replace the token file {}: {}", path, errnoToString());
        ::unlink(temporary_path.c_str());
        return false;
    }
    return true;
}

void SSOCredentialsProvider::refreshSessionToken(const String & session_name)
{
    /// The file is read again: it has what the refresh needs, and `aws sso login` could have put a new token there.
    CachedToken cached_token = loadSessionTokenFile(session_name);

    /// The token is refreshed at the service in the region of the session, with the refresh token,
    /// on behalf of the client that `aws sso login` has registered.
    const bool can_refresh = !cached_token.refresh_token.empty() && !cached_token.client_id.empty()
        && !cached_token.client_secret.empty() && isValidRegionName(cached_token.region);

    if (can_refresh)
    {
        auto request = AWS::ResourceClient::createRequest(
            AWS::HTTPMethod::Post, fmt::format("https://oidc.{}.{}/token", cached_token.region, getPartitionDomain(cached_token.region)));
        request.setHeader("content-type", "application/json");

        WriteBufferFromOwnString body;
        writeJSONObjectOfStrings(
            body,
            {
                {"clientId", cached_token.client_id},
                {"clientSecret", cached_token.client_secret},
                {"grantType", "refresh_token"},
                {"refreshToken", cached_token.refresh_token},
            });
        request.setBody(std::move(body.str()));

        const auto response = getClient().send(request);
        const auto document = tryParseJSONObject(response.body);
        const String access_token = document ? getJSONString(document, "accessToken") : String{};
        if (access_token.empty())
        {
            LOG_WARNING(
                logger,
                "Failed to refresh the access token of the SSO session {}. HTTP response code: {}. {}",
                session_name, response.status, response.error_message);
        }
        else
        {
            cached_token.access_token = access_token;
            cached_token.expires_at = std::chrono::system_clock::now() + std::chrono::seconds(document->optValue<Int64>("expiresIn", 0));
            if (const String refresh_token = getJSONString(document, "refreshToken"); !refresh_token.empty())
                cached_token.refresh_token = refresh_token;
            if (const String client_id = getJSONString(document, "clientId"); !client_id.empty())
                cached_token.client_id = client_id;

            /// The service has replaced the refresh token as well, and the next refresh, of this process or of another one,
            /// takes it from the file. So the new access token is used only once the file has it.
            if (!writeSessionTokenFile(session_name, cached_token))
                return;
        }
    }

    if (!cached_token.access_token.empty())
        session_token = {cached_token.access_token, cached_token.expires_at};
}

SSOCredentialsProvider::BearerToken SSOCredentialsProvider::getSessionToken(const String & session_name)
{
    const auto now = std::chrono::system_clock::now();

    if (session_token.token.empty())
    {
        CachedToken cached_token = loadSessionTokenFile(session_name);
        if (cached_token.access_token.empty())
        {
            LOG_TRACE(logger, "Access token for SSO not available");
        }
        else
        {
            /// A token that has expired already is taken as well: it is not given to anyone (see below), but it is what
            /// makes the refresh below ask for a new one, with the refresh token of the file, which lives much longer.
            if (cached_token.expires_at < now)
                LOG_ERROR(logger, "Cached Token is already expired at {}", AWS::formatISO8601(cached_token.expires_at));
            session_token = {std::move(cached_token.access_token), cached_token.expires_at};
        }
    }

    if (!session_token.token.empty()
        && now >= session_token.expiration - SSO_TOKEN_REFRESH_WINDOW
        && last_session_token_refresh_attempt + SSO_TOKEN_REFRESH_ATTEMPT_INTERVAL < now)
    {
        last_session_token_refresh_attempt = now;
        refreshSessionToken(session_name);
    }

    if (session_token.token.empty() || session_token.expiration <= std::chrono::system_clock::now())
    {
        LOG_ERROR(logger, "There is no usable access token of the SSO session {}", session_name);
        return {};
    }

    return session_token;
}

void SSOCredentialsProvider::reload()
{
    /// The profile and the session that it refers to are taken from the same reading of the configuration file.
    const auto profile_files = AWS::getCachedProfileFiles();
    static const AWS::Profile empty_profile;
    const auto * profile_or_null = profile_files->config.tryGetProfile(profile_to_use);
    const AWS::Profile & profile = profile_or_null ? *profile_or_null : empty_profile;

    /// The token files are read, and the token of an SSO session may be written back, in thread mode,
    /// while the requests to the service use the cooperative transport of the fiber.
    SecretString access_token;
    if (const auto * sso_session = profile_files->config.tryGetSSOSession(profile))
    {
        /// If we have an SSO session set, use the refreshed token.
        sso_region = sso_session->second.getValue("sso_region");
        auto token = getSessionToken(sso_session->first);
        expires_at = token.expiration;
        access_token = std::move(token.token);
    }
    else
    {
        /// The profile is not one of IAM Identity Center, which is the usual case: there is nothing to look for.
        const String & sso_start_url = profile.getValue("sso_start_url");
        if (sso_start_url.empty())
            return;

        const String sso_token_path = getSSOTokenFilePath(sso_start_url);
        LOG_TEST(logger, "Loading token from: {}", sso_token_path);
        sso_region = profile.getValue("sso_region");
        access_token = loadAccessTokenFile(sso_token_path);
    }

    if (access_token.empty())
        return;

    if (expires_at < std::chrono::system_clock::now())
    {
        LOG_TRACE(logger, "Cached Token expired at {}", AWS::formatISO8601(expires_at));
        return;
    }

    if (!isValidRegionName(sso_region))
    {
        LOG_WARNING(logger, "The profile {} has no valid region of the SSO service: '{}'", profile_to_use, sso_region);
        return;
    }

    LOG_TEST(logger, "Asking the SSO service of the region: {}", sso_region);

    const String & sso_account_id = profile.getValue("sso_account_id");

    auto request = AWS::ResourceClient::createRequest(
        AWS::HTTPMethod::Get, fmt::format("https://portal.sso.{}.{}/federation/credentials", sso_region, getPartitionDomain(sso_region)));
    request.setHeader("x-amz-sso_bearer_token", String(std::string_view(access_token)));
    request.query["account_id"] = sso_account_id;
    request.query["role_name"] = profile.getValue("sso_role_name");

    LOG_TRACE(logger, "Requesting credentials for the account {}", sso_account_id);
    const auto response = getClient().send(request);

    AWS::Credentials new_credentials;
    if (const auto document = tryParseJSONObject(response.body))
    {
        if (const auto role_credentials = document->getObject("roleCredentials"))
        {
            /// Without an expiration time in the response the credentials are obtained anew every time.
            new_credentials = AWS::Credentials(
                getJSONString(role_credentials, "accessKeyId"),
                getJSONString(role_credentials, "secretAccessKey"),
                getJSONString(role_credentials, "sessionToken"),
                AWS::TimePoint(std::chrono::milliseconds(role_credentials->optValue<Int64>("expiration", 0))));
        }
    }
    else
    {
        LOG_ERROR(logger, "Failed to get credentials from the SSO service. HTTP response code: {}. {}", response.status, response.error_message);
    }

    /// The credentials are asked for some time before the current ones expire. If the service has given none,
    /// the current ones are good until that time: they stay, and the next call asks the service again.
    /// Not if a service has rejected the current ones, which is what `setNeedRefresh` tells.
    if (new_credentials.isEmpty() && !refresh_state.isSetNeedRefresh() && !areCredentialsEmptyOrExpired(credentials, 0))
    {
        LOG_WARNING(logger, "Got no credentials from the SSO service, keeping the current ones until they expire");
        return;
    }

    refresh_state.setLoaded();

    LOG_INFO(logger, "Got {}credentials with AWS_ACCESS_KEY: {}",
             new_credentials.isEmpty() ? "empty " : ((credentials == new_credentials) ? "same " : ""),
             new_credentials.access_key_id);

    credentials = std::move(new_credentials);
}

SecretString SSOCredentialsProvider::loadAccessTokenFile(const String & sso_access_token_path)
{
    LOG_TEST(logger, "Preparing to load token from: {}", sso_access_token_path);

    const auto content = tryReadFile(sso_access_token_path);
    if (!content)
    {
        LOG_TEST(logger, "Unable to open token file on path: {}", sso_access_token_path);
        return {};
    }

    LOG_TEST(logger, "Reading content from token file: {}", sso_access_token_path);

    const auto document = tryParseJSONObject(*content);
    if (!document)
    {
        LOG_TRACE(logger, "Failed to parse token file: {}", sso_access_token_path);
        return {};
    }

    SecretString access_token(getJSONString(document, "accessToken"));
    const String expiration_str = getJSONString(document, "expiresAt");
    const auto expiration = AWS::tryParseDateTime(expiration_str);

    LOG_TEST(logger, "Token cache file contains an access token with expiration [{}]", expiration_str);

    if (access_token.empty() || !expiration)
    {
        LOG_TRACE(
            logger,
            "Token cache file failed because {}{}",
            (access_token.empty() ? "AccessToken was empty " : ""),
            (!expiration ? "failed to parse expiration" : ""));
        return {};
    }
    expires_at = *expiration;
    return access_token;
}

namespace
{

/// The credentials from the environment variables of the AWS tools.
class EnvironmentCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    AWS::Credentials getCredentials() override
    {
        /// The values go straight into the credentials, so that the secrets get no copies in ordinary memory.
        const auto get = [](const char * name) -> std::string_view
        {
            const char * value = clickhouseGetEnv(name);
            return value ? std::string_view(value) : std::string_view();
        };

        const auto access_key_id = get("AWS_ACCESS_KEY_ID");
        if (access_key_id.empty())
            return {};

        return AWS::Credentials(access_key_id, get("AWS_SECRET_ACCESS_KEY"), get("AWS_SESSION_TOKEN"));
    }
};

/// The credentials of a profile of the shared credentials file (the file `credentials` in `~/.aws`).
/// The file is read again every five minutes. Access is serialized with `std::mutex`,
/// and a fiber reads the file inside `Silk::ThreadModeScope`.
class ProfileConfigFileCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    ProfileConfigFileCredentialsProvider()
        : profile_to_use(AWS::getProfileName())
        , credentials_file_path(AWS::getCredentialsFilePath())
    {
        LOG_DEBUG(
            getLogger("ProfileConfigFileAWSCredentialsProvider"),
            "Setting provider to read credentials from {} for credentials file and {} for the config file, for use with profile {}",
            credentials_file_path,
            AWS::getConfigFilePath(),
            profile_to_use);
    }

    AWS::Credentials getCredentials() override
    {
        std::lock_guard lock(get_aws_credentials_mutex);
        if (refresh_state.isTimeToRefresh(CREDENTIALS_REFRESH_THRESHOLD_MS))
            reload();
        return credentials;
    }

    void setNeedRefresh() override
    {
        std::lock_guard lock(get_aws_credentials_mutex);
        refresh_state.setNeedRefresh();
    }

private:
    void reload()
    {
        {
            Silk::ThreadModeScope thread_mode;
            const auto profile_config = AWS::ProfileConfig::load(credentials_file_path, /* is_config_file = */ false);
            const auto * profile = profile_config.tryGetProfile(profile_to_use);
            credentials = profile ? profile->getCredentials() : AWS::Credentials{};
        }
        /// The file is read again after the same interval even when it is missing or empty.
        refresh_state.setLoaded();
    }

    const String profile_to_use;
    const String credentials_file_path;
    AWS::Credentials credentials;
    CredentialsRefreshState refresh_state;
    std::mutex get_aws_credentials_mutex;
};

/// The URL of the credentials endpoint of a container.
String getContainerCredentialsURL(const String & relative_uri, const String & absolute_uri)
{
    if (!relative_uri.empty())
        return fmt::format("http://{}{}", GeneralHTTPCredentialsProvider::AWS_ECS_CONTAINER_HOST, relative_uri);

    /// The scheme can be left out.
    return absolute_uri.contains("://") ? absolute_uri : "http://" + absolute_uri;
}

/// The addresses that the credentials of a container may be asked from without TLS:
/// the loopback ones, and the ones of the agents of ECS and EKS.
bool isAllowedContainerCredentialsAddress(const Poco::Net::IPAddress & address)
{
    return address.isLoopback()
        || address == Poco::Net::IPAddress(GeneralHTTPCredentialsProvider::AWS_ECS_CONTAINER_HOST)
        || address == Poco::Net::IPAddress(GeneralHTTPCredentialsProvider::AWS_EKS_CONTAINER_HOST)
        || address == Poco::Net::IPAddress(GeneralHTTPCredentialsProvider::AWS_EKS_CONTAINER_HOST_IPV6);
}

}

bool GeneralHTTPCredentialsProvider::isEndpointAllowed(const String & relative_uri, const String & absolute_uri, const String & auth_token_)
{
    auto log = getLogger("GeneralHTTPCredentialsProvider");

    /// The token is sent as the value of a header: the whitespace around it is not a part of it,
    /// and a line break inside it would end the header.
    if (trimWhitespace(auth_token_).find_first_of("\r\n") != std::string_view::npos)
    {
        LOG_WARNING(log, "Can't use General HTTP Provider: AWS_CONTAINER_AUTHORIZATION_TOKEN env value contains invalid characters (\\r\\n)");
        return false;
    }

    if (!relative_uri.empty())
    {
        /// The full URI is not used if there is a relative one. It is a path at the address of ECS.
        if (relative_uri.front() != '/')
        {
            LOG_WARNING(log, "Can't use General HTTP Provider: AWS_CONTAINER_CREDENTIALS_RELATIVE_URI does not begin with /");
            return false;
        }
        return true;
    }

    if (absolute_uri.empty())
        return false;

    Poco::URI uri;
    try
    {
        uri = Poco::URI(getContainerCredentialsURL(relative_uri, absolute_uri));
    }
    catch (const Poco::SyntaxException &)
    {
        LOG_WARNING(log, "Can't use General HTTP Provider: AWS_CONTAINER_CREDENTIALS_FULL_URI is malformed: {}", absolute_uri);
        return false;
    }

    /// With TLS the host may be any.
    if (uri.getScheme() == "https")
        return true;

    const String & host = uri.getHost();
    if (uri.getScheme() == "http")
    {
        Poco::Net::IPAddress address;
        if (Poco::Net::IPAddress::tryParse(host, address))
        {
            if (isAllowedContainerCredentialsAddress(address))
                return true;
        }
        else
        {
            /// A host name is allowed if every address of it is. A name that cannot be resolved is not allowed.
            try
            {
                /// The resolver can block.
                Silk::ThreadModeScope thread_mode;
                const auto addresses = DNSResolver::instance().resolveHostAll(host);
                if (!addresses.empty() && std::ranges::all_of(addresses, isAllowedContainerCredentialsAddress))
                    return true;
            }
            catch (const DB::Exception & e)
            {
                LOG_WARNING(log, "Can't resolve the host of AWS_CONTAINER_CREDENTIALS_FULL_URI: {}", e.message());
            }
        }
    }

    LOG_WARNING(log, "Can't use General HTTP Provider: AWS_CONTAINER_CREDENTIALS_FULL_URI is not HTTPS and is not within loop back CIDR: {}", host);
    return false;
}

GeneralHTTPCredentialsProvider::GeneralHTTPCredentialsProvider(
    const PocoHTTPClientConfiguration & client_configuration,
    const String & relative_uri,
    const String & absolute_uri,
    const String & auth_token_,
    const String & auth_token_file_path_)
    : auth_token(trimWhitespace(auth_token_))
    , auth_token_file_path(auth_token_file_path_)
    , logger(getLogger("GeneralHTTPCredentialsProvider"))
{
    if (!isEndpointAllowed(relative_uri, absolute_uri, auth_token_))
        return;

    LOG_INFO(logger, "Creating GeneralHTTPCredentialsProvider with refresh rate {}", CREDENTIALS_REFRESH_THRESHOLD_MS);
    url = getContainerCredentialsURL(relative_uri, absolute_uri);
    client = std::make_unique<AWS::ResourceClient>(
        std::make_shared<PocoHTTPClient>(client_configuration), getRetryStrategy(client_configuration), client_configuration.user_agent);
}

bool GeneralHTTPCredentialsProvider::expiresSoon() const
{
    return credentials.expiration
        && *credentials.expiration - std::chrono::system_clock::now() < std::chrono::milliseconds(CREDENTIALS_EXPIRATION_GRACE_PERIOD_MS);
}

AWS::Credentials GeneralHTTPCredentialsProvider::getCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (credentials.isEmpty() || refresh_state.isTimeToRefresh(CREDENTIALS_REFRESH_THRESHOLD_MS) || expiresSoon())
        reload();
    return credentials;
}

void GeneralHTTPCredentialsProvider::setNeedRefresh()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    refresh_state.setNeedRefresh();
}

void GeneralHTTPCredentialsProvider::reload()
{
    LOG_INFO(logger, "Credentials have expired or will expire, attempting to re-pull from ECS IAM Service.");

    if (!client)
    {
        LOG_ERROR(logger, "Unable to retrieve credentials: ECS Credentials client is not initialized.");
        return;
    }

    if (!auth_token_file_path.empty())
    {
        /// The platform replaces the token in the file from time to time, so the file is read for every request.
        /// Without the token the endpoint gives nothing, so there is no request if the token cannot be read.
        const auto token_from_file = tryReadFile(auth_token_file_path);
        if (!token_from_file)
        {
            LOG_ERROR(logger, "Unable to retrieve credentials: failed to open Auth Token file.");
            return;
        }
        /// A file often ends with a line break, which is not a part of the token.
        const std::string_view token = trimWhitespace(*token_from_file);
        if (token.find_first_of("\r\n") != std::string_view::npos)
        {
            LOG_ERROR(logger, "Unable to retrieve credentials: file in AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE contains invalid characters (\\r\\n)");
            return;
        }
        auth_token = SecretString(token);
    }

    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, url);
    if (!auth_token.empty())
        request.setHeader("authorization", String(std::string_view(auth_token)));

    const auto response = client->send(request);
    if (response.body.empty())
    {
        LOG_WARNING(logger, "Got no credentials from ECSCredentialService. HTTP response code: {}. {}", response.status, response.error_message);
        return;
    }

    const auto credentials_doc = tryParseJSONObject(response.body);
    if (!credentials_doc)
    {
        LOG_ERROR(logger, "Failed to parse output from ECSCredentialService.");
        return;
    }

    /// An expiration time that cannot be read is the beginning of the epoch: such credentials are obtained anew every time.
    AWS::Credentials candidate(
        getJSONString(credentials_doc, "AccessKeyId"),
        getJSONString(credentials_doc, "SecretAccessKey"),
        getJSONString(credentials_doc, "Token"),
        AWS::tryParseDateTime(getJSONString(credentials_doc, "Expiration")).value_or(AWS::TimePoint{}));

    /// A response without the key pair (for example, an error object) does not replace the credentials that are already here.
    if (!candidate.isComplete())
    {
        LOG_ERROR(logger, "The response of ECSCredentialService has no access key or secret key.");
        return;
    }
    credentials = std::move(candidate);
    LOG_DEBUG(logger, "Successfully pulled credentials from metadata service with access key {}", credentials.access_key_id);

    refresh_state.setLoaded();
}

static AWS::CredentialsProviderPtr createWebIdentityProvider(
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
        const AWS::Credentials & credentials,
        const CredentialsConfiguration & credentials_configuration)
{
    auto logger = getLogger("S3CredentialsProviderChain");

    /// we don't provide any credentials to avoid signing
    if (credentials_configuration.no_sign_request || boost::iequals(configuration.http_client, "gcp_oauth"))
        return;

    /// add explicit credentials to the front of the chain
    /// because it's manually defined by the user.
    /// Even a half of a key pair is what the user has defined: it is not replaced with the credentials of the server.
    if (!credentials.access_key_id.empty() || !credentials.secret_access_key.empty())
    {
        addProvider(std::make_shared<AWS::StaticCredentialsProvider>(credentials));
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

        /// This is the chain of the providers that the AWS tools use by default, with the client configuration of ClickHouse,
        /// and without the provider that runs a process, because it's useless in our case.
        ///
        /// The providers are tried one by one. Some of providers (like the one of the credentials file) can be
        /// quite verbose even if nobody configured them. So we use our provider first and only after it use default providers.
        /// STS web identity is added only when role ARN or token file are configured (likely a misconfiguration)
        //  additionally, plain EC2/IMDS setups avoid extra warning
        if (AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::isWebIdentityConfigured(credentials_configuration.kms_role_arn))
        {
            addProvider(createWebIdentityProvider(configuration, credentials_configuration, credentials_configuration.kms_role_arn));
        }

        addProvider(std::make_shared<EnvironmentCredentialsProvider>());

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
            addProvider(std::make_shared<SSOCredentialsProvider>(
                std::move(aws_client_configuration), credentials_configuration.expiration_window_seconds));
        }

        /// ECS TaskRole Credentials only available when ENVIRONMENT VARIABLE is set.
        const auto relative_uri = AWS::getEnvironmentVariable(AWS_ECS_CONTAINER_CREDENTIALS_RELATIVE_URI);
        LOG_DEBUG(logger, "The environment variable value {} is {}", AWS_ECS_CONTAINER_CREDENTIALS_RELATIVE_URI,
                relative_uri);

        const auto absolute_uri = AWS::getEnvironmentVariable(AWS_ECS_CONTAINER_CREDENTIALS_FULL_URI);
        LOG_DEBUG(logger, "The environment variable value {} is {}", AWS_ECS_CONTAINER_CREDENTIALS_FULL_URI,
                absolute_uri);

        const auto ec2_metadata_disabled = AWS::getEnvironmentVariable(AWS_EC2_METADATA_DISABLED);
        LOG_DEBUG(logger, "The environment variable value {} is {}", AWS_EC2_METADATA_DISABLED,
                ec2_metadata_disabled);

        /// The credentials endpoint of a container is local: the requests go to it directly, not through a proxy,
        /// with timeouts of a second, and a request is sent again once.
        const auto create_container_credentials_client_configuration = [&]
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
                "http");

            aws_client_configuration.per_request_configuration = {};
            aws_client_configuration.error_report = {};
            aws_client_configuration.connect_timeout_ms = 1000;
            aws_client_configuration.request_timeout_ms = 1000;
            aws_client_configuration.s3_use_adaptive_timeouts = false;
            aws_client_configuration.retry_strategy_override
                = std::make_shared<AWS::ExponentialRetryStrategy>(/* max_retries_ = */ 1, /* scale_factor_ms_ = */ 1000);
            return aws_client_configuration;
        };

        if (!relative_uri.empty())
        {
            addProvider(std::make_shared<GeneralHTTPCredentialsProvider>(
                create_container_credentials_client_configuration(), relative_uri, /* absolute_uri = */ String{}));
            LOG_INFO(logger, "Added ECS metadata service credentials provider with relative path: [{}] to the provider chain.",
                    relative_uri);
        }
        else if (!absolute_uri.empty())
        {
            auto token = AWS::getEnvironmentVariable(AWS_ECS_CONTAINER_AUTHORIZATION_TOKEN);
            const auto token_path = AWS::getEnvironmentVariable(AWS_ECS_CONTAINER_AUTHORIZATION_TOKEN_FILE);

            addProvider(std::make_shared<GeneralHTTPCredentialsProvider>(
                create_container_credentials_client_configuration(),
                relative_uri,
                absolute_uri,
                token,
                token_path
            ));

            /// DO NOT log the value of the authorization token for security purposes.
            LOG_INFO(logger, "Added ECS credentials provider with URI: [{}] to the provider chain with a{} authorization token.",
                    absolute_uri, token.empty() ? "n empty" : " non-empty");
        }
        else if (Poco::toLower(ec2_metadata_disabled) == "true")
        {
            LOG_DEBUG(logger, "The EC2 metadata service credentials provider is disabled by {}", AWS_EC2_METADATA_DISABLED);
        }
        else if (!isUsableAWSMetadataEndpoint(getAWSMetadataEndpoint()))
        {
            LOG_INFO(logger, "The EC2 metadata service credentials provider is not added to the provider chain, because its endpoint is unusable.");
        }
        else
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
                "http");

            /// EC2MetadataService throttles by delaying the response so the service client should set a large read timeout.
            /// EC2MetadataService delay is in order of seconds so it only make sense to retry after a couple of seconds.
            /// But the connection timeout should be small because there is the case when there is no IMDS at all,
            /// like outside of the cloud, on your own machines.
            aws_client_configuration.connect_timeout_ms = 50;
            aws_client_configuration.request_timeout_ms = 1000;

            /// Cancellation-aware, bounded retry (IMDS is local and fast; keep a single retry as before).
            auto credentials_retry_strategy = aws_client_configuration.retry_strategy;
            credentials_retry_strategy.max_retries = 1;
            aws_client_configuration.retry_strategy_override = std::make_shared<Client::RetryStrategy>(credentials_retry_strategy);

            addProvider(AWSInstanceProfileCredentialsProvider::create(
                aws_client_configuration, !credentials_configuration.use_insecure_imds_request));
            LOG_INFO(logger, "Added EC2 metadata service credentials provider to the provider chain.");
        }

        /// The AWS config/credentials file is a server-ambient credential source just like the environment
        /// and IMDS providers above, so it is gated by `use_environment_credentials` too: with the setting
        /// disabled the chain stays empty and the request goes out unsigned (anonymous).
        /// Quite verbose provider (argues if file with credentials doesn't exist) so it's the last one
        /// in chain.
        addProvider(std::make_shared<ProfileConfigFileCredentialsProvider>());
    }
}

void S3CredentialsProviderChain::addProvider(AWS::CredentialsProviderPtr provider)
{
    providers.push_back(std::move(provider));
}

AWS::Credentials S3CredentialsProviderChain::getCredentials()
{
    std::lock_guard lock(mutex);
    if (cached_provider)
    {
        auto credentials = cached_provider->getCredentials();
        if (credentials.isComplete())
            return credentials;
    }

    for (const auto & provider : providers)
    {
        auto credentials = provider->getCredentials();
        if (credentials.isComplete())
        {
            cached_provider = provider;
            return credentials;
        }
    }

    return {};
}

void S3CredentialsProviderChain::setNeedRefresh()
{
    for (const auto & provider : providers)
        provider->setNeedRefresh();

    std::lock_guard lock(mutex);
    cached_provider.reset();
}

AssumeRoleRequest::AssumeRoleRequest(
    String role_arn_, String role_session_name_, String external_id_, String policy_, std::optional<String> web_identity_token_)
    : role_arn(std::move(role_arn_))
    , role_session_name(std::move(role_session_name_))
    , external_id(std::move(external_id_))
    , policy(std::move(policy_))
    , web_identity_token(std::move(web_identity_token_))
{
}

String AssumeRoleRequest::serializePayload() const
{
    String res = fmt::format("Action={}&Version=2011-06-15", getServiceRequestName());
    res += "&RoleArn=" + AWS::encodeURIComponent(role_arn);
    res += "&RoleSessionName=" + AWS::encodeURIComponent(role_session_name);
    /// ExternalId is optional; STS rejects an empty value, so only send it when configured.
    if (!external_id.empty())
        res += "&ExternalId=" + AWS::encodeURIComponent(external_id);
    if (usesWebIdentity())
        res += "&WebIdentityToken=" + AWS::encodeURIComponent(*web_identity_token);
    /// Policy is optional.
    if (!policy.empty())
        res += "&Policy=" + AWS::encodeURIComponent(policy);
    return res;
}

AssumeRoleResult::AssumeRoleResult(const String & response_body, const String & result_node_name)
{
    /// Without an expiration time in the response the credentials are obtained anew every time.
    credentials.expiration = AWS::TimePoint{};

    auto log = getLogger("AssumeRoleResult");

    const auto document = AWS::XML::tryParse(response_body);
    const auto * response_node = AWS::XML::getRoot(document);
    if (!response_node)
    {
        LOG_WARNING(log, "Response is empty");
        return;
    }

    const auto * assume_role_result_node = AWS::XML::getChild(response_node, result_node_name);
    if (!assume_role_result_node)
    {
        LOG_WARNING(log, "{} node is missing", result_node_name);
        return;
    }

    const auto * credentials_node = AWS::XML::getChild(assume_role_result_node, "Credentials");
    if (!credentials_node)
    {
        LOG_WARNING(log, "Credentials node is missing");
        return;
    }

    const auto get_credential_value_from_node = [&](const char * node_name) -> String
    {
        const auto * node = AWS::XML::getChild(credentials_node, node_name);
        if (!node)
        {
            LOG_WARNING(log, "{} node is missing", node_name);
            return {};
        }
        return AWS::XML::getText(node);
    };

    credentials.access_key_id = get_credential_value_from_node("AccessKeyId");
    credentials.secret_access_key = get_credential_value_from_node("SecretAccessKey");
    credentials.session_token = get_credential_value_from_node("SessionToken");
    if (const auto expiration = AWS::tryParseDateTime(trimWhitespace(get_credential_value_from_node("Expiration"))))
        credentials.expiration = *expiration;
}

AWSAssumeRoleClient::AWSAssumeRoleClient(
    const AWS::CredentialsProviderPtr & credentials_provider,
    const DB::S3::PocoHTTPClientConfiguration & client_configuration,
    std::string_view sts_endpoint_override)
    : endpoint(sts_endpoint_override)
{
    /// Only use the STS-specific variable because `AWS_ENDPOINT_URL` may point at an S3-compatible store.
    if (endpoint.empty())
        endpoint = AWS::getEnvironmentVariable("AWS_ENDPOINT_URL_STS");

    if (endpoint.empty())
    {
        const std::string_view scheme = client_configuration.scheme == "http" ? "http" : "https";

        /// A regional endpoint is in the domain of the partition of the region, e.g. `sts.cn-north-1.amazonaws.com.cn`.
        if (client_configuration.region != AWS_GLOBAL_REGION)
            endpoint = getSTSEndpointForRegion(client_configuration.region, scheme);
        else
            endpoint = fmt::format("{}://sts.amazonaws.com", scheme);
    }
    else if (!endpoint.contains("://"))
    {
        /// An endpoint without a scheme, such as `host:port`, is an `http` one, as the AWS SDK took it.
        endpoint.insert(0, "http://");
    }

    /// The request is signed with its body, which has all of its parameters.
    AWS::ServiceClient::Configuration service_configuration;
    service_configuration.endpoint = endpoint;
    service_configuration.signing.region = getSignerRegion(client_configuration.region);
    service_configuration.signing.service = "sts";
    service_configuration.signing.double_encode_path = false;
    service_configuration.signing.sign_payload = true;
    service_configuration.error_format = AWS::ServiceClient::ErrorFormat::XML;
    service_configuration.user_agent = client_configuration.user_agent;

    auto http_client = std::make_shared<PocoHTTPClient>(client_configuration);
    auto retry_strategy = getRetryStrategy(client_configuration);
    client = std::make_unique<AWS::ServiceClient>(http_client, credentials_provider, retry_strategy, service_configuration);
    /// The requests of this client are not signed, because it has no credentials provider.
    unsigned_client = std::make_unique<AWS::ServiceClient>(
        std::move(http_client), /*credentials_provider*/ nullptr, std::move(retry_strategy), std::move(service_configuration));
}

std::shared_ptr<AWSAssumeRoleClient> AWSAssumeRoleClient::create(
    const AWS::CredentialsProviderPtr & credentials_provider,
    const DB::S3::PocoHTTPClientConfiguration & client_configuration,
    std::string_view sts_endpoint_override)
{
    /// Give the STS AssumeRole client ClickHouse's bounded, cancellation-aware retry strategy and
    /// per-attempt timeout (never longer than the caller's) so an AssumeRole against a slow/unreachable
    /// STS endpoint stays bounded and respects query cancellation.
    auto sts_client_configuration = client_configuration;

    /// At most 3 retries.
    auto sts_retry_strategy = sts_client_configuration.retry_strategy;
    sts_retry_strategy.max_retries = std::min(sts_retry_strategy.max_retries, static_cast<unsigned int>(3));
    sts_client_configuration.retry_strategy_override = std::make_shared<Client::RetryStrategy>(sts_retry_strategy);

    /// Keep the caller's timeouts only if they are set and within the caps.
    if (sts_client_configuration.connect_timeout_ms == 0 || sts_client_configuration.connect_timeout_ms > DEFAULT_CONNECT_TIMEOUT_MS)
        sts_client_configuration.connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS;
    if (sts_client_configuration.request_timeout_ms == 0 || sts_client_configuration.request_timeout_ms > DEFAULT_CREDENTIAL_REQUEST_TIMEOUT_MS)
        sts_client_configuration.request_timeout_ms = DEFAULT_CREDENTIAL_REQUEST_TIMEOUT_MS;

    return std::make_shared<AWSAssumeRoleClient>(credentials_provider, sts_client_configuration, sts_endpoint_override);
}

AssumeRoleOutcome AWSAssumeRoleClient::assumeRole(const AssumeRoleRequest & request) const
{
    const auto & service_client = request.usesWebIdentity() ? *unsigned_client : *client;
    auto http_request = service_client.createRequest(AWS::HTTPMethod::Post);
    http_request.setHeader("content-type", "application/x-www-form-urlencoded");
    http_request.setBody(request.serializePayload());

    auto outcome = service_client.sendAndReadBody(http_request);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));

    AssumeRoleResult result(*outcome, fmt::format("{}Result", request.getServiceRequestName()));

    /// A response without the key pair is a failure: it must not replace the credentials that may still be good.
    if (!result.getCredentials().isComplete())
        return std::unexpected(AWS::Error(
            AWS::ErrorType::UNKNOWN, "", fmt::format("The response of STS at {} has no credentials", endpoint), /*retryable*/ false));

    return result;
}

void AwsAuthSTSAssumeRoleCredentialsProvider::CacheKey::updateHash(SipHash & hash) const
{
    hash.update(std::string_view(role_arn));
    hash.update(std::string_view(session_name));
    hash.update(std::string_view(external_id));
    hash.update(std::string_view(endpoint));
    hash.update(std::string_view(credentials.access_key_id));
    hash.update(std::string_view(credentials.secret_access_key));
    hash.update(std::string_view(credentials.session_token));
}

AWS::CredentialsProviderPtr AwsAuthSTSAssumeRoleCredentialsProvider::create(
    std::string_view role_arn_,
    std::string_view session_name_,
    std::string_view external_id_,
    uint64_t expiration_window_seconds_,
    AWS::CredentialsProviderPtr credentials_provider,
    const DB::S3::PocoHTTPClientConfiguration & client_configuration,
    std::string_view sts_endpoint_override,
    StorageCredentialsProviderPtr base_credentials)
{
    auto client = AWSAssumeRoleClient::create(credentials_provider, client_configuration, sts_endpoint_override);
    String role_arn(role_arn_);
    String session_name(session_name_.empty() ? "ClickHouseSession" : session_name_);
    String external_id(external_id_);

    /// Not cached: the base credentials change, and the cache would keep their source (e.g. a catalog) alive.
    if (base_credentials)
        return std::make_shared<AwsAuthSTSAssumeRoleCredentialsProvider>(
            std::move(role_arn), std::move(session_name), std::move(external_id), expiration_window_seconds_, std::move(client),
            std::move(base_credentials));

    return CredentialsProviderCache::instance().getOrSet(
        AwsAuthSTSAssumeRoleCredentialsProvider::CacheKey{
            role_arn, session_name, external_id, client->getEndpoint(), credentials_provider->getCredentials()},
        [&]
        {
            return std::make_shared<AwsAuthSTSAssumeRoleCredentialsProvider>(
                std::move(role_arn), std::move(session_name), std::move(external_id), expiration_window_seconds_, std::move(client));
        });
}

AwsAuthSTSAssumeRoleCredentialsProvider::AwsAuthSTSAssumeRoleCredentialsProvider(
    String role_arn_,
    String session_name_,
    String external_id_,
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

AWS::Credentials AwsAuthSTSAssumeRoleCredentialsProvider::getCredentials()
{
    std::lock_guard lock(get_aws_credentials_mutex);
    if (base_credentials && base_credentials->getGeneration() != base_credentials_generation)
        refresh_state.setNeedRefresh();
    if (!refresh_state.isSetNeedRefresh() && !areCredentialsEmptyOrExpired(credentials, expiration_window_seconds))
        return credentials;

    reload();
    return credentials;
}

void AwsAuthSTSAssumeRoleCredentialsProvider::setNeedRefresh()
{
    /// Wait for an ongoing refresh so its completion cannot clear this invalidation.
    std::lock_guard lock(get_aws_credentials_mutex);
    refresh_state.setNeedRefresh();
}

void AwsAuthSTSAssumeRoleCredentialsProvider::reload()
{
    LOG_INFO(logger, "Credentials are empty or expired, attempting to renew with AssumeRole");

    AssumeRoleRequest request(role_arn, session_name, external_id, /* policy_ */ "", /* web_identity_token_ */ std::nullopt);
    UInt64 generation = base_credentials ? base_credentials->getGeneration() : 0;
    auto outcome = client->assumeRole(request);
    /// The base credentials can expire before the role session, e.g. the keys of a catalog. In a fiber nothing else
    /// refreshes them, because the request fails before S3 can reject it. So refresh them and repeat the request once.
    if (!outcome && base_credentials && isCredentialsRejectedError(outcome.error()))
    {
        LOG_INFO(logger, "STS rejected the base credentials (HTTP status {}, error '{}'), refreshing them",
            outcome.error().http_status, outcome.error().code);
        if (base_credentials->refreshRejected(generation))
        {
            generation = base_credentials->getGeneration();
            outcome = client->assumeRole(request);
        }
    }

    if (!outcome)
    {
        /// Keep the refresh state and cached `credentials` so the next call retries STS.
        const auto & error = outcome.error();
        if (Silk::isInsideFiber() && (refresh_state.isSetNeedRefresh() || areCredentialsEmptyOrExpired(credentials, 0)))
            throw DB::Exception(
                ErrorCodes::S3_ERROR,
                "Failed to get credentials using AssumeRole. Error: {} ({}): {}",
                error.code, AWS::toString(error.type), error.message);

        LOG_WARNING(logger, "Failed to get credentials using AssumeRole. Error: {}", error.message);
        return;
    }

    credentials = outcome->getCredentials();
    base_credentials_generation = generation;
    refresh_state.setLoaded();

    LOG_TRACE(logger, "Successfully retrieved credentials");
}

namespace
{

/// Supplies the current keys of a `StorageCredentialsProvider` to the AWS signer.
class StorageKeysCredentialsProvider final : public AWS::ICredentialsProvider
{
public:
    explicit StorageKeysCredentialsProvider(StorageCredentialsProviderPtr provider_)
        : provider(std::move(provider_))
    {
    }

    AWS::Credentials getCredentials() override
    {
        auto keys = std::get<AWSKeys>(provider->get().value);
        AWS::Credentials credentials;
        credentials.access_key_id = std::move(keys.access_key_id);
        credentials.secret_access_key = std::move(keys.secret_access_key);
        credentials.session_token = std::move(keys.session_token);
        return credentials;
    }

private:
    const StorageCredentialsProviderPtr provider;
};

}

StorageCredentials toStorageCredentials(AWS::Credentials credentials)
{
    StorageCredentials result{AWSKeys{
        .access_key_id = std::move(credentials.access_key_id),
        .secret_access_key = std::move(credentials.secret_access_key),
        .session_token = std::move(credentials.session_token)}};

    /// The credentials without an expiration time do not expire.
    result.expires_at = credentials.expiration;
    return result;
}

std::optional<StorageCredentials> AWSCredentialsSource::fetch()
{
    LOG_DEBUG(getLogger("AWSCredentialsSource"), "Refreshing AWS credentials");
    provider->setNeedRefresh();
    return toStorageCredentials(provider->getCredentials());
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

AWS::CredentialsProviderPtr getCredentialsProvider(
    const DB::S3::PocoHTTPClientConfiguration & configuration,
    const AWS::Credentials & credentials,
    const CredentialsConfiguration & credentials_configuration_)
{
    if (credentials_configuration_.use_server_web_identity)
    {
        auto provider = createWebIdentityProvider(configuration, credentials_configuration_, /*role_arn*/ "");
        /// Provider is the only credential source here. With empty credentials S3 requests are sent anonymously.
        if (!provider->getCredentials().isComplete())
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
            = !credentials.access_key_id.empty() && !credentials.secret_access_key.empty();

        /// `gcp_oauth` mints a bearer token from an explicit ADC triple if given, otherwise from the server's
        /// GCP metadata service. Matched case-insensitively, the same as the HTTP layer does.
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
        return std::make_shared<AWS::AnonymousCredentialsProvider>();

    AWS::CredentialsProviderPtr credentials_provider;
    if (credentials_configuration.credentials_provider)
    {
        credentials_provider = std::make_shared<StorageKeysCredentialsProvider>(credentials_configuration.credentials_provider);
    }
    /// Match `gcp_oauth` case-insensitively (as the HTTP layer does), so a differently-cased value
    /// cannot build the AWS provider chain here while the HTTP layer still sends a GCP OAuth token.
    else if (credentials_configuration.no_sign_request || force_anonymous_fallback || boost::iequals(configuration.http_client, "gcp_oauth"))
    {
        credentials_provider = std::make_shared<AWS::AnonymousCredentialsProvider>();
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
