#include <Storages/Kafka/AWSMSKIAMAuth.h>

#include "config.h"

#if USE_AWS_S3

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/re2.h>
#include <Common/RemoteHostFilter.h>
#include <Core/SettingsFields.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/URI.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <IO/S3/Client.h>
#include <IO/S3/AwsFormat.h>
#include <IO/S3/Credentials.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/auth/signer/AWSAuthV4Signer.h>
#include <aws/core/http/HttpRequest.h>
#include <aws/core/http/URI.h>
#include <aws/core/utils/memory/stl/AWSStreamFwd.h>
#include <algorithm>
#include <chrono>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int AWS_ERROR;
}

namespace AWSMSKIAMAuth
{

bool isValidAWSRegion(const String & region)
{
    if (region.empty())
        return false;
    static const RE2 region_format_pattern(R"(^[a-z]{2,3}-[a-z-]+-\d+$)");
    return RE2::FullMatch(region, region_format_pattern);
}

std::chrono::seconds credentialsRemainingValidity(
    std::chrono::system_clock::time_point expiration,
    std::chrono::system_clock::time_point now)
{
    return std::chrono::duration_cast<std::chrono::seconds>(expiration - now);
}

std::chrono::seconds advertisedTokenLifetime(std::chrono::seconds remaining)
{
    return std::min(TOKEN_LIFETIME, remaining);
}

namespace
{
    constexpr std::chrono::seconds PRESIGNED_URL_EXPIRY{900};

    String generateAWSMSKToken(
        const String & region,
        const Aws::Auth::AWSCredentials & credentials)
    {
        try
        {
            Aws::String service_host = DB::S3::awsFormat("kafka.{}.amazonaws.com", region);

            Aws::Http::URI uri;
            uri.SetScheme(Aws::Http::Scheme::HTTPS);
            uri.SetAuthority(service_host);
            uri.SetPath("/");
            uri.AddQueryStringParameter("Action", "kafka-cluster:Connect");

            auto request = Aws::Http::CreateHttpRequest(
                uri,
                Aws::Http::HttpMethod::HTTP_GET,
                Aws::Utils::Stream::DefaultResponseStreamFactoryMethod);

            Aws::Client::AWSAuthV4Signer signer(
                std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>(credentials),
                "kafka-cluster",
                Aws::String(region),
                Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
                true);

            if (!signer.PresignRequest(*request, PRESIGNED_URL_EXPIRY.count()))
            {
                throw Exception(ErrorCodes::AWS_ERROR, "Failed to presign AWS MSK IAM request");
            }

            String presigned_url(request->GetURIString());

            presigned_url += "&User-Agent=clickhouse-msk-iam";

            return base64Encode(presigned_url, /* url_encoding */ true, /* no_padding */ true);
        }
        catch (const std::exception & e)
        {
            throw Exception(ErrorCodes::AWS_ERROR, "Failed to generate AWS MSK token: {}", e.what());
        }
    }
}

String extractRegionFromBroker(const String & broker_address)
{
    if (broker_address.empty())
        return "";

    String broker_host = broker_address;
    /// An entry of the broker list is `[protocol://]host[:port]`, and the protocol is not a part of the host.
    static constexpr std::string_view protocol_separator = "://";
    if (const size_t protocol_end = broker_host.find(protocol_separator); protocol_end != String::npos)
        broker_host = broker_host.substr(protocol_end + protocol_separator.size());
    if (size_t colon_pos = broker_host.find(':'); colon_pos != String::npos)
    {
        if (colon_pos == 0)
            return "";
        broker_host = broker_host.substr(0, colon_pos);
    }

    boost::algorithm::to_lower(broker_host);

    static const RE2 region_pattern(R"(\.kafka(?:-serverless)?\.([a-z0-9-]+)\.(?:vpce\.)?amazonaws\.com(?:\.cn)?$)");
    std::string region;
    if (RE2::PartialMatch(broker_host, region_pattern, &region))
        return region;

    return "";
}

/// Resolves the effective region and creates (or validates) the shared context.
static void prepareOAuthContext(
    const Poco::Util::AbstractConfiguration & config,
    const String & region,
    const String & broker_list,
    LoggerPtr log,
    std::shared_ptr<OAuthBearerTokenRefreshContext> & context_holder)
{
    String effective_region = region;

    if (effective_region.empty() && !broker_list.empty())
    {
        size_t start = 0;
        while (start < broker_list.size())
        {
            size_t comma = broker_list.find(',', start);
            String broker = broker_list.substr(start, comma == String::npos ? String::npos : comma - start);
            boost::trim(broker);
            effective_region = extractRegionFromBroker(broker);
            if (!effective_region.empty())
            {
                if (log)
                    LOG_DEBUG(log, "Auto-detected AWS region '{}' from broker address '{}'", effective_region, broker);
                break;
            }
            if (comma == String::npos)
                break;
            start = comma + 1;
        }
    }

    if (effective_region.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot auto-detect AWS region from broker list '{}'. "
            "Or set kafka_aws_region explicitly in table SETTINGS.", broker_list);

    if (!isValidAWSRegion(effective_region))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid AWS region format: '{}'", effective_region);

    bool use_environment_credentials = config.getBool("kafka.use_environment_credentials", false);

    if (!context_holder)
    {
        /// The configuration holds the filter by reference, so the filter must outlive `context_holder->provider`.
        static const RemoteHostFilter remote_host_filter;

        auto aws_client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
            effective_region, remote_host_filter, 0, {}, false, false, false, HTTPConnectionGroupType::STORAGE, {}, {});

        S3::CredentialsConfiguration credentials_configuration;
        credentials_configuration.use_environment_credentials = use_environment_credentials;
        /// `forbid_implicit_credentials` defaults to true (fail-closed) to restrict server-managed credentials
        /// in user S3 queries. The Kafka `AWS_MSK_IAM` path opts out, so the server's ambient identity
        /// (environment / IMDS / IRSA / ECS / profile files) is resolved whenever the operator sets
        /// `kafka.use_environment_credentials = 1` in the server config. The mechanism, the broker list, and
        /// the region can all come from user table settings, so with that config a user who can create Kafka
        /// tables can make the server send a token signed with its own identity to a broker of the user's
        /// choice. For this reason the config setting is documented as unsafe, and `remote_url_allow_hosts`
        /// is the way to restrict the brokers.
        credentials_configuration.forbid_implicit_credentials = false;

        auto provider = std::make_shared<S3::S3CredentialsProviderChain>(
            aws_client_configuration, Aws::Auth::AWSCredentials{}, credentials_configuration);

        context_holder = std::make_shared<OAuthBearerTokenRefreshContext>();
        context_holder->log = log;
        context_holder->provider = provider;
        context_holder->region = effective_region;
    }
    else if (!boost::iequals(context_holder->region, effective_region))
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "AWS MSK IAM: Different regions used: already configured region is '{}' but got another region '{}'. "
            "Consumer and producer of the same table must connect to MSK clusters in the same AWS region.",
            context_holder->region, effective_region);
    }

}

std::function<Kafka::OAuthToken()> createTokenProvider(
    const Poco::Util::AbstractConfiguration & config,
    const String & region,
    const String & broker_list,
    LoggerPtr log,
    std::shared_ptr<OAuthBearerTokenRefreshContext> & context_holder)
{
    prepareOAuthContext(config, region, broker_list, log, context_holder);

    /// There is no background refresh: the provider runs synchronously when a connection
    /// authenticates, and a throw fails that connection attempt.
    return [context = context_holder]() -> Kafka::OAuthToken
    {
        if (!context->provider)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "AWS MSK IAM: missing credentials provider");

        auto credentials = context->provider->GetAWSCredentials();
        if (credentials.IsExpiredOrEmpty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "AWS MSK IAM: no AWS credentials available");

        const auto now = std::chrono::system_clock::now();

        /// The token is usable only while the credentials that signed it remain
        /// valid, so the advertised expiry is capped by what they have left.
        const auto remaining = credentialsRemainingValidity(credentials.GetExpiration().UnderlyingTimestamp(), now);
        if (remaining <= std::chrono::seconds::zero())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "AWS MSK IAM: AWS credentials expired {}s ago", -remaining.count());

        const auto lifetime = advertisedTokenLifetime(remaining);
        String token = generateAWSMSKToken(context->region, credentials);

        LOG_INFO(
            context->log,
            "AWS MSK IAM token generated (region={}, expires in {}s, credentials expire in {}s)",
            context->region,
            lifetime.count(),
            remaining.count());

        return Kafka::OAuthToken{.value = std::move(token), .expiry = now + lifetime};
    };
}

}

}

#endif // USE_AWS_S3
