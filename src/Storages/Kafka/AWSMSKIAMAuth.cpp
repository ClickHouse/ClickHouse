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
#include <cppkafka/configuration.h>
#include <cppkafka/kafka_handle_base.h>
#include <librdkafka/rdkafka.h>
#include <IO/AWS/HTTP.h>
#include <IO/AWS/Signer.h>
#include <IO/S3/Client.h>
#include <IO/S3/Credentials.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <algorithm>
#include <chrono>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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
    std::optional<std::chrono::system_clock::time_point> expiration,
    std::chrono::system_clock::time_point now)
{
    if (!expiration)
        return std::chrono::seconds::max();
    return std::chrono::duration_cast<std::chrono::seconds>(*expiration - now);
}

std::chrono::seconds advertisedTokenLifetime(std::chrono::seconds remaining)
{
    return std::min(TOKEN_LIFETIME, remaining);
}

namespace
{
    constexpr std::chrono::seconds PRESIGNED_URL_EXPIRY{900};

    /// The token is a URL of a request to the `kafka-cluster` service, signed with the parameters of its query string:
    /// the broker checks the signature as the service itself would. The request is never sent.
    String generateAWSMSKToken(
        const String & region,
        const AWS::Credentials & credentials)
    {
        AWS::HTTPRequest request;
        request.method = AWS::HTTPMethod::Get;
        request.host = fmt::format("kafka.{}.amazonaws.com", region);
        request.query["Action"] = "kafka-cluster:Connect";

        AWS::SigningParameters params;
        params.region = region;
        params.service = "kafka-cluster";

        AWS::presignRequest(request, credentials, params, PRESIGNED_URL_EXPIRY.count());

        /// The signature goes after the parameters that it signs, and the user agent,
        /// which is not signed, goes after the signature.
        auto signature = request.query.extract("X-Amz-Signature");
        if (signature.empty() || !signature.mapped())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot sign a token for AWS MSK IAM: no AWS credentials");

        String presigned_url = request.getURL();
        presigned_url += "&X-Amz-Signature=";
        presigned_url += *signature.mapped();
        presigned_url += "&User-Agent=clickhouse-msk-iam";

        return base64Encode(presigned_url, /* url_encoding */ true, /* no_padding */ true);
    }
}

String extractRegionFromBroker(const String & broker_address)
{
    if (broker_address.empty())
        return "";

    String broker_host = broker_address;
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

void setupAuthentication(
    cppkafka::Configuration & kafka_config,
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

    kafka_config.set("sasl.mechanism", "OAUTHBEARER");
    kafka_config.set("security.protocol", "SASL_SSL");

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
            aws_client_configuration, AWS::Credentials{}, credentials_configuration);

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

    kafka_config.set_oauthbearer_token_refresh_callback(
        [context = context_holder](cppkafka::KafkaHandleBase & handle, const std::string* /* oauthbearer_config */)
        {
            try
            {
                if (!context->provider)
                {
                    LOG_ERROR(context->log, "Missing credentials provider");
                    rd_kafka_oauthbearer_set_token_failure(handle.get_handle(), "Missing credentials provider");
                    return;
                }

                auto credentials = context->provider->getCredentials();

                if (credentials.isExpiredOrEmpty())
                {
                    LOG_ERROR(context->log, "AWS credentials are empty or expired");
                    rd_kafka_oauthbearer_set_token_failure(handle.get_handle(), "No AWS credentials available");
                    return;
                }

                auto now = std::chrono::system_clock::now();

                /// The token is usable only while the credentials that signed it remain valid, so
                /// the lifetime reported to librdkafka is capped by what those credentials have
                /// left. With IRSA the credentials last an hour, so an uncapped `TOKEN_LIFETIME`
                /// makes authentication fail hourly for as long as the process lives.
                auto remaining = credentialsRemainingValidity(credentials.expiration, now);

                if (remaining <= std::chrono::seconds::zero())
                {
                    LOG_ERROR(context->log, "AWS credentials expired {}s ago while generating the token", -remaining.count());
                    rd_kafka_oauthbearer_set_token_failure(handle.get_handle(), "AWS credentials expired");
                    return;
                }

                auto lifetime = advertisedTokenLifetime(remaining);

                String token = generateAWSMSKToken(context->region, credentials);

                auto expiry_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    (now + lifetime).time_since_epoch()).count();

                char errstr[512];
                rd_kafka_resp_err_t err = rd_kafka_oauthbearer_set_token(
                    handle.get_handle(), token.c_str(), expiry_ms, "aws-msk-iam",
                    nullptr, 0, errstr, sizeof(errstr));

                if (err != RD_KAFKA_RESP_ERR_NO_ERROR)
                {
                    LOG_ERROR(context->log, "Failed to set OAuth token: {}", errstr);
                    rd_kafka_oauthbearer_set_token_failure(handle.get_handle(), errstr);
                }
                else
                {
                    LOG_INFO(context->log,
                        "AWS MSK IAM token refreshed successfully (region={}, expires in {}s, credentials expire in {}s)",
                        context->region, lifetime.count(), remaining.count());
                }
            }
            catch (const std::exception & e)
            {
                LOG_ERROR(context->log, "Token refresh failed: {}", e.what());
                rd_kafka_oauthbearer_set_token_failure(handle.get_handle(), e.what());
            }
            catch (...)
            {
                tryLogCurrentException(context->log, "Token refresh failed");
                rd_kafka_oauthbearer_set_token_failure(handle.get_handle(), "Unexpected exception");
            }
        });
}

}

}

#endif // USE_AWS_S3
