#pragma once

#include "config.h"

#if USE_AWS_S3

#include <base/types.h>
#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Common/Logger.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <chrono>
#include <functional>

namespace DB::S3 { class S3CredentialsProviderChain; }

namespace DB::AWSMSKIAMAuth
{

struct OAuthBearerTokenRefreshContext
{
    LoggerPtr log;
    std::shared_ptr<S3::S3CredentialsProviderChain> provider;
    String region;
};

/// Longest lifetime reported for one OAUTHBEARER token, used when the
/// credentials that sign it have at least this much validity left.
inline constexpr std::chrono::seconds TOKEN_LIFETIME{300};

/// How much validity credentials expiring at `expiration` have left. Non-positive when they
/// have already expired, which the caller must reject instead of signing a token with them.
/// Truncates towards zero, so it never reports more time than the credentials really have.
/// Credentials with no expiry (`Aws::Auth::AWSCredentials` defaults `expiration` to
/// `std::chrono::system_clock::time_point::max()`) report a large positive value rather than
/// overflowing.
std::chrono::seconds credentialsRemainingValidity(
    std::chrono::system_clock::time_point expiration,
    std::chrono::system_clock::time_point now);

/// Lifetime to report for a token signed with credentials that have `remaining` validity left.
/// Requires `remaining` to be positive.
///
/// A token is usable only while the credentials that signed it are valid, so the lifetime is
/// capped by `remaining`: a connection must not be considered authenticated for longer than that.
std::chrono::seconds advertisedTokenLifetime(std::chrono::seconds remaining);

/// Extract AWS region from MSK broker hostname.
/// Matches patterns: *.kafka[-serverless].<region>[.vpce].amazonaws.com
/// The address is an entry of the broker list: `[protocol://]host[:port]`.
String extractRegionFromBroker(const String & broker_address);

/// Returns true if region looks like a valid AWS region (e.g. us-east-1, us-gov-west-1).
bool isValidAWSRegion(const String & region);

/// Token provider for the Kafka client: generates an AWS MSK IAM SigV4 token on the connecting
/// thread whenever a connection authenticates; throws on failure, which fails the connection attempt.
///
/// `region` is the AWS region; when it is empty, it is detected from `broker_list` (comma-separated
/// broker addresses). `context_holder` is created if it is empty, and is checked to be for the same
/// region otherwise: the consumers and the producer of one table share it, and its lifetime must
/// match the lifetime of the storage.
std::function<Kafka::OAuthToken()> createTokenProvider(
    const Poco::Util::AbstractConfiguration & config,
    const String & region,
    const String & broker_list,
    LoggerPtr log,
    std::shared_ptr<OAuthBearerTokenRefreshContext> & context_holder);

}

#endif // USE_AWS_S3
