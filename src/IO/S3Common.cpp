#include <IO/S3Common.h>

#include <Common/Config/ConfigurationWithUsageTracking.h>
#include <Common/Exception.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Common/logger_useful.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/Settings.h>

#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/String.h>

#include "config.h"

#if USE_AWS_S3

#include <IO/HTTPHeaderEntries.h>
#include <IO/S3/Client.h>
#include <IO/S3/Requests.h>


namespace DB
{

bool S3Exception::isRetryableError() const
{
    /// Looks like these list is quite conservative, add more codes if you wish
    switch (code)
    {
        case S3::ErrorType::NO_SUCH_KEY:
        case S3::ErrorType::ACCESS_DENIED:
        case S3::ErrorType::INVALID_ACCESS_KEY_ID:
        case S3::ErrorType::INVALID_SIGNATURE:
        case S3::ErrorType::NO_SUCH_UPLOAD:
        case S3::ErrorType::NO_SUCH_BUCKET:
            return false;
        default:
            return true;
    }
}

bool S3Exception::isAccessTokenExpiredError() const
{
    return code == S3::ErrorType::INVALID_ACCESS_KEY_ID || code == S3::ErrorType::ACCESS_DENIED || code == S3::ErrorType::INVALID_SIGNATURE || code == S3::ErrorType::UNKNOWN;
}

bool isSlowDownError(S3::ErrorType code, int http_status)
{
    /// For a response without a code, or with a code the client does not know, the type is taken from the HTTP status,
    /// e.g. `SERVICE_UNAVAILABLE` for 503.
    if (code == S3::ErrorType::UNKNOWN)
        code = AWS::getErrorTypeForHTTPStatus(http_status);

    switch (code)
    {
        case S3::ErrorType::SLOW_DOWN:
        case S3::ErrorType::THROTTLING:
        case S3::ErrorType::SERVICE_UNAVAILABLE:
            return true;
        default:
            return false;
    }
}

bool isCredentialsRejectedError(const S3::Error & error)
{
    switch (error.type)
    {
        case S3::ErrorType::ACCESS_DENIED:
        case S3::ErrorType::INVALID_ACCESS_KEY_ID:
        case S3::ErrorType::INVALID_SIGNATURE:
        case S3::ErrorType::SIGNATURE_DOES_NOT_MATCH:
            return true;
        default:
            break;
    }

    if (error.http_status == 401)
        return true;

    /// The error response to `HEAD` has no body, so there is only the status, which is 400 for an expired token.
    if (error.code.empty())
        return error.http_status == 400;

    /// `InvalidClientTokenId` is the error of STS for an unknown access key.
    return error.code == "ExpiredToken" || error.code == "InvalidToken" || error.code == "TokenRefreshRequired" || error.code == "InvalidClientTokenId";
}

bool isTransientCompleteMultipartUploadError(const S3::Error & error)
{
    return error.type == S3::ErrorType::NO_SUCH_KEY
        || error.code == "InvalidPart"
        || error.code == "InvalidPartOrder";
}

}

#endif

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 s3_max_get_burst;
    extern const SettingsUInt64 s3_max_get_rps;
    extern const SettingsUInt64 s3_max_put_burst;
    extern const SettingsUInt64 s3_max_put_rps;
}

namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

namespace S3
{

HTTPHeaderEntries getHTTPHeaders(const std::string & config_elem, const Poco::Util::AbstractConfiguration & config, const std::string & header_key)
{
    HTTPHeaderEntries headers;
    Poco::Util::AbstractConfiguration::Keys subconfig_keys;
    config.keys(config_elem, subconfig_keys);
    /// The headers are picked by a prefix of their names. Look up the prefix, so that a configuration
    /// tracking the read keys (`ConfigurationWithUsageTracking`, used for a definition of a disk) knows that
    /// the elements with such names are read even when they are absent.
    config.has(ConfigurationWithUsageTracking::getNamePrefixKey(config_elem + "." + header_key));
    for (const std::string & subkey : subconfig_keys)
    {
        if (subkey.starts_with(header_key))
        {
            auto header_str = config.getString(config_elem + "." + subkey);
            auto delimiter = header_str.find(':');
            if (delimiter == std::string::npos)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Malformed s3 header value");
            headers.emplace_back(header_str.substr(0, delimiter), header_str.substr(delimiter + 1, String::npos));
        }
    }
    return headers;
}

ServerSideEncryptionKMSConfig getSSEKMSConfig(const std::string & config_elem, const Poco::Util::AbstractConfiguration & config)
{
    ServerSideEncryptionKMSConfig sse_kms_config;

    if (config.has(config_elem + ".server_side_encryption_kms_key_id"))
        sse_kms_config.key_id = config.getString(config_elem + ".server_side_encryption_kms_key_id");

    if (config.has(config_elem + ".server_side_encryption_kms_encryption_context"))
        sse_kms_config.encryption_context = config.getString(config_elem + ".server_side_encryption_kms_encryption_context");

    if (config.has(config_elem + ".server_side_encryption_kms_bucket_key_enabled"))
        sse_kms_config.bucket_key_enabled = config.getBool(config_elem + ".server_side_encryption_kms_bucket_key_enabled");

    return sse_kms_config;
}


}

}
