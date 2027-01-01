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

#include <aws/core/client/CoreErrors.h>


namespace DB
{

bool S3Exception::isRetryableError() const
{
    /// Looks like these list is quite conservative, add more codes if you wish
    static const UnorderedSetWithMemoryTracking<Aws::S3::S3Errors> unretryable_errors = {
        Aws::S3::S3Errors::NO_SUCH_KEY,
        Aws::S3::S3Errors::ACCESS_DENIED,
        Aws::S3::S3Errors::INVALID_ACCESS_KEY_ID,
        Aws::S3::S3Errors::INVALID_SIGNATURE,
        Aws::S3::S3Errors::NO_SUCH_UPLOAD,
        Aws::S3::S3Errors::NO_SUCH_BUCKET,
    };

    return !unretryable_errors.contains(code);
}

bool S3Exception::isAccessTokenExpiredError() const
{
    return code == Aws::S3::S3Errors::INVALID_ACCESS_KEY_ID || code == Aws::S3::S3Errors::ACCESS_DENIED || code == Aws::S3::S3Errors::INVALID_SIGNATURE || code == Aws::S3::S3Errors::UNKNOWN;
}

bool isSlowDownError(Aws::S3::S3Errors code, Aws::Http::HttpResponseCode http_status)
{
    /// For a response without a code the SDK takes the error type from the HTTP status, e.g. `SERVICE_UNAVAILABLE` for 503.
    if (code == Aws::S3::S3Errors::UNKNOWN)
        code = static_cast<Aws::S3::S3Errors>(Aws::Client::CoreErrorsMapper::GetErrorForHttpResponseCode(http_status).GetErrorType());

    switch (code)
    {
        case Aws::S3::S3Errors::SLOW_DOWN:
        case Aws::S3::S3Errors::THROTTLING:
        case Aws::S3::S3Errors::SERVICE_UNAVAILABLE:
            return true;
        default:
            return false;
    }
}

bool isCredentialsRejectedError(const Aws::S3::S3Error & error)
{
    switch (error.GetErrorType())
    {
        case Aws::S3::S3Errors::ACCESS_DENIED:
        case Aws::S3::S3Errors::INVALID_ACCESS_KEY_ID:
        case Aws::S3::S3Errors::INVALID_SIGNATURE:
        case Aws::S3::S3Errors::SIGNATURE_DOES_NOT_MATCH:
            return true;
        default:
            break;
    }

    const auto status = error.GetResponseCode();
    if (status == Aws::Http::HttpResponseCode::UNAUTHORIZED)
        return true;

    const auto & name = error.GetExceptionName();
    /// The error response to `HEAD` has no body, so there is only the status, which is 400 for an expired token.
    if (name.empty())
        return status == Aws::Http::HttpResponseCode::BAD_REQUEST;

    /// `InvalidClientTokenId` is the error of STS for an unknown access key.
    return name == "ExpiredToken" || name == "InvalidToken" || name == "TokenRefreshRequired" || name == "InvalidClientTokenId";
}

bool isTransientCompleteMultipartUploadError(const Aws::S3::S3Error & error)
{
    return error.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY
        || error.GetExceptionName() == "InvalidPart"
        || error.GetExceptionName() == "InvalidPartOrder";
}

namespace S3
{

Aws::Map<Aws::String, Aws::String> objectAttributesToAwsMap(const ObjectAttributes & attributes)
{
    return {attributes.begin(), attributes.end()};
}

ObjectAttributes objectAttributesFromAwsMap(const Aws::Map<Aws::String, Aws::String> & map)
{
    return {map.begin(), map.end()};
}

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
