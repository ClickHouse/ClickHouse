#pragma once

#include <map>

#include <IO/HTTPHeaderEntries.h>
#include <IO/S3/Client.h>
#include <base/types.h>
#include <Common/Exception.h>
#include <Core/Field.h>
#include <Poco/Util/AbstractConfiguration.h>

#include "config.h"

namespace DB
{

using ObjectAttributes = std::map<std::string, std::string>; // STYLE_CHECK_ALLOW_STD_CONTAINERS

}

#if USE_AWS_S3

#include <IO/S3/URI.h>
#include <IO/S3/Credentials.h>
#include <aws/core/Aws.h>
#include <aws/core/http/HttpResponse.h>
#include <aws/core/utils/memory/stl/AWSMap.h>
#include <aws/s3/S3Errors.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int S3_ERROR;
}

struct Settings;

/// MinIO transiently reports a just-uploaded object/part as missing on CompleteMultipartUpload even
/// though every part was uploaded: NO_SUCH_KEY, or InvalidPart / InvalidPartOrder. These are all
/// eventual-consistency quirks of the same class and are safe to retry (callers list parts in
/// ascending order, so a genuine InvalidPartOrder cannot originate here). InvalidPart /
/// InvalidPartOrder are not in the typed S3Errors enum, so the SDK leaves GetErrorType() == UNKNOWN
/// and keeps the raw code only in GetExceptionName() -- match by name. NO_SUCH_UPLOAD is not retried
/// here; `Client::CompleteMultipartUpload` resolves it.
bool isTransientCompleteMultipartUploadError(const Aws::S3::S3Error & error);

/// The storage asks to reduce the request rate: `SlowDown`, `Throttling` or a `503` without an error code.
/// A code the SDK does not know (e.g. `GetQosTokenException`) is judged by the HTTP status, so `503` and `429` count too.
bool isSlowDownError(Aws::S3::S3Errors code, Aws::Http::HttpResponseCode http_status);

class S3Exception : public Exception
{
public:

    // Format message with fmt::format, like the logging functions.
    template <typename... Args>
    S3Exception(Aws::S3::S3Errors code_, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(PreformattedMessage{fmt.format(std::forward<Args>(args)...)}, ErrorCodes::S3_ERROR), code(code_)
    {
    }

    S3Exception(std::string_view msg, Aws::S3::S3Errors code_)
        : Exception(std::string(msg), ErrorCodes::S3_ERROR)
        , code(code_)
    {}

    template <typename... Args>
    S3Exception(const Aws::S3::S3Error & error, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(PreformattedMessage{fmt.format(std::forward<Args>(args)...)}, ErrorCodes::S3_ERROR)
        , code(error.GetErrorType())
        , http_status(error.GetResponseCode())
    {
    }

    Aws::S3::S3Errors getS3ErrorCode() const
    {
        return code;
    }

    /// `REQUEST_NOT_MADE` if the exception was not made from a response.
    Aws::Http::HttpResponseCode getHTTPStatus() const
    {
        return http_status;
    }

    bool isRetryableError() const;
    bool isAccessTokenExpiredError() const;

    S3Exception * clone() const override { return new S3Exception(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    Aws::S3::S3Errors code;
    Aws::Http::HttpResponseCode http_status = Aws::Http::HttpResponseCode::REQUEST_NOT_MADE;
};

namespace S3
{

/// A catalog failure must escape the object read retry loop with its original error code.
class CredentialRefreshException final : public Exception
{
public:
    explicit CredentialRefreshException(const Exception & cause) : Exception(cause) {}
    using Exception::Exception;

    CredentialRefreshException * clone() const override { return new CredentialRefreshException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)
};

Aws::Map<Aws::String, Aws::String> objectAttributesToAwsMap(const ObjectAttributes & attributes);
ObjectAttributes objectAttributesFromAwsMap(const Aws::Map<Aws::String, Aws::String> & map);

}
}

#endif

namespace Poco::Util
{
    class AbstractConfiguration;
};

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

struct ProxyConfigurationResolver;

namespace S3
{

HTTPHeaderEntries getHTTPHeaders(const std::string & config_elem, const Poco::Util::AbstractConfiguration & config, const std::string & header_key = "header");
ServerSideEncryptionKMSConfig getSSEKMSConfig(const std::string & config_elem, const Poco::Util::AbstractConfiguration & config);

template <typename SettingFieldRef>
bool setValueFromConfig(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & path,
    SettingFieldRef & field)
{
    if (!config.has(path))
        return false;

    auto which = field.getValue().getType();
    if (which == Field::Types::String)
        field.setValue(config.getString(path));
    else if (which == Field::Types::Bool)
        field.setValue(config.getBool(path));
    else if (isInt64OrUInt64FieldType(which))
    {
        const auto type_name = field.getTypeName();
        if (type_name == "UInt64" || type_name == "Int64")
            field.setValue(config.getUInt64(path));
        else
            field.setValue(Field(config.getString(path)));
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected type: {}", field.getTypeName());

    return true;
}

}
}
