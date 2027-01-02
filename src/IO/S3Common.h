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
#include <IO/S3/Requests.h>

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
/// InvalidPartOrder have no type of their own in `S3::ErrorType`, so the type of such an error is `UNKNOWN`
/// and the name is only in its `code` -- match by name. NO_SUCH_UPLOAD is not retried
/// here; `Client::completeMultipartUpload` resolves it.
bool isTransientCompleteMultipartUploadError(const S3::Error & error);

/// The storage asks to reduce the request rate: `SlowDown`, `Throttling` or a `503` without an error code.
/// An error with the type `UNKNOWN` (a code the client does not know, e.g. `GetQosTokenException`) is judged by the HTTP status,
/// so `503` and `429` count too.
bool isSlowDownError(S3::ErrorType code, int http_status);

/// Whether the error of S3 or STS may mean that it rejected the credentials, so the request can succeed with new ones.
bool isCredentialsRejectedError(const S3::Error & error);

class S3Exception : public Exception
{
public:

    // Format message with fmt::format, like the logging functions.
    template <typename... Args>
    S3Exception(S3::ErrorType code_, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(PreformattedMessage{fmt.format(std::forward<Args>(args)...)}, ErrorCodes::S3_ERROR), code(code_)
    {
    }

    S3Exception(std::string_view msg, S3::ErrorType code_)
        : Exception(std::string(msg), ErrorCodes::S3_ERROR)
        , code(code_)
    {}

    template <typename... Args>
    S3Exception(const S3::Error & error, FormatStringHelper<Args...> fmt, Args &&... args)
        : Exception(PreformattedMessage{fmt.format(std::forward<Args>(args)...)}, ErrorCodes::S3_ERROR)
        , code(error.type)
        , http_status(error.http_status)
    {
    }

    S3::ErrorType getS3ErrorCode() const
    {
        return code;
    }

    /// Zero if the exception was not made from a response.
    int getHTTPStatus() const
    {
        return http_status;
    }

    bool isRetryableError() const;
    bool isAccessTokenExpiredError() const;

    S3Exception * clone() const override { return new S3Exception(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    S3::ErrorType code;
    /// Zero if the exception was not made from a response.
    int http_status = 0;
};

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
