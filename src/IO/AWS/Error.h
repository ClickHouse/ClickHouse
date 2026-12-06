#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/HTTP.h>

#include <expected>


namespace DB::AWS
{

/// What went wrong with a request. The services report an error with a name, such as `NoSuchKey`;
/// the names that matter for ClickHouse are mapped to this type, and the rest are `UNKNOWN`.
enum class ErrorType : uint8_t
{
    /// Errors that are common to all services.
    INCOMPLETE_SIGNATURE,
    INTERNAL_FAILURE,
    INVALID_ACTION,
    INVALID_CLIENT_TOKEN_ID,
    INVALID_PARAMETER_COMBINATION,
    INVALID_QUERY_PARAMETER,
    INVALID_PARAMETER_VALUE,
    MISSING_ACTION,
    MISSING_AUTHENTICATION_TOKEN,
    MISSING_PARAMETER,
    OPT_IN_REQUIRED,
    REQUEST_EXPIRED,
    SERVICE_UNAVAILABLE,
    THROTTLING,
    VALIDATION,
    ACCESS_DENIED,
    RESOURCE_NOT_FOUND,
    UNRECOGNIZED_CLIENT,
    MALFORMED_QUERY_STRING,
    SLOW_DOWN,
    REQUEST_TIME_TOO_SKEWED,
    INVALID_SIGNATURE,
    SIGNATURE_DOES_NOT_MATCH,
    INVALID_ACCESS_KEY_ID,
    REQUEST_TIMEOUT,

    /// Errors on the side of the client: there is no response from the service.
    NETWORK_CONNECTION,
    ENDPOINT_RESOLUTION_FAILURE,
    USER_CANCELLED,

    UNKNOWN,

    /// Errors of S3.
    BUCKET_ALREADY_EXISTS,
    BUCKET_ALREADY_OWNED_BY_YOU,
    ENCRYPTION_TYPE_MISMATCH,
    IDEMPOTENCY_PARAMETER_MISMATCH,
    INVALID_OBJECT_STATE,
    INVALID_REQUEST,
    INVALID_WRITE_OFFSET,
    NO_SUCH_BUCKET,
    NO_SUCH_KEY,
    NO_SUCH_UPLOAD,
    OBJECT_ALREADY_IN_ACTIVE_TIER,
    OBJECT_NOT_IN_ACTIVE_TIER,
    TOO_MANY_PARTS,
};

std::string_view toString(ErrorType type);

struct Error
{
    ErrorType type = ErrorType::UNKNOWN;
    /// The name of the error as the service reported it, e.g. `NoSuchKey`. Empty if the response had no body
    /// or if there was no response.
    String code;
    String message;
    /// Zero if there was no response.
    int http_status = 0;
    bool retryable = false;
    String request_id;
    /// The address of the server that responded.
    String remote_address;
    /// The headers of the response.
    HTTPHeaders headers;
    /// The other fields of the error document, by name, such as `Region`, `Endpoint` or `BucketName` of S3.
    std::map<String, String, std::less<>> details;

    Error() = default;
    Error(ErrorType type_, String code_, String message_, bool retryable_)
        : type(type_), code(std::move(code_)), message(std::move(message_)), retryable(retryable_)
    {
    }

    /// An empty string if there is no such field.
    const String & getDetail(std::string_view name) const;
};

template <typename Result>
using Outcome = std::expected<Result, Error>;

/// Whether a request that got a response with this status and with an unrecognized error is worth sending again.
bool isRetryableHTTPStatus(int status);

/// The error for the name that a service reported: the type and whether it is worth retrying. The name is the part
/// after `#`, or else before `:`, of what the service sent (`com.amazonaws.glue#EntityNotFoundException`).
/// An unknown name gives `UNKNOWN`, with `code` set to the name as it was sent.
Error makeErrorFromName(const String & name, const String & message);

/// The error of a response that has no body, such as the response to `HEAD`: the status is all there is.
Error makeErrorFromStatus(int status);

/// The error of a response whose body is an XML document: `<Error><Code>..</Code><Message>..</Message></Error>`,
/// or one with such an element inside (`<ErrorResponse>` of STS). Falls back to the status if the body is empty.
Error makeErrorFromXML(int status, const String & body);

/// The error of a response whose body is a JSON object with `__type` (or `code`) and `message`. The name can also
/// come in the `x-amzn-errortype` header.
Error makeErrorFromJSON(int status, const HTTPHeaders & headers, const String & body);

}

#endif
