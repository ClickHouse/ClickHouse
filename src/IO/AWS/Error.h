#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/HTTP.h>

#include <expected>


namespace DB::AWS
{

/// What went wrong with a request. The services report an error with a name, such as `NoSuchKey`;
/// the names that matter for ClickHouse are mapped to this type, and the rest are `UNKNOWN`.
/// The numbers are those that the AWS SDK for C++ had, which ClickHouse used before: they are written
/// to `system.blob_storage_log` and into the messages of exceptions, so they do not change.
#define APPLY_FOR_AWS_ERROR_TYPES(M) \
    /** Errors that are common to all services. */ \
    M(INCOMPLETE_SIGNATURE, 0) \
    M(INTERNAL_FAILURE, 1) \
    M(INVALID_ACTION, 2) \
    M(INVALID_CLIENT_TOKEN_ID, 3) \
    M(INVALID_PARAMETER_COMBINATION, 4) \
    M(INVALID_QUERY_PARAMETER, 5) \
    M(INVALID_PARAMETER_VALUE, 6) \
    M(MISSING_ACTION, 7) \
    M(MISSING_AUTHENTICATION_TOKEN, 8) \
    M(MISSING_PARAMETER, 9) \
    M(OPT_IN_REQUIRED, 10) \
    M(REQUEST_EXPIRED, 11) \
    M(SERVICE_UNAVAILABLE, 12) \
    M(THROTTLING, 13) \
    M(VALIDATION, 14) \
    M(ACCESS_DENIED, 15) \
    M(RESOURCE_NOT_FOUND, 16) \
    M(UNRECOGNIZED_CLIENT, 17) \
    M(MALFORMED_QUERY_STRING, 18) \
    M(SLOW_DOWN, 19) \
    M(REQUEST_TIME_TOO_SKEWED, 20) \
    M(INVALID_SIGNATURE, 21) \
    M(SIGNATURE_DOES_NOT_MATCH, 22) \
    M(INVALID_ACCESS_KEY_ID, 23) \
    M(REQUEST_TIMEOUT, 24) \
    /** Errors on the side of the client: there is no response from the service. */ \
    M(NETWORK_CONNECTION, 99) \
    M(UNKNOWN, 100) \
    M(USER_CANCELLED, 102) \
    M(ENDPOINT_RESOLUTION_FAILURE, 103) \
    /** Errors of S3. */ \
    M(ANNOTATION_LIMIT_EXCEEDED, 129) \
    M(ANNOTATION_NAME_TOO_LONG, 130) \
    M(BUCKET_ALREADY_EXISTS, 131) \
    M(BUCKET_ALREADY_OWNED_BY_YOU, 132) \
    M(ENCRYPTION_TYPE_MISMATCH, 133) \
    M(IDEMPOTENCY_PARAMETER_MISMATCH, 134) \
    M(INVALID_ANNOTATION_NAME, 135) \
    M(INVALID_OBJECT_STATE, 136) \
    M(INVALID_PREFIX, 137) \
    M(INVALID_REQUEST, 138) \
    M(INVALID_WRITE_OFFSET, 139) \
    M(NO_SUCH_ANNOTATION, 140) \
    M(NO_SUCH_BUCKET, 141) \
    M(NO_SUCH_KEY, 142) \
    M(NO_SUCH_UPLOAD, 143) \
    M(OBJECT_ALREADY_IN_ACTIVE_TIER, 144) \
    M(OBJECT_NOT_IN_ACTIVE_TIER, 145) \
    M(TOO_MANY_PARTS, 146) \
    M(UNSUPPORTED_MEDIA_TYPE, 147)

enum class ErrorType : uint8_t
{
#define M(NAME, VALUE) NAME = (VALUE),
    APPLY_FOR_AWS_ERROR_TYPES(M)
#undef M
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
    MapWithMemoryTracking<String, String, std::less<>> details;

    Error() = default;
    Error(ErrorType type_, String code_, String message_, bool retryable_)
        : type(type_), code(std::move(code_)), message(std::move(message_)), retryable(retryable_)
    {
    }

    /// An empty string if there is no such field.
    [[nodiscard]] const String & getDetail(std::string_view name) const;
};

template <typename Result>
using Outcome = std::expected<Result, Error>;

/// Whether a request that got a response with this status and with an unrecognized error is worth sending again.
bool isRetryableHTTPStatus(int status);

/// The type of an error that is known only by the status of its response, e.g. `SERVICE_UNAVAILABLE` for 503
/// and `SLOW_DOWN` for 429. `UNKNOWN` for a status that tells nothing.
ErrorType getErrorTypeForHTTPStatus(int status);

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
