#include <Common/UnorderedMapWithMemoryTracking.h>
#include <IO/AWS/Error.h>

#if USE_AWS_S3

#include <IO/AWS/XML.h>

#include <Common/StringUtils.h>
#include <base/EnumReflection.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <optional>
#include <unordered_map>


namespace DB::AWS
{

namespace
{

const String empty_string;

struct KnownError
{
    ErrorType type;
    bool retryable;
};

/// The names are matched exactly, with the case.
const UnorderedMapWithMemoryTracking<std::string_view, KnownError> & getKnownErrors()
{
    static const UnorderedMapWithMemoryTracking<std::string_view, KnownError> known_errors
    {
        {"IncompleteSignature", {ErrorType::INCOMPLETE_SIGNATURE, false}},
        {"IncompleteSignatureException", {ErrorType::INCOMPLETE_SIGNATURE, false}},
        {"InvalidSignatureException", {ErrorType::INVALID_SIGNATURE, false}},
        {"InvalidSignature", {ErrorType::INVALID_SIGNATURE, false}},
        {"InternalFailureException", {ErrorType::INTERNAL_FAILURE, true}},
        {"InternalFailure", {ErrorType::INTERNAL_FAILURE, true}},
        {"InternalServerError", {ErrorType::INTERNAL_FAILURE, true}},
        {"InternalError", {ErrorType::INTERNAL_FAILURE, true}},
        {"InvalidActionException", {ErrorType::INVALID_ACTION, false}},
        {"InvalidAction", {ErrorType::INVALID_ACTION, false}},
        {"InvalidClientTokenIdException", {ErrorType::INVALID_CLIENT_TOKEN_ID, false}},
        {"InvalidClientTokenId", {ErrorType::INVALID_CLIENT_TOKEN_ID, false}},
        {"InvalidParameterCombinationException", {ErrorType::INVALID_PARAMETER_COMBINATION, false}},
        {"InvalidParameterCombination", {ErrorType::INVALID_PARAMETER_COMBINATION, false}},
        {"InvalidParameterValueException", {ErrorType::INVALID_PARAMETER_VALUE, false}},
        {"InvalidParameterValue", {ErrorType::INVALID_PARAMETER_VALUE, false}},
        {"InvalidQueryParameterException", {ErrorType::INVALID_QUERY_PARAMETER, false}},
        {"InvalidQueryParameter", {ErrorType::INVALID_QUERY_PARAMETER, false}},
        {"MalformedQueryStringException", {ErrorType::MALFORMED_QUERY_STRING, false}},
        {"MalformedQueryString", {ErrorType::MALFORMED_QUERY_STRING, false}},
        {"MissingActionException", {ErrorType::MISSING_ACTION, false}},
        {"MissingAction", {ErrorType::MISSING_ACTION, false}},
        {"MissingAuthenticationTokenException", {ErrorType::MISSING_AUTHENTICATION_TOKEN, false}},
        {"MissingAuthenticationToken", {ErrorType::MISSING_AUTHENTICATION_TOKEN, false}},
        {"MissingParameterException", {ErrorType::MISSING_PARAMETER, false}},
        {"MissingParameter", {ErrorType::MISSING_PARAMETER, false}},
        {"OptInRequired", {ErrorType::OPT_IN_REQUIRED, false}},
        {"RequestExpiredException", {ErrorType::REQUEST_EXPIRED, true}},
        {"RequestExpired", {ErrorType::REQUEST_EXPIRED, true}},
        {"ServiceUnavailableException", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"ServiceUnavailableError", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"ServiceUnavailable", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"RequestThrottledException", {ErrorType::THROTTLING, true}},
        {"RequestThrottled", {ErrorType::THROTTLING, true}},
        {"ThrottlingException", {ErrorType::THROTTLING, true}},
        {"ThrottledException", {ErrorType::THROTTLING, true}},
        {"Throttling", {ErrorType::THROTTLING, true}},
        {"TooManyRequestsException", {ErrorType::THROTTLING, true}},
        {"ProvisionedThroughputExceededException", {ErrorType::THROTTLING, true}},
        {"TransactionInProgressException", {ErrorType::THROTTLING, true}},
        {"RequestLimitExceeded", {ErrorType::THROTTLING, true}},
        {"BandwidthLimitExceeded", {ErrorType::THROTTLING, true}},
        {"LimitExceededException", {ErrorType::THROTTLING, true}},
        {"PriorRequestNotComplete", {ErrorType::THROTTLING, true}},
        {"EC2ThrottledException", {ErrorType::THROTTLING, true}},
        {"IDPCommunicationError", {ErrorType::NETWORK_CONNECTION, true}},
        {"ValidationErrorException", {ErrorType::VALIDATION, false}},
        {"ValidationException", {ErrorType::VALIDATION, false}},
        {"ValidationError", {ErrorType::VALIDATION, false}},
        {"AccessDeniedException", {ErrorType::ACCESS_DENIED, false}},
        {"AccessDenied", {ErrorType::ACCESS_DENIED, false}},
        /// The name that Google Cloud Storage uses.
        {"AuthenticationRequired", {ErrorType::ACCESS_DENIED, false}},
        {"ResourceNotFoundException", {ErrorType::RESOURCE_NOT_FOUND, false}},
        {"ResourceNotFound", {ErrorType::RESOURCE_NOT_FOUND, false}},
        {"UnrecognizedClientException", {ErrorType::UNRECOGNIZED_CLIENT, false}},
        {"UnrecognizedClient", {ErrorType::UNRECOGNIZED_CLIENT, false}},
        {"SlowDownException", {ErrorType::SLOW_DOWN, true}},
        {"SlowDown", {ErrorType::SLOW_DOWN, true}},
        {"QpsLimitExceeded", {ErrorType::SLOW_DOWN, true}},
        {"TotalQpsLimitExceeded", {ErrorType::SLOW_DOWN, true}},
        {"SignatureDoesNotMatchException", {ErrorType::SIGNATURE_DOES_NOT_MATCH, false}},
        {"SignatureDoesNotMatch", {ErrorType::SIGNATURE_DOES_NOT_MATCH, false}},
        {"InvalidAccessKeyIdException", {ErrorType::INVALID_ACCESS_KEY_ID, false}},
        {"InvalidAccessKeyId", {ErrorType::INVALID_ACCESS_KEY_ID, false}},
        {"RequestTimeTooSkewedException", {ErrorType::REQUEST_TIME_TOO_SKEWED, true}},
        {"RequestTimeTooSkewed", {ErrorType::REQUEST_TIME_TOO_SKEWED, true}},
        {"RequestTimeoutException", {ErrorType::REQUEST_TIMEOUT, true}},
        {"RequestTimeout", {ErrorType::REQUEST_TIMEOUT, true}},

        /// S3.
        {"NoSuchUpload", {ErrorType::NO_SUCH_UPLOAD, false}},
        {"NoSuchBucket", {ErrorType::NO_SUCH_BUCKET, false}},
        {"NoSuchKey", {ErrorType::NO_SUCH_KEY, false}},
        {"BucketAlreadyExists", {ErrorType::BUCKET_ALREADY_EXISTS, false}},
        {"BucketAlreadyOwnedByYou", {ErrorType::BUCKET_ALREADY_OWNED_BY_YOU, false}},
        {"EncryptionTypeMismatch", {ErrorType::ENCRYPTION_TYPE_MISMATCH, false}},
        {"IdempotencyParameterMismatch", {ErrorType::IDEMPOTENCY_PARAMETER_MISMATCH, false}},
        {"InvalidObjectState", {ErrorType::INVALID_OBJECT_STATE, false}},
        {"InvalidRequest", {ErrorType::INVALID_REQUEST, false}},
        {"InvalidWriteOffset", {ErrorType::INVALID_WRITE_OFFSET, false}},
        {"ObjectAlreadyInActiveTierError", {ErrorType::OBJECT_ALREADY_IN_ACTIVE_TIER, false}},
        {"ObjectNotInActiveTierError", {ErrorType::OBJECT_NOT_IN_ACTIVE_TIER, false}},
        {"TooManyParts", {ErrorType::TOO_MANY_PARTS, false}},
        {"AnnotationLimitExceeded", {ErrorType::ANNOTATION_LIMIT_EXCEEDED, false}},
        {"AnnotationNameTooLong", {ErrorType::ANNOTATION_NAME_TOO_LONG, false}},
        {"InvalidAnnotationName", {ErrorType::INVALID_ANNOTATION_NAME, false}},
        {"InvalidPrefix", {ErrorType::INVALID_PREFIX, false}},
        {"NoSuchAnnotation", {ErrorType::NO_SUCH_ANNOTATION, false}},
        {"UnsupportedMediaType", {ErrorType::UNSUPPORTED_MEDIA_TYPE, false}},

        /// The names that MinIO uses.
        {"XMinioServerNotInitialized", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"XMinioIAMNotInitialized", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"XMinioBucketMetadataNotInitialized", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"ServerBusy", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"ClientDisconnected", {ErrorType::SERVICE_UNAVAILABLE, true}},
        {"TooManyRequests", {ErrorType::THROTTLING, true}},
        {"SlowDownRead", {ErrorType::SLOW_DOWN, true}},
        {"SlowDownWrite", {ErrorType::SLOW_DOWN, true}},
    };
    return known_errors;
}

/// A response with the status "429 Too Many Requests" asks to slow down, whatever the name of its error is.
void retryUnknownTooManyRequests(Error & error)
{
    if (error.http_status == 429 && error.type == ErrorType::UNKNOWN)
        error.retryable = true;
}

/// Returns a member of an error document as a string. A member that is absent, `null`, or not a scalar is reported as absent:
/// the conversion must not throw, otherwise the error of the service (and its retryability) is lost.
std::optional<String> getStringMember(const Poco::JSON::Object & object, const String & name)
{
    if (!object.has(name))
        return std::nullopt;
    const Poco::Dynamic::Var & value = object.get(name);
    if (value.isEmpty())
        return std::nullopt;
    if (value.isString())
        return value.extract<String>();
    if (value.isNumeric() || value.isBoolean())
        return value.toString();
    return std::nullopt;
}

}

std::string_view toString(ErrorType type)
{
    switch (type)
    {
#define M(NAME, VALUE) case ErrorType::NAME: return #NAME;
        APPLY_FOR_AWS_ERROR_TYPES(M)
#undef M
    }
    return "UNKNOWN";
}

const String & Error::getDetail(std::string_view name) const
{
    auto it = details.find(name);
    return it == details.end() ? empty_string : it->second;
}

bool isRetryableHTTPStatus(int status)
{
    switch (status)
    {
        case 408: /// Request Timeout
        case 419: /// Authentication Timeout
        case 429: /// Too Many Requests
        case 440: /// Login Timeout
        case 500: /// Internal Server Error
        case 502: /// Bad Gateway
        case 503: /// Service Unavailable
        case 504: /// Gateway Timeout
        case 509: /// Bandwidth Limit Exceeded
        case 598: /// Network Read Timeout
        case 599: /// Network Connect Timeout
            return true;
        default:
            return false;
    }
}

Error makeErrorFromName(const String & name, const String & message)
{
    if (name.empty())
        return Error(ErrorType::UNKNOWN, "", message, false);

    std::string_view formal_name = name;
    if (size_t pos = formal_name.find('#'); pos != std::string_view::npos)
        formal_name = formal_name.substr(pos + 1);
    else if (pos = formal_name.find(':'); pos != std::string_view::npos)
        formal_name = formal_name.substr(0, pos);

    const auto & known_errors = getKnownErrors();
    if (auto it = known_errors.find(formal_name); it != known_errors.end())
        return Error(it->second.type, String(formal_name), message, it->second.retryable);

    return Error(ErrorType::UNKNOWN, name, "Unable to parse ExceptionName: " + name + " Message: " + message, false);
}

static Error makeErrorFromStatusImpl(int status)
{
    bool retryable = isRetryableHTTPStatus(status);
    switch (status)
    {
        case 401:
        case 403:
            return Error(ErrorType::ACCESS_DENIED, "", "", retryable);
        case 404:
            return Error(ErrorType::RESOURCE_NOT_FOUND, "", "", retryable);
        case 429:
            return Error(ErrorType::SLOW_DOWN, "", "", true);
        case 500:
            return Error(ErrorType::INTERNAL_FAILURE, "", "", retryable);
        case 509:
            return Error(ErrorType::THROTTLING, "", "", retryable);
        case 503:
            return Error(ErrorType::SERVICE_UNAVAILABLE, "", "", retryable);
        case 408:
        case 419:
        case 440:
        case 504:
        case 598:
        case 599:
            return Error(ErrorType::REQUEST_TIMEOUT, "", "", retryable);
        default:
            return Error(ErrorType::UNKNOWN, "", "", status >= 500 && status < 600);
    }
}

ErrorType getErrorTypeForHTTPStatus(int status)
{
    return makeErrorFromStatusImpl(status).type;
}

Error makeErrorFromStatus(int status)
{
    Error error;
    switch (status)
    {
        case 401:
        case 403:
            error.type = ErrorType::ACCESS_DENIED;
            break;
        case 404:
            error.type = ErrorType::RESOURCE_NOT_FOUND;
            break;
        default:
            error.type = ErrorType::UNKNOWN;
    }
    error.message = "No response body.";
    error.retryable = isRetryableHTTPStatus(status);
    error.http_status = status;
    return error;
}

Error makeErrorFromXML(int status, const String & body)
{
    if (body.empty())
        return makeErrorFromStatus(status);

    Error error;
    bool parsed = false;

    auto document = XML::tryParse(body);
    if (const auto * root = XML::getRoot(document))
    {
        auto get_request_id = [](const XML::Node * node)
        {
            String res = XML::getChildText(node, "RequestId");
            if (res.empty())
                res = XML::getChildText(node, "RequestID");
            return res;
        };

        String request_id = get_request_id(root);

        const XML::Node * error_node = root;
        if (XML::getName(root) != "Error")
            error_node = XML::getChild(root, "Error");
        if (!error_node)
            error_node = XML::getChild(XML::getChild(root, "Errors"), "Error");

        if (error_node)
        {
            if (request_id.empty())
                request_id = get_request_id(error_node);

            if (const auto * code_node = XML::getChild(error_node, "Code"))
            {
                /// All whitespace is trimmed, not only the spaces: an indented document has line feeds inside of the elements.
                String code{trimWhitespace(XML::getText(code_node))};
                String message{trimWhitespace(XML::getChildText(error_node, "Message"))};
                error = makeErrorFromName(code, message);
                parsed = true;

                for (const auto * child : XML::getChildren(error_node))
                {
                    String name = XML::getName(child);
                    if (name != "Code" && name != "Message")
                        error.details.emplace(std::move(name), XML::getText(child));
                }
            }
        }

        if (!parsed)
            error = makeErrorFromStatusImpl(status);
        error.request_id = std::move(request_id);
    }
    else
    {
        error = makeErrorFromStatusImpl(status);
    }

    error.http_status = status;
    retryUnknownTooManyRequests(error);
    return error;
}

Error makeErrorFromJSON(int status, const HTTPHeaders & headers, const String & body)
{
    if (body.empty())
        return makeErrorFromStatus(status);

    Error error;

    Poco::JSON::Object::Ptr object;
    try
    {
        Poco::JSON::Parser parser;
        object = parser.parse(body).extract<Poco::JSON::Object::Ptr>();
    }
    catch (const Poco::Exception &) /// NOLINT(bugprone-empty-catch): a body that is not JSON is reported below.
    {
    }

    if (object)
    {
        String message;
        if (auto value = getStringMember(*object, "Message"))
            message = std::move(*value);
        else if (auto lowercase_value = getStringMember(*object, "message"))
            message = std::move(*lowercase_value);

        if (auto it = headers.find("x-amzn-errortype"); it != headers.end())
        {
            error = makeErrorFromName(it->second, message);
        }
        else if (auto type = getStringMember(*object, "__type"))
        {
            error = makeErrorFromName(*type, message);
        }
        else if (auto code = getStringMember(*object, "code"))
        {
            error = makeErrorFromName(*code, message);
        }
        else
        {
            error = makeErrorFromStatusImpl(status);
            error.message = message;
        }
    }
    else
    {
        error = Error(ErrorType::UNKNOWN, "", "Failed to parse error payload: " + body, isRetryableHTTPStatus(status));
    }

    if (auto it = headers.find("x-amzn-requestid"); it != headers.end())
        error.request_id = it->second;

    error.http_status = status;
    retryUnknownTooManyRequests(error);
    return error;
}

}

#endif
