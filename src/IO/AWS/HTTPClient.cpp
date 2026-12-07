#include <IO/AWS/HTTPClient.h>

#if USE_AWS_S3

#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <fmt/format.h>


namespace DB::AWS
{

namespace
{
const String empty_string;
}

const String & HTTPResponse::getHeader(std::string_view name) const
{
    auto it = headers.find(name);
    return it == headers.end() ? empty_string : it->second;
}

String HTTPResponse::readBody() /// NOLINT(readability-make-member-function-const): it consumes the body
{
    String res;
    if (body)
        readStringUntilEOF(res, *body);
    return res;
}

bool ExponentialRetryStrategy::shouldRetry(const Error & error, size_t attempted_retries) const
{
    return attempted_retries < max_retries && error.retryable;
}

std::chrono::milliseconds ExponentialRetryStrategy::getDelayBeforeNextRetry(const Error &, size_t attempted_retries) const
{
    if (attempted_retries == 0)
        return std::chrono::milliseconds(0);
    return std::chrono::milliseconds((1ULL << std::min<size_t>(attempted_retries, 31)) * scale_factor_ms);
}

String generateInvocationId()
{
    return toString(UUIDHelpers::generateV4());
}

void setAttemptHeader(HTTPRequest & request, size_t attempt, size_t max_attempts)
{
    request.headers["amz-sdk-request"] = fmt::format("attempt={}; max={}", attempt, max_attempts);
}

}

#endif
