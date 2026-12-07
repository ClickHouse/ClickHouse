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

namespace
{

/// A request that took longer says little about the clock.
constexpr auto CLOCK_SKEW_MAX_TRUSTED_REQUEST_DURATION = std::chrono::minutes(15);
/// A signature fails if the clocks differ by more than that.
constexpr auto CLOCK_SKEW_DETECTION_THRESHOLD = std::chrono::minutes(4);

}

std::optional<std::chrono::milliseconds> ClockSkew::measure(const HTTPHeaders & headers, TimePoint sent_time, TimePoint received_time)
{
    auto it = headers.find("date");
    /// A response from a cache has the time when it was made, not the current one.
    if (it == headers.end() || headers.contains("age"))
        return {};

    auto server_time = tryParseDateTime(it->second);
    if (!server_time)
        return {};

    if (received_time - sent_time > CLOCK_SKEW_MAX_TRUSTED_REQUEST_DURATION)
        return {};

    return std::chrono::duration_cast<std::chrono::milliseconds>(*server_time - received_time);
}

std::optional<std::chrono::milliseconds> ClockSkew::update(const HTTPHeaders & headers, TimePoint sent_time, TimePoint received_time)
{
    auto measured = measure(headers, sent_time, received_time);
    if (measured)
        skew_ms.store(measured->count(), std::memory_order_relaxed);
    return measured;
}

bool ClockSkew::isCauseOf(const Error & error, std::optional<std::chrono::milliseconds> measured, std::chrono::milliseconds used)
{
    if (!measured || std::chrono::abs(*measured - used) <= CLOCK_SKEW_DETECTION_THRESHOLD)
        return false;

    switch (error.type)
    {
        case ErrorType::INVALID_SIGNATURE:
        case ErrorType::SIGNATURE_DOES_NOT_MATCH:
        case ErrorType::REQUEST_TIME_TOO_SKEWED:
        case ErrorType::ACCESS_DENIED:
            return true;
        default:
            return error.code == "AuthFailure";
    }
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
