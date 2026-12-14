#include <IO/AWS/HTTPClient.h>

#if USE_AWS_S3

#include <Common/Hex.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Core/UUID.h>
#include <IO/AWS/ProfileConfig.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Poco/String.h>

#include <fmt/format.h>

#include <random>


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

bool StandardRetryStrategy::shouldRetry(const Error & error, size_t attempted_retries) const
{
    return attempted_retries + 1 < max_attempts && error.retryable;
}

std::chrono::milliseconds StandardRetryStrategy::getMaxDelay(const Error & error, size_t attempted_retries)
{
    static constexpr UInt64 max_delay_ms = 20000;

    /// Any 429 asks to slow down, even with an error name we don't know or without a body, as in the AWS SDK.
    const bool is_asked_to_slow_down
        = error.type == ErrorType::THROTTLING || error.type == ErrorType::SLOW_DOWN || error.http_status == 429;
    const UInt64 first_delay_ms = is_asked_to_slow_down ? 1000 : 50;
    /// The limit is reached before the tenth doubling.
    return std::chrono::milliseconds(std::min(first_delay_ms << std::min<size_t>(attempted_retries, 10), max_delay_ms));
}

std::chrono::milliseconds StandardRetryStrategy::getDelayBeforeNextRetry(const Error & error, size_t attempted_retries) const
{
    Int64 delay_ms = std::uniform_int_distribution<Int64>(0, getMaxDelay(error, attempted_retries).count())(thread_local_rng);

    if (auto it = error.headers.find("x-amz-retry-after"); it != error.headers.end())
    {
        Int64 asked_delay_ms = 0;
        if (tryParse(asked_delay_ms, it->second) && asked_delay_ms >= 0)
            delay_ms = std::max(delay_ms, std::min(asked_delay_ms, delay_ms + 5000));
    }

    return std::chrono::milliseconds(delay_ms);
}

RetryStrategyPtr makeConfiguredRetryStrategy()
{
    const Profile profile = getCachedConfigProfile(getProfileName());

    String mode = getEnvironmentVariable("AWS_RETRY_MODE");
    if (mode.empty())
        mode = profile.getValue("retry_mode");
    Poco::toLowerInPlace(mode);

    /// The legacy mode does not look at the configured number of attempts. The SDKs call it `default` too.
    if (mode == "legacy" || mode == "default")
        return std::make_shared<ExponentialRetryStrategy>();

    if (!mode.empty() && mode != "standard" && mode != "adaptive")
        LOG_WARNING(getLogger("AWSClient"), "Unknown retry mode {}, the standard one is used", mode);

    String max_attempts_text = getEnvironmentVariable("AWS_MAX_ATTEMPTS");
    if (max_attempts_text.empty())
        max_attempts_text = profile.getValue("max_attempts");

    /// What is not a number, or is a negative one, is ignored, and zero means no retries, as in the AWS SDK for C++.
    size_t max_attempts = StandardRetryStrategy::DEFAULT_MAX_ATTEMPTS;
    if (UInt64 value = 0; tryParse(value, max_attempts_text))
        max_attempts = value;

    return std::make_shared<StandardRetryStrategy>(max_attempts);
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

void setTraceHeader(HTTPRequest & request)
{
    static constexpr auto header = "x-amzn-trace-id";

    if (request.headers.contains(header) || getEnvironmentVariable("AWS_LAMBDA_FUNCTION_NAME").empty())
        return;

    const String trace_id = getEnvironmentVariable("_X_AMZN_TRACE_ID");
    if (trace_id.empty())
        return;

    /// What is not a printable ASCII character is percent-encoded.
    String encoded;
    encoded.reserve(trace_id.size());
    for (char c : trace_id)
    {
        if (c >= 0x20 && c <= 0x7e)
        {
            encoded += c;
        }
        else
        {
            encoded += '%';
            encoded += hexDigitUppercase(static_cast<unsigned char>(c) >> 4);
            encoded += hexDigitUppercase(static_cast<unsigned char>(c) & 0xF);
        }
    }
    request.headers[header] = std::move(encoded);
}

}

#endif
