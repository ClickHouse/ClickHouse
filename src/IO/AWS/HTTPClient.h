#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/DateTime.h>
#include <IO/AWS/Error.h>
#include <IO/AWS/HTTP.h>
#include <IO/ReadBuffer.h>

#include <atomic>
#include <chrono>
#include <optional>


namespace DB::AWS
{

struct HTTPResponse
{
    /// Zero if there was no response: the request failed before one arrived, and `client_error` tells why.
    int status = 0;
    /// The names are in lower case.
    HTTPHeaders headers;
    /// The body of the response is read from here, straight from the connection. The buffer keeps the connection,
    /// and returns it to the pool once the body is read to the end. nullptr if there was no response.
    std::unique_ptr<ReadBuffer> body;
    /// The address of the server that responded.
    String remote_address;
    std::optional<Error> client_error;

    [[nodiscard]] bool hasHeader(std::string_view name) const { return headers.contains(name); }
    /// An empty string if there is no such header.
    [[nodiscard]] const String & getHeader(std::string_view name) const;

    [[nodiscard]] bool isSuccess() const { return !client_error && status >= 200 && status < 300; }

    /// Reads what is left of the body.
    String readBody();
};

/// Sends a request and receives a response.
class IHTTPClient
{
public:
    virtual ~IHTTPClient() = default;

    /// A failure of the network is not an exception: it is the `client_error` of the response.
    /// But reading the body of the response later can throw.
    virtual HTTPResponse makeRequest(HTTPRequest & request) const = 0;

    /// Waits before the next attempt. Returns earlier if the processing of requests gets disabled.
    virtual void sleepBeforeRetry(std::chrono::milliseconds duration) const = 0;

    /// While the processing is disabled, the requests fail at once and the waits between attempts end.
    /// This is how a client is shut down.
    virtual void disableRequestProcessing() = 0;
    virtual void enableRequestProcessing() = 0;
    [[nodiscard]] virtual bool isRequestProcessingEnabled() const = 0;
};

using HTTPClientPtr = std::shared_ptr<IHTTPClient>;

/// Decides whether a failed request is sent again, and after what delay.
class IRetryStrategy
{
public:
    virtual ~IRetryStrategy() = default;

    [[nodiscard]] virtual bool shouldRetry(const Error & error, size_t attempted_retries) const = 0;
    [[nodiscard]] virtual std::chrono::milliseconds getDelayBeforeNextRetry(const Error & error, size_t attempted_retries) const = 0;
    /// The number of attempts including the first one: what is reported to the service in `amz-sdk-request`.
    [[nodiscard]] virtual size_t getMaxAttempts() const = 0;
};

using RetryStrategyPtr = std::shared_ptr<IRetryStrategy>;

/// Retries the errors that are worth it, with a delay that doubles with every attempt.
class ExponentialRetryStrategy : public IRetryStrategy
{
public:
    explicit ExponentialRetryStrategy(size_t max_retries_ = 10, UInt64 scale_factor_ms_ = 25)
        : max_retries(max_retries_), scale_factor_ms(scale_factor_ms_)
    {
    }

    [[nodiscard]] bool shouldRetry(const Error & error, size_t attempted_retries) const override;
    [[nodiscard]] std::chrono::milliseconds getDelayBeforeNextRetry(const Error & error, size_t attempted_retries) const override;
    [[nodiscard]] size_t getMaxAttempts() const override { return max_retries + 1; }

private:
    const size_t max_retries;
    const UInt64 scale_factor_ms;
};

/// The standard retry mode of the AWS SDKs, which a client of theirs has when it is given no strategy: three attempts,
/// and before an attempt a random delay below a limit that doubles every time: it starts at 50 milliseconds,
/// or at one second if the service asks to slow down, and stops at 20 seconds. The service can ask for a longer delay
/// with `x-amz-retry-after`, in milliseconds: it adds five seconds at most.
/// The quota of retries of that mode, which stops the retries of a client when too many of its requests fail, is not here.
class StandardRetryStrategy : public IRetryStrategy
{
public:
    static constexpr size_t DEFAULT_MAX_ATTEMPTS = 3;

    /// Zero attempts is one attempt: there are no retries.
    explicit StandardRetryStrategy(size_t max_attempts_ = DEFAULT_MAX_ATTEMPTS)
        : max_attempts(max_attempts_ ? max_attempts_ : 1)
    {
    }

    [[nodiscard]] bool shouldRetry(const Error & error, size_t attempted_retries) const override;
    [[nodiscard]] std::chrono::milliseconds getDelayBeforeNextRetry(const Error & error, size_t attempted_retries) const override;
    [[nodiscard]] size_t getMaxAttempts() const override { return max_attempts; }

    /// The limit that the delay is chosen below.
    static std::chrono::milliseconds getMaxDelay(const Error & error, size_t attempted_retries);

private:
    const size_t max_attempts;
};

/// The retry strategy of a client that is not given one, chosen as the AWS SDKs choose it:
/// - `AWS_RETRY_MODE`, or `retry_mode` of the profile: `standard`, which is the default, is `StandardRetryStrategy`;
///   `legacy` is `ExponentialRetryStrategy`, the strategy that the SDKs had before; `adaptive` is the standard one here,
///   without the limit of the rate of the requests that the SDKs add to it.
/// - `AWS_MAX_ATTEMPTS`, or `max_attempts` of the profile: the number of attempts of the modes other than the legacy one.
RetryStrategyPtr makeConfiguredRetryStrategy();

/// The clock of this host can be wrong, and a signature is valid only for some minutes around the time it was made at.
/// So the time of a service is learned from its responses, and the requests are signed for that time.
/// One object is for one service: the clients of the service share it.
class ClockSkew
{
public:
    /// What is added to the time of this host to get the time of the service.
    [[nodiscard]] std::chrono::milliseconds get() const { return std::chrono::milliseconds(skew_ms.load(std::memory_order_relaxed)); }

    /// Remembers what a response tells about the clock, see `measure`, and returns it.
    std::optional<std::chrono::milliseconds> update(const HTTPHeaders & headers, TimePoint sent_time, TimePoint received_time);

    /// The difference between the time of the service, which is in the `Date` header of its response, and the time
    /// of this host when the response has come. Nothing if the response does not tell it: there is no such header,
    /// the response is from a cache (it has the time when it was made), or the request took too long.
    static std::optional<std::chrono::milliseconds> measure(const HTTPHeaders & headers, TimePoint sent_time, TimePoint received_time);

    /// Whether a request has failed because it was signed for a wrong time: the error is one that the services give
    /// for it, and the difference of the clocks that its response tells, `measured`, is far from the one that the request
    /// was signed with, `used`. Such a request is sent again at once: the next signature is made for the right time.
    static bool isCauseOf(const Error & error, std::optional<std::chrono::milliseconds> measured, std::chrono::milliseconds used);

private:
    std::atomic<Int64> skew_ms{0};
};

/// A new value for `amz-sdk-invocation-id`: it is the same for all attempts of one request.
String generateInvocationId();

/// Sets `amz-sdk-request`, which tells the service the number of the attempt.
void setAttemptHeader(HTTPRequest & request, size_t attempt, size_t max_attempts);

/// In a function of AWS Lambda, passes the trace of the invocation, which Lambda puts into `_X_AMZN_TRACE_ID`,
/// on to the service in `x-amzn-trace-id`, as the AWS SDKs do: the services find by it the functions that invoke
/// themselves in a loop. The header is not signed. A request that has the header already keeps it.
void setTraceHeader(HTTPRequest & request);

}

#endif
