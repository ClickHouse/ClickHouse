#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Error.h>
#include <IO/AWS/HTTP.h>
#include <IO/ReadBuffer.h>

#include <chrono>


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

/// A new value for `amz-sdk-invocation-id`: it is the same for all attempts of one request.
String generateInvocationId();

/// Sets `amz-sdk-request`, which tells the service the number of the attempt.
void setAttemptHeader(HTTPRequest & request, size_t attempt, size_t max_attempts);

}

#endif
