#include <IO/AWS/ServiceClient.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/NetException.h>

#include <Poco/Exception.h>
#include <Poco/Net/NetException.h>


namespace DB::ErrorCodes
{
    extern const int DNS_ERROR;
}

namespace DB::AWS
{

Error makeErrorFromResponse(HTTPResponse & response, ServiceClient::ErrorFormat format)
{
    if (response.client_error)
        return *response.client_error;

    String body = response.readBody();

    Error error = format == ServiceClient::ErrorFormat::XML
        ? makeErrorFromXML(response.status, body)
        : makeErrorFromJSON(response.status, response.headers, body);

    if (error.request_id.empty())
    {
        error.request_id = response.getHeader("x-amz-request-id");
        if (error.request_id.empty())
            error.request_id = response.getHeader("x-amzn-requestid");
    }

    error.headers = response.headers;
    error.remote_address = response.remote_address;
    return error;
}

Error makeErrorFromCurrentNetworkException()
{
    try
    {
        throw;
    }
    catch (const Poco::Net::NetException &)
    {
        return Error(ErrorType::NETWORK_CONNECTION, "", getCurrentExceptionMessage(/* with_stacktrace */ false), true);
    }
    catch (const Poco::IOException &)
    {
        return Error(ErrorType::NETWORK_CONNECTION, "", getCurrentExceptionMessage(/* with_stacktrace */ false), true);
    }
    catch (const Poco::TimeoutException &)
    {
        return Error(ErrorType::NETWORK_CONNECTION, "", getCurrentExceptionMessage(/* with_stacktrace */ false), true);
    }
    catch (const NetException & e)
    {
        if (e.code() == ErrorCodes::DNS_ERROR)
            return Error(ErrorType::ENDPOINT_RESOLUTION_FAILURE, "", getCurrentExceptionMessage(/* with_stacktrace */ false), false);
        return Error(ErrorType::NETWORK_CONNECTION, "", getCurrentExceptionMessage(/* with_stacktrace */ false), true);
    }
}

ServiceClient::ServiceClient(
    HTTPClientPtr http_client_,
    CredentialsProviderPtr credentials_provider_,
    RetryStrategyPtr retry_strategy_,
    Configuration configuration_)
    : http_client(std::move(http_client_))
    , credentials_provider(std::move(credentials_provider_))
    , retry_strategy(std::move(retry_strategy_))
    , configuration(std::move(configuration_))
{
}

HTTPRequest ServiceClient::createRequest(HTTPMethod method) const
{
    HTTPRequest request;
    request.method = method;
    request.setEndpoint(configuration.endpoint);
    return request;
}

Outcome<HTTPResponse> ServiceClient::send(HTTPRequest & request) const
{
    return sendImpl(request, nullptr);
}

Outcome<String> ServiceClient::sendAndReadBody(HTTPRequest & request) const
{
    String body;
    auto outcome = sendImpl(request, &body);
    if (!outcome)
        return std::unexpected(std::move(outcome.error()));
    return body;
}

Outcome<HTTPResponse> ServiceClient::sendImpl(HTTPRequest & request, String * body) const
{
    if (!configuration.user_agent.empty() && !request.headers.contains("user-agent"))
        request.headers["user-agent"] = configuration.user_agent;

    request.headers["host"] = request.getAuthority();
    request.setContentLength();
    request.headers["amz-sdk-invocation-id"] = generateInvocationId();

    const size_t max_attempts = retry_strategy->getMaxAttempts();

    for (size_t retries = 0;; ++retries)
    {
        setAttemptHeader(request, retries + 1, max_attempts);

        Error error;
        try
        {
            /// The request is signed anew for every attempt: the signature has the time in it,
            /// and the credentials could have been refreshed.
            if (credentials_provider)
                signRequest(request, credentials_provider->getCredentials(), configuration.signing);

            HTTPResponse response = http_client->makeRequest(request);
            if (response.isSuccess())
            {
                if (body)
                    *body = response.readBody();
                return response;
            }

            if (configuration.error_parser && !response.client_error)
            {
                error = configuration.error_parser(response);
                error.http_status = response.status;
                error.headers = response.headers;
                error.remote_address = response.remote_address;
            }
            else
            {
                error = makeErrorFromResponse(response, configuration.error_format);
            }
        }
        catch (...)
        {
            error = makeErrorFromCurrentNetworkException();
        }

        if (!http_client->isRequestProcessingEnabled() || !retry_strategy->shouldRetry(error, retries))
            return std::unexpected(std::move(error));

        http_client->sleepBeforeRetry(retry_strategy->getDelayBeforeNextRetry(error, retries));
    }
}

}

#endif
