#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Credentials.h>
#include <IO/AWS/HTTPClient.h>
#include <IO/AWS/Signer.h>

#include <functional>


namespace DB::AWS
{

/** Makes requests to one endpoint of a service: signs a request, sends it, tells an error from a result,
  * and sends the request again if the error is worth it.
  *
  * This is all that the services with a few simple operations need (STS, SSO, Glue, Bedrock).
  * The client of S3 has its own loop, because it also follows the redirects between the regions.
  */
class ServiceClient
{
public:
    /// How the service reports an error.
    enum class ErrorFormat : uint8_t
    {
        XML,
        JSON,
    };

    struct Configuration
    {
        /// Such as `https://sts.us-east-1.amazonaws.com`.
        String endpoint;
        SigningParameters signing;
        ErrorFormat error_format = ErrorFormat::JSON;
        /// If it is set, it makes the error out of a response that is not a success, instead of `error_format`:
        /// for a service whose errors have rules of their own. It reads the body of the response.
        std::function<Error(HTTPResponse &)> error_parser;
        String user_agent;
        /// The difference between the clock of the service and the clock of this host, which the responses tell:
        /// the requests are signed for the time of the service. The clients that are made of copies of one
        /// configuration talk to one service, and they share what they have learned about its clock.
        std::shared_ptr<ClockSkew> clock_skew = std::make_shared<ClockSkew>();
    };

    /// The requests are not signed if `credentials_provider_` is nullptr.
    ServiceClient(
        HTTPClientPtr http_client_,
        CredentialsProviderPtr credentials_provider_,
        RetryStrategyPtr retry_strategy_,
        Configuration configuration_);

    /// A request to the endpoint of the service, to fill in and to `send`.
    HTTPRequest createRequest(HTTPMethod method) const;

    /// Returns the response if its status tells a success. The body of the response is not read yet.
    Outcome<HTTPResponse> send(HTTPRequest & request) const;

    /// The same, but returns the body of the response. A failure to read the body is an exception,
    /// and the request is not sent again: the service has done it already.
    Outcome<String> sendAndReadBody(HTTPRequest & request) const;

    const Configuration & getConfiguration() const { return configuration; }
    const HTTPClientPtr & getHTTPClient() const { return http_client; }

private:
    const HTTPClientPtr http_client;
    const CredentialsProviderPtr credentials_provider;
    const RetryStrategyPtr retry_strategy;
    const Configuration configuration;
};

/// Reads the body of a response that is an error and makes the error out of it.
Error makeErrorFromResponse(HTTPResponse & response, ServiceClient::ErrorFormat format);

/// The error of a request that got no response because of the exception that is being handled:
/// a failure of the network or a timeout. Rethrows any other exception.
Error makeErrorFromCurrentNetworkException();

}

#endif
