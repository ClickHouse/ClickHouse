#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/HTTPClient.h>
#include <IO/AWS/ServiceClient.h>


namespace DB::AWS
{

/** Asks an endpoint that gives out credentials or metadata: the instance metadata service of EC2,
  * the credentials endpoint of a container, AWS STS with a web identity token, AWS IAM Identity Center.
  *
  * The requests are not signed: such an endpoint is either local, or it takes a token instead of a signature.
  * A request is sent again if its error is worth it. Only the status 200 is a success.
  */
class ResourceClient
{
public:
    struct Response
    {
        /// The body of the response if its status is 200; empty otherwise.
        String body;
        /// The status of the response. Zero if there was no response, or if the request was not sent at all.
        int status = 0;
        /// What a failure was, for the logs. Empty after a success.
        String error_message;
    };

    /// With `error_format_` the body of a failed response is read as an error document of the service,
    /// which tells whether the request is worth sending again. Without it only the status tells that.
    ResourceClient(
        HTTPClientPtr http_client_,
        RetryStrategyPtr retry_strategy_,
        String user_agent_,
        std::optional<ServiceClient::ErrorFormat> error_format_ = {});

    /// A request for a URL such as `http://169.254.169.254/latest/api/token`. The path is sent as it is in the URL.
    /// The scheme can be left out, it is `http` then.
    static HTTPRequest createRequest(HTTPMethod method, const String & url_);

    Response send(HTTPRequest & request) const;

private:
    const HTTPClientPtr http_client;
    const RetryStrategyPtr retry_strategy;
    const String user_agent;
    const std::optional<ServiceClient::ErrorFormat> error_format;
};

}

#endif
