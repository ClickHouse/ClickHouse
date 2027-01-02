#include <IO/AWS/ResourceClient.h>

#if USE_AWS_S3

#include <Common/StringUtils.h>
#include <Common/Hex.h>

#include <Poco/URI.h>

#include <fmt/format.h>


namespace DB::AWS
{

namespace
{

/// Keeps a path as it is, and only encodes the bytes that cannot be in a path of a URL at all.
String encodeInvalidPathCharacters(std::string_view path)
{
    String res;
    res.reserve(path.size());
    for (char c : path)
    {
        /// The question mark is for a query string, which is kept as it is in the same way.
        bool is_path_character = isAlphaNumericASCII(c) || std::string_view("-._~!$&'()*+,;=:@/%?").contains(c);
        if (is_path_character)
        {
            res += c;
        }
        else
        {
            res += '%';
            res += hexDigitUppercase(static_cast<unsigned char>(c) >> 4);
            res += hexDigitUppercase(static_cast<unsigned char>(c) & 0xF);
        }
    }
    return res;
}

}

ResourceClient::ResourceClient(
    HTTPClientPtr http_client_,
    RetryStrategyPtr retry_strategy_,
    String user_agent_,
    std::optional<ServiceClient::ErrorFormat> error_format_)
    : http_client(std::move(http_client_))
    , retry_strategy(std::move(retry_strategy_))
    , user_agent(std::move(user_agent_))
    , error_format(error_format_)
{
}

HTTPRequest ResourceClient::createRequest(HTTPMethod method, const String & url_)
{
    HTTPRequest request;
    request.method = method;

    /// A URL without a scheme is an `http` one: the endpoint of the instance metadata service
    /// is given as `host:port` as well.
    const String url = url_.contains("://") ? url_ : "http://" + url_;

    Poco::URI uri(url);
    request.setEndpoint(uri.getScheme() + "://" + uri.getAuthority());

    /// The path and the query string of the URL as they are written, not the ones that the parser of URLs has decoded.
    /// The query string is not split into parameters either: decoding and encoding them again would change it,
    /// such as a plus sign in `AWS_CONTAINER_CREDENTIALS_FULL_URI=http://host/credentials?token=a+b`, which a decoder
    /// of forms takes for a space. The AWS SDK sent it as it is too. So it becomes a part of the path, which is sent
    /// as it is, and the parameters of `request.query` are only for a URL without a query string.
    size_t authority_begin = url.find("://") + 3;
    size_t authority_end = url.find_first_of("/?#", authority_begin);
    if (authority_end != String::npos && url[authority_end] != '#')
    {
        size_t target_end = url.find('#', authority_end);
        std::string_view target = std::string_view(url).substr(authority_end, target_end - authority_end);
        size_t query_begin = target.find('?');
        String path = encodeInvalidPathCharacters(target.substr(0, query_begin));
        if (path.empty())
            path = "/";
        if (query_begin != std::string_view::npos && query_begin + 1 < target.size())
            path += "?" + encodeInvalidPathCharacters(target.substr(query_begin + 1));
        request.path = std::move(path);
    }

    return request;
}

ResourceClient::Response ResourceClient::send(HTTPRequest & request) const
{
    if (!isValidHost(request.host))
        return {.body = {}, .status = 0, .error_message = fmt::format("Invalid host in the endpoint {}", request.getURL())};

    if (!user_agent.empty() && !request.headers.contains("user-agent"))
        request.headers["user-agent"] = user_agent;

    request.headers["host"] = request.getAuthority();
    request.setContentLength();

    for (size_t retries = 0;; ++retries)
    {
        Error error;
        try
        {
            HTTPResponse response = http_client->makeRequest(request);
            if (response.status == 200 && !response.client_error)
                return {.body = response.readBody(), .status = 200, .error_message = {}};

            if (response.client_error || error_format)
            {
                error = makeErrorFromResponse(response, error_format.value_or(ServiceClient::ErrorFormat::XML));
            }
            else
            {
                /// The body is read to the end, so that the connection can be used again.
                response.readBody();
                error = makeErrorFromStatus(response.status);
            }

            if (!response.client_error)
                error.http_status = response.status;
        }
        catch (...)
        {
            /// The body of the response could not be read. Ok: a failure of the network becomes
            /// the error of the attempt, and an exception of another kind is thrown again.
            error = makeErrorFromCurrentNetworkException();
        }

        if (!http_client->isRequestProcessingEnabled() || !retry_strategy->shouldRetry(error, retries))
        {
            String message = error.code.empty() ? error.message : fmt::format("{}: {}", error.code, error.message);
            return {.body = {}, .status = error.http_status, .error_message = std::move(message)};
        }

        http_client->sleepBeforeRetry(retry_strategy->getDelayBeforeNextRetry(error, retries));
    }
}

}

#endif
