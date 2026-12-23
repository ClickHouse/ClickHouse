#pragma once

#include <set>

#include <base/sleep.h>
#include <Common/Exception.h>
#include <Common/HTTPFieldLess.h>
#include <Common/NameResolutionFilter.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPCommon.h>

#include <Poco/Net/HTTPBasicCredentials.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

struct HTTPAuthClientParams
{
    Poco::URI uri;
    ConnectionTimeouts timeouts;
    size_t max_tries{};
    size_t retry_initial_backoff_ms{};
    size_t retry_max_backoff_ms{};
    std::vector<String> forward_headers;
};

template <typename TResponseParser>
class HTTPAuthClient
{
public:
    using Result = TResponseParser::Result;

    explicit HTTPAuthClient(const HTTPAuthClientParams & params, const TResponseParser & parser_ = TResponseParser{})
        : timeouts{params.timeouts}
        , max_tries{params.max_tries}
        , retry_initial_backoff_ms{params.retry_initial_backoff_ms}
        , retry_max_backoff_ms{params.retry_max_backoff_ms}
        , forward_headers{params.forward_headers.begin(), params.forward_headers.end()}
        , uri{params.uri}
        , parser{parser_}
    {
    }

    Result authenticateRequest(Poco::Net::HTTPRequest & request) const
    {
        /// The authentication server comes from the server configuration (`http_authentication_servers`,
        /// token processors), so it is not subject to `remote_url_allow_hosts`.
        NameResolutionFilter::InternalScope internal_scope;

        auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, uri, timeouts);
        Poco::Net::HTTPResponse response;

        auto milliseconds_to_wait = retry_initial_backoff_ms;
        for (size_t attempt = 0; attempt < max_tries; ++attempt)
        {
            bool last_attempt = attempt + 1 >= max_tries;
            try
            {
                sendHTTPRequest(*session, request)->finalize();
                auto body = receiveHTTPResponse(*session, response);
                return parser.parse(response, body.get());
            }
            catch (const Poco::Exception &) // TODO: make retries smarter
            {
                /// The failed exchange may have left a part of the response on the connection, for
                /// example when reading the body timed out, and the next attempt would read it as its
                /// own response. The next attempt connects again.
                session->reset();

                if (last_attempt)
                    throw;

                sleepForMilliseconds(milliseconds_to_wait);
                milliseconds_to_wait = std::min(milliseconds_to_wait * 2, retry_max_backoff_ms);
            }
        }
        UNREACHABLE();
    }

    [[nodiscard]] const Poco::URI & getURI() const { return uri; }

    [[nodiscard]] const std::set<String, HTTPFieldLess> & getForwardHeaders() const { return forward_headers; }

private:
    const ConnectionTimeouts timeouts;
    const size_t max_tries;
    const size_t retry_initial_backoff_ms;
    const size_t retry_max_backoff_ms;
    const std::set<String, HTTPFieldLess> forward_headers;
    const Poco::URI uri;
    TResponseParser parser;
};


template <typename TResponseParser>
class HTTPBasicAuthClient : private HTTPAuthClient<TResponseParser>
{
public:
    using HTTPAuthClient<TResponseParser>::HTTPAuthClient;
    using Result = HTTPAuthClient<TResponseParser>::Result;

    [[nodiscard]] Result authenticate(const String & user_name, const String & password, const std::map<String, String, HTTPFieldLess> & headers) const
    {
        Poco::Net::HTTPRequest request{
            Poco::Net::HTTPRequest::HTTP_GET, this->getURI().getPathAndQuery(), Poco::Net::HTTPRequest::HTTP_1_1};

        for (const auto & k : headers)
        {
            if (!this->getForwardHeaders().contains(k.first))
                continue;
            /// Poco writes header values verbatim, so a line break would let the value inject extra headers
            /// (e.g. an `Authorization` placed before ours) into the request to the authentication server.
            if (k.second.find_first_of(std::string_view("\r\n\0", 3)) != std::string::npos)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Forwarded HTTP header \"{}\" contains CR, LF or NUL", k.first);
            request.add(k.first, k.second);
        }

        Poco::Net::HTTPBasicCredentials basic_credentials{user_name, password};
        basic_credentials.authenticate(request);

        return this->authenticateRequest(request);
    }
};

}
