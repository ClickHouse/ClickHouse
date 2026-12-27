#include <Server/IcebergRESTCatalog/IcebergRESTCatalogHandler.h>

#include <Access/Credentials.h>
#include <IO/HTTPCommon.h>
#include <IO/LimitReadBuffer.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/HTTPServerRequest.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Server/HTTP/authenticateUserByHTTP.h>
#include <Server/HTTP/sendExceptionToHTTPClient.h>
#include <Server/HTTPHandler.h>
#include <Server/IServer.h>

#include <Common/ProfileEvents.h>

#include <base/scope_guard.h>
#include <base/unit.h>

#include <Poco/Exception.h>

namespace ProfileEvents
{
    extern const Event IcebergRESTCatalogRequests;
    extern const Event IcebergRESTCatalogServerErrors;
}

namespace DB
{

namespace
{

constexpr size_t MAX_REQUEST_BODY_SIZE = 1_MiB;

}

IcebergRESTCatalogHandler::IcebergRESTCatalogHandler(IServer & server_, IcebergRESTCatalogServicePtr service_)
    : log(getLogger("IcebergRESTCatalogHandler"))
    , server(server_)
    , service(std::move(service_))
{
}

ContextMutablePtr IcebergRESTCatalogHandler::authenticateUser(HTTPServerRequest & request, HTTPServerResponse & response, Session & session) const
{
    /// Only the URI is parsed here, so the body stays unread until the caller consumes it.
    HTMLForm params(server.context()->getSettingsRef(), request);
    /// No fixed user: every request must carry its own credentials.
    const HTTPHandlerConnectionConfig connection_config;
    /// Each request gets a fresh handler, so partial multi-step credentials do not survive a 401 anyway.
    std::unique_ptr<Credentials> request_credentials;
    if (!authenticateUserByHTTP(request, params, response, session, request_credentials, connection_config, server.context(), log))
    {
        /// Unauthenticated clients get no body read. The 401 is already sent, so close the connection instead.
        response.setKeepAlive(false);
        return nullptr;
    }

    auto context = session.makeQueryContext();
    context->setCurrentQueryId("");
    return context;
}

std::optional<String> IcebergRESTCatalogHandler::readRequestBody(HTTPServerRequest & request, HTTPServerResponse & response, size_t max_size)
{
    String body;
    /// Read one byte past the limit, otherwise an oversized body is silently truncated.
    LimitReadBuffer limited_stream(*request.getStream(), LimitReadBuffer::Settings{.read_no_more = max_size + 1});
    readStringUntilEOF(body, limited_stream);

    if (body.size() > max_size)
    {
        /// The rest of the body stays unread, so the connection cannot be reused for the next request.
        response.setKeepAlive(false);
        sendResponse(
            response,
            IcebergRESTCatalogService::makeIcebergError(
                Poco::Net::HTTPResponse::HTTP_REQUEST_ENTITY_TOO_LARGE,
                "RequestEntityTooLargeException",
                fmt::format("Request body must not exceed {} bytes", max_size)));
        return {};
    }

    return body;
}

void IcebergRESTCatalogHandler::sendResponse(HTTPServerResponse & response, const IcebergRESTResponse & result)
{
    setResponseDefaultHeaders(response);
    response.setStatusAndReason(result.status);

    if (result.body.empty())
    {
        response.send();
        return;
    }

    response.setContentType("application/json");
    /// The declared length marks the end of the body, so the connection can stay open for the next request.
    response.setContentLength(result.body.size());
    *response.send() << result.body;
}

void IcebergRESTCatalogHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    /// Service counts requests that reach it. Handler counts requests that end earlier, such as failed authentication.
    bool reached_service = false;
    SCOPE_EXIT({
        if (!reached_service)
            ProfileEvents::increment(ProfileEvents::IcebergRESTCatalogRequests);
    });

    const auto send_error = [&](const IcebergRESTResponse & error)
    {
        try
        {
            if (!response.sent())
            {
                /// Consume an unread POST body, so the connection can be reused for the next request.
                drainRequestIfNeeded(request, response);
                sendResponse(response, error);
            }
        }
        catch (...)
        {
            LOG_ERROR(log, "Cannot send exception to client");
        }
    };

    try
    {
        Session session(server.context(), ClientInfo::Interface::ICEBERG_REST_CATALOG, request.isSecure());
        auto context = authenticateUser(request, response, session);
        if (!context)
            return; /// 401 with `WWW-Authenticate` is already sent.

        /// Consume the body here, before anything is sent.
        /// Without `Content-Length` or chunked encoding the request has no body, and the raw socket must not be read.
        String body;
        if (request.getChunkedTransferEncoding() || request.hasContentLength())
        {
            auto read = readRequestBody(request, response, MAX_REQUEST_BODY_SIZE);
            if (!read)
                return;
            body = std::move(*read);
        }

        /// The header is a comma-separated list of the mechanisms that the client supports.
        const bool vend_credentials = request.get("X-Iceberg-Access-Delegation", "").contains("vended-credentials");

        const IcebergRESTRequest catalog_request{
            .method = request.getMethod(), .uri = request.getURI(), .body = std::move(body), .vend_credentials = vend_credentials};
        reached_service = true;
        sendResponse(response, service->handleExternalRequest(catalog_request, *context));
    }
    catch (const Poco::URISyntaxException &)
    {
        /// `HTMLForm` parses request URI before authentication. Malformed URI is a client error.
        send_error(IcebergRESTCatalogService::makeIcebergError(
            Poco::Net::HTTPResponse::HTTP_BAD_REQUEST, "BadRequestException", "Malformed request URI"));
    }
    catch (...)
    {
        /// Ok. `convertCurrentExceptionToIcebergError` logs the exception.
        const auto error = service->convertCurrentExceptionToIcebergError();
        if (!reached_service && error.status >= Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR)
            ProfileEvents::increment(ProfileEvents::IcebergRESTCatalogServerErrors);
        send_error(error);
    }
}

}
