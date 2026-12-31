#include <Server/InterserverIOHTTPHandler.h>

#include <Server/IServer.h>

#include <Compression/CompressedWriteBuffer.h>
#include <Core/ServerSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterserverIOHandler.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/WriteBufferFromHTTPServerResponse.h>
#include <Common/Exception.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/logger_useful.h>
#include <Common/maskSensitiveQueryParameters.h>
#include <Common/setThreadName.h>
#include <base/scope_guard.h>

#include <Poco/String.h>
#include <Poco/Util/LayeredConfiguration.h>

#include <shared_mutex>

namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int REQUIRED_PASSWORD;
    extern const int NO_SUCH_INTERSERVER_IO_ENDPOINT;
}

OpenTelemetry::TracingContextHolderPtr InterserverIOHTTPHandler::startTracingContext(const HTTPServerRequest & request) const
{
    if (!request.has("traceparent"))
        return nullptr;

    OpenTelemetry::TracingContext client_trace_context;
    const String traceparent = request.get("traceparent");
    String error;
    if (client_trace_context.parseTraceparentHeader(traceparent, error))
        client_trace_context.tracestate = request.get("tracestate", "");
    else
        LOG_DEBUG(log, "Failed to parse OpenTelemetry traceparent header '{}': {}", traceparent, error);

    auto thread_trace_context = std::make_unique<OpenTelemetry::TracingContextHolder>(
        "InterserverIOHTTPHandler", client_trace_context, server.context()->getOpenTelemetrySpanLog());
    thread_trace_context->root_span.kind = OpenTelemetry::SpanKind::SERVER;
    thread_trace_context->root_span.addAttribute(
        "clickhouse.uri", [&] { return maskSensitiveQueryParametersInURI(request.getURI()); });
    thread_trace_context->root_span.addAttribute("http.method", request.getMethod());
    return thread_trace_context;
}

void InterserverIOHTTPHandler::processQuery(
    InterserverIOEndpoint & endpoint, const String & principal, const HTMLForm & params,
    HTTPServerRequest & request, HTTPServerResponse & response, OutputPtr output)
{
    LOG_TRACE(log, "Request URI: {}", maskSensitiveQueryParametersInURI(request.getURI()));

    /// Locked for read while query processing
    std::shared_lock lock(endpoint.rwlock);
    if (endpoint.blocker.isCancelled())
        throw Exception(ErrorCodes::ABORTED, "Transferring part to replica was cancelled");

    if (params.get("compress") == "true")
    {
        CompressedWriteBuffer compressed_out(*output);
        endpoint.processQuery(principal, params, request.getStream(), compressed_out, response);
        compressed_out.finalize();
    }
    else
    {
        endpoint.processQuery(principal, params, request.getStream(), *output, response);
    }
    /// Make sure that request stream is not used after this function.
    chassert(request.getStream().use_count() == 2);
}


void InterserverIOHTTPHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event)
{
    DB::setThreadName(ThreadName::INTERSERVER_HANDLER);

    /// In order to work keep-alive.
    if (request.getVersion() == HTTPServerRequest::HTTP_1_1)
        response.setChunkedTransferEncoding(true);

    /// Spans the whole request, failures included. The trace context is installed on this thread
    /// while the holder exists. A dispatch that fails before its task starts (authentication, an
    /// exception in the endpoint) leaves this span as its only worker-side trace, so the failure
    /// and the HTTP status are recorded on it, the same as `HTTPHandler` does.
    OpenTelemetry::TracingContextHolderPtr thread_trace_context = startTracingContext(request);
    SCOPE_EXIT({
        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute("clickhouse.http_status", response.getStatus());
    });

    auto output = std::make_shared<WriteBufferFromHTTPServerResponse>(
        response, request.getMethod() == Poco::Net::HTTPRequest::HTTP_HEAD, write_event);

    try
    {
        HTMLForm params(server.context()->getSettingsRef(), request);
        const auto endpoint = server.context()->getInterserverIOHandler().tryGetEndpoint(params.get("endpoint", ""));
        const auto server_credentials = server.context()->getInterserverCredentials();
        String principal;
        try
        {
            if (endpoint)
                principal = endpoint->authenticate(request, server_credentials.get());
            else
                /// Authenticate before reporting a missing endpoint.
                InterserverCredentials::checkBasicAuthentication(request, server_credentials.get());
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::REQUIRED_PASSWORD)
                throw;

            LOG_WARNING(log, "Query processing failed request: '{}' authentication failed", maskSensitiveQueryParametersInURI(request.getURI()));
            if (thread_trace_context)
                thread_trace_context->root_span.addAttribute(ExecutionStatus(ErrorCodes::REQUIRED_PASSWORD, e.message()));
            output->cancelWithException(request, ErrorCodes::REQUIRED_PASSWORD, e.message(), nullptr);
            return;
        }
        if (!endpoint)
            throw Exception(ErrorCodes::NO_SUCH_INTERSERVER_IO_ENDPOINT, "No interserver IO endpoint named {}", params.get("endpoint"));

        processQuery(*endpoint, principal, params, request, response, output);
        output->finalize();
        LOG_DEBUG(log, "Done processing query");
    }
    catch (Exception & e)
    {
        /// Sending to remote server was cancelled due to server shutdown or drop table.
        bool is_real_error = e.code() != ErrorCodes::ABORTED;
        PreformattedMessage message = getCurrentExceptionMessageAndPattern(/* with_stacktrace */ is_real_error);
        if (is_real_error)
            LOG_ERROR(log, message);
        else
            LOG_INFO(log, message);

        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute(ExecutionStatus::fromCurrentException("", /* with_stacktrace */ false, /* with_version */ false));
        output->cancelWithException(request, getCurrentExceptionCode(), message.text, nullptr);
    }
    catch (...)
    {
        PreformattedMessage message = getCurrentExceptionMessageAndPattern(/* with_stacktrace */ false);
        LOG_ERROR(log, message);

        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute(ExecutionStatus::fromCurrentException("", /* with_stacktrace */ false, /* with_version */ false));
        output->cancelWithException(request, getCurrentExceptionCode(), message.text, nullptr);
    }
}


}
