#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Server/StatelessWorker/StatelessWorkerTaskSerialization.h>
#include <Interpreters/Context.h>
#include <Interpreters/QuerySchedulingGroup.h>
#include <Interpreters/InterserverCredentials.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <QueryPipeline/DistributedPlanExecutor.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/HTTPHeaderEntries.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Core/ProtocolDefines.h>
#include <base/types.h>
#include <fmt/format.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <Poco/URI.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

/// W3C `traceparent`/`tracestate` headers carrying the current trace context to the worker. Sent with the start request only
HTTPHeaderEntries getTraceContextHeaders()
{
    HTTPHeaderEntries headers;
    const auto & current_trace_context = OpenTelemetry::CurrentContext();
    if (current_trace_context.isTraceEnabled())
    {
        headers.emplace_back("traceparent", current_trace_context.composeTraceparentHeader());
        if (!current_trace_context.tracestate.empty())
            headers.emplace_back("tracestate", current_trace_context.tracestate);
    }
    return headers;
}

/// The interserver HTTP Basic credentials. Fills `creds` in place because `Poco::Net::HTTPBasicCredentials` is not copyable.
void fillInterserverCredentials(Poco::Net::HTTPBasicCredentials & creds, const ContextPtr & context)
{
    auto credentials = context->getInterserverCredentials();
    if (!credentials->getUser().empty())
    {
        creds.setUsername(credentials->getUser());
        creds.setPassword(String(credentials->getPassword()));
    }
}

/// Sends a request about the query `unique_query_id` with no body and returns the reply's body. Skips the query cancellation
/// check, since the teardown of a killed query sends `cancel_query` and `cleanup_query`.
String sendQueryOperation(const String & endpoint_uri, const String & operation, const String & unique_query_id, const String & token,
    UInt64 timeout_seconds, size_t max_tries, const ContextPtr & context, const Poco::URI::QueryParameters & extra_parameters = {})
{
    Poco::Net::HTTPBasicCredentials creds{};
    fillInterserverCredentials(creds, context);

    ConnectionTimeouts timeouts;
    timeouts.connection_timeout = Poco::Timespan(100 * 1000);
    timeouts.send_timeout = Poco::Timespan(timeout_seconds * 1000 * 1000);
    timeouts.receive_timeout = Poco::Timespan(timeout_seconds * 1000 * 1000);
    ReadSettings read_settings;
    read_settings.http_settings.max_tries = max_tries;
    read_settings.http_settings.retry_initial_backoff_ms = 200;
    read_settings.http_settings.retry_max_backoff_ms = 1000;

    Poco::URI uri(endpoint_uri);
    uri.addQueryParameter("operation", operation);
    uri.addQueryParameter("compress",  "false");
    uri.addQueryParameter("query_id",  unique_query_id);
    if (!token.empty())
        uri.addQueryParameter("token", token);
    for (const auto & [name, value] : extra_parameters)
        uri.addQueryParameter(name, value);

    auto in = BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
        .withTimeouts(timeouts)
        .withSettings(read_settings)
        .withDelayInit(false)
        .withoutQueryCancellationCheck()
        .create(creds);

    std::string reply;
    readStringUntilEOF(reply, *in);
    return reply;
}

}

String openQuery(const String & endpoint_uri, const String & unique_query_id, UInt64 lease_ms, const ContextPtr & context,
    const QuerySchedulingGroup * scheduling_group)
{
    Poco::URI::QueryParameters parameters{{"lease_ms", std::to_string(lease_ms)}};
    if (scheduling_group)
    {
        const auto & settings = scheduling_group->getSettings();
        parameters.emplace_back("sched_id", toString(scheduling_group->getId()));
        parameters.emplace_back("sched_workload", scheduling_group->getWorkload());
        parameters.emplace_back("sched_weight", fmt::format("{}", settings.weight));
        parameters.emplace_back("sched_weight_lowering_factor", fmt::format("{}", settings.weight_lowering_factor));
        parameters.emplace_back("sched_weight_lowering_age_seconds", fmt::format("{}", settings.weight_lowering_age_seconds));
        parameters.emplace_back("sched_weight_lowering_cpu_seconds", fmt::format("{}", settings.weight_lowering_cpu_seconds));
        parameters.emplace_back("sched_weight_lowering_io_bytes", fmt::format("{}", settings.weight_lowering_io_bytes));
        parameters.emplace_back("sched_priority", fmt::format("{}", settings.priority.value));
    }
    const String reply = sendQueryOperation(endpoint_uri, "open_query", unique_query_id, /*token=*/ "", /*timeout_seconds=*/ 10,
        /*max_tries=*/ 3, context, parameters);
    ReadBufferFromString in(reply);
    String token;
    readStringBinary(token, in);
    if (token.empty() || !in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected reply of {} to opening query {}", endpoint_uri, unique_query_id);
    return token;
}

void cancelQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context)
{
    sendQueryOperation(endpoint_uri, "cancel_query", unique_query_id, token, /*timeout_seconds=*/ 5, /*max_tries=*/ 3, context);
}

void cleanupQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context)
{
    sendQueryOperation(endpoint_uri, "cleanup_query", unique_query_id, token, /*timeout_seconds=*/ 5, /*max_tries=*/ 3, context);
}

void sendTaskBatch(const String & endpoint_uri, const String & unique_query_id, const String & token, const DistributedQueryTaskBatch & batch,
    const TaskCollectors & collectors, const ContextPtr & context)
{
    size_t task_count = 0;
    for (const auto & stage : batch.stages)
        task_count += stage.tasks.size();

    /// The dispatch request is the trace hop to the worker, so the worker's spans hang under it.
    const Poco::URI uri(endpoint_uri);
    OpenTelemetry::SpanHolder span(
        "StatelessWorkerClient::sendTaskBatch",
        OpenTelemetry::SpanKind::CLIENT,
        {
            {"clickhouse.distributed.query_id", unique_query_id},
            {"clickhouse.distributed.task_count", std::to_string(task_count)},
            {"clickhouse.distributed.stage_count", std::to_string(batch.stages.size())},
            {"clickhouse.initial_query_id", batch.initial_query_id},
            {"clickhouse.target_host", fmt::format("{}:{}", uri.getHost(), uri.getPort())},
        });

    try
    {
        Poco::Net::HTTPBasicCredentials creds{};
        fillInterserverCredentials(creds, context);

        ConnectionTimeouts timeouts;
        timeouts.connection_timeout = Poco::Timespan(100 * 1000);
        timeouts.send_timeout = Poco::Timespan(100 * 1000 * 1000);
        timeouts.receive_timeout = Poco::Timespan(100 * 1000 * 1000);
        ReadSettings read_settings;
        read_settings.http_settings.max_tries = 1;

        Poco::URI request_uri(endpoint_uri);
        request_uri.addQueryParameter("operation", "start_tasks");
        request_uri.addQueryParameter("compress",  "false");
        request_uri.addQueryParameter("query_id",  unique_query_id);
        request_uri.addQueryParameter("token",     token);
        if (collectors.any())
            request_uri.addQueryParameter("collect", collectors.toString());

        auto in = BuilderRWBufferFromHTTP(request_uri)
            .withConnectionGroup(HTTPConnectionGroupType::HTTP)
            .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
            .withTimeouts(timeouts)
            .withSettings(read_settings)
            .withHeaders(getTraceContextHeaders())
            .withOutCallback([&batch](WriteBuffer & out) { serializeTaskBatch(batch, out); })
            .withDelayInit(false)
            .create(creds);
        /// Read the rest of the body, otherwise the keep-alive connection is closed.
        in->ignoreAll();
    }
    catch (...)
    {
        span.addAttribute(std::current_exception());
        throw;
    }
}

DistributedQueryTaskStatuses getTaskStatuses(const String & endpoint_uri, const String & unique_query_id, const String & token,
    UInt64 wait_for_ms, UInt64 receive_timeout_ms, const Strings & acknowledged, const ContextPtr & context)
{
    Poco::Net::HTTPBasicCredentials creds{};
    fillInterserverCredentials(creds, context);

    ConnectionTimeouts timeouts;
    timeouts.connection_timeout = Poco::Timespan(100 * 1000);
    timeouts.send_timeout = Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(receive_timeout_ms) * 1000);
    timeouts.receive_timeout = Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(receive_timeout_ms) * 1000);
    ReadSettings read_settings;
    read_settings.http_settings.max_tries = 1;

    Poco::URI uri(endpoint_uri);
    uri.addQueryParameter("operation",   "get_statuses");
    uri.addQueryParameter("compress",    "false");
    uri.addQueryParameter("wait_for_ms", std::to_string(wait_for_ms));
    uri.addQueryParameter("query_id",    unique_query_id);
    uri.addQueryParameter("token",       token);

    auto in = BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
        .withTimeouts(timeouts)
        .withSettings(read_settings)
        .withOutCallback([&acknowledged](WriteBuffer & out) { writeTaskIds(acknowledged, out); })
        .withDelayInit(false)
        .withoutQueryCancellationCheck()
        .create(creds);

    DistributedQueryTaskStatuses result;
    result.read(*in);
    if (!in->eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected trailing data in a stateless worker statuses reply");
    return result;
}

String makeStatelessWorkerEndpointUri(const String & host, UInt16 port, const ContextPtr & context)
{
    const String default_endpoint = context->getConfigRef().getString("stateless_worker_server.endpoint", "localhost");
    const String endpoint = context->getConfigRef().getString("stateless_worker_client.endpoint", "stateless_worker/" + default_endpoint);
    Poco::URI uri;
    /// Match the interserver scheme so a server with interserver_https_port is not sent plaintext.
    uri.setScheme(context->getInterserverScheme());
    uri.setHost(host);
    uri.setPort(port);
    uri.addQueryParameter("endpoint", endpoint);
    return uri.toString();
}

}
