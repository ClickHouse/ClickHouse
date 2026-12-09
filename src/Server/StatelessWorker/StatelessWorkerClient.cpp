#include <Server/StatelessWorker/StatelessWorkerClient.h>
#include <Server/StatelessWorker/StatelessWorkerTaskSerialization.h>
#include <Interpreters/Context.h>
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

/// Sends `start_tasks` of the query open under `token`; the body is written by `task_serializer` while it is sent.
String doSendTask(const String & endpoint_uri, const String & unique_query_id, const String & token,
    std::function<void(WriteBuffer&)> task_serializer, const String & unique_temp_file_path, const TaskCollectors & collectors, const ContextPtr & context)
{
    Poco::Net::HTTPBasicCredentials creds{};
    fillInterserverCredentials(creds, context);

    ConnectionTimeouts timeouts;
    timeouts.connection_timeout = Poco::Timespan(100 * 1000);
    timeouts.send_timeout = Poco::Timespan(100 * 1000 * 1000);
    timeouts.receive_timeout = Poco::Timespan(100 * 1000 * 1000);
    ReadSettings read_settings;
    /// Not safe to retry: worker would schedule a duplicate task.
    read_settings.http_settings.max_tries = 1;
    read_settings.http_settings.retry_initial_backoff_ms = 500;
    read_settings.http_settings.retry_max_backoff_ms = 1000;

    Poco::URI uri(endpoint_uri);
    uri.addQueryParameter("operation",   "start_tasks");
    uri.addQueryParameter("compress",    "false");
    uri.addQueryParameter("query_id",    unique_query_id);
    uri.addQueryParameter("token",       token);
    uri.addQueryParameter("temp_path",   unique_temp_file_path);
    /// Absent when nothing is collected, so an older worker sees the request it has always seen.
    if (collectors.any())
        uri.addQueryParameter("collect", collectors.toString());

    auto write_body_callback = [&task_serializer] (WriteBuffer & out)
    {
        task_serializer(out);
    };

    auto in = BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
        .withTimeouts(timeouts)
        .withSettings(read_settings)
        .withHeaders(getTraceContextHeaders())
        .withOutCallback(write_body_callback)
        .withDelayInit(false)
        .create(creds);

    std::string s;
    readStringUntilEOF(s, *in);

    return s;
}

/// Sends a request about the query `unique_query_id` with no body and returns the reply's body. It can belong to the teardown
/// of a query that is already killed, so it skips the query cancellation check.
String sendQueryOperation(const String & endpoint_uri, const String & operation, const String & unique_query_id, const String & token,
    UInt64 timeout_seconds, size_t max_tries, const ContextPtr & context)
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

OpenedQuery openQuery(const String & endpoint_uri, const String & unique_query_id, const ContextPtr & context)
{
    const String reply = sendQueryOperation(endpoint_uri, "open_query", unique_query_id, /*token=*/ "", /*timeout_seconds=*/ 10, /*max_tries=*/ 3, context);
    ReadBufferFromString in(reply);
    OpenedQuery opened;
    readStringBinary(opened.token, in);
    readVarUInt(opened.lease_ms, in);
    if (opened.token.empty() || !in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected reply of {} to opening query {}", endpoint_uri, unique_query_id);
    return opened;
}

void cancelQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context)
{
    sendQueryOperation(endpoint_uri, "cancel_query", unique_query_id, token, /*timeout_seconds=*/ 5, /*max_tries=*/ 3, context);
}

void cleanupQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context)
{
    sendQueryOperation(endpoint_uri, "cleanup_query", unique_query_id, token, /*timeout_seconds=*/ 5, /*max_tries=*/ 3, context);
}

bool renewQuery(const String & endpoint_uri, const String & unique_query_id, const String & token, const ContextPtr & context)
{
    return sendQueryOperation(endpoint_uri, "renew_query", unique_query_id, token, /*timeout_seconds=*/ 5, /*max_tries=*/ 1, context) == "Renewed";
}

String sendTaskBatch(const String & endpoint_uri, const String & unique_query_id, const String & token, const DistributedQueryTaskBatch & batch,
    const String & unique_temp_file_path, const TaskCollectors & collectors, const ContextPtr & context)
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

    /// By reference: `doSendTask` writes the body before it returns.
    auto batch_serializer = [&] (WriteBuffer & buf)
    {
        serializeTaskBatch(batch, buf);
    };

    try
    {
        return doSendTask(endpoint_uri, unique_query_id, token, batch_serializer, unique_temp_file_path, collectors, context);
    }
    catch (...)
    {
        span.addAttribute(std::current_exception());
        throw;
    }
}

/// Get task status by its id.
/// If wait_for_ms is set, the function will wait for the task to finish for the specified amount of time.
DistributedQueryTaskStatus getTaskStatus(const String & endpoint_uri, const String & task_id, UInt32 wait_for_ms, const ContextPtr & context,
    bool for_cleanup, const String & unique_query_id, const String & token)
{
    Poco::Net::HTTPBasicCredentials creds{};
    fillInterserverCredentials(creds, context);

    ConnectionTimeouts timeouts;
    timeouts.connection_timeout = Poco::Timespan(100 * 1000);
    ReadSettings read_settings;
    if (for_cleanup)
    {
        /// Bound a best-effort cleanup poll: the receive timeout only needs to cover the worker's
        /// server-side wait plus a small network margin, and a failed poll must not retry.
        timeouts.send_timeout = Poco::Timespan(2 * 1000 * 1000);
        timeouts.receive_timeout = Poco::Timespan((wait_for_ms + 2000) * 1000);
        read_settings.http_settings.max_tries = 1;
    }
    else
    {
        timeouts.send_timeout = Poco::Timespan(100 * 1000 * 1000);
        timeouts.receive_timeout = Poco::Timespan(100 * 1000 * 1000);
        /// Retrying is fine: a retry can lose drained log lines, which is accepted.
        read_settings.http_settings.max_tries = 3;
        read_settings.http_settings.retry_initial_backoff_ms = 200;
        read_settings.http_settings.retry_max_backoff_ms = 1000;
    }

    Poco::URI uri(endpoint_uri);
    uri.addQueryParameter("operation",   "get_status");
    uri.addQueryParameter("compress",    "false");
    uri.addQueryParameter("task_id",     task_id);
    uri.addQueryParameter("wait_for_ms", std::to_string(wait_for_ms));
    uri.addQueryParameter("query_id",    unique_query_id);
    uri.addQueryParameter("token",       token);

    auto builder = BuilderRWBufferFromHTTP(uri);
    builder.withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withMethod(Poco::Net::HTTPRequest::HTTP_GET)
        .withTimeouts(timeouts)
        .withSettings(read_settings)
        .withDelayInit(false);
    /// A cleanup poll belongs to the teardown of a query that can already be killed.
    if (for_cleanup)
        builder.withoutQueryCancellationCheck();
    auto in = builder.create(creds);

    DistributedQueryTaskStatus result;
    result.read(*in, DBMS_MIN_PROTOCOL_VERSION_WITH_SERVER_QUERY_TIME_IN_PROGRESS);
    /// Nothing may follow the end tag.
    if (!in->eof())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unexpected trailing data in stateless worker task status response for task {}", task_id);

    return result;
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

void forgetTask(const String & endpoint_uri, const String & task_id, const ContextPtr & context)
{
    Poco::Net::HTTPBasicCredentials creds{};
    fillInterserverCredentials(creds, context);

    ConnectionTimeouts timeouts;
    timeouts.connection_timeout = Poco::Timespan(100 * 1000);
    timeouts.send_timeout = Poco::Timespan(100 * 1000 * 1000);
    timeouts.receive_timeout = Poco::Timespan(100 * 1000 * 1000);
    ReadSettings read_settings;
    /// Safe to retry: idempotent.
    read_settings.http_settings.max_tries = 3;
    read_settings.http_settings.retry_initial_backoff_ms = 200;
    read_settings.http_settings.retry_max_backoff_ms = 1000;

    Poco::URI uri(endpoint_uri);
    uri.addQueryParameter("operation",   "forget");
    uri.addQueryParameter("compress",    "false");
    uri.addQueryParameter("task_id",     task_id);

    auto in = BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
        .withTimeouts(timeouts)
        .withSettings(read_settings)
        .withDelayInit(false)
        .withoutQueryCancellationCheck()
        .create(creds);

    std::string s;
    readStringUntilEOF(s, *in);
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
