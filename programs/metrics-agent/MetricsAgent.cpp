/// A small standalone monitoring agent.
///
/// It collects the same system-wide metrics as `system.asynchronous_metrics` of the server (CPU, memory, disks,
/// network, cgroups, pressure stall information, sensors, ...) using `AsynchronousMetrics`, and sends them to
/// a remote ClickHouse server over HTTP(S) with asynchronous inserts, enriched with the host name.
/// The rows have the same shape as `system.asynchronous_metric_log`.
/// With `--protocol otlp` it sends them as OpenTelemetry gauges over OTLP/HTTP (JSON encoding) instead,
/// for example to an OpenTelemetry Collector.

#include <Common/AsynchronousMetrics.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/readFloatText.h>
#include <base/clickhouseGetEnv.h>
#include <base/getFQDNOrHostName.h>

#include <Poco/ConsoleChannel.h>
#include <Poco/Logger.h>
#include <Poco/Net/HTTPClientBody.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/String.h>
#include <Poco/URI.h>

#include "config.h"

#if USE_SSL
#    include <Poco/Net/Context.h>
#    include <Poco/Net/HTTPSClientSession.h>
#endif

#include <zstd.h>

#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_BLOCK_SIGNAL;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    extern const int SUPPORT_IS_DISABLED;
}

}

namespace
{

using namespace DB;

constexpr const char * usage = R"(Usage: clickhouse-metrics-agent --url <URL> [options]

Collects system metrics (the same as `system.asynchronous_metrics` of ClickHouse) and sends them
to a ClickHouse server over HTTP(S) with asynchronous inserts, or to an OTLP/HTTP receiver.

Options:
    --url <URL>             HTTP(S) interface of the destination server, e.g. https://host:8443/
                            Additional query parameters (settings) in the URL are passed through.
                            With `--protocol otlp`: the OTLP/HTTP endpoint, e.g. http://collector:4318/v1/metrics
                            (the path `/v1/metrics` is used if the URL has none).
    --protocol <name>       `clickhouse` (default): insert the rows into a table of a ClickHouse server.
                            `otlp`: send them as OpenTelemetry gauges over OTLP/HTTP with the JSON encoding.
    --user <name>           User name (default: `default`, or the CLICKHOUSE_USER environment variable).
    --password <password>   Password (default: the CLICKHOUSE_PASSWORD environment variable).
    --table <name>          Destination table (default: `system_metrics`).
    --hostname <name>       Value of the `hostname` column (default: FQDN of this host).
    --interval <seconds>    How often to collect the metrics (default: 1).
    --send-interval <sec>   How often to send the collected rows (default: 10).
    --exclude <prefix>      Do not send metrics with this name prefix; can be repeated
                            (default: `jemalloc.`, the allocator statistics of the agent itself).
    --max-pending-bytes <n> How much unsent data to keep while the server is unavailable (default: 64 MiB).
    --ca-file <path>        File with CA certificates for HTTPS (default: the system certificates).
    --log-level <level>     Logging level: `error`, `warning`, `information`, `debug`, `trace` (default: `information`).
    --print-schema          Print the `CREATE TABLE` query for the destination table and exit.
    --once                  Collect two samples, print the rows in TSV to stdout and exit (for debugging).
    --help                  Print this message.

The rows are: `event_time DateTime, hostname String, metric String, key String, value Float64`.

With `--protocol otlp`, every metric is a gauge with one data point per sample. The host name is the
`host.name` resource attribute, and the key of a key-value metric is an attribute named by what the key
means, e.g. `cpu` or `device`. `--user`, `--password`, `--table` and `--print-schema` do not apply. The standard
OpenTelemetry environment variables are read: OTEL_EXPORTER_OTLP_METRICS_HEADERS or OTEL_EXPORTER_OTLP_HEADERS
for the request headers (`name=value` pairs separated by commas, e.g. `Authorization=Bearer%20<token>`), and
OTEL_SERVICE_NAME for the `service.name` resource attribute (default: `clickhouse-metrics-agent`).

If the server is unavailable, the rows are kept and sent again with the next batch. The delivery is at least once:
if the response to a successful insert is lost, the rows are inserted again. The table printed by --print-schema
uses `ReplacingMergeTree` that removes such duplicates in background merges; use `FINAL` for exact results.
)";

enum class Protocol
{
    ClickHouse,
    OTLP,
};

struct Options
{
    std::string url;
    Protocol protocol = Protocol::ClickHouse;
    /// For `Protocol::OTLP`.
    std::vector<std::pair<std::string, std::string>> otlp_headers;
    std::string service_name;
    std::string user;
    std::string password;
    std::string table = "system_metrics";
    std::string hostname;
    unsigned interval = 1;
    unsigned send_interval = 10;
    std::vector<std::string> exclude{"jemalloc."};
    size_t max_pending_bytes = 64 << 20;
    std::string ca_file;
    std::string log_level = "information";
    bool print_schema = false;
    bool once = false;
};

std::string getEnv(const char * name)
{
    const char * value = clickhouseGetEnv(name);
    return value ? value : "";
}

/// Parses the value of OTEL_EXPORTER_OTLP_HEADERS: comma-separated `name=value` pairs with percent-encoded values,
/// as defined by the OpenTelemetry specification.
std::vector<std::pair<std::string, std::string>> parseOTLPHeaders(const std::string & variable, const std::string & str)
{
    std::vector<std::pair<std::string, std::string>> headers;
    size_t pos = 0;
    while (pos < str.size())
    {
        size_t end = str.find(',', pos);
        if (end == std::string::npos)
            end = str.size();
        std::string pair = Poco::trim(str.substr(pos, end - pos));
        pos = end + 1;
        if (pair.empty())
            continue;

        size_t eq = pair.find('=');
        if (eq == std::string::npos || eq == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: expected `name=value` pairs separated by commas", variable);
        std::string value;
        Poco::URI::decode(Poco::trim(pair.substr(eq + 1)), value);
        headers.emplace_back(Poco::trim(pair.substr(0, eq)), std::move(value));
    }
    return headers;
}

Options parseOptions(int argc, char ** argv)
{
    Options options;
    options.user = getEnv("CLICKHOUSE_USER");
    if (options.user.empty())
        options.user = "default";
    options.password = getEnv("CLICKHOUSE_PASSWORD");

    bool user_excludes = false;
    std::vector<std::string_view> clickhouse_only_options;
    for (int i = 1; i < argc; ++i)
    {
        std::string_view arg = argv[i];
        auto value = [&]() -> std::string
        {
            if (i + 1 >= argc)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} requires a value", arg);
            return argv[++i];
        };
        auto positive = [&]() -> unsigned
        {
            auto str = value();
            unsigned res = 0;
            auto [ptr, ec] = std::from_chars(str.data(), str.data() + str.size(), res);
            if (ec != std::errc{} || ptr != str.data() + str.size() || res == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} requires a positive integer, got '{}'", arg, str);
            return res;
        };

        if (arg == "--help" || arg == "-h")
        {
            std::cout << usage;
            std::exit(0); // NOLINT(concurrency-mt-unsafe)
        }
        else if (arg == "--url")
            options.url = value();
        else if (arg == "--protocol")
        {
            auto protocol = value();
            if (protocol == "clickhouse")
                options.protocol = Protocol::ClickHouse;
            else if (protocol == "otlp")
                options.protocol = Protocol::OTLP;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown protocol '{}', expected `clickhouse` or `otlp`", protocol);
        }
        else if (arg == "--user")
        {
            options.user = value();
            clickhouse_only_options.push_back(arg);
        }
        else if (arg == "--password")
        {
            options.password = value();
            clickhouse_only_options.push_back(arg);
        }
        else if (arg == "--table")
        {
            options.table = value();
            clickhouse_only_options.push_back(arg);
        }
        else if (arg == "--hostname")
            options.hostname = value();
        else if (arg == "--interval")
            options.interval = positive();
        else if (arg == "--send-interval")
            options.send_interval = positive();
        else if (arg == "--exclude")
        {
            if (!user_excludes)
                options.exclude.clear();
            user_excludes = true;
            options.exclude.push_back(value());
        }
        else if (arg == "--max-pending-bytes")
            options.max_pending_bytes = positive();
        else if (arg == "--ca-file")
            options.ca_file = value();
        else if (arg == "--log-level")
            options.log_level = value();
        else if (arg == "--print-schema")
        {
            options.print_schema = true;
            clickhouse_only_options.push_back(arg);
        }
        else if (arg == "--once")
            options.once = true;
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown option '{}'. Run with --help to see the usage", arg);
    }

    if (options.protocol == Protocol::OTLP)
    {
        if (!clickhouse_only_options.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} does not apply to --protocol otlp", clickhouse_only_options.front());

        /// The signal-specific variable takes precedence, as in the OpenTelemetry SDKs.
        if (auto headers = getEnv("OTEL_EXPORTER_OTLP_METRICS_HEADERS"); !headers.empty())
            options.otlp_headers = parseOTLPHeaders("OTEL_EXPORTER_OTLP_METRICS_HEADERS", headers);
        else
            options.otlp_headers = parseOTLPHeaders("OTEL_EXPORTER_OTLP_HEADERS", getEnv("OTEL_EXPORTER_OTLP_HEADERS"));

        options.service_name = getEnv("OTEL_SERVICE_NAME");
        if (options.service_name.empty())
            options.service_name = "clickhouse-metrics-agent";
    }

    if (options.url.empty() && !options.print_schema && !options.once)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The --url option is required. Run with --help to see the usage");
    if (options.hostname.empty())
        options.hostname = getFQDNOrHostName();
    return options;
}

/// The delivery is at least once: if the response to an insert is lost, the rows are sent again.
/// The sorting key identifies a sample, so `ReplacingMergeTree` removes such duplicates in merges.
std::string getSchema(const std::string & table)
{
    return fmt::format(R"(CREATE TABLE {}
(
    event_date Date MATERIALIZED toDate(event_time),
    event_time DateTime CODEC(Delta(4), Default),
    hostname LowCardinality(String),
    metric LowCardinality(String),
    key LowCardinality(String),
    value Float64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (hostname, metric, key, event_time);
)", table);
}


/// The metrics that `AsynchronousMetrics` collects by itself: everything except the server-specific ones.
class AgentAsynchronousMetrics final : public AsynchronousMetrics
{
public:
    explicit AgentAsynchronousMetrics(unsigned update_period_seconds)
        : AsynchronousMetrics(
            update_period_seconds,
            [] { return std::vector<ProtocolServerMetrics>{}; },
            /* update_jemalloc_epoch_ = */ true,
            /* update_rss_ = */ false,
            /* collect_psi_metrics = */ true)
    {
    }

    ~AgentAsynchronousMetrics() override { stop(); }

private:
    void updateImpl(TimePoint, TimePoint, bool, bool, AsynchronousMetricValues &) override { }
};


/// Appends the values as TSV rows in the form of `system.asynchronous_metric_log`.
/// For `Protocol::OTLP` the values are not rounded and the rows are `event_time, metric, key_label, key, value` instead: they are converted
/// to an OTLP request only when they are sent (see `rowsToOTLP`), so that `Sender` keeps, limits and retries
/// the pending data in the same way for both protocols.
void formatRows(
    WriteBuffer & out, const AsynchronousMetricValues & values, time_t event_time, const Options & options)
{
    /// Round the values to make them compress better, as the server does in `system.asynchronous_metric_log`.
    static constexpr double precision = 1000.0;

    auto write_row = [&](const std::string & metric, std::string_view key_label, const std::string & key, double value)
    {
        if (!std::isfinite(value))
            return;
        writeIntText(event_time, out);
        writeChar('\t', out);
        if (options.protocol == Protocol::OTLP)
        {
            writeEscapedString(metric, out);
            writeChar('\t', out);
            writeEscapedString(key_label, out);
        }
        else
        {
            writeEscapedString(options.hostname, out);
            writeChar('\t', out);
            writeEscapedString(metric, out);
        }
        writeChar('\t', out);
        writeEscapedString(key, out);
        writeChar('\t', out);
        /// An OTLP receiver stores the values as they are, so they are sent in full precision.
        if (options.protocol == Protocol::OTLP)
            writeFloatText(value, out);
        else
            writeFloatText(std::round(value * precision) / precision, out);
        writeChar('\n', out);
    };

    static const std::string empty_key;
    for (const auto & [name, value] : values)
    {
        bool excluded = false;
        for (const auto & prefix : options.exclude)
            excluded = excluded || name.starts_with(prefix);
        if (excluded)
            continue;

        if (value.isMap())
            for (const auto & [key, key_value] : value.key_values)
                write_row(name, value.key_label, key, key_value);
        else
            write_row(name, {}, empty_key, value.value);
    }
}


/// Writes a JSON string literal. The names, keys and the host name are ASCII in practice, but they are escaped anyway.
void writeJSONStringLiteral(std::string_view s, WriteBuffer & out)
{
    static constexpr char hex_digits[] = "0123456789abcdef";
    writeChar('"', out);
    for (char c : s)
    {
        auto byte = static_cast<unsigned char>(c);
        if (c == '"' || c == '\\')
        {
            writeChar('\\', out);
            writeChar(c, out);
        }
        else if (byte < 0x20)
        {
            writeCString("\\u00", out);
            writeChar(hex_digits[byte >> 4], out);
            writeChar(hex_digits[byte & 0xF], out);
        }
        else
            writeChar(c, out);
    }
    writeChar('"', out);
}

/// Writes an OTLP `KeyValue` with a string value.
void writeStringAttribute(std::string_view key, std::string_view value, WriteBuffer & out)
{
    writeCString(R"({"key":)", out);
    writeJSONStringLiteral(key, out);
    writeCString(R"(,"value":{"stringValue":)", out);
    writeJSONStringLiteral(value, out);
    writeCString("}}", out);
}

/// Converts the rows written by `formatRows` for `Protocol::OTLP` to an OTLP/HTTP request in the JSON encoding
/// (`ExportMetricsServiceRequest`): one resource with `service.name` and `host.name`, one gauge per metric,
/// and one data point per row. The key of a key-value metric becomes an attribute named by its label (`cpu`,
/// `device`, ...), as in the Prometheus endpoint of the server.
std::string rowsToOTLP(std::string_view rows, const Options & options)
{
    struct DataPoint
    {
        Int64 time = 0;
        std::string key_label;
        std::string key;
        double value = 0;
    };
    /// Ordered, so that the output is deterministic.
    std::map<std::string, std::vector<DataPoint>> metrics;

    ReadBufferFromString in(rows);
    std::string metric;
    while (!in.eof())
    {
        DataPoint point;
        readIntText(point.time, in);
        assertChar('\t', in);
        readEscapedString(metric, in);
        assertChar('\t', in);
        readEscapedString(point.key_label, in);
        assertChar('\t', in);
        readEscapedString(point.key, in);
        assertChar('\t', in);
        readFloatTextPrecise(point.value, in);
        assertChar('\n', in);
        metrics[metric].push_back(std::move(point));
    }

    std::string request;
    WriteBufferFromString out(request);
    writeCString(R"({"resourceMetrics":[{"resource":{"attributes":[)", out);
    writeStringAttribute("service.name", options.service_name, out);
    writeChar(',', out);
    writeStringAttribute("host.name", options.hostname, out);
    writeCString(R"(]},"scopeMetrics":[{"scope":{"name":"clickhouse-metrics-agent"},"metrics":[)", out);

    bool first_metric = true;
    for (const auto & [name, points] : metrics)
    {
        if (!first_metric)
            writeChar(',', out);
        first_metric = false;

        writeCString(R"({"name":)", out);
        writeJSONStringLiteral(name, out);
        writeCString(R"(,"gauge":{"dataPoints":[)", out);

        bool first_point = true;
        for (const auto & point : points)
        {
            if (!first_point)
                writeChar(',', out);
            first_point = false;

            /// 64-bit integers are strings in the JSON encoding of OTLP.
            writeCString(R"({"timeUnixNano":")", out);
            writeIntText(point.time, out);
            writeCString(R"(000000000","asDouble":)", out);
            writeFloatText(point.value, out);
            if (!point.key_label.empty())
            {
                writeCString(R"(,"attributes":[)", out);
                writeStringAttribute(point.key_label, point.key, out);
                writeChar(']', out);
            }
            writeChar('}', out);
        }
        writeCString("]}}", out);
    }

    writeCString("]}]}]}", out);
    out.finalize();
    return request;
}


/// Sends the collected rows in a background thread, so that a slow or unavailable server does not delay the collection.
class Sender
{
public:
    explicit Sender(const Options & options_)
        : options(options_), log(getLogger("Sender")), uri(options.url)
    {
        if (uri.getScheme() != "http" && uri.getScheme() != "https")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL must start with http:// or https://, got '{}'", options.url);
#if !USE_SSL
        if (uri.getScheme() == "https")
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "HTTPS is not supported: the agent is built without SSL");
#endif

        if (options.protocol == Protocol::OTLP)
        {
            /// The standard path of the OTLP/HTTP receivers for metrics.
            if (uri.getPath().empty() || uri.getPath() == "/")
                uri.setPath("/v1/metrics");
        }
        else
        {
            /// `Poco::URI` keeps an empty path for a URL like `https://host:8443`, and the request target
            /// would then start with `?`, while HTTP requires it to start with `/`.
            if (uri.getPath().empty())
                uri.setPath("/");

            /// Settings already present in the URL take precedence.
            auto params = uri.getQueryParameters();
            auto has_param = [&](const std::string & name)
            {
                for (const auto & [key, _] : params)
                    if (key == name)
                        return true;
                return false;
            };
            /// `Poco::URI::addQueryParameter` appends, and the server uses the first `query` parameter,
            /// so a `query` in the URL would silently override the destination table.
            if (has_param("query"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL must not contain the `query` parameter, use --table instead");
            uri.addQueryParameter("query", fmt::format("INSERT INTO {} (event_time, hostname, metric, key, value) FORMAT TabSeparated", options.table));
            if (!has_param("async_insert"))
                uri.addQueryParameter("async_insert", "1");
            if (!has_param("wait_for_async_insert"))
                uri.addQueryParameter("wait_for_async_insert", "1");
        }

        thread = std::thread([this] { run(); });
    }

    ~Sender()
    {
        {
            std::lock_guard lock(mutex);
            quit = true;
        }
        cv.notify_all();
        thread.join();
    }

    /// Adds the rows to send. Rows that do not fit into the limit of the pending data are dropped,
    /// unless nothing is pending: a single batch is always accepted, even if it is larger than the limit.
    void push(std::string && rows)
    {
        {
            std::lock_guard lock(mutex);
            /// Count dropped batches as well: a retry after a failed send waits for the next batch,
            /// and it must happen even when the pending data is at the limit.
            ++batches;
            if (!pending.empty() && pending.size() + rows.size() > options.max_pending_bytes)
                LOG_WARNING(log, "Dropping {} bytes of metrics: {} bytes are already pending to be sent", rows.size(), pending.size());
            else
                pending += rows;
        }
        cv.notify_all();
    }

private:
    void run()
    {
        std::string data;
        std::unique_lock lock(mutex);
        while (true)
        {
            cv.wait(lock, [&] { return quit || !pending.empty(); });
            if (pending.empty())
                return;

            data.swap(pending);
            pending.clear();
            bool stopping = quit;
            lock.unlock();

            /// The data is sent in one or more requests. The requests before a failed one were accepted,
            /// so only the rest is kept for the next attempt.
            size_t sent_bytes = 0;
            try
            {
                while (sent_bytes < data.size())
                {
                    std::string_view request_rows = getRequestRows(data, sent_bytes);
                    send(request_rows);
                    sent_bytes += request_rows.size();
                }
            }
            catch (...)
            {
                LOG_ERROR(log, "Cannot send metrics, will retry with the next batch: {}", getCurrentExceptionMessage(/* with_stacktrace = */ false));
                session = nullptr;
            }
            const bool sent = sent_bytes == data.size();
            data.erase(0, sent_bytes);

            lock.lock();
            if (!sent && !stopping)
            {
                /// Keep the data for the next attempt, before the rows that arrived meanwhile.
                if (data.size() + pending.size() <= options.max_pending_bytes)
                    pending.insert(0, data);
                else
                    LOG_WARNING(log, "Dropping {} bytes of metrics that could not be sent", data.size());
                /// Retry on the next batch (even if it was dropped) instead of in a tight loop.
                const UInt64 batches_before_retry = batches;
                cv.wait(lock, [&] { return quit || batches != batches_before_retry; });
            }
            if (stopping)
                return;
        }
    }

    /// The rows of the next request, starting at `offset` of the pending data. A ClickHouse server gets all of it
    /// in one insert. An OTLP request gets at most `max_otlp_request_rows_bytes` of whole rows, so that the backlog
    /// after an outage is sent in several requests instead of one that the receiver rejects for its size every time.
    std::string_view getRequestRows(const std::string & data, size_t offset) const
    {
        std::string_view rows = std::string_view(data).substr(offset);
        if (options.protocol != Protocol::OTLP || rows.size() <= max_otlp_request_rows_bytes)
            return rows;

        /// Every row ends with a newline. A row longer than the limit is sent alone.
        size_t end = rows.rfind('\n', max_otlp_request_rows_bytes - 1);
        if (end == std::string_view::npos)
            end = rows.find('\n');
        return rows.substr(0, end + 1);
    }

    Poco::Net::HTTPClientSession & getSession()
    {
        if (session)
            return *session;

#if USE_SSL
        if (uri.getScheme() == "https")
        {
            Poco::Net::Context::Ptr context = new Poco::Net::Context(
                Poco::Net::Context::CLIENT_USE, options.ca_file, Poco::Net::Context::VERIFY_RELAXED, 9, /* loadDefaultCAs = */ options.ca_file.empty());
            session = std::make_unique<Poco::Net::HTTPSClientSession>(uri.getHost(), uri.getPort(), context);
        }
        else
#endif
            session = std::make_unique<Poco::Net::HTTPClientSession>(uri.getHost(), uri.getPort());

        session->setTimeout(Poco::Timespan(30, 0));
        session->setKeepAlive(true);
        return *session;
    }

    void send(std::string_view data)
    {
        std::string otlp_request;
        if (options.protocol == Protocol::OTLP)
            otlp_request = rowsToOTLP(data, options);
        std::string_view payload = options.protocol == Protocol::OTLP ? std::string_view(otlp_request) : data;

        compressed.resize(ZSTD_compressBound(payload.size()));
        size_t compressed_size = ZSTD_compress(compressed.data(), compressed.size(), payload.data(), payload.size(), /* compressionLevel = */ 3);
        if (ZSTD_isError(compressed_size))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot compress the metrics: {}", ZSTD_getErrorName(compressed_size));
        compressed.resize(compressed_size);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, uri.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
        /// The `Host` header (with the port and the brackets of an IPv6 address) is set by the session.
        if (options.protocol == Protocol::OTLP)
        {
            for (const auto & [name, value] : options.otlp_headers)
                request.set(name, value);
            request.setContentType("application/json");
        }
        else
        {
            request.set("X-ClickHouse-User", options.user);
            if (!options.password.empty())
                request.set("X-ClickHouse-Key", options.password);
            request.setContentType("text/tab-separated-values");
        }
        request.set("Content-Encoding", "zstd");
        request.setContentLength(static_cast<std::streamsize>(compressed.size()));

        auto & http = getSession();
        Stopwatch watch;
        Poco::Net::HTTPRequestBodyWriter request_body(http, http.sendRequestHeaders(request));
        request_body.write(compressed.data(), compressed.size());
        request_body.finish();

        Poco::Net::HTTPResponse response;
        Poco::Net::HTTPResponseBodyReader response_body(http, http.receiveResponseHeaders(response));
        std::string body;
        /// A premature end of a chunked or fixed-length body is an exception of the reader.
        char buffer[8192];
        while (size_t size = response_body.read(buffer, sizeof(buffer)))
            body.append(buffer, size);

        if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The server returned HTTP {} {}: {}", static_cast<int>(response.getStatus()), response.getReason(), body);

        if (options.protocol == Protocol::OTLP)
        {
            /// A receiver may accept a request partially: the rejected points are reported in `partialSuccess`.
            /// Sending them again would not help, so it is only logged.
            if (body.contains("rejectedDataPoints"))
                LOG_WARNING(log, "The receiver rejected some data points: {}", body);
        }
        /// The server may send the status `200` before the query is finished (e.g. with `send_progress_in_http_headers`),
        /// and then report an exception in the `X-ClickHouse-Exception-Code` header and the body.
        else if (response.has("X-ClickHouse-Exception-Code") || body.contains("__exception__"))
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The server returned an exception (code {}): {}", response.get("X-ClickHouse-Exception-Code", "unknown"), body);

        LOG_DEBUG(log, "Sent {} bytes ({} compressed) in {:.3f} sec", payload.size(), compressed.size(), watch.elapsedSeconds());
    }

    /// The JSON of a row is 2-3 times longer than its TSV, so a request is a few MiB, well below the limit of 20 MiB
    /// of the decompressed body that the OpenTelemetry Collector has by default (`max_request_body_size`).
    static constexpr size_t max_otlp_request_rows_bytes = 2 << 20;

    const Options & options;
    LoggerPtr log;
    Poco::URI uri;
    std::unique_ptr<Poco::Net::HTTPClientSession> session;
    std::string compressed;

    std::mutex mutex;
    std::condition_variable cv;
    std::string pending;
    UInt64 batches = 0;
    bool quit = false;
    std::thread thread;
};


/// Termination signals are handled by a dedicated thread with `sigwait`, so that the main loop can be woken up
/// with a condition variable. The thread is joined in the destructor, so it never outlives the condition variable.
/// The object must be created before any other thread, so that all threads inherit the blocked signals.
class SignalThread
{
public:
    SignalThread()
    {
        sigemptyset(&signals);
        sigaddset(&signals, SIGINT);
        sigaddset(&signals, SIGTERM);
        int err = pthread_sigmask(SIG_BLOCK, &signals, nullptr);
        if (err)
            ErrnoException::throwWithErrno(ErrorCodes::CANNOT_BLOCK_SIGNAL, err, "Cannot block the termination signals");

        thread = std::thread([this]
        {
            int sig = 0;
            sigwait(&signals, &sig);
            {
                std::lock_guard lock(mutex);
                stop_requested = true;
            }
            cv.notify_all();
        });
    }

    ~SignalThread()
    {
        /// Wake up the thread if no signal was received. The signal is blocked, so it is consumed by `sigwait`
        /// and does not terminate the thread.
        /// If the thread has already received a signal and finished, it is not joined yet, so its id is still valid.
        pthread_kill(thread.native_handle(), SIGTERM); // NOLINT(bugprone-bad-signal-to-kill-thread,cert-pos44-c)
        thread.join();
    }

    /// Waits until the time point or a termination signal. Returns true if a termination signal was received.
    template <typename TimePoint>
    bool waitUntil(TimePoint time_point)
    {
        std::unique_lock lock(mutex);
        return cv.wait_until(lock, time_point, [this] { return stop_requested; });
    }

private:
    sigset_t signals{};
    std::mutex mutex;
    std::condition_variable cv;
    bool stop_requested = false;
    std::thread thread;
};

int run(int argc, char ** argv)
{
    Options options = parseOptions(argc, argv);

    if (options.print_schema)
    {
        std::cout << getSchema(options.table);
        return 0;
    }

    Poco::Logger::root().setChannel(new Poco::ConsoleChannel);
    Poco::Logger::root().setLevel(options.log_level);
    auto log = getLogger("MetricsAgent");

    SignalThread signal_thread;

    AgentAsynchronousMetrics metrics(options.interval);

    if (options.once)
    {
        /// The first update only remembers the counters to compute the deltas.
        auto now = std::chrono::system_clock::now();
        metrics.update(now);
        signal_thread.waitUntil(now + std::chrono::seconds(options.interval));
        now = std::chrono::system_clock::now();
        metrics.update(now);
        std::string rows;
        {
            WriteBufferFromString out(rows);
            formatRows(out, metrics.getValues(), std::chrono::system_clock::to_time_t(now), options);
        }
        if (options.protocol == Protocol::OTLP)
            std::cout << rowsToOTLP(rows, options) << '\n';
        else
            std::cout << rows;
        return 0;
    }

    Sender sender(options);

    if (options.protocol == Protocol::OTLP)
        LOG_INFO(log, "Sending metrics of host {} over OTLP every {} sec, collected every {} sec",
            options.hostname, options.send_interval, options.interval);
    else
        LOG_INFO(log, "Sending metrics of host {} to table {} every {} sec, collected every {} sec",
            options.hostname, options.table, options.send_interval, options.interval);

    const auto interval = std::chrono::seconds(options.interval);
    const auto send_interval = std::chrono::seconds(options.send_interval);

    std::string rows;
    auto batch_start = std::chrono::system_clock::now();
    /// Align the updates to the interval, as the server does.
    auto next_update = std::chrono::time_point_cast<std::chrono::seconds>(batch_start) + interval;

    while (true)
    {
        if (signal_thread.waitUntil(next_update))
            break;

        metrics.update(next_update);
        {
            WriteBufferFromString out(rows, AppendModeTag{});
            formatRows(out, metrics.getValues(), std::chrono::system_clock::to_time_t(next_update), options);
        }

        /// Send earlier if the batch reaches the limit of the pending data, otherwise it would be dropped as a whole.
        if (next_update - batch_start >= send_interval || rows.size() >= options.max_pending_bytes)
        {
            sender.push(std::move(rows));
            rows.clear();
            batch_start = next_update;
        }

        next_update += interval;
        /// If the process was suspended or the update took too long, skip the missed updates.
        auto now = std::chrono::system_clock::now();
        if (next_update < now)
            next_update = std::chrono::time_point_cast<std::chrono::seconds>(now) + interval;
    }

    LOG_INFO(log, "Stopping");
    if (!rows.empty())
        sender.push(std::move(rows));
    return 0;
}

}


int main(int argc, char ** argv)
{
    try
    {
        return run(argc, argv);
    }
    catch (...)
    {
        std::cerr << DB::getCurrentExceptionMessage(false) << "\n";
        return 1;
    }
}
