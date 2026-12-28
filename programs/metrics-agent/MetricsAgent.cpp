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
#include <Common/config_version.h>
#include <Common/logger_useful.h>
#include <Common/randomSeed.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/readFloatText.h>
#include <base/clickhouseGetEnv.h>
#include <base/getFQDNOrHostName.h>
#include <base/scope_guard.h>

#include <Poco/ConsoleChannel.h>
#include <Poco/DateTime.h>
#include <Poco/DateTimeParser.h>
#include <Poco/Exception.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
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

#include <zlib.h>
#include <zstd.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <climits>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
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
    extern const int ZLIB_DEFLATE_FAILED;
    extern const int ZSTD_ENCODER_FAILED;
}

}

namespace
{

using namespace DB;

constexpr const char * usage = R"(Usage: clickhouse-metrics-agent --url <URL> [options]
       clickhouse-metrics-agent --protocol otlp [--url <URL>] [options]

Collects system metrics (the same as `system.asynchronous_metrics` of ClickHouse) and sends them
to a ClickHouse server over HTTP(S) with asynchronous inserts, or to an OTLP/HTTP receiver. Values that are not
finite (NaN, infinity) are skipped.

Options:
    --url <URL>             HTTP(S) interface of the destination server, e.g. https://host:8443/
                            Additional query parameters (settings) in the URL are passed through.
                            With `--protocol otlp`: the OTLP/HTTP endpoint, e.g. http://collector:4318/v1/metrics
                            (the path `/v1/metrics` is used if the URL has no path or `/`), or from the
                            OTEL_EXPORTER_OTLP_[METRICS_]ENDPOINT environment variable.
    --protocol <name>       `clickhouse` (default): insert the rows into a table of a ClickHouse server.
                            `otlp`: send them as OpenTelemetry gauges over OTLP/HTTP with the JSON encoding.
    --user <name>           User name (default: `default`, or the CLICKHOUSE_USER environment variable).
    --password <password>   Password (default: the CLICKHOUSE_PASSWORD environment variable).
    --table <name>          Destination table (default: `system_metrics`).
    --hostname <name>       The `hostname` column, or the `host.name` resource attribute (default: FQDN of this host).
    --interval <seconds>    How often to collect the metrics (default: 1).
    --send-interval <sec>   How often to send the collected rows (default: 10).
    --exclude <prefix>      Do not send metrics with this name prefix; can be repeated
                            (default: `jemalloc.`, the allocator statistics of the agent itself; the given
                            prefixes replace the default).
    --max-pending-bytes <n> How much unsent data to keep while the server is unavailable (default: 64 MiB),
                            including the data being sent. Newer batches are dropped when it is full; a single
                            batch is kept even if it is larger.
    --max-request-bytes <n> With `--protocol otlp`: the maximum size of the JSON of a request, before compression
                            (default: 4 MiB, at most 1 GiB). More data is sent in several requests; a data point
                            that does not fit alone is dropped.
    --ca-file <path>        File with CA certificates for HTTPS (default: the system certificates).
    --log-level <level>     Logging level: `error`, `warning`, `information`, `debug`, `trace` (default: `information`).
    --print-schema          Print the `CREATE TABLE` query for the destination table and exit.
    --once                  Collect two samples, print them to stdout and exit (for debugging): the rows in TSV,
                            or the OTLP request in JSON with `--protocol otlp` (as one request, not split).
    --help                  Print this message.

With `--protocol clickhouse` (the default), the rows are:
`event_time DateTime, hostname String, metric String, key String, value Float64`.

If the server is unavailable, the rows are kept and sent again with the next batch. The delivery is at least once:
if the response to a successful insert is lost, the rows are inserted again. The table printed by --print-schema
uses `ReplacingMergeTree` that removes such duplicates in background merges; use `FINAL` for exact results.
A request is limited by its timeout, 30 seconds: the time left is checked between the network operations and limits
each of them, but a slow name resolution, or a server that reads or sends a few bytes at a time, can make it longer.
On stop, the pending rows are sent until the timeout after the stop; the rest is dropped.

With `--protocol otlp`:
- Every metric is a gauge with one data point per sample, described by the documentation of the metric. The values
  are those of `system.asynchronous_metrics`: current values, rates or deltas over the last interval, and a few
  totals (e.g. `OSUptime`, the `EDAC` error counts). The metrics of a process (e.g. `MemoryResident`) are about
  the agent itself. The key of a key-value metric is a data point attribute named by what the key means, e.g. `cpu`
  or `device`.
- The resource attributes are `service.name`, `host.name` and those of OTEL_RESOURCE_ATTRIBUTES; they must be
  valid UTF-8. Invalid UTF-8 in the collected names is replaced with U+FFFD, so two such names may become one.
- `--user`, `--password`, `--table` and `--print-schema` do not apply.
- The delivery is best effort and at least once. The data is kept in memory, within --max-pending-bytes, until it is
  sent, so it is lost if the agent stops; if a response is lost, the data is sent again. A retry also carries the rows
  collected meanwhile. A request that the receiver rejects (with an HTTP status other than 408, 429, 502, 503 and
  504, or with a response larger than 4 MiB) is dropped, as the OTLP specification requires. Other failures are
  retried with an exponential backoff (from 5 to 30 seconds, with jitter), or after the time given in `Retry-After`
  (at most 5 minutes).
- A request is limited by the timeout in the same way as with the ClickHouse protocol. On stop, the pending data is
  sent until the timeout after the stop, and not at all if the receiver asked to wait.
- These OpenTelemetry environment variables are read; the METRICS variant takes precedence over the generic one:
    OTEL_EXPORTER_OTLP_[METRICS_]ENDPOINT     the URL if --url is not given; `v1/metrics` is appended to the path
                                              of the generic variable, the METRICS variable is used as it is
    OTEL_EXPORTER_OTLP_[METRICS_]HEADERS      request headers: `name=value` pairs separated by commas, with
                                              percent-encoded values, e.g. `Authorization=Bearer%20<token>`
    OTEL_EXPORTER_OTLP_[METRICS_]COMPRESSION  `gzip` (default), `zstd` or `none`
    OTEL_EXPORTER_OTLP_[METRICS_]TIMEOUT      the timeout of a request, in milliseconds (default: 10000)
    OTEL_EXPORTER_OTLP_[METRICS_]CERTIFICATE  a file with CA certificates, if --ca-file is not given
    OTEL_SERVICE_NAME                         the `service.name` resource attribute (default: `clickhouse-metrics-agent`)
    OTEL_RESOURCE_ATTRIBUTES                  more resource attributes, in the same format as the headers
  OTEL_EXPORTER_OTLP_PROTOCOL is not read: the encoding is always `http/json`.
)";

enum class Protocol
{
    ClickHouse,
    OTLP,
};

enum class Compression
{
    None,
    Gzip,
    Zstd,
};

struct Options
{
    std::string url;
    Protocol protocol = Protocol::ClickHouse;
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
    Compression compression = Compression::Zstd;
    unsigned timeout_ms = 30000;

    /// For `Protocol::OTLP`.
    /// The URL comes from OTEL_EXPORTER_OTLP_METRICS_ENDPOINT and is used as it is, even with an empty path.
    bool url_is_exact = false;
    std::vector<std::pair<std::string, std::string>> otlp_headers;
    /// `service.name`, `host.name` and the attributes of OTEL_RESOURCE_ATTRIBUTES.
    std::vector<std::pair<std::string, std::string>> resource_attributes;
    size_t max_request_bytes = 4 << 20;
};

std::string getEnv(const char * name)
{
    const char * value = clickhouseGetEnv(name);
    return value ? value : "";
}

/// The value of an OpenTelemetry exporter variable: OTEL_EXPORTER_OTLP_METRICS_<suffix> takes precedence over
/// OTEL_EXPORTER_OTLP_<suffix>. Returns the name of the variable as well.
std::pair<std::string, std::string> getOTLPEnv(std::string_view suffix)
{
    std::string name = fmt::format("OTEL_EXPORTER_OTLP_METRICS_{}", suffix);
    std::string value = Poco::trim(getEnv(name.c_str()));
    if (value.empty())
    {
        name = fmt::format("OTEL_EXPORTER_OTLP_{}", suffix);
        value = Poco::trim(getEnv(name.c_str()));
    }
    return {std::move(name), std::move(value)};
}

/// Parses comma-separated `name=value` pairs with percent-encoded values, the format of OTEL_EXPORTER_OTLP_HEADERS
/// and OTEL_RESOURCE_ATTRIBUTES, as defined by the OpenTelemetry specification.
/// The values are never included in the errors: they may be secrets.
std::vector<std::pair<std::string, std::string>> parseKeyValueList(const std::string & variable, const std::string & str)
{
    std::vector<std::pair<std::string, std::string>> result;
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
        if (eq == std::string::npos || Poco::trim(pair.substr(0, eq)).empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: expected `name=value` pairs separated by commas", variable);
        std::string name = Poco::trim(pair.substr(0, eq));
        std::string value;
        try
        {
            Poco::URI::decode(Poco::trim(pair.substr(eq + 1)), value);
        }
        catch (const Poco::Exception &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: invalid percent-encoding in the value of `{}`", variable, name);
        }
        result.emplace_back(std::move(name), std::move(value));
    }
    return result;
}

/// The headers must be valid HTTP fields, and must not change how the request is framed or encoded.
void validateOTLPHeaders(const std::string & variable, const std::vector<std::pair<std::string, std::string>> & headers)
{
    static constexpr std::string_view token_punctuation = "!#$%&'*+-.^_`|~";
    static constexpr std::string_view reserved[] = {"host", "content-length", "content-type", "content-encoding",
        "transfer-encoding", "connection", "keep-alive", "proxy-connection", "te", "trailer", "upgrade", "expect",
        "accept-encoding"};

    std::vector<std::string> seen;
    for (size_t i = 0; i < headers.size(); ++i)
    {
        const auto & [name, value] = headers[i];
        for (char c : name)
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || token_punctuation.contains(c)))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: the name of header {} is not a valid HTTP field name", variable, i + 1);
        for (char c : value)
            if ((static_cast<unsigned char>(c) < 0x20 && c != '\t') || c == 0x7F)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: the value of header `{}` contains a control character", variable, name);

        std::string lower = Poco::toLower(name);
        if (std::find(std::begin(reserved), std::end(reserved), lower) != std::end(reserved))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: header `{}` is reserved", variable, name);
        if (std::find(seen.begin(), seen.end(), lower) != seen.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse {}: header `{}` is given more than once", variable, name);
        seen.push_back(std::move(lower));
    }
}

/// The length of the valid UTF-8 sequence of 2 to 4 bytes at the start of `s`, or 0 if there is none
/// (as defined by RFC 3629: no overlong forms, no surrogates, nothing above U+10FFFF).
size_t validUTF8SequenceLength(std::string_view s)
{
    auto byte = [&](size_t i) { return static_cast<UInt8>(s[i]); };
    auto continuation = [&](size_t i) { return i < s.size() && (byte(i) & 0xC0) == 0x80; };

    const UInt8 first = byte(0);
    if (first >= 0xC2 && first <= 0xDF)
        return continuation(1) ? 2 : 0;
    if (first >= 0xE0 && first <= 0xEF)
    {
        if (!continuation(1) || !continuation(2))
            return 0;
        if ((first == 0xE0 && byte(1) < 0xA0) || (first == 0xED && byte(1) > 0x9F))
            return 0;
        return 3;
    }
    if (first >= 0xF0 && first <= 0xF4)
    {
        if (!continuation(1) || !continuation(2) || !continuation(3))
            return 0;
        if ((first == 0xF0 && byte(1) < 0x90) || (first == 0xF4 && byte(1) > 0x8F))
            return 0;
        return 4;
    }
    return 0;
}

bool isValidUTF8(std::string_view s)
{
    size_t i = 0;
    while (i < s.size())
    {
        if (static_cast<UInt8>(s[i]) < 0x80)
            ++i;
        else if (size_t length = validUTF8SequenceLength(s.substr(i)))
            i += length;
        else
            return false;
    }
    return true;
}

/// Parses a URL. The error does not contain the URL, which may contain a secret.
Poco::URI parseURL(const std::string & url, bool enable_url_encoding)
{
    try
    {
        return Poco::URI(url, enable_url_encoding);
    }
    catch (const Poco::Exception &)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL is not valid");
    }
}

/// Reads the OpenTelemetry environment variables for `Protocol::OTLP`.
void parseOTLPEnvironment(Options & options, bool hostname_is_explicit)
{
    if (options.url.empty())
    {
        if (auto endpoint = Poco::trim(getEnv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")); !endpoint.empty())
        {
            options.url = endpoint;
            options.url_is_exact = true;
        }
        else if (auto base = Poco::trim(getEnv("OTEL_EXPORTER_OTLP_ENDPOINT")); !base.empty())
        {
            Poco::URI uri = parseURL(base, /* enable_url_encoding = */ false);
            std::string path = uri.getPath();
            if (!path.ends_with('/'))
                path += '/';
            uri.setPath(path + "v1/metrics");
            options.url = uri.toString();
            options.url_is_exact = true;
        }
    }

    if (auto [variable, headers] = getOTLPEnv("HEADERS"); !headers.empty())
    {
        options.otlp_headers = parseKeyValueList(variable, headers);
        validateOTLPHeaders(variable, options.otlp_headers);
    }

    auto [compression_variable, compression] = getOTLPEnv("COMPRESSION");
    if (compression.empty() || compression == "gzip")
        options.compression = Compression::Gzip;
    else if (compression == "zstd")
        options.compression = Compression::Zstd;
    else if (compression == "none")
        options.compression = Compression::None;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown compression '{}' in {}, expected `gzip`, `zstd` or `none`", compression, compression_variable);

    options.timeout_ms = 10000;
    if (auto [timeout_variable, timeout] = getOTLPEnv("TIMEOUT"); !timeout.empty())
    {
        unsigned value = 0;
        auto [ptr, ec] = std::from_chars(timeout.data(), timeout.data() + timeout.size(), value);
        if (ec != std::errc{} || ptr != timeout.data() + timeout.size() || value == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} must be a positive number of milliseconds, got '{}'", timeout_variable, timeout);
        options.timeout_ms = value;
    }

    if (options.ca_file.empty())
        options.ca_file = getOTLPEnv("CERTIFICATE").second;

    /// OTEL_SERVICE_NAME takes precedence over `service.name` in OTEL_RESOURCE_ATTRIBUTES, and an explicit --hostname
    /// over `host.name` there, as in the OpenTelemetry SDKs.
    auto attributes = parseKeyValueList("OTEL_RESOURCE_ATTRIBUTES", getEnv("OTEL_RESOURCE_ATTRIBUTES"));
    std::string service_name = Poco::trim(getEnv("OTEL_SERVICE_NAME"));
    const bool service_name_is_explicit = !service_name.empty();
    std::vector<std::pair<std::string, std::string>> other_attributes;
    for (auto & [name, value] : attributes)
    {
        if (name == "service.name")
        {
            if (!service_name_is_explicit && !value.empty())
                service_name = value;
            continue;
        }
        if (name == "host.name")
        {
            if (!hostname_is_explicit && !value.empty())
                options.hostname = value;
            continue;
        }
        /// The last value of an attribute wins.
        std::erase_if(other_attributes, [&](const auto & attribute) { return attribute.first == name; });
        other_attributes.emplace_back(std::move(name), std::move(value));
    }
    if (service_name.empty())
        service_name = "clickhouse-metrics-agent";

    options.resource_attributes.clear();
    options.resource_attributes.emplace_back("service.name", service_name);
    options.resource_attributes.emplace_back("host.name", options.hostname);
    for (auto & attribute : other_attributes)
        options.resource_attributes.push_back(std::move(attribute));

    /// The strings of OTLP are UTF-8. The names collected from the system are repaired when they are written, but a
    /// configured value is reported instead.
    for (const auto & [name, value] : options.resource_attributes)
    {
        if (!isValidUTF8(name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a resource attribute is not valid UTF-8");
        if (!isValidUTF8(value))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of the resource attribute `{}` is not valid UTF-8", name);
    }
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
    std::vector<std::string_view> otlp_only_options;
    for (int i = 1; i < argc; ++i)
    {
        std::string_view arg = argv[i];
        auto value = [&]() -> std::string
        {
            if (i + 1 >= argc)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} requires a value", arg);
            ++i;
            return argv[i];
        };
        auto positive = [&]<typename T>(T max) -> T
        {
            auto str = value();
            T res = 0;
            auto [ptr, ec] = std::from_chars(str.data(), str.data() + str.size(), res);
            if (ec != std::errc{} || ptr != str.data() + str.size() || res == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} requires a positive integer, got '{}'", arg, str);
            if (res > max)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} must be at most {}, got '{}'", arg, max, str);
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
            options.interval = positive(UINT_MAX);
        else if (arg == "--send-interval")
            options.send_interval = positive(UINT_MAX);
        else if (arg == "--exclude")
        {
            if (!user_excludes)
                options.exclude.clear();
            user_excludes = true;
            options.exclude.push_back(value());
        }
        else if (arg == "--max-pending-bytes")
            options.max_pending_bytes = positive(SIZE_MAX);
        else if (arg == "--max-request-bytes")
        {
            options.max_request_bytes = positive(size_t(1) << 30);
            otlp_only_options.push_back(arg);
        }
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

    const bool hostname_is_explicit = !options.hostname.empty();
    if (options.hostname.empty())
        options.hostname = getFQDNOrHostName();

    if (options.protocol == Protocol::OTLP)
    {
        if (!clickhouse_only_options.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} does not apply to --protocol otlp", clickhouse_only_options.front());
        parseOTLPEnvironment(options, hostname_is_explicit);
    }
    else if (!otlp_only_options.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Option {} applies only to --protocol otlp", otlp_only_options.front());

    if (options.url.empty() && !options.print_schema && !options.once)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The --url option is required. Run with --help to see the usage");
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


/// The documentation of the metrics, for the descriptions of the OTLP metrics.
/// Updated by the collecting thread and read by the sender.
class MetricDescriptions
{
public:
    void update(const AsynchronousMetricValues & values)
    {
        std::lock_guard lock(mutex);
        for (const auto & [name, value] : values)
            if (value.documentation && *value.documentation)
                descriptions.try_emplace(name, value.documentation);
    }

    std::string get(const std::string & name) const
    {
        std::lock_guard lock(mutex);
        auto it = descriptions.find(name);
        return it == descriptions.end() ? std::string{} : it->second;
    }

private:
    mutable std::mutex mutex;
    std::unordered_map<std::string, std::string> descriptions;
};


/// Appends the values as TSV rows in the form of `system.asynchronous_metric_log`.
/// For `Protocol::OTLP` the values are not rounded and the rows are `event_time, metric, key_label, key, value` instead:
/// they are converted to OTLP requests only when they are sent (see `rowsToOTLP`), so that `Sender` keeps, limits
/// and retries the pending data in the same way for both protocols.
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

    static const std::string empty;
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
            write_row(name, empty, empty, value.value);
    }
}


/// Writes a JSON string literal. The names come from the system (device names, sensor labels) and are
/// not guaranteed to be UTF-8, while JSON must be: invalid bytes are replaced with U+FFFD.
void writeJSONStringLiteral(std::string_view s, WriteBuffer & out)
{
    static constexpr char hex_digits[] = "0123456789abcdef";
    writeChar('"', out);
    size_t i = 0;
    while (i < s.size())
    {
        const auto byte = static_cast<UInt8>(s[i]);
        if (byte < 0x80)
        {
            if (byte == '"' || byte == '\\')
            {
                writeChar('\\', out);
                writeChar(s[i], out);
            }
            else if (byte < 0x20)
            {
                writeCString("\\u00", out);
                writeChar(hex_digits[byte >> 4], out);
                writeChar(hex_digits[byte & 0xF], out);
            }
            else
                writeChar(s[i], out);
            ++i;
        }
        else if (size_t length = validUTF8SequenceLength(s.substr(i)))
        {
            out.write(s.data() + i, length);
            i += length;
        }
        else
        {
            writeCString("\\ufffd", out);
            ++i;
        }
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

/// The beginning of every OTLP request, up to the list of the metrics: the resource and the scope.
std::string makeOTLPRequestHead(const Options & options)
{
    std::string head;
    WriteBufferFromString out(head);
    writeCString(R"({"resourceMetrics":[{"resource":{"attributes":[)", out);
    for (size_t i = 0; i < options.resource_attributes.size(); ++i)
    {
        if (i)
            writeChar(',', out);
        writeStringAttribute(options.resource_attributes[i].first, options.resource_attributes[i].second, out);
    }
    writeCString(R"(]},"scopeMetrics":[{"scope":{"name":"clickhouse-metrics-agent","version":)", out);
    writeJSONStringLiteral(VERSION_STRING, out);
    writeCString(R"(},"metrics":[)", out);
    out.finalize();
    return head;
}

constexpr std::string_view otlp_request_tail = "]}]}]}";

/// An OTLP/HTTP request in the JSON encoding (`ExportMetricsServiceRequest`) made from the rows of `formatRows`.
struct OTLPRequest
{
    std::string json;
    /// How many bytes of the rows it covers: always whole rows.
    size_t rows_bytes = 0;
    size_t points = 0;
    /// The rows that were skipped, because a single data point does not fit into the limit of a request.
    size_t skipped_points = 0;
};

/// Converts the rows written by `formatRows` for `Protocol::OTLP`, from the start of `rows`, to an OTLP request with
/// one resource, one gauge per metric and one data point per row. The key of a key-value metric becomes an attribute
/// named by its label (`cpu`, `device`, ...), as in the Prometheus endpoint of the server. It takes as many whole rows as
/// fit into `max_bytes` of JSON, so the rest is sent in other requests. A row that does not fit even alone is skipped.
OTLPRequest rowsToOTLP(std::string_view rows, const Options & options, const MetricDescriptions & descriptions, size_t max_bytes)
{
    struct Metric
    {
        /// The JSON of the metric up to its data points.
        std::string head;
        /// The JSON of the data points, separated by commas.
        std::string points;
    };
    /// Ordered, so that the output is deterministic.
    std::map<std::string, Metric> metrics;

    const std::string head = makeOTLPRequestHead(options);
    static constexpr std::string_view metric_tail = "]}}";
    size_t size = head.size() + otlp_request_tail.size();

    OTLPRequest request;
    ReadBufferFromString in(rows);
    std::string metric_name;
    std::string key_label;
    std::string key;
    std::string point;
    while (!in.eof())
    {
        Int64 time = 0;
        double value = 0;
        readIntText(time, in);
        assertChar('\t', in);
        readEscapedString(metric_name, in);
        assertChar('\t', in);
        readEscapedString(key_label, in);
        assertChar('\t', in);
        readEscapedString(key, in);
        assertChar('\t', in);
        readFloatTextPrecise(value, in);
        assertChar('\n', in);

        point.clear();
        {
            WriteBufferFromString out(point);
            /// 64-bit integers are strings in the JSON encoding of OTLP.
            writeCString(R"({"timeUnixNano":")", out);
            const UInt64 time_ns = static_cast<UInt64>(std::max<Int64>(time, 0)) * 1'000'000'000;
            writeIntText(time_ns, out);
            writeCString(R"(","asDouble":)", out);
            writeFloatText(value, out);
            if (!key_label.empty() || !key.empty())
            {
                writeCString(R"(,"attributes":[)", out);
                writeStringAttribute(key_label.empty() ? "key" : key_label, key, out);
                writeChar(']', out);
            }
            writeChar('}', out);
            out.finalize();
        }

        auto it = metrics.find(metric_name);
        std::string metric_head;
        size_t added = point.size();
        if (it == metrics.end())
        {
            WriteBufferFromString out(metric_head);
            writeCString(R"({"name":)", out);
            writeJSONStringLiteral(metric_name, out);
            if (auto description = descriptions.get(metric_name); !description.empty())
            {
                writeCString(R"(,"description":)", out);
                writeJSONStringLiteral(description, out);
            }
            writeCString(R"(,"gauge":{"dataPoints":[)", out);
            out.finalize();
            added += metric_head.size() + metric_tail.size() + (metrics.empty() ? 0 : 1);
        }
        else
            added += 1;

        if (size + added > max_bytes)
        {
            /// Leave the row for the next request. A row that does not fit even into an empty request is skipped alone,
            /// so that it is not counted again if the next request fails and is sent again.
            if (!request.points)
            {
                ++request.skipped_points;
                request.rows_bytes = in.count();
            }
            break;
        }

        if (it == metrics.end())
            it = metrics.emplace(metric_name, Metric{std::move(metric_head), {}}).first;
        else
            it->second.points += ',';
        it->second.points += point;
        size += added;
        ++request.points;
        request.rows_bytes = in.count();
    }

    /// Without data points, the request is still valid: `--once` prints it.
    request.json.reserve(size);
    request.json += head;
    bool first_metric = true;
    for (const auto & [name, metric] : metrics)
    {
        if (!first_metric)
            request.json += ',';
        first_metric = false;
        request.json += metric.head;
        request.json += metric.points;
        request.json += metric_tail;
    }
    request.json += otlp_request_tail;
    return request;
}


/// What an OTLP response (`ExportMetricsServiceResponse` in JSON) says.
struct OTLPResponse
{
    /// Whether the body is such a response. A body that is not JSON comes e.g. from a proxy that wants a login.
    bool valid = false;
    /// `partialSuccess`: the number of the rejected data points and the message.
    Int64 rejected = 0;
    std::string message;
};

OTLPResponse parseOTLPResponse(const std::string & body)
{
    OTLPResponse response;
    /// An empty body means no partial success, as an empty message in protobuf.
    if (body.find_first_not_of(" \t\r\n") == std::string::npos)
    {
        response.valid = true;
        return response;
    }
    try
    {
        Poco::JSON::Parser parser;
        /// The response is a few levels deep; this bounds the recursion of the parser.
        parser.setDepth(16);
        const auto object = parser.parse(body).extract<Poco::JSON::Object::Ptr>();
        /// `null` means the default value, as an absent field.
        if (object->has("partialSuccess") && !object->isNull("partialSuccess"))
        {
            const auto partial_success = object->getObject("partialSuccess");
            if (!partial_success)
                return response;
            if (partial_success->has("rejectedDataPoints") && !partial_success->isNull("rejectedDataPoints"))
            {
                /// An int64 is a string in the JSON encoding of protobuf, but an integer is accepted too.
                const auto rejected = partial_success->get("rejectedDataPoints");
                if (rejected.isBoolean() || !(rejected.isString() || rejected.isInteger()))
                    return response;
                response.rejected = rejected.convert<Int64>();
                if (response.rejected < 0)
                    return response;
            }
            if (partial_success->has("errorMessage") && !partial_success->isNull("errorMessage"))
            {
                const auto message = partial_success->get("errorMessage");
                if (!message.isString())
                    return response;
                response.message = message.extract<std::string>();
            }
        }
        response.valid = true;
    }
    catch (const Poco::Exception &)
    {
        response.valid = false;
    }
    return response;
}

/// A part of a response body that is safe to write to the log: bounded, without control characters.
constexpr size_t max_excerpt_size = 1024;

std::string excerpt(std::string_view body)
{
    std::string result(body.substr(0, max_excerpt_size));
    for (char & c : result)
        if (static_cast<unsigned char>(c) < 0x20 || c == 0x7F)
            c = ' ';
    if (body.size() > max_excerpt_size)
        result += "...";
    return result;
}

/// The delay that `Retry-After` asks for: a number of seconds or an HTTP date.
std::optional<std::chrono::milliseconds> parseRetryAfter(const std::string & value)
{
    std::string str = Poco::trim(value);
    UInt64 seconds = 0;
    auto [ptr, ec] = std::from_chars(str.data(), str.data() + str.size(), seconds);
    if (!str.empty() && ec == std::errc{} && ptr == str.data() + str.size())
        return std::chrono::seconds(std::min<UInt64>(seconds, 1'000'000));

    Poco::DateTime date;
    int time_zone = 0;
    if (Poco::DateTimeParser::tryParse(str, date, time_zone))
    {
        date.makeUTC(time_zone);
        return std::chrono::milliseconds(std::max<Int64>((date - Poco::DateTime()).totalMilliseconds(), 0));
    }
    return std::nullopt;
}

/// The statuses after which an OTLP request may be sent again, as defined by the OTLP specification.
/// Every other error status means that the request is rejected and must be dropped.
bool isRetryableOTLPStatus(int status)
{
    return status == 408 || status == 429 || status == 502 || status == 503 || status == 504;
}

size_t countRows(std::string_view rows)
{
    return std::count(rows.begin(), rows.end(), '\n');
}


/// The body of a response, up to a limit.
struct Response
{
    std::string body;
    /// The end of a body that is larger than the limit: the ClickHouse protocol reads it to the end.
    std::string tail;
    /// The ClickHouse protocol: the body contains the marker of an exception, anywhere.
    bool has_exception = false;
    /// Why the body could not be read to its end, e.g. the connection broke; empty if it was read.
    std::string error;
    /// The body is larger than the limit.
    bool too_large = false;
};

/// Sends the collected rows in a background thread, so that a slow or unavailable server does not delay the collection.
class Sender
{
public:
    Sender(const Options & options_, const MetricDescriptions & descriptions_)
        : options(options_)
        , descriptions(descriptions_)
        , log(getLogger("Sender"))
        /// The URL of an OTLP receiver is used as it is: `Poco::URI` would decode e.g. `%2F` in the path.
        , uri(parseURL(options.url, /* enable_url_encoding = */ options.protocol != Protocol::OTLP))
        , random(randomSeed())
    {
        /// Credentials go into the headers: `Poco::URI` would not send them.
        if (options.protocol == Protocol::OTLP && !uri.getUserInfo().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL must not contain credentials, use OTEL_EXPORTER_OTLP_HEADERS");
        if (uri.getScheme() != "http" && uri.getScheme() != "https")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL must start with http:// or https://, got the scheme '{}'", excerpt(uri.getScheme()));
        if (uri.getHost().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The URL must contain a host");
#if !USE_SSL
        if (uri.getScheme() == "https")
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "HTTPS is not supported: the agent is built without SSL");
#endif

        if (options.protocol == Protocol::OTLP)
        {
            /// The standard path of the OTLP/HTTP receivers for metrics, unless the URL comes from
            /// OTEL_EXPORTER_OTLP_METRICS_ENDPOINT, which is used as it is.
            if (uri.getPath().empty() || (uri.getPath() == "/" && !options.url_is_exact))
                uri.setPath(options.url_is_exact ? "/" : "/v1/metrics");

            /// The request without data points, and room for a few of them.
            const size_t min_request_bytes = makeOTLPRequestHead(options).size() + otlp_request_tail.size() + 1024;
            if (options.max_request_bytes < min_request_bytes)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "--max-request-bytes must be at least {} with these resource attributes", min_request_bytes);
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
            stop_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(options.timeout_ms);
        }
        cv.notify_all();
        thread.join();
    }

    /// Adds the rows to send. Rows that do not fit into the limit of the pending data are dropped. The limit includes
    /// the data being sent, which is kept if sending fails. A single batch is always accepted, even if it is larger.
    void push(std::string && rows)
    {
        {
            std::lock_guard lock(mutex);
            ++batches;
            const size_t kept = pending.size() + in_flight;
            if (kept && kept + rows.size() > options.max_pending_bytes)
                LOG_WARNING(log, "Dropping {} bytes of new metrics: {} bytes are already pending to be sent", rows.size(), kept);
            else if (pending.empty())
                pending = std::move(rows);
            else
                pending += rows;
        }
        cv.notify_all();
    }

private:
    /// The exponential backoff of OTLP, as the defaults of the exporters of the OpenTelemetry Collector.
    static constexpr auto initial_backoff = std::chrono::seconds(5);
    static constexpr auto max_backoff = std::chrono::seconds(30);
    /// The longest delay that `Retry-After` of a receiver may ask for.
    static constexpr auto max_retry_after = std::chrono::seconds(300);
    /// The longest response body that is read, as the OTLP specification recommends.
    static constexpr size_t max_response_bytes = 4 << 20;
    /// How much of the end of a longer response is kept, with the ClickHouse protocol.
    static constexpr size_t max_tail_bytes = 64 << 10;
    /// The ClickHouse server writes it before an exception that happens after the status `200` was sent.
    static constexpr std::string_view exception_marker = "__exception__";

    void run()
    {
        using std::chrono::steady_clock;
        const auto timeout = std::chrono::milliseconds(options.timeout_ms);
        std::string data;
        std::unique_lock lock(mutex);
        while (true)
        {
            /// Wait for data and, after a failure, for the next attempt. When stopping, the pending data gets one last
            /// attempt without waiting, unless the receiver asked to wait.
            while (!quit && (pending.empty() || !mayRetry()))
            {
                if (pending.empty() || options.protocol != Protocol::OTLP)
                    cv.wait(lock);
                else
                    cv.wait_until(lock, retry_at);
            }
            if (pending.empty())
                return;

            /// When stopping, the data is sent until `stop_at`.
            if (quit)
            {
                if (throttled && steady_clock::now() < retry_at)
                {
                    LOG_ERROR(log, "Dropping {} rows of metrics: the receiver asked to wait before sending them again", countRows(pending));
                    return;
                }
                if (steady_clock::now() >= stop_at)
                {
                    LOG_ERROR(log, "Dropping {} rows of metrics that could not be sent before stopping", countRows(pending));
                    return;
                }
            }

            data.swap(pending);
            in_flight = data.size();
            lock.unlock();

            /// The data is sent in one or more requests. The requests before a failed one are done (accepted or
            /// rejected for good), so only the rest is kept for the next attempt.
            size_t done = 0;
            bool failed = false;
            /// Some request got a final answer: accepted or rejected for good. Neither a retryable answer nor a data
            /// point skipped without a request counts.
            bool answered = false;
            std::optional<std::chrono::milliseconds> retry_after;
            while (done < data.size())
            {
                /// The deadline of the request is taken with the state, so that a stop is not missed.
                steady_clock::time_point deadline;
                {
                    std::lock_guard state_lock(mutex);
                    in_flight = data.size() - done;
                    const auto now = steady_clock::now();
                    deadline = now + timeout;
                    if (quit)
                    {
                        if (now >= stop_at)
                        {
                            failed = true;
                            break;
                        }
                        deadline = std::min(deadline, stop_at);
                    }
                }
                try
                {
                    done += sendRequest(std::string_view(data).substr(done), deadline, answered, retry_after);
                }
                catch (...)
                {
                    LOG_ERROR(log, "Cannot send metrics: {}", remoteText(getCurrentExceptionMessage(/* with_stacktrace = */ false)));
                    session = nullptr;
                    failed = true;
                    break;
                }
            }
            data.erase(0, done);

            lock.lock();
            in_flight = 0;
            if (failed && quit)
            {
                LOG_ERROR(log, "Dropping {} rows of metrics that could not be sent before stopping", countRows(data) + countRows(pending));
                return;
            }
            if (failed)
            {
                /// Keep the data for the next attempt, before the rows that arrived meanwhile. It fits into the limit
                /// of the pending data, because the limit includes the data being sent.
                try
                {
                    data += pending;
                    pending.swap(data);
                }
                catch (const std::bad_alloc &)
                {
                    LOG_ERROR(log, "Dropping {} rows of metrics: not enough memory to keep them for the next attempt", countRows(data));
                }
                /// The backoff starts again if some of the requests went through.
                failures = answered ? 1 : failures + 1;
                scheduleRetry(retry_after);
            }
            else
            {
                failures = 0;
                throttled = false;
                retry_at = {};
                retry_after_batch.reset();
                /// Release the memory taken by a backlog after an outage.
                if (data.capacity() > (1 << 20))
                    std::string{}.swap(data);
                if (compressed.capacity() > (1 << 20))
                    std::string{}.swap(compressed);
            }
            data.clear();
        }
    }

    /// Schedules the next attempt after a failure. The ClickHouse protocol retries with the next batch (also if it is
    /// dropped), as before. OTLP follows its specification: after the time in `Retry-After` if the receiver sent it,
    /// otherwise after an exponential backoff with jitter, so that many agents do not retry at the same time.
    /// Called with the mutex locked.
    void scheduleRetry(std::optional<std::chrono::milliseconds> retry_after)
    {
        using namespace std::chrono;
        if (options.protocol != Protocol::OTLP)
        {
            retry_after_batch = batches;
            return;
        }

        /// `Retry-After: 0` or a date in the past (e.g. the clock of the receiver is behind) would retry at once.
        throttled = retry_after && *retry_after > milliseconds::zero();
        milliseconds delay = initial_backoff;
        if (throttled)
        {
            delay = std::min<milliseconds>(*retry_after, max_retry_after);
        }
        else
        {
            for (unsigned i = 1; i < failures && delay < max_backoff; ++i)
                delay *= 2;
            delay = std::min<milliseconds>(delay, max_backoff);
            delay = milliseconds(std::uniform_int_distribution<Int64>(delay.count() / 2, delay.count())(random));
        }
        retry_at = steady_clock::now() + delay;
    }

    /// Whether the next attempt after a failure may be made. Called with the mutex locked.
    [[nodiscard]] bool mayRetry() const
    {
        if (options.protocol == Protocol::OTLP)
            return std::chrono::steady_clock::now() >= retry_at;
        return !retry_after_batch || batches != *retry_after_batch;
    }

    /// Sends the first request of the rows and returns how many bytes of the rows are done: sent, or rejected for good.
    /// Throws if the request can be sent again. `answered` is set if the server answered the request (data points that
    /// do not fit into a request are dropped without one). For OTLP, `retry_after` is set from the response.
    size_t sendRequest(std::string_view rows, std::chrono::steady_clock::time_point deadline, bool & answered,
        std::optional<std::chrono::milliseconds> & retry_after)
    {
        retry_after.reset();
        Poco::Net::HTTPResponse response;
        Stopwatch watch;

        if (options.protocol == Protocol::ClickHouse)
        {
            auto result = post(rows, "text/tab-separated-values", response, deadline);
            const int status = static_cast<int>(response.getStatus());
            /// The server may report an exception at the end of the body, so the insert is done only if all of it is read.
            if (!result.error.empty())
                throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "Cannot read the response of the server (HTTP {}): {}",
                    status, result.error);
            if (status != Poco::Net::HTTPResponse::HTTP_OK)
                throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                    "The server returned HTTP {} {}: {}", status, remoteText(response.getReason()), remoteText(result.body));
            /// The server may send the status `200` before the query is finished (e.g. with `send_progress_in_http_headers`),
            /// and then report an exception in the `X-ClickHouse-Exception-Code` header and the body.
            if (response.has("X-ClickHouse-Exception-Code") || result.has_exception)
            {
                /// The text of the exception follows the marker.
                std::string_view text = result.body;
                if (auto pos = result.tail.find(exception_marker); pos != std::string::npos)
                    text = std::string_view(result.tail).substr(pos);
                else if (pos = result.body.find(exception_marker); pos != std::string::npos)
                    text = std::string_view(result.body).substr(pos);
                throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER, "The server returned an exception (code {}): {}",
                    remoteText(response.get("X-ClickHouse-Exception-Code", "unknown")), remoteText(text));
            }
            answered = true;
            LOG_DEBUG(log, "Sent {} bytes in {:.3f} sec", rows.size(), watch.elapsedSeconds());
            return rows.size();
        }

        auto request = rowsToOTLP(rows, options, descriptions, options.max_request_bytes);
        if (request.skipped_points)
            LOG_ERROR(log, "Dropping {} data points: each of them alone is larger than --max-request-bytes", request.skipped_points);
        if (!request.points)
            return request.rows_bytes;

        auto result = post(request.json, "application/json", response, deadline);
        const int status = static_cast<int>(response.getStatus());
        const bool accepted = status >= 200 && status < 300;

        /// The OTLP specification requires that a response larger than the limit is discarded and not retried.
        if (result.too_large)
        {
            if (accepted)
                LOG_ERROR(log, "The receiver returned HTTP {} with a response larger than {} bytes: it is discarded, and it is "
                    "unknown whether the {} data points were accepted", status, max_response_bytes, request.points);
            else
                LOG_ERROR(log, "Dropping {} data points: the receiver returned HTTP {} with a response larger than {} bytes",
                    request.points, status, max_response_bytes);
            answered = true;
            return request.rows_bytes;
        }

        if (accepted)
        {
            /// A receiver may accept a request partially. Sending it again would not help: the response does not say
            /// which data points were rejected.
            if (!result.error.empty())
                LOG_WARNING(log, "The receiver returned HTTP {}, but the response cannot be read: {}", status, remoteText(result.error));
            else if (auto parsed = parseOTLPResponse(result.body); !parsed.valid || parsed.rejected > static_cast<Int64>(request.points))
                LOG_WARNING(log, "The receiver returned HTTP {} with an invalid OTLP response, the data points may be lost: {}",
                    status, remoteText(result.body));
            else if (parsed.rejected > 0 || !parsed.message.empty())
                LOG_WARNING(log, "The receiver rejected {} of {} data points: {}", parsed.rejected, request.points, remoteText(parsed.message));
            LOG_DEBUG(log, "Sent {} data points ({} bytes of JSON, {} compressed) in {:.3f} sec",
                request.points, request.json.size(), compressed_size, watch.elapsedSeconds());
            answered = true;
            return request.rows_bytes;
        }

        /// The status decides, even if the body could not be read.
        if (isRetryableOTLPStatus(status))
        {
            if (response.has("Retry-After"))
                retry_after = parseRetryAfter(response.get("Retry-After"));
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The receiver returned HTTP {} {}: {}", status, remoteText(response.getReason()), responseText(result));
        }

        LOG_ERROR(log, "Dropping {} data points: the receiver rejected them with HTTP {} {}: {}",
            request.points, status, remoteText(response.getReason()), responseText(result));
        answered = true;
        return request.rows_bytes;
    }

    /// The body of a response for the log, and why it is incomplete.
    [[nodiscard]] std::string responseText(const Response & response) const
    {
        if (response.error.empty())
            return remoteText(response.body);
        return fmt::format("{} (the rest of the response cannot be read: {})", remoteText(response.body), remoteText(response.error));
    }

    /// Text from the server, made safe for the log: the values of the configured headers and the password are hidden,
    /// as a server may echo a header, and the excerpt is bounded and without control characters.
    [[nodiscard]] std::string remoteText(std::string_view source) const
    {
        /// The bytes to hide are found in the whole original text, so that hiding one value does not break another,
        /// and a value is found also across the end of the excerpt.
        std::vector<bool> hide(source.size());
        auto find = [&](std::string_view secret)
        {
            if (secret.empty())
                return;
            for (size_t pos = source.find(secret); pos != std::string_view::npos; pos = source.find(secret, pos + 1))
                for (size_t i = pos; i < pos + secret.size(); ++i)
                    hide[i] = true;
        };
        for (const auto & [name, value] : options.otlp_headers)
        {
            find(value);
            /// E.g. the token of `Bearer <token>`.
            if (auto space = value.rfind(' '); space != std::string::npos)
                find(std::string_view(value).substr(space + 1));
        }
        find(options.password);

        /// Only the beginning is needed for the excerpt.
        std::string result;
        for (size_t i = 0; i < source.size() && result.size() <= max_excerpt_size; ++i)
        {
            if (!hide[i])
                result += source[i];
            else if (i == 0 || !hide[i - 1])
                result += "<hidden>";
        }
        return excerpt(result);
    }

    /// Sends a POST request with the payload and returns the response.
    Response post(std::string_view payload, const std::string & content_type, Poco::Net::HTTPResponse & response,
        std::chrono::steady_clock::time_point deadline)
    {
        std::string_view body = compress(payload);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, uri.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
        /// The `Host` header (with the port and the brackets of an IPv6 address) is set by the session.
        if (options.protocol == Protocol::OTLP)
        {
            for (const auto & [name, value] : options.otlp_headers)
                request.set(name, value);
        }
        else
        {
            request.set("X-ClickHouse-User", options.user);
            if (!options.password.empty())
                request.set("X-ClickHouse-Key", options.password);
        }
        request.setContentType(content_type);
        if (options.compression == Compression::Gzip)
            request.set("Content-Encoding", "gzip");
        else if (options.compression == Compression::Zstd)
            request.set("Content-Encoding", "zstd");
        request.setContentLength(static_cast<std::streamsize>(body.size()));

        /// A kept-alive connection may have been closed by the server since the last request. Then the request is sent
        /// once more over a new connection, if no response was received. A timeout is not retried: the server may be busy.
        const bool reused = session != nullptr;
        bool received = false;
        Response result;
        try
        {
            result = exchange(request, body, response, received, deadline);
        }
        catch (const Poco::TimeoutException &)
        {
            throw;
        }
        catch (const Poco::Exception & e)
        {
            if (!reused || received)
                throw;
            LOG_DEBUG(log, "Sending again over a new connection after an error on a kept-alive one: {}", remoteText(e.displayText()));
            session = nullptr;
            response.clear();
            result = exchange(request, body, response, received, deadline);
        }
        if (!response.getKeepAlive())
            session = nullptr;
        return result;
    }

    /// Sends the request and reads the response, up to `max_response_bytes` of its body. `received` is set once the
    /// headers of the response are received. The exchange ends by the deadline: each operation on the socket is limited
    /// by the time left, which is checked between them.
    Response exchange(Poco::Net::HTTPRequest & request, std::string_view body, Poco::Net::HTTPResponse & response, bool & received,
        std::chrono::steady_clock::time_point deadline)
    {
        const bool otlp = options.protocol == Protocol::OTLP;
        Response result;
        {
            auto & http = getSession();
            auto check_deadline = [&]
            {
                const auto left = std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now());
                if (left.count() <= 0)
                    throw Poco::TimeoutException("The request is not done within the timeout");
                http.setTimeout(Poco::Timespan(left.count()));
            };

            check_deadline();
            Poco::Net::HTTPRequestBodyWriter request_body(http, http.sendRequestHeaders(request));
            /// In parts, to check the deadline.
            static constexpr size_t part_size = 64 << 10;
            for (size_t pos = 0; pos < body.size(); pos += part_size)
            {
                check_deadline();
                request_body.write(body.data() + pos, std::min(part_size, body.size() - pos));
            }
            request_body.finish();

            check_deadline();
            const auto body_info = http.receiveResponseHeaders(response);
            Poco::Net::HTTPResponseBodyReader response_body(http, body_info);
            received = true;
            /// The OTLP specification requires to discard a response that is larger than the limit, so it is not read.
            if (otlp && body_info.encoding == Poco::Net::HTTPClientSession::BodyEncoding::ContentLength
                && body_info.content_length > max_response_bytes)
            {
                result.too_large = true;
            }
            else
            {
                /// The status is known now, so a failure to read the body is returned instead of thrown.
                try
                {
                    /// The end of the body read so far, to find the marker of an exception across the parts.
                    std::string last;
                    char buffer[8192];
                    /// The deadline is checked only before a read, so that a body that was read to its end is not
                    /// failed by it.
                    while (!response_body.complete())
                    {
                        check_deadline();
                        const size_t size = response_body.read(buffer, sizeof(buffer));
                        if (!size)
                            break;

                        if (!otlp && !result.has_exception)
                        {
                            last.append(buffer, size);
                            result.has_exception = last.contains(exception_marker);
                            last.erase(0, last.size() - std::min(last.size(), exception_marker.size() - 1));
                        }

                        if (!result.too_large && result.body.size() + size <= max_response_bytes)
                        {
                            result.body.append(buffer, size);
                        }
                        else if (otlp)
                        {
                            result.too_large = true;
                            break;
                        }
                        else
                        {
                            /// The ClickHouse server may report an exception at the end of the body, so the body is read
                            /// to its end, and its last part is kept for the message, starting with the end of `body`.
                            if (!result.too_large)
                                result.tail.assign(result.body, result.body.size() - std::min(result.body.size(), max_tail_bytes));
                            result.too_large = true;
                            result.tail.append(buffer, size);
                            if (result.tail.size() > max_tail_bytes)
                                result.tail.erase(0, result.tail.size() - max_tail_bytes);
                        }
                    }
                }
                catch (const Poco::Exception & e)
                {
                    /// E.g. a premature end of a chunked or fixed-length body.
                    result.error = e.displayText();
                }
            }
        }
        /// The rest of the body is not read, so the connection cannot be used again. The session is destroyed only
        /// after the reader and the writer, which refer to it.
        if ((otlp && result.too_large) || !result.error.empty())
            session = nullptr;
        return result;
    }

    /// Compresses the payload into `compressed`, unless the compression is `none`.
    std::string_view compress(std::string_view payload)
    {
        if (options.compression == Compression::None)
        {
            compressed_size = payload.size();
            return payload;
        }

        if (options.compression == Compression::Zstd)
        {
            compressed.resize(ZSTD_compressBound(payload.size()));
            size_t size = ZSTD_compress(compressed.data(), compressed.size(), payload.data(), payload.size(), /* compressionLevel = */ 3);
            if (ZSTD_isError(size))
                throw Exception(ErrorCodes::ZSTD_ENCODER_FAILED, "Cannot compress the metrics: {}", ZSTD_getErrorName(size));
            compressed.resize(size);
        }
        else
        {
            if (payload.size() > UINT_MAX)
                throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot compress {} bytes with gzip", payload.size());
            z_stream stream{};
            /// 15 + 16: the maximum window and the gzip format.
            if (deflateInit2(&stream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK)
                throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot initialize the gzip compression");
            SCOPE_EXIT({ deflateEnd(&stream); });
            const uLong bound = deflateBound(&stream, static_cast<uLong>(payload.size()));
            if (bound > UINT_MAX)
                throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot compress {} bytes with gzip", payload.size());
            compressed.resize(bound);
            stream.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(payload.data()));
            stream.avail_in = static_cast<uInt>(payload.size());
            stream.next_out = reinterpret_cast<Bytef *>(compressed.data());
            stream.avail_out = static_cast<uInt>(compressed.size());
            if (deflate(&stream, Z_FINISH) != Z_STREAM_END)
                throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot compress the metrics with gzip");
            compressed.resize(stream.total_out);
        }
        compressed_size = compressed.size();
        return compressed;
    }

    Poco::Net::HTTPClientSession & getSession()
    {
        if (session)
            return *session;

#if USE_SSL
        if (uri.getScheme() == "https")
        {
            /// Unlike `VERIFY_RELAXED`, `VERIFY_STRICT` checks the host name in the certificate for a loopback address too.
            Poco::Net::Context::Ptr context = new Poco::Net::Context(
                Poco::Net::Context::CLIENT_USE, options.ca_file, Poco::Net::Context::VERIFY_STRICT, 9, /* loadDefaultCAs = */ options.ca_file.empty());
            session = std::make_unique<Poco::Net::HTTPSClientSession>(uri.getHost(), uri.getPort(), context);
        }
        else
#endif
            session = std::make_unique<Poco::Net::HTTPClientSession>(uri.getHost(), uri.getPort());

        session->setTimeout(Poco::Timespan(options.timeout_ms / 1000, (options.timeout_ms % 1000) * 1000));
        session->setKeepAlive(true);
        return *session;
    }

    const Options & options;
    const MetricDescriptions & descriptions;
    LoggerPtr log;
    Poco::URI uri;
    std::unique_ptr<Poco::Net::HTTPClientSession> session;
    std::string compressed;
    size_t compressed_size = 0;
    std::mt19937_64 random;
    /// The state of the retries, used only by the thread.
    unsigned failures = 0;
    std::chrono::steady_clock::time_point retry_at;
    /// The receiver asked to wait until `retry_at`.
    bool throttled = false;
    /// The ClickHouse protocol: the next attempt waits for a batch after this number of batches.
    std::optional<UInt64> retry_after_batch;

    std::mutex mutex;
    std::condition_variable cv;
    std::string pending;
    /// The size of the data that is being sent.
    size_t in_flight = 0;
    /// The number of batches pushed, including the dropped ones.
    UInt64 batches = 0;
    bool quit = false;
    /// When stopping, the time until which the pending data is sent.
    std::chrono::steady_clock::time_point stop_at;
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

    /// A write to a connection that the server has closed must be an error, not a signal that terminates the agent.
    struct sigaction ignore_signal{};
    ignore_signal.sa_handler = SIG_IGN;
    if (sigaction(SIGPIPE, &ignore_signal, nullptr))
        ErrnoException::throwWithErrno(ErrorCodes::CANNOT_BLOCK_SIGNAL, errno, "Cannot ignore SIGPIPE");

    SignalThread signal_thread;

    AgentAsynchronousMetrics metrics(options.interval);
    MetricDescriptions descriptions;

    if (options.once)
    {
        /// The first update only remembers the counters to compute the deltas.
        auto now = std::chrono::system_clock::now();
        metrics.update(now);
        if (signal_thread.waitUntil(now + std::chrono::seconds(options.interval)))
            return 0;
        now = std::chrono::system_clock::now();
        metrics.update(now);
        std::string rows;
        auto values = metrics.getValues();
        {
            WriteBufferFromString out(rows);
            formatRows(out, values, std::chrono::system_clock::to_time_t(now), options);
        }
        if (options.protocol == Protocol::OTLP)
        {
            descriptions.update(values);
            std::cout << rowsToOTLP(rows, options, descriptions, SIZE_MAX).json << '\n';
        }
        else
            std::cout << rows;
        return 0;
    }

    Sender sender(options, descriptions);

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
            auto values = metrics.getValues();
            if (options.protocol == Protocol::OTLP)
                descriptions.update(values);
            WriteBufferFromString out(rows, AppendModeTag{});
            formatRows(out, values, std::chrono::system_clock::to_time_t(next_update), options);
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
