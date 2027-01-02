#include <Common/OpenTelemetrySpanExporter.h>

#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ThreadPool.h>
#include <Common/config_version.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>
#include <Core/UUID.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/getFQDNOrHostName.h>
#include <fmt/format.h>

#include <Poco/Net/HTTPResponse.h>
#include <Poco/String.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <algorithm>
#include <cmath>
#include <string_view>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// The default limit of the exporters of the OpenTelemetry Collector.
constexpr size_t max_request_bytes = 4 << 20;
constexpr size_t max_queue_bytes = 64 << 20;
constexpr std::chrono::milliseconds min_retry_delay = std::chrono::seconds(5);
constexpr std::chrono::milliseconds max_retry_delay = std::chrono::seconds(30);
constexpr std::chrono::milliseconds max_retry_after = std::chrono::minutes(5);
constexpr size_t max_excerpt_size = 1024;

constexpr char hex_digits[] = "0123456789abcdef";

/// 16 lower-case hex digits, as in `traceparent`.
void writeHexUInt64(UInt64 x, WriteBuffer & out)
{
    char digits[16];
    for (size_t i = 16; i > 0; --i)
    {
        digits[i - 1] = hex_digits[x & 0xF];
        x >>= 4;
    }
    out.write(digits, sizeof(digits));
}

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

/// An invalid byte becomes U+FFFD: a query text may contain any bytes.
void writeJSONStringLiteral(std::string_view s, WriteBuffer & out)
{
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

void writeStringAttribute(std::string_view key, std::string_view value, WriteBuffer & out)
{
    writeCString(R"({"key":)", out);
    writeJSONStringLiteral(key, out);
    writeCString(R"(,"value":{"stringValue":)", out);
    writeJSONStringLiteral(value, out);
    writeCString("}}", out);
}

/// The resource and the scope, up to the spans of the request.
String makeRequestHead()
{
    String head;
    WriteBufferFromString out(head);
    writeCString(R"({"resourceSpans":[{"resource":{"attributes":[)", out);
    writeStringAttribute("service.name", "clickhouse-server", out);
    writeChar(',', out);
    writeStringAttribute("service.version", VERSION_STRING, out);
    writeChar(',', out);
    writeStringAttribute("host.name", getFQDNOrHostName(), out);
    writeCString(R"(]},"scopeSpans":[{"scope":{"name":"clickhouse-server","version":)", out);
    writeJSONStringLiteral(VERSION_STRING, out);
    writeCString(R"(},"spans":[)", out);
    out.finalize();
    return head;
}

/// OTLP numbers the kinds from unspecified = 0.
Int32 otlpSpanKind(OpenTelemetry::SpanKind kind)
{
    return static_cast<Int32>(kind) + 1;
}

void writeAttribute(const OpenTelemetry::SpanAttribute & attribute, WriteBuffer & out)
{
    writeCString(R"({"key":)", out);
    writeJSONStringLiteral(attribute.getKey(), out);
    writeCString(R"(,"value":)", out);

    attribute.visitValue([&](const auto & value)
    {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_same_v<T, bool>)
        {
            writeCString(value ? R"({"boolValue":true})" : R"({"boolValue":false})", out);
        }
        else if constexpr (std::is_same_v<T, String>)
        {
            writeCString(R"({"stringValue":)", out);
            writeJSONStringLiteral(value, out);
            writeChar('}', out);
        }
        else if constexpr (std::is_same_v<T, double>)
        {
            /// This encoding has NaN and infinities as strings.
            if (std::isfinite(value))
            {
                writeCString(R"({"doubleValue":)", out);
                writeFloatText(value, out);
            }
            else
            {
                writeCString(R"({"doubleValue":")", out);
                writeCString(std::isnan(value) ? "NaN" : value > 0 ? "Infinity" : "-Infinity", out);
                writeChar('"', out);
            }
            writeChar('}', out);
        }
        else
        {
            /// An int64 is a string; a `UInt64` above `INT64_MAX` does not fit.
            if constexpr (std::is_same_v<T, UInt64>)
            {
                if (value > static_cast<UInt64>(INT64_MAX))
                {
                    writeCString(R"({"stringValue":")", out);
                    writeIntText(value, out);
                    writeCString("\"}", out);
                    return;
                }
            }
            writeCString(R"({"intValue":")", out);
            writeIntText(value, out);
            writeCString("\"}", out);
        }
    });
    writeChar('}', out);
}

/// Bounded and without control characters, for the log.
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

/// The value of `key` in a flat JSON object, without quotes.
std::string_view jsonValueOf(std::string_view body, std::string_view key)
{
    const auto pos = body.find(key);
    if (pos == std::string_view::npos)
        return {};

    auto rest = body.substr(pos + key.size());
    const auto colon = rest.find(':');
    if (colon == std::string_view::npos)
        return {};

    rest = rest.substr(colon + 1);
    const auto skip = rest.find_first_not_of(' ');
    if (skip == std::string_view::npos)
        return {};
    rest = rest.substr(skip);

    if (rest.front() == '"')
    {
        rest = rest.substr(1);
        return rest.substr(0, rest.find('"'));
    }
    return rest.substr(0, rest.find_first_of(",} \n"));
}

/// `partialSuccess` of a success response: zero and empty when everything was accepted.
void logPartialSuccess(LoggerPtr log, std::string_view body)
{
    const auto rejected = jsonValueOf(body, "rejectedSpans");
    const auto message = jsonValueOf(body, "errorMessage");
    if (!(rejected.empty() || rejected == "0") || !message.empty())
        LOG_WARNING(log, "The OTLP endpoint rejected {} spans of the request: {}", rejected, excerpt(message));
}

/// Approximate: a span may carry a large query text.
size_t spanBytes(const OpenTelemetry::Span & span)
{
    size_t bytes = sizeof(OpenTelemetry::Span) + span.operation_name.size() + span.status_message.size();
    for (const auto & attribute : span.attributes)
    {
        bytes += sizeof(OpenTelemetry::SpanAttribute) + attribute.getKey().size();
        attribute.visitValue([&](const auto & value)
        {
            if constexpr (std::is_same_v<std::decay_t<decltype(value)>, String>)
                bytes += value.size();
        });
    }
    return bytes;
}

}

OpenTelemetrySpanExporterSettings OpenTelemetrySpanExporterSettings::fromConfig(const Poco::Util::AbstractConfiguration & config)
{
    OpenTelemetrySpanExporterSettings settings;
    if (!config.has("opentelemetry_exporter.endpoint"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `opentelemetry_exporter` section requires an `endpoint`");
    settings.endpoint = config.getString("opentelemetry_exporter.endpoint");

    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("opentelemetry_exporter.headers", keys);
    for (const auto & key : keys)
    {
        const auto value = config.getString("opentelemetry_exporter.headers." + key);
        for (const char * name : {"host", "connection", "content-length", "content-type", "content-encoding", "transfer-encoding"})
            if (Poco::icompare(key, name) == 0)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The header `{}` of `opentelemetry_exporter.headers` is set by the exporter", key);
        if (key.find_first_of("\r\n") != std::string::npos || value.find_first_of("\r\n") != std::string::npos)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A line break in the header `{}` of `opentelemetry_exporter.headers`", key);
        settings.headers[key] = value;
    }

    settings.ca_path = config.getString("opentelemetry_exporter.ca_path", "");
    settings.compress = config.getBool("opentelemetry_exporter.compress", settings.compress);
    settings.max_batch_size = static_cast<size_t>(config.getUInt64("opentelemetry_exporter.max_batch_size", settings.max_batch_size));
    settings.max_queue_size = static_cast<size_t>(config.getUInt64("opentelemetry_exporter.max_queue_size", settings.max_queue_size));
    const auto milliseconds = [&](const char * name, std::chrono::milliseconds def)
    {
        return std::chrono::milliseconds(static_cast<Int64>(config.getUInt64(name, static_cast<UInt64>(def.count()))));
    };
    settings.flush_interval = milliseconds("opentelemetry_exporter.flush_interval_milliseconds", settings.flush_interval);
    settings.timeout = milliseconds("opentelemetry_exporter.timeout_milliseconds", settings.timeout);

    constexpr auto one_day = std::chrono::hours(24);
    if (settings.max_batch_size == 0 || settings.max_queue_size < settings.max_batch_size
        || settings.flush_interval.count() <= 0 || settings.flush_interval > one_day || settings.timeout.count() <= 0 || settings.timeout > one_day)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `opentelemetry_exporter` section requires `max_batch_size` above zero, `max_queue_size` not below it, `flush_interval_milliseconds` and `timeout_milliseconds` from one millisecond to one day");
    return settings;
}

OpenTelemetrySpanExporter::OpenTelemetrySpanExporter(OpenTelemetrySpanExporterSettings settings_)
    : settings(std::move(settings_))
    , log(getLogger("OpenTelemetrySpanExporter"))
    , client(OTLPHTTPClient::Settings{settings.endpoint, settings.headers, settings.compress, settings.timeout, settings.ca_path})
    , request_head(makeRequestHead())
{
}

OpenTelemetrySpanExporter::~OpenTelemetrySpanExporter()
{
    shutdown();
}

void OpenTelemetrySpanExporter::add(const OpenTelemetry::Span & span)
{
    /// As in `SystemLogQueue::add`: the queue belongs to the server, not to the query.
    MemoryTrackerUntrackedAllocationsBlockerInThread untracked_allocations_blocker;
    ServerOwnedMemoryScope block_memory_tracker;

    const size_t bytes = spanBytes(span);
    size_t dropped = 0;
    {
        std::unique_lock lock(mutex);
        if (stopped)
            return;

        if (queue.size() >= settings.max_queue_size || queue_bytes + bytes > max_queue_bytes)
        {
            ++ignored_spans;
            return;
        }

        try
        {
            queue.push_back(span);
        }
        catch (...)
        {
            /// Ok: over the memory limit, the span is a drop like any other.
            ++ignored_spans;
            return;
        }
        queue_bytes += bytes;
        dropped = std::exchange(ignored_spans, 0);
        if (queue.size() >= settings.max_batch_size)
            notify.notify_one();
    }
    if (dropped != 0)
        LOG_WARNING(log, "Dropped {} spans: the export queue is full", dropped);
}

void OpenTelemetrySpanExporter::startup()
{
    std::unique_lock lock(mutex);
    if (!thread && !stopped)
        thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });
}

void OpenTelemetrySpanExporter::shutdown()
{
    {
        std::unique_lock lock(mutex);
        stopped = true;
        notify.notify_all();
    }
    if (thread)
    {
        thread->join();
        thread.reset();
    }
}

void OpenTelemetrySpanExporter::run()
{
    setThreadName(ThreadName::OPENTELEMETRY_SPAN_EXPORTER);
    /// The spans were allocated under this scope in `add`: they are freed under it too.
    ServerOwnedMemoryScope block_memory_tracker;

    Spans pending;
    std::optional<std::chrono::steady_clock::time_point> retry_at;
    unsigned failures = 0;
    /// Whether the one request more of the stop has been sent.
    bool one_more_sent = false;

    while (true)
    {
        try
        {
            if (retry_at && !stopped)
            {
                std::unique_lock lock(mutex);
                /// A wakeup without `stopped` must not shorten the backoff.
                notify.wait_until(lock, *retry_at, [&] { return stopped.load() || std::chrono::steady_clock::now() >= *retry_at; });
                retry_at.reset();
            }

            if (pending.empty())
            {
                bool stopping = false;
                size_t left = 0;
                {
                    std::unique_lock lock(mutex);
                    if (!stopped)
                    {
                        /// The batch is collected during the interval.
                        const auto flush_at = std::chrono::steady_clock::now() + settings.flush_interval;
                        notify.wait_until(lock, flush_at, [&] { return stopped.load() || queue.size() >= settings.max_batch_size; });
                    }
                    stopping = stopped;

                    if (!queue.empty() && (!stopping || !one_more_sent))
                    {
                        const size_t size = std::min(queue.size(), settings.max_batch_size);
                        if (size == queue.size())
                        {
                            pending = std::move(queue);
                            queue.clear();
                            queue_bytes = 0;
                        }
                        else
                        {
                            pending.assign(std::make_move_iterator(queue.begin()), std::make_move_iterator(queue.begin() + size));
                            queue.erase(queue.begin(), queue.begin() + size);
                            for (const auto & span : pending)
                                queue_bytes -= spanBytes(span);
                        }
                        failures = 0;
                    }
                    else if (stopping)
                        left = queue.size() + std::exchange(ignored_spans, 0);
                }

                if (stopping && pending.empty())
                {
                    if (left != 0)
                        LOG_WARNING(log, "Dropped {} spans: the server is stopping", left);
                    return;
                }
                if (pending.empty())
                    continue;
            }

            /// At the stop, the request in flight is completed and one request more is sent; the rest is dropped.
            const bool one_more = stopped;
            one_more_sent = one_more_sent || one_more;
            const auto failure = sendPending(pending);
            if (stopped)
            {
                /// The request in flight is done: one request more is sent on the next turn.
                if (!one_more_sent)
                    continue;

                size_t left = 0;
                {
                    std::lock_guard lock(mutex);
                    left = queue.size() + std::exchange(ignored_spans, 0);
                }
                const size_t dropped = pending.size() + left;
                if (failure)
                    LOG_WARNING(log, "Dropped {} spans: the server is stopping and the OTLP endpoint does not accept them: {}", dropped, failure->description);
                else if (dropped != 0)
                    LOG_WARNING(log, "Dropped {} spans: the server is stopping", dropped);
                return;
            }
            if (!failure)
            {
                failures = 0;
                continue;
            }

            ++failures;
            retry_at = std::chrono::steady_clock::now() + retryDelay(*failure, failures);

            if (failures == 1)
                LOG_WARNING(log, "Cannot export {} spans to the OTLP endpoint, will retry: {}", pending.size(), failure->description);
            else
                LOG_DEBUG(log, "Still cannot export {} spans to the OTLP endpoint, will retry: {}", pending.size(), failure->description);
        }
        catch (...)
        {
            tryLogCurrentException(log);
            /// An exception at the stop ends the attempts: the rest is dropped.
            if (stopped)
            {
                size_t left = 0;
                {
                    std::lock_guard lock(mutex);
                    left = queue.size() + std::exchange(ignored_spans, 0);
                }
                LOG_WARNING(log, "Dropped {} spans: the server is stopping", pending.size() + left);
                return;
            }
            pending.clear();
            retry_at = std::chrono::steady_clock::now() + min_retry_delay;
        }
    }
}

std::optional<OpenTelemetrySpanExporter::Failure> OpenTelemetrySpanExporter::sendPending(Spans & pending)
{
    while (!pending.empty())
    {
        OTLPHTTPClient::Response response;
        String error;
        size_t size = 0;
        try
        {
            String body;
            WriteBufferFromString request(body);
            size = writeRequest(request, pending);
            request.finalize();
            response = client.post(body);
        }
        catch (const std::exception & e)
        {
            error = e.what();
        }

        if (error.empty() && response.status == Poco::Net::HTTPResponse::HTTP_OK)
        {
            logPartialSuccess(log, response.body);
            last_rejection_status = 0;
            pending.erase(pending.begin(), pending.begin() + size);
            if (stopped)
                return std::nullopt;
            continue;
        }

        if (error.empty() && !isRetryableOTLPStatus(response.status))
        {
            /// A permanent rejection, e.g. a wrong token: every batch gets it, so it is logged once.
            if (response.status != last_rejection_status)
                LOG_WARNING(log, "Dropped {} spans: the OTLP endpoint answered {}: {}", size, response.status, excerpt(response.body));
            else
                LOG_DEBUG(log, "Dropped {} spans: the OTLP endpoint answered {}: {}", size, response.status, excerpt(response.body));
            last_rejection_status = response.status;
            pending.erase(pending.begin(), pending.begin() + size);
            if (stopped)
                return std::nullopt;
            continue;
        }

        return Failure{error.empty() ? fmt::format("it answered {}: {}", response.status, excerpt(response.body)) : error, response.retry_after};
    }
    return std::nullopt;
}

size_t OpenTelemetrySpanExporter::writeRequest(WriteBuffer & out, const Spans & spans) const
{
    out.write(request_head.data(), request_head.size());
    size_t size = 0;
    while (size < spans.size() && (size == 0 || out.count() < max_request_bytes))
    {
        if (size != 0)
            writeChar(',', out);
        writeSpan(out, spans[size]);
        ++size;
    }
    writeCString("]}]}]}", out);
    return size;
}

void OpenTelemetrySpanExporter::writeSpan(WriteBuffer & out, const OpenTelemetry::Span & span) const
{
    writeCString(R"({"traceId":")", out);
    writeHexUInt64(UUIDHelpers::getHighBytes(span.trace_id), out);
    writeHexUInt64(UUIDHelpers::getLowBytes(span.trace_id), out);
    writeCString(R"(","spanId":")", out);
    writeHexUInt64(span.span_id, out);
    writeChar('"', out);
    if (span.parent_span_id != 0)
    {
        writeCString(R"(,"parentSpanId":")", out);
        writeHexUInt64(span.parent_span_id, out);
        writeChar('"', out);
    }

    writeCString(R"(,"name":)", out);
    writeJSONStringLiteral(span.operation_name, out);
    writeCString(R"(,"kind":)", out);
    writeIntText(otlpSpanKind(span.kind), out);
    writeCString(R"(,"startTimeUnixNano":")", out);
    writeIntText(span.start_time_us * 1000, out);
    writeCString(R"(","endTimeUnixNano":")", out);
    writeIntText(span.finish_time_us * 1000, out);
    writeChar('"', out);

    writeCString(R"(,"attributes":[)", out);
    for (size_t i = 0; i < span.attributes.size(); ++i)
    {
        if (i != 0)
            writeChar(',', out);
        writeAttribute(span.attributes[i], out);
    }
    writeChar(']', out);

    if (span.status_code != OpenTelemetry::SpanStatus::UNSET || !span.status_message.empty())
    {
        writeCString(R"(,"status":{"code":)", out);
        writeIntText(static_cast<Int32>(span.status_code), out);
        if (!span.status_message.empty())
        {
            writeCString(R"(,"message":)", out);
            writeJSONStringLiteral(span.status_message, out);
        }
        writeChar('}', out);
    }
    writeChar('}', out);
}

std::chrono::milliseconds OpenTelemetrySpanExporter::retryDelay(const Failure & failure, unsigned failures)
{
    /// `Retry-After: 0` would make a tight loop.
    if (failure.retry_after)
        return std::clamp(*failure.retry_after, min_retry_delay, max_retry_after);

    auto delay = min_retry_delay;
    for (unsigned i = 1; i < failures && delay < max_retry_delay; ++i)
        delay = std::min(delay * 2, max_retry_delay);

    /// The jitter: from 0.9 to 1.1 of the delay.
    const auto jitter = 90 + static_cast<Int64>(thread_local_rng() % 21);
    return delay * jitter / 100;
}

}
