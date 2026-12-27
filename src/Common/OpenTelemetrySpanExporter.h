#pragma once

#include <Common/Logger_fwd.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/OTLPHTTPClient.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>

namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB
{

class WriteBuffer;

struct OpenTelemetrySpanExporterSettings
{
    String endpoint;
    MapWithMemoryTracking<String, String> headers;
    bool compress = true;
    size_t max_batch_size = 512;
    size_t max_queue_size = 65536;
    std::chrono::milliseconds flush_interval = std::chrono::milliseconds(1000);
    std::chrono::milliseconds timeout = std::chrono::seconds(10);

    /// Reads the `opentelemetry_exporter` section of the server configuration.
    static OpenTelemetrySpanExporterSettings fromConfig(const Poco::Util::AbstractConfiguration & config);
};

/// Sends the spans of the server to an OTLP/HTTP endpoint (for example, an OpenTelemetry Collector) from its own
/// thread. `add` never waits for the endpoint: the span is copied into a bounded queue and is dropped when it is full.
class OpenTelemetrySpanExporter
{
public:
    explicit OpenTelemetrySpanExporter(OpenTelemetrySpanExporterSettings settings_);
    ~OpenTelemetrySpanExporter();

    void add(const OpenTelemetry::Span & span);

    void startup();

    /// Joins the thread after it has tried to send the batch in flight and one more; the rest of the queue is dropped.
    void shutdown();

private:
    using Spans = VectorWithMemoryTracking<OpenTelemetry::Span>;

    /// Why a request is to be sent again.
    struct Failure
    {
        /// The status with a part of the body, or the text of a transport error.
        String description;
        std::optional<std::chrono::milliseconds> retry_after;
    };

    void run();
    /// Sends the spans of `pending` request by request, removing those that are sent or rejected for good.
    /// Returns the failure of the first request to send again, or nothing.
    std::optional<Failure> sendPending(Spans & pending);
    /// Writes a request with as many of the spans as fit into `max_request_bytes` (at least one); returns their count.
    size_t writeRequest(WriteBuffer & out, const Spans & spans) const;
    void writeSpan(WriteBuffer & out, const OpenTelemetry::Span & span) const;
    std::chrono::milliseconds retryDelay(const Failure & failure, unsigned failures);

    const OpenTelemetrySpanExporterSettings settings;
    const LoggerPtr log;
    OTLPHTTPClient client;
    /// The beginning of every request: the resource and the scope, up to the list of the spans.
    const String request_head;

    /// The queue and its sizes are guarded by `mutex`; `stopped` is atomic.
    std::mutex mutex;
    std::condition_variable notify;
    Spans queue;
    size_t queue_bytes = 0;
    size_t ignored_spans = 0;
    std::atomic<bool> stopped = false;

    std::unique_ptr<ThreadFromGlobalPool> thread;
};

}
