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
    /// The certificate authority for `https`; empty is the default certificates of the system.
    String ca_path;

    /// The `opentelemetry_exporter` section of the server configuration.
    static OpenTelemetrySpanExporterSettings fromConfig(const Poco::Util::AbstractConfiguration & config);
};

/// Sends the spans of the server to an OTLP/HTTP endpoint from its own thread. `add` never waits: the span is copied
/// into a bounded queue and is dropped when it is full.
class OpenTelemetrySpanExporter
{
public:
    explicit OpenTelemetrySpanExporter(OpenTelemetrySpanExporterSettings settings_);
    ~OpenTelemetrySpanExporter();

    void add(const OpenTelemetry::Span & span);

    void startup();

    /// Joins the thread: the batch in flight and one more are tried, the rest is dropped.
    void shutdown();

private:
    using Spans = VectorWithMemoryTracking<OpenTelemetry::Span>;

    struct Failure
    {
        /// The status with a part of the body, or the text of a transport error.
        String description;
        std::optional<std::chrono::milliseconds> retry_after;
    };

    void run();
    /// Removes the spans that are sent or rejected for good; returns the failure to send again, if any.
    /// With `one_request`, at most one request is sent, whatever its outcome.
    std::optional<Failure> sendPending(Spans & pending, bool one_request);
    /// Writes a request with as many spans as fit (at least one); returns their count.
    size_t writeRequest(WriteBuffer & out, const Spans & spans) const;
    void writeSpan(WriteBuffer & out, const OpenTelemetry::Span & span) const;
    std::chrono::milliseconds retryDelay(const Failure & failure, unsigned failures);

    const OpenTelemetrySpanExporterSettings settings;
    const LoggerPtr log;
    OTLPHTTPClient client;
    const String request_head;

    /// The queue and its sizes are guarded by `mutex`; `stopped` is atomic.
    std::mutex mutex;
    std::condition_variable notify;
    Spans queue;
    size_t queue_bytes = 0;
    size_t ignored_spans = 0;
    std::atomic<bool> stopped = false;

    std::unique_ptr<ThreadFromGlobalPool> thread;
    int last_rejection_status = 0;
};

}
