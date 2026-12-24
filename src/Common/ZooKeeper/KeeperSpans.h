#pragma once

#include <Common/HistogramMetrics.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/thread_local_rng.h>
#include <Core/Types.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <array>
#include <chrono>
#include <memory>

namespace HistogramMetrics
{
    extern Metric & KeeperClientQueueDuration;
    extern Metric & KeeperReceiveRequestTime;
    extern Metric & KeeperDispatcherRequestsQueueTime;
    extern Metric & KeeperWritePreCommitTime;
    extern Metric & KeeperWriteCommitTime;
    extern Metric & KeeperDispatcherResponsesQueueTime;
    extern Metric & KeeperSendResponseTime;
    extern Metric & KeeperReadWaitForWriteTime;
    extern Metric & KeeperReadProcessTime;
}

namespace DB
{

#define APPLY_FOR_KEEPER_SPANS(M) \
    M(ClientRequestsQueue,      "zookeeper.client.requests_queue",    INTERNAL, KeeperClientQueueDuration) \
    M(ReceiveRequest,           "keeper.receive_request",             SERVER,   KeeperReceiveRequestTime) \
    M(DispatcherRequestsQueue,  "keeper.dispatcher.requests_queue",   INTERNAL, KeeperDispatcherRequestsQueueTime) \
    M(DispatcherResponsesQueue, "keeper.dispatcher.responses_queue",  INTERNAL, KeeperDispatcherResponsesQueueTime) \
    M(SendResponse,             "keeper.send_response",               SERVER,   KeeperSendResponseTime) \
    M(ReadWaitForWrite,         "keeper.read.wait_for_write",         INTERNAL, KeeperReadWaitForWriteTime) \
    M(ReadProcess,              "keeper.read.process",                INTERNAL, KeeperReadProcessTime) \
    M(PreCommit,                "keeper.write.pre_commit",            INTERNAL, KeeperWritePreCommitTime) \
    M(Commit,                   "keeper.write.commit",                INTERNAL, KeeperWriteCommitTime) \

namespace KeeperSpan
{
    enum Operation : size_t
    {
    #define M(NAME, ...) NAME,
        APPLY_FOR_KEEPER_SPANS(M)
    #undef M
        Count
    };
}

struct SpanDescriptor
{
    std::string_view operation_name;
    OpenTelemetry::SpanKind kind;
    HistogramMetrics::Metric & histogram;
};

/// The spans and latency histograms of one Keeper request. `record` takes an operation whose start and finish are known
/// at one call and keeps no state. Other operations go through `maybeInitialize` and `maybeFinalize`, and a request has
/// at most one of them open at a time: each one finishes before the next one starts.
class ZooKeeperOpentelemetrySpans
{
public:
    ZooKeeperOpentelemetrySpans() = default;
    ZooKeeperOpentelemetrySpans(const ZooKeeperOpentelemetrySpans &) : ZooKeeperOpentelemetrySpans() {}
    // NOLINTNEXTLINE(bugprone-unhandled-self-assignment,cert-oop54-cpp)
    ZooKeeperOpentelemetrySpans & operator=(const ZooKeeperOpentelemetrySpans &) { return *this; }
    ZooKeeperOpentelemetrySpans(ZooKeeperOpentelemetrySpans &&) = default;
    ZooKeeperOpentelemetrySpans & operator=(ZooKeeperOpentelemetrySpans &&) = default;

    static UInt64 now()
    {
        return std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    }

    template <typename MakeAttributes>
    static void record(
        KeeperSpan::Operation operation,
        const OpenTelemetry::TracingContext * parent_context,
        UInt64 start_time_us,
        MakeAttributes && make_attributes,
        OpenTelemetry::SpanStatus status = OpenTelemetry::SpanStatus::OK,
        const String & error_message = {},
        UInt64 finish_time_us = now())
    {
        observe(operation, start_time_us, finish_time_us);

        if (!parent_context)
            return;

        auto span = makeSpan(operation, *parent_context, start_time_us);
        finalizeSpan(span, make_attributes(), status, error_message, finish_time_us);
    }

    /// Drops the open operation, if any, without observing it.
    void maybeInitialize(
        KeeperSpan::Operation operation,
        const OpenTelemetry::TracingContext * parent_context,
        UInt64 start_time_us = now());

    template <typename MakeAttributes>
    void maybeFinalize(
        KeeperSpan::Operation operation,
        MakeAttributes && make_attributes,
        OpenTelemetry::SpanStatus status = OpenTelemetry::SpanStatus::OK,
        const String & error_message = {},
        UInt64 finish_time_us = now())
    {
        if (currentOperation() != operation) [[unlikely]]
        {
            onFinalizeNotOpen(operation);
            return;
        }

        const UInt64 start_time_us = currentStartTimeUs();
        current_operation_and_start_time = KeeperSpan::Count;
        observe(operation, start_time_us, finish_time_us);

        if (!current_span)
            return;

        finalizeSpan(current_span, make_attributes(), status, error_message, finish_time_us);
    }

private:
    static const SpanDescriptor & getSpanDescriptor(KeeperSpan::Operation operation);

    static void observe(KeeperSpan::Operation operation, UInt64 start_time_us, UInt64 finish_time_us)
    {
        chassert(start_time_us != 0);
        const auto latency_ms = static_cast<HistogramMetrics::Value>(finish_time_us - start_time_us) / 1000.0;
        getSpanDescriptor(operation).histogram.observe(latency_ms);
    }

    static std::unique_ptr<OpenTelemetry::Span> makeSpan(
        KeeperSpan::Operation operation,
        const OpenTelemetry::TracingContext & parent_context,
        UInt64 start_time_us);

    /// Logs the span to the span log and resets `span`.
    static void finalizeSpan(
        std::unique_ptr<OpenTelemetry::Span> & span,
        std::vector<OpenTelemetry::SpanAttribute> attributes = {},
        OpenTelemetry::SpanStatus status = OpenTelemetry::SpanStatus::OK,
        const String & error_message = {},
        UInt64 finish_time_us = now());

    static void onFinalizeNotOpen(KeeperSpan::Operation operation);

    static_assert(KeeperSpan::Count < 256);

    [[nodiscard]] KeeperSpan::Operation currentOperation() const
    {
        return static_cast<KeeperSpan::Operation>(current_operation_and_start_time & 0xFF);
    }

    [[nodiscard]] UInt64 currentStartTimeUs() const { return current_operation_and_start_time >> 8; }

    /// The current operation (`KeeperSpan::Count` if none) in the low 8 bits, its start time in microseconds in the others.
    UInt64 current_operation_and_start_time = KeeperSpan::Count;
    std::unique_ptr<OpenTelemetry::Span> current_span;
};

}
