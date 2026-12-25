#include <gtest/gtest.h>

#include <Common/ZooKeeper/KeeperSpans.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/UUID.h>

using namespace DB;

namespace
{

std::vector<OpenTelemetry::SpanAttribute> noAttributes()
{
    return {};
}

/// The latencies in these tests are odd fractions of a millisecond, so a sample from anywhere else would show in the sums.
/// Other tests of the binary observe the same global histograms, so compare the sums with a tolerance.
struct HistogramSum
{
    explicit HistogramSum(HistogramMetrics::Metric & metric_) : metric(metric_), before(metric_.getSum()) {}
    [[nodiscard]] HistogramMetrics::Value delta() const { return metric.getSum() - before; }

    HistogramMetrics::Metric & metric;
    HistogramMetrics::Value before;
};

constexpr UInt64 t0 = 1'797'000'000'000'000; /// 2026-12 in microseconds since the epoch

}

TEST(KeeperSpans, StateIsSixteenBytes)
{
    /// Every request carries it, also each subrequest of a multi request, which never records an operation.
    static_assert(sizeof(ZooKeeperOpentelemetrySpans) == 16);
}

TEST(KeeperSpans, RecordObservesOnce)
{
    HistogramSum read_process(HistogramMetrics::KeeperReadProcessTime);
    ZooKeeperOpentelemetrySpans::record(
        KeeperSpan::ReadProcess, nullptr, t0, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 1'250);
    EXPECT_NEAR(read_process.delta(), 1.25, 1e-6);

    HistogramSum commit(HistogramMetrics::KeeperWriteCommitTime);
    ZooKeeperOpentelemetrySpans::record(
        KeeperSpan::Commit, nullptr, t0, noAttributes, OpenTelemetry::SpanStatus::ERROR, "error", t0 + 3'125);
    EXPECT_NEAR(commit.delta(), 3.125, 1e-6);
}

TEST(KeeperSpans, DeferredOperationsOfOneRequest)
{
    /// The operations of a read that waits for a write, in the order the server runs them.
    Coordination::ZooKeeperGetRequest request;
    auto & spans = request.spans;

    HistogramSum requests_queue(HistogramMetrics::KeeperDispatcherRequestsQueueTime);
    HistogramSum wait_for_write(HistogramMetrics::KeeperReadWaitForWriteTime);
    HistogramSum read_process(HistogramMetrics::KeeperReadProcessTime);
    HistogramSum responses_queue(HistogramMetrics::KeeperDispatcherResponsesQueueTime);
    HistogramSum send_response(HistogramMetrics::KeeperSendResponseTime);

    spans.maybeInitialize(KeeperSpan::DispatcherRequestsQueue, nullptr, t0);
    spans.maybeFinalize(KeeperSpan::DispatcherRequestsQueue, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 125);
    spans.maybeInitialize(KeeperSpan::ReadWaitForWrite, nullptr, t0 + 125);
    spans.maybeFinalize(KeeperSpan::ReadWaitForWrite, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 500);
    ZooKeeperOpentelemetrySpans::record(
        KeeperSpan::ReadProcess, nullptr, t0 + 500, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 1'500);
    spans.maybeInitialize(KeeperSpan::DispatcherResponsesQueue, nullptr, t0 + 1'500);
    spans.maybeFinalize(KeeperSpan::DispatcherResponsesQueue, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 1'750);
    spans.maybeInitialize(KeeperSpan::SendResponse, nullptr, t0 + 1'750);
    spans.maybeFinalize(KeeperSpan::SendResponse, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 2'375);

    EXPECT_NEAR(requests_queue.delta(), 0.125, 1e-6);
    EXPECT_NEAR(wait_for_write.delta(), 0.375, 1e-6);
    EXPECT_NEAR(read_process.delta(), 1.0, 1e-6);
    EXPECT_NEAR(responses_queue.delta(), 0.25, 1e-6);
    EXPECT_NEAR(send_response.delta(), 0.625, 1e-6);
}

TEST(KeeperSpans, StartingAnotherOperationDropsTheOpenOne)
{
    /// E.g. a request whose session died in the queue: its queue wait never finishes.
    ZooKeeperOpentelemetrySpans spans;
    HistogramSum requests_queue(HistogramMetrics::KeeperDispatcherRequestsQueueTime);
    HistogramSum responses_queue(HistogramMetrics::KeeperDispatcherResponsesQueueTime);

    spans.maybeInitialize(KeeperSpan::DispatcherRequestsQueue, nullptr, t0);
    spans.maybeInitialize(KeeperSpan::DispatcherResponsesQueue, nullptr, t0 + 1'000);
    spans.maybeFinalize(KeeperSpan::DispatcherResponsesQueue, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 1'875);

    EXPECT_NEAR(requests_queue.delta(), 0.0, 1e-6);
    EXPECT_NEAR(responses_queue.delta(), 0.875, 1e-6);
}

TEST(KeeperSpans, CopyHasNoOpenOperation)
{
    Coordination::ZooKeeperGetRequest request;
    request.spans.maybeInitialize(KeeperSpan::DispatcherRequestsQueue, nullptr, t0);

    /// A copy (e.g. a subrequest made from a request) starts with no open operation; the original keeps its own.
    Coordination::ZooKeeperGetRequest copy(request);
    HistogramSum requests_queue(HistogramMetrics::KeeperDispatcherRequestsQueueTime);
    copy.spans.maybeInitialize(KeeperSpan::SendResponse, nullptr, t0 + 10);
    request.spans.maybeFinalize(KeeperSpan::DispatcherRequestsQueue, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 2'625);
    EXPECT_NEAR(requests_queue.delta(), 2.625, 1e-6);
}

TEST(KeeperSpans, TracedRequestWithoutSpanLog)
{
    /// With a tracing context the operations create spans; without a span log (no global context here) they are dropped,
    /// and the histograms still get their samples.
    OpenTelemetry::TracingContext context;
    context.trace_id = UUIDHelpers::generateV4();
    context.span_id = 42;

    ZooKeeperOpentelemetrySpans spans;
    HistogramSum send_response(HistogramMetrics::KeeperSendResponseTime);
    HistogramSum receive_request(HistogramMetrics::KeeperReceiveRequestTime);

    ZooKeeperOpentelemetrySpans::record(
        KeeperSpan::ReceiveRequest, &context, t0, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 375);
    spans.maybeInitialize(KeeperSpan::SendResponse, &context, t0 + 500);
    spans.maybeFinalize(KeeperSpan::SendResponse, noAttributes, OpenTelemetry::SpanStatus::OK, {}, t0 + 1'125);

    EXPECT_NEAR(receive_request.delta(), 0.375, 1e-6);
    EXPECT_NEAR(send_response.delta(), 0.625, 1e-6);
}
