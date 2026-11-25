#include <Common/ZooKeeper/KeeperSpans.h>

#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Common/thread_local_rng.h>
#include <Interpreters/Context_fwd.h>
#include <Coordination/KeeperDispatcher.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace
{
    std::shared_ptr<OpenTelemetrySpanLog> getSpanLog()
    {
        static std::shared_ptr<OpenTelemetrySpanLog> span_log;

        if (auto maybe_span_log = std::atomic_load_explicit(&span_log, std::memory_order_relaxed))
        {
            return maybe_span_log;
        }

        if (const auto maybe_global_context = Context::getGlobalContextInstance())
        {
            if (auto maybe_span_log = maybe_global_context->getOpenTelemetrySpanLog())
            {
                std::atomic_store_explicit(&span_log, maybe_span_log, std::memory_order_relaxed);
                return maybe_span_log;
            }
        }

        return nullptr;
    }

#if USE_NURAFT
    std::shared_ptr<KeeperDispatcher> getKeeperDispatcher()
    {
        if (const auto global_context = Context::getGlobalContextInstance())
            return global_context->tryGetKeeperDispatcher();
        return nullptr;
    }
#endif
}

const SpanDescriptor & ZooKeeperOpentelemetrySpans::getSpanDescriptor(KeeperSpan::Operation operation)
{
    static const SpanDescriptor descriptors[] = {
    #define M(NAME, OP_NAME, KIND, HISTOGRAM) \
        {OP_NAME, OpenTelemetry::SpanKind::KIND, HistogramMetrics::HISTOGRAM},
        APPLY_FOR_KEEPER_SPANS(M)
    #undef M
    };
    return descriptors[operation];
}

void ZooKeeperOpentelemetrySpans::maybeInitialize(
    KeeperSpan::Operation operation,
    const OpenTelemetry::TracingContext * parent_context,
    UInt64 start_time_us)
{
    auto & maybe_span = maybe_spans[operation];

    chassert(maybe_span.start_time_us == 0);
    chassert(maybe_span.span == nullptr);

    maybe_span.start_time_us = start_time_us;

    if (!parent_context)
        return;

    const auto & span_descriptor = getSpanDescriptor(operation);
    maybe_span.span = std::make_unique<OpenTelemetry::Span>(OpenTelemetry::Span{
        .trace_id = parent_context->trace_id,
        .span_id = thread_local_rng(),
        .parent_span_id = parent_context->span_id,
        .operation_name = String(span_descriptor.operation_name),
        .start_time_us = start_time_us,
        .kind = span_descriptor.kind,
    });
}

void ZooKeeperOpentelemetrySpans::maybeFinalizeImpl(
    MaybeSpan & maybe_span,
    std::vector<OpenTelemetry::SpanAttribute> attributes,
    OpenTelemetry::SpanStatus status,
    const String & error_message,
    UInt64 finish_time_us)
{
    chassert(maybe_span.span != nullptr);
    chassert(maybe_span.span->start_time_us != 0);
    chassert(maybe_span.span->span_id != 0);
    chassert(maybe_span.span->trace_id != UUID());

    const auto span_log = getSpanLog();
    if (!span_log)
    {
        maybe_span.span.reset();
        return;
    }

    maybe_span.span->finish_time_us = finish_time_us;
    maybe_span.span->status_code = status;
    maybe_span.span->status_message = error_message;

#if USE_NURAFT
    static const auto keeper_dispatcher = getKeeperDispatcher();
    if (keeper_dispatcher)
        attributes.emplace_back("raft.role", keeper_dispatcher->getRoleString());
#endif

    maybe_span.span->attributes = std::move(attributes);

    span_log->add([&](OpenTelemetrySpanLogElement & element)
    {
        element.span = *maybe_span.span;
    });
    maybe_span.span.reset();
}

}
