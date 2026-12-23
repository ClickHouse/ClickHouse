#include <Common/ZooKeeper/KeeperSpans.h>
#include <Coordination/KeeperDispatcher.h>
#include <Interpreters/Context.h>

#include <fmt/format.h>

namespace DB
{

namespace
{
    std::shared_ptr<OpenTelemetrySpanLog> getSpanLog()
    {
        if (const auto global_context = Context::getGlobalContextInstance())
            return global_context->getOpenTelemetrySpanLog();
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
    chassert(start_time_us < (1ULL << 56));
    current_operation_and_start_time = (start_time_us << 8) | operation;

    if (!parent_context)
    {
        current_span.reset();
        return;
    }

    current_span = makeSpan(operation, *parent_context, start_time_us);
}

void ZooKeeperOpentelemetrySpans::onFinalizeNotOpen([[maybe_unused]] KeeperSpan::Operation operation)
{
    chassert(false, fmt::format("Keeper span operation {} is finished, but it is not open", getSpanDescriptor(operation).operation_name));
}

std::unique_ptr<OpenTelemetry::Span> ZooKeeperOpentelemetrySpans::makeSpan(
    KeeperSpan::Operation operation,
    const OpenTelemetry::TracingContext & parent_context,
    UInt64 start_time_us)
{
    const auto & span_descriptor = getSpanDescriptor(operation);
    return std::make_unique<OpenTelemetry::Span>(OpenTelemetry::Span{
        .trace_id = parent_context.trace_id,
        .span_id = thread_local_rng(),
        .parent_span_id = parent_context.span_id,
        .operation_name = String(span_descriptor.operation_name),
        .start_time_us = start_time_us,
        .kind = span_descriptor.kind,
    });
}

void ZooKeeperOpentelemetrySpans::finalizeSpan(
    std::unique_ptr<OpenTelemetry::Span> & span,
    std::vector<OpenTelemetry::SpanAttribute> attributes,
    OpenTelemetry::SpanStatus status,
    const String & error_message,
    UInt64 finish_time_us)
{
    chassert(span != nullptr);
    chassert(span->start_time_us != 0);
    chassert(span->span_id != 0);
    chassert(span->trace_id != UUID());

    const auto span_log = getSpanLog();
    if (!span_log)
    {
        span.reset();
        return;
    }

    span->finish_time_us = finish_time_us;
    span->status_code = status;
    span->status_message = error_message;

#if USE_NURAFT
    const auto keeper_dispatcher = getKeeperDispatcher();
    if (keeper_dispatcher && !keeper_dispatcher->getKeeperContext()->isShutdownCalled())
        attributes.emplace_back("raft.role", keeper_dispatcher->getRoleString());
#endif

    span->attributes = std::move(attributes);

    span_log->add([&](OpenTelemetrySpanLogElement & element)
    {
        element.span = *span;
    });
    span.reset();
}

}
