#include <Interpreters/OpenTelemetrySpanLog.h>

#include <random>
#include <base/getThreadId.h>
#include <Common/OpenTelemetryTracingContext.h>
#include <Common/thread_local_rng.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <Common/FiberLocal.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace Setting
{
    extern const SettingsFloat opentelemetry_start_trace_probability;
}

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
}

namespace OpenTelemetry
{

/// This code can be executed inside coroutines, we should use coroutine local tracing context.
static constinit FiberLocal<TracingContextOnThread, FiberLocalSlot::TRACE_CONTEXT> current_trace_context;

bool Span::addAttribute(SpanAttribute attribute) noexcept
{
    if (!this->isTraceEnabled())
        return false;

    /// Only an allocation can fail here, in which case the attribute is dropped.
    return tryOrFalse([&] { attributes.push_back(std::move(attribute)); });
}

bool Span::addAttribute(std::string_view name, UInt64 value) noexcept
{
    if (!this->isTraceEnabled() || name.empty())
        return false;

    return addAttributeImpl(name, value);
}

bool Span::addAttributeIfNotZero(std::string_view name, UInt64 value) noexcept
{
    if (!this->isTraceEnabled() || name.empty() || value == 0)
        return false;

    return addAttributeImpl(name, value);
}

bool Span::addAttribute(std::string_view name, std::string_view value) noexcept
{
    if (!this->isTraceEnabled() || name.empty())
        return false;

    return addAttributeImpl(name, value);
}

bool Span::addAttributeIfNotEmpty(std::string_view name, std::string_view value) noexcept
{
    if (!this->isTraceEnabled() || name.empty() || value.empty())
        return false;

    return addAttributeImpl(name, value);
}

bool Span::addAttribute(std::string_view name, std::function<String()> value_supplier) noexcept
{
    if (!this->isTraceEnabled() || name.empty() || !value_supplier)
        return false;

    /// An exception raised by the supplier drops the attribute.
    String value;
    if (!tryOrFalse([&] { value = value_supplier(); }))
        return false;

    return value.empty() ? false : addAttributeImpl(name, value);
}

bool Span::addAttribute(const Exception & e) noexcept
{
    if (!this->isTraceEnabled())
        return false;

    return addAttributeImpl("clickhouse.exception", getExceptionMessage(e, false))
        && addAttributeImpl("clickhouse.exception_code", e.code());
}

bool Span::addAttribute(const std::exception_ptr & e) noexcept
{
    if (!this->isTraceEnabled() || e == nullptr)
        return false;

    return addAttributeImpl("clickhouse.exception", getExceptionMessage(e, false));
}

bool Span::addAttribute(const ExecutionStatus & e) noexcept
{
    if (!this->isTraceEnabled())
        return false;

    return addAttributeImpl("clickhouse.exception", e.message)
        && addAttributeImpl("clickhouse.exception_code", e.code);
}

SpanHolder::SpanHolder(
    std::string_view _operation_name,
    SpanKind _kind,
    bool create_trace_if_not_exists)
{
    /// Use try-catch to make sure the ctor is exception safe.
    try
    {
        TracingContextOnThread & trace_context = *current_trace_context;

        if (!trace_context.isTraceEnabled())
        {
            if (!create_trace_if_not_exists)
            {
                return;
            }

            trace_created = true;

            trace_context.trace_id = TracingContext::generateTraceId();
            trace_context.span_id = 0;
            trace_context.trace_flags = TRACE_FLAG_SAMPLED;
            trace_context.span_log = getSpanLog();
        }

        this->trace_id = trace_context.trace_id;
        this->parent_span_id = trace_context.span_id;
        this->span_id = TracingContext::generateSpanId();
        this->operation_name = _operation_name;
        this->kind = _kind;
        this->start_time_us
            = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

        this->addAttribute("clickhouse.thread_id", getThreadId());

        this->old_trace_flags = trace_context.trace_flags;
    }
    catch (...)
    {
        tryLogCurrentException(__FUNCTION__);

        /// Clear related fields to make sure the span won't be recorded.
        this->trace_id = UUID();
        return;
    }

    /// Set current span as parent of other spans created later on this thread.
    current_trace_context->span_id = this->span_id;
}

SpanHolder::SpanHolder(
    std::string_view _operation_name,
    SpanKind _kind,
    SpanAttributes _attributes,
    bool create_trace_if_not_exists)
    : SpanHolder(_operation_name, _kind, create_trace_if_not_exists)
{
    attributes = std::move(_attributes);
}

void SpanHolder::finish(std::chrono::system_clock::time_point time) noexcept
{
    if (!this->isTraceEnabled())
        return;

    TracingContextOnThread & trace_context = *current_trace_context;

    // First of all, restore old value of current span.
    chassert(trace_context.span_id == span_id);
    trace_context.span_id = parent_span_id;

    trace_context.trace_flags = old_trace_flags;

    try
    {
        auto log = trace_context.span_log.lock();

        /// The log might be disabled, check it before use
        if (log)
        {
            this->finish_time_us = std::chrono::duration_cast<std::chrono::microseconds>(time.time_since_epoch()).count();
            log->add([&](OpenTelemetrySpanLogElement & element)
            {
                element.span = *this;
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(__FUNCTION__);
    }

    if (trace_created)
    {
        trace_context.reset();
    }

    trace_id = UUID();
}

SpanHolder::~SpanHolder()
{
    /// Check before reading the clock: most spans are not traced, and the read is the dominant cost of an untraced span.
    if (this->isTraceEnabled())
        finish(std::chrono::system_clock::now());
}

ManualSpan::ManualSpan(std::string_view operation_name, SpanKind kind)
{
    /// Use try-catch to make sure the ctor is exception safe.
    try
    {
        const TracingContextOnThread & trace_context = CurrentContext();
        if (!trace_context.isTraceEnabled())
            return;

        span.trace_id = trace_context.trace_id;
        span.parent_span_id = trace_context.span_id;
        span.span_id = TracingContext::generateSpanId();
        span.operation_name = operation_name;
        span.kind = kind;
        span.start_time_us
            = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
        span_log_table = trace_context.span_log;
    }
    catch (...)
    {
        tryLogCurrentException(__FUNCTION__);

        /// Clear related fields to make sure the span won't be recorded.
        span.trace_id = UUID();
    }
}

void ManualSpan::finish() noexcept
{
    emit(std::chrono::system_clock::now());
}

void ManualSpan::emit(std::chrono::system_clock::time_point finish_time) noexcept
{
    if (!span.isTraceEnabled())
        return;

    try
    {
        /// The log might be disabled or already shut down, check it before use.
        if (auto log = span_log_table.lock())
        {
            span.finish_time_us = std::chrono::duration_cast<std::chrono::microseconds>(finish_time.time_since_epoch()).count();
            log->add([&](OpenTelemetrySpanLogElement & element)
            {
                element.span = span;
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(__FUNCTION__);
    }

    span.trace_id = UUID();
}

void ManualSpan::finish(SpanStatus status, String status_message) noexcept
{
    /// Already finished (or never traced): the recorded outcome stands.
    if (!span.isTraceEnabled())
        return;

    span.status_code = status;
    span.status_message = std::move(status_message);
    finish();
}

void ManualSpan::finish(SpanStatus status, std::chrono::system_clock::time_point finish_time) noexcept
{
    if (!span.isTraceEnabled())
        return;

    span.status_code = status;
    emit(finish_time);
}

ManualSpan::~ManualSpan()
{
    finish();
}

ParentSpanGuard::ParentSpanGuard(UInt64 span_id_)
{
    TracingContextOnThread & trace_context = *current_trace_context;
    if (!span_id_ || !trace_context.isTraceEnabled())
        return;
    old_span_id = trace_context.span_id;
    trace_context.span_id = span_id_;
    active = true;
}

ParentSpanGuard::~ParentSpanGuard()
{
    if (active)
        current_trace_context->span_id = old_span_id;
}

TracingContextGuard::TracingContextGuard(const TracingContextOnThread & context)
    : previous(*current_trace_context)
{
    *current_trace_context = context;
}

TracingContextGuard::~TracingContextGuard()
{
    *current_trace_context = previous;
}

bool TracingContext::parseTraceparentHeader(std::string_view traceparent, String & error)
{
    trace_id = 0;

    // Version 00, which is the only one we can parse, is fixed width. Use this
    // fact for an additional sanity check.
    const int expected_length = strlen("xx-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx-xxxxxxxxxxxxxxxx-xx");
    if (traceparent.length() != expected_length)
    {
        error = fmt::format("unexpected length {}, expected {}", traceparent.length(), expected_length);
        return false;
    }

    const char * data = traceparent.data();

    uint8_t version = unhex2(data);
    data += 2;

    if (version != 0)
    {
        error = fmt::format("unexpected version {}, expected 00", version);
        return false;
    }

    if (*data != '-')
    {
        error = fmt::format("Malformed traceparent header: {}", traceparent);
        return false;
    }

    ++data;
    UInt64 trace_id_higher_64 = unhexUInt<UInt64>(data);
    UInt64 trace_id_lower_64 = unhexUInt<UInt64>(data + 16);
    data += 32;

    if (*data != '-')
    {
        error = fmt::format("Malformed traceparent header: {}", traceparent);
        return false;
    }

    ++data;
    UInt64 span_id_64 = unhexUInt<UInt64>(data);
    data += 16;

    if (*data != '-')
    {
        error = fmt::format("Malformed traceparent header: {}", traceparent);
        return false;
    }

    ++data;
    /// Keep only the W3C-defined sampled bit: the header comes from an external client, which
    /// must not be able to set internal feature flags
    this->trace_flags = unhex2(data) & TRACE_FLAG_SAMPLED;
    UUIDHelpers::getHighBytes(this->trace_id) = trace_id_higher_64;
    UUIDHelpers::getLowBytes(this->trace_id) = trace_id_lower_64;
    this->span_id = span_id_64;
    return true;
}

String TracingContext::composeTracestateHeader() const
{
    std::string_view value = tracestate;
    if (value.contains('\r') || value.contains('\n'))
        return {};

    if (value.size() <= MAX_PROPAGATED_TRACESTATE_SIZE)
        return tracestate;

    static constexpr size_t max_member_size = 128;
    String result;
    while (!value.empty())
    {
        size_t comma = value.find(',');
        std::string_view member = value.substr(0, comma);
        value = comma == std::string_view::npos ? std::string_view{} : value.substr(comma + 1);

        /// Optional whitespace around list members.
        while (!member.empty() && (member.front() == ' ' || member.front() == '\t'))
            member.remove_prefix(1);
        while (!member.empty() && (member.back() == ' ' || member.back() == '\t'))
            member.remove_suffix(1);

        if (member.empty() || member.size() > max_member_size)
            continue;

        size_t new_size = result.size() + (result.empty() ? 0 : 1) + member.size();
        if (new_size > MAX_PROPAGATED_TRACESTATE_SIZE)
            break;

        if (!result.empty())
            result += ',';
        result += member;
    }
    return result;
}

String TracingContext::composeTraceparentHeader() const
{
    // This span is a parent for its children, so we specify this span_id as a
    // parent id.
    return fmt::format(
        "00-{:016x}{:016x}-{:016x}-{:02x}",
        UUIDHelpers::getHighBytes(trace_id),
        UUIDHelpers::getLowBytes(trace_id),
        span_id,
        // This cast is needed because fmt is being weird and complaining that
        // "mixing character types is not allowed".
        static_cast<uint8_t>(trace_flags));
}

void TracingContext::deserialize(ReadBuffer & buf)
{
    readUUIDText(trace_id, buf);
    assertChar('\n', buf);
    readIntText(span_id, buf);
    assertChar('\n', buf);
    readEscapedString(tracestate, buf);
    assertChar('\n', buf);
    readIntText(trace_flags, buf);
    assertChar('\n', buf);
}

void TracingContext::serialize(WriteBuffer & buf) const
{
    writeUUIDText(trace_id, buf);
    writeChar('\n', buf);
    writeIntText(span_id, buf);
    writeChar('\n', buf);
    writeEscapedString(tracestate, buf);
    writeChar('\n', buf);
    writeIntText(trace_flags, buf);
    writeChar('\n', buf);
}

UUID TracingContext::generateTraceId()
{
    UUID trace_id;
    while (trace_id == UUID())
    {
        UUIDHelpers::getHighBytes(trace_id) = thread_local_rng();
        UUIDHelpers::getLowBytes(trace_id) = thread_local_rng();
    }
    return trace_id;
}

UInt64 TracingContext::generateSpanId()
{
    return thread_local_rng();
}

const TracingContextOnThread & CurrentContext()
{
    return *current_trace_context;
}

void SetTraceFlagInCurrentContext(UInt8 flag, bool enable)
{
    if (enable)
        current_trace_context->trace_flags |= flag;
    else
        current_trace_context->trace_flags &= ~flag;
}

void TracingContextOnThread::reset() noexcept
{
    this->trace_id = UUID();
    this->span_id = 0;
    this->trace_flags = TRACE_FLAG_NONE;
    this->tracestate = "";
    this->span_log.reset();
}

TracingContextHolder::TracingContextHolder(
    std::string_view _operation_name,
    TracingContext _parent_trace_context,
    const Settings * settings_ptr,
    const std::weak_ptr<OpenTelemetrySpanLog> & _span_log)
{
    /// Use try-catch to make sure the ctor is exception safe.
    /// If any exception is raised during the construction, the tracing is not enabled on current thread.
    TracingContextOnThread * trace_context = nullptr;
    try
    {
        trace_context = &*current_trace_context;

        if (trace_context->isTraceEnabled())
        {
            ///
            /// This is not the normal case,
            /// it means that construction of current object is not at the start of current thread.
            /// Usually this is due to:
            ///    1. bad design
            ///    2. right design but code changes so that original point where this object is constructing is not the new start execution of current thread
            ///
            /// In such case, we should use current context as parent of this new constructing object,
            /// So this branch ensures this class can be instantiated multiple times on one same thread safely.
            ///
            this->is_context_owner = false;
            this->root_span.trace_id = trace_context->trace_id;
            this->root_span.parent_span_id = trace_context->span_id;
            this->root_span.span_id = thread_local_rng();
            this->root_span.operation_name = _operation_name;
            this->root_span.start_time_us
                = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

            /// Set the root span as parent of other spans created on current thread
            trace_context->span_id = this->root_span.span_id;
            return;
        }

        if (!_parent_trace_context.isTraceEnabled())
        {
            if (settings_ptr == nullptr)
                /// Skip tracing context initialization on current thread
                return;

            // Start the trace with some configurable probability.
            std::bernoulli_distribution should_start_trace{static_cast<double>((*settings_ptr)[Setting::opentelemetry_start_trace_probability])};
            if (!should_start_trace(thread_local_rng))
                /// skip tracing context initialization on current thread
                return;

            _parent_trace_context.trace_id = TracingContext::generateTraceId();
            _parent_trace_context.span_id = 0;
        }

        this->root_span.trace_id = _parent_trace_context.trace_id;
        this->root_span.parent_span_id = _parent_trace_context.span_id;
        this->root_span.span_id = TracingContext::generateSpanId();
        this->root_span.operation_name = _operation_name;
        this->root_span.start_time_us
            = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

        /// Add new initialization here
    }
    catch (...)
    {
        tryLogCurrentException(__FUNCTION__);

        /// Clear related fields to make sure the tracing is not enabled.
        this->root_span.trace_id = UUID();
        return;
    }

    /// Set up trace context on current thread only when the root span is successfully initialized.
    *trace_context = _parent_trace_context;
    trace_context->span_id = this->root_span.span_id;
    /// Reset the flags instead of inheriting them: the parent context may come from an untrusted client
    trace_context->trace_flags = TRACE_FLAG_SAMPLED;
    trace_context->span_log = _span_log;
}

TracingContextHolder::~TracingContextHolder()
{
    if (!this->root_span.isTraceEnabled())
    {
        return;
    }

    try
    {
        auto shared_span_log = current_trace_context->span_log.lock();
        if (shared_span_log)
        {
            try
            {
                /// This object is created to initialize tracing context on a new thread,
                /// it's helpful to record the thread_id so that we know the thread switching from the span log
                this->root_span.addAttribute("clickhouse.thread_id", getThreadId());
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// It's acceptable that the attribute is not recorded in case of any exception,
                /// so the exception is ignored to try to log the span.
            }

            this->root_span.finish_time_us
                = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();

            shared_span_log->add([&](OpenTelemetrySpanLogElement & element)
            {
                element.span = this->root_span;
            });
        }
    }
    catch (...)
    {
        tryLogCurrentException(__FUNCTION__);
    }

    this->root_span.trace_id = UUID();

    if (this->is_context_owner)
    {
        /// Clear the context on current thread
        current_trace_context->reset();
    }
    else
    {
        current_trace_context->span_id = this->root_span.parent_span_id;
    }
}

}
}
