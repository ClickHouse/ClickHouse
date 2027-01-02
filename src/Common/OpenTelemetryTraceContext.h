#pragma once

#include <Common/OpenTelemetryTracingContext.h>
#include <Common/tryOrFalse.h>
#include <base/types.h>
#include <IO/WriteHelpers.h>

#include <chrono>
#include <exception>
#include <string_view>
#include <variant>


namespace DB
{

class Exception;
struct Settings;
class OpenTelemetrySpanLog;
class WriteBuffer;
class ReadBuffer;
struct ExecutionStatus;

namespace OpenTelemetry
{

class SpanAttribute
{
private:
    String key;
    std::variant<
        String,
        int64_t,
        uint64_t,
        double,
        int,
        bool>
        value;

public:
    template <typename V>
    requires (!std::is_constructible_v<String, std::decay_t<V>>)
    SpanAttribute(std::string_view k, V v)
        : key(k)
        , value(std::forward<V>(v))
    {
    }

    template <typename V>
    requires std::is_constructible_v<String, std::decay_t<V>>
    SpanAttribute(std::string_view k, V && v)
        : key(k)
        , value(String(std::forward<V>(v)))
    {
    }

    [[nodiscard]] const String & getKey() const
    {
        return key;
    }

    [[nodiscard]] String getValue() const
    {
        return std::visit([]<typename T>(T && v)
        {
            if constexpr (std::is_convertible_v<std::decay_t<T>, String>)
                return v;
            return toString(v);
        }, value);
    }

    template <typename Visitor>
    [[nodiscard]] decltype(auto) visitValue(Visitor && visitor) const
    {
        return std::visit(std::forward<Visitor>(visitor), value);
    }
};

using SpanAttributes = std::vector<SpanAttribute>;

/// See https://opentelemetry.io/docs/reference/specification/trace/api/#spankind
enum class SpanKind : uint8_t
{
    /// Default value. Indicates that the span represents an internal operation within an application,
    /// as opposed to an operations with remote parents or children.
    INTERNAL = 0,

    /// Indicates that the span covers server-side handling of a synchronous RPC or other remote request.
    /// This span is often the child of a remote CLIENT span that was expected to wait for a response.
    SERVER   = 1,

    /// Indicates that the span describes a request to some remote service.
    /// This span is usually the parent of a remote SERVER span and does not end until the response is received.
    CLIENT   = 2,

    /// Indicates that the span describes the initiators of an asynchronous request. This parent span will often end before the corresponding child CONSUMER span, possibly even before the child span starts.
    /// In messaging scenarios with batching, tracing individual messages requires a new PRODUCER span per message to be created.
    PRODUCER = 3,

    /// Indicates that the span describes a child of an asynchronous PRODUCER request
    CONSUMER = 4
};

enum class SpanStatus : uint8_t
{
    UNSET = 0,
    OK = 1,
    ERROR = 2
};

struct Span
{
    UUID trace_id = {};
    UInt64 span_id = 0;
    UInt64 parent_span_id = 0;
    String operation_name;
    UInt64 start_time_us = 0;
    UInt64 finish_time_us = 0;
    SpanKind kind = SpanKind::INTERNAL;
    SpanStatus status_code = SpanStatus::UNSET;
    String status_message = {};
    SpanAttributes attributes = {};

    /// Following methods are declared as noexcept to make sure they're exception safe.
    /// This is because sometimes they will be called in exception handlers/dtor.
    /// Returns true if attribute is successfully added and false otherwise.
    bool addAttribute(SpanAttribute attribute) noexcept;
    bool addAttribute(std::string_view name, UInt64 value) noexcept;
    bool addAttributeIfNotZero(std::string_view name, UInt64 value) noexcept;
    bool addAttribute(std::string_view name, std::string_view value) noexcept;
    bool addAttributeIfNotEmpty(std::string_view name, std::string_view value) noexcept;
    bool addAttribute(std::string_view name, std::function<String()> value_supplier) noexcept;
    bool addAttribute(const Exception & e) noexcept;
    bool addAttribute(const std::exception_ptr & e) noexcept;
    bool addAttribute(const ExecutionStatus & e) noexcept;

    [[nodiscard]] bool isTraceEnabled() const
    {
        return trace_id != UUID();
    }

    void start()
    {
        start_time_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }

    void finish()
    {
        finish_time_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
    }

private:
    template <class T>
    bool addAttributeImpl(std::string_view name, T value) noexcept
    {
        /// Only an allocation can fail here, in which case the attribute is dropped.
        return tryOrFalse([&] { attributes.emplace_back(name, value); });
    }
};


/// Tracing context kept on each thread
struct TracingContextOnThread : TracingContext
{
    TracingContextOnThread& operator =(const TracingContext& context)
    {
        *(static_cast<TracingContext*>(this)) = context;
        return *this;
    }

    void reset() noexcept;

    /// Use weak_ptr instead of shared_ptr to hold a reference to the underlying system.opentelemetry_span_log table
    /// Since this object is kept on threads and passed across threads, a weak_ptr is more safe to prevent potential leak
    std::weak_ptr<OpenTelemetrySpanLog> span_log;
};

/// Get tracing context on current thread
const TracingContextOnThread& CurrentContext();

void SetTraceFlagInCurrentContext(UInt8 flag, bool enable);

/// Holder of tracing context.
/// It should be initialized at the beginning of each thread execution.
/// And once it's destructed, it clears the context automatically.
///
/// It's also the root of all spans on current thread execution.
///
/// Although it's SAFE to construct this object multiple times on one same thread, it should be created at the beginning of one thread execution.
struct TracingContextHolder
{
    /// Forbidden copy ctor and assignment to make the destructor safe
    TracingContextHolder(const TracingContextHolder& scope) = delete;
    TracingContextHolder& operator =(const TracingContextHolder& scope) = delete;

    TracingContextHolder(std::string_view _operation_name,
        const TracingContext& _parent_trace_context,
        const std::weak_ptr<OpenTelemetrySpanLog>& _log)
        : TracingContextHolder(_operation_name,
            _parent_trace_context,
            nullptr,
            _log)
    {
    }

    /// Initialize a tracing context on a child thread based on the context from the parent thread
    TracingContextHolder(std::string_view _operation_name, const TracingContextOnThread & _parent_thread_trace_context)
        : TracingContextHolder(_operation_name,
            _parent_thread_trace_context,
            nullptr,
            _parent_thread_trace_context.span_log)
    {
    }

    /// For servers like HTTP/TCP/GRPC to initialize tracing context on thread that process requests from clients
    TracingContextHolder(std::string_view _operation_name,
        TracingContext _parent_trace_context,
        const Settings & _settings,
        const std::weak_ptr<OpenTelemetrySpanLog> & _log)
        : TracingContextHolder(_operation_name,
            std::move(_parent_trace_context),
            &_settings,
            _log)
    {
    }

    TracingContextHolder(std::string_view _operation_name,
        TracingContext _parent_trace_context,
        const Settings* settings_ptr,
        const std::weak_ptr<OpenTelemetrySpanLog> & _log);

    ~TracingContextHolder();

    Span root_span;

private:
    bool is_context_owner = true;
};

using TracingContextHolderPtr = std::unique_ptr<TracingContextHolder>;

/// A span holder that creates span automatically in a (function) scope if tracing is enabled.
/// Once it's created or destructed, it automatically maintains the tracing context on the thread that it lives.
struct SpanHolder : public Span
{
    explicit SpanHolder(std::string_view _operation_name,
                        SpanKind _kind = SpanKind::INTERNAL,
                        bool create_trace_if_not_exists = false);

    SpanHolder(std::string_view _operation_name,
               SpanKind _kind,
               SpanAttributes _attributes,
               bool create_trace_if_not_exists = false);

    ~SpanHolder();

    /// Finish a span explicitly if needed.
    /// It's safe to call it multiple times
    void finish(std::chrono::system_clock::time_point time) noexcept;

    bool trace_created = false;
    /// All changes made to the current tracing context while the scope is active need to be restored.
    UInt8 old_trace_flags;
};

/// A span whose lifetime is managed manually tied to the lifetime of an object that is destroyed on an arbitrary thread.
/// It captures the current tracing context but never installs itself as the ambient parent, so it may be finished on any thread
/// It is a no-op when tracing is not enabled at construction time and the owner must provide external synchronization.
class ManualSpan
{
public:
    explicit ManualSpan(std::string_view operation_name, SpanKind kind = SpanKind::INTERNAL);

    /// Forbidden copy to keep at most one emission per span.
    ManualSpan(const ManualSpan &) = delete;
    ManualSpan & operator=(const ManualSpan &) = delete;

    /// Emits the span if `finish` has not been called before.
    ~ManualSpan();

    [[nodiscard]] bool isTraceEnabled() const
    {
        return span.isTraceEnabled();
    }

    bool addAttribute(SpanAttribute attribute) noexcept
    {
        return span.addAttribute(std::move(attribute));
    }

    bool addAttribute(std::string_view name, UInt64 value) noexcept
    {
        return span.addAttribute(name, value);
    }

    bool addAttribute(std::string_view name, std::string_view value) noexcept
    {
        return span.addAttribute(name, value);
    }

    /// Emit the span to the span log. Only the first call emits, later calls are no-ops.
    void finish() noexcept;

    /// Same, recording the outcome of the operation. The first call wins: a later call with another
    /// status is a no-op, so a backstop cannot overwrite an outcome recorded on the main path.
    void finish(SpanStatus status, String status_message = {}) noexcept;

    /// Same, with the end time given by the caller: for an operation that ended before its owner
    /// observed the end, e.g. a stage whose last task finished while the owner waited on another stage.
    void finish(SpanStatus status, std::chrono::system_clock::time_point finish_time) noexcept;

    /// For parenting spans created elsewhere under this one (`ParentSpanGuard`, a seeded `TracingContextOnThread`).
    [[nodiscard]] UInt64 getSpanId() const
    {
        return span.span_id;
    }

private:
    void emit(std::chrono::system_clock::time_point finish_time) noexcept;

    Span span;

    /// The span log captured at construction: by the time the span is finished, the ambient
    /// context of the finishing thread may belong to an unrelated trace or to none at all.
    std::weak_ptr<OpenTelemetrySpanLog> span_log_table;
};

/// Makes an existing detached span the parent of spans created on this thread while in scope.
/// No-op when span_id_ is 0 or tracing is not enabled on this thread.
struct ParentSpanGuard
{
    explicit ParentSpanGuard(UInt64 span_id_);
    ~ParentSpanGuard();

    ParentSpanGuard(const ParentSpanGuard &) = delete;
    ParentSpanGuard & operator=(const ParentSpanGuard &) = delete;

private:
    UInt64 old_span_id = 0;
    bool active = false;
};

/// Runs the enclosed scope inside a tracing context owned elsewhere, e.g. inside a span that the
/// caller opened and will finish itself: installs `context` as the current context for the scope
/// and restores the previous one on exit. Unlike `TracingContextHolder`, opens and logs no span.
struct TracingContextGuard
{
    explicit TracingContextGuard(const TracingContextOnThread & context);
    ~TracingContextGuard();

    TracingContextGuard(const TracingContextGuard &) = delete;
    TracingContextGuard & operator=(const TracingContextGuard &) = delete;

private:
    TracingContextOnThread previous;
};

}

inline WriteBuffer & operator<<(WriteBuffer & buf, const OpenTelemetry::TracingContext & context)
{
    context.serialize(buf);
    return buf;
}

inline ReadBuffer & operator>> (ReadBuffer & buf, OpenTelemetry::TracingContext & context)
{
    context.deserialize(buf);
    return buf;
}

}
