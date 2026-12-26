#include <Formats/SchemaRegistryRequest.h>
#include <Common/CurrentThread.h>
#include <Common/Stopwatch.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <QueryPipeline/ExecutionSpeedLimits.h>

namespace DB
{
namespace Setting
{
    extern const SettingsSeconds max_execution_time;
    extern const SettingsOverflowMode timeout_overflow_mode;
}

ConnectionTimeouts getSchemaRegistryTimeouts(const FormatSettings::SchemaRegistryTimeouts & timeouts)
{
    return ConnectionTimeouts()
        .withConnectionTimeout(timeouts.connection_timeout)
        .withSendTimeout(timeouts.send_timeout)
        .withReceiveTimeout(timeouts.receive_timeout);
}

/// Throws on `KILL QUERY` and at `max_execution_time` in the `throw` overflow mode. Without a query, as for the
/// external data of an HTTP request, which is read before the query starts, the time counts from this call.
std::function<void()> makeSchemaRegistryTimeLimitCheck()
{
    auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return {};
    if (auto query_status = query_context->getProcessListElementSafe())
        return [query_status] { std::ignore = query_status->checkTimeLimit(); };

    const auto & settings = query_context->getSettingsRef();
    ExecutionSpeedLimits limits;
    limits.max_execution_time = settings[Setting::max_execution_time];
    if (limits.max_execution_time.totalMicroseconds() == 0)
        return {};
    const OverflowMode overflow_mode = settings[Setting::timeout_overflow_mode];
    return [limits, overflow_mode, watch = Stopwatch()] { std::ignore = limits.checkTimeLimit(watch.elapsed(), overflow_mode); };
}

}
