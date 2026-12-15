#include <Processors/Executors/Runtime/V2/Engine/PeriodicTimer.h>
#include <Common/Wyrd/Facade/Clock.h>

namespace DB
{

namespace Runtime::V2
{

PeriodicTimer::PeriodicTimer(UInt64 period_ns_)
    : period_ns(period_ns_)
{
}

bool PeriodicTimer::checkAndRestart()
{
    const UInt64 now_ns = Wyrd::monotonicNanoseconds();
    if (now_ns < last_ns + period_ns)
        return false;

    last_ns = now_ns;
    return true;
}

}

}
