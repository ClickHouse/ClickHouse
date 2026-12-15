#pragma once

#include <base/types.h>

namespace DB
{

namespace Runtime::V2
{

/// Limits how often a periodic action runs.
class PeriodicTimer
{
public:
    explicit PeriodicTimer(UInt64 period_ns_);

    bool checkAndRestart();

private:
    const UInt64 period_ns;
    UInt64 last_ns = 0;
};

}

}
