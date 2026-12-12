#pragma once

#include <base/types.h>

namespace DB
{

namespace Runtime::V2
{

class PeriodicTimer
{
public:
    explicit PeriodicTimer(UInt64 period_ns_);

    bool hasElapsed();

private:
    const UInt64 period_ns;
    UInt64 last_ns = 0;
};

}

}
