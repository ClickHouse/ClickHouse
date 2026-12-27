#pragma once

#include <base/types.h>

namespace DB
{
struct ProcessorMemoryStats
{
    // The total spillable memory in the processor
    Int64 spillable_memory_bytes = 0;
    // An upper bound of how much the memory grows above its start during a spill. The workload scheduler asks for
    // spills early enough to keep it free, and does not start a spill that does not fit.
    Int64 need_reserved_memory_bytes = 0;
};
}
