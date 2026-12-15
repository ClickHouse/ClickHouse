#pragma once

#include <Common/ProfileEvents.h>

/// Defined in ProfileEvents.cpp with the list of events, used by the counter code in ProfileEventsCounters.cpp.
/// The constants are hidden: ProfileEvents.cpp is compiled without LTO, so they would otherwise be read through the GOT.
namespace ProfileEvents
{

/// Cells per CPU row: `Counters::num_counters` rounded up to whole cache lines.
extern const size_t per_cpu_stride __attribute__((__visibility__("hidden")));

/// `per_cpu_stride * sizeof(Count)`, so that `Counters::fetchAdd` does not scale the row offset at every per-CPU level.
extern const size_t per_cpu_stride_bytes __attribute__((__visibility__("hidden")));

/// Per-CPU storage of `global_counters`: `PerCPU::MAX_CPUS * per_cpu_stride` zero-initialized cells.
extern Count global_counters_storage[];

}
