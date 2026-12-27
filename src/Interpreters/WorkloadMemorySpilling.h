#pragma once

namespace DB
{

struct Settings;

/// Whether the workload scheduler decides when the current query spills: `enable_workload_memory_spilling` is on
/// and the query runs under a workload memory reservation. Then the static spill thresholds
/// (`max_bytes_before_external_*` and `max_bytes_ratio_before_external_*`) do not apply to the query.
bool isSpillingDrivenByWorkload(const Settings & settings);

}
