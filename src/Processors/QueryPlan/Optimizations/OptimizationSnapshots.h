#pragma once

#include <base/types.h>

#include <functional>
#include <optional>

namespace DB
{

class QueryPlan;

/// Counts the optimizations of `EXPLAIN PLAN optimizations = N` and keeps the text of the plan after the N-th of them.
///
/// One optimization is one change of the plan as `EXPLAIN PLAN actions = 1` prints it: `check` prints the plan and compares
/// it with the previous print. The optimization is not stopped at N: it goes on to the end, and `EXPLAIN` then writes the
/// kept text instead of the fully optimized plan.
class OptimizationSnapshots
{
public:
    using Render = std::function<String()>;

    /// Takes the first snapshot: `plan` before any optimization. `limit_` is N, at least 1.
    OptimizationSnapshots(const QueryPlan & plan_, size_t limit_, size_t max_step_description_length_, Render render_);

    void check();

    const std::optional<String> & getOutput() const { return output; }

private:
    String takeSnapshot() const;

    const QueryPlan & plan;
    const size_t limit;
    const size_t max_step_description_length;
    const Render render;

    size_t applied = 0;
    String last_snapshot;
    std::optional<String> output;
};

inline void checkSnapshot(OptimizationSnapshots * optimization_snapshots)
{
    if (optimization_snapshots)
        optimization_snapshots->check();
}

}
