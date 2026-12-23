#pragma once

#include <base/types.h>

#include <functional>
#include <optional>

namespace DB
{

class QueryPlan;

/// Counts the optimizations of `EXPLAIN PLAN optimizations = N` and keeps the text of the plan after the N-th of them.
///
/// One optimization is one change of the plan as `EXPLAIN PLAN actions = 1` prints it. `check` prints the plan (a snapshot)
/// and compares it with the previous snapshot; when they differ, it counts one optimization. At the N-th one it renders the
/// plan with the options of the query into a string. The optimization is not stopped: it goes on to the end, and then
/// `EXPLAIN` writes that string instead of the fully optimized plan.
///
/// `check` is called after each optimization: in `QueryPlan::optimize`, in the passes of `optimizeTree.cpp`, and after each
/// callback of `traverseQueryPlan`. All changes made between two calls of `check` count as at most one optimization.
class OptimizationSnapshots
{
public:
    /// Returns the text that `EXPLAIN` writes for the plan, with the options of the query.
    using Render = std::function<String()>;

    /// Takes the first snapshot: `plan` before any optimization. `limit_` is N, at least 1.
    OptimizationSnapshots(const QueryPlan & plan_, size_t limit_, size_t max_step_description_length_, Render render_);

    /// An inactive object, for the plans optimized without `EXPLAIN PLAN optimizations = N`: its `check` does nothing.
    static OptimizationSnapshots & none();

    void check();

    /// The text of the plan after the N-th optimization; empty if the plan had fewer than N optimizations.
    const std::optional<String> & getOutput() const { return output; }

private:
    OptimizationSnapshots() = default;

    String takeSnapshot() const;

    /// Null for `none`. The `check` of `none` reads only `plan`, which never changes, so `none` can be used from any thread.
    const QueryPlan * const plan = nullptr;
    const size_t limit = 0;
    const size_t max_step_description_length = 0;
    const Render render;

    size_t applied = 0;
    String last_snapshot;
    std::optional<String> output;
};

}
