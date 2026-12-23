#include <Processors/QueryPlan/Optimizations/OptimizationSnapshots.h>

#include <IO/WriteBufferFromString.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

OptimizationSnapshots::OptimizationSnapshots(
    const QueryPlan & plan_, size_t limit_, size_t max_step_description_length_, Render render_)
    : plan(&plan_)
    , limit(limit_)
    , max_step_description_length(max_step_description_length_)
    , render(std::move(render_))
    , last_snapshot(takeSnapshot())
{
}

OptimizationSnapshots & OptimizationSnapshots::none()
{
    static OptimizationSnapshots instance;
    return instance;
}

String OptimizationSnapshots::takeSnapshot() const
{
    ExplainPlanOptions options;
    options.actions = true;
    options.snapshot = true;

    WriteBufferFromOwnString out;
    plan->explainPlan(out, options, /*offset=*/ 0, max_step_description_length);
    return out.str();
}

void OptimizationSnapshots::check()
{
    /// Inactive (`none`), or the text after the N-th optimization is kept already.
    if (!plan || output)
        return;

    String snapshot = takeSnapshot();
    if (snapshot == last_snapshot)
        return;

    last_snapshot = std::move(snapshot);
    ++applied;
    if (applied == limit)
        output = render();
}

}
