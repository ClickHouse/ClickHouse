#pragma once

#include <Interpreters/Context_fwd.h>
#include <Interpreters/IInterpreter.h>
#include <Parsers/IAST_fwd.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <optional>

namespace DB
{

class ASTRunPlanQuery;

/// The plan of a plan document. A plan for one node still needs the optimization passes with these settings, which keep
/// its operators. A plan with exchanges needs no pass: it is ready to be cut into parts.
struct PlanDocumentQueryPlan
{
    QueryPlan plan;
    QueryPlanOptimizationSettings optimization_settings;
    bool is_distributed = false;
    /// `EXPLAIN` does not show the step for the setting `extremes` then.
    bool needs_extremes_after_cut = false;
};

/// Runs the query RUN PLAN '<plan document>'.
class InterpreterRunPlanQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterRunPlanQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_);

    BlockIO execute() override;

    /// Checks the document and builds its plan. Before that, it runs the plans of the scalars of the document, so the
    /// query has their values. Sets in `query_context` if the query runs as a distributed plan.
    static PlanDocumentQueryPlan buildPlan(const ASTRunPlanQuery & query, const ContextMutablePtr & query_context);

private:
    ASTPtr query_ptr;
    /// Lives as long as the interpreter, as the plan of a `SELECT` does.
    std::optional<PlanDocumentQueryPlan> document_plan;
};

}
