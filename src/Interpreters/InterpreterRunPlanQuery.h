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

/// The plan of a plan document before the optimization passes, and the settings of the passes that keep the plan
/// as the document has it.
struct PlanDocumentQueryPlan
{
    QueryPlan plan;
    QueryPlanOptimizationSettings optimization_settings;
};

/// Runs the query RUN PLAN '<plan document>'.
class InterpreterRunPlanQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterRunPlanQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_);

    BlockIO execute() override;

    /// Checks the document and builds its plan. Before that, it runs the plans of the scalars of the document, so the
    /// query has their values. Changes the settings of `query_context`: the query runs with the passes
    /// that change the order or the place of the operators turned off, on this server and on the workers of a
    /// distributed plan, which get the settings of the query.
    static PlanDocumentQueryPlan buildPlan(const ASTRunPlanQuery & query, const ContextMutablePtr & query_context);

private:
    ASTPtr query_ptr;
    /// Lives as long as the interpreter, as the plan of a `SELECT` does.
    std::optional<PlanDocumentQueryPlan> document_plan;
};

}
