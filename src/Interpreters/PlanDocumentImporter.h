#pragma once

#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanShape.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct PlanDocument;

struct ImportedPlanDocument
{
    QueryPlan plan;
    /// The distributed form of the plan. Null when the document has no exchanges.
    PlanShapePtr shape;
};

/// Builds the query plan of a plan document. The plan has the operators of the document in the order of the
/// document and no exchanges; `shape` says where the exchanges are.
///
/// Each node is planned as a `SELECT` with one operator that reads from its inputs, so the analyzer and the planner
/// check the expressions, the types and the access rights as they do for a query, and a read of a table gets its
/// row policies. Then the plans of the inputs take the places of the reads that stand for them.
ImportedPlanDocument importPlanDocument(const PlanDocument & document, const ContextPtr & context);

}
