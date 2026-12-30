#pragma once

#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct PlanDocument;

/// The settings that a query in SQL applies to its result, and not to the rows of its subqueries.
struct PlanDocumentResultSettings
{
    String additional_result_filter;
    bool extremes = false;
};

/// Builds the query plan of a plan document. The plan has the operators and the exchanges of the document in the
/// order of the document. A plan with exchanges is ready to be cut into the parts for the nodes of a cluster.
///
/// Each node with expressions is planned as a `SELECT` with one operator that reads from its inputs, so the analyzer
/// and the planner check the expressions, the types and the access rights as they do for a query, and a read of a
/// table gets its row policies. Then the plans of the inputs take the places of the reads that stand for them.
///
/// The document is one plan, see `PlanDocument::planOf`. The query must have the value of each scalar that the nodes
/// name, under the name that `planDocumentScalarName` gives for the id of the scalar.
///
/// `result_settings` are for the rows of the result. They must be off in `context`: the planner would apply them to the
/// rows of each node.
QueryPlan importPlanDocument(const PlanDocument & document, const ContextPtr & context, const PlanDocumentResultSettings & result_settings);

/// The name under which the query has the value of a scalar of its plan document. A query has one document, so the
/// id of the root node of the plan of the scalar is enough to tell the value apart.
String planDocumentScalarName(const String & id);

}
