#pragma once

#include <Core/Joins.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>

namespace DB
{


class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

/// `plan` is the plan that reads `table_expression`.
PreparedJoinStorage tryGetStorageInTableJoin(
    const QueryTreeNodePtr & table_expression, const QueryPlan & plan, const PlannerContextPtr & planner_context);

std::unique_ptr<JoinStepLogical> buildJoinStepLogical(
    SharedHeader left_header,
    SharedHeader right_header,
    const NameSet & outer_scope_columns,
    const JoinNode & join_node,
    const PlannerContextPtr & planner_context);

/// Add the actions of a join expression whose columns are in `left_header` or `right_header` to `dag`.
const ActionsDAG::Node * appendJoinExpression(
    ActionsDAG & dag,
    const QueryTreeNodePtr & expression,
    const PlannerContextPtr & planner_context,
    const SharedHeader & left_header,
    const SharedHeader & right_header);

/// Get label to annotate table in query plan,
/// it allows to display join order in compact form in EXPLAIN PLAN output.
String getQueryDisplayLabel(const QueryTreeNodePtr & node, bool display_internal_aliases);

}
