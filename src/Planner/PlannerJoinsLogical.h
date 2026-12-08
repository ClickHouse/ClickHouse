#pragma once


#include <Core/Block_fwd.h>
#include <Core/Names.h>

#include <Analyzer/JoinNode.h>

namespace DB
{

class JoinStepLogical;
struct PreparedJoinStorage;

}


namespace DB
{


class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

PreparedJoinStorage tryGetStorageInTableJoin(const QueryTreeNodePtr & table_expression, const PlannerContextPtr & planner_context);

std::unique_ptr<JoinStepLogical> buildJoinStepLogical(
    SharedHeader left_header,
    SharedHeader right_header,
    const NameSet & outer_scope_columns,
    const JoinNode & join_node,
    const PlannerContextPtr & planner_context);

/// Get label to annotate table in query plan,
/// it allows to display join order in compact form in EXPLAIN PLAN output.
String getQueryDisplayLabel(const QueryTreeNodePtr & node, bool display_internal_aliases);

}
