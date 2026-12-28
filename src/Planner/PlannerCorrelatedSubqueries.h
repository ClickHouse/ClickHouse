#pragma once

#include <memory>
#include <string_view>
#include <vector>

#include <Core/Joins.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct SelectQueryOptions;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;
using QueryTreeNodes = std::vector<QueryTreeNodePtr>;

class PlannerContext;
using PlannerContextPtr = std::shared_ptr<PlannerContext>;

using ColumnIdentifier = std::string;
using ColumnIdentifiers = std::vector<ColumnIdentifier>;

enum class CorrelatedSubqueryKind
{
    SCALAR,
    EXISTS,
    LATERAL_JOIN,
};

struct CorrelatedSubquery
{
    CorrelatedSubquery(QueryTreeNodePtr query_tree_, CorrelatedSubqueryKind kind_, const String & action_node_name_, ColumnIdentifiers correlated_column_identifiers_)
        : query_tree(std::move(query_tree_))
        , kind(kind_)
        , action_node_name(action_node_name_)
        , correlated_column_identifiers(std::move(correlated_column_identifiers_))
    {}

    QueryTreeNodePtr query_tree;
    CorrelatedSubqueryKind kind;
    String action_node_name;
    ColumnIdentifiers correlated_column_identifiers;

    /// For LATERAL_JOIN kind: the join kind (LEFT, INNER, etc.)
    JoinKind lateral_join_kind = JoinKind::Left;
};

using CorrelatedSubqueries = std::vector<CorrelatedSubquery>;

struct CorrelatedSubtrees
{
    [[nodiscard]] bool notEmpty() const noexcept { return !subqueries.empty(); }

    void assertEmpty(std::string_view reason) const;

    CorrelatedSubqueries subqueries;
};

/// The referenced input subplan root shared by the correlated subqueries of one expression. Empty
/// until the first subquery fills it in, and only ever filled when the in-memory buffer is not used:
/// the buffer optimization rewrites the referenced step, so a buffered reference needs its own root.
struct SharedCorrelatedInputRoot
{
    QueryPlan::Node * node = nullptr;
};

void buildQueryPlanForCorrelatedSubquery(
    const PlannerContextPtr & planner_context,
    QueryPlan & query_plan,
    const CorrelatedSubquery & correlated_subquery,
    const SelectQueryOptions & select_query_options,
    SharedCorrelatedInputRoot * shared_input_root = nullptr);

/// Whether decorrelation in the query planned with `context` always buffers the outer input instead of cloning its plan.
bool correlatedSubqueryInputIsAlwaysBuffered(const ContextPtr & context);

}
