#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <Common/Exception.h>
#include <Common/StackWithMemoryTracking.h>
#include <Core/Block.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace QueryPlanOptimizations
{

namespace
{

using ColumnsToSubcolumns = IQueryPlanStep::ColumnsToSubcolumns;

struct SubcolumnsFrame
{
    QueryPlan::Node * node = nullptr;
    /// what the step above needs of the node
    ColumnsToSubcolumns needed;
    VectorWithMemoryTracking<ColumnsToSubcolumns> needed_of_children;
    /// what the children visited so far replaced
    VectorWithMemoryTracking<IQueryPlanStep::ReplacedColumns> replaced_in_children;
};

}

/** reads the subcolumns of a column in place of the whole column, where the plan uses nothing else of it
  *
  * example, tab is (id UInt64, t Tuple(a UInt64, b String)):
  *     SELECT t.a FROM (SELECT * FROM tab ORDER BY id LIMIT 2)
  *
  *           getNeededSubcolumns                     replaceColumnsWithSubcolumns
  *           goes down the plan                      comes back up
  *
  *                    {} |                                               9 ^ {}
  *                       v                                                 |
  *         +--------------------------------------------------------------------------------+
  *         | Expression          getSubcolumn(__table2.t, 'a')  =>  the input __table2.t.a  |
  *         +--------------------------------------------------------------------------------+
  *                       | 1                                             8 ^
  *       __table2.t: {a} |                                                 | __table2.t: {a -> __table2.t.a}
  *                       v                                                 |
  *         +--------------------------------------------------------------------------------+
  *         | Limit               [__table2.id, __table2.t]  =>  [__table2.id, __table2.t.a] |
  *         +--------------------------------------------------------------------------------+
  *                       | 2                                             7 ^
  *       __table2.t: {a} |                                                 | __table2.t: {a -> __table2.t.a}
  *                       v                                                 |
  *         +--------------------------------------------------------------------------------+
  *         | Sorting             by __table2.id, the same change of the header              |
  *         +--------------------------------------------------------------------------------+
  *                       | 3                                             6 ^
  *       __table2.t: {a} |                                                 | __table2.t: {a -> __table2.t.a}
  *                       v                                                 |
  *         +--------------------------------------------------------------------------------+
  *         | Expression          t AS __table2.t  =>  t.a AS __table2.t.a                   |
  *         +--------------------------------------------------------------------------------+
  *                       | 4                                             5 ^
  *                t: {a} |                                                 | t: {a -> t.a}
  *                       v                                                 |
  *         +--------------------------------------------------------------------------------+
  *         | ReadFromMergeTree   reads [id, t]  =>  reads [id, t.a]                         |
  *         +--------------------------------------------------------------------------------+
  *
  * 1-4  getNeededSubcolumns(needed): the step says which columns of its child may come as subcolumns only,
  *      needed is what the step above said about this step
  * 5    ReadFromMergeTree::replaceColumnsWithSubcolumns: the read takes t.a in place of t, if that is safe
  * 6-9  replaceColumnsWithSubcolumns(needed, replaced): the step gets what its child replaced, adapts to it,
  *      and says what it replaced in its own output; after each call the walker updates the input headers
  */
bool removeUnusedSubcolumns(QueryPlan::Node & root)
{
    StackWithMemoryTracking<SubcolumnsFrame> stack;
    const auto visit = [&](QueryPlan::Node & node, ColumnsToSubcolumns needed)
    {
        /// a step that takes nothing says nothing: its node may have fewer children than the step has inputs
        auto needed_of_children = node.step->getNeededSubcolumns(needed);
        if (needed_of_children.empty())
            needed_of_children.resize(node.children.size());
        else if (needed_of_children.size() != node.children.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Step {} needs subcolumns of {} children, it has {}", node.step->getName(), needed_of_children.size(), node.children.size());

        stack.emplace(&node, std::move(needed), std::move(needed_of_children));
    };

    /// a sink has no output header
    const auto header = root.step->hasOutputHeader() ? root.step->getOutputHeader() : nullptr;
    bool changed = false;
    visit(root, {});
    while (!stack.empty())
    {
        auto & frame = stack.top();
        auto & node = *frame.node;

        const size_t child = frame.replaced_in_children.size();
        if (child < node.children.size())
        {
            visit(*node.children[child], std::move(frame.needed_of_children[child]));
            continue;
        }

        SharedHeaders child_headers;
        child_headers.reserve(node.children.size());
        for (const auto * child_node : node.children)
            child_headers.push_back(child_node->step->getOutputHeader());

        auto replaced = node.step->replaceColumnsWithSubcolumns(frame.needed, frame.replaced_in_children, child_headers);
        for (size_t i = 0; i < node.children.size(); ++i)
            if (!frame.replaced_in_children[i].empty())
                node.step->updateInputHeader(node.children[i]->step->getOutputHeader(), i);

        changed |= !replaced.empty();
        stack.pop();
        if (!stack.empty())
            stack.top().replaced_in_children.push_back(std::move(replaced));
    }

    /// nobody above the root can take subcolumns, so its header must not change
    if (header)
        assertBlocksHaveEqualStructure(*root.step->getOutputHeader(), *header, "removeUnusedSubcolumns");
    return changed;
}

}
}
