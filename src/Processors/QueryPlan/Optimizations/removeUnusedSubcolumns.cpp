#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <Common/StackWithMemoryTracking.h>
#include <Core/Block.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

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
    VectorWithMemoryTracking<ColumnsToSubcolumns> replaced_in_children;
};

}

bool removeUnusedSubcolumns(QueryPlan::Node & root)
{
    StackWithMemoryTracking<SubcolumnsFrame> stack;
    const auto visit = [&](QueryPlan::Node & node, ColumnsToSubcolumns needed)
    {
        auto needed_of_children = node.step->getNeededSubcolumns(needed);
        needed_of_children.resize(node.children.size());
        stack.push({&node, std::move(needed), std::move(needed_of_children), {}});
    };

    const auto header = root.step->getOutputHeader();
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

        auto replaced = node.step->replaceColumnsWithSubcolumns(frame.needed, frame.replaced_in_children);
        for (size_t i = 0; i < node.children.size(); ++i)
            if (!frame.replaced_in_children[i].empty())
                node.step->updateInputHeader(node.children[i]->step->getOutputHeader(), i);

        changed |= !replaced.empty();
        stack.pop();
        if (!stack.empty())
            stack.top().replaced_in_children.push_back(std::move(replaced));
    }

    /// nothing above the root reads subcolumns in place of its columns
    assertBlocksHaveEqualStructure(*root.step->getOutputHeader(), *header, "removeUnusedSubcolumns");
    return changed;
}

}
}
