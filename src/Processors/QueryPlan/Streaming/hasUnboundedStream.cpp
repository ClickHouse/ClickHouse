#include <Processors/QueryPlan/Streaming/hasUnboundedStream.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

namespace DB
{

static bool isUnboundedStream(const std::optional<TableExpressionModifiers> & modifiers)
{
    return modifiers && modifiers->hasStream() && modifiers->getStreamSettings()->subscribe_for_updates;
}

bool hasUnboundedStream(const QueryPlan & query_plan)
{
    if (!query_plan.isInitialized())
        return false;

    VectorWithMemoryTracking<const QueryPlan::Node *> nodes{query_plan.getRootNode()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(node->step.get()))
        {
            if (isUnboundedStream(source->getQueryInfo().table_expression_modifiers))
                return true;
        }
        else if (const auto * read_nothing = typeid_cast<const ReadNothingStep *>(node->step.get()))
        {
            if (isUnboundedStream(read_nothing->getTableExpressionModifiers()))
                return true;
        }

        /// The read of an unbounded STREAM from the shards of a `Distributed` table.
        if (const auto * read_from_remote = dynamic_cast<const ReadFromRemote *>(node->step.get()); read_from_remote && read_from_remote->isUnboundedStream())
            return true;

        nodes.insert(nodes.end(), node->children.begin(), node->children.end());
    }

    return false;
}

}
