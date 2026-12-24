#include <Processors/QueryPlan/Streaming/hasUnboundedStream.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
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

        const SelectQueryInfo * query_info = nullptr;
        if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(node->step.get()))
            query_info = &source->getQueryInfo();
        else if (const auto * storage_source = typeid_cast<const ReadFromStorageStep *>(node->step.get()))
            query_info = &storage_source->getQueryInfo(); /// E.g. a `STREAM` from a `FileLog` table.

        if (query_info)
        {
            if (isUnboundedStream(query_info->table_expression_modifiers))
                return true;
        }
        else if (const auto * read_nothing = typeid_cast<const ReadNothingStep *>(node->step.get()))
        {
            if (isUnboundedStream(read_nothing->getTableExpressionModifiers()))
                return true;
        }

        nodes.insert(nodes.end(), node->children.begin(), node->children.end());
    }

    return false;
}

}
