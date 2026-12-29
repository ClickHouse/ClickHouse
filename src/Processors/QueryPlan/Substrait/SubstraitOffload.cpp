#include <Processors/QueryPlan/Substrait/SubstraitOffload.h>

#if USE_SUBSTRAIT

#include <Interpreters/Context.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/Substrait/ReadFromSubstraitBackend.h>
#include <Processors/QueryPlan/Substrait/SubstraitSerializer.h>
#include <Storages/StorageFile.h>
#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/typeid_cast.h>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::QueryPlanOptimizations
{

namespace
{

using BlockingNodes = UnorderedSetWithMemoryTracking<const QueryPlan::Node *>;

struct Subtree
{
    QueryPlan::Node * root = nullptr;
    size_t step_count = 0;
};

/// Are we reading inside a `DEFINER` or `NONE` view? Its body does not run with the grants of the user who chose the backend.
bool readsWithOverriddenSQLSecurity(const ReadFromFile & read) { return read.getContext()->isSQLSecurityOverriddenBody(); }

Subtree findLargestOffloadableSubtree(QueryPlan::Node & node, const BlockingNodes & blocking_nodes)
{
    Subtree whole{.root = &node, .step_count = 1};
    Subtree largest_below;
    bool children_are_offloadable = true;
    for (auto * child : node.children)
    {
        const auto largest_in_child = findLargestOffloadableSubtree(*child, blocking_nodes);
        children_are_offloadable &= largest_in_child.root == child;
        whole.step_count += largest_in_child.step_count;
        if (largest_in_child.step_count > largest_below.step_count)
            largest_below = largest_in_child;
    }

    /// Of all reads, only `ReadFromFile` can go to the backend, and the serializer accepts it only for a Parquet file.
    const bool is_read = node.children.empty();
    const auto * file_read = typeid_cast<const ReadFromFile *>(node.step.get());
    const bool read_is_offloadable = file_read && !readsWithOverriddenSQLSecurity(*file_read);
    const bool node_is_offloadable = (!is_read || read_is_offloadable) && !blocking_nodes.contains(&node);
    return node_is_offloadable && children_are_offloadable ? whole : largest_below;
}

const SourceStepWithFilter & firstRead(const QueryPlan::Node & node)
{
    return node.children.empty() ? dynamic_cast<const SourceStepWithFilter &>(*node.step) : firstRead(*node.children.front());
}

void collectFiles(const QueryPlan::Node & node, ReadFromSubstraitBackend::Files & files)
{
    if (node.children.empty())
    {
        const auto & storage = typeid_cast<const ReadFromFile &>(*node.step).getStorageSnapshot()->storage;
        files.push_back(std::static_pointer_cast<const StorageFile>(storage.shared_from_this()));
    }
    for (const auto * child : node.children)
        collectFiles(*child, files);
}

}

void applySubstraitOffload(QueryPlan::Node & root, const QueryPlanOptimizationSettings & settings)
{
    auto plan = convertQueryPlanToSubstrait(root, settings.max_expanded_ast_elements);

    BlockingNodes blocking_nodes;
    if (!plan)
        for (const auto & blocking_step : plan.error())
            blocking_nodes.insert(blocking_step.node);

    /// One subtree per plan, so data crosses between ClickHouse and the backend once in each direction.
    const auto subtree = findLargestOffloadableSubtree(root, blocking_nodes);
    if (!subtree.root)
        return;

    if (subtree.root != &root)
        plan = convertQueryPlanToSubstrait(*subtree.root, settings.max_expanded_ast_elements);
    if (!plan)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The Substrait serializer found no blocking step under {}, but did not convert it on its own",
            subtree.root->step->getName());

    /// The context of a read is the context of the query it belongs to.
    const auto context = firstRead(*subtree.root).getContext();

    const auto backend = NamedCollectionFactory::instance().get(settings.substrait_backend, context);

    ReadFromSubstraitBackend::Files files;
    collectFiles(*subtree.root, files);

    auto step = std::make_unique<ReadFromSubstraitBackend>(
        subtree.root->step->getOutputHeader(), std::move(*plan), backend->get<String>("url"), context, std::move(files));
    step->setStepDescription(fmt::format("{} steps absorbed", subtree.step_count), settings.max_step_description_length);

    subtree.root->step = std::move(step);
    subtree.root->children.clear();
}

}

#endif
