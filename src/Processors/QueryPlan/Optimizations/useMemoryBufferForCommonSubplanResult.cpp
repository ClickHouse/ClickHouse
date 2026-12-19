
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/ChunkBuffer.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromCommonBufferStep.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>
#include <Processors/QueryPlan/SubqueryResultFilesSteps.h>
#include <Planner/Utils.h>


namespace DB
{

namespace ErrorCodes
{

extern const int LOGICAL_ERROR;

}

namespace QueryPlanOptimizations
{

CommonSubplanResult chooseCommonSubplanResult(const QueryPlan::Node & root, const QueryPlanOptimizationSettings & settings)
{
    if (settings.correlated_subqueries_result == CommonSubplanResult::Copies)
        return CommonSubplanResult::Copies;
    const auto result = settings.make_distributed_plan ? CommonSubplanResult::Files : CommonSubplanResult::MemoryBuffer;

    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (const auto * common_subplan = typeid_cast<const CommonSubplanStep *>(node->step.get()))
        {
            const auto planned = common_subplan->getPlannedResult();
            if (planned == CommonSubplanResult::Copies || (result == CommonSubplanResult::MemoryBuffer && planned != result))
                return CommonSubplanResult::Copies;
        }
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return result;
}

void useMemoryBufferForCommonSubplanResult(QueryPlan::Node & node, const QueryPlanOptimizationSettings & settings)
{
    auto * subplan_reference = typeid_cast<CommonSubplanReferenceStep *>(node.step.get());
    if (!subplan_reference)
        return;

    auto * subplan_reference_root = subplan_reference->getSubplanReferenceRoot();
    auto * common_subplan = typeid_cast<CommonSubplanStep *>(subplan_reference_root->step.get());
    if (!common_subplan)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Expected CommonSubplanReferenceStep to reference CommonSubplanStep, but got {}",
            subplan_reference_root->step->getName());

    auto columns_to_use = subplan_reference->extractColumnsToUse();

    auto common_buffer = std::make_shared<ChunkBuffer>();
    node.step = std::make_unique<ReadFromCommonBufferStep>(
        subplan_reference->getOutputHeader(),
        common_buffer,
        settings.max_threads);
    subplan_reference_root->step = std::make_unique<SaveSubqueryResultToBufferStep>(
        subplan_reference_root->step->getOutputHeader(),
        std::move(columns_to_use),
        common_buffer);
}

void useFilesForCommonSubplanResult(QueryPlan::Node & node, QueryPlan::Nodes & nodes, size_t & next_result_id)
{
    auto * subplan_reference = typeid_cast<CommonSubplanReferenceStep *>(node.step.get());
    if (!subplan_reference)
        return;

    auto * subplan_reference_root = subplan_reference->getSubplanReferenceRoot();
    size_t result_id = 0;
    if (const auto * common_subplan = typeid_cast<const CommonSubplanStep *>(subplan_reference_root->step.get()))
    {
        result_id = next_result_id++;
        subplan_reference_root->step = std::make_unique<SaveSubqueryResultToFilesStep>(common_subplan->getOutputHeader(), result_id);
    }
    else if (const auto * writer = typeid_cast<const SaveSubqueryResultToFilesStep *>(subplan_reference_root->step.get()))
    {
        /// Another reference to the same subplan already made the writer.
        result_id = writer->getResultId();
    }
    else
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Expected CommonSubplanReferenceStep to reference CommonSubplanStep, but got {}",
            subplan_reference_root->step->getName());
    }

    /// Every reader reads the full header of the files, the reference keeps the columns it uses.
    const auto & files_header = subplan_reference_root->step->getOutputHeader();
    auto & reader_node = nodes.emplace_back();
    reader_node.step = std::make_unique<ReadFromSubqueryResultFilesStep>(files_header, result_id);
    node.step = projectOnlyUsedColumns(files_header, subplan_reference->getColumnsToUse());
    node.children = {&reader_node};
}

}

}
