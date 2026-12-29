#include <Processors/QueryPlan/QueryPlan.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>

#include <optional>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

/// A local plan standing in for a shard applies `enable_case_insensitive_syntax`, so it lower-cases its result names.
/// Rename those columns to the names `header` expects, so the conversion by name below finds them.
static void renameLowerCasedColumns(QueryPlan & plan, const Block & header, const ContextPtr & context)
{
    if (!context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        return;

    const auto & plan_header = *plan.getCurrentHeader();

    /// Match each `header` element to a plan column: the exact name first, then the lower-cased name, counting
    /// occurrences so repeated names read distinct plan columns, like `adaptBlockStructure` does for a remote shard.
    UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<size_t>> plan_positions_by_name;
    for (size_t i = 0; i < plan_header.columns(); ++i)
        plan_positions_by_name[plan_header.getByPosition(i).name].push_back(i);

    VectorWithMemoryTracking<std::optional<size_t>> source_positions;
    source_positions.reserve(header.columns());
    bool any_rename = false;
    {
        UnorderedMapWithMemoryTracking<std::string_view, size_t> occurrences;
        for (const auto & elem : header)
        {
            auto it = plan_positions_by_name.find(elem.name);
            String lower_cased_name;
            if (it == plan_positions_by_name.end())
            {
                lower_cased_name = toLowerCopyASCII(elem.name);
                it = plan_positions_by_name.find(lower_cased_name);
            }
            if (it == plan_positions_by_name.end())
            {
                source_positions.emplace_back();
                continue;
            }
            size_t & num_occurrences = occurrences[it->first];
            const size_t occurrence = num_occurrences;
            ++num_occurrences;
            const size_t position = it->second[std::min(occurrence, it->second.size() - 1)];
            source_positions.emplace_back(position);
            if (plan_header.getByPosition(position).name != elem.name)
                any_rename = true;
        }
    }

    if (!any_rename)
        return;

    ActionsDAG rename_dag(plan_header.getColumnsWithTypeAndName());
    const auto original_outputs = rename_dag.getOutputs();
    ActionsDAG::NodeRawConstPtrs new_outputs;
    new_outputs.reserve(header.columns());
    for (size_t i = 0; i < header.columns(); ++i)
    {
        if (!source_positions[i])
            continue;
        const auto * node = original_outputs[*source_positions[i]];
        const auto & expected_name = header.getByPosition(i).name;
        if (node->result_name != expected_name)
            node = &rename_dag.addAlias(*node, expected_name);
        new_outputs.push_back(node);
    }
    rename_dag.getOutputs() = std::move(new_outputs);

    plan.addStep(std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(rename_dag)));
}

void addConvertingActions(QueryPlan & plan, const Block & header, const ContextPtr & context);
void addConvertingActions(QueryPlan & plan, const Block & header, const ContextPtr & context)
{
    if (blocksHaveEqualStructure(*plan.getCurrentHeader(), header))
        return;

    renameLowerCasedColumns(plan, header, context);

    auto mode = ActionsDAG::MatchColumnsMode::Name;

    auto get_converting_dag = [mode, context](const Block & block_, const Block & header_)
    {
        /// Convert header structure to expected.
        /// Also we ignore constants from result and replace it with constants from header.
        /// It is needed for functions like `now64()` or `randConstant()` because their values may be different.
        return ActionsDAG::makeConvertingActions(
            block_.getColumnsWithTypeAndName(),
            header_.getColumnsWithTypeAndName(),
            mode,
            context,
            true);
    };

    auto convert_actions_dag = get_converting_dag(*plan.getCurrentHeader(), header);
    auto converting = std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(convert_actions_dag));
    plan.addStep(std::move(converting));
}

}
