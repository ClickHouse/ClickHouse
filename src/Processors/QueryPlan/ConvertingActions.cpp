#include <Processors/QueryPlan/QueryPlan.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Settings.h>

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
    UnorderedMapWithMemoryTracking<std::string_view, std::string_view> plan_name_to_expected;
    for (const auto & elem : header)
    {
        if (plan_header.findByName(elem.name))
            continue;
        auto lower_cased_name = toLowerCopyASCII(elem.name);
        if (lower_cased_name == elem.name)
            continue;
        if (const auto * column = plan_header.findByName(lower_cased_name))
            plan_name_to_expected.emplace(column->name, elem.name);
    }

    if (plan_name_to_expected.empty())
        return;

    ActionsDAG rename_dag(plan_header.getColumnsWithTypeAndName());
    for (auto & output : rename_dag.getOutputs())
    {
        auto it = plan_name_to_expected.find(output->result_name);
        if (it != plan_name_to_expected.end())
            output = &rename_dag.addAlias(*output, String(it->second));
    }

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
