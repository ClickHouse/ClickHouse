#include <Processors/Formats/Impl/Vortex/VortexScanPlanner.h>

#if USE_VORTEX

#include <Core/Settings.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/Vortex/VortexExpressionConverter.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Common/Exception.h>
#include <Formats/ColumnNameMaps.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <Common/UnorderedSetWithMemoryTracking.h>

#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/predicate.hpp>

#include <vortex_ffi.h>

namespace ProfileEvents
{
extern const Event VortexFilterPushdownConjunctsPushed;
extern const Event VortexFilterPushdownConjunctsDropped;
extern const Event VortexTopKFilterPushdown;
}

namespace DB
{
namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}
namespace Setting
{
extern const SettingsDateTimeInputFormat cast_string_to_date_time_mode;
}
}

namespace DB::Vortex
{

namespace
{

/// Translates the filter DAG into a Vortex expression: NOTs are pushed into the atoms first, then
/// every top-level conjunct is translated on its own, and the ones that do not translate are
/// dropped - the scan may keep more rows than the condition, never fewer, and ClickHouse reapplies
/// the full WHERE afterwards.
VortexExpressionPtr buildFilter(
    const Block & header,
    const ArrowIPC::ArrowSchema & file_schema,
    const FormatFilterInfo & filter_info,
    const FormatSettings & format_settings,
    VortexScanPlan & plan)
{
    ContextPtr context = filter_info.context.lock();
    if (!context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");

    ActionsDAGWithInversionPushDown inverted(filter_info.filter_actions_dag->getOutputs().front(), context, /* boolean_context */ true);
    if (!inverted.predicate)
        return nullptr;

    /// The top-level conjuncts, in their original order.
    VectorWithMemoryTracking<const ActionsDAG::Node *> conjuncts;
    VectorWithMemoryTracking<const ActionsDAG::Node *> stack{inverted.predicate};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        RPNBuilderTreeNode tree_node(node, context);
        if (auto function_node = tree_node.toFunctionNodeOrNull(); function_node && function_node->getFunctionName() == "and")
        {
            for (size_t i = function_node->getArgumentsSize(); i > 0; --i)
                stack.push_back(function_node->getArgumentAt(i - 1).getDAGNode());
            continue;
        }
        conjuncts.push_back(node);
    }

    /// With a per-file column mapper (data lake schema evolution) the header and the file use the
    /// names of the schema the file was written under, while the filter uses the current names.
    /// Both mappers know the field ids, which is how a current name finds the file's one.
    std::optional<ColumnNameMap> file_column_names;
    if (filter_info.current_schema_column_mapper && filter_info.column_mapper)
    {
        file_column_names.emplace();
        const auto & file_names_by_field_id = filter_info.column_mapper->getFieldIdToClickHouseName();
        for (const auto & [name, field_id] : filter_info.current_schema_column_mapper->getStorageColumnEncoding())
            if (auto it = file_names_by_field_id.find(field_id); it != file_names_by_field_id.end())
                file_column_names->emplace(name, it->second);
    }

    /// The same as `ComparisonParams` of the comparisons in the filter.
    FormatSettings comparison_format_settings = getFormatSettings(context);
    comparison_format_settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];

    VortexExpressionConverter converter(
        header, file_schema, format_settings, comparison_format_settings, file_column_names ? &*file_column_names : nullptr);
    VortexExpressionPtr filter;
    for (const auto * conjunct : conjuncts)
    {
        auto expression = converter.tryConvert(RPNBuilderTreeNode(conjunct, context), /* allow_widening */ true);
        if (!expression)
            continue;
        ++plan.filter_conjuncts_pushed;
        if (filter)
            filter = buildVortexExpression(vortex_ffi_expr_and, filter.get(), expression.get());
        else
            filter = std::move(expression);
    }
    plan.filter_conjuncts_total = conjuncts.size();
    return filter;
}

}

VortexScanPlan planVortexScan(
    const Block & header,
    const ArrowIPC::ArrowSchema & file_schema,
    const FormatFilterInfo * filter_info,
    const FormatSettings & format_settings,
    const LoggerPtr & log)
{
    VortexScanPlan plan;

    /// Request the header's columns that the file actually has; the rest are filled with default
    /// values, and if none is left there is no scan at all, only a row count.
    ///
    /// A header entry can also name a subcolumn, `name.sub`, which `ArrowIPC::buildChunk` can only
    /// extract once the whole field `name` has been read - hence the second name per column, and a third when `name` has a dot.
    /// With case-insensitive matching all fields equal to the name up to case are read, `ArrowIPC::buildChunk` picks one.
    const bool case_insensitive = format_settings.arrow.case_insensitive_column_matching;
    auto normalize = [&](std::string_view name)
    {
        std::string result(name);
        if (case_insensitive)
            boost::to_lower(result);
        return result;
    };
    UnorderedSetWithMemoryTracking<std::string> added_column_names;
    UnorderedSetWithMemoryTracking<std::string> file_field_names;
    for (const auto & field : file_schema.fields)
        file_field_names.insert(normalize(field.name));
    auto in_file = [&](std::string_view name) { return file_field_names.contains(normalize(name)); };
    auto add_column_name = [&](const std::string & name)
    {
        for (const auto & field : file_schema.fields)
            if ((case_insensitive ? boost::iequals(field.name, name) : field.name == name) && added_column_names.emplace(field.name).second)
                plan.column_names.push_back(field.name);
    };
    for (const auto & column : header)
    {
        add_column_name(column.name);
        add_column_name(Nested::extractTableName(column.name));
        if (!in_file(column.name))
            if (const auto nested_names = Nested::tryGetColumnAndSubcolumnPair(column.name, in_file))
                add_column_name(String(nested_names->first));
    }

    if (filter_info)
        plan.rows_to_read = filter_info->rows_to_read.get();

    const bool push_down = !plan.column_names.empty() && format_settings.vortex.filter_push_down && filter_info;
    if (push_down && filter_info->filter_actions_dag)
    {
        plan.filter = buildFilter(header, file_schema, *filter_info, format_settings, plan);
        ProfileEvents::increment(ProfileEvents::VortexFilterPushdownConjunctsPushed, plan.filter_conjuncts_pushed);
        ProfileEvents::increment(
            ProfileEvents::VortexFilterPushdownConjunctsDropped, plan.filter_conjuncts_total - plan.filter_conjuncts_pushed);
    }

    if (push_down && filter_info->top_k_filter)
    {
        /// The threshold is a value of the sort column's type, no string is parsed.
        VortexExpressionConverter converter(header, file_schema, format_settings, format_settings);
        if (auto threshold = converter.tryConvertTopKThreshold(*filter_info->top_k_filter))
        {
            ProfileEvents::increment(ProfileEvents::VortexTopKFilterPushdown);
            plan.filter = plan.filter ? buildVortexExpression(vortex_ffi_expr_and, plan.filter.get(), threshold.get()) : std::move(threshold);
            plan.has_top_k_threshold = true;
        }
    }

    LOG_TEST(
        log,
        "Vortex scan plan: columns [{}], filter: {} ({} of {} conjuncts pushed)",
        fmt::join(plan.column_names, ", "),
        vortexExpressionToString(plan.filter.get()),
        plan.filter_conjuncts_pushed,
        plan.filter_conjuncts_total);

    return plan;
}

}

#endif
