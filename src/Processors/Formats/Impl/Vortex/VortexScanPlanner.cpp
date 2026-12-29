#include <Processors/Formats/Impl/Vortex/VortexScanPlanner.h>

#if USE_VORTEX

#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Core/Settings.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Formats/Impl/Vortex/VortexExpressionConverter.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/RPNBuilder.h>
#include <Common/Exception.h>
#include <Formats/ColumnNameMaps.h>
#include <Storages/SelectQueryInfo.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <fmt/ranges.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/algorithm/string/case_conv.hpp>

#include <vortex_ffi.h>

namespace ProfileEvents
{
extern const Event VortexFilterPushdownConjunctsPushed;
extern const Event VortexFilterPushdownConjunctsDropped;
extern const Event VortexTopKFilterPushdown;
extern const Event VortexPrewhereConjunctsPushed;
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

/// The file fields to read for the header, in header order.
VectorWithMemoryTracking<std::string>
planColumns(const Block & header, const ArrowIPC::ArrowSchema & file_schema, const FormatSettings & format_settings)
{
    const bool case_insensitive = format_settings.arrow.case_insensitive_column_matching;
    auto normalize = [&](std::string name)
    {
        if (case_insensitive)
            boost::to_lower(name);
        return name;
    };
    UnorderedMapWithMemoryTracking<std::string, VectorWithMemoryTracking<std::string>> fields_by_name;
    for (const auto & field : file_schema.fields)
        fields_by_name[normalize(field.name)].push_back(field.name);

    VectorWithMemoryTracking<std::string> column_names;
    UnorderedSetWithMemoryTracking<std::string> added_column_names;
    auto add_column_name = [&](const std::string & name)
    {
        auto it = fields_by_name.find(normalize(name));
        if (it == fields_by_name.end())
            return false;
        for (const auto & field_name : it->second)
            if (added_column_names.emplace(field_name).second)
                column_names.push_back(field_name);
        return true;
    };
    for (const auto & column : header)
    {
        if (add_column_name(column.name))
            continue;
        /// A subcolumn is extracted from its whole field, a prefix of the name: every such field is read, because only
        /// the decoded type tells which one has the subcolumn.
        for (const auto & [field_name, _] : Nested::getAllColumnAndSubcolumnPairs(column.name))
            add_column_name(String(field_name));
    }
    return column_names;
}

void addConjunct(VortexScanPlan & plan, VortexExpressionPtr conjunct)
{
    plan.filter = plan.filter ? buildVortexExpression(vortex_ffi_expr_and, plan.filter.get(), conjunct.get()) : std::move(conjunct);
}

/// Translates the conditions of the query over the header and the inputs of the row policy and PREWHERE.
class ConditionConverter
{
public:
    ConditionConverter(
        const Block & header,
        const ArrowIPC::ArrowSchema & file_schema,
        const FormatFilterInfo & filter_info,
        const FormatSettings & format_settings)
        : context(lockContext(filter_info))
        , inputs(FormatFilterInfo::buildKeyConditionInputs(header, filter_info.prewhere_info, filter_info.row_level_filter))
        , file_column_names(fileColumnNames(filter_info))
        , comparison_format_settings(comparisonFormatSettings(context))
        , converter(inputs, file_schema, format_settings, comparison_format_settings, file_column_names ? &*file_column_names : nullptr)
    {
    }

    /// Null if `node` does not translate.
    [[nodiscard]] VortexExpressionPtr convert(const ActionsDAG::Node & node, bool allow_widening) const
    {
        return converter.tryConvert(RPNBuilderTreeNode(&node, context), allow_widening);
    }

    const ContextPtr context;

private:
    static ContextPtr lockContext(const FormatFilterInfo & filter_info)
    {
        ContextPtr context = filter_info.context.lock();
        if (!context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");
        return context;
    }

    /// With a per-file column mapper (data lake schema evolution) the header and the file use the
    /// names of the schema the file was written under, while the filter uses the current names.
    /// Both mappers know the field ids, which is how a current name finds the file's one.
    static std::optional<ColumnNameMap> fileColumnNames(const FormatFilterInfo & filter_info)
    {
        if (!filter_info.current_schema_column_mapper || !filter_info.column_mapper)
            return std::nullopt;
        ColumnNameMap file_column_names;
        const auto & file_names_by_field_id = filter_info.column_mapper->getFieldIdToClickHouseName();
        for (const auto & [name, field_id] : filter_info.current_schema_column_mapper->getStorageColumnEncoding())
            if (auto it = file_names_by_field_id.find(field_id); it != file_names_by_field_id.end())
                file_column_names.emplace(name, it->second);
        return file_column_names;
    }

    /// The same as `ComparisonParams` of the comparisons in the filter.
    static FormatSettings comparisonFormatSettings(const ContextPtr & context)
    {
        FormatSettings settings = getFormatSettings(context);
        settings.date_time_input_format = context->getSettingsRef()[Setting::cast_string_to_date_time_mode];
        return settings;
    }

    const Block inputs;
    const std::optional<ColumnNameMap> file_column_names;
    const FormatSettings comparison_format_settings;
    const VortexExpressionConverter converter;
};

/// Pushes the conjuncts of the row policy and PREWHERE that translate exactly. The rest become steps that ClickHouse
/// evaluates on the rows of the scan.
void planFilterSteps(
    const ConditionConverter & converter,
    const Block & header,
    const FormatFilterInfo & filter_info,
    bool push_down,
    UnorderedSetWithMemoryTracking<String> & exact_conjuncts,
    VortexScanPlan & plan)
{
    auto add_step = [&](const ActionsDAG & dag, const String & column_name, bool filter, bool remove_column)
    {
        const auto * filter_node = &dag.findInOutputs(column_name);
        ActionsDAG::NodeRawConstPtrs residual;
        bool pushed = false;
        if (filter && push_down)
        {
            for (const auto * atom : ActionsDAG::extractConjunctionAtomsInWrittenOrder(filter_node))
            {
                /// A constant stands for the row policy in the step after it, see `getRowLevelFilterSteps`.
                if (atom->column && ConstantFilterDescription(*atom->column).always_true)
                {
                    pushed = true;
                    continue;
                }
                ActionsDAGWithInversionPushDown inverted(atom, converter.context, /* boolean_context */ true);
                auto expression = inverted.predicate ? converter.convert(*inverted.predicate, /* allow_widening */ false) : nullptr;
                if (!expression)
                {
                    residual.push_back(atom);
                    continue;
                }
                pushed = true;
                ++plan.exact_conjuncts;
                exact_conjuncts.insert(vortexExpressionToString(expression.get()));
                addConjunct(plan, std::move(expression));
            }
        }

        ActionsDAG::NodeMapping copies;
        ActionsDAG step_dag = dag.clone(copies);
        String step_column = column_name;
        /// The step filters only by the conjuncts the scan does not apply.
        if (pushed)
        {
            auto & outputs = step_dag.getOutputs();
            if (remove_column)
                std::erase(outputs, copies.at(filter_node));
            filter = !residual.empty();
            if (filter)
            {
                ActionsDAG::NodeRawConstPtrs children;
                for (const auto * atom : residual)
                    children.push_back(copies.at(atom));
                const auto * node = children.size() == 1
                    ? children.front()
                    : &step_dag.addFunction(FunctionFactory::instance().get("and", converter.context), std::move(children), {});
                if (!std::ranges::contains(outputs, node))
                    outputs.push_back(node);
                step_column = node->result_name;
            }
            step_dag.removeUnusedActions();
            if (!filter && std::ranges::all_of(outputs, [](const auto * output) { return output->type == ActionsDAG::ActionType::INPUT; }))
                return;
        }
        auto actions = std::make_shared<ExpressionActions>(std::move(step_dag), ExpressionActionsSettings(converter.context));
        plan.filter_steps.push_back({std::move(actions), std::move(step_column), filter});
    };

    if (const auto & row_level_filter = filter_info.row_level_filter)
        for (const auto & step : getRowLevelFilterSteps(*row_level_filter))
            add_step(step.actions, step.column_name, /* filter */ true, step.do_remove_column);
    if (const auto & prewhere_info = filter_info.prewhere_info)
        add_step(
            prewhere_info->prewhere_actions,
            prewhere_info->prewhere_column_name,
            prewhere_info->need_filter,
            prewhere_info->remove_prewhere_column);

    for (const auto & step : plan.filter_steps)
        for (const auto & input : step.actions->getRequiredColumnsWithTypes())
            if (!header.has(input.name) && !std::ranges::contains(plan.step_inputs, input.name, &NameAndTypePair::name))
                plan.step_inputs.push_back(input);
}

/// Pushes the conjuncts of WHERE that translate, except those pushed exactly already. ClickHouse applies the whole WHERE again.
void planFilter(
    const ConditionConverter & converter,
    const ActionsDAG & filter_dag,
    const UnorderedSetWithMemoryTracking<String> & exact_conjuncts,
    VortexScanPlan & plan)
{
    ActionsDAGWithInversionPushDown inverted(filter_dag.getOutputs().front(), converter.context, /* boolean_context */ true);
    if (!inverted.predicate)
        return;

    const auto conjuncts = ActionsDAG::extractConjunctionAtomsInWrittenOrder(inverted.predicate);
    for (const auto * conjunct : conjuncts)
    {
        auto expression = converter.convert(*conjunct, /* allow_widening */ true);
        if (!expression)
            continue;
        ++plan.filter_conjuncts_pushed;
        if (!exact_conjuncts.contains(vortexExpressionToString(expression.get())))
            addConjunct(plan, std::move(expression));
    }
    plan.filter_conjuncts_total = conjuncts.size();

    ProfileEvents::increment(ProfileEvents::VortexFilterPushdownConjunctsPushed, plan.filter_conjuncts_pushed);
    ProfileEvents::increment(
        ProfileEvents::VortexFilterPushdownConjunctsDropped, plan.filter_conjuncts_total - plan.filter_conjuncts_pushed);
}

/// Adds the threshold of `ORDER BY ... LIMIT` to the filter.
void planTopK(
    const Block & header,
    const ArrowIPC::ArrowSchema & file_schema,
    const FormatTopKFilterInfo & top_k_filter,
    const FormatSettings & format_settings,
    VortexScanPlan & plan)
{
    VortexExpressionConverter converter(header, file_schema, format_settings, format_settings);
    auto threshold = converter.tryConvertTopKThreshold(top_k_filter);
    if (!threshold)
        return;
    ProfileEvents::increment(ProfileEvents::VortexTopKFilterPushdown);
    addConjunct(plan, std::move(threshold));
    plan.has_top_k_threshold = true;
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
    if (filter_info)
        plan.rows_to_read = filter_info->rows_to_read.get();

    const bool has_steps = filter_info && (filter_info->prewhere_info || filter_info->row_level_filter);
    std::optional<ConditionConverter> converter;
    if (has_steps || (filter_info && filter_info->filter_actions_dag))
        converter.emplace(header, file_schema, *filter_info, format_settings);

    /// A step that depends on the set of rows it sees gets all of them, as in `hasRowDependentFilters`.
    using QueryPlanOptimizations::hasRowDependentFunctions;
    const bool steps_depend_on_rows = filter_info
        && ((filter_info->row_level_filter && hasRowDependentFunctions(filter_info->row_level_filter->actions))
            || (filter_info->prewhere_info && hasRowDependentFunctions(filter_info->prewhere_info->prewhere_actions)));
    const bool push_down = format_settings.vortex.filter_push_down && filter_info && !steps_depend_on_rows;
    UnorderedSetWithMemoryTracking<String> exact_conjuncts;
    if (has_steps)
        planFilterSteps(*converter, header, *filter_info, push_down, exact_conjuncts, plan);

    Block read_header = header;
    for (const auto & input : plan.step_inputs)
        read_header.insert({input.type->createColumn(), input.type, input.name});
    plan.column_names = planColumns(read_header, file_schema, format_settings);

    /// No columns and no filter means no scan, only a row count.
    const bool has_scan = !plan.column_names.empty() || plan.filter || !plan.filter_steps.empty();
    if (has_scan && push_down && filter_info->filter_actions_dag)
        planFilter(*converter, *filter_info->filter_actions_dag, exact_conjuncts, plan);
    if (has_scan && push_down && filter_info->top_k_filter)
        planTopK(header, file_schema, *filter_info->top_k_filter, format_settings, plan);

    ProfileEvents::increment(ProfileEvents::VortexPrewhereConjunctsPushed, plan.exact_conjuncts);

    LOG_TEST(
        log,
        "Vortex scan plan: columns [{}], filter: {} ({} of {} conjuncts pushed, {} exact), {} filter steps",
        fmt::join(plan.column_names, ", "),
        vortexExpressionToString(plan.filter.get()),
        plan.filter_conjuncts_pushed,
        plan.filter_conjuncts_total,
        plan.exact_conjuncts,
        plan.filter_steps.size());

    return plan;
}

}

#endif
