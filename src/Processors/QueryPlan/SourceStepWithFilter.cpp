#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Formats/FormatSettings.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <IO/Operators.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Context.h>
#include <Common/JSONBuilder.h>

namespace DB
{

namespace ErrorCodes
{
extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
}

Block SourceStepWithFilter::applyPrewhereActions(Block block, const FilterDAGInfoPtr & row_level_filter, const PrewhereInfoPtr & prewhere_info)
{
    if (row_level_filter)
    {
        block = row_level_filter->actions.updateHeader(block);
        auto & row_level_column = block.getByName(row_level_filter->column_name);
        if (!row_level_column.type->canBeUsedInBooleanContext())
        {
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
                "Invalid type for filter in PREWHERE: {}",
                row_level_column.type->getName());
        }

        if (row_level_filter->do_remove_column)
            block.erase(row_level_filter->column_name);
    }

    if (prewhere_info)
    {
        {
            block = prewhere_info->prewhere_actions.updateHeader(block);

            auto & prewhere_column = block.getByName(prewhere_info->prewhere_column_name);
            if (!prewhere_column.type->canBeUsedInBooleanContext())
            {
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
                    "Invalid type for filter in PREWHERE: {}",
                    prewhere_column.type->getName());
            }

            if (prewhere_info->remove_prewhere_column)
            {
                block.erase(prewhere_info->prewhere_column_name);
            }
            else if (prewhere_info->need_filter)
            {
                if (const auto * type = typeid_cast<const DataTypeNullable *>(prewhere_column.type.get()); type && type->onlyNull())
                {
                    prewhere_column.column = prewhere_column.type->createColumnConst(block.rows(), Null());
                }
                else
                {
                    WhichDataType which(removeNullable(recursiveRemoveLowCardinality(prewhere_column.type)));

                    if (which.isNativeInt() || which.isNativeUInt())
                        prewhere_column.column = prewhere_column.type->createColumnConst(block.rows(), 1u)->convertToFullColumnIfConst();
                    else if (which.isFloat())
                        prewhere_column.column = prewhere_column.type->createColumnConst(block.rows(), 1.0f)->convertToFullColumnIfConst();
                    else
                        throw Exception(
                            ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
                            "Illegal type {} of column for filter",
                            prewhere_column.type->getName());
                }
            }
        }
    }

    return block;
}

void SourceStepWithFilterBase::applyFilters(ActionDAGNodes added_filter_nodes)
{
    auto dag = ActionsDAG::buildFilterActionsDAG(added_filter_nodes.nodes, {});
    filter_actions_dag = dag ? std::make_shared<const ActionsDAG>(std::move(*dag)) : nullptr;
}

void SourceStepWithFilter::applyFilters(ActionDAGNodes added_filter_nodes)
{
    auto dag = ActionsDAG::buildFilterActionsDAG(added_filter_nodes.nodes, query_info.buildNodeNameToInputNodeColumn());
    filter_actions_dag = dag ? std::make_shared<const ActionsDAG>(std::move(*dag)) : nullptr;
}

void SourceStepWithFilter::updatePrewhereInfo(const PrewhereInfoPtr & prewhere_info_value)
{
    query_info.prewhere_info = prewhere_info_value;
    output_header = std::make_shared<const Block>(applyPrewhereActions(
        storage_snapshot->getSampleBlockForColumns(required_source_columns),
        query_info.row_level_filter,
        query_info.prewhere_info));
}

void SourceStepWithFilter::describeRowLevelFilter(const FilterDAGInfo & filter, FormatSettings & format_settings, const std::string & prefix)
{
    auto row_level_steps = getRowLevelFilterSteps(filter);
    for (size_t step_index = 0; step_index < row_level_steps.size(); ++step_index)
    {
        const auto & row_level_step = row_level_steps[step_index];
        const String title = row_level_steps.size() > 1 && step_index == 0 ? "Row level filter (row policy)" : "Row level filter";
        const auto pretty_expression = format_settings.pretty
            ? QueryPlanFormat::formatColumnPretty(row_level_step.column_name, format_settings.pretty_names) : String{};

        if (!format_settings.pretty || !pretty_expression.empty())
        {
            format_settings.out << prefix << title << '\n';
            format_settings.out << prefix << title << " column: " << (format_settings.pretty ? pretty_expression : row_level_step.column_name);
            if (!format_settings.pretty && row_level_step.do_remove_column)
                format_settings.out << " (removed)";
            format_settings.out << '\n';
        }

        if (format_settings.pretty)
        {
            const auto annotation = QueryPlanFormat::getColumnAnnotation(row_level_step.column_name, format_settings);
            if (!annotation.empty())
                format_settings.out << prefix << annotation << '\n';
        }

        if (!format_settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(row_level_step.actions.clone());
            expression->describeActions(format_settings.out, prefix);
        }
    }
}

void SourceStepWithFilter::describeRowLevelFilter(const FilterDAGInfo & filter, JSONBuilder::JSONMap & map)
{
    auto row_level_steps = getRowLevelFilterSteps(filter);
    for (size_t step_index = 0; step_index < row_level_steps.size(); ++step_index)
    {
        const auto & row_level_step = row_level_steps[step_index];
        const String title = row_level_steps.size() > 1 && step_index == 0 ? "Row level filter (row policy)" : "Row level filter";
        std::unique_ptr<JSONBuilder::JSONMap> row_level_filter_map = std::make_unique<JSONBuilder::JSONMap>();
        row_level_filter_map->add(title + " column", row_level_step.column_name);
        auto expression = std::make_shared<ExpressionActions>(row_level_step.actions.clone());
        row_level_filter_map->add(title + " expression", expression->toTree());

        map.add(title, std::move(row_level_filter_map));
    }
}

void SourceStepWithFilter::describeActions(FormatSettings & format_settings) const
{
    std::string prefix = format_settings.detail_prefix;

    if (format_settings.pretty)
        QueryPlanFormat::formatOutputColumns(format_settings.pretty_names, format_settings.out, *this, prefix);

    if (!format_settings.pretty && (query_info.prewhere_info || query_info.row_level_filter))
    {
        format_settings.out << prefix << "Prewhere info" << '\n';
        if (query_info.prewhere_info)
            format_settings.out << prefix << "Need filter: " << query_info.prewhere_info->need_filter << '\n';

        prefix.push_back(format_settings.indent_char);
        prefix.push_back(format_settings.indent_char);
    }

    if (query_info.prewhere_info)
    {
        const auto pretty_expression = format_settings.pretty
            ? QueryPlanFormat::formatColumnPretty(query_info.prewhere_info->prewhere_column_name, format_settings.pretty_names) : String{};

        if (!format_settings.pretty || !pretty_expression.empty())
        {
            format_settings.out << prefix << "Prewhere filter" << '\n';
            format_settings.out << prefix << "Prewhere filter column: " << (format_settings.pretty ? pretty_expression : query_info.prewhere_info->prewhere_column_name);
            if (!format_settings.pretty && query_info.prewhere_info->remove_prewhere_column)
                format_settings.out << " (removed)";
            format_settings.out << '\n';
        }

        if (format_settings.pretty)
        {
            const auto annotation = QueryPlanFormat::getColumnAnnotation(query_info.prewhere_info->prewhere_column_name, format_settings);
            if (!annotation.empty())
                format_settings.out << prefix << annotation << '\n';
        }

        if (!format_settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(query_info.prewhere_info->prewhere_actions.clone());
            expression->describeActions(format_settings.out, prefix);
        }
    }

    if (query_info.row_level_filter)
        describeRowLevelFilter(*query_info.row_level_filter, format_settings, prefix);
}

void SourceStepWithFilter::describeActions(JSONBuilder::JSONMap & map) const
{
    std::unique_ptr<JSONBuilder::JSONMap> prewhere_info_map;
    if (query_info.prewhere_info || query_info.row_level_filter)
    {
        prewhere_info_map = std::make_unique<JSONBuilder::JSONMap>();
        if (query_info.prewhere_info)
            prewhere_info_map->add("Need filter", query_info.prewhere_info->need_filter);
    }

    if (query_info.prewhere_info)
    {
        std::unique_ptr<JSONBuilder::JSONMap> prewhere_filter_map = std::make_unique<JSONBuilder::JSONMap>();
        prewhere_filter_map->add("Prewhere filter column", query_info.prewhere_info->prewhere_column_name);
        prewhere_filter_map->add("Prewhere filter remove filter column", query_info.prewhere_info->remove_prewhere_column);
        auto expression = std::make_shared<ExpressionActions>(query_info.prewhere_info->prewhere_actions.clone());
        prewhere_filter_map->add("Prewhere filter expression", expression->toTree());

        prewhere_info_map->add("Prewhere filter", std::move(prewhere_filter_map));
    }

    if (query_info.row_level_filter)
        describeRowLevelFilter(*query_info.row_level_filter, *prewhere_info_map);

    if (prewhere_info_map)
        map.add("Prewhere info", std::move(prewhere_info_map));
}

}
