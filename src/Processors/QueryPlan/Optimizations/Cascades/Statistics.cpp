#include <mutex>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <Common/VectorWithMemoryTracking.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Functions/IFunction.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/IDataType.h>
#include <IO/Operators.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Cascades/OptimizerDefaults.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsUtils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <base/defines.h>
#include <boost/algorithm/string/split.hpp>


namespace DB
{

void ExpressionStatistics::dump(WriteBuffer & out) const
{
    out << "estimated_rows: " << estimated_row_count
        << " min_rows: " << min_row_count
        << " max_rows: " << max_row_count
        << " estimated_bytes_per_row: " << estimated_bytes_per_row;
    if (physical_read_bytes > 0)
        out << " physical_read_bytes: " << physical_read_bytes;
    if (physical_filter_read_bytes > 0)
        out << " physical_filter_read_bytes: " << physical_filter_read_bytes;
    out << "\n";
    for (const auto & column : column_statistics)
        out << "`" << column.first << "` NDV : " << column.second.num_distinct_values
            << " avg_bytes: " << column.second.avg_bytes << "\n";
    UnorderedSetWithMemoryTracking<const void *> visited_classes;
    for (const auto & [member, class_ptr] : equivalences.getMembersInOrder())
    {
        if (!class_ptr || !visited_classes.insert(class_ptr.get()).second)
            continue;
        out << "equal columns:";
        for (const auto & class_member : *class_ptr)
            out << " `" << class_member << "`";
        out << "\n";
    }
}

String ExpressionStatistics::dump() const
{
    WriteBufferFromOwnString out;
    dump(out);
    return out.str();
}


/// The size of a value of the type, if the type gives it.
static std::optional<Float64> knownWidthOfType(const IDataType & type)
{
    if (type.haveMaximumSizeOfValue())
        return Float64(type.getMaximumSizeOfValueInMemory());
    if (const auto * agg_type = typeid_cast<const DataTypeAggregateFunction *>(&type))
        return Float64(agg_type->getFunction()->sizeOfData());
    return {};
}

Float64 estimateColumnWidthFromType(const IDataType & type)
{
    if (auto width = knownWidthOfType(type))
        return *width;
    if (type.getTypeId() == TypeIndex::String)
        return CascadesDefaults::DEFAULT_STRING_SIZE;
    return CascadesDefaults::DEFAULT_COMPLEX_TYPE_SIZE;
}

Float64 estimateRowWidthFromHeader(const Block & header)
{
    Float64 total = 0;
    for (const auto & column : header)
        total += estimateColumnWidthFromType(*column.type);

    return std::max(total, CascadesDefaults::MIN_ROW_WIDTH);
}

Float64 estimateRowWidth(const Block & header, const UnorderedMapWithMemoryTracking<String, ColumnStats> & column_statistics)
{
    Float64 total = 0;
    for (const auto & column : header)
    {
        auto it = column_statistics.find(column.name);
        if (it != column_statistics.end() && it->second.avg_bytes > 0)
            total += it->second.avg_bytes;
        else
            total += estimateColumnWidthFromType(*column.type);
    }

    return std::max(total, CascadesDefaults::MIN_ROW_WIDTH);
}

/// Whether the size of each column of the header is known: a size in the column statistics, or a type that gives
/// the size of its values. `estimateRowWidth` takes a default for each other column.
static bool hasKnownRowWidth(const Block & header, const UnorderedMapWithMemoryTracking<String, ColumnStats> & column_statistics)
{
    for (const auto & column : header)
    {
        auto it = column_statistics.find(column.name);
        const bool has_size_in_statistics = it != column_statistics.end() && it->second.avg_bytes > 0;
        if (!has_size_in_statistics && !knownWidthOfType(*column.type))
            return false;
    }
    return true;
}

Float64 estimateOutputRowWidth(
    const Block & header, const UnorderedMapWithMemoryTracking<String, ColumnStats> & column_statistics, Float64 input_row_width)
{
    const Float64 width = estimateRowWidth(header, column_statistics);
    return hasKnownRowWidth(header, column_statistics) ? width : std::max(width, input_row_width);
}

Float64 estimateAggregateStateBytes(const IAggregateFunction & function, Float64 distinct_values)
{
    const size_t bytes_of_value = function.getStateBytesPerDistinctInput();
    if (bytes_of_value == 0)
        return 0;
    return Float64(function.sizeOfData()) + distinct_values * Float64(bytes_of_value);
}

Float64 estimateDistinctValuesInStates(const Block & header, const ExpressionStatistics & statistics)
{
    Float64 values_in_row = 0;
    for (const auto & column : header)
    {
        const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(column.type.get());
        if (!state_type)
            continue;
        const size_t bytes_of_value = state_type->getFunction()->getStateBytesPerDistinctInput();
        auto column_statistics = statistics.column_statistics.find(column.name);
        if (bytes_of_value == 0 || column_statistics == statistics.column_statistics.end())
            continue;
        const Float64 bytes_of_values = column_statistics->second.avg_bytes - Float64(state_type->getFunction()->sizeOfData());
        values_in_row += std::max(bytes_of_values, 0.0) / Float64(bytes_of_value);
    }
    return statistics.estimated_row_count * values_in_row;
}

/// Statistics hint can be passed in JSON as query parameter. `avg_row_bytes` and `column_bytes`
/// (average bytes of one value per column) are optional:
///
/// SET param__internal_join_table_stat_hints = '{
///     "region": { "cardinality": 5, "distinct_keys": {
///         "r_regionkey" : 5,
///         "r_name" : 5,
///         "r_comment" : 5},
///       "avg_row_bytes": 120,
///       "column_bytes": { "r_name": 10 }
///     },
///     ...
/// }';
class StatisticsFromHint : public IOptimizerStatistics
{
public:
    explicit StatisticsFromHint(const String & statistics_hint_json_)
        : statistics_hint_json(statistics_hint_json_)
    {
    }

    std::optional<UInt64> getCardinality(const String & table_name) const override
    {
        std::lock_guard g(table_statistics_lock);
        fillParsedStatisticsIfNeeded(table_name);

        const auto & table_statistics = parsed_table_statistics[table_name];
        return table_statistics.estimated_rows;
    }

    std::optional<UInt64> getNumberOfDistinctValues(const String & table_name, const String & column_name) const override
    {
        std::lock_guard g(table_statistics_lock);
        fillParsedStatisticsIfNeeded(table_name);

        const auto & table_statistics = parsed_table_statistics[table_name];
        auto column_statistics = table_statistics.column_stats.find(column_name);
        if (column_statistics == table_statistics.column_stats.end())
            return std::nullopt;
        else
            return column_statistics->second.num_distinct_values;
    }

    std::optional<Float64> getAvgRowBytes(const String & table_name) const override
    {
        std::lock_guard g(table_statistics_lock);
        fillParsedStatisticsIfNeeded(table_name);

        return parsed_table_statistics[table_name].avg_row_bytes;
    }

    std::optional<Float64> getAvgColumnBytes(const String & table_name, const String & column_name) const override
    {
        std::lock_guard g(table_statistics_lock);
        fillParsedStatisticsIfNeeded(table_name);

        const auto & table_statistics = parsed_table_statistics[table_name];
        auto column_statistics = table_statistics.column_stats.find(column_name);
        if (column_statistics == table_statistics.column_stats.end() || column_statistics->second.avg_bytes == 0)
            return std::nullopt;
        return column_statistics->second.avg_bytes;
    }

private:
    void fillParsedStatisticsIfNeeded(const String & table_name) const TSA_REQUIRES(table_statistics_lock)
    {
        if (!parsed_table_statistics.contains(table_name))
            parsed_table_statistics[table_name] = parseTableStatsHint(statistics_hint_json, table_name);
    }

    mutable std::mutex table_statistics_lock;
    mutable UnorderedMapWithMemoryTracking<String, RelationStats> parsed_table_statistics TSA_GUARDED_BY(table_statistics_lock);
    const String statistics_hint_json;
};

OptimizerStatisticsPtr createStatisticsFromHint(const String & statistics_hint_json)
{
    return std::make_unique<StatisticsFromHint>(statistics_hint_json);
}

class EmptyStatistics : public IOptimizerStatistics
{
public:
    [[nodiscard]] std::optional<UInt64> getCardinality(const String & /*table_name*/) const override { return std::nullopt; }

    [[nodiscard]] std::optional<UInt64> getNumberOfDistinctValues(const String & /*table_name*/, const String & /*column_name*/) const override { return std::nullopt; }

    [[nodiscard]] std::optional<Float64> getAvgRowBytes(const String & /*table_name*/) const override { return std::nullopt; }
};

OptimizerStatisticsPtr createEmptyStatistics()
{
    return std::make_unique<EmptyStatistics>();
}


UnorderedMapWithMemoryTracking<String, Float64> estimateReadColumnWidths(const ReadFromMergeTree & read_step)
{
    const auto & storage = read_step.getStorageSnapshot()->storage;
    const auto total_rows_opt = storage.totalRows(read_step.getContext());
    /// `getColumnSizes(names)` also includes the requested subcolumns' sizes (`Map`/`JSON` reads).
    const auto column_sizes = storage.getColumnSizes(read_step.getAllColumnNames(), /*calculate_subcolumn_sizes=*/ true);
    const Float64 total_rows = (total_rows_opt && *total_rows_opt > 0) ? Float64(*total_rows_opt) : 0;

    /// Compact parts count in the row count and in the parts' column-data totals, but carry no
    /// per-column sizes. Sum only physical columns (a subcolumn's bytes are part of its parent's).
    Float64 measured_columns_bytes = 0;
    for (const auto & [_, size] : storage.getColumnSizes())
        measured_columns_bytes += Float64(size.data_uncompressed);
    /// Sum the parts' column-data sizes, which compact parts track as a total even though they
    /// carry no per-column split. `totalBytesUncompressed` would also count non-column files
    /// (e.g. statistics sketches), which can dwarf a small table's data and inflate its widths.
    Float64 total_bytes = 0;
    for (const auto & part : read_step.getMergeTreeData().getDataPartsVectorForInternalUsage())
        total_bytes += Float64(part->getTotalColumnsSize().data_uncompressed);

    /// With wide and compact parts mixed, dividing the wide-part-only column bytes by the full row
    /// count would understate every width; scale the measured widths up to the table total instead.
    Float64 measured_width_scale = 1.0;
    if (measured_columns_bytes > 0 && total_bytes > measured_columns_bytes)
        measured_width_scale = total_bytes / measured_columns_bytes;

    /// With no wide part at all, fall back to type-based estimates scaled so their sum matches the
    /// real row width.
    Float64 type_width_scale = 1.0;
    if (measured_columns_bytes == 0 && total_rows > 0 && total_bytes > 0)
    {
        Float64 type_width_sum = 0;
        for (const auto & column : read_step.getStorageSnapshot()->metadata->getColumns().getAllPhysical())
            type_width_sum += estimateColumnWidthFromType(*column.type);
        if (type_width_sum > 0)
            type_width_scale = (total_bytes / total_rows) / type_width_sum;
    }

    const auto & header = *read_step.getOutputHeader();
    const auto & table_columns = read_step.getStorageSnapshot()->metadata->getColumns();
    UnorderedMapWithMemoryTracking<String, Float64> widths;
    for (const auto & column_name : read_step.getAllColumnNames())
    {
        auto size_it = column_sizes.find(column_name);
        if (total_rows > 0 && size_it != column_sizes.end() && size_it->second.data_uncompressed > 0)
        {
            widths[column_name] = Float64(size_it->second.data_uncompressed) / total_rows * measured_width_scale;
            continue;
        }
        if (const auto * header_column = header.findByName(column_name))
            widths[column_name] = estimateColumnWidthFromType(*header_column->type) * type_width_scale;
        /// A column that the read needs only for its filter is not in the output header; its type is in the table.
        else if (auto table_column = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name))
            widths[column_name] = estimateColumnWidthFromType(*table_column->type) * type_width_scale;
    }
    return widths;
}

UnorderedMapWithMemoryTracking<String, Float64> estimateReadColumnWidthsScaledToRow(const ReadFromMergeTree & read_step, Float64 row_bytes)
{
    const auto & header = *read_step.getOutputHeader();
    const auto & table_columns = read_step.getStorageSnapshot()->metadata->getColumns();
    UnorderedMapWithMemoryTracking<String, Float64> widths;
    /// `row_bytes` is the width of the output row, so only the output columns define the scale.
    Float64 output_type_width_sum = 0;
    for (const auto & column_name : read_step.getAllColumnNames())
    {
        if (const auto * header_column = header.findByName(column_name))
        {
            const Float64 type_width = estimateColumnWidthFromType(*header_column->type);
            if (widths.emplace(column_name, type_width).second)
                output_type_width_sum += type_width;
        }
        /// A column that the read needs only for its filter is not in the output header; its type is in the table.
        /// It gets the same scale as the output columns.
        else if (auto table_column = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name))
            widths.emplace(column_name, estimateColumnWidthFromType(*table_column->type));
    }

    const Float64 scale = output_type_width_sum > 0 ? row_bytes / output_type_width_sum : 1.0;
    for (auto & [column_name, width] : widths)
        width *= scale;
    return widths;
}


void fillPhysicalReadBytes(ExpressionStatistics & statistics, Float64 physical_selected_rows)
{
    /// Keep the output row width: the scan estimate then differs from the output estimate only
    /// in the row count, and a read without a filter gets the same cost from both. A width from
    /// only the touched columns would change the cost of every read; that is a separate change.
    const Float64 physical_rows = std::max(physical_selected_rows, statistics.estimated_row_count);
    statistics.physical_read_bytes = physical_rows * statistics.estimated_bytes_per_row;
}

void fillMergeTreeReadBytes(ExpressionStatistics & statistics, const ReadFromMergeTree & read_step, Float64 physical_selected_rows)
{
    fillPhysicalReadBytes(statistics, physical_selected_rows);

    const auto & header = *read_step.getOutputHeader();
    Float64 filter_row_width = 0;
    for (const auto & column_name : read_step.getAllColumnNames())
    {
        if (header.findByName(column_name))
            continue;
        auto column_statistics = statistics.column_statistics.find(column_name);
        if (column_statistics != statistics.column_statistics.end())
            filter_row_width += column_statistics->second.avg_bytes;
    }
    const Float64 physical_rows = std::max(physical_selected_rows, statistics.estimated_row_count);
    statistics.physical_filter_read_bytes = physical_rows * filter_row_width;
}

/// The statistics of the input columns that a step with `actions` passes to its output without a name in the
/// actions. See `ActionsDAG::updateHeader`: a column of the input that is not an input of `actions` goes to the
/// output unchanged.
static UnorderedMapWithMemoryTracking<String, ColumnStats> statsOfColumnsPassedWithoutName(
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & input_column_stats, const ActionsDAG & actions, const Block & output_header)
{
    UnorderedSetWithMemoryTracking<String> names_in_actions;
    for (const auto * input : actions.getInputs())
        names_in_actions.insert(input->result_name);
    for (const auto * output : actions.getOutputs())
        names_in_actions.insert(output->result_name);

    UnorderedMapWithMemoryTracking<String, ColumnStats> passed;
    for (const auto & [column_name, stats] : input_column_stats)
    {
        if (!names_in_actions.contains(column_name) && output_header.has(column_name))
            passed.emplace(column_name, stats);
    }
    return passed;
}

void remapColumnStatsOfStep(
    UnorderedMapWithMemoryTracking<String, ColumnStats> & mapped, const ActionsDAG & actions, const Block & output_header)
{
    auto passed = statsOfColumnsPassedWithoutName(mapped, actions, output_header);
    QueryPlanOptimizations::remapColumnStats(mapped, actions);
    mapped.insert(passed.begin(), passed.end());
}

/// `estimateReadRowsCount` gives the estimate of a filter directly above a read with the statistics only of the
/// columns that the actions of the filter name. Adds the statistics of the columns that the filter passes
/// without a name: those of the columns of the read (`read_column_stats`), for the `filtered_rows` rows that
/// the filter keeps.
static void addStatsOfColumnsPassedWithoutName(
    UnorderedMapWithMemoryTracking<String, ColumnStats> & column_stats,
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & read_column_stats,
    const FilterStep & filter_step,
    Float64 filtered_rows)
{
    auto passed = statsOfColumnsPassedWithoutName(read_column_stats, filter_step.getExpression(), *filter_step.getOutputHeader());
    for (auto & [column_name, stats] : passed)
    {
        stats.addTransformation(RowSubset);
        /// A column cannot have more distinct values than there are rows.
        if (Float64(stats.num_distinct_values) > filtered_rows)
        {
            stats.num_distinct_values = QueryPlanOptimizations::toUInt64Saturating(filtered_rows);
            stats.ndv_provenance.add(EstimatedRowCountClamp);
        }
        column_stats.try_emplace(column_name, std::move(stats));
    }
}

/// The size of each column of a `MergeTree` read, as column statistics that hold only the size, the form that
/// `remapColumnStatsOfStep` takes: the size in the estimate of the read (`read_stats`), which was measured or
/// hinted, else the size from the parts.
static UnorderedMapWithMemoryTracking<String, ColumnStats> estimateReadColumnSizes(const ReadFromMergeTree & read_step, const RelationStats & read_stats)
{
    /// A table-level width hint marks the parts as stand-ins, so it beats their real sizes.
    auto storage_widths = read_stats.avg_row_bytes
        ? estimateReadColumnWidthsScaledToRow(read_step, *read_stats.avg_row_bytes)
        : estimateReadColumnWidths(read_step);
    UnorderedMapWithMemoryTracking<String, ColumnStats> column_sizes;
    for (const auto & [column_name, width] : storage_widths)
        column_sizes[column_name].avg_bytes = width;
    for (const auto & [column_name, column_stats] : read_stats.column_stats)
    {
        if (column_stats.avg_bytes > 0)
            column_sizes[column_name].avg_bytes = column_stats.avg_bytes;
    }
    return column_sizes;
}

/// Statistics of a read from object storage (`node`), or of the filter `filter_step` directly above it (then
/// `node` is the filter), from the data lake metadata of the read.
static std::optional<ExpressionStatistics> estimateObjectStorageReadStatistics(
    QueryPlan::Node & node, const ReadFromObjectStorageStep & read_step, const FilterStep * filter_step)
{
    const auto estimate = read_step.getOrCreateDataLakeReadEstimate();
    /// Without an estimate the read keeps the default statistics
    if (!estimate || !estimate->rows)
        return std::nullopt;

    const auto rows = Float64(*estimate->rows);
    auto relation_stats = QueryPlanOptimizations::estimateReadRowsCount(node);

    ExpressionStatistics stats;
    /// A filter that the estimate cannot account for keeps at most the rows of the remaining files, as the selected
    /// rows bound a MergeTree read.
    stats.estimated_row_count = relation_stats.estimated_rows ? Float64(*relation_stats.estimated_rows) : rows;
    stats.column_statistics = std::move(relation_stats.column_stats);
    if (filter_step)
        addStatsOfColumnsPassedWithoutName(
            stats.column_statistics,
            QueryPlanOptimizations::estimateReadRowsCount(*node.children[0]).column_stats,
            *filter_step,
            stats.estimated_row_count);

    /// The manifests give no uncompressed sizes, so every column has the width of its type. The columns are
    /// those of the step itself: a filter over the read can drop a column.
    const auto & header = *node.step->getOutputHeader();
    for (const auto & column : header)
    {
        auto & column_stats = stats.column_statistics[column.name];
        if (column_stats.avg_bytes == 0)
            column_stats.avg_bytes = estimateColumnWidthFromType(*column.type);
    }
    stats.estimated_bytes_per_row = estimateRowWidth(header, stats.column_statistics);
    /// Pruning drops only files that cannot match, so the remaining files bound the read.
    stats.max_row_count = std::max(stats.estimated_row_count, rows);
    /// The scan also reads the deleted rows; they are left out, so this is the cost of reading the live rows.
    fillPhysicalReadBytes(stats, rows);
    return stats;
}

namespace
{

const ActionsDAG::Node * skipAliasNodes(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node;
}

/// The inputs of `actions` that `predicate` fixes to a constant: `input = constant` at the top or under `AND`.
UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> inputsFixedByPredicate(const ActionsDAG::Node & predicate)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> inputs;
    VectorWithMemoryTracking<const ActionsDAG::Node *> nodes{&predicate};
    while (!nodes.empty())
    {
        const auto * node = skipAliasNodes(nodes.back());
        nodes.pop_back();
        if (node->type != ActionsDAG::ActionType::FUNCTION || !node->function_base)
            continue;

        const String & name = node->function_base->getName();
        if (name == "and")
        {
            nodes.insert(nodes.end(), node->children.begin(), node->children.end());
            continue;
        }
        if (name != "equals" || node->children.size() != 2)
            continue;

        auto is_constant = [](const ActionsDAG::Node * child) { return child->column && isColumnConst(*child->column); };
        const auto * left = skipAliasNodes(node->children[0]);
        const auto * right = skipAliasNodes(node->children[1]);
        const auto * column = is_constant(right) ? left : is_constant(left) ? right : nullptr;
        if (column && column->type == ActionsDAG::ActionType::INPUT)
            inputs.insert(column);
    }
    return inputs;
}

/// Gives NDV 1 to the output columns of `actions` that carry an input that `predicate` fixes to a constant.
void applyPredicateOfActions(const ActionsDAG & actions, const String & predicate_name, ExpressionStatistics & statistics)
{
    const auto * predicate = actions.tryFindInOutputs(predicate_name);
    if (!predicate)
        return;
    const auto fixed_inputs = inputsFixedByPredicate(*predicate);
    if (fixed_inputs.empty())
        return;
    for (const auto * output : actions.getOutputs())
        if (fixed_inputs.contains(skipAliasNodes(output)))
            statistics.column_statistics[output->result_name].num_distinct_values = 1;
}

}

void applyPredicateGuarantees(const IQueryPlanStep & step, ExpressionStatistics & statistics)
{
    if (const auto * filter_step = typeid_cast<const FilterStep *>(&step))
        applyPredicateOfActions(filter_step->getExpression(), filter_step->getFilterColumnName(), statistics);
    else if (const auto * read_step = typeid_cast<const ReadFromMergeTree *>(&step))
        if (const auto & prewhere_info = read_step->getPrewhereInfo())
            applyPredicateOfActions(prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name, statistics);
}

std::optional<ExpressionStatistics> estimateStatistics(QueryPlan::Node & node)
{
    const auto * filter_step = typeid_cast<const FilterStep *>(node.step.get());

    if (const auto * object_storage_read = typeid_cast<const ReadFromObjectStorageStep *>(node.step.get()))
        return estimateObjectStorageReadStatistics(node, *object_storage_read, nullptr);
    if (filter_step && node.children.size() == 1)
        if (const auto * object_storage_read = typeid_cast<const ReadFromObjectStorageStep *>(node.children[0]->step.get()))
            return estimateObjectStorageReadStatistics(node, *object_storage_read, filter_step);

    std::optional<ExpressionStatistics> stats;

    auto * read_step = typeid_cast<ReadFromMergeTree *>(node.step.get());

    /// Only for ReadFromMergeTree or Filter -> ReadFromMergeTree
    if (read_step ||
        (filter_step && node.children.size() == 1 && typeid_cast<ReadFromMergeTree *>(node.children[0]->step.get())))
    {
        QueryPlan::Node & read_node = read_step ? node : *node.children[0];
        if (!read_step)
            read_step = typeid_cast<ReadFromMergeTree *>(read_node.step.get());

        /// `estimateReadRowsCount` handles `FilterStep` and `PREWHERE` sampling internally.
        auto relation_stats = QueryPlanOptimizations::estimateReadRowsCount(node);
        if (relation_stats.estimated_rows)
        {
            /// The estimate of the read itself: it has the statistics of every column of the read. That of a
            /// filter has the statistics only of the columns that the actions of the filter name.
            const auto read_stats_below_filter = filter_step ? QueryPlanOptimizations::estimateReadRowsCount(read_node) : RelationStats{};
            const RelationStats & read_stats = filter_step ? read_stats_below_filter : relation_stats;

            /// The sizes fill the statistics, so that width estimates above the read (join, aggregation) know the
            /// size of every column. The width of the rows of the read comes from all its columns.
            auto column_sizes = estimateReadColumnSizes(*read_step, read_stats);
            const Float64 read_row_width = estimateRowWidth(*read_step->getOutputHeader(), column_sizes);

            stats.emplace();
            stats->estimated_row_count = Float64(*relation_stats.estimated_rows);
            /// The statistics of a filter over the read have the names of the filter's output columns. A column
            /// that the filter passes through keeps the statistics and the size of its read column.
            if (filter_step)
            {
                addStatsOfColumnsPassedWithoutName(
                    relation_stats.column_stats, read_stats.column_stats, *filter_step, stats->estimated_row_count);
                remapColumnStatsOfStep(column_sizes, filter_step->getExpression(), *filter_step->getOutputHeader());
            }
            stats->column_statistics = std::move(relation_stats.column_stats);
            for (const auto & [column_name, column_size] : column_sizes)
            {
                auto & column_stats = stats->column_statistics[column_name];
                if (column_stats.avg_bytes == 0)
                    column_stats.avg_bytes = column_size.avg_bytes;
            }
            stats->estimated_bytes_per_row
                = estimateOutputRowWidth(*node.step->getOutputHeader(), stats->column_statistics, read_row_width);
            /// A read (with or without a filter) cannot emit more rows than the table holds. Stat
            /// hints can deliberately claim more rows than the table physically has (tiny tables
            /// standing in for big ones in tests), so never put the bound below the estimate.
            stats->max_row_count = std::max(stats->estimated_row_count,
                Float64(read_step->getStorageSnapshot()->storage.totalRows(read_step->getContext())
                    .value_or(std::numeric_limits<UInt64>::max())));

            auto analyzed_result = read_step->getAnalyzedResult();
            analyzed_result = analyzed_result ? analyzed_result : read_step->selectRangesToRead();
            const Float64 physical_selected_rows = analyzed_result ? Float64(analyzed_result->selected_rows) : 0;
            /// The statistics of a filter over the read have the columns of the filter, not those of the read.
            if (filter_step)
                fillPhysicalReadBytes(*stats, physical_selected_rows);
            else
                fillMergeTreeReadBytes(*stats, *read_step, physical_selected_rows);
        }
    }

    return stats;
}

}
