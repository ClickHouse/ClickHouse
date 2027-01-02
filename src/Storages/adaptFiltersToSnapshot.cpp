#include <Storages/adaptFiltersToSnapshot.h>

#include <Interpreters/ActionsDAG.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageSnapshot.h>

#include <unordered_map>

namespace DB
{

static void adaptFilterToSnapshot(
    ActionsDAG & filter_dag, String & filter_column_name, bool & remove_filter_column, const StorageSnapshotPtr & snapshot, const ContextPtr & context)
{
    ColumnsWithTypeAndName read_columns;
    ColumnsWithTypeAndName filter_columns;
    bool has_different_types = false;
    for (const auto & required_column : filter_dag.getRequiredColumns())
    {
        const auto column = snapshot->tryGetSampleColumn(required_column.name);
        const auto & read_type = column ? column->type : required_column.type;
        has_different_types |= !read_type->equals(*required_column.type);
        read_columns.emplace_back(read_type, required_column.name);
        filter_columns.emplace_back(required_column.type, required_column.name);
    }

    if (!has_different_types)
        return;

    /// A bare predicate ("USING f", "PREWHERE f") is the very node it carries as data,
    /// so one name would have to hold both types at once. An alias separates the two
    /// roles; a computed predicate is already distinct and needs nothing.
    const auto & predicate = filter_dag.findInOutputs(filter_column_name);
    if (predicate.type == ActionsDAG::ActionType::INPUT)
    {
        /// The table may have a column of this name, and on SELECT * both reach
        /// one block, where Block::insert throws.
        String alias_name = "__buffer_converted_filter";
        for (size_t i = 0; filter_dag.tryFindInOutputs(alias_name) != nullptr || snapshot->tryGetSampleColumn(alias_name); ++i)
            alias_name = "__buffer_converted_filter_" + std::to_string(i);
        const auto & alias = filter_dag.addAlias(predicate, alias_name);

        /// The predicate's first occurrence becomes the alias; the node returns once as
        /// data where it has that role.
        size_t occurrences = 0;
        ActionsDAG::NodeRawConstPtrs new_outputs;
        new_outputs.reserve(filter_dag.getOutputs().size() + 1);
        for (const auto * output : filter_dag.getOutputs())
        {
            if (output != &predicate)
                new_outputs.push_back(output);
            else
            {
                ++occurrences;
                if (occurrences == 1)
                    new_outputs.push_back(&alias);
            }
        }
        if (occurrences > 1 || !remove_filter_column)
            new_outputs.push_back(&predicate);
        filter_dag.getOutputs() = std::move(new_outputs);

        /// The alias is internal to the forwarded read, so it goes after filtering.
        filter_column_name = alias_name;
        remove_filter_column = true;
    }

    Names filter_outputs;
    std::vector<size_t> passthrough_positions;
    filter_outputs.reserve(filter_dag.getOutputs().size());
    for (const auto * output : filter_dag.getOutputs())
    {
        if (output->type == ActionsDAG::ActionType::INPUT)
            passthrough_positions.push_back(filter_outputs.size());
        filter_outputs.push_back(output->result_name);
    }

    auto converting_dag = ActionsDAG::makeConvertingActions(read_columns, filter_columns, ActionsDAG::MatchColumnsMode::Name, context);
    auto merged = ActionsDAG::merge(std::move(converting_dag), std::move(filter_dag));
    merged.removeUnusedActions(filter_outputs);

    /// merge() maps the filter's inputs onto the prefix's outputs, so these inputs are
    /// the columns as the table has them and restoring a pass-through adds no actions.
    std::unordered_map<std::string_view, const ActionsDAG::Node *> read_inputs;
    for (const auto * input : merged.getInputs())
        read_inputs.emplace(input->result_name, input);

    auto & merged_outputs = merged.getOutputs();
    for (size_t position : passthrough_positions)
    {
        auto it = read_inputs.find(filter_outputs[position]);
        if (it != read_inputs.end() && merged_outputs[position]->result_name == filter_outputs[position])
            merged_outputs[position] = it->second;
    }

    /// The replaced conversions are no longer reachable, but `ExpressionActions` executes every
    /// node of the DAG. Drop them, so a column that only passes through is not cast at all:
    /// that costs time and can throw for a value the declared type cannot hold.
    merged.removeUnusedActions(/* allow_remove_inputs = */ false);

    filter_dag = std::move(merged);
}

void adaptFiltersToSnapshot(SelectQueryInfo & query_info, const StorageSnapshotPtr & snapshot, const ContextPtr & context)
{
    /// The filters can be shared with the query info of the outer table, so they are not modified in place.
    if (query_info.row_level_filter)
    {
        auto row_level_filter = std::make_shared<FilterDAGInfo>();
        row_level_filter->actions = query_info.row_level_filter->actions.clone();
        row_level_filter->column_name = query_info.row_level_filter->column_name;
        row_level_filter->do_remove_column = query_info.row_level_filter->do_remove_column;
        adaptFilterToSnapshot(row_level_filter->actions, row_level_filter->column_name, row_level_filter->do_remove_column, snapshot, context);
        query_info.row_level_filter = std::move(row_level_filter);
    }

    if (query_info.prewhere_info)
    {
        auto prewhere_info = std::make_shared<PrewhereInfo>(query_info.prewhere_info->clone());
        adaptFilterToSnapshot(
            prewhere_info->prewhere_actions, prewhere_info->prewhere_column_name, prewhere_info->remove_prewhere_column, snapshot, context);
        query_info.prewhere_info = std::move(prewhere_info);
    }
}

}
