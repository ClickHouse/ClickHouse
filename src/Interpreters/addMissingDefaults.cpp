#include <Interpreters/addMissingDefaults.h>

#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeArray.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Core/Block.h>
#include <Storages/ColumnsDescription.h>
#include <Interpreters/ExpressionActions.h>
#include <Functions/FunctionFactory.h>

#include <unordered_map>
#include <unordered_set>


namespace DB
{

ActionsDAG addMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool null_as_default,
    bool share_nested_offsets)
{
    ActionsDAG actions(header.getColumnsWithTypeAndName());
    auto & index = actions.getOutputs();

    /// For missing columns of nested structure, you need to create not a column of empty arrays, but a column of arrays of correct lengths.
    /// First, remember the offset columns for all arrays in the block.
    /// When share_nested_offsets is disabled, sibling Array columns are independent
    /// and missing ones should be filled with empty arrays, not replicated from siblings.
    std::map<String, ActionsDAG::NodeRawConstPtrs> nested_groups;

    if (share_nested_offsets)
    {
        for (size_t i = 0, size = header.columns(); i < size; ++i)
        {
            const auto & elem = header.getByPosition(i);

            if (typeid_cast<const ColumnArray *>(&*elem.column))
            {
                String offsets_name = Nested::extractTableName(elem.name);

                auto & group = nested_groups[offsets_name];
                if (group.empty())
                    group.push_back(nullptr);

                group.push_back(actions.getInputs()[i]);
            }
        }
    }

    FunctionOverloadResolverPtr func_builder_replicate = FunctionFactory::instance().get("replicate", context);

    /// Missing members of nested structures that have no members in the header.
    /// They may take sizes from a sibling computed from its default expression.
    std::map<String, NamesAndTypes> nested_without_offsets;

    /// We take given columns from the input block and missed columns without default value
    /// (default and materialized will be computed later).
    for (const auto & column : required_columns)
    {
        if (header.has(column.name))
            continue;

        if (columns.hasDefault(column.name))
            continue;

        String offsets_name = Nested::extractTableName(column.name);
        const auto * array_type = typeid_cast<const DataTypeArray *>(column.type.get());
        if (array_type && nested_groups.contains(offsets_name))
        {
            const auto & nested_type = array_type->getNestedType();
            auto nested_column = nested_type->createColumnConstWithDefaultValue(0);
            const auto & constant = actions.addColumn(std::move(nested_column), nested_type, column.name);

            auto & group = nested_groups[offsets_name];
            group[0] = &constant;
            index.push_back(&actions.addFunction(func_builder_replicate, group, constant.result_name));

            continue;
        }

        /// A standalone array named like a Nested prefix is not a member of that structure.
        if (array_type && share_nested_offsets && offsets_name != column.name)
            nested_without_offsets[offsets_name].push_back(column);

        /** It is necessary to turn a constant column into a full column, since in part of blocks (from other parts),
        *  it can be full (or the interpreter may decide that it is constant everywhere).
        */
        auto new_column = column.type->createColumnConstWithDefaultValue(0);
        const auto * col = &actions.addColumn(std::move(new_column), column.type, column.name);
        index.push_back(&actions.materializeNode(*col));
    }

    /// Computes explicitly specified values by default and materialized columns.
    if (auto dag = evaluateMissingDefaults(actions.getResultColumns(), required_columns, columns, context, true, null_as_default))
    {
        /// An expression may read a subcolumn of a column that has just been filled with the default value of its type
        /// (`d DEFAULT a.x.y` next to an omitted `a.x`). The subcolumn is taken from that column here: the caller has
        /// only the columns of the header to extract it from, where it is absent.
        Block added_columns;
        for (const auto & column : actions.getResultColumns())
            if (!header.has(column.name))
                added_columns.insert(column);

        if (!added_columns.empty())
        {
            /// A column that the `INSERT` supplies keeps its value: a column `a.size0` next to an omitted `Array`
            /// column `a` is not replaced by the sizes of the empty arrays filled into `a`.
            Names required_from_added;
            for (const auto & name : dag->getRequiredColumnsNames())
                if (!header.has(name))
                    required_from_added.push_back(name);

            auto extracting_subcolumns_dag = createSubcolumnsExtractionActions(added_columns, required_from_added, context, &columns);
            if (!extracting_subcolumns_dag.getNodes().empty())
                *dag = ActionsDAG::merge(std::move(extracting_subcolumns_dag), std::move(*dag));
        }

        actions = ActionsDAG::merge(std::move(actions), std::move(*dag));
    }

    if (!nested_without_offsets.empty())
    {
        /// Find the sizes source of every structure with a single pass over the columns,
        /// so the cost does not grow with the number of structures times the number of columns.
        std::unordered_map<std::string_view, const ActionsDAG::Node *> current_outputs;
        for (const auto * output : actions.getOutputs())
            current_outputs[output->result_name] = output;

        std::map<String, const ActionsDAG::Node *> sizes_sources;
        for (const auto & column : required_columns)
        {
            if (header.has(column.name) || !columns.hasDefault(column.name))
                continue;

            String offsets_name = Nested::extractTableName(column.name);
            if (column.name == offsets_name || !nested_without_offsets.contains(offsets_name) || sizes_sources.contains(offsets_name))
                continue;

            auto it = current_outputs.find(column.name);
            if (it != current_outputs.end() && typeid_cast<const DataTypeArray *>(it->second->result_type.get()))
                sizes_sources.emplace(offsets_name, it->second);
        }

        std::unordered_set<const ActionsDAG::Node *> nodes_with_dependents;
        if (!sizes_sources.empty())
            for (const auto & node : actions.getNodes())
                for (const auto * child : node.children)
                    nodes_with_dependents.insert(child);

        std::unordered_map<std::string_view, const ActionsDAG::Node *> replacements;
        for (const auto & [offsets_name, sizes_source] : sizes_sources)
        {
            for (const auto & column : nested_without_offsets[offsets_name])
            {
                /// Other defaults or materialized columns may already be computed from the empty value of this member.
                /// Replacing the output would leave them inconsistent with the stored arrays, so keep the old behavior.
                auto it = current_outputs.find(column.name);
                if (it == current_outputs.end() || nodes_with_dependents.contains(it->second))
                    continue;

                const auto & nested_type = assert_cast<const DataTypeArray &>(*column.type).getNestedType();
                auto nested_column = nested_type->createColumnConstWithDefaultValue(0);
                const auto & constant = actions.addColumn(std::move(nested_column), nested_type, column.name);
                const auto & replicated = actions.addFunction(func_builder_replicate, {&constant, sizes_source}, constant.result_name);

                replacements[column.name] = &replicated;
            }
        }

        if (!replacements.empty())
            for (auto & output : actions.getOutputs())
                if (auto it = replacements.find(output->result_name); it != replacements.end())
                    output = it->second;
    }

    /// Removes unused columns and reorders result.
    actions.removeUnusedActions(required_columns.getNames(), false);
    actions.addMaterializingOutputActions(/*materialize_sparse=*/ false);

    return actions;
}

}
