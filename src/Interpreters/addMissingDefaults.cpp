#include <Interpreters/addMissingDefaults.h>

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


namespace DB
{

ActionsDAG addMissingDefaults(
    const Block & header,
    const NamesAndTypesList & required_columns,
    const ColumnsDescription & columns,
    ContextPtr context,
    bool null_as_default,
    bool share_nested_offsets,
    bool nested_sizes_from_defaults,
    const UnorderedMapWithMemoryTracking<String, NameSet> & nested_sizes_sources_in_header)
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

                const auto sources = nested_sizes_sources_in_header.find(offsets_name);
                if (sources != nested_sizes_sources_in_header.end() && !sources->second.contains(elem.name))
                    continue;

                auto & group = nested_groups[offsets_name];
                if (group.empty())
                    group.push_back(nullptr);

                group.push_back(actions.getInputs()[i]);
            }
        }
    }

    FunctionOverloadResolverPtr func_builder_replicate = FunctionFactory::instance().get("replicate", context);

    /// For each nested structure, the member with a default whose sizes its members without a default take.
    NameToNameMap nested_sizes_sources;
    if (share_nested_offsets && nested_sizes_from_defaults)
        nested_sizes_sources = getNestedSizesSources(header, required_columns, columns, null_as_default);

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

        /// Computed later from the sizes of a member of the same nested structure that has a default expression.
        if (array_type && offsets_name != column.name && columns.has(column.name) && nested_sizes_sources.contains(offsets_name))
            continue;

        /** It is necessary to turn a constant column into a full column, since in part of blocks (from other parts),
        *  it can be full (or the interpreter may decide that it is constant everywhere).
        */
        auto new_column = column.type->createColumnConstWithDefaultValue(0);
        const auto * col = &actions.addColumn(std::move(new_column), column.type, column.name);
        index.push_back(&actions.materializeNode(*col));
    }

    /// Computes explicitly specified values by default and materialized columns.
    if (auto dag = evaluateMissingDefaults(actions.getResultColumns(), required_columns, columns, context, true, null_as_default, nested_sizes_sources))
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

    /// Removes unused columns and reorders result.
    actions.removeUnusedActions(required_columns.getNames(), false);
    actions.addMaterializingOutputActions(/*materialize_sparse=*/ false);

    return actions;
}

}
