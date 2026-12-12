#include <Interpreters/addMissingDefaults.h>

#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeArray.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Interpreters/inplaceBlockConversions.h>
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
        actions = ActionsDAG::merge(std::move(actions), std::move(*dag));

    for (const auto & [offsets_name, missing_columns] : nested_without_offsets)
    {
        const ActionsDAG::Node * sizes_source = nullptr;
        for (const auto & column : required_columns)
        {
            if (header.has(column.name) || !columns.hasDefault(column.name) || column.name == offsets_name
                || Nested::extractTableName(column.name) != offsets_name)
                continue;

            sizes_source = actions.tryFindInOutputs(column.name);
            if (sizes_source && typeid_cast<const DataTypeArray *>(sizes_source->result_type.get()))
                break;

            sizes_source = nullptr;
        }

        if (!sizes_source)
            continue;

        for (const auto & column : missing_columns)
        {
            /// Other defaults or materialized columns may already be computed from the empty value of this member.
            /// Replacing the output would leave them inconsistent with the stored arrays, so keep the old behavior.
            const ActionsDAG::Node * current = nullptr;
            for (const auto * output : actions.getOutputs())
                if (output->result_name == column.name)
                    current = output;

            bool has_dependents = false;
            for (const auto & node : actions.getNodes())
                for (const auto * child : node.children)
                    has_dependents |= child == current;

            if (!current || has_dependents)
                continue;

            const auto & nested_type = assert_cast<const DataTypeArray &>(*column.type).getNestedType();
            auto nested_column = nested_type->createColumnConstWithDefaultValue(0);
            const auto & constant = actions.addColumn(std::move(nested_column), nested_type, column.name);
            const auto & replicated = actions.addFunction(func_builder_replicate, {&constant, sizes_source}, constant.result_name);

            for (auto & output : actions.getOutputs())
                if (output->result_name == column.name)
                    output = &replicated;
        }
    }

    /// Removes unused columns and reorders result.
    actions.removeUnusedActions(required_columns.getNames(), false);
    actions.addMaterializingOutputActions(/*materialize_sparse=*/ false);

    return actions;
}

}
