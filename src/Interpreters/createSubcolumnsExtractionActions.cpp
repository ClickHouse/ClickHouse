#include <Interpreters/createSubcolumnsExtractionActions.h>
#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/NestedUtils.h>
#include <Functions/FunctionFactory.h>
#include <Storages/ColumnsDescription.h>

namespace DB
{

ActionsDAG createSubcolumnsExtractionActions(
    const Block & available_columns,
    const Names & required_columns,
    const ContextPtr & context,
    const ColumnsDescription * table_columns)
{
    /// Create a new ActionsDAG that only extracts all subcolumns that are not presented in the available_columns.
    ActionsDAG extract_subcolumns_dag;

    /// Find all subcolumns in the required_columns that are not presented
    /// in the available_columns and extract them using getSubcolumn function.
    std::unordered_map<String, const ActionsDAG::Node *> input_nodes;
    for (const auto & required_column : required_columns)
    {
        if (available_columns.has(required_column))
            continue;

        auto column_and_subcolumn_pairs = Nested::getAllColumnAndSubcolumnPairs(required_column);

        /// The column that the table gives the subcolumn is the only one to take it from. If it is not available
        /// (the `INSERT` omitted it), the subcolumn is not extracted from another column that happens to offer
        /// the same name: its values would not be the values of the subcolumn of the table.
        /// An `EPHEMERAL` column counts as well: it is an input of the `DEFAULT` and `MATERIALIZED` expressions
        /// evaluated on `INSERT`. It is in no part, so for the other callers its subcolumn is simply not available.
        String column_name_in_table;
        String subcolumn_name_in_table;
        if (table_columns)
        {
            auto column_in_table = table_columns->tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndEphemeral, required_column);
            if (column_in_table && column_in_table->isSubcolumn())
            {
                column_name_in_table = column_in_table->getNameInStorage();
                subcolumn_name_in_table = column_in_table->getSubcolumnName();
                column_and_subcolumn_pairs.clear();
                column_and_subcolumn_pairs.emplace_back(column_name_in_table, subcolumn_name_in_table);
            }
        }

        const ColumnWithTypeAndName * matched_column = nullptr;
        std::string_view matched_subcolumn_name;
        const ColumnWithTypeAndName * deferred_column = nullptr;
        std::string_view deferred_subcolumn_name;

        for (auto [column_name, subcolumn_name] : column_and_subcolumn_pairs)
        {
            const auto * column = available_columns.findByName(column_name);
            if (!column)
                continue;

            auto subcolumn_info = column->type->tryGetSubcolumnInfo(subcolumn_name);
            if (!subcolumn_info)
                continue;

            if (subcolumn_info->yieldsToLongerColumnPrefix())
            {
                deferred_column = column;
                deferred_subcolumn_name = subcolumn_name;
                continue;
            }

            matched_column = column;
            matched_subcolumn_name = subcolumn_name;
            break;
        }

        if (!matched_column)
        {
            matched_column = deferred_column;
            matched_subcolumn_name = deferred_subcolumn_name;
        }

        if (matched_column)
        {
            const ActionsDAG::Node * column_input_node = nullptr;
            /// Check if we don't have input with this column yet.
            if (auto it = input_nodes.find(matched_column->name); it == input_nodes.end())
            {
                const auto * node = &extract_subcolumns_dag.addInput(available_columns.getByName(matched_column->name));
                extract_subcolumns_dag.getOutputs().push_back(node);
                input_nodes[matched_column->name] = node;
            }
            column_input_node = input_nodes[matched_column->name];

            /// Create the second argument of getSubcolumn function with string
            /// containing subcolumn name and add it to the ActionsDAG.
            auto subcolumn_name_type = make_intrusive<DataTypeString>();
            auto subcolumn_name_column = subcolumn_name_type->createColumnConst(0, matched_subcolumn_name);
            const auto & subcolumn_name_arg_node = extract_subcolumns_dag.addColumn(std::move(subcolumn_name_column), std::move(subcolumn_name_type), std::string(matched_subcolumn_name));

            /// Create and add getSubcolumn function
            auto get_subcolumn_function = FunctionFactory::instance().get("getSubcolumn", context);
            ActionsDAG::NodeRawConstPtrs arguments = {column_input_node, &subcolumn_name_arg_node};
            const auto & function_node = extract_subcolumns_dag.addFunction(get_subcolumn_function, std::move(arguments), {});

            /// Create an alias for getSubcolumn function so it has the name of the subcolumn.
            const auto & alias_node = extract_subcolumns_dag.addAlias(function_node, required_column);
            extract_subcolumns_dag.getOutputs().push_back(&alias_node);
        }
    }

    return extract_subcolumns_dag;
}

}
