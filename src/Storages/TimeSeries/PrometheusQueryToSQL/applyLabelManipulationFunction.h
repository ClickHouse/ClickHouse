#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

/// Returns whether the specified string is 'label_replace' or 'label_join'.
bool isLabelManipulationFunction(std::string_view function_name);

/// A chain of nested functions `label_replace` and `label_join`, for example
/// `label_replace(label_join(label_replace(<expression>, ...), ...), ...)`.
struct LabelManipulationFunctionChain
{
    /// The functions ordered from the innermost one to the outermost one.
    std::vector<const PrometheusQueryTree::Function *> function_nodes;

    /// All the arguments of the innermost function, and then the arguments of each next function
    /// without its first argument, which is the previous function.
    std::vector<const Node *> argument_nodes;
};

/// Collects the chain of nested functions `label_replace` and `label_join` which ends with `function_node`.
/// The chain contains only `function_node` if its first argument isn't such a function.
LabelManipulationFunctionChain getLabelManipulationFunctionChain(const PrometheusQueryTree::Function * function_node);

/// Applies a chain of nested functions `label_replace` and `label_join` in one query,
/// so the depth of subqueries doesn't grow with the length of the chain.
/// `function_nodes` are `LabelManipulationFunctionChain::function_nodes`,
/// `arguments` are the converted `LabelManipulationFunctionChain::argument_nodes`.
SQLQueryPiece applyLabelManipulationFunction(
    const std::vector<const PrometheusQueryTree::Function *> & function_nodes,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context);

}
