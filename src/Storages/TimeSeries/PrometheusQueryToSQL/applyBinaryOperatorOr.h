#pragma once

#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>


namespace DB::PrometheusQueryToSQL
{

inline bool isBinaryOperatorOr(std::string_view operator_name) { return operator_name == "or"; }

/// A chain of operators `or`, for example `a or b or c`, which is parsed as `(a or b) or c`.
struct BinaryOperatorOrChain
{
    /// The operators of the chain, each one after the operators nested in it, so the last one is the outermost operator.
    std::vector<const PrometheusQueryTree::BinaryOperator *> operator_nodes;

    /// The arguments of the operators which aren't operators of the chain, in the order of the query text.
    std::vector<const Node *> argument_nodes;
};

/// Collects the chain of operators `or` which ends with `operator_node`.
/// An argument of an operator continues the chain if it's an operator `or` with the same matching rules
/// (`on(tags)` or `ignoring(tags)`) and its result isn't repeated over a range.
/// The operator `or` is associative if the matching rules are the same, so the nesting of the operators doesn't matter:
/// both `(a or b) or c` and `a or (b or c)` give the arguments `a`, `b`, `c`.
/// The chain contains only `operator_node` if none of its arguments is such an operator.
BinaryOperatorOrChain getBinaryOperatorOrChain(const PrometheusQueryTree::BinaryOperator * operator_node, const ConverterContext & context);

/// Applies a chain of operators `or`. Three or more arguments are combined in one pass, so each argument is read once
/// and the size of the query grows linearly with the length of the chain.
/// `operator_nodes` are `BinaryOperatorOrChain::operator_nodes`,
/// `arguments` are the converted `BinaryOperatorOrChain::argument_nodes`.
SQLQueryPiece applyBinaryOperatorOr(
    const std::vector<const PrometheusQueryTree::BinaryOperator *> & operator_nodes,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context);

}
