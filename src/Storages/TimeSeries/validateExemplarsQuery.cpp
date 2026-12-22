#include <Storages/TimeSeries/validateExemplarsQuery.h>

#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Interpreters/StorageID.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>

#include <memory>
#include <string_view>
#include <unordered_map>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// The parser doesn't check the argument types and counts of functions, the conversion to SQL does.
/// The SQL is never run, so it may name a table that doesn't exist.
void checkConversionToSQL(const PrometheusQueryTree::Node & root, UInt32 time_scale)
{
    VectorWithMemoryTracking<std::unique_ptr<PrometheusQueryTree::Node>> nodes;
    const auto * new_root = root.clone(nodes);
    PrometheusQueryEvaluationSettings evaluation_settings;
    evaluation_settings.time_series_storage_id = StorageID{"default", "query_exemplars"};
    evaluation_settings.table_timestamp_type = make_intrusive<DataTypeDateTime64>(3);
    evaluation_settings.use_current_time = true;
    auto checked_query = std::make_shared<PrometheusQueryTree>(std::move(nodes), new_root, time_scale);
    (void)PrometheusQueryToSQL::Converter{checked_query, evaluation_settings}.getSQL();
}

/// Prometheus checks the values of parameters and label names only when it evaluates a query, the SQL conversion checks them.
/// So such an argument is replaced with a constant of the same type, after a non-literal one is checked on its own.
void replaceParametersWithConstants(
    PrometheusQueryTree::Node & node, VectorWithMemoryTracking<std::unique_ptr<PrometheusQueryTree::Node>> & constants, UInt32 time_scale)
{
    bool has_scalar_parameter = false;
    size_t first_label_name = node.children.size();
    if (node.node_type == PrometheusQueryTree::NodeType::Function)
    {
        const auto & function_name = typeid_cast<const PrometheusQueryTree::Function &>(node).function_name;
        has_scalar_parameter = (function_name == "histogram_quantile") || (function_name == "quantile_over_time");
        if ((function_name == "label_replace") || (function_name == "label_join"))
            first_label_name = 1;
    }
    else if ((node.node_type == PrometheusQueryTree::NodeType::AggregationOperator) && (node.children.size() == 2))
    {
        /// The parameter of `quantile`, `topk`, `bottomk`, `limitk` and `count_values` is the first of two arguments.
        if (typeid_cast<const PrometheusQueryTree::AggregationOperator &>(node).operator_name == "count_values")
            first_label_name = 0;
        else
            has_scalar_parameter = true;
    }

    if (has_scalar_parameter && !node.children.empty() && (node.children[0]->result_type == PrometheusQueryResultType::SCALAR))
    {
        auto & parameter = node.children[0];
        if (parameter->node_type != PrometheusQueryTree::NodeType::Scalar)
            checkConversionToSQL(*parameter, time_scale);
        auto constant = std::make_unique<PrometheusQueryTree::Scalar>();
        constant->parent = &node;
        parameter = constants.emplace_back(std::move(constant)).get();
    }

    for (size_t i = first_label_name; i < node.children.size(); ++i)
    {
        if (node.children[i]->node_type != PrometheusQueryTree::NodeType::StringLiteral)
            continue;
        auto constant = std::make_unique<PrometheusQueryTree::StringLiteral>();
        constant->string = "x";
        constant->parent = &node;
        node.children[i] = constants.emplace_back(std::move(constant)).get();
    }
}

}

/// Checks a query_exemplars expression like the Prometheus parser does. Returns false if it has no selector.
bool validateExemplarsQuery(const String & query_text)
{
    using ResultType = PrometheusQueryResultType;
    /// Prometheus functions that can't be converted to SQL yet, with their argument types.
    static const std::unordered_map<std::string_view, std::vector<ResultType>> unsupported_functions = {
        {"sort", {ResultType::INSTANT_VECTOR}},
        {"sort_desc", {ResultType::INSTANT_VECTOR}},
        {"histogram_count", {ResultType::INSTANT_VECTOR}},
        {"histogram_sum", {ResultType::INSTANT_VECTOR}},
        {"histogram_avg", {ResultType::INSTANT_VECTOR}},
        {"histogram_stddev", {ResultType::INSTANT_VECTOR}},
        {"histogram_stdvar", {ResultType::INSTANT_VECTOR}},
        {"histogram_fraction", {ResultType::SCALAR, ResultType::SCALAR, ResultType::INSTANT_VECTOR}},
        {"histogram_quantiles", {ResultType::SCALAR, ResultType::STRING, ResultType::SCALAR, ResultType::SCALAR, ResultType::INSTANT_VECTOR}},
    };

    PrometheusQueryTree query{query_text};
    VectorWithMemoryTracking<std::unique_ptr<PrometheusQueryTree::Node>> nodes;
    const auto * root = query.getRoot()->clone(nodes);
    VectorWithMemoryTracking<std::unique_ptr<PrometheusQueryTree::Node>> constants;
    bool has_selector = false;
    /// `clone` puts every node after its children, so the arguments of a node are rewritten before the node itself.
    for (auto & node : nodes)
    {
        has_selector |= (node->node_type == PrometheusQueryTree::NodeType::InstantSelector);
        replaceParametersWithConstants(*node, constants, query.getTimeScale());
        if (node->node_type != PrometheusQueryTree::NodeType::Function)
            continue;
        auto & function = typeid_cast<PrometheusQueryTree::Function &>(*node);
        auto it = unsupported_functions.find(function.function_name);
        if (it == unsupported_functions.end())
            continue;

        const auto & argument_types = it->second;
        if (function.children.size() != argument_types.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function '{}' expects {} arguments, but was called with {} arguments",
                            function.function_name, argument_types.size(), function.children.size());
        for (size_t i = 0; i != argument_types.size(); ++i)
        {
            const auto * argument = function.children[i];
            if (argument->result_type != argument_types[i])
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function '{}' expects an argument of type {}, but expression {} has type {}",
                                function.function_name, argument_types[i], argument->toString(query), argument->result_type);
        }

        /// Call a convertible function with the same argument types, so the conversion still checks the arguments.
        if (function.function_name == "histogram_fraction")
        {
            function.function_name = "clamp";
            function.children = {function.children[2], function.children[0], function.children[1]};
        }
        else
        {
            /// The argument types are already checked above, so a one-argument proxy suffices.
            function.function_name = "abs";
            function.children.resize(1);
        }
    }

    checkConversionToSQL(*root, query.getTimeScale());
    return has_selector;
}

}
