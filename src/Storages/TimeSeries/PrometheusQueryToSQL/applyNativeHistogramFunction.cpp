#include <Storages/TimeSeries/PrometheusQueryToSQL/applyNativeHistogramFunction.h>

#include <Common/Exception.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentAggregationOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/tryGetInstantSelector.h>

#include <unordered_map>


namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    using Element = TimeSeriesHistogramsColumn;

    /// What a PromQL function over native histograms computes from a histogram.
    enum class HistogramStat
    {
        Count,
        Sum,
        Avg,
    };

    const auto & getHistogramStats()
    {
        static const std::unordered_map<std::string_view, HistogramStat> HISTOGRAM_STATS = {
            {"histogram_count", HistogramStat::Count},
            {"histogram_sum", HistogramStat::Sum},
            {"histogram_avg", HistogramStat::Avg},
        };

        return HISTOGRAM_STATS;
    }

    /// tupleElement(<histograms>, '<element>'): `histograms` is a histogram or an array of them.
    ASTPtr makeElement(ASTPtr histograms, Element element)
    {
        return makeASTFunction(
            "tupleElement", std::move(histograms), make_intrusive<ASTLiteral>(String{TimeSeriesHistogramsColumns::getName(element)}));
    }

    /// if(<h>.is_float, <h>.count_float, toFloat64(<h>.count_int)): the count of the observations of the histogram `h` of either
    /// flavour, as TimeSeriesHistogramPayloadColumnsView::countAt.
    ASTPtr makeCount(const String & h)
    {
        const auto element = [&](Element column) { return makeElement(make_intrusive<ASTIdentifier>(h), column); };
        return makeASTFunction(
            "if", element(Element::IsFloat), element(Element::CountFloat), makeASTFunction("toFloat64", element(Element::CountInt)));
    }

    /// Whether `node` is a range function with the histogram form applied to a range selector, optionally with `offset` and `@`
    /// modifiers, e.g. `rate(m[5m])`.
    bool isRangeFunctionWithHistogramsOverSelector(const Node * node)
    {
        if (node->node_type != NodeType::Function)
            return false;

        const auto & function = static_cast<const PrometheusQueryTree::Function &>(*node);
        if (!isFunctionOverRangeWithHistograms(function.function_name) || (function.getArguments().size() != 1))
            return false;

        const Node * argument = function.getArguments().front();
        if (argument->node_type == NodeType::Offset)
            argument = static_cast<const PrometheusQueryTree::Offset *>(argument)->getExpression();

        return argument->node_type == NodeType::RangeSelector;
    }

    /// Whether the expression `node` comes with the native histograms of its series over a table storing them (see
    /// selectorRequestsHistograms): an instant selector, a range function with the histogram form over a range selector, or an
    /// aggregation operator aggregating the histograms of such an expression.
    bool comesWithHistograms(const Node * node)
    {
        if (tryGetInstantSelector(node) || isRangeFunctionWithHistogramsOverSelector(node))
            return true;

        if (node->node_type != NodeType::AggregationOperator)
            return false;

        const auto & aggregation = static_cast<const PrometheusQueryTree::AggregationOperator &>(*node);
        return (getHistogramsInAggregation(aggregation.operator_name) == HistogramsInAggregation::Aggregated)
            && (aggregation.getArguments().size() == 1) && comesWithHistograms(aggregation.getArguments().front());
    }

    /// The values of the function per grid point, computed from the column `histograms`: NULL at a grid point without a histogram,
    /// where every element of the histogram is NULL.
    ASTPtr makeValues(HistogramStat stat)
    {
        const String h = "h";
        const auto for_each_histogram = [&](ASTPtr value)
        {
            return makeASTFunction(
                "arrayMap",
                makeASTFunction("lambda", makeASTFunction("tuple", make_intrusive<ASTIdentifier>(h)), std::move(value)),
                make_intrusive<ASTIdentifier>(ColumnNames::Histograms));
        };

        switch (stat)
        {
            case HistogramStat::Count:
                /// arrayMap(h -> <count of h>, histograms)
                return for_each_histogram(makeCount(h));

            case HistogramStat::Sum:
                /// tupleElement(histograms, 'sum')
                return makeElement(make_intrusive<ASTIdentifier>(ColumnNames::Histograms), Element::Sum);

            case HistogramStat::Avg:
                /// arrayMap(h -> h.sum / <count of h>, histograms): `nan` or an infinity for a histogram without observations, as in
                /// Prometheus.
                return for_each_histogram(
                    makeASTFunction("divide", makeElement(make_intrusive<ASTIdentifier>(h), Element::Sum), makeCount(h)));
        }

        UNREACHABLE();
    }
}


bool isNativeHistogramFunction(std::string_view function_name)
{
    return getHistogramStats().contains(function_name);
}


SQLQueryPiece applyNativeHistogramFunction(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    const HistogramStat stat = getHistogramStats().at(function_node->function_name);

    checkNumberOfArguments(function_node, arguments, 1);
    checkArgumentType(function_node, arguments, 0, ResultType::INSTANT_VECTOR, context);
    auto & argument = arguments[0];

    /// Any expression that doesn't come with the histograms of its series (see comesWithHistograms) has lost, over a table
    /// storing histograms, the ones Prometheus evaluates it to, so the function would wrongly give nothing.
    if (context.table_has_histograms && !comesWithHistograms(argument.node))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "{} is implemented only for an instant vector selector, for a function over a range vector selector evaluating "
            "native histograms, and for `sum` and `avg` of them, got {}",
            function_node->getTypeAndName(), argument.node->getTypeAndName());

    switch (argument.store_method)
    {
        case StoreMethod::EMPTY:
        case StoreMethod::CONST_SCALAR:
        case StoreMethod::SINGLE_SCALAR:
        case StoreMethod::SCALAR_GRID:
        case StoreMethod::VECTOR_GRID:
        {
            /// Prometheus evaluates these functions for the histogram samples only and skips the float samples silently, so an
            /// argument without histograms, e.g. over a table storing none, gives nothing.
            return SQLQueryPiece{function_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};
        }

        case StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS:
        {
            break;
        }

        case StoreMethod::CONST_STRING:
        case StoreMethod::SAMPLES:
        case StoreMethod::SAMPLES_WITH_HISTOGRAMS:
        case StoreMethod::TIMESTAMP_AND_VALUE:
        {
            /// Can't get in here because these store methods are incompatible with an instant vector.
            throwUnexpectedStoreMethod(argument, context);
        }
    }

    /// SELECT group, <values of the function> AS values
    /// FROM <vector_grid_with_histograms>
    /// WHERE notEmpty(histograms)
    ///
    /// The float values of the argument are dropped. The values are NULL at the grid points without a histogram, so the result is a
    /// VECTOR_GRID. An empty `histograms` array is a series without a histogram at any grid point (see
    /// StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS): its row would be a series without values, which the operators above can't tell from
    /// a duplicate series, so it is dropped.
    SelectQueryBuilder builder;
    builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

    auto values = makeValues(stat);
    values->setAlias(ColumnNames::Values);
    builder.select_list.push_back(std::move(values));

    builder.where = makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Histograms));

    context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE});
    builder.from_table = context.subqueries.back().name;

    SQLQueryPiece res{function_node, ResultType::INSTANT_VECTOR, StoreMethod::VECTOR_GRID};
    res.select_query = builder.getSelectQuery();
    res.start_time = argument.start_time;
    res.end_time = argument.end_time;
    res.step = argument.step;
    res.metric_name_count = argument.metric_name_count;

    /// The functions drop the metric name, as the other functions returning an instant vector do.
    return dropMetricName(std::move(res), context);
}

}
