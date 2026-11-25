#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunctionOverRange.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/dropMetricName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getGridAggregateFunctionArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fixedAtModifier.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
    struct ImplInfo
    {
        std::string_view ch_function_name;
        bool drop_metric_name = true;

        /// The aggregate function returns a sample's value (can be Float32), a sample's timestamp (a DateTime type) or a count (UInt64)
        /// instead of Float64, so the result must be cast.
        bool needs_cast_to_float64 = false;

        /// The aggregate function has the argument form `(samples, histograms)` returning the tuple of the float grid and the histogram
        /// grid (see applyFunctionOverRangeWithHistograms); a range vector with histograms can reach only such functions.
        bool supports_histograms = false;
    };

    /// Returns information about how the specified prometheus function is implemented.
    /// Returns nullptr if not found.
    const ImplInfo * getImplInfo(std::string_view function_name)
    {
        static const std::unordered_map<std::string_view, ImplInfo> impl_map = {
            {"rate",
             {
                 "timeSeriesRateToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ false,
                 /* supports_histograms = */ true,
             }},

            {"increase",
             {
                 "timeSeriesIncreaseToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ false,
                 /* supports_histograms = */ true,
             }},

            {"irate",
             {
                 "timeSeriesInstantRateToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ false,
                 /* supports_histograms = */ true,
             }},

            {"delta",
             {
                 "timeSeriesDeltaToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ false,
                 /* supports_histograms = */ true,
             }},

            {"idelta",
             {
                 "timeSeriesInstantDeltaToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ false,
                 /* supports_histograms = */ true,
             }},

            {"first_over_time",
             {
                 "timeSeriesFirstToGrid",
                 /* drop_metric_name = */ false,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"ts_of_first_over_time",
             {
                 "timeSeriesTimestampOfFirstToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"last_over_time",
             {
                 "timeSeriesLastToGrid",
                 /* drop_metric_name = */ false,
                 /* needs_cast_to_float64 = */ true,
                 /* supports_histograms = */ true,
             }},

            {"ts_of_last_over_time",
             {
                 "timeSeriesTimestampOfLastToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"max_over_time",
             {
                 "timeSeriesMaxToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"ts_of_max_over_time",
             {
                 "timeSeriesTimestampOfMaxToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"min_over_time",
             {
                 "timeSeriesMinToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"ts_of_min_over_time",
             {
                 "timeSeriesTimestampOfMinToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"present_over_time",
             {
                 "timeSeriesPresentToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"deriv",
             {
                 "timeSeriesDerivToGrid",
                 /* drop_metric_name = */ true,
             }},

            {"changes",
             {
                 "timeSeriesChangesToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"resets",
             {
                 "timeSeriesResetsToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"sum_over_time",
             {
                 "timeSeriesSumToGrid",
                 /* drop_metric_name = */ true,
             }},

            {"avg_over_time",
             {
                 "timeSeriesAvgToGrid",
                 /* drop_metric_name = */ true,
             }},

            {"count_over_time",
             {
                 "timeSeriesCountToGrid",
                 /* drop_metric_name = */ true,
                 /* needs_cast_to_float64 = */ true,
             }},

            {"mad_over_time",
             {
                 "timeSeriesMadToGrid",
                 /* drop_metric_name = */ true,
             }},

            {"stddev_over_time",
             {
                 "timeSeriesStddevToGrid",
                 /* drop_metric_name = */ true,
             }},

            {"stdvar_over_time",
             {
                 "timeSeriesStdvarToGrid",
                 /* drop_metric_name = */ true,
             }},
        };

        auto it = impl_map.find(function_name);
        if (it == impl_map.end())
            return nullptr;

        return &it->second;
    }

    /// A range function over a range vector reading the histogram samples too (StoreMethod::SAMPLES_WITH_HISTOGRAMS, see
    /// selectorRequestsHistograms): the aggregate function's form `(samples, histograms)` returns the float grid and the histogram
    /// grid in one tuple, which the second step unpacks into the columns of StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS. Only functions
    /// with `ImplInfo::supports_histograms` have that form.
    SQLQueryPiece applyFunctionOverRangeWithHistograms(
        const Node * node,
        std::string_view function_name,
        const ImplInfo & impl_info,
        SQLQueryPiece && argument,
        const NodeEvaluationRange & node_range,
        std::optional<bool> drop_metric_name,
        ConverterContext & context)
    {
        chassert(argument.store_method == StoreMethod::SAMPLES_WITH_HISTOGRAMS);
        if (!impl_info.supports_histograms)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Function {} can't be applied to expression {} with histogram samples",
                            function_name, getPromQLText(argument, context));
        }

        const auto aggregation_range = getRangeAggregationRange(argument, node_range, context);

        /// Step 1:
        /// SELECT group,
        ///        <aggregate_function>(<start_time>, <end_time>, <step>, <window>)(samples, histograms) AS values_and_histograms
        /// FROM <range_vector>
        /// GROUP BY group
        ASTPtr aggregation_query;
        {
            SelectQueryBuilder builder;
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            builder.select_list.push_back(addParametersToAggregateFunction(
                makeASTFunction(impl_info.ch_function_name, getGridAggregateFunctionSampleArguments(argument, context)),
                timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
                timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
                timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
                timeSeriesDurationToAST(node_range.window, context.result_timestamp_type)));
            builder.select_list.back()->setAlias(ColumnNames::ValuesAndHistograms);

            builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            context.subqueries.emplace_back(context.subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE);
            builder.from_table = context.subqueries.back().name;

            aggregation_query = builder.getSelectQuery();
        }

        /// Step 2:
        /// SELECT group,
        ///        CAST(tupleElement(values_and_histograms, 'values'), 'Array(Nullable(Float64))') AS values,
        ///        tupleElement(values_and_histograms, 'histograms') AS histograms
        /// FROM <step1>
        ASTPtr unpacking_query;
        {
            SelectQueryBuilder builder;
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            for (const char * const grid_name : {ColumnNames::Values, ColumnNames::Histograms})
            {
                ASTPtr grid = makeASTFunction(
                    "tupleElement", make_intrusive<ASTIdentifier>(ColumnNames::ValuesAndHistograms), make_intrusive<ASTLiteral>(String{grid_name}));

                /// The float grid of the tuple has the type the float form of the function returns, so it gets the cast of
                /// the float form (see `needs_cast_to_float64`).
                const bool is_float_grid = (std::string_view{grid_name} == ColumnNames::Values);
                if (is_float_grid && impl_info.needs_cast_to_float64)
                    grid = makeASTFunction("CAST", std::move(grid), make_intrusive<ASTLiteral>("Array(Nullable(Float64))"));

                grid->setAlias(grid_name);
                builder.select_list.push_back(std::move(grid));
            }

            context.subqueries.emplace_back(context.subqueries.size(), std::move(aggregation_query), SQLSubqueryType::TABLE);
            builder.from_table = context.subqueries.back().name;

            unpacking_query = builder.getSelectQuery();
        }

        SQLQueryPiece res = argument;
        res.node = node;
        res.scalar_value = {};
        res.select_query = std::move(unpacking_query);
        res.type = ResultType::INSTANT_VECTOR;
        res.store_method = StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS;
        res.start_time = node_range.start_time;
        res.end_time = node_range.end_time;
        res.step = node_range.step;

        /// The same metric-name policy as for the float grid.
        if (drop_metric_name.value_or(impl_info.drop_metric_name))
            res = dropMetricName(std::move(res), context);
        return res;
    }
}


bool isFunctionOverRange(std::string_view function_name)
{
    return getImplInfo(function_name) != nullptr;
}


bool isFunctionOverRangeWithHistograms(std::string_view function_name)
{
    const auto * impl_info = getImplInfo(function_name);
    return impl_info && impl_info->supports_histograms;
}


SQLQueryPiece applyFunctionOverRange(
    const PrometheusQueryTree::Function * function_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArguments(function_node, arguments, 1);
    checkArgumentType(function_node, arguments, 0, ResultType::RANGE_VECTOR, context);

    return applyFunctionOverRange(function_node, function_node->function_name, std::move(arguments), context);
}


SQLQueryPiece applyFunctionOverRange(
    const Node * node,
    std::string_view function_name,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context,
    std::optional<bool> drop_metric_name)
{
    const auto * impl_info = getImplInfo(function_name);
    chassert(impl_info);

    auto node_range = context.node_range_getter.getEvaluationRange(node);
    if (node_range.empty())
        return SQLQueryPiece{node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    auto start_time = node_range.start_time;
    auto end_time = node_range.end_time;
    auto step = node_range.step;
    auto window = node_range.window;

    auto argument = std::move(arguments[0]);

    if (argument.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY}; /// The range vector is empty, so is the result.

    if (argument.store_method == StoreMethod::SAMPLES_WITH_HISTOGRAMS)
        return applyFunctionOverRangeWithHistograms(node, function_name, *impl_info, std::move(argument), node_range, drop_metric_name, context);

    ASTs aggregate_function_arguments = getGridAggregateFunctionSampleArguments(argument, context);

    const auto aggregation_range = getRangeAggregationRange(argument, node_range, context);

    /// A range vector made from a scalar has no `group` column. The result is still a vector grid with one series without
    /// tags, because the aggregate function returns NULL for a window without enough samples and only VECTOR_GRID can hold NULL.
    const bool from_scalar = (argument.store_method == StoreMethod::CONST_SCALAR)
        || (argument.store_method == StoreMethod::SINGLE_SCALAR) || (argument.store_method == StoreMethod::SCALAR_GRID);

    SelectQueryBuilder builder;

    if (from_scalar)
    {
        builder.select_list.push_back(timeSeriesNoTagsGroupToAST());
        builder.select_list.back()->setAlias(ColumnNames::Group);
    }
    else
    {
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
    }

    /// <aggregate_function>(<timestamps>, <values>) AS values
    ASTPtr aggregate_values = addParametersToAggregateFunction(
        makeASTFunction(impl_info->ch_function_name, std::move(aggregate_function_arguments)),
        timeSeriesTimestampToAST(aggregation_range.start_time, context.result_timestamp_type),
        timeSeriesTimestampToAST(aggregation_range.end_time, context.result_timestamp_type),
        timeSeriesDurationToAST(aggregation_range.step, context.result_timestamp_type),
        timeSeriesDurationToAST(window, context.result_timestamp_type));

    if (impl_info->needs_cast_to_float64)
    {
        /// CAST(<aggregate_function>(timestamp, value), 'Array(Nullable(Float64))')
        /// See `needs_cast_to_float64`; a timestamp becomes seconds since 1970-01-01 as in Prometheus. The cast does nothing
        /// for Float64 and is cheap anyway: the aggregated grid is much smaller than the raw data.
        aggregate_values = makeASTFunction("CAST", std::move(aggregate_values), make_intrusive<ASTLiteral>("Array(Nullable(Float64))"));
    }

    builder.select_list.push_back(std::move(aggregate_values));
    builder.select_list.back()->setAlias(ColumnNames::Values);

    if (!from_scalar)
        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

    if (argument.select_query)
    {
        auto & subqueries = context.subqueries;
        subqueries.emplace_back(subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE);
        builder.from_table = subqueries.back().name;
    }

    SQLQueryPiece res = argument;
    res.node = node;
    res.scalar_value = {};

    res.select_query = builder.getSelectQuery();
    res.type = ResultType::INSTANT_VECTOR;
    res.store_method = StoreMethod::VECTOR_GRID;
    res.start_time = start_time;
    res.end_time = end_time;
    res.step = step;

    if (drop_metric_name.value_or(impl_info->drop_metric_name))
        res = dropMetricName(std::move(res), context);

    return res;
}

}
