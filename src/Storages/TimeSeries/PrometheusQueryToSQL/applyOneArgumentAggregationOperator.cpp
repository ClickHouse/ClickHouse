#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentAggregationOperator.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/toVectorGrid.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForAggregationOperator.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <unordered_map>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    struct ImplInfo
    {
        OneArgumentAggregationTransform transform_ast;
        HistogramsInAggregation histograms = HistogramsInAggregation::Skipped;
    };

    /// The result of `count` over `counts`, the numbers of the series with a sample at each step:
    /// CAST(arrayMap(x -> nullIf(x, 0), counts), 'Array(Nullable(Float64))')
    ASTPtr makeCountResult(ASTPtr && counts)
    {
        /// A count of 0 at a step is no value there, so it becomes NULL.
        /// Cast to Float64: a subquery like `rate(count(m)[5m:1m])` feeds this grid into a
        /// `timeSeries*ToGrid` aggregate, which accepts only floats.
        return makeASTFunction(
            "CAST",
            makeASTFunction(
                "arrayMap",
                makeASTFunction(
                    "lambda",
                    makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x")),
                    makeASTFunction("nullIf", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTLiteral>(0u))),
                std::move(counts)),
            make_intrusive<ASTLiteral>("Array(Nullable(Float64))"));
    }

    ASTPtr valuesColumn()
    {
        return make_intrusive<ASTIdentifier>(ColumnNames::Values);
    }

    ASTPtr histogramsColumn()
    {
        return make_intrusive<ASTIdentifier>(ColumnNames::Histograms);
    }

    /// The result of `group` over `present`, an array which is not NULL at the steps where a series has a sample:
    /// arrayMap(x -> if(isNotNull(x), 1., NULL), present)
    ASTPtr makeGroupResult(bool handle_histograms)
    {
        auto present = handle_histograms
            ? makeASTFunction("timeSeriesGridCount", valuesColumn(), histogramsColumn())
            : makeASTFunction("anyForEach", valuesColumn());
        return makeASTFunction(
            "arrayMap",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x")),
                makeASTFunction(
                    "if",
                    makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>("x")),
                    timeSeriesScalarToAST(1),
                    make_intrusive<ASTLiteral>(Field{} /* NULL */))),
            std::move(present));
    }

    const ImplInfo * getImplInfo(std::string_view operator_name)
    {
        static const std::unordered_map<std::string_view, ImplInfo> impl_map = {
            {"sum",
             {
                 [](bool handle_histograms) -> ASTPtr
                 {
                     if (handle_histograms)
                         return makeASTFunction("timeSeriesGridSum", valuesColumn(), histogramsColumn());
                     return makeASTFunction("sumForEach", valuesColumn());
                 },
                 HistogramsInAggregation::Aggregated,
             }},

            {"min",
             {
                [](bool /* handle_histograms */) -> ASTPtr
                { return makeASTFunction("minForEach", valuesColumn()); },
            }},

            {"max",
             {
                [](bool /* handle_histograms */) -> ASTPtr
                { return makeASTFunction("maxForEach", valuesColumn()); },
            }},

            {"avg",
             {
                [](bool handle_histograms) -> ASTPtr
                {
                    if (handle_histograms)
                        return makeASTFunction("timeSeriesGridAvg", valuesColumn(), histogramsColumn());
                    return makeASTFunction("avgForEach", valuesColumn());
                },
                HistogramsInAggregation::Aggregated,
            }},

            {"count",
             {
                [](bool handle_histograms) -> ASTPtr
                {
                    if (handle_histograms)
                        return makeASTFunction("timeSeriesGridCount", valuesColumn(), histogramsColumn());
                    /// countForEach is special: it returns UInt64 and not Nullable: if all the inputs at any specific position are NULLs,
                    /// countForEach produces 0 at this position instead of NULL.
                    return makeCountResult(makeASTFunction("countForEach", valuesColumn()));
                },
                HistogramsInAggregation::Counted,
            }},

            {"stddev",
             {
                [](bool /* handle_histograms */) -> ASTPtr
                { return makeASTFunction("stddevPopStableForEach", valuesColumn()); },
            }},

            {"stdvar",
             {
                [](bool /* handle_histograms */) -> ASTPtr
                { return makeASTFunction("varPopStableForEach", valuesColumn()); },
            }},

            {"group",
             {
                [](bool handle_histograms) -> ASTPtr
                { return makeGroupResult(handle_histograms); },
                HistogramsInAggregation::Counted,
            }},
        };

        auto it = impl_map.find(operator_name);
        if (it == impl_map.end())
            return nullptr;

        return &it->second;
    }
}


bool isOneArgumentAggregationOperator(std::string_view operator_name)
{
    return getImplInfo(operator_name) != nullptr;
}


OneArgumentAggregationTransform getOneArgumentAggregationTransform(std::string_view operator_name)
{
    const auto * impl_info = getImplInfo(operator_name);
    return impl_info ? impl_info->transform_ast : nullptr;
}


HistogramsInAggregation getHistogramsInAggregation(std::string_view operator_name)
{
    const auto * impl_info = getImplInfo(operator_name);
    return impl_info ? impl_info->histograms : HistogramsInAggregation::Skipped;
}


SQLQueryPiece applyOneArgumentAggregationOperator(
    const PrometheusQueryTree::AggregationOperator * operator_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    const auto & operator_name = operator_node->operator_name;
    const auto * impl_info = getImplInfo(operator_name);
    chassert(impl_info);

    checkNumberOfArguments(operator_node, arguments, 1);
    checkArgumentType(operator_node, arguments, 0, ResultType::INSTANT_VECTOR, context);

    auto & argument = arguments[0];

    /// If the argument is empty then the result is also empty.
    if (argument.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{operator_node, operator_node->result_type, StoreMethod::EMPTY};

    const bool with_histograms = (argument.store_method == StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS);
    /// The selectors below an operator skipping histograms don't read them (see selectorRequestsHistograms).
    if (with_histograms && (impl_info->histograms == HistogramsInAggregation::Skipped))
        throwUnexpectedStoreMethod(argument, context);
    if (!with_histograms)
        argument = toVectorGrid(std::move(argument), context);

    /// The histograms aggregated by `sum` and `avg` are histograms, `count` and `group` give floats.
    const bool result_with_histograms = with_histograms && (impl_info->histograms == HistogramsInAggregation::Aggregated);
    const char * const result_alias = result_with_histograms ? ColumnNames::ValuesAndHistograms : ColumnNames::Values;

    auto res = argument;
    res.node = operator_node;
    res.store_method = result_with_histograms ? StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS : StoreMethod::VECTOR_GRID;

    /// Step 1: aggregate over series, using `new_group` as an intermediate alias to avoid
    /// ambiguity with the input `group` column when the alias and the source column share the same name.
    /// SELECT <new_group> AS new_group, <aggregate>(values) AS values
    /// FROM <vector_grid>
    /// [GROUP BY new_group]
    /// or for a vector grid with histograms:
    /// SELECT <new_group> AS new_group, timeSeriesGridSum(values, histograms) AS values_and_histograms
    /// or for the operators counting the samples of either kind:
    /// SELECT <new_group> AS new_group, <result>(timeSeriesGridCount(values, histograms)) AS values
    ASTPtr aggregation_query;
    {
        SelectQueryBuilder builder;

        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        ASTPtr new_group = transformGroupASTForAggregationOperator(
            operator_node, make_intrusive<ASTIdentifier>(ColumnNames::Group), res.metric_name_count, /*drop_metric_name=*/ true);

        builder.select_list.push_back(std::move(new_group));
        builder.select_list.back()->setAlias(ColumnNames::NewGroup);

        builder.select_list.push_back(impl_info->transform_ast(with_histograms));
        builder.select_list.back()->setAlias(result_alias);

        if (operator_node->by || operator_node->without)
            builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        aggregation_query = builder.getSelectQuery();
    }

    /// Step 2: rename `new_group` back to `group` and drop empty grids (a WHERE, so `values` cannot bind to the input column
    /// under prefer_column_name_to_alias).
    /// SELECT new_group AS group, values
    /// FROM <step1>
    /// WHERE notEmpty(values)
    /// or for a vector grid with histograms:
    /// SELECT new_group AS group,
    ///        tupleElement(values_and_histograms, 'values') AS values,
    ///        tupleElement(values_and_histograms, 'histograms') AS histograms
    /// FROM <step1>
    /// WHERE notEmpty(values) OR notEmpty(histograms)
    {
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(aggregation_query), SQLSubqueryType::TABLE});

        SelectQueryBuilder builder;
        builder.from_table = context.subqueries.back().name;
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
        builder.select_list.back()->setAlias(ColumnNames::Group);

        if (result_with_histograms)
        {
            for (const char * const grid_name : {ColumnNames::Values, ColumnNames::Histograms})
            {
                builder.select_list.push_back(makeASTFunction(
                    "tupleElement", make_intrusive<ASTIdentifier>(ColumnNames::ValuesAndHistograms), make_intrusive<ASTLiteral>(String{grid_name})));
                builder.select_list.back()->setAlias(grid_name);
            }

            /// An array is empty when its kind has no result at any step (see StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS).
            builder.where = makeASTFunction(
                "or",
                makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Values)),
                makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Histograms)));
        }
        else
        {
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
            builder.where = makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Values));
        }

        res.select_query = builder.getSelectQuery();
    }

    return res;
}

}
