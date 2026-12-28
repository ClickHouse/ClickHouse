#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOneArgumentAggregationOperator.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>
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
        /// Aggregates the `values` grids. The shards can run it with -State and the initiator with -Merge.
        String aggregate_function;
        /// Makes the result of the aggregated grid, nullptr if the aggregated grid is the result.
        ASTPtr (*finish)(ASTPtr && aggregated) = nullptr;
    };

    const ImplInfo * getImplInfo(std::string_view operator_name)
    {
        static const std::unordered_map<std::string_view, ImplInfo> impl_map = {
            {"sum", {"sumForEach"}},
            {"min", {"minForEach"}},
            {"max", {"maxForEach"}},
            {"avg", {"timeSeriesAvgForEach"}},

            {"count",
             {
                "countForEach",
                [](ASTPtr && counts) -> ASTPtr
                {
                    /// countForEach is special: it returns UInt64 and not Nullable: if all the inputs at any specific position are NULLs,
                    /// countForEach produces 0 at this position instead of NULL. So we need to convert it to NULL with arrayMap.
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
                },
            }},

            {"stddev", {"stddevPopStableForEach"}},
            {"stdvar", {"varPopStableForEach"}},

            {"group",
             {
                "anyForEach",
                [](ASTPtr && any_values) -> ASTPtr
                {
                    /// arrayMap(x -> if(isNotNull(x), 1., NULL), anyForEach(values))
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
                        std::move(any_values));
                },
            }},
        };

        auto it = impl_map.find(operator_name);
        if (it == impl_map.end())
            return nullptr;

        return &it->second;
    }

    ASTPtr finishAggregation(const ImplInfo & impl_info, ASTPtr && aggregated)
    {
        return impl_info.finish ? impl_info.finish(std::move(aggregated)) : aggregated;
    }
}


bool isOneArgumentAggregationOperator(std::string_view operator_name)
{
    return getImplInfo(operator_name) != nullptr;
}


OneArgumentAggregationTransform getOneArgumentAggregationTransform(std::string_view operator_name)
{
    const auto * impl_info = getImplInfo(operator_name);
    if (!impl_info)
        return {};
    return [impl_info](ASTPtr && values)
    { return finishAggregation(*impl_info, makeASTFunction(impl_info->aggregate_function, std::move(values))); };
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

    argument = toVectorGrid(std::move(argument), context);

    auto res = argument;
    res.node = operator_node;

    ASTPtr new_group = transformGroupASTForAggregationOperator(
        operator_node, make_intrusive<ASTIdentifier>(ColumnNames::Group), res.metric_name_count, /*drop_metric_name=*/ true);

    /// Step 1: aggregate over series, using `new_group` as an intermediate alias to avoid
    /// ambiguity with the input `group` column when the alias and the source column share the same name.
    ASTPtr aggregation_query;
    if (const auto * shard_grids = getShardGrids(argument); shard_grids && context.distributed->series_on_one_shard)
    {
        /// Each series is on one shard, so every shard aggregates its own series and the initiator merges the states.
        /// Per shard: SELECT <new_group> AS new_group, timeSeriesGroupToTags(new_group) AS tags, <aggregate_function>State(values) AS values
        ///            FROM view(<shard grids>) GROUP BY new_group
        SelectQueryBuilder shard_builder;

        shard_builder.select_list.push_back(std::move(new_group));
        shard_builder.select_list.back()->setAlias(ColumnNames::NewGroup);

        shard_builder.select_list.push_back(
            makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(ColumnNames::NewGroup)));
        shard_builder.select_list.back()->setAlias(ColumnNames::Tags);

        shard_builder.select_list.push_back(
            makeASTFunction(impl_info->aggregate_function + "State", make_intrusive<ASTIdentifier>(ColumnNames::Values)));
        shard_builder.select_list.back()->setAlias(ColumnNames::Values);

        shard_builder.from_table_function = makeASTFunction("view", makeShardGridsQuery(*shard_grids, context));
        shard_builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        context.subqueries.emplace_back(SQLSubquery{
            context.subqueries.size(), collectFromShards(shard_builder.getSelectQuery(), {ColumnNames::Values}, context), SQLSubqueryType::TABLE});

        /// SELECT group AS new_group, <aggregate_function>Merge(values) AS values FROM <collected states> GROUP BY new_group
        SelectQueryBuilder builder;
        builder.from_table = context.subqueries.back().name;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        builder.select_list.back()->setAlias(ColumnNames::NewGroup);

        builder.select_list.push_back(finishAggregation(
            *impl_info, makeASTFunction(impl_info->aggregate_function + "Merge", make_intrusive<ASTIdentifier>(ColumnNames::Values))));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        aggregation_query = builder.getSelectQuery();
    }
    else
    {
        SelectQueryBuilder builder;

        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        builder.select_list.push_back(std::move(new_group));
        builder.select_list.back()->setAlias(ColumnNames::NewGroup);

        builder.select_list.push_back(
            finishAggregation(*impl_info, makeASTFunction(impl_info->aggregate_function, make_intrusive<ASTIdentifier>(ColumnNames::Values))));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        if (operator_node->by || operator_node->without)
            builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        aggregation_query = builder.getSelectQuery();
    }

    /// Step 2: rename `new_group` back to `group` and drop empty grids (a WHERE, so `values` cannot bind to the input column
    /// under prefer_column_name_to_alias).
    {
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(aggregation_query), SQLSubqueryType::TABLE});

        SelectQueryBuilder builder;
        builder.from_table = context.subqueries.back().name;
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
        builder.select_list.back()->setAlias(ColumnNames::Group);
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
        builder.where = makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::Values));

        res.select_query = builder.getSelectQuery();
    }

    return res;
}

}
