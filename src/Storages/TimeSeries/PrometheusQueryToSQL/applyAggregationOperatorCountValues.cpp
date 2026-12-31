#include <Storages/TimeSeries/PrometheusQueryToSQL/applyAggregationOperatorCountValues.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/stepsInTimeSeriesRange.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/checkArguments.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/toVectorGrid.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForAggregationOperator.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <Common/Exception.h>
#include <Common/isValidUTF8.h>
#include <Common/quoteString.h>

#include <algorithm>
#include <limits>


namespace DB::ErrorCodes
{
extern const int CANNOT_EXECUTE_PROMQL_QUERY;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
constexpr const char * SAMPLE = "sample";
constexpr const char * TIME_INDEX = "time_index";
constexpr const char * VALUE_BITS = "value_bits";
constexpr const char * VALUE_COUNT = "value_count";
}


SQLQueryPiece applyAggregationOperatorCountValues(
    const PrometheusQueryTree::AggregationOperator * operator_node, std::vector<SQLQueryPiece> && arguments, ConverterContext & context)
{
    checkNumberOfArguments(operator_node, arguments, 2);
    checkArgumentType(operator_node, arguments, 0, ResultType::STRING, context);
    checkArgumentType(operator_node, arguments, 1, ResultType::INSTANT_VECTOR, context);

    const auto * label_argument_node = operator_node->getArguments().at(0);
    const auto * label_node = static_cast<const PrometheusQueryTree::StringLiteral *>(label_argument_node);
    const String & label_name = label_node->string;
    if (label_name.empty() || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(label_name.data()), label_name.size()))
    {
        throw Exception(
            ErrorCodes::CANNOT_EXECUTE_PROMQL_QUERY,
            "{} received invalid label name {}",
            operator_node->getTypeAndName(),
            quoteString(label_name));
    }

    auto & vector_argument = arguments[1];
    if (vector_argument.store_method == StoreMethod::EMPTY)
        return SQLQueryPiece{operator_node, operator_node->result_type, StoreMethod::EMPTY};

    vector_argument = toVectorGrid(std::move(vector_argument), context);

    SQLQueryPiece res = vector_argument;
    res.node = operator_node;

    /// `without` removes the value label if it lists the label, and it always removes the metric name.
    const bool has_value_label = !operator_node->without
        || (label_name != kMetricName && std::ranges::find(operator_node->labels, label_name) == operator_node->labels.end());

    /// Step 1: get the group of the result for each series, without the value label.
    ASTPtr regrouped_query;
    {
        SelectQueryBuilder builder;
        context.subqueries.emplace_back(
            SQLSubquery{context.subqueries.size(), std::move(vector_argument.select_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        ASTPtr new_group = transformGroupASTForAggregationOperator(
            operator_node, make_intrusive<ASTIdentifier>(ColumnNames::Group), res.metric_name_count, /*drop_metric_name=*/ true);

        if (has_value_label)
        {
            /// The value replaces a label with the same name, so series that differ only in that label are counted together.
            new_group = makeASTFunction("timeSeriesRemoveTag", std::move(new_group), make_intrusive<ASTLiteral>(label_name));
            if (label_name == kMetricName)
                res.metric_name_count = MetricNameCount::UNKNOWN;
        }

        builder.select_list.push_back(std::move(new_group));
        builder.select_list.back()->setAlias(ColumnNames::NewGroup);
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));

        regrouped_query = builder.getSelectQuery();
    }

    /// Step 2: unroll each per-series values array into one row per non-null grid point.
    ASTPtr unrolled_query;
    {
        SelectQueryBuilder builder;
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(regrouped_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        auto array_join = makeASTFunction(
            "arrayJoin",
            makeASTFunction(
                "arrayZip",
                makeASTFunction("arrayEnumerate", make_intrusive<ASTIdentifier>(ColumnNames::Values)),
                make_intrusive<ASTIdentifier>(ColumnNames::Values)));
        array_join->setAlias(SAMPLE);

        builder.select_list.push_back(makeASTFunction("tupleElement", std::move(array_join), make_intrusive<ASTLiteral>(1u)));
        builder.select_list.back()->setAlias(TIME_INDEX);

        auto sample_value = makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(SAMPLE), make_intrusive<ASTLiteral>(2u));

        if (has_value_label)
        {
            /// The key is the bits of the value because `0` and `-0` are different label values. All NaNs are the same label value.
            auto value = makeASTFunction("assumeNotNull", sample_value->clone());
            auto is_nan = makeASTFunction("isNaN", value->clone());
            builder.select_list.push_back(makeASTFunction(
                "reinterpretAsUInt64",
                makeASTFunction(
                    "if", std::move(is_nan), timeSeriesScalarToAST(std::numeric_limits<Float64>::quiet_NaN()), std::move(value))));
            builder.select_list.back()->setAlias(VALUE_BITS);
        }

        builder.where = makeASTFunction("isNotNull", std::move(sample_value));
        unrolled_query = builder.getSelectQuery();
    }

    /// Step 3: count the samples of each group with the same value at each grid point.
    ASTPtr counted_query;
    {
        SelectQueryBuilder builder;
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(unrolled_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));
        if (has_value_label)
            builder.select_list.push_back(make_intrusive<ASTIdentifier>(VALUE_BITS));
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(TIME_INDEX));

        for (const auto & key : builder.select_list)
            builder.group_by.push_back(key->clone());

        builder.select_list.push_back(makeASTFunction("count"));
        builder.select_list.back()->setAlias(VALUE_COUNT);

        counted_query = builder.getSelectQuery();
    }

    /// Step 4: collect the counts of each group and value into a grid, and add the value label.
    {
        SelectQueryBuilder builder;
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(counted_query), SQLSubqueryType::TABLE});
        builder.from_table = context.subqueries.back().name;

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::NewGroup));

        ASTPtr group = make_intrusive<ASTIdentifier>(ColumnNames::NewGroup);
        if (has_value_label)
        {
            builder.group_by.push_back(make_intrusive<ASTIdentifier>(VALUE_BITS));
            group = makeASTFunction(
                "timeSeriesTagsToGroup",
                makeASTFunction("timeSeriesGroupToTags", std::move(group)),
                make_intrusive<ASTLiteral>(label_name),
                makeASTFunction(
                    "timeSeriesPrometheusValueToString",
                    makeASTFunction("reinterpretAsFloat64", make_intrusive<ASTIdentifier>(VALUE_BITS))));
        }
        builder.select_list.push_back(std::move(group));
        builder.select_list.back()->setAlias(ColumnNames::Group);

        /// `mapPopulateSeries` fills the gaps between the first index and the last step with zeros, and `arrayResize` adds the zeros
        /// before the first index.
        const size_t num_steps = stepsInTimeSeriesRange(res.start_time, res.end_time, res.step);
        auto counts_from_first_index = makeASTFunction(
            "tupleElement",
            makeASTFunction(
                "mapPopulateSeries",
                makeASTFunction("groupArray", make_intrusive<ASTIdentifier>(TIME_INDEX)),
                makeASTFunction("groupArray", make_intrusive<ASTIdentifier>(VALUE_COUNT)),
                make_intrusive<ASTLiteral>(num_steps)),
            make_intrusive<ASTLiteral>(2u));
        auto counts = makeASTFunction(
            "arrayResize", std::move(counts_from_first_index), make_intrusive<ASTLiteral>(-static_cast<Int64>(num_steps)));
        auto nullable_count = makeASTFunction(
            "nullIf", timeSeriesScalarASTCast(make_intrusive<ASTIdentifier>("x")), timeSeriesScalarToAST(0));

        builder.select_list.push_back(makeASTFunction("arrayMap", makeASTLambda({"x"}, std::move(nullable_count)), std::move(counts)));
        builder.select_list.back()->setAlias(ColumnNames::Values);

        res.select_query = builder.getSelectQuery();
    }

    return res;
}

}
