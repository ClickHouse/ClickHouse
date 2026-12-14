#include <gtest/gtest.h>

#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Core/Block.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/convertFieldToType.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Core/Field.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/TreeRewriter.h>
#include <Storages/Statistics/Statistics.h>
#include <Storages/Statistics/StatisticsBasic.h>
#include <Storages/Statistics/StatisticsHistogram.h>
#include <Storages/Statistics/StatisticsStringHistogram.h>
#include <Storages/Statistics/StatisticsMinMax.h>
#include <Storages/StatisticsDescription.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/Statistics/StatisticsTDigest.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Parsers/parseQuery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <barrier>
#include <map>
#include <set>
#include <thread>

#include "config.h"

using namespace DB;

namespace DB::ErrorCodes
{
extern const int ILLEGAL_STATISTICS;
extern const int LOGICAL_ERROR;
}

namespace
{

/// Estimates the row count of a boolean `expression` over `columns` the way the planner feeds the
/// estimator: the expression is built into an `ActionsDAG` and its output node is analysed.
template <class Estimator>
UInt64 estimateRowsFor(const Estimator & estimator, const String & expression, const NamesAndTypesList & columns)
{
    ContextPtr context = getContext().context;
    ParserExpressionWithOptionalAlias parser(false);
    ASTPtr ast = parseQuery(parser, expression, 10000, 10000, 10000);
    auto syntax_result = TreeRewriter(context).analyze(ast, columns);
    ActionsDAG dag = ExpressionAnalyzer(ast, syntax_result, context).getActionsDAG(/*add_aliases=*/ false, /*remove_unused_result=*/ false);
    const auto * node = &dag.findInOutputs(ast->getColumnName());
    return estimator->estimateRelationProfile(nullptr, node).rows;
}

}

TEST(Statistics, TDigestLessThan)
{
    /// this is the simplest data which is continuous integeters.
    /// so the estimated errors should be low.

    std::vector<Int64> data;
    data.reserve(100000);
    for (int i = 0; i < 100000; i++)
        data.push_back(i);

    auto test_less_than = [](const std::vector<Int64> & data1,
                             const std::vector<double> & v,
                             const std::vector<double> & answers,
                             const std::vector<double> & eps)
    {

        DB::QuantileTDigest<Int64> t_digest;

        for (Int64 i : data1)
            t_digest.add(i);

        t_digest.compress();

        for (int i = 0; i < v.size(); i ++)
        {
            auto value = v[i];
            auto result = t_digest.getCountLessThan(value);
            auto answer = answers[i];
            auto error = eps[i];
            ASSERT_LE(result, answer * (1 + error));
            ASSERT_GE(result, answer * (1 - error));
        }
    };
    test_less_than(data, {-1, 1e9, 50000.0, 3000.0, 30.0}, {0, 100000, 50000, 3000, 30}, {0, 0, 0.001, 0.001, 0.001});

    std::reverse(data.begin(), data.end());
    test_less_than(data, {-1, 1e9, 50000.0, 3000.0, 30.0}, {0, 100000, 50000, 3000, 30}, {0, 0, 0.001, 0.001, 0.001});
}

TEST(Statistics, TryConvertToFloat64)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();

    auto converted_int = StatisticsUtils::tryConvertToFloat64(Field(Int64(-42)), data_type);
    ASSERT_TRUE(converted_int.has_value());
    EXPECT_DOUBLE_EQ(*converted_int, -42.0);

    auto converted_string = StatisticsUtils::tryConvertToFloat64(Field(String("1.25")), data_type);
    ASSERT_TRUE(converted_string.has_value());
    EXPECT_DOUBLE_EQ(*converted_string, 1.25);

    const auto decimal_type = std::make_shared<DataTypeDecimal64>(18, 2);
    auto converted_decimal = StatisticsUtils::tryConvertToFloat64(
        Field(DecimalField<Decimal64>(Decimal64(12345), 2)), decimal_type);
    ASSERT_TRUE(converted_decimal.has_value());
    EXPECT_DOUBLE_EQ(*converted_decimal, 123.45);

    const auto ipv4_type = std::make_shared<DataTypeIPv4>();
    auto converted_ipv4 = StatisticsUtils::tryConvertToFloat64(Field(IPv4(0x7f000001)), ipv4_type);
    ASSERT_TRUE(converted_ipv4.has_value());
    EXPECT_DOUBLE_EQ(*converted_ipv4, 2130706433.0);

    EXPECT_FALSE(StatisticsUtils::tryConvertToFloat64(Field(String("1.25 trailing")), data_type).has_value());
    EXPECT_FALSE(StatisticsUtils::tryConvertToFloat64(Field(Array{}), data_type).has_value());
    EXPECT_FALSE(StatisticsUtils::tryConvertToFloat64(Field(Float64(1.0)), std::make_shared<DataTypeArray>(data_type)).has_value());
}

TEST(Statistics, Estimator)
{
    /// Register scalar functions used while interpreting estimator expressions so this
    /// test does not depend on earlier tests in the binary having registered them.
    tryRegisterFunctions();

    DataTypePtr data_type = std::make_shared<DataTypeInt32>();
    /// column a, distribution 1,2...,10000
    /// column b, distribution 500,600,500,600...
    /// column c, distribution -10000, -1000, -100, -10, -1, 1, 10, 100, 1008, 1009, 1010, ...
    MutableColumnPtr a = DataTypeInt32().createColumn();
    MutableColumnPtr b = DataTypeInt32().createColumn();
    MutableColumnPtr c = DataTypeInt32().createColumn();
    Int32 c_value[] = {-100000, -1000, -100, -10, -1, 1, 10, 100};
    for (Int32 i = 0; i < 10000; i++)
    {
        a->insert(i+1);
        b->insert(i % 2 == 0 ? 500 : 600);
        c->insert(i < 8 ? c_value[i]: 1000+i);
    }

    auto mock_statistics = [&](const String & column_name)
    {
        ColumnStatisticsDescription mock_description;
        mock_description.data_type = data_type;
        std::vector<StatisticsType> stats_type_to_create({StatisticsType::TDigest, /*StatisticsType::Uniq,*/ StatisticsType::CountMinSketch});
        for (auto stats_type : stats_type_to_create)
        {
            mock_description.types_to_desc.emplace(stats_type, SingleStatisticsDescription(stats_type, nullptr, false));
        }
        ColumnDescription column_desc;
        column_desc.name = column_name;
        column_desc.type = data_type;
        column_desc.statistics = mock_description;
        return MergeTreeStatisticsFactory::instance().get(column_desc);
    };
    ColumnStatisticsPtr stats_a = mock_statistics("a");
    stats_a->build(std::move(a));
    ColumnStatisticsPtr stats_b = mock_statistics("b");
    stats_b->build(std::move(b));
    ColumnStatisticsPtr stats_c = mock_statistics("c");
    stats_c->build(std::move(c));

    ConditionSelectivityEstimatorBuilder estimator_builder(getContext().context);
    estimator_builder.addStatistics("a", stats_a);
    estimator_builder.addStatistics("b", stats_b);
    estimator_builder.addStatistics("c", stats_c);
    estimator_builder.incrementRowCount(10000);

    auto estimator = estimator_builder.getEstimator();
    NamesAndTypesList columns{{"a", data_type}, {"b", data_type}, {"c", data_type}};

    auto test_impl = [&](const String & expression, Int64 real_result, Float64 eps)
    {
        UInt64 estimated_rows = estimateRowsFor(estimator, expression, columns);
        std::cout << expression << " " << real_result << " " << estimated_rows << std::endl;
        EXPECT_LT(std::abs(real_result - static_cast<Int64>(estimated_rows)), 10000 * eps);
    };

    auto test_f = [&](const String & expression, Int64 real_result, Float64 eps = 0.001)
    {
        test_impl(expression, real_result, eps);
        /// Let's test 'not expression'
        test_impl("not(" + expression + ")", 10000-real_result, eps);
    };
    ///
    test_f("a in (1,2,3,4,5)", 5);
    test_f("a not in (1,2,3,4,5)", 10000-5);
    test_f("a < '3'", 2); /// Quoted numeric literal reaches statistics as a String Field.
    test_f("b in (2, 500, 500)", 5000);
    test_f("a < 3 and b = 500", 1);
    test_f("a < 3 and b = 500 and a < b", 1); /// unknown condition 'a < b' assumes 100% selectivity
    test_f("a < 3 or b = 600", 5001);
    test_f("not (a < 3 and b = 500)", 10000-1);
    test_f("c between -1000 and -10", 3);
    test_f("b != 500 and b != 600", 0);
    test_f("not (b != 500 and b != 600)", 10000);
    test_f("b != 500 or b != 600", 10000);
    test_f("not (b != 500 or b != 600)", 0);
    test_f("a < 3 and b != 600", 1);
    test_f("a > 3 and b != 600", 4998);
    test_f("(a > 3 or a < 10) and b != 600", 5000);
    test_f("(a > 3 and a < 10) and b != 600", 3);
    test_f("(a > 3 and a < 10) or (b != 600 and b != 500)", 6);
    test_f("(a > 3 and a < 10) or not (b != 600 and b != 500)", 10000);
    test_f("((a > 3 and a < 10) or (a > 900 and a < 1000) or (a > 9050 and a < 9060))", 114);
    test_f("(a > 3 and a < 1000) or (a > 3 and a < 1011) or (a > 3 and a < 2012)", 2008);
    test_f("(a > 3 and a < 1000) or (a > 3 and a < 1011) or (b = 500)", 5503);
    test_f("(a > 3 and a < 1000) or ((a > 3 and a < 1011) and (b = 500))", 1001, 0.05); /// 5% error
    test_f("((a > 3 and a < 1000) or (a > 3 and a < 1011)) and (b = 500)", 503);
    test_f("a = 5 and a != 6", 1);
}

TEST(Statistics, MinMaxEstimateLess)
{
    auto test_minmax = [](Field min_val, Field max_val, UInt64 row_count, Field val, Float64 expected)
    {
        StatisticsMinMax stats(min_val, max_val, row_count);
        auto result = stats.estimateLess(val);
        ASSERT_TRUE(result.has_value()) << "estimateLess returned nullopt";
        EXPECT_DOUBLE_EQ(*result, expected);
    };

    /// UInt64: interpolation over [0, 9] with 10 rows
    test_minmax(UInt64(0), UInt64(9), 10, UInt64(0),  0.0);           /// at min    → (0/9)*10 = 0
    test_minmax(UInt64(0), UInt64(9), 10, UInt64(9),  10.0);          /// at max    → (9/9)*10 = 10
    test_minmax(UInt64(0), UInt64(9), 10, UInt64(10), 10.0);          /// above max → all rows
    test_minmax(UInt64(0), UInt64(9), 10, UInt64(5),  5.0/9.0*10.0); /// midpoint

    /// Int64: negative range [-100, 100] with 201 rows
    test_minmax(Int64(-100), Int64(100), 201, Int64(-200), 0.0);               /// below min
    test_minmax(Int64(-100), Int64(100), 201, Int64(200),  201.0);             /// above max
    test_minmax(Int64(-100), Int64(100), 201, Int64(0),    100.0/200.0*201.0); /// midpoint

    /// All rows have the same value: min == max
    test_minmax(UInt64(42), UInt64(42), 50, UInt64(42), 50.0); /// v == min == max → all rows
    test_minmax(UInt64(42), UInt64(42), 50, UInt64(43), 50.0); /// v > max         → all rows
    test_minmax(UInt64(42), UInt64(42), 50, UInt64(41), 0.0);  /// v < min         → 0 rows

    /// Precision: UInt64 values near 2^53 where Float64 loses consecutive integers.
    /// Float64(2^53 + 1) rounds to Float64(2^53), so naive conversion gives numerator = 0.
    /// interpolateLinear must use UInt128 internally to recover the correct result.
    const UInt64 base = (1ULL << 53); /// = 9007199254740992
    test_minmax(UInt64(base), UInt64(base + 2), 3, UInt64(base + 1), 1.5); /// (1/2)*3 = 1.5

    /// estimateLess returns nullopt when row_count = 0
    StatisticsMinMax empty(Field{}, Field{}, 0);
    EXPECT_FALSE(empty.estimateLess(Field(UInt64(42))).has_value());
}

namespace
{

/// Build a `ColumnStatistics` carrying the requested types over `data_type`.
ColumnStatisticsPtr createTestStats(
    const std::vector<StatisticsType> & types,
    const DataTypePtr & data_type)
{
    ColumnStatisticsDescription desc;
    desc.data_type = data_type;
    for (auto type : types)
        desc.types_to_desc.emplace(type, SingleStatisticsDescription(type, nullptr, false));
    return MergeTreeStatisticsFactory::instance().get(desc);
}

ColumnStatisticsPtr buildInt32Stats(const std::vector<StatisticsType> & types, size_t total)
{
    const auto data_type = std::make_shared<DataTypeInt32>();
    MutableColumnPtr column = data_type->createColumn();
    for (size_t i = 0; i < total; ++i)
        column->insert(static_cast<Int32>(i));

    auto stats = createTestStats(types, data_type);
    stats->build(std::move(column));
    return stats;
}

/// Build a `Nullable(Int32)` column with `total` rows where every `null_every`-th row is NULL.
/// Non-NULL row `i` carries value `static_cast<Int32>(i)`. Returns built statistics.
ColumnStatisticsPtr buildNullableInt32Stats(
    const std::vector<StatisticsType> & types,
    size_t total,
    size_t null_every)
{
    auto data_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    MutableColumnPtr col = data_type->createColumn();
    auto * nullable_col = assert_cast<ColumnNullable *>(col.get());
    for (size_t i = 0; i < total; ++i)
    {
        if (i % null_every == 0)
            nullable_col->insertDefault();
        else
            nullable_col->insert(static_cast<Int32>(i));
    }
    auto stats = createTestStats(types, data_type);
    stats->build(std::move(col));
    return stats;
}

}

TEST(Statistics, ColumnStatsOriginsTransformationsAndPartialCoverage)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    auto measured_stats = buildInt32Stats({StatisticsType::Basic, StatisticsType::Uniq}, 100);
    ConditionSelectivityEstimatorBuilder measured_builder(getContext().context);
    measured_builder.addStatistics("k", measured_stats);
    measured_builder.addStatistics("j", measured_stats);
    measured_builder.incrementRowCount(100);
    auto measured_estimator = measured_builder.getEstimator();

    const auto measured_profile = measured_estimator->estimateRelationProfile(/*metadata=*/nullptr);
    const auto & measured = measured_profile.column_stats.at("k");
    EXPECT_EQ(measured.ndv_provenance.origin, ColumnStatsOrigin::MeasuredStatistics);
    EXPECT_EQ(measured.range_provenance.origin, ColumnStatsOrigin::MeasuredStatistics);
    EXPECT_FALSE(measured.ndv_provenance.has(PartialStatisticsCoverage));
    EXPECT_FALSE(measured.range_provenance.has(PartialStatisticsCoverage));

    auto basic_stats = buildInt32Stats({StatisticsType::Basic}, 100);
    ConditionSelectivityEstimatorBuilder basic_builder(getContext().context);
    basic_builder.addStatistics("k", basic_stats);
    basic_builder.incrementRowCount(100);
    const auto basic_profile = basic_builder.getEstimator()->estimateRelationProfile(/*metadata=*/nullptr);
    const auto & basic = basic_profile.column_stats.at("k");
    EXPECT_EQ(basic.ndv_provenance.origin, ColumnStatsOrigin::SyntheticFallback);
    EXPECT_EQ(basic.range_provenance.origin, ColumnStatsOrigin::MeasuredStatistics);

    ConditionSelectivityEstimatorBuilder partial_builder(getContext().context);
    partial_builder.addStatistics("k", measured_stats);
    partial_builder.incrementRowCount(1000);
    const auto partial_profile = partial_builder.getEstimator()->estimateRelationProfile(/*metadata=*/nullptr);
    const auto & partial = partial_profile.column_stats.at("k");
    EXPECT_EQ(partial.ndv_provenance.origin, ColumnStatsOrigin::MeasuredStatistics);
    EXPECT_EQ(partial.range_provenance.origin, ColumnStatsOrigin::MeasuredStatistics);
    EXPECT_TRUE(partial.ndv_provenance.has(PartialStatisticsCoverage));
    EXPECT_TRUE(partial.range_provenance.has(PartialStatisticsCoverage));

    /// The predicate reaches the estimator as an `ActionsDAG` node, as in `estimateRowsFor`.
    ContextPtr context = getContext().context;
    ParserExpressionWithOptionalAlias parser(false);
    ASTPtr ast = parseQuery(parser, "k < 90 AND j < 50", 1000, 1000, 1000);
    const auto int32_type = std::make_shared<DataTypeInt32>();
    auto syntax_result = TreeRewriter(context).analyze(ast, NamesAndTypesList{{"k", int32_type}, {"j", int32_type}});
    ActionsDAG dag = ExpressionAnalyzer(ast, syntax_result, context).getActionsDAG(/*add_aliases=*/false, /*remove_unused_result=*/false);
    const auto * predicate = &dag.findInOutputs(ast->getColumnName());
    const auto filtered_profile = measured_estimator->estimateRelationProfile(nullptr, predicate);
    const auto & filtered = filtered_profile.column_stats.at("k");
    EXPECT_TRUE(filtered.ndv_provenance.has(RowSubset));
    EXPECT_TRUE(filtered.range_provenance.has(RowSubset));
    EXPECT_TRUE(filtered.ndv_provenance.has(EstimatedRowCountClamp));
}

TEST(Statistics, SummaryWithoutBoundsMakesRangePartial)
{
    /// Data lake files summarized by their rows, bounds and NULL counts, as Iceberg manifests give them. A file with a
    /// NULL count but without bounds has non-NULL values outside the bounds merged with it, unless all its rows are NULL.
    const auto nullable_int64 = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>());
    const auto int64 = std::make_shared<DataTypeInt64>();

    /// Values 0..99, with bounds.
    auto bounded = [](const DataTypePtr & type)
    { return ColumnStatistics::createBasicFromSummary(type, 100, Field(Int64(0)), Field(Int64(99)), 0); };
    /// E.g. values 1000..1099, without bounds.
    auto unbounded = [](const DataTypePtr & type, UInt64 nulls)
    { return ColumnStatistics::createBasicFromSummary(type, 100, Field{}, Field{}, nulls); };

    auto merge_files = [](const std::vector<ColumnStatisticsPtr> & files)
    {
        ConditionSelectivityEstimatorBuilder builder(getContext().context);
        for (const auto & file : files)
        {
            builder.addStatistics("k", file);
            builder.incrementRowCount(file->getNumRows());
        }
        return builder.getEstimator()->estimateRelationProfile(/*metadata=*/nullptr).column_stats.at("k");
    };

    auto expect_partial_range = [](const ColumnStats & k)
    {
        /// The range is kept as measured, for diagnostics, but gives no guarantee.
        ASSERT_TRUE(k.min_value && k.max_value);
        EXPECT_EQ(k.min_value->safeGet<Int64>(), 0);
        EXPECT_EQ(k.max_value->safeGet<Int64>(), 99);
        EXPECT_EQ(k.range_provenance.origin, ColumnStatsOrigin::MeasuredStatistics);
        EXPECT_TRUE(k.range_provenance.has(PartialStatisticsCoverage));
        EXPECT_FALSE(k.valueRange(ValueRangeGuarantee::Exact));
        EXPECT_FALSE(k.valueRange(ValueRangeGuarantee::Superset));
        EXPECT_FALSE(k.valueRange(ValueRangeGuarantee::Representative));
        /// A data lake can derive the distinct count from the bounds, so it gives no guarantee either.
        EXPECT_TRUE(k.ndv_provenance.has(PartialStatisticsCoverage));
    };

    /// Both files have all their rows counted, so only the bounds tell that the second file's values are missing.
    expect_partial_range(merge_files({bounded(nullable_int64), unbounded(nullable_int64, /*nulls=*/0)}));
    expect_partial_range(merge_files({unbounded(nullable_int64, /*nulls=*/0), bounded(nullable_int64)}));
    expect_partial_range(merge_files({bounded(nullable_int64), unbounded(nullable_int64, /*nulls=*/99)}));
    /// A non-Nullable column has a value in every row, whatever the NULL count says.
    expect_partial_range(merge_files({bounded(int64), unbounded(int64, /*nulls=*/100)}));

    /// An all-NULL file has no values to miss, so the range stays exact.
    const auto with_all_null_file = merge_files({bounded(nullable_int64), unbounded(nullable_int64, /*nulls=*/100)});
    EXPECT_FALSE(with_all_null_file.range_provenance.has(PartialStatisticsCoverage));
    EXPECT_FALSE(with_all_null_file.ndv_provenance.has(PartialStatisticsCoverage));
    const auto exact = with_all_null_file.valueRange(ValueRangeGuarantee::Exact);
    ASSERT_TRUE(exact);
    EXPECT_EQ(exact->min.safeGet<Int64>(), 0);
    EXPECT_EQ(exact->max.safeGet<Int64>(), 99);
    ASSERT_TRUE(exact->null_fraction);
    EXPECT_DOUBLE_EQ(*exact->null_fraction, 0.5);
    EXPECT_TRUE(with_all_null_file.valueRange(ValueRangeGuarantee::Representative));

    /// Files with bounds cover all values, and so do statistics built from a column.
    EXPECT_TRUE(merge_files({bounded(nullable_int64), bounded(nullable_int64)}).valueRange(ValueRangeGuarantee::Exact));
    const auto built = buildNullableInt32Stats({StatisticsType::Basic}, /*total=*/100, /*null_every=*/1);
    EXPECT_TRUE(built->getEstimate().min_max_covers_all_values);
}

TEST(Statistics, SummaryWithoutNullCountLeavesNullFractionUnknown)
{
    /// Data lake files summarized by their rows, bounds and NULL counts, as Iceberg manifests give them. A file with
    /// bounds but without a NULL count (no `null_value_counts`) may hold any number of NULLs: the NULL fraction is
    /// unknown, also when merged with files that have a NULL count, while the bounds still cover every value.
    const auto nullable_int64 = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>());
    const auto int64 = std::make_shared<DataTypeInt64>();

    /// 100 rows with values in [10, 19], e.g. 90 of them NULL.
    auto narrow = [](const DataTypePtr & type, std::optional<UInt64> nulls)
    { return ColumnStatistics::createBasicFromSummary(type, 100, Field(Int64(10)), Field(Int64(19)), nulls); };
    /// 100 rows with values in [0, 99], 50 of them NULL.
    auto wide = [](const DataTypePtr & type)
    { return ColumnStatistics::createBasicFromSummary(type, 100, Field(Int64(0)), Field(Int64(99)), 50); };

    auto merge_files = [](const std::vector<ColumnStatisticsPtr> & files)
    {
        ConditionSelectivityEstimatorBuilder builder(getContext().context);
        for (const auto & file : files)
        {
            builder.addStatistics("k", file);
            builder.incrementRowCount(file->getNumRows());
        }
        return builder.getEstimator()->estimateRelationProfile(/*metadata=*/nullptr).column_stats.at("k");
    };

    /// The range keeps every guarantee, with an unknown NULL fraction.
    auto expect_exact_range_without_null_fraction = [](const ColumnStats & k, Int64 min, Int64 max)
    {
        EXPECT_FALSE(k.null_fraction);
        EXPECT_FALSE(k.range_provenance.has(PartialStatisticsCoverage));
        EXPECT_FALSE(k.ndv_provenance.has(PartialStatisticsCoverage));
        for (const auto guarantee : {ValueRangeGuarantee::Exact, ValueRangeGuarantee::Representative})
        {
            const auto range = k.valueRange(guarantee);
            ASSERT_TRUE(range);
            EXPECT_EQ(range->min.safeGet<Int64>(), min);
            EXPECT_EQ(range->max.safeGet<Int64>(), max);
            EXPECT_FALSE(range->null_fraction);
        }
    };

    /// The summary keeps the structure of a NULL count, so that it merges with the files that have one, but marks it.
    const auto estimate = narrow(nullable_int64, std::nullopt)->getEstimate();
    EXPECT_TRUE(estimate.min_max_covers_all_values);
    EXPECT_FALSE(estimate.null_count_covers_all_rows);

    expect_exact_range_without_null_fraction(merge_files({narrow(nullable_int64, std::nullopt)}), 10, 19);
    /// A file with a NULL count does not hide the NULLs that the other one does not count, in either order.
    expect_exact_range_without_null_fraction(merge_files({narrow(nullable_int64, std::nullopt), wide(nullable_int64)}), 0, 99);
    expect_exact_range_without_null_fraction(merge_files({wide(nullable_int64), narrow(nullable_int64, std::nullopt)}), 0, 99);

    /// With every NULL counted, the fraction is known: (90 + 50) / 200.
    const auto counted = merge_files({narrow(nullable_int64, 90), wide(nullable_int64)});
    EXPECT_FALSE(counted.range_provenance.has(PartialStatisticsCoverage));
    const auto counted_range = counted.valueRange(ValueRangeGuarantee::Exact);
    ASSERT_TRUE(counted_range);
    ASSERT_TRUE(counted_range->null_fraction);
    EXPECT_DOUBLE_EQ(*counted_range->null_fraction, 0.7);

    /// A non-Nullable column has no NULLs to count, so a missing NULL count misses none.
    EXPECT_TRUE(narrow(int64, std::nullopt)->getEstimate().null_count_covers_all_rows);
    EXPECT_TRUE(merge_files({narrow(int64, std::nullopt), wide(int64)}).valueRange(ValueRangeGuarantee::Exact));

    /// Without bounds either, the rows may hold values outside the merged bounds: only a known count of all rows
    /// being NULL rules them out.
    const auto without_metrics = ColumnStatistics::createBasicFromSummary(nullable_int64, 100, Field{}, Field{}, std::nullopt);
    EXPECT_FALSE(without_metrics->getEstimate().min_max_covers_all_values);
    const auto with_file_without_metrics = merge_files({wide(nullable_int64), without_metrics});
    EXPECT_TRUE(with_file_without_metrics.range_provenance.has(PartialStatisticsCoverage));
    EXPECT_FALSE(with_file_without_metrics.null_fraction);

    /// Statistics built from a column count every NULL.
    const auto built = buildNullableInt32Stats({StatisticsType::Basic}, /*total=*/100, /*null_every=*/2);
    EXPECT_TRUE(built->getEstimate().null_count_covers_all_rows);
}

TEST(Statistics, DeletedRowsDoNotHideFilesWithoutStatistics)
{
    /// Deleted rows, e.g. of Iceberg position deletes, leave the rows of the relation, while the statistics still count
    /// them. A file without statistics leaves the coverage partial however many rows are deleted.
    tryRegisterFunctions();

    const auto int64 = std::make_shared<DataTypeInt64>();
    /// Values 0..199, with bounds.
    const auto bounded = ColumnStatistics::createBasicFromSummary(int64, 200, Field(Int64(0)), Field(Int64(199)), 0);

    auto merge_files = [&](UInt64 rows_without_statistics, UInt64 deleted_rows)
    {
        ConditionSelectivityEstimatorBuilder builder(getContext().context);
        builder.addStatistics("k", bounded);
        builder.incrementRowCount(bounded->getNumRows());
        builder.incrementRowCount(rows_without_statistics);
        builder.subtractDeletedRows(deleted_rows);
        return builder.getEstimator();
    };

    /// 100 rows of a file without statistics and 100 deleted rows: the live rows are as many as the counted ones.
    const auto with_unmeasured_file = merge_files(/*rows_without_statistics=*/100, /*deleted_rows=*/100)->estimateRelationProfile(nullptr);
    EXPECT_EQ(with_unmeasured_file.rows, 200);
    auto partial = with_unmeasured_file.column_stats.at("k");
    EXPECT_TRUE(partial.ndv_provenance.has(PartialStatisticsCoverage));
    EXPECT_TRUE(partial.range_provenance.has(PartialStatisticsCoverage));
    /// The read records the deleted rows as a row subset; the range still misses the values of the other file.
    partial.addTransformation(RowSubset);
    EXPECT_FALSE(partial.valueRange(ValueRangeGuarantee::Superset));

    /// Deleted rows alone leave the remaining values within the bounds.
    const auto deletes_only_estimator = merge_files(/*rows_without_statistics=*/0, /*deleted_rows=*/100);
    const auto deletes_only = deletes_only_estimator->estimateRelationProfile(nullptr);
    EXPECT_EQ(deletes_only.rows, 100);
    auto enclosing = deletes_only.column_stats.at("k");
    EXPECT_FALSE(enclosing.ndv_provenance.has(PartialStatisticsCoverage));
    EXPECT_FALSE(enclosing.range_provenance.has(PartialStatisticsCoverage));
    enclosing.addTransformation(RowSubset);
    EXPECT_TRUE(enclosing.valueRange(ValueRangeGuarantee::Superset));

    /// Selectivities are shares of the live rows: half of the values, half of the 100 live rows.
    EXPECT_NEAR(static_cast<Float64>(estimateRowsFor(deletes_only_estimator, "k < 100", {{"k", int64}})), 50.0, 1.0);
}

TEST(Statistics, NullableEstimatorWithBasic)
{
    /// Two Nullable(Int32) columns with three-valued logic exercised across ranges and IS [NOT] NULL.
    ///
    /// column a: Nullable(Int32), 1000 rows, every 5th NULL  → 200 NULLs, 800 non-NULLs in [1, 999]
    /// column b: Nullable(Int32), 1000 rows, every 10th NULL → 100 NULLs, 900 non-NULLs in [1, 999]
    ///
    /// `basic` populates numeric min/max (1 .. 999) plus null_count, so:
    ///   estimateLess(500) = (500-1)/(999-1) * non_null = 0.5 * non_null
    ///   → 400 for column a, 450 for column b
    tryRegisterFunctions();

    auto stats_a = buildNullableInt32Stats({StatisticsType::Basic}, /*total=*/1000, /*null_every=*/5);
    auto stats_b = buildNullableInt32Stats({StatisticsType::Basic}, /*total=*/1000, /*null_every=*/10);
    ASSERT_EQ(stats_a->getNonNullRowCount(), 800u);
    ASSERT_EQ(stats_b->getNonNullRowCount(), 900u);

    ConditionSelectivityEstimatorBuilder builder(getContext().context);
    builder.addStatistics("a", stats_a);
    builder.addStatistics("b", stats_b);
    builder.incrementRowCount(1000);
    auto estimator = builder.getEstimator();

    DataTypePtr nullable_int32 = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    NamesAndTypesList columns{{"a", nullable_int32}, {"b", nullable_int32}};

    auto check = [&](const String & expression, Float64 expected, Float64 eps)
    {
        Float64 actual = static_cast<Float64>(estimateRowsFor(estimator, expression, columns));
        EXPECT_NEAR(actual, expected, eps) << "Expression: " << expression;
    };

    /// Single column — plain ranges (NULL rows are excluded).
    check("a > 500",       400.0, 1.0);
    check("a < 500",       400.0, 1.0);
    check("b > 500",       450.0, 1.0);
    check("b < 500",       450.0, 1.0);

    /// Single column — IS NULL / IS NOT NULL.
    check("a IS NULL",     200.0, 1e-6);
    check("a IS NOT NULL", 800.0, 1e-6);
    check("b IS NULL",     100.0, 1e-6);
    check("b IS NOT NULL", 900.0, 1e-6);

    /// Single column — IS NULL AND range → contradiction (the range is FALSE on NULL rows).
    check("a IS NULL AND a > 500", 0.0, 1e-6);
    check("b IS NULL AND b < 500", 0.0, 1e-6);

    /// Single column — IS NULL OR range → null rows ∪ matching range rows.
    check("a IS NULL OR a > 500", 600.0, 1.0);   /// 200 + 400
    check("b IS NULL OR b < 500", 550.0, 1.0);   /// 100 + 450

    /// Single column — IS NOT NULL AND range → equals the range (NULL filtering is implicit).
    check("a IS NOT NULL AND a > 500", 400.0, 1.0);
    check("b IS NOT NULL AND b < 500", 450.0, 1.0);

    /// Single column — IS NOT NULL OR range → IS NOT NULL dominates.
    check("a IS NOT NULL OR a > 500", 800.0, 1.0);
    check("b IS NOT NULL OR b < 500", 900.0, 1.0);

    /// Cross-column — range AND range, independent: 0.4 * 0.45 = 0.18.
    check("a > 500 AND b > 500", 180.0, 2.0);

    /// Cross-column — range OR range: 1 - (1-0.4)*(1-0.45) = 0.67.
    check("a > 500 OR b > 500", 670.0, 2.0);

    /// Cross-column — IS NULL AND range, independent columns: 0.2 * 0.45 = 0.09.
    check("a IS NULL AND b > 500", 90.0, 2.0);

    /// Cross-column — IS NULL OR range: 1 - P(a IS NOT NULL) * P(b <= 500) = 1 - 0.8 * 0.55 = 0.56.
    check("a IS NULL OR b > 500", 560.0, 2.0);

    /// Cross-column — IS NULL AND IS NULL: 0.2 * 0.1 = 0.02.
    check("a IS NULL AND b IS NULL", 20.0, 2.0);

    /// Cross-column — IS NULL OR IS NULL: 1 - 0.8 * 0.9 = 0.28.
    check("a IS NULL OR b IS NULL", 280.0, 2.0);

    /// Cross-column — IS NOT NULL AND IS NOT NULL: 0.8 * 0.9 = 0.72.
    check("a IS NOT NULL AND b IS NOT NULL", 720.0, 2.0);

    /// Cross-column — IS NOT NULL AND IS NULL (different columns): 0.8 * 0.1 = 0.08.
    check("a IS NOT NULL AND b IS NULL", 80.0, 2.0);

    /// Cross-column — range AND IS NULL (different columns): 0.4 * 0.1 = 0.04.
    check("a > 500 AND b IS NULL", 40.0, 2.0);

    /// `a IS NOT NULL AND a > 500` collapses to `a > 500` (P = 0.4); then AND `b IS NULL` (P = 0.1).
    check("a IS NOT NULL AND a > 500 AND b IS NULL", 40.0, 2.0);

    /// Contradictions spanning two columns.
    check("a > 500 AND b > 500 AND b IS NULL", 0.0, 1e-6);  /// b > 500 contradicts b IS NULL
    check("a IS NULL AND a > 500 AND b IS NULL", 0.0, 1e-6); /// a IS NULL contradicts a > 500
}

TEST(Statistics, LikeSelectivity)
{
    /// Build a simple estimator to test LIKE / NOT LIKE / ILIKE / NOT ILIKE
    /// selectivity defaults and their complement behavior under NOT.
    /// LIKE selectivity is a fixed factor of the total row count, but the builder yields an estimator
    /// only when it holds some statistics, so the String column gets `basic` ones.
    tryRegisterFunctions();

    DataTypePtr data_type = std::make_shared<DataTypeString>();

    MutableColumnPtr col = DataTypeString().createColumn();
    for (Int32 i = 0; i < 10000; i++)
        col->insert(toString(i + 1));

    ColumnStatisticsDescription mock_description;
    mock_description.data_type = data_type;
    mock_description.types_to_desc.emplace(StatisticsType::Basic, SingleStatisticsDescription(StatisticsType::Basic, nullptr, false));

    ColumnDescription column_desc;
    column_desc.name = "a";
    column_desc.type = data_type;
    column_desc.statistics = mock_description;
    auto stats = MergeTreeStatisticsFactory::instance().get(column_desc);
    stats->build(std::move(col));

    ConditionSelectivityEstimatorBuilder estimator_builder(getContext().context);
    estimator_builder.addStatistics("a", stats);
    estimator_builder.incrementRowCount(10000);
    auto estimator = estimator_builder.getEstimator();
    ASSERT_NE(estimator, nullptr);

    NamesAndTypesList columns{{"a", data_type}};

    /// Helper: estimate rows for a condition string.
    auto estimate = [&](const String & expression) -> UInt64
    {
        return estimateRowsFor(estimator, expression, columns);
    };

    /// default_like_factor = 0.1, total_rows = 10000.
    /// LIKE: 0.1 * 10000 = 1000 rows.
    UInt64 like_rows = estimate("a like '%pattern%'");
    EXPECT_EQ(like_rows, 1000u);

    /// NOT LIKE: (1 - 0.1) * 10000 = 9000 rows.
    UInt64 not_like_rows = estimate("not(a like '%pattern%')");
    EXPECT_EQ(not_like_rows, 9000u);

    /// Complement: LIKE + NOT LIKE = total rows.
    EXPECT_EQ(like_rows + not_like_rows, 10000u);

    /// ILIKE: same as LIKE.
    UInt64 ilike_rows = estimate("a ilike '%pattern%'");
    EXPECT_EQ(ilike_rows, 1000u);

    /// NOT ILIKE: same as NOT LIKE.
    UInt64 not_ilike_rows = estimate("not(a ilike '%pattern%')");
    EXPECT_EQ(not_ilike_rows, 9000u);

    /// notLike function directly: 0.9 * 10000 = 9000 rows.
    UInt64 notlike_direct_rows = estimate("a not like '%pattern%'");
    EXPECT_EQ(notlike_direct_rows, 9000u);

    /// notILike function directly: 0.9 * 10000 = 9000 rows.
    UInt64 notilike_direct_rows = estimate("a not ilike '%pattern%'");
    EXPECT_EQ(notilike_direct_rows, 9000u);
}

/// STID 3524-3a4b (nullability) and STID 2404-35eb (value type): a statistics collector is declared
/// on one column type, then the block column reaching `build` has a different type (a pending MODIFY
/// COLUMN mutation, or an asymmetric merge where `structureEquals` only compares statistics types and
/// misses a type-only change). Feeding the mismatched column to the collector previously mis-cast
/// inside the aggregate function and aborted: `Bad cast ... ColumnNullable` for `uniq` on a Nullable
/// type (3524-3a4b), and `Bad cast ColumnDecimal<Decimal256> to ColumnVector<long>` for `uniq` whose
/// `<long>` (Int64) specialization was fed a Decimal256 block during mutation statistics rebuild
/// (2404-35eb). The central `ColumnsStatistics::build` / `buildIfExists` now detects the mismatch via
/// `column_type->equals(stats_data_type)` and throws a diagnostic LOGICAL_ERROR naming the column, the
/// expected type and the actual type, instead of silently adapting the column. The `equals` check
/// covers both the nullability dimension and the value-type dimension, and protects all statistics
/// types, not just `uniq`.
TEST(Statistics, BuildTypeMismatchThrows)
{
    tryRegisterAggregateFunctions();

    auto make_stats = [](const String & column_name, const DataTypePtr & declared_type)
    {
        ColumnStatisticsDescription desc;
        desc.data_type = declared_type;
        desc.types_to_desc.emplace(StatisticsType::Uniq, SingleStatisticsDescription(StatisticsType::Uniq, nullptr, false));
        ColumnsStatistics result;
        result.emplace(column_name, MergeTreeStatisticsFactory::instance().get(desc));
        return result;
    };

    auto int_block = [](const String & column_name)
    {
        MutableColumnPtr col = DataTypeInt32().createColumn();
        for (Int32 i = 0; i < 100; ++i)
            col->insert(i);
        return Block{ColumnWithTypeAndName(std::move(col), std::make_shared<DataTypeInt32>(), column_name)};
    };

    /// A Decimal256 block, to reproduce STID 2404-35eb: an `Int64`-declared `uniq` collector
    /// (`AggregateFunctionUniq<long>`, column type `ColumnVector<long>`) fed a `ColumnDecimal<Decimal256>`.
    auto decimal256_type = std::make_shared<DataTypeDecimal256>(20, 0);
    auto decimal256_block = [&](const String & column_name)
    {
        MutableColumnPtr col = decimal256_type->createColumn();
        for (Int32 i = 0; i < 100; ++i)
            col->insert(DecimalField<Decimal256>(Decimal256(static_cast<Int256>(i)), 0));
        return Block{ColumnWithTypeAndName(std::move(col), decimal256_type, column_name)};
    };

    /// In debug and sanitizer builds constructing a LOGICAL_ERROR aborts the process (it is treated
    /// as a failed assertion), so the throw cannot be caught here. Assert the throw only in release
    /// builds; the positive-path checks below run everywhere. This mirrors gtest_memory_resize.cpp.
#ifndef DEBUG_OR_SANITIZER_BUILD
    /// Statistics declared Nullable(Int32); block column is plain Int32 -> mismatch -> throws.
    {
        auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
        auto stats = make_stats("a", nullable_type);
        try
        {
            stats.build(int_block("a"));
            FAIL() << "expected LOGICAL_ERROR on nullability mismatch";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR);
            EXPECT_NE(e.message().find("Type mismatch when building statistics for column 'a'"), std::string::npos);
        }
    }

    /// Same mismatch via `buildIfExists` (the mutation-rebuild entry point).
    {
        auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
        auto stats = make_stats("a", nullable_type);
        try
        {
            stats.buildIfExists(int_block("a"));
            FAIL() << "expected LOGICAL_ERROR on nullability mismatch";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR);
            EXPECT_NE(e.message().find("Type mismatch when building statistics for column 'a'"), std::string::npos);
        }
    }

    /// STID 2404-35eb (value-type dimension): statistics declared Int64; block column is Decimal256.
    /// The `uniq` collector built for Int64 is `AggregateFunctionUniq<long>`, whose column type is
    /// `ColumnVector<long>`; feeding a `ColumnDecimal<Decimal256>` previously aborted with
    /// `Bad cast ... ColumnDecimal<Decimal256> to ColumnVector<long>` inside `addBatchSinglePlaceNotNull`.
    /// `equals` rejects the type difference, so the guard throws the diagnostic before the cast.
    {
        auto int64_type = std::make_shared<DataTypeInt64>();
        auto stats = make_stats("a", int64_type);
        try
        {
            stats.buildIfExists(decimal256_block("a"));
            FAIL() << "expected LOGICAL_ERROR on Int64/Decimal256 value-type mismatch";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR);
            EXPECT_NE(e.message().find("Type mismatch when building statistics for column 'a'"), std::string::npos);
        }
    }

    /// And via `build` (the merge / full-recalc entry point) for the same value-type mismatch.
    {
        auto int64_type = std::make_shared<DataTypeInt64>();
        auto stats = make_stats("a", int64_type);
        try
        {
            stats.build(decimal256_block("a"));
            FAIL() << "expected LOGICAL_ERROR on Int64/Decimal256 value-type mismatch";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR);
            EXPECT_NE(e.message().find("Type mismatch when building statistics for column 'a'"), std::string::npos);
        }
    }
#endif

    /// Matching Decimal256 type builds normally (positive path, runs in all build types):
    /// a `uniq` collector declared on Decimal256 is `AggregateFunctionUniq<Decimal256>` and its column
    /// type matches, so no cast error and the cardinality is computed.
    {
        auto stats = make_stats("a", decimal256_type);
        EXPECT_NO_THROW(stats.build(decimal256_block("a")));
        EXPECT_EQ(stats.at("a")->estimateCardinality(), 100u);
    }

    /// Matching type still builds normally (100 distinct values).
    {
        auto plain_type = std::make_shared<DataTypeInt32>();
        auto stats = make_stats("a", plain_type);
        EXPECT_NO_THROW(stats.build(int_block("a")));
        EXPECT_EQ(stats.at("a")->estimateCardinality(), 100u);
    }

    /// `buildIfExists` ignores columns absent from the block (no throw).
    {
        auto plain_type = std::make_shared<DataTypeInt32>();
        auto stats = make_stats("missing", plain_type);
        EXPECT_NO_THROW(stats.buildIfExists(int_block("a")));
    }
}

/// The build-time guard above only fires when statistics are rebuilt from a block. The merge path in
/// MergeTask takes a different route: when `ColumnStatistics::structureEquals` returns true it merges an
/// already-loaded part statistic into the result collector instead of rebuilding it, so the mismatched
/// loaded statistic never reaches the build guard. `structureEquals` must therefore also reject a
/// different declared type, so a nullability-only change forces a rebuild rather than merging
/// incompatible aggregate-state layouts.
TEST(Statistics, StructureEqualsConsidersDataType)
{
    tryRegisterAggregateFunctions();

    auto make_stat = [](const DataTypePtr & declared_type)
    {
        ColumnStatisticsDescription desc;
        desc.data_type = declared_type;
        desc.types_to_desc.emplace(StatisticsType::Uniq, SingleStatisticsDescription(StatisticsType::Uniq, nullptr, false));
        return MergeTreeStatisticsFactory::instance().get(desc);
    };

    auto plain_type = std::make_shared<DataTypeInt32>();
    auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());

    /// Same kinds and same declared type -> equal structure (the common case keeps merging, no rebuild).
    EXPECT_TRUE(make_stat(plain_type)->structureEquals(*make_stat(plain_type)));
    EXPECT_TRUE(make_stat(nullable_type)->structureEquals(*make_stat(nullable_type)));

    /// Same kinds but different declared type (nullability flip) -> not equal, both directions.
    EXPECT_FALSE(make_stat(plain_type)->structureEquals(*make_stat(nullable_type)));
    EXPECT_FALSE(make_stat(nullable_type)->structureEquals(*make_stat(plain_type)));

    /// Custom-named types must be told apart by name, not by equals(): Bool is stored as UInt8 and shares
    /// its typeid, so Bool->equals(UInt8) is true even though the serialized statistics layouts differ.
    /// Comparing getName() keeps Bool and UInt8 distinct so a Bool<->UInt8 change forces a rebuild.
    auto bool_type = DataTypeFactory::instance().get("Bool");
    auto uint8_type = std::make_shared<DataTypeUInt8>();
    EXPECT_TRUE(make_stat(bool_type)->structureEquals(*make_stat(bool_type)));
    EXPECT_FALSE(make_stat(bool_type)->structureEquals(*make_stat(uint8_type)));
    EXPECT_FALSE(make_stat(uint8_type)->structureEquals(*make_stat(bool_type)));
}

TEST(Statistics, BasicDefaultCountNonNullable)
{
    tryRegisterAggregateFunctions();

    auto data_type = std::make_shared<DataTypeInt32>();
    MutableColumnPtr col = data_type->createColumn();
    /// 10 rows, 4 of them equal to the default (0).
    const Int64 values[10] = {0, 1, 0, 2, 0, 3, 0, 4, 5, 6};
    for (Int64 v : values)
        col->insert(Field(v));
    auto stats = createTestStats({StatisticsType::Basic}, data_type);
    stats->build(std::move(col));

    /// A non-Nullable column has no NULL count.
    EXPECT_FALSE(stats->hasNullCount());
    EXPECT_EQ(stats->getNullCount(), 0u);
    EXPECT_EQ(stats->estimateDefaults(), 4u);

    /// Exact equality-to-default estimate.
    auto eq0 = stats->estimateEqual(Field(Int64(0)));
    ASSERT_TRUE(eq0.has_value());
    EXPECT_DOUBLE_EQ(*eq0, 4.0);

    /// A non-default value has no exact answer from `basic` alone.
    EXPECT_FALSE(stats->estimateEqual(Field(Int64(3))).has_value());
}

TEST(Statistics, BasicDefaultCountFixedString)
{
    auto data_type = std::make_shared<DataTypeFixedString>(4);
    MutableColumnPtr col = data_type->createColumn();
    /// 6 rows: 3 all-zero (default), 3 non-zero.
    col->insertDefault();                           /// "\0\0\0\0"
    col->insertDefault();                           /// "\0\0\0\0"
    col->insertDefault();                           /// "\0\0\0\0"
    col->insert(Field(String("abc\0", 4)));         /// non-default
    col->insert(Field(String("xyz\0", 4)));         /// non-default
    col->insert(Field(String("hi\0\0", 4)));        /// non-default
    auto stats = createTestStats({StatisticsType::Basic}, data_type);
    stats->build(std::move(col));

    EXPECT_EQ(stats->estimateDefaults(), 3u);

    /// col = '' should match the 3 zero rows ('' gets padded to N zero bytes by tryConvertFieldToType).
    auto eq_empty = stats->estimateEqual(Field(String("")));
    ASSERT_TRUE(eq_empty.has_value());
    EXPECT_DOUBLE_EQ(*eq_empty, 3.0);

    /// A non-default value should fall through.
    EXPECT_FALSE(stats->estimateEqual(Field(String("abc\0", 4))).has_value());
}

TEST(Statistics, BasicDefaultCountEnum)
{
    DataTypeEnum8::Values values_zero_default{{"a", 0}, {"b", 1}};
    auto enum_zero = std::make_shared<DataTypeEnum8>(values_zero_default);

    /// 5 rows: 3 'a' (raw 0, the column default) and 2 'b' (raw 1).
    /// Insert via raw integer values — ColumnVector<Int8> does not accept String fields directly.
    {
        MutableColumnPtr col = enum_zero->createColumn();
        col->insert(Field(Int64(0)));  /// 'a'
        col->insert(Field(Int64(1)));  /// 'b'
        col->insert(Field(Int64(0)));  /// 'a'
        col->insert(Field(Int64(0)));  /// 'a'
        col->insert(Field(Int64(1)));  /// 'b'
        auto stats = createTestStats({StatisticsType::Basic}, enum_zero);
        stats->build(std::move(col));

        EXPECT_EQ(stats->estimateDefaults(), 3u);  /// 3 rows with raw value 0 ('a')

        /// col = 'a' — 'a' maps to raw 0, which is the column default → exact count.
        auto eq_a = stats->estimateEqual(Field(String("a")));
        ASSERT_TRUE(eq_a.has_value());
        EXPECT_DOUBLE_EQ(*eq_a, 3.0);

        /// col = 'b' — 'b' maps to raw 1, not the column default → fall through.
        EXPECT_FALSE(stats->estimateEqual(Field(String("b"))).has_value());
    }

    /// Enum where the first enumerator has a non-zero raw value: raw 0 is not a valid enumerator,
    /// so default_count = 0 and estimateEqual must return nullopt for any enumerator (not 0).
    DataTypeEnum8::Values values_nonzero_default{{"a", 1}, {"b", 2}};
    auto enum_nonzero = std::make_shared<DataTypeEnum8>(values_nonzero_default);
    {
        MutableColumnPtr col = enum_nonzero->createColumn();
        for (int i = 0; i < 100; ++i)
            col->insert(Field(Int64(1)));  /// 100 rows of 'a' (raw 1)
        auto stats = createTestStats({StatisticsType::Basic}, enum_nonzero);
        stats->build(std::move(col));

        EXPECT_EQ(stats->estimateDefaults(), 0u);  /// no rows with raw value 0

        /// col = 'a' — 'a' is the first enumerator but maps to raw 1, not the column default.
        /// Must return nullopt, not 0 (which would suppress `col = 'a'` predicates entirely).
        EXPECT_FALSE(stats->estimateEqual(Field(String("a"))).has_value());
    }
}

TEST(Statistics, BasicDefaultCountNullableIsNullCount)
{
    /// 100 rows, every 5th NULL -> 20 NULLs.
    auto stats = buildNullableInt32Stats({StatisticsType::Basic}, /*total=*/100, /*null_every=*/5);
    EXPECT_TRUE(stats->hasNullCount());
    EXPECT_EQ(stats->getNullCount(), 20u);
    EXPECT_EQ(stats->estimateDefaults(), 20u);
    EXPECT_FALSE(stats->estimateEqual(Field(Int64(0))).has_value());
}

TEST(Statistics, BasicDefaultCountRoundTrip)
{
    tryRegisterAggregateFunctions();

    auto data_type = std::make_shared<DataTypeInt32>();
    MutableColumnPtr col = data_type->createColumn();
    for (Int64 i = 0; i < 8; ++i)
        col->insert(Field(i % 2 == 0 ? Int64(0) : i)); /// 4 zeros out of 8
    auto stats = createTestStats({StatisticsType::Basic}, data_type);
    stats->build(std::move(col));
    ASSERT_EQ(stats->estimateDefaults(), 4u);

    WriteBufferFromOwnString wb;
    stats->serialize(wb, LATEST_STATISTICS_FILE_VERSION);
    ReadBufferFromString rb(wb.str());
    auto restored = ColumnStatistics::deserialize(rb, data_type);

    EXPECT_EQ(restored->estimateDefaults(), 4u);
    auto eq0 = restored->estimateEqual(Field(Int64(0)));
    ASSERT_TRUE(eq0.has_value());
    EXPECT_DOUBLE_EQ(*eq0, 4.0);

    /// `basic` statistics written by 26.6 and 26.7 store the default-value count only for `Nullable` columns, as
    /// the NULL count (bit 2 of the feature mask, then called `NullCount`). For other columns it is absent, so it
    /// is unknown, and it must stay unknown when the loaded statistics are written again, as a mutation does for
    /// the columns it does not change. Check each layout these versions wrote.
    constexpr UInt8 numeric_min_max = 1u << 0;
    constexpr UInt8 string_length_sum = 1u << 1;
    constexpr UInt8 null_count = 1u << 2;

    auto load_legacy_and_rewrite = [](const DataTypePtr & type, UInt8 feature_mask, std::function<void(WriteBuffer &)> write_features)
    {
        /// `StatisticsBasic::serialize` of 26.7.
        String payload;
        {
            WriteBufferFromString buf(payload);
            writeIntBinary(static_cast<UInt64>(1000), buf); /// row_count
            writeIntBinary(feature_mask, buf);
            write_features(buf);
            buf.finalize();
        }

        /// `ColumnStatistics::serialize` of 26.7 (`V4`) with the single `Basic` statistic.
        String file;
        {
            WriteBufferFromString buf(file);
            writeIntBinary(static_cast<UInt16>(4), buf); /// StatisticsFileVersion::V4
            writeIntBinary(static_cast<UInt64>(1ULL << static_cast<UInt8>(StatisticsType::Basic)), buf);
            writeStringBinary(type->getName(), buf);
            writeIntBinary(static_cast<UInt64>(1000), buf); /// rows
            writeIntBinary(static_cast<UInt64>(payload.size()), buf);
            buf.write(payload.data(), payload.size());
            buf.finalize();
        }

        ReadBufferFromString file_rb(file);
        auto loaded = ColumnStatistics::deserialize(file_rb, type);
        WriteBufferFromOwnString rewritten_wb;
        loaded->serialize(rewritten_wb, LATEST_STATISTICS_FILE_VERSION);
        ReadBufferFromString rewritten_rb(rewritten_wb.str());
        return ColumnStatistics::deserialize(rewritten_rb, type);
    };

    /// A numeric column: min and max.
    {
        auto rewritten = load_legacy_and_rewrite(data_type, numeric_min_max, [](WriteBuffer & buf)
        {
            writeFieldBinary(Field(Int64(0)), buf);
            writeFieldBinary(Field(Int64(999)), buf);
        });
        auto estimate = rewritten->getEstimate();
        EXPECT_FALSE(estimate.estimated_default_count.has_value());
        /// Without the count there is no estimate for `x = 0`, rather than an estimate of zero rows.
        EXPECT_FALSE(rewritten->estimateEqual(Field(Int64(0))).has_value());
        ASSERT_TRUE(estimate.estimated_min.has_value());
        ASSERT_TRUE(estimate.estimated_max.has_value());
        EXPECT_EQ(*estimate.estimated_min, Field(Int64(0)));
        EXPECT_EQ(*estimate.estimated_max, Field(Int64(999)));
    }

    /// A `String` column: the total byte length of the values.
    {
        auto string_type = DataTypeFactory::instance().get("String");
        auto rewritten = load_legacy_and_rewrite(string_type, string_length_sum, [](WriteBuffer & buf)
        {
            writeIntBinary(static_cast<UInt64>(2890), buf);
        });
        EXPECT_FALSE(rewritten->getEstimate().estimated_default_count.has_value());
        EXPECT_FALSE(rewritten->estimateEqual(Field(String(""))).has_value());
        const auto & basic = assert_cast<const StatisticsBasic &>(*rewritten->getStats().at(StatisticsType::Basic));
        EXPECT_EQ(basic.getStringTotalBytes(), 2890u);
    }

    /// A `Nullable` column: min, max and the NULL count, which is the default-value count of a `Nullable` column.
    {
        auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
        auto rewritten = load_legacy_and_rewrite(nullable_type, numeric_min_max | null_count, [](WriteBuffer & buf)
        {
            writeFieldBinary(Field(Int64(1)), buf);
            writeFieldBinary(Field(Int64(999)), buf);
            writeIntBinary(static_cast<UInt64>(250), buf);
        });
        EXPECT_TRUE(rewritten->hasNullCount());
        EXPECT_EQ(rewritten->getNullCount(), 250u);
        EXPECT_EQ(rewritten->estimateDefaults(), 250u);
    }
}

/// `basic` statistics written before the sum was tracked have no `ExactSum` bit. They must not report a sum, must not
/// gain one when a mutation re-serializes them, and must stay compatible with new ones for the selectivity estimator.
TEST(Statistics, BasicSumMissingFromOlderStatistics)
{
    tryRegisterAggregateFunctions();

    auto data_type = std::make_shared<DataTypeInt64>();
    MutableColumnPtr col = data_type->createColumn();
    col->insert(Field(std::numeric_limits<Int64>::max()));
    col->insert(Field(Int64(1)));
    auto fresh = createTestStats({StatisticsType::Basic}, data_type);
    fresh->build(std::move(col));
    /// `max + 1` wraps around to the minimum, as in `sum`, which computes the statistics' sum.
    ASSERT_EQ(fresh->getEstimate().estimated_sum, Field(std::numeric_limits<Int64>::min()));

    String older_payload;
    {
        WriteBufferFromString buf(older_payload);
        writeIntBinary(static_cast<UInt64>(2), buf); /// `row_count`
        writeIntBinary(static_cast<UInt8>(1 | 4), buf); /// `NumericMinMax | DefaultCount`
        writeFieldBinary(Field(Int64(1)), buf);
        writeFieldBinary(Field(std::numeric_limits<Int64>::max()), buf);
        writeIntBinary(static_cast<UInt64>(0), buf); /// `default_count`
        buf.finalize();
    }
    String older_file;
    {
        WriteBufferFromString buf(older_file);
        writeIntBinary(static_cast<UInt16>(4), buf); /// `StatisticsFileVersion::V4`
        writeIntBinary(static_cast<UInt64>(1ULL << static_cast<UInt8>(StatisticsType::Basic)), buf);
        writeStringBinary(data_type->getName(), buf);
        writeIntBinary(static_cast<UInt64>(2), buf); /// `rows`
        writeIntBinary(static_cast<UInt64>(older_payload.size()), buf);
        buf.write(older_payload.data(), older_payload.size());
        buf.finalize();
    }

    ReadBufferFromString older_buf(older_file);
    auto older = ColumnStatistics::deserialize(older_buf, data_type);
    EXPECT_FALSE(older->hasSum());
    EXPECT_TRUE(fresh->structureEquals(*older));

    WriteBufferFromOwnString reserialized;
    older->serialize(reserialized, LATEST_STATISTICS_FILE_VERSION);
    ReadBufferFromString reserialized_buf(reserialized.str());
    EXPECT_FALSE(ColumnStatistics::deserialize(reserialized_buf, data_type)->hasSum());

    auto merged = fresh->cloneEmpty();
    merged->merge(fresh);
    EXPECT_EQ(merged->getEstimate().estimated_sum, Field(std::numeric_limits<Int64>::min()));
    merged->merge(older);
    EXPECT_FALSE(merged->hasSum());
}

/// The sum is written with the size that `getSerializedSize` declares for every type that tracks it, and read back.
TEST(Statistics, BasicSumRoundTrip)
{
    tryRegisterAggregateFunctions();

    for (const auto * type_name : {"Int8", "UInt16", "Int32", "UInt64", "Int128", "UInt256", "Bool", "Decimal32(2)", "Decimal256(4)"})
    {
        auto data_type = DataTypeFactory::instance().get(type_name);
        MutableColumnPtr col = data_type->createColumn();
        col->insert(convertFieldToType(Field(UInt64(1)), *data_type));
        col->insert(convertFieldToType(Field(UInt64(1)), *data_type));
        col->insertDefault();
        auto stats = createTestStats({StatisticsType::Basic}, data_type);
        stats->build(std::move(col));
        ASSERT_TRUE(stats->hasSum()) << type_name;

        WriteBufferFromOwnString buf;
        stats->serialize(buf, LATEST_STATISTICS_FILE_VERSION);
        ReadBufferFromString read_buf(buf.str());
        auto read_stats = ColumnStatistics::deserialize(read_buf, data_type);
        ASSERT_TRUE(read_stats->hasSum()) << type_name;
        EXPECT_EQ(read_stats->getEstimate().estimated_sum, stats->getEstimate().estimated_sum) << type_name;
    }
}

/// The selectivity estimator accumulates the statistics of the parts into a copy made by `cloneEmpty`. The copy
/// must keep the structure of `basic` statistics deserialized from an older format without a default-value count:
/// otherwise it gets a fabricated exact count of zero defaults, and the following parts with the same old statistics
/// are discarded as incompatible.
TEST(Statistics, BasicWithoutDefaultCountCloneEmpty)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    auto data_type = std::make_shared<DataTypeInt32>();
    constexpr UInt8 numeric_min_max = 1u << 0;

    /// `basic` statistics of 1000 rows with the given min and max, as written by 26.7 (`V4`) for a non-`Nullable` column.
    auto load_legacy = [&](Int64 min, Int64 max)
    {
        String payload;
        {
            WriteBufferFromString buf(payload);
            writeIntBinary(static_cast<UInt64>(1000), buf); /// row_count
            writeIntBinary(numeric_min_max, buf);
            writeFieldBinary(Field(min), buf);
            writeFieldBinary(Field(max), buf);
            buf.finalize();
        }

        String file;
        {
            WriteBufferFromString buf(file);
            writeIntBinary(static_cast<UInt16>(4), buf); /// StatisticsFileVersion::V4
            writeIntBinary(static_cast<UInt64>(1ULL << static_cast<UInt8>(StatisticsType::Basic)), buf);
            writeStringBinary(data_type->getName(), buf);
            writeIntBinary(static_cast<UInt64>(1000), buf); /// rows
            writeIntBinary(static_cast<UInt64>(payload.size()), buf);
            buf.write(payload.data(), payload.size());
            buf.finalize();
        }

        ReadBufferFromString rb(file);
        return ColumnStatistics::deserialize(rb, data_type);
    };

    auto part1 = load_legacy(0, 999);
    auto part2 = load_legacy(1000, 1999);

    auto accumulated = part1->cloneEmpty();
    EXPECT_TRUE(accumulated->structureEquals(*part1));
    accumulated->merge(part1);
    EXPECT_FALSE(accumulated->getEstimate().estimated_default_count.has_value());
    EXPECT_FALSE(accumulated->estimateEqual(Field(Int64(0))).has_value());

    EXPECT_TRUE(accumulated->structureEquals(*part2));
    accumulated->merge(part2);
    auto estimate = accumulated->getEstimate();
    ASSERT_TRUE(estimate.estimated_min.has_value());
    ASSERT_TRUE(estimate.estimated_max.has_value());
    EXPECT_EQ(*estimate.estimated_min, Field(Int64(0)));
    EXPECT_EQ(*estimate.estimated_max, Field(Int64(1999)));

    /// The same through the estimator: `x = 0` is not estimated as matching no rows, and both parts are used.
    ConditionSelectivityEstimatorBuilder builder(getContext().context);
    builder.addStatistics("x", part1);
    builder.incrementRowCount(1000);
    builder.addStatistics("x", part2);
    builder.incrementRowCount(1000);
    auto estimator = builder.getEstimator();
    NamesAndTypesList columns{{"x", data_type}};
    EXPECT_GT(estimateRowsFor(estimator, "x = 0", columns), 0u);
    EXPECT_NEAR(static_cast<double>(estimateRowsFor(estimator, "x < 1500", columns)), 1500.0, 20.0);
}

TEST(Statistics, BasicDefaultCountArray)
{
    auto data_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeUInt32>());
    EXPECT_TRUE(basicStatisticsValidator(SingleStatisticsDescription(StatisticsType::Basic, nullptr, false), data_type));

    MutableColumnPtr col = data_type->createColumn();
    col->insert(Field(Array{}));                                     /// empty (default)
    col->insert(Field(Array{Field(UInt64(1))}));                     /// non-empty
    col->insert(Field(Array{}));                                     /// empty (default)
    col->insert(Field(Array{Field(UInt64(2)), Field(UInt64(3))}));   /// non-empty
    auto stats = createTestStats({StatisticsType::Basic}, data_type);
    stats->build(std::move(col));

    EXPECT_EQ(stats->estimateDefaults(), 2u);
    auto eq_empty = stats->estimateEqual(Field(Array{}));
    ASSERT_TRUE(eq_empty.has_value());
    EXPECT_DOUBLE_EQ(*eq_empty, 2.0);
}


/// Statistics files with version `V3` were produced by builds of `master` between PR #102356 (which
/// added a `NullCount` statistic) and its revert. They must stay readable: a part written by such a
/// build is otherwise unqueryable, and on a readonly disk it cannot be rewritten by
/// `ALTER TABLE ... MATERIALIZE STATISTICS`. The layout is `V4` without `stored_type_name`, and bit 4
/// of the type mask -- the reverted `NullCount` -- must be skipped rather than parsed as `Basic`.
TEST(Statistics, DeserializeV3SkipsRevertedNullCount)
{
    tryRegisterAggregateFunctions();

    auto data_type = std::make_shared<DataTypeInt32>();

    auto lengthPrefixed = [](WriteBuffer & out, const String & stat_payload)
    {
        writeIntBinary(static_cast<UInt64>(stat_payload.size()), out);
        out.write(stat_payload.data(), stat_payload.size());
    };

    String minmax_payload;
    {
        WriteBufferFromString buf(minmax_payload);
        writeIntBinary(static_cast<UInt64>(100), buf); /// row_count
        writeStringBinary(data_type->getName(), buf);
        writeFieldBinary(Field(Int64(-5)), buf);
        writeFieldBinary(Field(Int64(42)), buf);
        buf.finalize();
    }

    /// `StatisticsNullCount::serialize` wrote a single `UInt64`.
    String null_count_payload;
    {
        WriteBufferFromString buf(null_count_payload);
        writeIntBinary(static_cast<UInt64>(7), buf);
        buf.finalize();
    }

    String file;
    {
        WriteBufferFromString buf(file);
        writeIntBinary(static_cast<UInt16>(3), buf); /// StatisticsFileVersion::V3
        /// bit 3 = `MinMax`, bit 4 = the reverted `NullCount`, which is today's `Basic` slot
        writeIntBinary(static_cast<UInt64>((1ULL << 3) | (1ULL << 4)), buf);
        writeIntBinary(static_cast<UInt64>(100), buf); /// rows
        lengthPrefixed(buf, minmax_payload);
        lengthPrefixed(buf, null_count_payload);
        buf.finalize();
    }

    ReadBufferFromString rb(file);
    auto restored = ColumnStatistics::deserialize(rb, data_type);

    ASSERT_TRUE(restored != nullptr);
    EXPECT_EQ(restored->getNumRows(), 100u);

    /// `MinMax` was read...
    ASSERT_TRUE(restored->hasMinMax());
    auto estimate = restored->getEstimate();
    ASSERT_TRUE(estimate.estimated_min.has_value());
    ASSERT_TRUE(estimate.estimated_max.has_value());
    EXPECT_EQ(*estimate.estimated_min, Field(Int64(-5)));
    EXPECT_EQ(*estimate.estimated_max, Field(Int64(42)));

    /// ...and the reverted `NullCount` payload was skipped, not misread as a `Basic` payload.
    EXPECT_FALSE(restored->getStats().contains(StatisticsType::Basic));
    EXPECT_FALSE(restored->hasNullCount());
}

/// `minmax` of `V1` stored inexact `Float64` bounds for any column type: `9007199254740995` and `9007199254740997`
/// both become `9007199254740996`, and fractional bounds of a `Float64` column could not be distinguished from
/// rounded ones. The statistics are dropped when read, and the file can still be written again.
TEST(Statistics, DeserializeV1MinMaxDropsBounds)
{
    tryRegisterAggregateFunctions();

    auto make_v1_file = [](Float64 min, Float64 max)
    {
        String file;
        WriteBufferFromString buf(file);
        writeIntBinary(static_cast<UInt16>(1), buf); /// StatisticsFileVersion::V1
        writeIntBinary(static_cast<UInt64>(1ULL << static_cast<UInt8>(StatisticsType::MinMax)), buf);
        writeIntBinary(static_cast<UInt64>(100), buf); /// rows
        writeIntBinary(static_cast<UInt64>(100), buf); /// row_count of `minmax`
        writeFloatBinary(min, buf);
        writeFloatBinary(max, buf);
        buf.finalize();
        return file;
    };

    for (const auto * type_name : {"UInt64", "Float64", "Decimal64(2)"})
    {
        auto data_type = DataTypeFactory::instance().get(type_name);
        auto load = [&](const String & file)
        {
            ReadBufferFromString rb(file);
            return ColumnStatistics::deserialize(rb, data_type);
        };

        for (auto [min, max] : {std::pair{1.25, 2.75}, std::pair{9007199254740996.0, 9007199254740996.0},
                                std::pair{-1.0, std::numeric_limits<Float64>::infinity()}})
        {
            auto loaded = load(make_v1_file(min, max));
            ASSERT_TRUE(loaded != nullptr);
            EXPECT_FALSE(loaded->getStats().contains(StatisticsType::MinMax)) << type_name;
            auto estimate = loaded->getEstimate();
            EXPECT_FALSE(estimate.estimated_min.has_value()) << type_name;
            EXPECT_FALSE(estimate.estimated_max.has_value()) << type_name;

            for (auto version : {StatisticsFileVersion::V4, StatisticsFileVersion::V5})
            {
                WriteBufferFromOwnString rewritten;
                loaded->serialize(rewritten, version);
                auto restored = load(rewritten.str());
                ASSERT_TRUE(restored != nullptr);
                EXPECT_FALSE(restored->getStats().contains(StatisticsType::MinMax)) << type_name;
            }
        }
    }
}

/// Older versions rewrote the `Float64` bounds of `minmax` of `V1` unchanged in `V4`. Such bounds of an integer or
/// decimal column cannot be written with the serialization of the column type, so the statistics are dropped
/// when read, while the bounds of the type of the column are kept.
TEST(Statistics, DeserializeV4BoundsOfAnotherType)
{
    tryRegisterAggregateFunctions();

    auto make_v4_file = [](const String & type_name, StatisticsType type, const Field & min, const Field & max)
    {
        String payload;
        {
            WriteBufferFromString buf(payload);
            writeIntBinary(static_cast<UInt64>(2), buf); /// row_count
            if (type == StatisticsType::MinMax)
            {
                writeStringBinary(type_name, buf);
            }
            else
            {
                writeIntBinary(static_cast<UInt8>(1), buf); /// `BasicFeatureMask::NumericMinMax`
            }
            writeFieldBinary(min, buf);
            writeFieldBinary(max, buf);
            buf.finalize();
        }

        String file;
        WriteBufferFromString buf(file);
        writeIntBinary(static_cast<UInt16>(4), buf); /// StatisticsFileVersion::V4
        writeIntBinary(static_cast<UInt64>(1ULL << static_cast<UInt8>(type)), buf);
        writeStringBinary(type_name, buf);
        writeIntBinary(static_cast<UInt64>(2), buf); /// rows
        writeIntBinary(static_cast<UInt64>(payload.size()), buf);
        writeString(payload, buf);
        buf.finalize();
        return file;
    };

    struct Case
    {
        const char * type_name;
        Field min;
        Field max;
        bool kept;
    };

    const std::vector<Case> cases{
        {"UInt64", Field(1.0), Field(2.0), false},
        {"Int32", Field(-1.0), Field(2.0), false},
        {"Decimal64(2)", Field(1.25), Field(2.75), false},
        {"UInt64", Field(UInt64(1)), Field(UInt64(2)), true},
        {"Int64", Field(UInt64(1)), Field(UInt64(2)), true},
        {"Float64", Field(1.25), Field(2.75), true},
        {"Decimal64(2)", Field(DecimalField<Decimal64>(125, 2)), Field(DecimalField<Decimal64>(275, 2)), true},
    };

    for (const auto & test_case : cases)
    {
        auto data_type = DataTypeFactory::instance().get(test_case.type_name);
        for (auto type : {StatisticsType::MinMax, StatisticsType::Basic})
        {
            const String file = make_v4_file(data_type->getName(), type, test_case.min, test_case.max);
            ReadBufferFromString rb(file);
            auto loaded = ColumnStatistics::deserialize(rb, data_type);
            ASSERT_TRUE(loaded != nullptr);
            EXPECT_EQ(loaded->getStats().contains(type), test_case.kept) << test_case.type_name << " " << statisticsTypeToString(type);

            /// A merge writes the statistics again.
            for (auto version : {StatisticsFileVersion::V4, StatisticsFileVersion::V5})
            {
                WriteBufferFromOwnString rewritten;
                loaded->serialize(rewritten, version);
                ReadBufferFromString rewritten_rb(rewritten.str());
                auto restored = ColumnStatistics::deserialize(rewritten_rb, data_type);
                ASSERT_TRUE(restored != nullptr);
                EXPECT_EQ(restored->getStats().contains(type), test_case.kept) << test_case.type_name;
                if (test_case.kept)
                {
                    auto estimate = restored->getEstimate();
                    ASSERT_TRUE(estimate.estimated_min.has_value()) << test_case.type_name;
                    ASSERT_TRUE(estimate.estimated_max.has_value()) << test_case.type_name;
                }
            }
        }
    }
}

#if USE_DATASKETCHES

TEST(Statistics, CountMinSketchRoundTrip)
{
    auto data_type = std::make_shared<DataTypeUInt64>();

    auto round_trip = [&](const ColumnStatisticsPtr & stats)
    {
        WriteBufferFromOwnString wb;
        stats->serialize(wb, LATEST_STATISTICS_FILE_VERSION);
        ReadBufferFromString rb(wb.str());
        auto restored = ColumnStatistics::deserialize(rb, data_type);
        EXPECT_TRUE(rb.eof());
        return restored;
    };

    auto estimate_equal = [](const ColumnStatisticsPtr & stats, UInt64 value)
    {
        auto estimate = stats->getStats().at(StatisticsType::CountMinSketch)->estimateEqual(Field(value));
        EXPECT_TRUE(estimate.has_value());
        return estimate.value_or(-1.0);
    };

    /// An empty sketch.
    {
        auto restored = round_trip(createTestStats({StatisticsType::CountMinSketch}, data_type));
        ASSERT_TRUE(restored != nullptr);
        EXPECT_DOUBLE_EQ(estimate_equal(restored, 5), 0.0);
    }

    /// 1000 rows with the values 0 .. 9, 100 rows each.
    {
        MutableColumnPtr col = data_type->createColumn();
        for (UInt64 i = 0; i < 1000; ++i)
            col->insert(i % 10);
        auto stats = createTestStats({StatisticsType::CountMinSketch}, data_type);
        stats->build(std::move(col));

        auto restored = round_trip(stats);
        ASSERT_TRUE(restored != nullptr);
        EXPECT_EQ(restored->getNumRows(), 1000u);
        for (UInt64 value : {0, 5, 9, 10})
            EXPECT_DOUBLE_EQ(estimate_equal(restored, value), estimate_equal(stats, value)) << "value " << value;
        EXPECT_GE(estimate_equal(restored, 5), 100.0);
    }
}

/// A malformed sketch makes `datasketches` throw `std::invalid_argument` or `std::out_of_range`, or parse into a sketch
/// that is read out of bounds later. Each case must be rejected with `ILLEGAL_STATISTICS`: a `std::logic_error`
/// escaping from `deserialize` lost the part and column context and aborted debug and sanitizer builds.
TEST(Statistics, CountMinSketchDeserializeCorrupted)
{
    auto data_type = std::make_shared<DataTypeUInt64>();

    /// `StatisticsCountMinSketch` itself, without the `ColumnStatistics` wrapper.
    auto create = [&]
    {
        auto stats = MergeTreeStatisticsFactory::instance().tryCreateSingle(StatisticsType::CountMinSketch, data_type);
        EXPECT_TRUE(stats != nullptr);
        return stats;
    };

    /// `StatisticsCountMinSketch::serialize` writes the `UInt64` size of the sketch, then the sketch.
    auto serialize = [&](const ColumnPtr & column)
    {
        auto stats = create();
        stats->build(column);
        WriteBufferFromOwnString wb;
        stats->serialize(wb, LATEST_STATISTICS_FILE_VERSION);
        ReadBufferFromString rb(wb.str());
        UInt64 size = 0;
        readIntBinary(size, rb);
        String bytes = wb.str().substr(sizeof(UInt64));
        EXPECT_EQ(size, bytes.size());
        return bytes;
    };

    MutableColumnPtr col = data_type->createColumn();
    for (UInt64 i = 0; i < 1000; ++i)
        col->insert(i % 10);
    const String sketch_bytes = serialize(std::move(col));
    const String empty_sketch_bytes = serialize(data_type->createColumn());

    /// The sizes of 7 hashes x 2718 buckets: two preamble longs, then the total weight and the counters.
    ASSERT_EQ(empty_sketch_bytes.size(), 16u);
    ASSERT_EQ(sketch_bytes.size(), 16u + 8 * (1 + 7 * 2718));

    auto with_size = [](UInt64 size, const String & bytes)
    {
        WriteBufferFromOwnString wb;
        writeIntBinary(size, wb);
        wb.write(bytes.data(), bytes.size());
        return wb.str();
    };

    /// In the second preamble long: [8, 12) the number of buckets, 12 the number of hashes, [13, 15) the seed hash.
    auto with_dimensions = [&](UInt32 buckets, UInt8 hashes)
    {
        String bytes = sketch_bytes;
        memcpy(bytes.data() + 8, &buckets, sizeof(buckets));
        bytes[12] = static_cast<char>(hashes);
        return with_size(bytes.size(), bytes);
    };

    auto expect_illegal_statistics = [&](const String & case_name, const String & payload)
    {
        SCOPED_TRACE(case_name);
        auto stats = create();
        const size_t allocated_bytes = stats->allocatedBytes();
        ReadBufferFromString rb(payload);
        try
        {
            stats->deserialize(rb, StatisticsFileVersion::V4);
            ADD_FAILURE() << "expected ILLEGAL_STATISTICS";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::ILLEGAL_STATISTICS) << e.message();
            EXPECT_NE(e.message().find("MATERIALIZE STATISTICS"), std::string::npos) << e.message();
        }
        catch (const std::exception & e)
        {
            ADD_FAILURE() << "expected DB::Exception, got std::exception: " << e.what();
        }
        /// The rejected sketch did not replace the existing one.
        EXPECT_EQ(stats->allocatedBytes(), allocated_bytes);
    };

    /// The valid payloads are accepted.
    for (const String & bytes : {sketch_bytes, empty_sketch_bytes})
    {
        auto stats = create();
        const String payload = with_size(bytes.size(), bytes);
        ReadBufferFromString rb(payload);
        EXPECT_NO_THROW(stats->deserialize(rb, StatisticsFileVersion::V4));
        EXPECT_TRUE(rb.eof());
    }

    {
        String bytes = sketch_bytes;
        bytes[13] = static_cast<char>(bytes[13] ^ 0xFF);
        expect_illegal_statistics("seed hash", with_size(bytes.size(), bytes));
    }

    /// A valid sketch of other dimensions.
    expect_illegal_statistics("1 hash x 3 buckets", with_dimensions(3, 1));

    /// The number of counters overflows 32 bits, so `datasketches` 5.2.0 parses a sketch without counters.
    expect_illegal_statistics("2 hashes x 2^31 buckets", with_dimensions(1u << 31, 2));

    /// Truncated payloads with a consistent size. `datasketches` 5.2.0 does not detect a sketch that is
    /// at most 16 bytes too short.
    expect_illegal_statistics("truncated by 8 bytes", with_size(sketch_bytes.size() - 8, sketch_bytes.substr(0, sketch_bytes.size() - 8)));
    expect_illegal_statistics("truncated to the preamble", with_size(16, sketch_bytes.substr(0, 16)));

    /// A size that cannot be allocated (#91206).
    expect_illegal_statistics("size UINT64_MAX", with_size(std::numeric_limits<UInt64>::max(), sketch_bytes));
}

#endif

namespace
{

ASTPtr makeHistogramAST(UInt64 mcv_values)
{
    return makeASTFunction("histogram", make_intrusive<ASTLiteral>(mcv_values));
}

SingleStatisticsDescription makeHistogramDescription(UInt64 mcv_values)
{
    return SingleStatisticsDescription(StatisticsType::Histogram, makeHistogramAST(mcv_values), false);
}

/// The description of `histogram(histogram_mcv_values)`, unless it is not set, and of the statistics of `other_types` over
/// `data_type`.
ColumnStatisticsDescription makeStatisticsDescription(
    const DataTypePtr & data_type, std::optional<UInt64> histogram_mcv_values, const std::vector<StatisticsType> & other_types = {})
{
    ColumnStatisticsDescription desc;
    desc.data_type = data_type;
    if (histogram_mcv_values)
        desc.types_to_desc.emplace(StatisticsType::Histogram, makeHistogramDescription(*histogram_mcv_values));
    for (auto type : other_types)
        desc.types_to_desc.emplace(type, SingleStatisticsDescription(type, nullptr, false));
    return desc;
}

/// Empty statistics of `histogram(mcv_values)` and of `other_types` over `data_type`.
ColumnStatisticsPtr
createHistogramStats(const DataTypePtr & data_type, UInt64 mcv_values, const std::vector<StatisticsType> & other_types = {})
{
    return MergeTreeStatisticsFactory::instance().get(makeStatisticsDescription(data_type, mcv_values, other_types));
}

/// Statistics of `histogram(mcv_values)` built over `rows` rows of `data_type`, the i-th of which is `value_of_row(i)`.
ColumnStatisticsPtr
buildHistogramStats(const DataTypePtr & data_type, UInt64 mcv_values, size_t rows, const std::function<Field(size_t)> & value_of_row)
{
    auto stats = createHistogramStats(data_type, mcv_values);
    MutableColumnPtr column = data_type->createColumn();
    for (size_t i = 0; i < rows; ++i)
        column->insert(value_of_row(i));
    stats->build(std::move(column));
    return stats;
}

String serializeStatistics(const ColumnStatisticsPtr & stats)
{
    WriteBufferFromOwnString buf;
    stats->serialize(buf, COMPATIBLE_STATISTICS_FILE_VERSION);
    buf.finalize();
    return buf.str();
}

ColumnStatisticsPtr roundTrip(const ColumnStatisticsPtr & stats, const DataTypePtr & data_type)
{
    const String serialized = serializeStatistics(stats);
    ReadBufferFromString rb(serialized);
    auto restored = ColumnStatistics::deserialize(rb, data_type);
    if (!restored)
        throw std::logic_error("statistics were not restored");
    return restored;
}

const StatisticsHistogram & getHistogram(const ColumnStatisticsPtr & stats)
{
    return assert_cast<const StatisticsHistogram &>(*stats->getStats().at(StatisticsType::Histogram));
}

ColumnPtr makeFloat64Column(const std::vector<Float64> & values, size_t begin = 0, size_t end = std::numeric_limits<size_t>::max())
{
    end = std::min(end, values.size());
    auto column = ColumnFloat64::create();
    for (size_t i = begin; i < end; ++i)
        column->insertValue(values[i]);
    return column;
}

/// Deterministic, platform-independent pseudo-random numbers (splitmix64).
class TestRandom
{
public:
    explicit TestRandom(UInt64 seed) : state(seed) {}

    UInt64 next()
    {
        state += 0x9e3779b97f4a7c15ULL;
        UInt64 value = state;
        value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9ULL;
        value = (value ^ (value >> 27)) * 0x94d049bb133111ebULL;
        return value ^ (value >> 31);
    }

    /// Uniform in [0, bound).
    UInt64 below(UInt64 bound) { return next() % bound; }
    /// Uniform in [0, 1).
    Float64 unit() { return static_cast<Float64>(next() >> 11) * 0x1.0p-53; }

private:
    UInt64 state;
};

/// Zipf-distributed ranks in [0, ranks) with exponent `s`, mapped to values spread over the domain.
std::vector<Float64> generateZipf(size_t rows, UInt64 ranks, Float64 s, UInt64 seed)
{
    std::vector<Float64> cumulative(ranks);
    Float64 total = 0;
    for (UInt64 rank = 0; rank < ranks; ++rank)
    {
        total += 1.0 / std::pow(static_cast<Float64>(rank + 1), s);
        cumulative[rank] = total;
    }

    TestRandom random(seed);
    std::vector<Float64> result;
    result.reserve(rows);
    for (size_t i = 0; i < rows; ++i)
    {
        const Float64 target = random.unit() * total;
        const auto rank = static_cast<UInt64>(std::upper_bound(cumulative.begin(), cumulative.end(), target) - cumulative.begin());
        /// Frequent values are spread over the domain instead of being the smallest ones.
        result.push_back(static_cast<Float64>((std::min(rank, ranks - 1) * 7919) % 100003));
    }
    return result;
}

enum class StreamKind
{
    Uniform,
    Zipf,
    Mixed,
    /// 20 distinct values.
    FewValues,
    /// Zipf over 100000 values, so that summaries purge while they count.
    ManyValues,
};

std::vector<Float64> generateStream(StreamKind kind, size_t rows, UInt64 seed)
{
    TestRandom random(seed);
    switch (kind)
    {
        case StreamKind::Uniform: {
            std::vector<Float64> result;
            for (size_t i = 0; i < rows; ++i)
                result.push_back(static_cast<Float64>(random.below(3000)));
            return result;
        }
        case StreamKind::Zipf:
            return generateZipf(rows, 5000, 1.1, seed);
        case StreamKind::ManyValues:
            return generateZipf(rows, 100000, 1.05, seed);
        case StreamKind::FewValues: {
            std::vector<Float64> result;
            for (size_t i = 0; i < rows; ++i)
                result.push_back(static_cast<Float64>(random.below(random.below(20) + 1)) * 1.5);
            return result;
        }
        case StreamKind::Mixed: {
            auto result = generateZipf(rows, 300, 1.3, seed);
            for (auto & value : result)
            {
                const UInt64 kind_of_row = random.below(100);
                if (kind_of_row < 40)
                    value = random.unit() * 1000.0 - 500.0;
                else if (kind_of_row == 40)
                    value = std::numeric_limits<Float64>::quiet_NaN();
                else if (kind_of_row == 41)
                    value = std::numeric_limits<Float64>::infinity();
                else if (kind_of_row == 42)
                    value = -std::numeric_limits<Float64>::infinity();
                else if (kind_of_row == 43)
                    value = -0.0;
            }
            return result;
        }
    }
    return {};
}

/// Builds statistics over `values` in blocks of random sizes.
ColumnStatisticsPtr buildInRandomBlocks(const std::vector<Float64> & values, UInt64 mcv_values, TestRandom & block_random)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();
    auto stats = createHistogramStats(data_type, mcv_values);
    size_t begin = 0;
    while (begin < values.size())
    {
        const size_t size = 1 + block_random.below(block_random.below(2) ? 7 : 5000);
        stats->build(makeFloat64Column(values, begin, begin + size));
        begin += size;
    }
    return stats;
}

/// Exact counts of a stream with canonical zero, the ground truth for estimates.
struct BruteForce
{
    std::map<Float64, UInt64> finite;
    UInt64 nan = 0;
    UInt64 negative_inf = 0;
    UInt64 positive_inf = 0;
    /// The distinct finite values in ascending order, and the finite rows up to and including each of them.
    std::vector<Float64> sorted_values;
    std::vector<UInt64> cumulative_rows;

    explicit BruteForce(const std::vector<Float64> & values)
    {
        for (Float64 value : values)
        {
            if (std::isnan(value))
                ++nan;
            else if (value == -std::numeric_limits<Float64>::infinity())
                ++negative_inf;
            else if (value == std::numeric_limits<Float64>::infinity())
                ++positive_inf;
            else
                ++finite[value == 0 ? 0.0 : value];
        }

        sorted_values.reserve(finite.size());
        cumulative_rows.reserve(finite.size());
        UInt64 rows = 0;
        for (const auto & [value, count] : finite)
        {
            rows += count;
            sorted_values.push_back(value);
            cumulative_rows.push_back(rows);
        }
    }

    UInt64 count(Float64 value) const
    {
        auto it = finite.find(value == 0 ? 0.0 : value);
        return it == finite.end() ? 0 : it->second;
    }

    UInt64 less(Float64 value, bool inclusive) const
    {
        /// No finite value compares less than NaN, or equal to it.
        if (std::isnan(value))
            return negative_inf;
        const auto end = inclusive ? std::upper_bound(sorted_values.begin(), sorted_values.end(), value)
                                   : std::lower_bound(sorted_values.begin(), sorted_values.end(), value);
        const size_t distinct_values = end - sorted_values.begin();
        return negative_inf + (distinct_values == 0 ? 0 : cumulative_rows[distinct_values - 1]);
    }

    UInt64 finiteRows() const { return cumulative_rows.empty() ? 0 : cumulative_rows.back(); }
};

std::vector<Float64> makeProbes(const BruteForce & truth)
{
    std::vector<Float64> probes;
    Float64 previous = -1e9;
    size_t index = 0;
    for (const auto & [value, _] : truth.finite)
    {
        /// Every distinct value is probed for small streams, a sample for larger ones.
        if (truth.finite.size() <= 400 || index++ % 17 == 0)
        {
            probes.push_back(value);
            probes.push_back((previous + value) / 2);
        }
        previous = value;
    }
    probes.push_back(previous + 1);
    probes.push_back(-1e9 - 1);
    std::sort(probes.begin(), probes.end());
    return probes;
}

/// Which kinds of checks `checkHistogram` could apply.
struct CheckCoverage
{
    size_t checks = 0;
    /// The summary evicted rows, so range estimates were interpolated.
    size_t with_evictions = 0;
    /// Nothing was evicted, so all estimates were compared exactly.
    size_t exact = 0;
    /// Tracked values whose guaranteed rows (counter plus purged rows) are at most the maximum error, which the histogram
    /// bounds instead of answering for.
    size_t not_certainly_frequent = 0;
    /// Tracked values with purged rows.
    size_t with_purged_rows = 0;
    /// Tracked values whose counter is at most the maximum error, but whose counter plus purged rows exceed it.
    size_t certainly_frequent_by_purged_rows = 0;
    /// Tracked values with purged rows that lost the median of every purge, which are estimated exactly.
    size_t tracked_through_every_purge = 0;
};

/// Checks the partition invariants of the MCV / residual split and compares estimates with exact counts.
void checkHistogram(const ColumnStatisticsPtr & stats, const std::vector<Float64> & values, CheckCoverage * coverage = nullptr)
{
    const auto & histogram = getHistogram(stats);
    const BruteForce truth(values);

    const UInt64 finite_rows = histogram.getFiniteCount();
    ASSERT_EQ(finite_rows, truth.finiteRows());
    ASSERT_EQ(histogram.getNonNullCount(), values.size());

    const auto frequent_values = histogram.getFrequentValues();
    const UInt64 delta = histogram.getMaximumError();
    const UInt64 residual_rows = histogram.getResidualCount();
    UInt64 retained = 0;
    for (const auto & item : frequent_values)
        retained += item.count;

    /// F = sum c(m) + residual rows, residual rows >= delta, delta = 0 <=> no residual rows.
    ASSERT_EQ(finite_rows, retained + residual_rows);
    ASSERT_GE(residual_rows, delta);
    ASSERT_EQ(delta == 0, residual_rows == 0);
    const UInt64 capacity = HistogramFrequentValues::getCapacityFor(histogram.getMcvValues());
    ASSERT_LE(frequent_values.size(), capacity);
    /// Every purge removes at least its subtracted count times (capacity + 1) rows (all summaries here have one capacity).
    ASSERT_LE(delta * (capacity + 1), residual_rows);

    /// Misra-Gries guarantees with the purged rows: c(m) + purged rows <= true count <= c(m) + delta, untracked values occur
    /// at most delta times. The histogram counts a tracked value with its counted rows, which add an estimate to the
    /// guaranteed rows c(m) + purged rows and are at most c(m) + delta. It answers with them for a value whose guaranteed
    /// rows exceed delta, which is certainly frequent. For the others, they are the lower end and the counter plus delta is
    /// the upper bound of the range, and the estimate of the column (only the histogram here) lies within it.
    std::set<Float64> tracked;
    std::map<Float64, Float64> counted_rows;
    UInt64 frequent_value_count = 0;
    Float64 frequent_rows = 0;
    for (const auto & item : frequent_values)
    {
        SCOPED_TRACE(fmt::format("tracked value {}", item.value));
        tracked.insert(item.value);
        const UInt64 true_count = truth.count(item.value);
        const UInt64 guaranteed_rows = item.count + item.purged_rows;
        ASSERT_LE(item.purged_rows, delta);
        ASSERT_LE(guaranteed_rows, true_count);
        ASSERT_LE(true_count, item.count + delta);
        const auto estimate = histogram.estimateEqualWithBounds(Field(item.value));
        ASSERT_EQ(histogram.estimateEqual(Field(item.value)), estimate.rows);
        ASSERT_EQ(estimate.rows.has_value(), guaranteed_rows > delta);
        ASSERT_EQ(estimate.bounds.has_value(), !estimate.rows.has_value());
        const Float64 rows = estimate.rows ? *estimate.rows : estimate.bounds->lower;
        ASSERT_GE(rows, static_cast<Float64>(guaranteed_rows));
        ASSERT_LE(rows, static_cast<Float64>(item.count + delta));
        counted_rows[item.value] = rows;
        /// A value that lost the subtracted count of every purge was tracked before the first purge of every merged part and
        /// never deleted, so its guaranteed rows are its rows, and nothing is estimated for it.
        if (item.purged_rows == delta)
        {
            ASSERT_EQ(guaranteed_rows, true_count);
            ASSERT_DOUBLE_EQ(rows, static_cast<Float64>(true_count));
            if (coverage && delta > 0)
                ++coverage->tracked_through_every_purge;
        }
        if (estimate.rows)
        {
            ++frequent_value_count;
            frequent_rows += rows;
        }
        else
        {
            ASSERT_DOUBLE_EQ(estimate.bounds->upper, static_cast<Float64>(item.count + delta));
            const auto column_estimate = stats->estimateEqual(Field(item.value));
            ASSERT_TRUE(column_estimate.has_value());
            ASSERT_GE(*column_estimate, estimate.bounds->lower);
            ASSERT_LE(*column_estimate, estimate.bounds->upper);
        }
        if (coverage)
        {
            coverage->not_certainly_frequent += !estimate.rows;
            coverage->with_purged_rows += item.purged_rows > 0;
            coverage->certainly_frequent_by_purged_rows += estimate.rows && item.count <= delta;
        }
    }
    for (const auto & [value, count] : truth.finite)
        if (!tracked.contains(value))
            ASSERT_LE(count, delta);
    const auto non_frequent_summary = histogram.getNonFrequentSummary();
    ASSERT_EQ(non_frequent_summary.frequent_values, frequent_value_count);
    ASSERT_DOUBLE_EQ(non_frequent_summary.frequent_rows, frequent_rows);

    const Float64 comparable = static_cast<Float64>(values.size() - truth.nan);
    const bool exact = residual_rows == 0;
    /// The t-digest interpolates the residual rows with an error of a fraction of them, and it can spread the residual rows
    /// of one value, at most delta, around the value.
    const Float64 range_tolerance = static_cast<Float64>(delta) + 0.01 * static_cast<Float64>(residual_rows);
    if (coverage)
    {
        ++coverage->checks;
        coverage->with_evictions += !exact;
        coverage->exact += exact;
    }

    /// Range estimates count a tracked value with its counted rows: the answer of `estimateEqual` for a certainly frequent
    /// value, the lower end of `estimateEqualWithBounds` for the others. `<=` and `<` differ by exactly that, and by more
    /// only if residual centroids with exactly that mean are left, whose rows the t-digest keeps at the value.
    Float64 previous_tracked_less_or_equal = 0;
    for (const auto & item : frequent_values)
    {
        SCOPED_TRACE(fmt::format("tracked value {}", item.value));
        const Float64 rows = counted_rows.at(item.value);
        const auto less = histogram.estimateLess(Field(item.value));
        const auto less_or_equal = histogram.estimateLessOrEqual(Field(item.value));
        ASSERT_TRUE(less && less_or_equal);

        ASSERT_GE(*less, previous_tracked_less_or_equal - 1e-6);
        const Float64 difference = *less_or_equal - *less;
        ASSERT_GE(difference, rows - 1e-6 * comparable - 1e-6);
        ASSERT_NEAR(*less, static_cast<Float64>(truth.less(item.value, false)), range_tolerance);
        ASSERT_NEAR(*less_or_equal, static_cast<Float64>(truth.less(item.value, true)), range_tolerance);
        previous_tracked_less_or_equal = *less_or_equal;
    }

    /// All finite rows are at most the largest finite value, also when they are interpolated.
    if (!truth.finite.empty())
    {
        const auto at_most_largest = histogram.estimateLessOrEqual(Field(truth.finite.rbegin()->first));
        ASSERT_TRUE(at_most_largest.has_value());
        ASSERT_DOUBLE_EQ(*at_most_largest, static_cast<Float64>(truth.negative_inf + finite_rows));
    }

    Float64 previous_less = 0;
    for (Float64 probe : makeProbes(truth))
    {
        SCOPED_TRACE(fmt::format("probe {}", probe));
        const auto equal = histogram.estimateEqual(Field(probe));
        const auto less = histogram.estimateLess(Field(probe));
        const auto less_or_equal = histogram.estimateLessOrEqual(Field(probe));
        const auto greater = histogram.estimateGreater(Field(probe));
        const auto greater_or_equal = histogram.estimateGreaterOrEqual(Field(probe));
        ASSERT_TRUE(less && less_or_equal && greater && greater_or_equal);

        ASSERT_GE(*less, previous_less - 1e-6);
        ASSERT_LE(*less, *less_or_equal + 1e-6);
        ASSERT_NEAR(*less + *greater_or_equal, comparable, 1e-6 * comparable + 1e-6);
        ASSERT_NEAR(*less_or_equal + *greater, comparable, 1e-6 * comparable + 1e-6);
        ASSERT_NEAR(*less, static_cast<Float64>(truth.less(probe, false)), range_tolerance);
        ASSERT_NEAR(*less_or_equal, static_cast<Float64>(truth.less(probe, true)), range_tolerance);
        previous_less = *less;

        /// Without an answer, the probe is a tracked value whose guaranteed rows are at most delta, checked above, or an
        /// untracked value inside the bounds of the residual: it occurs at most delta times.
        const auto equal_with_bounds = histogram.estimateEqualWithBounds(Field(probe));
        ASSERT_EQ(equal_with_bounds.rows, equal);
        ASSERT_EQ(equal_with_bounds.bounds.has_value(), !equal.has_value());
        if (equal_with_bounds.bounds && !tracked.contains(probe))
        {
            ASSERT_DOUBLE_EQ(equal_with_bounds.bounds->lower, 0.0);
            ASSERT_DOUBLE_EQ(equal_with_bounds.bounds->upper, static_cast<Float64>(delta));
            ASSERT_LE(static_cast<Float64>(truth.count(probe)), equal_with_bounds.bounds->upper);
        }

        /// The answers for untracked values are exact: they are known to be absent.
        if (exact || (equal && !tracked.contains(probe)))
        {
            ASSERT_TRUE(equal.has_value());
            ASSERT_DOUBLE_EQ(*equal, static_cast<Float64>(truth.count(probe)));
        }
        if (exact)
        {
            ASSERT_DOUBLE_EQ(*less, static_cast<Float64>(truth.less(probe, false)));
            ASSERT_DOUBLE_EQ(*less_or_equal, static_cast<Float64>(truth.less(probe, true)));
        }
    }
}

}

/// The validation of the parameter and of the types, and the estimates for `IPv4` columns, are checked by the stateless
/// tests `05981_statistics_histogram_mcv` and `05988_statistics_histogram_types`.
TEST(Statistics, HistogramParametersAndTypes)
{
    /// Internal placeholders yield the default, which the payload then overwrites.
    const SingleStatisticsDescription placeholder(StatisticsType::Histogram, make_intrusive<ASTIdentifier>("histogram"), false);
    const auto defaults = StatisticsHistogram::getParametersFromDescription(placeholder, false);
    EXPECT_EQ(defaults.mcv_values, StatisticsHistogram::DEFAULT_MCV_VALUES_FOR_DESERIALIZATION);
    EXPECT_THROW(static_cast<void>(StatisticsHistogram::getParametersFromDescription(placeholder, true)), Exception);
    const SingleStatisticsDescription null_placeholder(StatisticsType::Histogram, nullptr, false);
    EXPECT_EQ(StatisticsHistogram::getParametersFromDescription(null_placeholder, false), defaults);

    /// The parameter is part of the description.
    const auto histogram_64 = makeHistogramDescription(64);
    EXPECT_EQ(histogram_64, makeHistogramDescription(64));
    EXPECT_FALSE(histogram_64 == makeHistogramDescription(16));
    EXPECT_EQ(histogram_64.getTypeName(), "histogram(64)");
    const auto parameters = StatisticsHistogram::getParametersFromDescription(makeHistogramDescription(16), true);
    EXPECT_EQ(parameters.mcv_values, 16u);
    EXPECT_EQ(stringToStatisticsType("histogram"), StatisticsType::Histogram);
    EXPECT_EQ(statisticsTypeToString(StatisticsType::Histogram), "histogram");

    /// `Decimal` values are projected to `Float64` with their scale, so a `Float64` value is compared with the value of the
    /// `Decimal`. In SQL, the estimator converts the literal to the column type first.
    const auto decimal_stats = buildHistogramStats(
        DataTypeFactory::instance().get("Decimal(18, 2)"),
        64,
        10,
        [](size_t i) { return Field(DecimalField<Decimal64>(Decimal64(static_cast<Int64>(i) * 150), 2)); });
    EXPECT_DOUBLE_EQ(*decimal_stats->estimateLess(Field(Float64(4.5))), 3.0);
    EXPECT_DOUBLE_EQ(*decimal_stats->estimateLessOrEqual(Field(Float64(4.5))), 4.0);
}

TEST(Statistics, HistogramMCVCapacityRounding)
{
    const std::vector<std::pair<UInt64, UInt64>> expected
        = {{1, 6}, {6, 6}, {7, 12}, {12, 12}, {13, 24}, {25, 48}, {49, 96}, {97, 192}, {193, 384}, {384, 384}, {385, 768}, {768, 768}};
    for (const auto & [requested, capacity] : expected)
    {
        EXPECT_EQ(HistogramFrequentValues::getCapacityFor(requested), capacity) << requested;
        EXPECT_EQ(HistogramFrequentValues(requested).getCapacity(), capacity) << requested;
    }
    /// A summary read from a payload has the stored size.
    EXPECT_EQ(HistogramFrequentValues(4, 7).getCapacity(), 7u);
    EXPECT_EQ(HistogramFrequentValues(4, 7).getRequestedValues(), 4u);
}

namespace
{

/// A deliberately naive Misra-Gries summary with the same purge rule, to check `HistogramFrequentValues` against.
struct ReferenceFrequentValues
{
    explicit ReferenceFrequentValues(UInt64 capacity_) : capacity(capacity_) {}

    UInt64 capacity;
    std::map<Float64, UInt64> counters;
    /// The rows that purges subtracted from each counter while its value was tracked.
    std::map<Float64, UInt64> purged_rows;
    UInt64 total_weight = 0;
    UInt64 maximum_error = 0;
    std::map<Float64, UInt64> spilled;
    /// Values whose counter a purge deleted, in this summary or in a summary merged into it. The other tracked values were
    /// tracked from their first row, so their counters plus their purged rows are their true counts.
    std::set<Float64> deleted;

    /// Counts one row, and purges when there are more than `capacity + COUNTING_SLACK` counters.
    void update(Float64 value)
    {
        add(value, 1, 0);
        if (counters.size() > capacity + HistogramFrequentValues::COUNTING_SLACK)
            purge();
    }

    void add(Float64 value, UInt64 weight, UInt64 purged)
    {
        total_weight += weight;
        counters[value] += weight;
        purged_rows[value] += purged;
    }

    /// Subtracts the counter of the (capacity + 1)-th most common value from all counters, if there are more than
    /// `capacity`, and deletes the counters that reach zero.
    void purge()
    {
        if (counters.size() <= capacity)
            return;
        std::vector<UInt64> sorted;
        for (const auto & [_, count] : counters)
            sorted.push_back(count);
        std::sort(sorted.begin(), sorted.end(), std::greater<>());
        const UInt64 subtracted = sorted[capacity];
        for (auto it = counters.begin(); it != counters.end();)
        {
            const UInt64 removed = std::min(it->second, subtracted);
            spilled[it->first] += removed;
            it->second -= removed;
            if (it->second == 0)
            {
                purged_rows.erase(it->first);
                deleted.insert(it->first);
                it = counters.erase(it);
            }
            else
            {
                purged_rows[it->first] += removed;
                ++it;
            }
        }
        maximum_error += subtracted;
    }

    void finalize() { purge(); }

    void merge(const ReferenceFrequentValues & other)
    {
        const UInt64 merged_total_weight = total_weight + other.total_weight;
        deleted.insert(other.deleted.begin(), other.deleted.end());
        for (const auto & [value, count] : other.counters)
            add(value, count, other.purged_rows.at(value));
        total_weight = merged_total_weight;
        maximum_error += other.maximum_error;
        purge();
    }
};

std::map<Float64, UInt64> aggregateSpill(const HistogramFrequentValues::Spill & spill)
{
    std::map<Float64, UInt64> result;
    for (const auto & [value, weight] : spill)
    {
        EXPECT_GT(weight, 0u);
        result[value] += weight;
    }
    return result;
}

/// Adds the counts of `other` to `counts`.
void addCounts(std::map<Float64, UInt64> & counts, const std::map<Float64, UInt64> & other)
{
    for (const auto & [value, count] : other)
        counts[value] += count;
}

void expectSameState(const HistogramFrequentValues & actual, const ReferenceFrequentValues & expected)
{
    std::map<Float64, UInt64> actual_counters;
    std::map<Float64, UInt64> actual_purged_rows;
    UInt64 retained = 0;
    for (const auto & item : actual.getSortedItems())
    {
        actual_counters.emplace(item.value, item.count);
        actual_purged_rows.emplace(item.value, item.purged_rows);
        retained += item.count;
    }
    ASSERT_EQ(actual_counters, expected.counters);
    ASSERT_EQ(actual_purged_rows, expected.purged_rows);
    ASSERT_EQ(actual.getTotalWeight(), expected.total_weight);
    ASSERT_EQ(actual.getMaximumError(), expected.maximum_error);
    ASSERT_EQ(actual.getRetainedWeight(), retained);
    ASSERT_EQ(actual.size(), expected.counters.size());
}

/// How many tracked values `checkAgainstTrueCounts` saw of each kind.
struct PurgedRowsCoverage
{
    size_t tracked_from_first_row = 0;
    size_t entered_again = 0;
};

/// Checks `actual` against the true counts of its rows and against `spilled`, the weight that the purges of the summary and
/// of the summaries merged into it evicted. Every row is either counted or spilled. For every tracked value: counter +
/// purged rows <= true count <= counter + maximum error, with equality on the left if the value was tracked from its first
/// row, and its purged rows were spilled. Untracked values occur at most maximum error times. Every purge evicts at least
/// its subtracted count from each of `capacity + 1` counters.
void checkAgainstTrueCounts(
    const HistogramFrequentValues & actual,
    const ReferenceFrequentValues & expected,
    const std::map<Float64, UInt64> & truth,
    const std::map<Float64, UInt64> & spilled,
    PurgedRowsCoverage & coverage)
{
    const UInt64 maximum_error = actual.getMaximumError();
    auto spilled_rows = [&](Float64 value)
    {
        const auto it = spilled.find(value);
        return it == spilled.end() ? UInt64{0} : it->second;
    };
    std::set<Float64> tracked;
    for (const auto & item : actual.getSortedItems())
    {
        SCOPED_TRACE(fmt::format("tracked value {}", item.value));
        tracked.insert(item.value);
        const UInt64 true_count = truth.at(item.value);
        ASSERT_EQ(item.count + spilled_rows(item.value), true_count);
        ASSERT_LE(item.purged_rows, spilled_rows(item.value));
        ASSERT_LE(item.purged_rows, maximum_error);
        ASSERT_LE(item.count + item.purged_rows, true_count);
        ASSERT_LE(true_count, item.count + maximum_error);
        if (expected.deleted.contains(item.value))
        {
            ++coverage.entered_again;
        }
        else
        {
            ASSERT_EQ(item.count + item.purged_rows, true_count);
            ++coverage.tracked_from_first_row;
        }
    }
    UInt64 rows = 0;
    for (const auto & [value, count] : truth)
    {
        rows += count;
        if (!tracked.contains(value))
        {
            ASSERT_EQ(spilled_rows(value), count);
            ASSERT_LE(count, maximum_error);
        }
    }
    UInt64 total_spilled = 0;
    for (const auto & [_, weight] : spilled)
        total_spilled += weight;
    ASSERT_EQ(actual.getRetainedWeight() + total_spilled, rows);
    ASSERT_LE(maximum_error * (actual.getCapacity() + 1), total_spilled);
}

HistogramFrequentValues roundTripFrequentValues(const HistogramFrequentValues & summary)
{
    WriteBufferFromOwnString out;
    summary.serialize(out);
    out.finalize();
    HistogramFrequentValues restored(summary.getRequestedValues(), summary.getCapacity());
    ReadBufferFromString in(out.str());
    restored.deserialize(in, summary.getTotalWeight(), -1e12, 1e12);
    EXPECT_TRUE(in.eof());
    return restored;
}

}

TEST(Statistics, HistogramFrequentValuesPurgeEvictsEverything)
{
    /// Capacity 6: seven values with one row each. Counting keeps all of them, and `finalize` subtracts the counter of the
    /// 7th most common value, which all of them have, so it evicts all of them.
    HistogramFrequentValues summary(1);
    HistogramFrequentValues::Spill spill;
    for (Int64 value = 0; value < 7; ++value)
        summary.update(static_cast<Float64>(value), spill);
    EXPECT_TRUE(spill.empty());
    EXPECT_EQ(summary.size(), 7u);
    EXPECT_FALSE(summary.isFinal());
    summary.finalize(spill);
    EXPECT_TRUE(summary.isFinal());
    EXPECT_EQ(spill.size(), 7u);
    EXPECT_EQ(summary.size(), 0u);
    EXPECT_EQ(summary.getTotalWeight(), 7u);
    EXPECT_EQ(summary.getRetainedWeight(), 0u);
    EXPECT_EQ(summary.getMaximumError(), 1u);

    /// A summary without counters still carries its total weight and maximum error, also through merges and round trips.
    HistogramFrequentValues target(1);
    HistogramFrequentValues::Spill merge_spill;
    target.update(100.0, merge_spill);
    target.merge(roundTripFrequentValues(summary), merge_spill);
    EXPECT_TRUE(merge_spill.empty());
    EXPECT_EQ(target.getTotalWeight(), 8u);
    EXPECT_EQ(target.getMaximumError(), 1u);
    EXPECT_EQ(target.getRetainedWeight(), 1u);
}

/// A purge subtracts the counter of the most common value after the first `capacity` ones, so one more value with a few
/// rows leaves the counters of the others almost as they are, whether it comes in the same summary or in a merged one.
TEST(Statistics, HistogramFrequentValuesPurgeKeepsTheMostCommonValues)
{
    /// Capacity 24.
    constexpr UInt64 requested = 16;
    auto expect_most_common_values_kept = [&](const HistogramFrequentValues & summary, const HistogramFrequentValues::Spill & spill)
    {
        const auto items = summary.getSortedItems();
        ASSERT_EQ(items.size(), 24u);
        for (const auto & item : items)
        {
            EXPECT_EQ(item.count, 999u) << item.value;
            EXPECT_EQ(item.purged_rows, 1u) << item.value;
        }
        EXPECT_EQ(summary.getMaximumError(), 1u);
        EXPECT_EQ(summary.getTotalWeight(), 24001u);
        EXPECT_EQ(summary.getRetainedWeight(), 24u * 999);
        /// One row of each of the 24 values and the row of the new value.
        const auto spilled = aggregateSpill(spill);
        EXPECT_EQ(spilled.size(), 25u);
        for (const auto & [value, weight] : spilled)
            EXPECT_EQ(weight, 1u) << value;
    };

    HistogramFrequentValues one_summary(requested);
    HistogramFrequentValues::Spill one_summary_spill;
    for (size_t i = 0; i < 24000; ++i)
        one_summary.update(static_cast<Float64>(2 * (i % 24)), one_summary_spill);
    one_summary.update(1.0, one_summary_spill);
    EXPECT_TRUE(one_summary_spill.empty());
    one_summary.finalize(one_summary_spill);
    expect_most_common_values_kept(one_summary, one_summary_spill);

    HistogramFrequentValues exact(requested);
    HistogramFrequentValues one_row(requested);
    HistogramFrequentValues::Spill merge_spill;
    for (size_t i = 0; i < 24000; ++i)
        exact.update(static_cast<Float64>(2 * (i % 24)), merge_spill);
    one_row.update(1.0, merge_spill);
    ASSERT_TRUE(exact.isFinal());
    ASSERT_EQ(exact.getMaximumError(), 0u);
    exact.merge(roundTripFrequentValues(one_row), merge_spill);
    expect_most_common_values_kept(exact, merge_spill);

    /// While counting, a purge happens only when a new value would exceed the capacity plus `COUNTING_SLACK` counters.
    HistogramFrequentValues counting(requested);
    HistogramFrequentValues::Spill counting_spill;
    for (UInt64 value = 0; value < 24 + HistogramFrequentValues::COUNTING_SLACK; ++value)
        counting.update(static_cast<Float64>(value), counting_spill);
    EXPECT_TRUE(counting_spill.empty());
    EXPECT_EQ(counting.size(), 24 + HistogramFrequentValues::COUNTING_SLACK);
    counting.update(-1.0, counting_spill);
    EXPECT_EQ(counting_spill.size(), 25 + HistogramFrequentValues::COUNTING_SLACK);
    EXPECT_TRUE(counting.isFinal());
    EXPECT_EQ(counting.getMaximumError(), 1u);
}

TEST(Statistics, HistogramFrequentValuesPurgedRows)
{
    /// Capacity 6. 0 is every other row and the other rows are distinct. `finalize` subtracts the counter of the 7th most
    /// common value, 1, from the counter of 0, which it adds to its purged rows, and deletes the other counters.
    HistogramFrequentValues summary(1);
    ReferenceFrequentValues reference(6);
    HistogramFrequentValues::Spill spill;
    auto update = [&](Float64 value)
    {
        summary.update(value, spill);
        reference.update(value);
    };
    auto finalize = [&]
    {
        summary.finalize(spill);
        reference.finalize();
    };
    for (size_t i = 0; i < 100; ++i)
    {
        update(0.0);
        update(static_cast<Float64>(i + 1));
    }
    finalize();
    expectSameState(summary, reference);
    auto zero = summary.getSortedItems().front();
    ASSERT_EQ(zero.value, 0.0);
    EXPECT_EQ(zero.purged_rows, 1u);
    EXPECT_EQ(zero.purged_rows, summary.getMaximumError());
    EXPECT_EQ(zero.count + zero.purged_rows, 100u);

    /// A round trip keeps the purged rows, and a merge adds them.
    auto doubled = roundTripFrequentValues(summary);
    EXPECT_EQ(doubled.getSortedItems().front().purged_rows, zero.purged_rows);
    HistogramFrequentValues::Spill merge_spill;
    doubled.merge(doubled, merge_spill);
    EXPECT_EQ(doubled.getSortedItems().front().count, 2 * zero.count);
    EXPECT_EQ(doubled.getSortedItems().front().purged_rows, 2 * zero.purged_rows);

    /// Six values with more rows than the counter of 0, and a new value: the 7th most common value is 0, so `finalize`
    /// deletes it, and it forgets its purged rows.
    for (size_t i = 0; i < 1200; ++i)
        update(static_cast<Float64>(1000 + i % 6));
    update(2000.0);
    finalize();
    expectSameState(summary, reference);
    EXPECT_FALSE(reference.counters.contains(0.0));
    EXPECT_TRUE(reference.deleted.contains(0.0));

    /// When 0 enters again, it starts without purged rows, so its counter plus purged rows are below its 110 rows.
    for (size_t i = 0; i < 10; ++i)
        update(0.0);
    expectSameState(summary, reference);
    zero = summary.getSortedItems().front();
    ASSERT_EQ(zero.value, 0.0);
    EXPECT_EQ(zero.count, 10u);
    EXPECT_EQ(zero.purged_rows, 0u);
}

TEST(Statistics, HistogramFrequentValuesMatchesReference)
{
    PurgedRowsCoverage coverage;
    size_t purged_while_counting = 0;
    size_t self_merges_with_purged_rows = 0;
    const std::vector<StreamKind> kinds
        = {StreamKind::Zipf, StreamKind::Uniform, StreamKind::ManyValues, StreamKind::Zipf, StreamKind::ManyValues, StreamKind::Uniform};
    for (UInt64 seed = 1; seed <= 6; ++seed)
    {
        SCOPED_TRACE(seed);
        TestRandom random(seed);
        const UInt64 requested = std::vector<UInt64>{1, 7, 24, 64, 300, 768}[seed - 1];
        const auto kind = kinds[seed - 1];
        const size_t rows = kind == StreamKind::ManyValues ? 60000 : 20000;
        const auto values = generateStream(kind, rows, seed);

        /// Build final parts, then merge them in a random tree with random round trips and merges of a part into itself,
        /// comparing every step with the reference and with the true counts.
        struct Node
        {
            HistogramFrequentValues actual;
            ReferenceFrequentValues expected;
            /// The true counts of the rows of the node.
            std::map<Float64, UInt64> truth;
            /// The weight that the purges of the node and of the nodes merged into it evicted.
            std::map<Float64, UInt64> spilled;
        };
        std::vector<Node> nodes;
        size_t begin = 0;
        while (begin < values.size())
        {
            const size_t end = std::min(values.size(), begin + 1 + random.below(rows * 3 / 10));
            Node node{
                HistogramFrequentValues(requested), ReferenceFrequentValues(HistogramFrequentValues::getCapacityFor(requested)), {}, {}};
            HistogramFrequentValues::Spill spill;
            for (size_t i = begin; i < end; ++i)
            {
                node.actual.update(values[i], spill);
                node.expected.update(values[i]);
                ++node.truth[values[i]];
            }
            node.spilled = aggregateSpill(spill);
            expectSameState(node.actual, node.expected);
            ASSERT_EQ(node.spilled, node.expected.spilled);
            checkAgainstTrueCounts(node.actual, node.expected, node.truth, node.spilled, coverage);
            purged_while_counting += !spill.empty();

            node.actual.finalize(spill);
            node.expected.finalize();
            node.spilled = aggregateSpill(spill);
            expectSameState(node.actual, node.expected);
            ASSERT_EQ(node.spilled, node.expected.spilled);
            checkAgainstTrueCounts(node.actual, node.expected, node.truth, node.spilled, coverage);
            nodes.push_back(std::move(node));
            begin = end;
        }

        /// Merges the summary `other` into the one of `node`, and the reference, the true counts and the spilled weight of
        /// `other` into those of `node`, and compares them.
        auto merge = [&](Node & node,
                         const HistogramFrequentValues & other,
                         const ReferenceFrequentValues & other_expected,
                         const std::map<Float64, UInt64> & other_truth,
                         const std::map<Float64, UInt64> & other_spilled)
        {
            node.expected.spilled.clear();
            HistogramFrequentValues::Spill spill;
            node.actual.merge(other, spill);
            node.expected.merge(other_expected);
            const auto merge_spilled = aggregateSpill(spill);
            addCounts(node.truth, other_truth);
            addCounts(node.spilled, other_spilled);
            addCounts(node.spilled, merge_spilled);
            expectSameState(node.actual, node.expected);
            ASSERT_EQ(merge_spilled, node.expected.spilled);
            checkAgainstTrueCounts(node.actual, node.expected, node.truth, node.spilled, coverage);
        };

        while (nodes.size() > 1)
        {
            const size_t first = random.below(nodes.size());
            Node left = std::move(nodes[first]);
            nodes.erase(nodes.begin() + first);
            const size_t second = random.below(nodes.size());
            Node right = std::move(nodes[second]);
            nodes.erase(nodes.begin() + second);

            if (random.below(2))
                left.actual = roundTripFrequentValues(left.actual);
            if (random.below(2))
                right.actual = roundTripFrequentValues(right.actual);

            ASSERT_NO_FATAL_FAILURE(merge(left, right.actual, right.expected, right.truth, right.spilled));

            /// Merging a summary into itself gives the same as merging a copy of it.
            if (random.below(4) == 0)
            {
                const auto items = left.actual.getSortedItems();
                self_merges_with_purged_rows
                    += std::any_of(items.begin(), items.end(), [](const auto & item) { return item.purged_rows > 0; });
                const auto expected = left.expected;
                const auto truth = left.truth;
                const auto spilled = left.spilled;
                ASSERT_NO_FATAL_FAILURE(merge(left, left.actual, expected, truth, spilled));
            }
            nodes.push_back(std::move(left));
        }
        expectSameState(roundTripFrequentValues(nodes.front().actual), nodes.front().expected);
    }

    /// Values that were tracked from their first row, and values that a purge deleted and that entered again, also while
    /// counting, and summaries with purged rows that were merged into themselves.
    EXPECT_GT(coverage.tracked_from_first_row, 0u);
    EXPECT_GT(coverage.entered_again, 0u);
    EXPECT_GT(purged_while_counting, 0u);
    EXPECT_GT(self_merges_with_purged_rows, 0u);
}

TEST(Statistics, HistogramFrequentValuesMerge)
{
    /// Summaries built or read from a payload, with fewer or more values than fit, give the state and the spill of the
    /// reference, in both orders.
    for (UInt64 requested : {UInt64(1), UInt64(24), UInt64(768)})
    {
        SCOPED_TRACE(requested);
        const UInt64 capacity = HistogramFrequentValues::getCapacityFor(requested);
        for (size_t distinct : {capacity / 3, capacity / 2, capacity, 4 * capacity})
        {
            SCOPED_TRACE(distinct);
            auto make_values = [&](size_t seed)
            {
                std::vector<Float64> values;
                for (size_t i = 0; i < 4 * distinct + 10; ++i)
                    values.push_back(static_cast<Float64>((i * 7919 + seed) % distinct));
                return values;
            };
            auto build_summary = [&](const std::vector<Float64> & values, bool read)
            {
                HistogramFrequentValues summary(requested);
                HistogramFrequentValues::Spill spill;
                for (Float64 value : values)
                    summary.update(value, spill);
                summary.finalize(spill);
                return read ? roundTripFrequentValues(summary) : std::move(summary);
            };
            auto build_reference = [&](const std::vector<Float64> & values)
            {
                ReferenceFrequentValues reference(capacity);
                for (Float64 value : values)
                    reference.update(value);
                reference.finalize();
                reference.spilled.clear();
                return reference;
            };
            const auto left_values = make_values(1);
            const auto right_values = make_values(2);

            for (bool left_first : {true, false})
            {
                SCOPED_TRACE(left_first);
                const auto & first_values = left_first ? left_values : right_values;
                const auto & second_values = left_first ? right_values : left_values;
                ReferenceFrequentValues expected = build_reference(first_values);
                expected.merge(build_reference(second_values));

                for (bool first_read : {false, true})
                {
                    for (bool second_read : {false, true})
                    {
                        auto merged = build_summary(first_values, first_read);
                        const auto other = build_summary(second_values, second_read);
                        HistogramFrequentValues::Spill spill;
                        merged.merge(other, spill);
                        expectSameState(merged, expected);
                        ASSERT_EQ(aggregateSpill(spill), expected.spilled);
                    }
                }
            }

            /// A summary read from a payload returns its new counters once it is modified, also if the number of counters
            /// stays the same.
            auto read = build_summary(left_values, true);
            ReferenceFrequentValues updated = build_reference(left_values);
            std::vector<Float64> updates = {-1.0};
            if (const auto items = read.getSortedItems(); !items.empty())
                updates.insert(updates.begin(), items.back().value);
            HistogramFrequentValues::Spill spill;
            for (Float64 value : updates)
            {
                read.update(value, spill);
                updated.update(value);
                expectSameState(read, updated);
            }
            read.finalize(spill);
            updated.finalize();
            expectSameState(roundTripFrequentValues(read), updated);
        }
    }

    /// The scratch space of purges is allocated when the first purge starts, not for summaries that never purge.
    EXPECT_EQ(HistogramFrequentValues(768).allocatedBytes(), HistogramFrequentValues(1).allocatedBytes());
}

TEST(Statistics, HistogramExtremeValues)
{
    /// Means of merged centroids overflow beyond +-8.9e307. They are clamped into the bounds of the residual, the same way
    /// for the payload, for merges and for estimates, so a round trip does not change the payload or the estimates.
    const auto data_type = std::make_shared<DataTypeFloat64>();
    std::vector<Float64> values = {-std::numeric_limits<Float64>::max(), std::numeric_limits<Float64>::max()};
    for (Int64 i = 0; i < 5000; ++i)
        values.push_back(static_cast<Float64>(i % 1000) * 1e305 - 5e307);
    for (Int64 i = 0; i < 1000; ++i)
        values.push_back((i % 2 ? 1.0 : -1.0) * std::numeric_limits<Float64>::max() / static_cast<Float64>(i + 1));

    auto stats = createHistogramStats(data_type, 1);
    stats->build(makeFloat64Column(values));
    ASSERT_GT(getHistogram(stats).getResidualCount(), 0u);

    const std::vector<Float64> probes
        = {-std::numeric_limits<Float64>::max(), -1e308, -5e307, -1.0, 0.0, 1e300, 4e307, 1e308, std::numeric_limits<Float64>::max()};
    auto check_estimates = [&](const ColumnStatisticsPtr & checked, Float64 rows)
    {
        Float64 previous = 0;
        for (Float64 probe : probes)
        {
            const auto less = checked->estimateLess(Field(probe));
            const auto less_or_equal = checked->estimateLessOrEqual(Field(probe));
            ASSERT_TRUE(less && less_or_equal);
            EXPECT_TRUE(std::isfinite(*less) && std::isfinite(*less_or_equal)) << probe;
            EXPECT_GE(*less, previous) << probe;
            EXPECT_LE(*less, *less_or_equal) << probe;
            previous = *less;
        }
        EXPECT_DOUBLE_EQ(*checked->estimateLessOrEqual(Field(std::numeric_limits<Float64>::max())), rows);
        EXPECT_DOUBLE_EQ(*checked->estimateLess(Field(-std::numeric_limits<Float64>::max())), 0.0);
    };
    const Float64 rows = static_cast<Float64>(values.size());
    check_estimates(stats, rows);

    const String serialized = serializeStatistics(stats);
    auto restored = roundTrip(stats, data_type);
    check_estimates(restored, rows);
    EXPECT_EQ(serializeStatistics(restored), serialized);
    for (Float64 probe : probes)
    {
        EXPECT_EQ(restored->estimateLess(Field(probe)), stats->estimateLess(Field(probe))) << probe;
        EXPECT_EQ(restored->estimateEqual(Field(probe)), stats->estimateEqual(Field(probe))) << probe;
    }

    /// Merging gives the same result for the statistic that was built and for the one that was read.
    auto merged_built = createHistogramStats(data_type, 1);
    merged_built->merge(stats);
    merged_built->merge(stats);
    auto merged_read = createHistogramStats(data_type, 1);
    merged_read->merge(restored);
    merged_read->merge(restored);
    EXPECT_EQ(serializeStatistics(merged_built), serializeStatistics(merged_read));
    check_estimates(roundTrip(merged_read, data_type), 2 * rows);
}

TEST(Statistics, HistogramMergeAndRoundTrip)
{
    const auto data_type = std::make_shared<DataTypeInt32>();
    auto left = buildHistogramStats(data_type, 32, 5000, [](size_t i) { return Field(static_cast<Int64>(i)); });
    auto right = buildHistogramStats(data_type, 128, 5000, [](size_t i) { return Field(static_cast<Int64>(i + 5000)); });

    /// Different parameters are compatible. The merged statistic keeps the parameter of the accumulating statistic, in
    /// both directions.
    EXPECT_TRUE(left->structureEquals(*right));
    auto right_accumulator = right->cloneEmpty();
    right_accumulator->merge(right);
    right_accumulator->merge(left);
    EXPECT_EQ(getHistogram(right_accumulator).getMcvValues(), 128u);
    left->merge(right);
    EXPECT_EQ(getHistogram(left).getMcvValues(), 32u);
    auto midpoint = left->estimateLess(Field(Int64(5000)));
    ASSERT_TRUE(midpoint.has_value());
    EXPECT_NEAR(*midpoint, 5000.0, 1.0);
    EXPECT_DOUBLE_EQ(*left->estimateLess(Field(Int64(0))), 0.0);
    EXPECT_DOUBLE_EQ(*left->estimateLessOrEqual(Field(Int64(9999))), 10000.0);

    const String serialized = serializeStatistics(left);
    ReadBufferFromString rb(serialized);
    auto restored = ColumnStatistics::deserialize(rb, data_type);
    ASSERT_TRUE(restored != nullptr);
    EXPECT_TRUE(rb.eof());
    EXPECT_EQ(restored->getNumRows(), 10000u);
    EXPECT_EQ(getHistogram(restored).getMcvValues(), 32u);
    EXPECT_EQ(restored->getStats().at(StatisticsType::Histogram)->getNameForLogs(), "Histogram(32)");
    EXPECT_EQ(restored->estimateLess(Field(Int64(5000))), midpoint);

    /// Querying and repeated load/store cycles preserve the payload byte-for-byte.
    String previous_serialized = serializeStatistics(restored);
    EXPECT_EQ(previous_serialized, serialized);
    for (size_t round = 0; round < 3; ++round)
    {
        ReadBufferFromString repeated_rb(previous_serialized);
        restored = ColumnStatistics::deserialize(repeated_rb, data_type);
        ASSERT_TRUE(restored != nullptr);
        EXPECT_EQ(restored->estimateLess(Field(Int64(5000))), midpoint);
        EXPECT_EQ(serializeStatistics(restored), previous_serialized);
    }

    /// The description is re-created from the payload.
    auto empty_clone = restored->cloneEmpty();
    EXPECT_EQ(getHistogram(empty_clone).getMcvValues(), 32u);
    EXPECT_EQ(empty_clone->getNumRows(), 0u);
    EXPECT_EQ(empty_clone->getStats().at(StatisticsType::Histogram)->getNameForLogs(), "Histogram(32)");
}

/// `cloneEmpty` with the statistics of the table definition: the declared descriptions replace those of the types that
/// both have, while the types and the data type stay those of the cloned statistics.
TEST(Statistics, HistogramCloneEmptyWithDeclaredParameters)
{
    tryRegisterAggregateFunctions();
    const auto data_type = std::make_shared<DataTypeInt32>();

    const auto part = createHistogramStats(data_type, 1, {StatisticsType::Basic});
    const auto declared = makeStatisticsDescription(data_type, 768, {StatisticsType::TDigest});

    const auto own = part->cloneEmpty();
    EXPECT_EQ(getHistogram(own).getMcvValues(), 1u);

    const auto clone = part->cloneEmpty(&declared);
    EXPECT_EQ(getHistogram(clone).getMcvValues(), 768u);
    EXPECT_EQ(clone->getStats().size(), 2u);
    EXPECT_TRUE(clone->getStats().contains(StatisticsType::Basic));
    EXPECT_FALSE(clone->getStats().contains(StatisticsType::TDigest));
    EXPECT_EQ(clone->getDataType()->getName(), data_type->getName());
    EXPECT_TRUE(clone->structureEquals(*part));

    /// A definition without `histogram` keeps the parameter of the part.
    const auto declared_without_histogram = makeStatisticsDescription(data_type, std::nullopt, {StatisticsType::Basic});
    const auto clone_without_histogram = part->cloneEmpty(&declared_without_histogram);
    EXPECT_EQ(getHistogram(clone_without_histogram).getMcvValues(), 1u);
}

/// Merges build the statistics of a part from its rows instead of merging a smaller summary that has evicted rows.
TEST(Statistics, HistogramMergeLosesInformation)
{
    const auto data_type = std::make_shared<DataTypeInt32>();
    auto build = [&](UInt64 mcv_values, size_t distinct_values)
    { return buildHistogramStats(data_type, mcv_values, 1000, [&](size_t i) { return Field(static_cast<Int64>(i % distinct_values)); }); };

    /// `M` = 1 and `M` = 6 have a summary of 6 values, `M` = 100 one of 192.
    const auto small_lossy = build(1, 100);
    const auto small_exact = build(1, 6);
    ASSERT_GT(getHistogram(small_lossy).getMaximumError(), 0u);
    ASSERT_EQ(getHistogram(small_exact).getMaximumError(), 0u);

    const auto large = createHistogramStats(data_type, 100);
    EXPECT_TRUE(large->mergeLosesInformation(*small_lossy));
    EXPECT_FALSE(large->mergeLosesInformation(*small_exact));
    /// A summary of the same size, or a larger one, loses as much when it is built from the rows.
    EXPECT_FALSE(createHistogramStats(data_type, 6)->mergeLosesInformation(*small_lossy));
    EXPECT_FALSE(createHistogramStats(data_type, 1)->mergeLosesInformation(*build(100, 300)));
    /// Without `histogram`, nothing is lost.
    EXPECT_FALSE(createTestStats({StatisticsType::MinMax}, data_type)->mergeLosesInformation(*small_lossy));
}

/// A part built with `histogram(1)` before `MODIFY STATISTICS` comes first. The estimator accumulates the parts with the
/// declared `histogram(768)`, so it keeps the exact counters of the other part.
TEST(Statistics, HistogramEstimatorUsesDeclaredParameters)
{
    tryRegisterFunctions();
    const auto data_type = std::make_shared<DataTypeInt32>();
    const auto stale = buildHistogramStats(data_type, 1, 3000, [](size_t i) { return Field(static_cast<Int64>(i % 300)); });
    const auto exact
        = buildHistogramStats(data_type, 768, 100000, [](size_t i) { return Field(static_cast<Int64>(i % 2 == 0 ? 7 : i % 300)); });
    ASSERT_GT(getHistogram(stale).getMaximumError(), 0u);
    ASSERT_EQ(getHistogram(exact).getMaximumError(), 0u);

    const auto declared = makeStatisticsDescription(data_type, 768);

    auto make_estimator = [&](const ColumnStatisticsDescription * declared_statistics)
    {
        ConditionSelectivityEstimatorBuilder builder(getContext().context);
        builder.addStatistics("x", stale, declared_statistics);
        builder.incrementRowCount(3000);
        builder.addStatistics("x", exact, declared_statistics);
        builder.incrementRowCount(100000);
        return builder.getEstimator();
    };

    /// 80 rows of the stale part, and 50000 + 50000 * 4 / 150 rows of the other part.
    const Float64 actual = 80.0 + 50000.0 + 50000.0 * 4 / 150;
    NamesAndTypesList columns{{"x", data_type}};
    EXPECT_NEAR(static_cast<Float64>(estimateRowsFor(make_estimator(&declared), "x < 8", columns)), actual, 0.01 * actual);
    EXPECT_NEAR(static_cast<Float64>(estimateRowsFor(make_estimator(&declared), "x <= 7", columns)), actual, 0.01 * actual);
}

TEST(Statistics, HistogramMCVPartitionInvariant)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();
    CheckCoverage coverage;
    for (auto kind : {StreamKind::Uniform, StreamKind::Zipf, StreamKind::Mixed, StreamKind::FewValues})
    {
        for (UInt64 seed = 1; seed <= 3; ++seed)
        {
            SCOPED_TRACE(fmt::format("kind {}, seed {}", static_cast<int>(kind), seed));
            TestRandom random(seed * 1000 + static_cast<UInt64>(kind));
            const UInt64 mcv_values = seed == 1 ? 1 : (seed == 2 ? 16 : 100);
            const size_t rows = kind == StreamKind::Uniform && seed == 1 ? 300 : 20000 + 5000 * seed;
            const auto values = generateStream(kind, rows, seed);

            /// Random parts, each built in random blocks.
            struct Node
            {
                ColumnStatisticsPtr stats;
                std::vector<Float64> values;
            };
            std::vector<Node> nodes;
            size_t begin = 0;
            while (begin < values.size())
            {
                const size_t size = std::min(values.size() - begin, 1 + random.below(values.size() / 3));
                std::vector<Float64> part(values.begin() + begin, values.begin() + begin + size);
                auto stats = buildInRandomBlocks(part, mcv_values, random);
                checkHistogram(stats, part, &coverage);
                nodes.push_back({std::move(stats), std::move(part)});
                begin += size;
            }

            /// Random merge tree with random serialization round trips in between.
            while (nodes.size() > 1)
            {
                const size_t first = random.below(nodes.size());
                Node left = std::move(nodes[first]);
                nodes.erase(nodes.begin() + first);
                const size_t second = random.below(nodes.size());
                Node right = std::move(nodes[second]);
                nodes.erase(nodes.begin() + second);

                if (random.below(2))
                    left.stats = roundTrip(left.stats, data_type);
                if (random.below(2))
                    right.stats = roundTrip(right.stats, data_type);

                ColumnStatisticsPtr merged;
                if (random.below(2))
                {
                    merged = left.stats;
                    merged->merge(right.stats);
                }
                else
                {
                    /// Like `MergeTask`: an empty accumulator built from the metadata.
                    merged = createHistogramStats(data_type, mcv_values);
                    merged->merge(left.stats);
                    merged->merge(right.stats);
                }

                std::vector<Float64> merged_values = std::move(left.values);
                merged_values.insert(merged_values.end(), right.values.begin(), right.values.end());
                checkHistogram(merged, merged_values, &coverage);
                nodes.push_back({std::move(merged), std::move(merged_values)});
            }
            checkHistogram(roundTrip(nodes.front().stats, data_type), nodes.front().values, &coverage);
        }
    }

    /// Both regimes are exercised: nothing evicted (exact, with at least 24 counters for 20 values), and evictions into
    /// the residual, also with tracked values that are not certainly frequent, with purged rows, that are certainly
    /// frequent only with their purged rows, and that lost the median of every purge.
    EXPECT_GT(coverage.exact, 0u);
    EXPECT_GT(coverage.with_evictions, 0u);
    EXPECT_GT(coverage.not_certainly_frequent, 0u);
    EXPECT_GT(coverage.with_purged_rows, 0u);
    EXPECT_GT(coverage.certainly_frequent_by_purged_rows, 0u);
    EXPECT_GT(coverage.tracked_through_every_purge, 0u);
    EXPECT_GT(coverage.checks, 50u);
}

TEST(Statistics, HistogramBlockBoundaryIndependence)
{
    const auto values = generateStream(StreamKind::Mixed, 30000, 77);
    for (UInt64 mcv_values : {UInt64(1), UInt64(16), UInt64(768)})
    {
        SCOPED_TRACE(mcv_values);
        const auto data_type = std::make_shared<DataTypeFloat64>();
        auto single_block = createHistogramStats(data_type, mcv_values);
        single_block->build(makeFloat64Column(values));
        const String expected = serializeStatistics(single_block);

        for (UInt64 split_seed = 1; split_seed <= 3; ++split_seed)
        {
            TestRandom block_random(split_seed);
            auto split = buildInRandomBlocks(values, mcv_values, block_random);
            EXPECT_EQ(serializeStatistics(split), expected);
        }
    }
}

TEST(Statistics, HistogramMergeIsCanonical)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();
    std::vector<std::vector<Float64>> part_values;
    for (UInt64 part = 0; part < 4; ++part)
        part_values.push_back(generateStream(part % 2 ? StreamKind::Zipf : StreamKind::Mixed, 15000, part + 1));

    auto build_parts = [&]
    {
        std::vector<ColumnStatisticsPtr> parts;
        for (const auto & values : part_values)
        {
            auto stats = createHistogramStats(data_type, 48);
            stats->build(makeFloat64Column(values));
            parts.push_back(stats);
        }
        return parts;
    };
    auto merge_parts = [&](const std::vector<ColumnStatisticsPtr> & parts)
    {
        auto merged = createHistogramStats(data_type, 48);
        for (const auto & part : parts)
            merged->merge(part);
        return serializeStatistics(merged);
    };

    /// The same parts produce the same bytes, also when they are read from their payloads first, which keep the residual
    /// in its canonical form: merges do not depend on whether a statistic was just built or read from a part.
    const auto parts = build_parts();
    const String merged_bytes = merge_parts(parts);
    EXPECT_EQ(merge_parts(build_parts()), merged_bytes);
    std::vector<ColumnStatisticsPtr> read_parts;
    for (const auto & part : parts)
        read_parts.push_back(roundTrip(part, data_type));
    EXPECT_EQ(merge_parts(read_parts), merged_bytes);

    /// A query-time merge into the first part.
    auto accumulator = roundTrip(parts.front(), data_type);
    for (size_t i = 1; i < parts.size(); ++i)
        accumulator->merge(roundTrip(parts[i], data_type));
    auto built_accumulator = createHistogramStats(data_type, 48);
    built_accumulator->build(makeFloat64Column(part_values.front()));
    for (size_t i = 1; i < parts.size(); ++i)
        built_accumulator->merge(parts[i]);
    EXPECT_EQ(serializeStatistics(accumulator), serializeStatistics(built_accumulator));

    /// Queries do not change the persisted state.
    const String before = serializeStatistics(parts[1]);
    ASSERT_TRUE(parts[1]->estimateLess(Field(Float64(5000))).has_value());
    EXPECT_EQ(serializeStatistics(parts[1]), before);

    /// A merged part reads back to the same bytes.
    auto merged = createHistogramStats(data_type, 48);
    for (const auto & part : parts)
        merged->merge(part);
    EXPECT_EQ(serializeStatistics(roundTrip(merged, data_type)), merged_bytes);
}

TEST(Statistics, HistogramMergeIntoItself)
{
    /// Merging a statistic into itself gives the same bytes as merging a copy, whether it was just built or read from its
    /// payload.
    const auto data_type = std::make_shared<DataTypeFloat64>();
    const auto values = generateStream(StreamKind::Mixed, 20000, 5);
    std::vector<Float64> doubled_values = values;
    doubled_values.insert(doubled_values.end(), values.begin(), values.end());
    for (UInt64 mcv_values : {UInt64(1), UInt64(16), UInt64(768)})
    {
        SCOPED_TRACE(mcv_values);
        auto built = createHistogramStats(data_type, mcv_values);
        built->build(makeFloat64Column(values));
        ASSERT_GT(getHistogram(built).getResidualCount(), 0u);
        auto read = roundTrip(built, data_type);

        auto expected = roundTrip(built, data_type);
        expected->merge(roundTrip(built, data_type));
        const String expected_bytes = serializeStatistics(expected);

        built->merge(built);
        read->merge(read);
        EXPECT_EQ(serializeStatistics(built), expected_bytes);
        EXPECT_EQ(serializeStatistics(read), expected_bytes);
        checkHistogram(read, doubled_values);
    }
}

TEST(Statistics, HistogramRoundTripCanonical)
{
    auto check_type = [](const DataTypePtr & data_type)
    {
        SCOPED_TRACE(data_type->getName());
        auto values = generateStream(StreamKind::Mixed, 20000, 3);
        for (size_t i = 0; i < 300; ++i)
            values.push_back(i % 2 ? -0.0 : 0.0);

        MutableColumnPtr column = data_type->createColumn();
        size_t nulls = 0;
        for (size_t i = 0; i < values.size(); ++i)
        {
            if (data_type->isNullable() && i % 50 == 0)
            {
                column->insertDefault();
                ++nulls;
            }
            column->insert(Field(values[i]));
        }

        auto stats = createHistogramStats(data_type, 32);
        stats->build(std::move(column));
        EXPECT_EQ(getHistogram(stats).getNonNullCount(), values.size());
        EXPECT_EQ(stats->getNullCount(), nulls);

        /// -0.0 and +0.0 are one value.
        const BruteForce truth(values);
        const auto negative_zero = stats->estimateEqual(Field(-0.0));
        const auto positive_zero = stats->estimateEqual(Field(0.0));
        ASSERT_TRUE(negative_zero && positive_zero);
        EXPECT_DOUBLE_EQ(*negative_zero, *positive_zero);
        EXPECT_GE(*positive_zero, static_cast<Float64>(truth.count(0.0)) - static_cast<Float64>(getHistogram(stats).getMaximumError()));
        EXPECT_DOUBLE_EQ(*stats->estimateEqual(Field(std::numeric_limits<Float64>::infinity())), static_cast<Float64>(truth.positive_inf));
        EXPECT_DOUBLE_EQ(*stats->estimateEqual(Field(-std::numeric_limits<Float64>::infinity())), static_cast<Float64>(truth.negative_inf));
        for (const auto & item : getHistogram(stats).getFrequentValues())
            EXPECT_FALSE(std::signbit(item.value) && item.value == 0);

        String previous = serializeStatistics(stats);
        for (size_t cycle = 0; cycle < 3; ++cycle)
        {
            ReadBufferFromString rb(previous);
            auto restored = ColumnStatistics::deserialize(rb, data_type);
            ASSERT_TRUE(restored != nullptr);
            EXPECT_TRUE(rb.eof());
            EXPECT_EQ(getHistogram(restored).getFrequentValues().size(), getHistogram(stats).getFrequentValues().size());
            for (Float64 probe : {-400.0, -0.0, 0.0, 7919.0, 15838.0, 50000.0})
            {
                EXPECT_EQ(restored->estimateEqual(Field(probe)), stats->estimateEqual(Field(probe)));
                EXPECT_EQ(restored->estimateLess(Field(probe)), stats->estimateLess(Field(probe)));
                EXPECT_EQ(restored->estimateLessOrEqual(Field(probe)), stats->estimateLessOrEqual(Field(probe)));
            }
            const String current = serializeStatistics(restored);
            EXPECT_EQ(current, previous);
            previous = current;
        }
    };

    check_type(std::make_shared<DataTypeFloat64>());
    check_type(std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>()));
    check_type(std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeFloat64>()));
    check_type(std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>())));
}

namespace
{

/// A valid payload whose fields can be corrupted one at a time.
struct HistogramPayload
{
    UInt8 version = 1;
    UInt64 mcv_values = 4;
    UInt64 summary_size = 6;
    UInt64 non_null = 14;
    UInt64 nan = 1;
    UInt64 negative_inf = 1;
    UInt64 positive_inf = 1;
    UInt8 has_finite_values = 1;
    Float64 finite_min = 0;
    Float64 finite_max = 4;
    UInt64 maximum_error = 1;
    /// The frequent values (value, count, purged rows).
    std::vector<HistogramFrequentValues::Item> items = {{1.0, 5, 1}, {2.0, 3, 0}};
    std::optional<UInt64> residual_rows_override;
    Float64 residual_min = 0;
    Float64 residual_max = 4;
    /// The residual centroids (mean, count).
    std::vector<std::pair<Float64, UInt64>> centroids = {{0.0, 1}, {3.0, 1}, {4.0, 1}};
    std::optional<UInt64> centroid_count_override;

    UInt64 residualRows() const
    {
        if (residual_rows_override)
            return *residual_rows_override;
        UInt64 result = non_null - nan - negative_inf - positive_inf;
        for (const auto & item : items)
            result -= item.count;
        return result;
    }

    String serialize() const
    {
        String result;
        WriteBufferFromString buf(result);
        writeBinary(version, buf);
        writeVarUInt(mcv_values, buf);
        writeVarUInt(summary_size, buf);
        writeVarUInt(non_null, buf);
        writeVarUInt(nan, buf);
        writeVarUInt(negative_inf, buf);
        writeVarUInt(positive_inf, buf);
        writeBinary(has_finite_values, buf);
        if (has_finite_values)
        {
            writeBinaryLittleEndian(finite_min, buf);
            writeBinaryLittleEndian(finite_max, buf);
        }
        writeVarUInt(maximum_error, buf);
        writeVarUInt(items.size(), buf);
        for (const auto & item : items)
        {
            writeBinaryLittleEndian(item.value, buf);
            writeVarUInt(item.count, buf);
            writeVarUInt(item.purged_rows, buf);
        }
        const UInt64 residual_rows = residualRows();
        writeVarUInt(residual_rows, buf);
        if (residual_rows)
        {
            writeBinaryLittleEndian(residual_min, buf);
            writeBinaryLittleEndian(residual_max, buf);
        }
        writeVarUInt(centroid_count_override.value_or(centroids.size()), buf);
        for (const auto & [mean, count] : centroids)
        {
            writeBinaryLittleEndian(mean, buf);
            writeVarUInt(count, buf);
        }
        buf.finalize();
        return result;
    }
};

/// The `Float64` histogram read from `payload`, which must be read completely. Throws if the payload is invalid.
std::shared_ptr<StatisticsHistogram> deserializeHistogram(const HistogramPayload & payload)
{
    auto histogram = std::make_shared<StatisticsHistogram>(makeHistogramDescription(64), std::make_shared<DataTypeFloat64>());
    const String bytes = payload.serialize();
    ReadBufferFromString rb(bytes);
    histogram->deserialize(rb, StatisticsFileVersion::V4);
    if (!rb.eof())
        throw std::logic_error("payload was not consumed completely");
    return histogram;
}

/// The payload that `histogram` writes.
String serializeHistogram(StatisticsHistogram & histogram)
{
    WriteBufferFromOwnString out;
    histogram.serialize(out, StatisticsFileVersion::V4);
    out.finalize();
    return out.str();
}

}

TEST(Statistics, HistogramRejectsCorruptPayload)
{
    /// The base payload is valid, and it is canonical.
    {
        HistogramPayload payload;
        const auto histogram = deserializeHistogram(payload);
        EXPECT_FALSE(histogram->isUnusable());
        EXPECT_EQ(histogram->getMcvValues(), 4u);
        EXPECT_EQ(histogram->getResidualCount(), 3u);
        /// 1.0 is certainly frequent: its counter plus its purged rows.
        EXPECT_DOUBLE_EQ(*histogram->estimateEqual(Field(1.0)), 6.0);
        EXPECT_EQ(serializeHistogram(*histogram), payload.serialize());
    }

    const Float64 inf = std::numeric_limits<Float64>::infinity();
    const Float64 nan = std::numeric_limits<Float64>::quiet_NaN();
    const std::vector<std::pair<String, std::function<void(HistogramPayload &)>>> cases = {
        /// Parameters.
        {"no most common values", [](auto & p) { p.mcv_values = 0; }},
        {"too many most common values", [](auto & p) { p.mcv_values = 769; }},
        {"zero summary size", [](auto & p) { p.summary_size = 0; }},
        {"summary size below the most common values", [](auto & p) { p.summary_size = 3; }},
        {"summary size above the maximum", [](auto & p) { p.summary_size = 769; }},
        /// Counters.
        {"NaN count above non-null count", [](auto & p) { p.nan = 15; p.residual_rows_override = 0; }},
        {"-Inf count above remaining rows", [](auto & p) { p.negative_inf = 14; p.residual_rows_override = 0; }},
        {"+Inf count above remaining rows", [](auto & p) { p.positive_inf = 13; p.residual_rows_override = 0; }},
        {"finite rows above 2^53", [](auto & p) { p.non_null = std::numeric_limits<UInt64>::max(); p.nan = 0; p.residual_rows_override = 0; }},
        /// Finite flag and bounds.
        {"invalid finite flag", [](auto & p) { p.has_finite_values = 2; }},
        {"finite flag without finite rows",
         [](auto & p)
         {
             p.non_null = 3;
             p.items.clear();
             p.centroids.clear();
             p.maximum_error = 0;
         }},
        {"finite rows without finite flag", [](auto & p) { p.has_finite_values = 0; }},
        {"non-finite min", [&](auto & p) { p.finite_min = -inf; }},
        {"NaN max", [&](auto & p) { p.finite_max = nan; }},
        {"min above max", [](auto & p) { p.finite_min = 5; }},
        {"non-canonical zero bound", [](auto & p) { p.finite_min = -0.0; }},
        /// Frequent values.
        {"more items than the summary size",
         [](auto & p)
         {
             p.items = {{0.5, 1, 0}, {1.0, 1, 0}, {1.5, 1, 0}, {2.0, 1, 0}, {2.5, 1, 0}, {3.0, 1, 0}, {3.5, 2, 0}};
             p.centroids = {{0.0, 1}, {4.0, 1}};
             p.non_null = 13;
         }},
        {"more items than a summary size below the rounded most common values",
         [](auto & p)
         {
             p.mcv_values = 1;
             p.summary_size = 1;
         }},
        {"non-finite value", [&](auto & p) { p.items[0].value = inf; }},
        {"NaN value", [&](auto & p) { p.items[0].value = nan; }},
        {"non-canonical zero value",
         [](auto & p)
         {
             p.items = {{-0.0, 5, 0}, {2.0, 3, 0}};
             p.finite_min = -1;
             p.residual_min = -1;
             p.centroids = {{-1.0, 1}, {3.0, 1}, {4.0, 1}};
         }},
        {"duplicate values", [](auto & p) { p.items[1].value = 1.0; }},
        {"decreasing values", [](auto & p) { p.items = {{2.0, 3, 0}, {1.0, 5, 1}}; }},
        {"value below min", [](auto & p) { p.items[0].value = -1.0; }},
        {"value above max", [](auto & p) { p.items[1].value = 5.0; }},
        {"zero count", [](auto & p) { p.items[0].count = 0; }},
        {"counts above finite rows", [](auto & p) { p.items[0].count = 12; p.residual_rows_override = 0; }},
        {"overflowing counts",
         [](auto & p)
         {
             p.items = {{1.0, std::numeric_limits<UInt64>::max(), 0}, {2.0, 3, 0}};
             p.residual_rows_override = 0;
         }},
        /// Purged rows.
        {"purged rows above the maximum error", [](auto & p) { p.items[1].purged_rows = 2; }},
        {"overflowing purged rows", [](auto & p) { p.items[0].purged_rows = std::numeric_limits<UInt64>::max(); }},
        {"purged rows above the residual rows",
         [](auto & p)
         {
             p.maximum_error = 2;
             p.items[0].purged_rows = 2;
             p.items[1].purged_rows = 2;
         }},
        {"purged rows outside of the residual bounds",
         [](auto & p)
         {
             p.residual_min = 2.0;
             p.centroids = {{2.0, 1}, {3.0, 1}, {4.0, 1}};
         }},
        /// Maximum error.
        {"maximum error above residual rows", [](auto & p) { p.maximum_error = 4; }},
        {"zero maximum error with residual rows", [](auto & p) { p.maximum_error = 0; p.items[0].purged_rows = 0; }},
        {"maximum error without residual rows",
         [](auto & p)
         {
             p.items = {{0.0, 1, 0}, {1.0, 5, 0}, {2.0, 3, 0}, {3.0, 1, 0}, {4.0, 1, 0}};
             p.centroids.clear();
         }},
        /// Residual rows and bounds.
        {"residual rows below the rest", [](auto & p) { p.residual_rows_override = 2; }},
        {"residual rows above the rest", [](auto & p) { p.residual_rows_override = 4; }},
        {"residual min above max", [](auto & p) { p.residual_min = 4.5; }},
        {"residual min below finite min", [](auto & p) { p.residual_min = -1; }},
        {"residual max above finite max", [](auto & p) { p.residual_max = 5; }},
        {"non-finite residual max", [&](auto & p) { p.residual_max = inf; }},
        {"non-canonical zero residual min", [](auto & p) { p.residual_min = -0.0; p.centroids[0].first = 0.5; }},
        /// Residual centroids.
        {"no centroids for residual rows", [](auto & p) { p.centroids.clear(); }},
        {"more centroids than the t-digest keeps", [](auto & p) { p.centroid_count_override = 2049; }},
        {"more centroids than residual rows", [](auto & p) { p.centroids = {{0.0, 1}, {3.0, 1}, {3.5, 1}, {4.0, 1}}; }},
        {"centroid below residual min", [](auto & p) { p.residual_min = 0.5; }},
        {"centroid above residual max", [](auto & p) { p.residual_max = 3.5; }},
        {"NaN centroid", [&](auto & p) { p.centroids[1].first = nan; }},
        {"infinite centroid", [&](auto & p) { p.centroids[2].first = inf; }},
        {"non-canonical zero centroid", [](auto & p) { p.centroids[0].first = -0.0; p.residual_min = -0.0; }},
        {"decreasing centroids", [](auto & p) { p.centroids = {{0.0, 1}, {4.0, 1}, {3.0, 1}}; }},
        {"zero centroid count", [](auto & p) { p.centroids = {{0.0, 0}, {3.0, 2}, {4.0, 1}}; }},
        {"centroid rows below residual rows", [](auto & p) { p.centroids = {{0.0, 1}, {4.0, 1}}; }},
        {"centroid rows above residual rows", [](auto & p) { p.centroids = {{0.0, 1}, {3.0, 2}, {4.0, 1}}; }},
        {"overflowing centroid counts", [](auto & p) { p.centroids = {{0.0, 1}, {3.0, std::numeric_limits<UInt64>::max()}, {4.0, 1}}; }},
    };

    for (const auto & [name, corrupt] : cases)
    {
        SCOPED_TRACE(name);
        HistogramPayload payload;
        corrupt(payload);
        try
        {
            deserializeHistogram(payload);
            ADD_FAILURE() << "corrupt payload was accepted";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::ILLEGAL_STATISTICS) << e.message();
        }
    }

    /// Equal centroid means are valid.
    {
        HistogramPayload payload;
        payload.centroids = {{0.0, 1}, {3.0, 1}, {3.0, 1}};
        payload.residual_max = 3.0;
        payload.items = {{1.0, 5, 1}, {4.0, 3, 0}};
        EXPECT_EQ(deserializeHistogram(payload)->getMcvValues(), 4u);
    }

    /// Purged rows at a bound of the residual are valid, and a value without purged rows can be outside of the bounds.
    {
        HistogramPayload payload;
        payload.residual_min = 1.0;
        payload.centroids = {{1.0, 1}, {3.0, 1}, {4.0, 1}};
        EXPECT_EQ(deserializeHistogram(payload)->getMcvValues(), 4u);
        payload.residual_min = 2.0;
        payload.centroids = {{2.0, 1}, {3.0, 1}, {4.0, 1}};
        payload.items[0].purged_rows = 0;
        EXPECT_EQ(deserializeHistogram(payload)->getMcvValues(), 4u);
    }

    /// The stored summary size is used and kept, also if it is not `M` rounded up.
    for (UInt64 summary_size : {UInt64(2), UInt64(4), UInt64(7), UInt64(768)})
    {
        SCOPED_TRACE(summary_size);
        HistogramPayload payload;
        payload.mcv_values = std::min<UInt64>(summary_size, 4);
        payload.summary_size = summary_size;
        const auto histogram = deserializeHistogram(payload);
        EXPECT_EQ(histogram->getMcvValues(), payload.mcv_values);
        EXPECT_EQ(serializeHistogram(*histogram), payload.serialize());
    }

    /// Truncated payloads are rejected at every length.
    const String bytes = HistogramPayload{}.serialize();
    for (size_t size = 1; size < bytes.size(); ++size)
    {
        StatisticsHistogram histogram(makeHistogramDescription(64), std::make_shared<DataTypeFloat64>());
        ReadBufferFromString rb(std::string_view(bytes.data(), size));
        EXPECT_THROW(histogram.deserialize(rb, StatisticsFileVersion::V4), Exception) << size;
    }
}

/// The purged rows of a tracked value are taken from the centroids at exactly the value first, then from the nearest
/// centroids, but not from those at exactly another tracked value, whose rows are left for its estimated forgotten rows,
/// unless nothing else is left.
TEST(Statistics, HistogramPurgedRowsPlacement)
{
    HistogramPayload payload;
    payload.nan = 0;
    payload.negative_inf = 0;
    payload.positive_inf = 0;

    {
        /// 2 has 4 purged rows: the 2 at exactly 2, and 2 of the 6 around 0.5. The centroid at 3 is nearer, but it is left
        /// for the forgotten rows of the tracked value 3.
        payload.non_null = 28;
        payload.finite_min = 0.5;
        payload.residual_min = 0.5;
        payload.maximum_error = 5;
        payload.items = {{2.0, 10, 4}, {3.0, 1, 0}};
        payload.centroids = {{0.5, 6}, {2.0, 2}, {3.0, 3}, {4.0, 6}};
        const auto histogram = deserializeHistogram(payload);
        EXPECT_EQ(histogram->estimateEqual(Field(2.0)), 14.0);
        const auto three = histogram->estimateEqualWithBounds(Field(3.0));
        ASSERT_TRUE(three.bounds.has_value());
        EXPECT_DOUBLE_EQ(three.bounds->lower, 4.0);
        EXPECT_DOUBLE_EQ(three.bounds->upper, 6.0);
        EXPECT_DOUBLE_EQ(*histogram->estimateLessOrEqual(Field(4.0)), 28.0);
    }

    {
        /// Only the centroids at exactly the tracked values are left, so the second purged row of 2 is taken from those at
        /// exactly 3.
        payload.non_null = 10;
        payload.finite_min = 2;
        payload.finite_max = 3;
        payload.residual_min = 2;
        payload.residual_max = 3;
        payload.maximum_error = 2;
        payload.items = {{2.0, 5, 2}, {3.0, 1, 0}};
        payload.centroids = {{2.0, 1}, {3.0, 3}};
        const auto histogram = deserializeHistogram(payload);
        EXPECT_EQ(histogram->estimateEqual(Field(2.0)), 7.0);
        const auto three = histogram->estimateEqualWithBounds(Field(3.0));
        ASSERT_TRUE(three.bounds.has_value());
        EXPECT_DOUBLE_EQ(three.bounds->lower, 3.0);
        EXPECT_DOUBLE_EQ(three.bounds->upper, 3.0);
        EXPECT_DOUBLE_EQ(*histogram->estimateLessOrEqual(Field(3.0)), 10.0);
    }
}

TEST(Statistics, HistogramSkipsUnknownPayloadVersions)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();

    /// A single statistic reports that it is unusable after reading only its version byte.
    for (UInt8 version : {UInt8(0), UInt8(2), UInt8(3), UInt8(255)})
    {
        StatisticsHistogram histogram(makeHistogramDescription(64), data_type);
        String payload(1, static_cast<char>(version));
        payload += "rest of an unknown payload";
        ReadBufferFromString rb(payload);
        histogram.deserialize(rb, StatisticsFileVersion::V4);
        EXPECT_TRUE(histogram.isUnusable());
        EXPECT_EQ(rb.count(), 1u);
    }

    /// `ColumnStatistics::deserialize` drops it and keeps the other statistics of the column.
    auto stats = createHistogramStats(data_type, 64, {StatisticsType::Basic});
    stats->build(makeFloat64Column({1, 2, 3, 3}));
    for (auto version : {StatisticsFileVersion::V4, StatisticsFileVersion::V5})
    {
        WriteBufferFromOwnString out;
        stats->serialize(out, version);
        out.finalize();
        String serialized = out.str();

        /// V4 and V5 layout: version, type mask, type name, rows, then (size, payload) per statistic in type order.
        size_t offset = sizeof(UInt16) + sizeof(UInt64) + 1 + data_type->getName().size() + sizeof(UInt64);
        UInt64 basic_size = 0;
        std::memcpy(&basic_size, serialized.data() + offset, sizeof(basic_size));
        offset += sizeof(UInt64) + basic_size + sizeof(UInt64);
        ASSERT_EQ(static_cast<UInt8>(serialized[offset]), UInt8(1));
        serialized[offset] = 2;

        ReadBufferFromString rb(serialized);
        auto restored = ColumnStatistics::deserialize(rb, data_type);
        ASSERT_TRUE(restored != nullptr);
        EXPECT_TRUE(rb.eof());
        EXPECT_EQ(restored->getNumRows(), 4u);
        EXPECT_TRUE(restored->getStats().contains(StatisticsType::Basic));
        EXPECT_FALSE(restored->getStats().contains(StatisticsType::Histogram));
        EXPECT_FALSE(restored->structureEquals(*stats));
    }
}

/// `HistogramCumulativeCentroids` counts the rows less than a value like `QuantileTDigest::getCountLessThan`, and the rows
/// less than or equal to a value like the rows less than the next larger value. Both are monotone.
TEST(Statistics, HistogramCumulativeCentroidsMatchesTDigest)
{
    using Centroid = HistogramCumulativeCentroids::Centroid;
    TestRandom random(17);
    for (size_t round = 0; round < 100; ++round)
    {
        SCOPED_TRACE(round);
        /// Integer means with runs of equal means, and counts with many centroids of one row.
        std::vector<Centroid> centroids;
        Float64 mean = static_cast<Float64>(random.below(1000)) - 500;
        const size_t centroid_count = 1 + random.below(round % 10 == 0 ? 3 : 200);
        for (size_t i = 0; i < centroid_count; ++i)
        {
            if (i > 0 && random.below(4) != 0)
                mean += static_cast<Float64>(1 + random.below(100));
            centroids.emplace_back(mean, static_cast<Float64>(random.below(3) == 0 ? 1 : 1 + random.below(1000)));
        }

        QuantileTDigest<Float64, Float64, Float64> digest;
        digest.restoreCompressed(centroids);
        const HistogramCumulativeCentroids cumulative(centroids);
        Float64 total = 0;
        for (const auto & centroid : centroids)
            total += centroid.count;
        EXPECT_DOUBLE_EQ(cumulative.getTotalCount(), total);

        std::vector<Float64> probes = {centroids.front().mean - 1000, centroids.back().mean + 1000};
        for (const auto & centroid : centroids)
        {
            probes.push_back(centroid.mean);
            probes.push_back(centroid.mean - 0.5);
            probes.push_back(centroid.mean + 0.25);
        }
        std::sort(probes.begin(), probes.end());
        probes.erase(std::unique(probes.begin(), probes.end()), probes.end());

        Float64 previous_less_or_equal = 0;
        for (Float64 probe : probes)
        {
            SCOPED_TRACE(probe);
            const Float64 less = cumulative.getCountBelow(probe, false);
            const Float64 less_or_equal = cumulative.getCountBelow(probe, true);
            const Float64 next = std::nextafter(probe, std::numeric_limits<Float64>::infinity());
            EXPECT_NEAR(less, digest.getCountLessThan(probe), 1e-9 * total);
            EXPECT_NEAR(less_or_equal, digest.getCountLessThan(next), 1e-9 * total);
            EXPECT_LE(previous_less_or_equal, less);
            EXPECT_LE(less, less_or_equal);
            previous_less_or_equal = less_or_equal;
        }
        EXPECT_DOUBLE_EQ(cumulative.getCountBelow(centroids.front().mean, false), 0.0);
        EXPECT_DOUBLE_EQ(cumulative.getCountBelow(centroids.back().mean, true), total);
    }

    /// Nothing without centroids.
    const HistogramCumulativeCentroids empty;
    EXPECT_DOUBLE_EQ(empty.getCountBelow(0.0, false), 0.0);
    EXPECT_DOUBLE_EQ(empty.getCountBelow(0.0, true), 0.0);
}

/// The range estimates from the residual centroids of payloads with known centroids: a centroid of one row is at its mean,
/// the rows of a larger one are spread around its mean, half below and half above it, and the rows between the means are
/// interpolated. At a tracked value, `<=` and `<` differ by its counted rows.
TEST(Statistics, HistogramRangesFromResidualCentroids)
{
    auto less = [](const StatisticsHistogram & histogram, Float64 value) { return *histogram.estimateLess(Field(value)); };
    auto less_or_equal = [](const StatisticsHistogram & histogram, Float64 value) { return *histogram.estimateLessOrEqual(Field(value)); };

    {
        /// The residual rows are 0, 3 and 4. The purged row of the tracked value 1 is taken from the nearest centroid, the one
        /// at 0. 1 is counted with 6 rows, 2 with 3 rows, and one row is -Inf.
        const auto histogram = deserializeHistogram(HistogramPayload{});
        EXPECT_DOUBLE_EQ(less(*histogram, -1.0), 1.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 0.0), 1.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 0.0), 1.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 1.0), 1.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 1.0), 7.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 2.0), 7.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 2.0), 10.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 3.0), 10.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 3.0), 11.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 3.5), 11.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 4.0), 11.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 4.0), 12.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 5.0), 12.0);
    }

    {
        /// No residual row is at exactly the tracked value 2, and the rows at 1 and 3 are equally near, so its purged row is
        /// taken from the lower one.
        HistogramPayload payload;
        payload.non_null = 8;
        payload.nan = 0;
        payload.negative_inf = 0;
        payload.positive_inf = 0;
        payload.finite_min = 1;
        payload.finite_max = 5;
        payload.items = {{2.0, 5, 1}};
        payload.residual_min = 1;
        payload.residual_max = 5;
        payload.centroids = {{1.0, 1}, {3.0, 1}, {5.0, 1}};
        const auto histogram = deserializeHistogram(payload);
        EXPECT_DOUBLE_EQ(less(*histogram, 2.0), 0.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 2.0), 6.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 3.0), 6.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 3.0), 7.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 5.0), 8.0);
    }

    {
        /// 20 rows of the tracked value 10 and 17 residual rows in [0, 4]: one at 0, 4 around 1, 3 and 2 around 2, 6 around
        /// 3 and one at 4.
        HistogramPayload payload;
        payload.non_null = 37;
        payload.nan = 0;
        payload.negative_inf = 0;
        payload.positive_inf = 0;
        payload.finite_max = 10;
        payload.items = {{10.0, 20, 0}};
        payload.centroids = {{0.0, 1}, {1.0, 4}, {2.0, 3}, {2.0, 2}, {3.0, 6}, {4.0, 1}};
        const auto histogram = deserializeHistogram(payload);
        EXPECT_DOUBLE_EQ(less(*histogram, 0.0), 0.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 0.0), 1.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 0.5), 2.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 1.0), 3.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 1.0), 3.0);
        /// The lower half of the first centroid at 2 is below 2, and the upper half of the last one is above it.
        EXPECT_DOUBLE_EQ(less(*histogram, 2.0), 6.5);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 2.0), 9.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 2.5), 11.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 3.5), 14.5);
        EXPECT_DOUBLE_EQ(less(*histogram, 4.0), 16.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 4.0), 17.0);
        EXPECT_DOUBLE_EQ(less(*histogram, 10.0), 17.0);
        EXPECT_DOUBLE_EQ(less_or_equal(*histogram, 10.0), 37.0);
        EXPECT_DOUBLE_EQ(*histogram->estimateGreaterOrEqual(Field(2.0)), 37.0 - 6.5);
        EXPECT_DOUBLE_EQ(*histogram->estimateGreater(Field(2.0)), 37.0 - 9.0);
    }
}

/// The partition invariants and the bounds of the estimates for a large and a small summary merged from parts of skewed
/// data. How much more accurate the large summary is, is checked by `05991_statistics_histogram_most_common_values`.
TEST(Statistics, HistogramMCVSkewedAccuracy)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();
    const auto values = generateZipf(200000, 20000, 1.1, 42);

    auto build = [&](UInt64 mcv_values)
    {
        /// Several parts merged like `MergeTask` does.
        auto merged = createHistogramStats(data_type, mcv_values);
        for (size_t part = 0; part < 4; ++part)
        {
            auto part_stats = createHistogramStats(data_type, mcv_values);
            part_stats->build(makeFloat64Column(values, part * 50000, (part + 1) * 50000));
            merged->merge(roundTrip(part_stats, data_type));
        }
        return merged;
    };

    /// Every value with more rows than the maximum error is tracked, and its estimate is within the maximum error. The large
    /// summary tracks the most common values through every purge, so it estimates them exactly.
    CheckCoverage large_coverage;
    checkHistogram(build(256), values, &large_coverage);
    EXPECT_GE(large_coverage.tracked_through_every_purge, 12u);
    checkHistogram(build(1), values);
}

TEST(Statistics, HistogramConcurrentFirstAccess)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();
    const auto values = generateZipf(50000, 5000, 1.2, 8);
    auto stats = createHistogramStats(data_type, 128);
    stats->build(makeFloat64Column(values));
    stats = roundTrip(stats, data_type);
    const size_t allocated_bytes = stats->allocatedBytes();

    constexpr size_t thread_count = 16;
    std::barrier<> start(static_cast<std::ptrdiff_t>(thread_count));
    std::vector<std::thread> threads;
    std::vector<std::vector<std::optional<Float64>>> results(thread_count);
    std::vector<std::exception_ptr> errors(thread_count);
    for (size_t thread = 0; thread < thread_count; ++thread)
    {
        threads.emplace_back(
            [&, thread]
            {
                start.arrive_and_wait();
                try
                {
                    for (size_t iteration = 0; iteration < 20; ++iteration)
                    {
                        results[thread].clear();
                        for (Float64 probe : {0.0, 7919.0, 15838.0, 12345.0, 50000.0})
                        {
                            results[thread].push_back(stats->estimateEqual(Field(probe)));
                            results[thread].push_back(stats->estimateLess(Field(probe)));
                            results[thread].push_back(stats->estimateGreaterOrEqual(Field(probe)));
                        }
                        if (getHistogram(stats).getFrequentValues().empty())
                            throw std::logic_error("histogram is empty");
                        if (getHistogram(stats).getNonFrequentSummary().frequent_values == 0)
                            throw std::logic_error("no certainly frequent values");
                        if (stats->allocatedBytes() != allocated_bytes)
                            throw std::logic_error("allocated bytes changed");
                    }
                }
                catch (...)
                {
                    errors[thread] = std::current_exception();
                }
            });
    }
    for (auto & thread : threads)
        thread.join();

    for (size_t thread = 0; thread < thread_count; ++thread)
    {
        EXPECT_FALSE(errors[thread]);
        EXPECT_EQ(results[thread], results[0]);
    }
}

TEST(Statistics, HistogramAllocatedBytesDoNotChangeOnEstimation)
{
    const auto data_type = std::make_shared<DataTypeFloat64>();
    for (UInt64 kind = 0; kind < 3; ++kind)
    {
        SCOPED_TRACE(kind);
        const auto values = kind == 0 ? generateStream(StreamKind::Mixed, 30000, 1)
                                      : (kind == 1 ? generateZipf(30000, 20, 1.1, 2) : std::vector<Float64>{});
        auto built = createHistogramStats(data_type, 100);
        built->build(makeFloat64Column(values));
        auto read = roundTrip(built, data_type);

        /// The residual of the statistic that was just built is not compressed yet, so it can have more centroids than the
        /// model gets.
        for (const auto & stats : {built, read})
        {
            const size_t before = stats->allocatedBytes();
            EXPECT_GT(before, sizeof(StatisticsHistogram));
            for (Float64 probe : {-100.0, 0.0, 3.5, 7919.0, 1e9})
            {
                [[maybe_unused]] auto equal = stats->estimateEqual(Field(probe));
                [[maybe_unused]] auto less = stats->estimateLess(Field(probe));
            }
            [[maybe_unused]] auto summary = getHistogram(stats).getNonFrequentSummary();
            EXPECT_EQ(stats->allocatedBytes(), before);
        }
    }
}

TEST(Statistics, HistogramMCVEqualityFallback)
{
    tryRegisterAggregateFunctions();
    const auto data_type = std::make_shared<DataTypeFloat64>();

    /// Half of the rows are one heavy hitter, the rest are distinct.
    std::vector<Float64> values;
    for (size_t i = 0; i < 100000; ++i)
        values.push_back(i % 2 ? 0.0 : static_cast<Float64>(i));

    auto make_stats = [&](std::vector<StatisticsType> other_types, UInt64 mcv_values = 16)
    {
        auto stats = createHistogramStats(data_type, mcv_values, other_types);
        stats->build(makeFloat64Column(values));
        return stats;
    };
    /// The default estimate of `ConditionSelectivityEstimator` without statistics: 1% of the rows.
    const Float64 default_estimate = 0.01 * static_cast<Float64>(values.size());

    /// An untracked value inside the bounds of the residual.
    const Field untracked(Float64(31338));
    auto histogram_only = make_stats({});
    const auto & histogram = getHistogram(histogram_only);
    ASSERT_FALSE(histogram.estimateEqual(untracked).has_value());
    const auto summary = histogram.getNonFrequentSummary();
    EXPECT_GT(summary.maximum_error, 0u);
    EXPECT_EQ(summary.frequent_values, 1u);
    EXPECT_NEAR(summary.frequent_rows, 50000.0, static_cast<Float64>(summary.maximum_error));
    const auto bounds = histogram.estimateEqualWithBounds(untracked).bounds;
    ASSERT_TRUE(bounds.has_value());
    EXPECT_DOUBLE_EQ(bounds->lower, 0.0);
    EXPECT_DOUBLE_EQ(bounds->upper, static_cast<Float64>(summary.maximum_error));

    /// Without other statistics, the maximum error caps the default estimate.
    const auto histogram_only_estimate = histogram_only->estimateEqual(untracked);
    ASSERT_TRUE(histogram_only_estimate.has_value());
    EXPECT_DOUBLE_EQ(*histogram_only_estimate, std::min(default_estimate, bounds->upper));
    {
        /// A larger summary has a maximum error below the default estimate.
        auto large_summary = make_stats({}, 768);
        const auto & large_histogram = getHistogram(large_summary);
        ASSERT_FALSE(large_histogram.estimateEqual(untracked).has_value());
        const UInt64 large_maximum_error = large_histogram.getMaximumError();
        EXPECT_GT(large_maximum_error, 0u);
        EXPECT_LT(static_cast<Float64>(large_maximum_error), default_estimate);
        const auto estimate = large_summary->estimateEqual(untracked);
        ASSERT_TRUE(estimate.has_value());
        EXPECT_DOUBLE_EQ(*estimate, static_cast<Float64>(large_maximum_error));
    }

    /// A value that cannot be converted was not looked up, so the histogram does not bound it.
    const Field unconvertible(String("not a number"));
    const auto unconvertible_estimate = histogram.estimateEqualWithBounds(unconvertible);
    EXPECT_FALSE(unconvertible_estimate.rows.has_value());
    EXPECT_FALSE(unconvertible_estimate.bounds.has_value());
    EXPECT_FALSE(histogram_only->estimateEqual(unconvertible).has_value());

    /// The estimates for the heavy hitter and, with uniq, for untracked values are checked by
    /// `05991_statistics_histogram_most_common_values`.
    for (auto uniq_type : {StatisticsType::Uniq, StatisticsType::UniqV2})
    {
        auto with_uniq = make_stats({uniq_type});

        /// A value that cannot be converted is estimated by `uniq` alone.
        const auto unconvertible_with_uniq = with_uniq->estimateEqual(unconvertible);
        ASSERT_TRUE(unconvertible_with_uniq.has_value());
        EXPECT_DOUBLE_EQ(
            *unconvertible_with_uniq, static_cast<Float64>(values.size()) / static_cast<Float64>(with_uniq->estimateCardinality()));
    }

#if USE_DATASKETCHES
    /// Without uniq, the other statistics are used, capped at the maximum error.
    auto with_count_min = make_stats({StatisticsType::CountMinSketch});
    const auto count_min_estimate = with_count_min->estimateEqual(untracked);
    ASSERT_TRUE(count_min_estimate.has_value());
    EXPECT_LE(*count_min_estimate, static_cast<Float64>(getHistogram(with_count_min).getMaximumError()));
#endif
}

namespace
{

/// A column of `data_type` (a `String` or `FixedString` type, also in `Nullable` and `LowCardinality`) with
/// `values[begin, end)`, where `std::nullopt` is NULL.
ColumnPtr makeStringColumn(
    const DataTypePtr & data_type,
    const std::vector<std::optional<String>> & values,
    size_t begin = 0,
    size_t end = std::numeric_limits<size_t>::max())
{
    end = std::min(end, values.size());
    auto column = data_type->createColumn();
    for (size_t i = begin; i < end; ++i)
        column->insert(values[i] ? Field(*values[i]) : Field());
    return column;
}

/// The values of `generateZipf` as strings.
std::vector<std::optional<String>> generateZipfStrings(size_t rows, UInt64 ranks, Float64 s, UInt64 seed)
{
    std::vector<std::optional<String>> result;
    result.reserve(rows);
    for (Float64 value : generateZipf(rows, ranks, s, seed))
        result.emplace_back(fmt::format("value {}", static_cast<UInt64>(value)));
    return result;
}

const StatisticsStringHistogram & getStringHistogram(const ColumnStatisticsPtr & stats)
{
    return assert_cast<const StatisticsStringHistogram &>(*stats->getStats().at(StatisticsType::Histogram));
}

/// The payload of the histogram of `stats` alone, without the type of the column.
String serializeStringHistogram(const ColumnStatisticsPtr & stats)
{
    WriteBufferFromOwnString out;
    stats->getStats().at(StatisticsType::Histogram)->serialize(out, StatisticsFileVersion::V4);
    out.finalize();
    return out.str();
}

/// Checks the estimates of the histogram of `stats` for every value of `values` against its true count, and for the
/// `absent` values, which do not occur. Every certainly frequent value is answered with its guaranteed rows, which are at
/// most its true count and at least its true count minus the maximum error. The other values are bounded, and every value
/// with more rows than the maximum error is tracked. Returns the number of values that are answered exactly.
size_t checkStringHistogram(
    const ColumnStatisticsPtr & stats, const std::vector<std::optional<String>> & values, const std::vector<String> & absent)
{
    const auto & histogram = getStringHistogram(stats);
    const UInt64 maximum_error = histogram.getMaximumError();
    const auto items = histogram.getFrequentValues();
    std::set<UInt64> tracked;
    for (const auto & item : items)
        tracked.insert(item.value);
    /// The hash of the bytes that the column stores for `value`, with the zero padding of a `FixedString`.
    const auto value_type = removeLowCardinalityAndNullable(stats->getDataType());
    auto stored_hash = [&](const String & value)
    {
        auto column = value_type->createColumn();
        column->insert(Field(value));
        return StatisticsStringHistogram::hashValue(column->getDataAt(0));
    };

    std::map<String, UInt64> truth;
    UInt64 non_null = 0;
    for (const auto & value : values)
    {
        if (!value)
            continue;
        ++truth[*value];
        ++non_null;
    }
    EXPECT_EQ(histogram.getNonNullCount(), non_null);

    size_t exact = 0;
    for (const auto & [value, count] : truth)
    {
        SCOPED_TRACE(value);
        const auto estimate = histogram.estimateEqualWithBounds(Field(value));
        const auto true_count = static_cast<Float64>(count);
        if (estimate.rows)
        {
            EXPECT_FALSE(estimate.bounds.has_value());
            EXPECT_GT(*estimate.rows, static_cast<Float64>(maximum_error));
            EXPECT_LE(*estimate.rows, true_count);
            EXPECT_LE(true_count, *estimate.rows + static_cast<Float64>(maximum_error));
            exact += *estimate.rows == true_count;
        }
        else
        {
            EXPECT_TRUE(estimate.bounds.has_value());
            if (estimate.bounds)
            {
                EXPECT_LE(estimate.bounds->lower, true_count);
                EXPECT_LE(true_count, estimate.bounds->upper);
            }
        }
        if (count > maximum_error)
            EXPECT_TRUE(tracked.contains(stored_hash(value)));
    }

    for (const auto & value : absent)
    {
        SCOPED_TRACE(value);
        EXPECT_FALSE(truth.contains(value));
        const auto estimate = histogram.estimateEqualWithBounds(Field(value));
        if (maximum_error == 0)
        {
            EXPECT_EQ(estimate.rows, 0.0);
        }
        else
        {
            EXPECT_FALSE(estimate.rows.has_value());
            EXPECT_TRUE(estimate.bounds.has_value());
            if (estimate.bounds)
            {
                EXPECT_EQ(estimate.bounds->lower, 0.0);
                EXPECT_EQ(estimate.bounds->upper, static_cast<Float64>(maximum_error));
            }
        }
    }

    const auto summary = histogram.getNonFrequentSummary();
    UInt64 frequent_values = 0;
    UInt64 frequent_rows = 0;
    for (const auto & item : items)
    {
        if (item.count + item.purged_rows <= maximum_error)
            continue;
        ++frequent_values;
        frequent_rows += item.count + item.purged_rows;
    }
    EXPECT_EQ(summary.finite_rows, static_cast<Float64>(non_null));
    EXPECT_EQ(summary.maximum_error, maximum_error);
    EXPECT_EQ(summary.frequent_values, frequent_values);
    EXPECT_EQ(summary.frequent_rows, static_cast<Float64>(frequent_rows));
    return exact;
}

}

TEST(Statistics, StringHistogramTypesAndHash)
{
    for (const char * type_name :
         {"String",
          "FixedString(4)",
          "LowCardinality(String)",
          "LowCardinality(FixedString(4))",
          "Nullable(String)",
          "Nullable(FixedString(4))",
          "LowCardinality(Nullable(String))"})
    {
        SCOPED_TRACE(type_name);
        const auto data_type = DataTypeFactory::instance().get(type_name);
        EXPECT_TRUE(histogramStatisticsValidator(makeHistogramDescription(64), data_type));
        const auto stats = createHistogramStats(data_type, 64);
        EXPECT_NE(typeid_cast<const StatisticsStringHistogram *>(stats->getStats().at(StatisticsType::Histogram).get()), nullptr);
        EXPECT_EQ(getStringHistogram(stats).getMcvValues(), 64u);
        EXPECT_EQ(stats->getStats().at(StatisticsType::Histogram)->getNameForLogs(), "Histogram(64) of hashes");
        EXPECT_EQ(stats->getStats().at(StatisticsType::Histogram)->getDescriptionAST()->formatForErrorMessage(), "histogram(64)");
    }
    for (const char * type_name : {"UUID", "IPv6", "Array(String)"})
    {
        SCOPED_TRACE(type_name);
        EXPECT_FALSE(histogramStatisticsValidator(makeHistogramDescription(64), DataTypeFactory::instance().get(type_name)));
    }
    /// Numeric columns keep the numeric histogram.
    const auto numeric = createHistogramStats(std::make_shared<DataTypeInt32>(), 64);
    EXPECT_NE(typeid_cast<const StatisticsHistogram *>(numeric->getStats().at(StatisticsType::Histogram).get()), nullptr);

    /// The hash is persisted. It is the SQL function `xxh3` (the example of its documentation), and it must not change.
    EXPECT_EQ(StatisticsStringHistogram::hashValue("ClickHouse"), 18009318874338624809ULL);
    EXPECT_EQ(StatisticsStringHistogram::hashValue(""), 0x2D06800538D394C2ULL);
}

/// With at most as many distinct values as the summary size, nothing is evicted, and every estimate is exact.
TEST(Statistics, StringHistogramExactForFewValues)
{
    tryRegisterAggregateFunctions();
    for (const char * type_name :
         {"String", "FixedString(4)", "LowCardinality(String)", "Nullable(String)", "LowCardinality(Nullable(String))"})
    {
        SCOPED_TRACE(type_name);
        const auto data_type = DataTypeFactory::instance().get(type_name);
        const bool nullable = isNullableOrLowCardinalityNullable(data_type);

        /// 20 distinct values, `vNN` has NN + 1 rows per round, and 4 NULLs per round in a `Nullable` column.
        std::vector<std::optional<String>> values;
        for (size_t round = 0; round < 10; ++round)
        {
            for (size_t i = 0; i < 20; ++i)
            {
                for (size_t j = 0; j <= i; ++j)
                    values.emplace_back(fmt::format("v{:02}", i));
                if (nullable && i % 5 == 0)
                    values.emplace_back(std::nullopt);
            }
        }

        auto stats = createHistogramStats(data_type, 24, {StatisticsType::Basic});
        stats->build(makeStringColumn(data_type, values));
        for (const auto & current : {stats, roundTrip(stats, data_type)})
        {
            EXPECT_EQ(getStringHistogram(current).getMaximumError(), 0u);
            /// `v0` and the empty string do not occur. A `FixedString(4)` pads the values and the constants with zero bytes.
            EXPECT_EQ(checkStringHistogram(current, values, {"v20", "v0", ""}), 20u);
            EXPECT_EQ(current->estimateEqual(Field(String("v07"))), 80.0);
            EXPECT_EQ(current->estimateEqual(Field(String("v20"))), 0.0);
            EXPECT_EQ(current->getNonNullRowCount(), nullable ? values.size() - 40 : values.size());
        }
    }
}

/// Several parts with skewed values, merged like the estimator does. Every value with more rows than the maximum error is
/// tracked, and the most common values are tracked through every purge, so they are estimated exactly.
TEST(Statistics, StringHistogramSkewedAccuracy)
{
    const auto data_type = std::make_shared<DataTypeString>();
    const auto values = generateZipfStrings(200000, 20000, 1.1, 42);
    auto build = [&](UInt64 mcv_values)
    {
        auto merged = createHistogramStats(data_type, mcv_values);
        for (size_t part = 0; part < 4; ++part)
        {
            auto part_stats = createHistogramStats(data_type, mcv_values);
            part_stats->build(makeStringColumn(data_type, values, part * 50000, (part + 1) * 50000));
            merged->merge(roundTrip(part_stats, data_type));
        }
        return merged;
    };

    const std::vector<String> absent = {"absent", "value 100003", ""};
    const auto large = build(256);
    EXPECT_GT(getStringHistogram(large).getMaximumError(), 0u);
    EXPECT_GE(checkStringHistogram(large, values, absent), 12u);
    checkStringHistogram(build(1), values, absent);
}

/// The rows are counted in their order, so the payload does not depend on the blocks. NULLs are not counted, and the values
/// of a `LowCardinality` column are hashed like those of a `String` column.
TEST(Statistics, StringHistogramBlockBoundaryIndependence)
{
    const auto values = generateZipfStrings(30000, 100000, 1.05, 77);
    std::vector<std::optional<String>> values_with_nulls;
    for (size_t i = 0; i < values.size(); ++i)
    {
        values_with_nulls.push_back(values[i]);
        if (i % 3 == 0)
            values_with_nulls.emplace_back(std::nullopt);
    }

    for (UInt64 mcv_values : {UInt64(1), UInt64(16), UInt64(768)})
    {
        SCOPED_TRACE(mcv_values);
        auto payload = [&](const char * type_name, const std::vector<std::optional<String>> & rows, std::optional<UInt64> split_seed)
        {
            const auto data_type = DataTypeFactory::instance().get(type_name);
            auto stats = createHistogramStats(data_type, mcv_values);
            std::optional<TestRandom> block_random;
            if (split_seed)
                block_random.emplace(*split_seed);
            size_t begin = 0;
            while (begin < rows.size())
            {
                const size_t size = block_random ? 1 + block_random->below(block_random->below(2) ? 7 : 5000) : rows.size();
                stats->build(makeStringColumn(data_type, rows, begin, begin + size));
                begin += size;
            }
            return serializeStringHistogram(stats);
        };

        const String expected = payload("String", values, std::nullopt);
        for (UInt64 split_seed = 1; split_seed <= 3; ++split_seed)
        {
            SCOPED_TRACE(split_seed);
            EXPECT_EQ(payload("String", values, split_seed), expected);
            EXPECT_EQ(payload("LowCardinality(String)", values, split_seed), expected);
            EXPECT_EQ(payload("Nullable(String)", values_with_nulls, split_seed), expected);
            EXPECT_EQ(payload("LowCardinality(Nullable(String))", values_with_nulls, split_seed), expected);
        }
        EXPECT_EQ(payload("LowCardinality(String)", values, std::nullopt), expected);
    }
}

TEST(Statistics, StringHistogramMergeAndRoundTrip)
{
    const auto data_type = std::make_shared<DataTypeString>();
    const auto values = generateZipfStrings(40000, 5000, 1.2, 5);
    auto left = createHistogramStats(data_type, 32);
    left->build(makeStringColumn(data_type, values, 0, 20000));
    auto right = createHistogramStats(data_type, 128);
    right->build(makeStringColumn(data_type, values, 20000, 40000));

    /// Different parameters are compatible, and the merged statistic keeps the parameter of the accumulating statistic.
    EXPECT_TRUE(left->structureEquals(*right));
    auto merged_built = left->cloneEmpty();
    merged_built->merge(left);
    merged_built->merge(right);
    EXPECT_EQ(getStringHistogram(merged_built).getMcvValues(), 32u);
    EXPECT_EQ(getStringHistogram(merged_built).getNonNullCount(), 40000u);
    checkStringHistogram(merged_built, values, {"absent"});

    /// Statistics that were just built and statistics read from a payload merge the same.
    auto merged_read = roundTrip(left, data_type)->cloneEmpty();
    merged_read->merge(roundTrip(left, data_type));
    merged_read->merge(roundTrip(right, data_type));
    EXPECT_EQ(serializeStatistics(merged_read), serializeStatistics(merged_built));

    /// Estimates and repeated load/store cycles preserve the payload byte-for-byte.
    const String serialized = serializeStatistics(merged_built);
    auto restored = roundTrip(merged_built, data_type);
    for (size_t round = 0; round < 3; ++round)
    {
        [[maybe_unused]] auto estimate = restored->estimateEqual(Field(String("value 0")));
        EXPECT_EQ(serializeStatistics(restored), serialized);
        restored = roundTrip(restored, data_type);
    }
    EXPECT_EQ(getStringHistogram(restored).getMcvValues(), 32u);

    /// Merging a statistic into itself doubles every counter.
    auto self = roundTrip(left, data_type);
    const auto before = getStringHistogram(self).getFrequentValues();
    const UInt64 maximum_error_before = getStringHistogram(self).getMaximumError();
    self->merge(self);
    const auto after = getStringHistogram(self).getFrequentValues();
    ASSERT_EQ(after.size(), before.size());
    for (size_t i = 0; i < before.size(); ++i)
    {
        EXPECT_EQ(after[i].value, before[i].value);
        EXPECT_EQ(after[i].count, 2 * before[i].count);
        EXPECT_EQ(after[i].purged_rows, 2 * before[i].purged_rows);
    }
    EXPECT_EQ(getStringHistogram(self).getMaximumError(), 2 * maximum_error_before);
    EXPECT_EQ(getStringHistogram(self).getNonNullCount(), 40000u);

    /// Merges build the statistic of a part from its rows instead of merging a smaller summary that has evicted rows, and the
    /// estimator accumulates the parts with the declared parameter.
    std::vector<std::optional<String>> hundred_values;
    for (size_t i = 0; i < 1000; ++i)
        hundred_values.emplace_back(fmt::format("{}", i % 100));
    auto small_lossy = createHistogramStats(data_type, 1);
    small_lossy->build(makeStringColumn(data_type, hundred_values));
    ASSERT_GT(getStringHistogram(small_lossy).getMaximumError(), 0u);
    EXPECT_TRUE(createHistogramStats(data_type, 100)->mergeLosesInformation(*small_lossy));
    EXPECT_FALSE(createHistogramStats(data_type, 6)->mergeLosesInformation(*small_lossy));
    const auto declared = makeStatisticsDescription(data_type, 768);
    EXPECT_EQ(getStringHistogram(small_lossy->cloneEmpty(&declared)).getMcvValues(), 768u);
}

/// A `FixedString(N)` stores N bytes, with zero padding. A constant is padded the same way, a longer one is no value of the
/// column.
TEST(Statistics, StringHistogramFixedString)
{
    const auto data_type = std::make_shared<DataTypeFixedString>(4);
    const std::vector<std::optional<String>> values = {String("ab"), String("ab"), String("abcd"), String("ab\0\0", 4)};
    auto stats = createHistogramStats(data_type, 64);
    stats->build(makeStringColumn(data_type, values));
    const auto & histogram = getStringHistogram(stats);
    EXPECT_EQ(histogram.estimateEqual(Field(String("ab"))), 3.0);
    EXPECT_EQ(histogram.estimateEqual(Field(String("ab\0\0", 4))), 3.0);
    EXPECT_EQ(histogram.estimateEqual(Field(String("abcd"))), 1.0);
    EXPECT_EQ(histogram.estimateEqual(Field(String("abc"))), 0.0);
    const auto longer = histogram.estimateEqualWithBounds(Field(String("abcde")));
    EXPECT_FALSE(longer.rows.has_value());
    EXPECT_FALSE(longer.bounds.has_value());
}

namespace
{

/// A valid payload of `StatisticsStringHistogram` whose fields can be corrupted one at a time.
struct StringHistogramPayload
{
    UInt8 version = 1;
    UInt64 mcv_values = 4;
    UInt64 summary_size = 6;
    UInt64 non_null = 10;
    UInt64 maximum_error = 1;
    /// The tracked hashes (hash, count, purged rows).
    std::vector<HistogramFrequentHashes::Item> items = {{3, 5, 1}, {7, 3, 0}};

    String serialize() const
    {
        String result;
        WriteBufferFromString buf(result);
        writeBinary(version, buf);
        writeVarUInt(mcv_values, buf);
        writeVarUInt(summary_size, buf);
        writeVarUInt(non_null, buf);
        writeVarUInt(maximum_error, buf);
        writeVarUInt(items.size(), buf);
        for (const auto & item : items)
        {
            writeBinaryLittleEndian(item.value, buf);
            writeVarUInt(item.count, buf);
            writeVarUInt(item.purged_rows, buf);
        }
        buf.finalize();
        return result;
    }
};

/// The histogram of a `String` column read from `bytes`, which must be read completely. Throws if the payload is invalid.
std::shared_ptr<StatisticsStringHistogram> deserializeStringHistogram(const String & bytes)
{
    auto histogram = std::make_shared<StatisticsStringHistogram>(makeHistogramDescription(64), std::make_shared<DataTypeString>());
    ReadBufferFromString rb(bytes);
    histogram->deserialize(rb, StatisticsFileVersion::V4);
    if (!rb.eof())
        throw std::logic_error("payload was not consumed completely");
    return histogram;
}

}

TEST(Statistics, StringHistogramRejectsCorruptPayload)
{
    {
        /// The base payload is valid: 8 rows are counted, and 2 were evicted.
        const auto histogram = deserializeStringHistogram(StringHistogramPayload{}.serialize());
        EXPECT_FALSE(histogram->isUnusable());
        EXPECT_EQ(histogram->getMcvValues(), 4u);
        EXPECT_EQ(histogram->getNonNullCount(), 10u);
        EXPECT_EQ(histogram->getMaximumError(), 1u);
        const auto items = histogram->getFrequentValues();
        ASSERT_EQ(items.size(), 2u);
        EXPECT_EQ(items[0].value, 3u);
        EXPECT_EQ(items[1].purged_rows, 0u);
        /// Writing it again gives the same bytes.
        WriteBufferFromOwnString out;
        histogram->serialize(out, StatisticsFileVersion::V4);
        out.finalize();
        EXPECT_EQ(out.str(), StringHistogramPayload{}.serialize());
    }

    auto expect_rejected = [](const std::function<void(StringHistogramPayload &)> & corrupt, const char * what)
    {
        SCOPED_TRACE(what);
        StringHistogramPayload payload;
        corrupt(payload);
        try
        {
            [[maybe_unused]] auto histogram = deserializeStringHistogram(payload.serialize());
            ADD_FAILURE() << "the payload was accepted";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::ILLEGAL_STATISTICS) << e.message();
        }
    };
    expect_rejected([](auto & payload) { payload.mcv_values = 0; }, "M = 0");
    expect_rejected([](auto & payload) { payload.mcv_values = 769; payload.summary_size = 769; }, "M = 769");
    expect_rejected([](auto & payload) { payload.summary_size = 3; }, "summary smaller than M");
    expect_rejected([](auto & payload) { payload.summary_size = 769; }, "summary too large");
    expect_rejected([](auto & payload) { payload.mcv_values = 1; payload.summary_size = 1; }, "more values than the summary size");
    expect_rejected([](auto & payload) { payload.items = {{7, 5, 1}, {3, 3, 0}}; }, "hashes not increasing");
    expect_rejected([](auto & payload) { payload.items = {{3, 5, 1}, {3, 3, 0}}; }, "duplicate hashes");
    expect_rejected([](auto & payload) { payload.items[1].count = 0; }, "zero count");
    expect_rejected([](auto & payload) { payload.non_null = 7; }, "more counted rows than rows");
    expect_rejected([](auto & payload) { payload.maximum_error = 0; }, "evicted rows without a maximum error");
    expect_rejected([](auto & payload) { payload.maximum_error = 3; }, "maximum error above the evicted rows");
    expect_rejected([](auto & payload) { payload.non_null = 8; }, "maximum error without evicted rows");
    expect_rejected([](auto & payload) { payload.items[0].purged_rows = 2; }, "purged rows above the maximum error");

    /// A truncated payload is rejected.
    const String valid = StringHistogramPayload{}.serialize();
    for (size_t size = 0; size < valid.size(); ++size)
        EXPECT_ANY_THROW(deserializeStringHistogram(valid.substr(0, size))) << size;

    /// A payload of an unknown version is skipped after its version byte, and `ColumnStatistics::deserialize` drops it.
    StringHistogramPayload unknown;
    unknown.version = 2;
    {
        StatisticsStringHistogram histogram(makeHistogramDescription(64), std::make_shared<DataTypeString>());
        const String bytes = unknown.serialize();
        ReadBufferFromString rb(bytes);
        histogram.deserialize(rb, StatisticsFileVersion::V4);
        EXPECT_TRUE(histogram.isUnusable());
        EXPECT_EQ(rb.count(), 1u);
    }
    const auto data_type = std::make_shared<DataTypeString>();
    auto stats = createHistogramStats(data_type, 64, {StatisticsType::Basic});
    stats->build(makeStringColumn(data_type, {String("a"), String("b"), String("b")}));
    String serialized = serializeStatistics(stats);
    /// Version, type mask, type name, rows, then (size, payload) per statistic in type order.
    size_t offset = sizeof(UInt16) + sizeof(UInt64) + 1 + data_type->getName().size() + sizeof(UInt64);
    UInt64 basic_size = 0;
    std::memcpy(&basic_size, serialized.data() + offset, sizeof(basic_size));
    offset += sizeof(UInt64) + basic_size + sizeof(UInt64);
    ASSERT_EQ(static_cast<UInt8>(serialized[offset]), UInt8(1));
    serialized[offset] = 2;
    ReadBufferFromString rb(serialized);
    auto restored = ColumnStatistics::deserialize(rb, data_type);
    ASSERT_TRUE(restored != nullptr);
    EXPECT_TRUE(rb.eof());
    EXPECT_TRUE(restored->getStats().contains(StatisticsType::Basic));
    EXPECT_FALSE(restored->getStats().contains(StatisticsType::Histogram));
}

/// A value that is not certainly frequent is estimated by the other statistics within the bounds of the histogram.
TEST(Statistics, StringHistogramEqualityFallback)
{
    tryRegisterAggregateFunctions();
    tryRegisterFunctions();
    const auto data_type = std::make_shared<DataTypeString>();

    /// Half of the rows are one heavy hitter, the rest are distinct.
    std::vector<std::optional<String>> values;
    for (size_t i = 0; i < 100000; ++i)
        values.emplace_back(i % 2 ? String("heavy") : fmt::format("distinct {}", i));
    auto make_stats = [&](std::vector<StatisticsType> other_types)
    {
        auto stats = createHistogramStats(data_type, 16, other_types);
        stats->build(makeStringColumn(data_type, values));
        return stats;
    };

    const Field heavy(String("heavy"));
    const Field untracked(String("distinct 31338"));
    auto histogram_only = make_stats({});
    const auto & histogram = getStringHistogram(histogram_only);
    const UInt64 maximum_error = histogram.getMaximumError();
    EXPECT_GT(maximum_error, 0u);
    EXPECT_EQ(histogram.estimateEqual(heavy), 50000.0);
    EXPECT_FALSE(histogram.estimateEqual(untracked).has_value());
    EXPECT_EQ(histogram.getNonFrequentSummary().frequent_values, 1u);
    /// Without other statistics, the maximum error caps the default estimate of 1% of the rows.
    EXPECT_EQ(histogram_only->estimateEqual(untracked), std::min(1000.0, static_cast<Float64>(maximum_error)));

    /// With uniq, the rows that are not the heavy hitter are spread over the other distinct values.
    for (auto uniq_type : {StatisticsType::Uniq, StatisticsType::UniqV2})
    {
        auto with_uniq = make_stats({uniq_type});
        const auto estimate = with_uniq->estimateEqual(untracked);
        ASSERT_TRUE(estimate.has_value());
        const auto remaining_values = static_cast<Float64>(with_uniq->estimateCardinality() - 1);
        EXPECT_DOUBLE_EQ(*estimate, std::clamp(50000.0 / remaining_values, 0.0, static_cast<Float64>(maximum_error)));
        EXPECT_NEAR(*estimate, 1.0, 0.1);
        EXPECT_EQ(with_uniq->estimateEqual(heavy), 50000.0);

        /// The estimator: `=` and `!=` of the heavy hitter.
        ConditionSelectivityEstimatorBuilder builder(getContext().context);
        builder.addStatistics("s", with_uniq);
        builder.incrementRowCount(values.size());
        const auto estimator = builder.getEstimator();
        NamesAndTypesList columns{{"s", data_type}};
        EXPECT_EQ(estimateRowsFor(estimator, "s = 'heavy'", columns), 50000u);
        EXPECT_EQ(estimateRowsFor(estimator, "s != 'heavy'", columns), 50000u);
        EXPECT_LE(estimateRowsFor(estimator, "s = 'distinct 31338'", columns), 2u);
    }

#if USE_DATASKETCHES
    /// `countmin` never underestimates, so it is capped at the maximum error.
    auto with_count_min = make_stats({StatisticsType::CountMinSketch, StatisticsType::UniqV2});
    const auto count_min_estimate = with_count_min->estimateEqual(untracked);
    ASSERT_TRUE(count_min_estimate.has_value());
    EXPECT_GE(*count_min_estimate, 1.0);
    EXPECT_LE(*count_min_estimate, static_cast<Float64>(maximum_error));
    EXPECT_EQ(with_count_min->estimateEqual(heavy), 50000.0);
#endif
}

TEST(Statistics, StringHistogramAllocatedBytesDoNotChangeOnEstimation)
{
    const auto data_type = std::make_shared<DataTypeString>();
    const auto values = generateZipfStrings(30000, 20000, 1.05, 3);
    auto built = createHistogramStats(data_type, 100);
    built->build(makeStringColumn(data_type, values));
    /// The summary that was just built has more counters than its size, so it is estimated from a finalized copy.
    ASSERT_GT(getStringHistogram(built).getFrequentValues().size(), 0u);
    auto read = roundTrip(built, data_type);
    for (const auto & stats : {built, read})
    {
        const size_t before = stats->allocatedBytes();
        EXPECT_GT(before, sizeof(StatisticsStringHistogram));
        for (const char * probe : {"value 0", "absent", "value 7919"})
            [[maybe_unused]] auto estimate = stats->estimateEqual(Field(String(probe)));
        [[maybe_unused]] auto summary = getStringHistogram(stats).getNonFrequentSummary();
        EXPECT_EQ(stats->allocatedBytes(), before);
    }
}
