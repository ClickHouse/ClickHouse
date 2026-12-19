#include <gtest/gtest.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <AggregateFunctions/TimeSeries/ITimeSeriesRateToGridStreaming.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/AlignedBuffer.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <base/scope_guard.h>

#include <bit>
#include <cmath>
#include <csignal>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

constexpr UInt64 SNAN_BELOW_STALE_BITS = 0x7ff0000000000001ULL;
constexpr UInt64 QNAN_BITS = 0x7ff8000000000000ULL;
constexpr ITimeSeriesRateToGridStreaming::Limits test_limits{4096, 4096};

template <typename F>
void expectLogicalError(F && fn)
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Exception::handleErrorCode aborts instead of unwinding for LOGICAL_ERROR.
    /// The unit test logger may not write the fatal message to stderr.
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(fn(), ::testing::KilledBySignal(SIGABRT), "");
#else
    try
    {
        fn();
        FAIL() << "Expected LOGICAL_ERROR";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR);
    }
#endif
}

AggregateFunctionPtr makeExtrapolatedFunction(
    const String & name,
    const DataTypePtr & timestamp_type,
    const DataTypePtr & value_type,
    const Array & parameters)
{
    tryRegisterAggregateFunctions();
    AggregateFunctionProperties properties;
    DataTypes args{make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{timestamp_type, value_type}))};
    return AggregateFunctionFactory::instance().get(name, NullsAction::EMPTY, args, parameters, properties);
}

template <typename TimestampType, typename ValueType>
struct RawSample
{
    TimestampType timestamp;
    ValueType value;
};

template <typename TimestampType, typename ValueType>
std::pair<ColumnPtr, ColumnPtr> makeFlatColumns(const std::vector<RawSample<TimestampType, ValueType>> & samples, UInt32 ts_scale = 0)
{
    MutableColumnPtr ts_col;
    if constexpr (std::is_same_v<TimestampType, DateTime64>)
        ts_col = ColumnDecimal<DateTime64>::create(0, ts_scale);
    else
        ts_col = ColumnVector<TimestampType>::create();

    auto val_col = ColumnVector<ValueType>::create();
    auto & ts_data = typeid_cast<ColumnVectorOrDecimal<TimestampType> &>(*ts_col).getData();
    auto & val_data = val_col->getData();
    ts_data.reserve(samples.size());
    val_data.reserve(samples.size());

    for (const auto & sample : samples)
    {
        ts_data.push_back(sample.timestamp);
        val_data.push_back(sample.value);
    }

    return {std::move(ts_col), std::move(val_col)};
}

template <typename TimestampType, typename ValueType>
ColumnPtr makeSamplesArrayColumn(
    const std::vector<std::vector<RawSample<TimestampType, ValueType>>> & rows,
    bool filter_stale_markers,
    UInt32 ts_scale = 0)
{
    MutableColumnPtr ts_col;
    if constexpr (std::is_same_v<TimestampType, DateTime64>)
        ts_col = ColumnDecimal<DateTime64>::create(0, ts_scale);
    else
        ts_col = ColumnVector<TimestampType>::create();

    auto val_col = ColumnVector<ValueType>::create();
    auto offsets = ColumnArray::ColumnOffsets::create();

    auto & ts_data = typeid_cast<ColumnVectorOrDecimal<TimestampType> &>(*ts_col).getData();
    auto & val_data = val_col->getData();
    auto & offsets_data = offsets->getData();

    for (const auto & row : rows)
    {
        for (const auto & sample : row)
        {
            if constexpr (std::is_same_v<ValueType, Float64>)
            {
                if (filter_stale_markers && isPrometheusStaleMarker(sample.value))
                    continue;
            }
            ts_data.push_back(sample.timestamp);
            val_data.push_back(sample.value);
        }
        offsets_data.push_back(ts_data.size());
    }

    Columns tuple_cols{std::move(ts_col), std::move(val_col)};
    auto tuple_col = ColumnTuple::create(std::move(tuple_cols));
    return ColumnArray::create(std::move(tuple_col), std::move(offsets));
}

template <typename TimestampType, typename ValueType>
ColumnPtr evaluateMaterialized(
    const AggregateFunctionPtr & function,
    const std::vector<std::vector<RawSample<TimestampType, ValueType>>> & rows,
    bool filter_stale_markers,
    UInt32 ts_scale = 0)
{
    auto samples_col = makeSamplesArrayColumn(rows, filter_stale_markers, ts_scale);
    AlignedBuffer place(function->sizeOfData(), function->alignOfData());
    function->create(place.data());
    try
    {
        const IColumn * args[] = {samples_col.get()};
        for (size_t row = 0; row < samples_col->size(); ++row)
            function->add(place.data(), args, row, nullptr);

        auto result = function->getResultType()->createColumn();
        function->insertResultInto(place.data(), *result, nullptr);
        function->destroy(place.data());
        return result;
    }
    catch (...)
    {
        function->destroy(place.data());
        throw;
    }
}

using GridValues = std::vector<std::optional<Float64>>;

GridValues extractGridRow(const IColumn & result_col, size_t row = 0)
{
    const auto & arr = typeid_cast<const ColumnArray &>(result_col);
    const auto & offsets = arr.getOffsets();
    const size_t begin = row == 0 ? 0 : offsets[row - 1];
    const size_t end = offsets[row];

    const auto & nullable = typeid_cast<const ColumnNullable &>(arr.getData());
    const auto & values = typeid_cast<const ColumnFloat64 &>(nullable.getNestedColumn()).getData();

    GridValues out;
    out.reserve(end - begin);
    for (size_t i = begin; i < end; ++i)
    {
        if (nullable.isNullAt(i))
            out.push_back(std::nullopt);
        else
            out.push_back(values[i]);
    }
    return out;
}

void expectGridBitIdentical(const GridValues & actual, const GridValues & expected)
{
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i)
    {
        ASSERT_EQ(actual[i].has_value(), expected[i].has_value()) << "Nullness mismatch at grid index " << i;
        if (!actual[i].has_value())
            continue;

        EXPECT_EQ(std::bit_cast<UInt64>(*actual[i]), std::bit_cast<UInt64>(*expected[i]))
            << "Bit mismatch at grid index " << i << ": actual=" << *actual[i] << ", expected=" << *expected[i];
    }
}

template <typename TimestampType, typename ValueType>
GridValues evaluateStreamingByExternalBuckets(
    const AggregateFunctionPtr & function,
    const std::vector<std::vector<std::vector<RawSample<TimestampType, ValueType>>>> & external_buckets,
    bool filter_stale_markers,
    UInt32 ts_scale = 0)
{
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(function.get());
    EXPECT_NE(streaming, nullptr);
    auto state = streaming->createStreamingState(test_limits);

    for (const auto & bucket_chunks : external_buckets)
    {
        for (const auto & chunk : bucket_chunks)
        {
            auto [ts_col, val_col] = makeFlatColumns(chunk, ts_scale);
            streaming->addRawSamples(*state, *ts_col, *val_col, 0, chunk.size(), filter_stale_markers);
        }
        streaming->finishExternalBucket(*state);
    }

    auto result = function->getResultType()->createColumn();
    streaming->insertStreamingResultInto(*state, *result);
    return extractGridRow(*result);
}

auto makeCancellingGroup(size_t & checks_left)
{
    auto group = std::make_shared<ThreadGroup>(getContext().context, 0);
    group->setQueryCancellationPredicates(
        [&] { return checks_left == 0; },
        [&]
        {
            if (!checks_left)
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Cancel streaming aggregation");
            --checks_left;
        });
    return group;
}

void expectCancellation(size_t checks_left, auto && operation)
{
    auto group = makeCancellingGroup(checks_left);
    ThreadGroupSwitcher switcher(group, ThreadName::UNKNOWN, /*allow_existing_group=*/true);
    try
    {
        operation();
        ADD_FAILURE() << "Streaming operation ignored cancellation";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::QUERY_WAS_CANCELLED);
    }
}

}

TEST(TimeSeriesRateToGridStreaming, ExactParityAcrossExtrapolatedFunctionsAndTypes)
{
    const std::vector<String> function_names{"timeSeriesRateToGrid", "timeSeriesIncreaseToGrid", "timeSeriesDeltaToGrid"};

    /// 1. DateTime64(3) + Float64 with counter resets across external buckets inside the same grid bucket and across grid buckets.
    for (const auto & fn_name : function_names)
    {
        auto fn = makeExtrapolatedFunction(
            fn_name,
            make_intrusive<DataTypeDateTime64>(3),
            make_intrusive<DataTypeFloat64>(),
            Array{UInt64{100}, UInt64{220}, UInt64{30}, UInt64{60}});

        using S = RawSample<DateTime64, Float64>;
        /// External bucket 1: [40s, 100s), split across two unmerged part rows with an overlapping duplicate timestamp.
        std::vector<S> eb1_part1{{45000, 10.0}, {60000, 25.0}, {75000, 12.0}};
        std::vector<S> eb1_part2{{60000, 30.0}, {90000, 40.0}};
        /// External bucket 2: [100s, 160s), split across two chunks.
        std::vector<S> eb2_chunk1{{105000, 5.0}, {120000, 15.0}};
        std::vector<S> eb2_chunk2{{135000, 20.0}, {150000, 2.0}};
        /// External bucket 3: [160s, 220s), sparse tail + out-of-range trailing sample.
        std::vector<S> eb3_chunk1{{195000, 10.0}, {210000, 35.0}, {250000, 99.0}};

        const auto actual = evaluateStreamingByExternalBuckets<DateTime64, Float64>(
            fn, {{eb1_part1, eb1_part2}, {eb2_chunk1, eb2_chunk2}, {eb3_chunk1}}, /*filter_stale_markers=*/true, /*ts_scale=*/3);
        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(
            fn, {eb1_part1, eb1_part2, eb2_chunk1, eb2_chunk2, eb3_chunk1}, /*filter_stale_markers=*/true, /*ts_scale=*/3));
        expectGridBitIdentical(actual, expected);
    }

    /// 2. DateTime (UInt32) + Float64
    for (const auto & fn_name : function_names)
    {
        auto fn = makeExtrapolatedFunction(
            fn_name,
            make_intrusive<DataTypeDateTime>(),
            make_intrusive<DataTypeFloat64>(),
            Array{UInt64{100}, UInt64{190}, UInt64{30}, UInt64{60}});

        using S = RawSample<UInt32, Float64>;
        std::vector<S> eb1{{50, 1.5}, {70, 4.5}, {95, 2.0}};
        std::vector<S> eb2{{110, 6.0}, {140, 10.0}, {180, 15.0}};

        const auto actual = evaluateStreamingByExternalBuckets<UInt32, Float64>(fn, {{eb1}, {eb2}}, true);
        const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {eb1, eb2}, true));
        expectGridBitIdentical(actual, expected);
    }

    /// 3. DateTime64(9) + Float64 near present-day epoch (~1.7e18 ns)
    {
        constexpr Int64 base_sec = 1790000000;
        constexpr Int64 ns = 1000000000LL;
        auto fn = makeExtrapolatedFunction(
            "timeSeriesRateToGrid",
            make_intrusive<DataTypeDateTime64>(9),
            make_intrusive<DataTypeFloat64>(),
            Array{UInt64{base_sec + 60}, UInt64{base_sec + 180}, UInt64{60}, UInt64{60}});

        using S = RawSample<DateTime64, Float64>;
        std::vector<S> eb1{{(base_sec + 10) * ns, 100.0}, {(base_sec + 40) * ns, 130.0}};
        std::vector<S> eb2{{(base_sec + 75) * ns, 165.0}, {(base_sec + 115) * ns, 20.0}, {(base_sec + 170) * ns, 80.0}};

        const auto actual = evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{eb1}, {eb2}}, true, 9);
        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {eb1, eb2}, true, 9));
        expectGridBitIdentical(actual, expected);
    }

    /// 4. DateTime64(3) + Float32
    {
        auto fn = makeExtrapolatedFunction(
            "timeSeriesRateToGrid",
            make_intrusive<DataTypeDateTime64>(3),
            make_intrusive<DataTypeFloat32>(),
            Array{UInt64{100}, UInt64{160}, UInt64{30}, UInt64{60}});

        using S = RawSample<DateTime64, Float32>;
        std::vector<S> eb1_p1{{50000, 1.0f}, {80000, 4.0f}};
        std::vector<S> eb1_p2{{80000, 7.0f}, {95000, 9.0f}};
        std::vector<S> eb2{{115000, 3.0f}, {150000, 11.0f}};

        const auto actual = evaluateStreamingByExternalBuckets<DateTime64, Float32>(fn, {{eb1_p1, eb1_p2}, {eb2}}, true, 3);
        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float32>(fn, {eb1_p1, eb1_p2, eb2}, true, 3));
        expectGridBitIdentical(actual, expected);
    }
}

TEST(TimeSeriesRateToGridStreaming, TwoUnmergedPartsFilterStaleMarkersBeforeDuplicateCollapse)
{
    /// Regression test for normalization order:
    /// SQL removes Prometheus stale markers (`0x7ff0000000000002`) from each read bucket BEFORE
    /// `AggregateFunctionTimeseriesSamples` collapses duplicate timestamps across unmerged parts.
    /// `compareFloats` orders NaNs by bit pattern, so `0x7ff0000000000002` beats `0x7ff0000000000001`.
    /// Filtering stale markers first keeps `0x7ff0000000000001`, so the window has 2 samples and emits
    /// `NaN` (non-NULL), rather than choosing the stale marker, dropping it, and emitting `NULL`.
    const Float64 snan_below_stale = std::bit_cast<Float64>(SNAN_BELOW_STALE_BITS);
    const Float64 stale_marker = std::bit_cast<Float64>(PROMETHEUS_STALE_MARKER_BITS);
    const Float64 qnan = std::bit_cast<Float64>(QNAN_BITS);

    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime64>(3),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{20}, UInt64{20}, UInt64{10}, UInt64{20}});

    using S = RawSample<DateTime64, Float64>;

    /// Case 1: sNaN (0x7ff0000000000001) vs stale marker (0x7ff0000000000002) at the same timestamp, both part orders.
    {
        std::vector<S> part_snan{{10000, 1.0}, {20000, snan_below_stale}};
        std::vector<S> part_stale{{20000, stale_marker}};

        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part_snan, part_stale}, true, 3));
        ASSERT_EQ(expected.size(), 1u);
        ASSERT_TRUE(expected[0].has_value());
        ASSERT_TRUE(std::isnan(*expected[0]));

        const auto actual_snan_first = evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part_snan, part_stale}}, true, 3);
        const auto actual_stale_first = evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part_stale, part_snan}}, true, 3);
        expectGridBitIdentical(actual_snan_first, expected);
        expectGridBitIdentical(actual_stale_first, expected);
    }

    /// Case 2: stale marker + finite value at same timestamp (both orders) -> finite value wins.
    {
        std::vector<S> part_finite{{10000, 1.0}, {20000, 5.0}};
        std::vector<S> part_stale{{20000, stale_marker}};

        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part_finite, part_stale}, true, 3));
        ASSERT_TRUE(expected[0].has_value());
        ASSERT_FALSE(std::isnan(*expected[0]));

        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part_finite, part_stale}}, true, 3), expected);
        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part_stale, part_finite}}, true, 3), expected);
    }

    /// Case 3: stale marker + qNaN at same timestamp (both orders) -> qNaN survives.
    {
        std::vector<S> part_qnan{{10000, 1.0}, {20000, qnan}};
        std::vector<S> part_stale{{20000, stale_marker}};

        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part_qnan, part_stale}, true, 3));
        ASSERT_TRUE(expected[0].has_value());
        ASSERT_TRUE(std::isnan(*expected[0]));

        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part_qnan, part_stale}}, true, 3), expected);
        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part_stale, part_qnan}}, true, 3), expected);
    }

    /// Case 4: stale marker alone at timestamp 20 -> dropped, leaving only 1 sample -> NULL.
    {
        std::vector<S> part1{{10000, 1.0}, {20000, stale_marker}};
        std::vector<S> part2{{20000, stale_marker}};

        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part1, part2}, true, 3));
        ASSERT_EQ(expected.size(), 1u);
        ASSERT_FALSE(expected[0].has_value());

        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part1, part2}}, true, 3), expected);
    }

    /// Case 5: two finite duplicates and -0.0 vs +0.0 across unmerged parts -> floatSampleWinner matches SQL in both orders.
    {
        std::vector<S> part1{{10000, -0.0}, {20000, 10.0}};
        std::vector<S> part2{{10000, 0.0}, {20000, 25.0}};

        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part1, part2}, true, 3));
        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part1, part2}}, true, 3), expected);
        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part2, part1}}, true, 3), expected);
    }

    /// Case 6: `filter_stale_markers = false` retains stale markers identically to unfiltered `timeSeriesRateToGrid`.
    {
        std::vector<S> part1{{10000, 1.0}, {20000, stale_marker}};
        const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part1}, /*filter_stale_markers=*/false, 3));
        ASSERT_TRUE(expected[0].has_value());
        ASSERT_TRUE(std::isnan(*expected[0]));

        const auto actual = evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part1}}, /*filter_stale_markers=*/false, 3);
        expectGridBitIdentical(actual, expected);
    }

    /// Case 7: of two ordinary NaNs the larger payload wins, independent of part order.
    {
        const Float64 winner = std::bit_cast<Float64>(QNAN_BITS | 42);
        std::vector<S> part1{{10000, 1.0}, {20000, std::bit_cast<Float64>(QNAN_BITS | 17)}};
        std::vector<S> part2{{20000, winner}};
        const GridValues expected{winner};
        expectGridBitIdentical(extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {part1, part2}, true, 3)), expected);
        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part1, part2}}, true, 3), expected);
        expectGridBitIdentical(evaluateStreamingByExternalBuckets<DateTime64, Float64>(fn, {{part2, part1}}, true, 3), expected);
    }
}

TEST(TimeSeriesRateToGridStreaming, StaleMarkersMidChunkAndSubrangeSlices)
{
    const Float64 stale_marker = std::bit_cast<Float64>(PROMETHEUS_STALE_MARKER_BITS);
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime64>(3),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{60}, UInt64{120}, UInt64{30}, UInt64{60}});

    using S = RawSample<DateTime64, Float64>;
    /// Prefix and suffix rows outside `[row_begin, row_end)` must be ignored.
    std::vector<S> full_chunk{
        {5000, 999.0},
        {10000, 1.0},
        {20000, stale_marker},
        {30000, 4.0},
        {40000, stale_marker},
        {50000, stale_marker},
        {55000, 9.0},
        {80000, 15.0},
        {110000, 21.0},
        {115000, 9999.0},
    };
    std::vector<S> all_stale_chunk{{65000, stale_marker}, {70000, stale_marker}};

    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    auto state = streaming->createStreamingState(test_limits);

    auto [ts_col, val_col] = makeFlatColumns(full_chunk, 3);
    auto [stale_ts, stale_val] = makeFlatColumns(all_stale_chunk, 3);

    /// Feed `[1, 7)` (bucket 1), empty range `[3, 3)`, all-stale chunk, then finish bucket 1; then `[7, 9)` (bucket 2).
    streaming->addRawSamples(*state, *ts_col, *val_col, 1, 7, /*filter_stale_markers=*/true);
    streaming->addRawSamples(*state, *ts_col, *val_col, 3, 3, /*filter_stale_markers=*/true);
    streaming->addRawSamples(*state, *stale_ts, *stale_val, 0, all_stale_chunk.size(), /*filter_stale_markers=*/true);
    streaming->finishExternalBucket(*state);

    streaming->addRawSamples(*state, *ts_col, *val_col, 7, 9, /*filter_stale_markers=*/true);
    streaming->finishExternalBucket(*state);

    auto actual_col = fn->getResultType()->createColumn();
    streaming->insertStreamingResultInto(*state, *actual_col);

    std::vector<S> sliced(full_chunk.begin() + 1, full_chunk.begin() + 9);
    const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(fn, {sliced, all_stale_chunk}, true, 3));
    expectGridBitIdentical(extractGridRow(*actual_col), expected);
}

TEST(TimeSeriesRateToGridStreaming, OverlappingChunksAcrossExternalBucketLayouts)
{
    /// Split at 600 as in `TimeSeries` versions 13 and 14. Both layouts must retain
    /// the same point on the boundary, including when it continues a grid bucket.
    using S = RawSample<UInt32, Float64>;
    std::vector<S> samples;
    for (UInt32 t = 1; t <= 900; ++t)
        samples.push_back({t, static_cast<Float64>(t % 101)});
    const std::vector<S> overlap{{16, 2000.0}, {300, 1000.0}, {301, 900.0}};

    for (const auto & name : {"timeSeriesRateToGrid", "timeSeriesIncreaseToGrid", "timeSeriesDeltaToGrid"})
    {
        auto fn = makeExtrapolatedFunction(
            name, make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
            Array{UInt64{600}, UInt64{1200}, UInt64{300}, UInt64{600}});
        const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {samples, overlap}, true));
        const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
        ASSERT_NE(streaming, nullptr);
        for (size_t split : {599u, 600u})
        {
            SCOPED_TRACE(::testing::Message() << name << ", split=" << split);
            auto state = streaming->createStreamingState({samples.size() + overlap.size(), 3});
            auto [ts, values] = makeFlatColumns(samples);
            auto [other_ts, other_values] = makeFlatColumns(overlap);
            /// Multiple sorted chunks in the same grid bucket, then an overlapping part.
            streaming->addRawSamples(*state, *ts, *values, 0, 256, true);
            streaming->addRawSamples(*state, *ts, *values, 256, split, true);
            streaming->addRawSamples(*state, *other_ts, *other_values, 0, overlap.size(), true);
            streaming->finishExternalBucket(*state);
            streaming->addRawSamples(*state, *ts, *values, split, samples.size(), true);
            streaming->finishExternalBucket(*state);
            auto result = fn->getResultType()->createColumn();
            streaming->insertStreamingResultInto(*state, *result);
            expectGridBitIdentical(extractGridRow(*result), expected);
        }
    }
}

TEST(TimeSeriesRateToGridStreaming, GapsAndStaleOnlyBucketsDoNotConsumeTheBucketBudget)
{
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{100}, UInt64{300}, UInt64{100}, UInt64{10}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    const std::vector<RawSample<UInt32, Float64>> samples{
        {90, 99.0}, {91, 1.0}, {100, 2.0}, {101, 99.0}, {190, 99.0},
        {200, std::bit_cast<Float64>(PROMETHEUS_STALE_MARKER_BITS)}, {290, 99.0}, {291, 3.0}, {300, 4.0}};
    auto [ts, values] = makeFlatColumns(samples);
    const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {samples}, true));
    ASSERT_EQ(expected.size(), 3u);
    ASSERT_TRUE(expected[0] && !expected[1] && expected[2]);

    /// Both the exact bucket classifier and the raw acceptance classifier must skip
    /// the gaps between windows and the open left endpoints.
    for (size_t limit : {size_t{2}, samples.size()})
    {
        auto state = streaming->createStreamingState({samples.size(), limit});
        streaming->addRawSamples(*state, *ts, *values, 0, samples.size(), true);
        streaming->finishExternalBucket(*state);
        auto out = fn->getResultType()->createColumn();
        streaming->insertStreamingResultInto(*state, *out);
        expectGridBitIdentical(extractGridRow(*out), expected);
    }
}

TEST(TimeSeriesRateToGridStreaming, DenseAndSparseStateReuse)
{
    /// A densely populated grid, then empty and sparse series with no leakage across resets.
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{100}, UInt64{100 + 63 * 10}, UInt64{10}, UInt64{30}});

    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    auto state = streaming->createStreamingState(test_limits);

    using S = RawSample<UInt32, Float64>;

    /// Series 1: dense across all 64 grid steps, including bucket index 0.
    std::vector<S> dense_samples;
    for (UInt32 t = 70; t <= 730; t += 5)
        dense_samples.push_back({t, static_cast<Float64>((t - 70) % 50)});

    {
        auto [ts_col, val_col] = makeFlatColumns(dense_samples);
        streaming->addRawSamples(*state, *ts_col, *val_col, 0, dense_samples.size(), true);
        streaming->finishExternalBucket(*state);

        auto actual_col = fn->getResultType()->createColumn();
        streaming->insertStreamingResultInto(*state, *actual_col);
        const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {dense_samples}, true));
        expectGridBitIdentical(extractGridRow(*actual_col), expected);
    }

    /// Series 2: empty after reset -> must be all NULLs (no leftover bucket 0 from Series 1).
    streaming->resetStreamingState(*state);
    {
        auto actual_col = fn->getResultType()->createColumn();
        streaming->insertStreamingResultInto(*state, *actual_col);
        const auto actual = extractGridRow(*actual_col);
        ASSERT_EQ(actual.size(), 64u);
        for (const auto & v : actual)
            EXPECT_FALSE(v.has_value());
    }

    /// Series 3: sparse.
    streaming->resetStreamingState(*state);
    {
        std::vector<S> sparse_eb1{{400, 10.0}, {410, 25.0}};
        std::vector<S> sparse_eb2{{600, 5.0}, {615, 35.0}};
        auto [ts1, val1] = makeFlatColumns(sparse_eb1);
        auto [ts2, val2] = makeFlatColumns(sparse_eb2);
        streaming->addRawSamples(*state, *ts1, *val1, 0, sparse_eb1.size(), true);
        streaming->finishExternalBucket(*state);
        streaming->addRawSamples(*state, *ts2, *val2, 0, sparse_eb2.size(), true);
        streaming->finishExternalBucket(*state);

        auto actual_col = fn->getResultType()->createColumn();
        streaming->insertStreamingResultInto(*state, *actual_col);
        const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {sparse_eb1, sparse_eb2}, true));
        expectGridBitIdentical(extractGridRow(*actual_col), expected);
    }
}

TEST(TimeSeriesRateToGridStreaming, PerSeriesLimitsBeforeFilteringAndCompaction)
{
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{100}, UInt64{150}, UInt64{50}, UInt64{50}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);

    /// Out-of-window, stale and duplicate samples all cost input, but only one internal
    /// bucket is populated by the first five samples, even across two external buckets.
    const std::vector<RawSample<UInt32, Float64>> samples{
        {1, 1.0}, {55, std::bit_cast<Float64>(PROMETHEUS_STALE_MARKER_BITS)}, {60, 1.0}, {60, 2.0}, {80, 4.0}, {110, 6.0}};
    auto [ts, values] = makeFlatColumns(samples);
    auto out = fn->getResultType()->createColumn();

    auto expect_rejected = [&](ITimeSeriesRateToGridStreaming::StreamingStateBase & state, size_t begin, size_t end)
    {
        try
        {
            streaming->addRawSamples(state, *ts, *values, begin, end, true);
            FAIL() << "Expected a per-series limit failure";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LIMIT_EXCEEDED);
        }
    };

    auto state = streaming->createStreamingState({5, 1});
    streaming->addRawSamples(*state, *ts, *values, 0, 3, true);
    streaming->addRawSamples(*state, *ts, *values, 3, 4, true);
    streaming->finishExternalBucket(*state);
    streaming->addRawSamples(*state, *ts, *values, 4, 5, true);
    streaming->finishExternalBucket(*state);
    streaming->insertStreamingResultInto(*state, *out);
    const auto expected = evaluateMaterialized<UInt32, Float64>(fn, {{{60, 2.0}, {80, 4.0}}}, true);
    expectGridBitIdentical(extractGridRow(*out), extractGridRow(*expected));
    expect_rejected(*state, 0, 1); /// No new bucket: only the raw input limit can fire.

    streaming->resetStreamingState(*state);
    expect_rejected(*state, 4, 6); /// A new index in the middle of a chunk.
    expectLogicalError([&] { streaming->addRawSamples(*state, *ts, *values, 0, 0, true); });
    expectLogicalError([&] { streaming->finishExternalBucket(*state); });
    expectLogicalError([&] { streaming->insertStreamingResultInto(*state, *out); });
    EXPECT_EQ(out->size(), 1u);
    streaming->resetStreamingState(*state);
    streaming->addRawSamples(*state, *ts, *values, 0, 5, true);
    streaming->finishExternalBucket(*state);
    streaming->insertStreamingResultInto(*state, *out);
    expectGridBitIdentical(extractGridRow(*out, 1), extractGridRow(*expected));

    auto no_input = streaming->createStreamingState({0, 1});
    streaming->addRawSamples(*no_input, *ts, *values, 0, 0, true);
    expect_rejected(*no_input, 0, 1);
    auto no_buckets = streaming->createStreamingState({5, 0});
    streaming->addRawSamples(*no_buckets, *ts, *values, 0, 2, true);
    streaming->finishExternalBucket(*no_buckets);
    expect_rejected(*no_buckets, 2, 3);

    /// Distinct grid indices must not conceal backwards external buckets.
    auto backwards = streaming->createStreamingState({2, 2});
    streaming->addRawSamples(*backwards, *ts, *values, 5, 6, true);
    streaming->finishExternalBucket(*backwards);
    streaming->addRawSamples(*backwards, *ts, *values, 4, 5, true);
    try
    {
        streaming->finishExternalBucket(*backwards);
        FAIL() << "Expected backwards input to be rejected across grid buckets";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
    }
    expectLogicalError([&] { streaming->insertStreamingResultInto(*backwards, *out); });
}

TEST(TimeSeriesRateToGridStreaming, LongWindowBucketLimitAndReuseAfterLargeSeries)
{
    /// Only two output points, but every second of the first window has its own bucket.
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{131072}, UInt64{131073}, UInt64{1}, UInt64{131072}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    std::vector<RawSample<UInt32, Float64>> samples;
    for (UInt32 t = 1; t <= 65535; ++t)
        samples.push_back({t, static_cast<Float64>(t)});
    auto [ts, values] = makeFlatColumns(samples);
    auto limited = streaming->createStreamingState({samples.size(), 2});
    streaming->addRawSamples(*limited, *ts, *values, 0, 2, true);
    streaming->finishExternalBucket(*limited);
    try
    {
        streaming->addRawSamples(*limited, *ts, *values, 2, 3, true);
        FAIL() << "The third distinct bucket must exceed the limit even after finishExternalBucket";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::LIMIT_EXCEEDED);
    }

    /// Exercise the bounded index set beyond its inline capacity.
    auto state = streaming->createStreamingState({samples.size() + 1, samples.size()});
    streaming->addRawSamples(*state, *ts, *values, 0, samples.size(), true);
    streaming->finishExternalBucket(*state);
    streaming->resetStreamingState(*state);
    streaming->addRawSamples(*state, *ts, *values, 0, 2, true);
    streaming->finishExternalBucket(*state);
    auto out = fn->getResultType()->createColumn();
    streaming->insertStreamingResultInto(*state, *out);
    const auto expected = evaluateMaterialized<UInt32, Float64>(fn, {{samples[0], samples[1]}}, true);
    expectGridBitIdentical(extractGridRow(*out), extractGridRow(*expected));
}

TEST(TimeSeriesRateToGridStreaming, RejectBackwardsBucketBeforeBuffering)
{
    MainThreadStatus::getInstance();
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid", make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
        Array{UInt64{65535}, UInt64{65536}, UInt64{1}, UInt64{65535}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    std::vector<RawSample<UInt32, Float64>> samples;
    for (UInt32 t = 1; t <= 65535; ++t)
        samples.push_back({t, static_cast<Float64>(t)});
    auto [ts, values] = makeFlatColumns(samples);
    auto state = streaming->createStreamingState({samples.size(), 1});
    streaming->addRawSamples(*state, *ts, *values, samples.size() - 1, samples.size(), true);
    streaming->finishExternalBucket(*state);

    /// The raw budget allows the whole backwards batch. The first index must be rejected
    /// before a second input block is reached, which would throw QUERY_WAS_CANCELLED.
    {
        size_t checks_left = 1;
        auto group = makeCancellingGroup(checks_left);
        ThreadGroupSwitcher switcher(group, ThreadName::UNKNOWN, /*allow_existing_group=*/true);
        try
        {
            streaming->addRawSamples(*state, *ts, *values, 0, samples.size() - 1, true);
            FAIL() << "Expected backwards input to be rejected on ingestion";
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
        }
    }
    expectLogicalError([&] { streaming->finishExternalBucket(*state); });
}

TEST(TimeSeriesRateToGridStreaming, CounterResetRoundingMatchesMaterialized)
{
    /// Two external buckets fall into the SAME grid bucket [0, 300] and trigger counter resets
    /// whose Float64 sum depends on accumulation order (`2^53` + four `1.0` resets).
    auto fn = makeExtrapolatedFunction(
        "timeSeriesIncreaseToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{300}, UInt64{300}, UInt64{300}, UInt64{300}});

    using S = RawSample<UInt32, Float64>;
    constexpr Float64 big = 9007199254740992.0; /// 2^53
    std::vector<S> eb1{{10, big}, {20, 1.0}, {30, 0.5}};
    std::vector<S> eb2{{100, 1.0}, {110, 0.5}, {120, 1.0}, {130, 0.5}, {140, 1.0}, {150, 0.5}};

    const auto actual = evaluateStreamingByExternalBuckets<UInt32, Float64>(fn, {{eb1}, {eb2}}, true);
    const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {eb1, eb2}, true));
    expectGridBitIdentical(actual, expected);
}

TEST(TimeSeriesRateToGridStreaming, ResetEvictionMatchesMaterialized)
{
    /// Compare the same sequence of windows, including eviction. A new single-window
    /// calculation need not have the same rounding as the sliding aggregate.
    for (const auto & name : {"timeSeriesRateToGrid", "timeSeriesIncreaseToGrid"})
    {
        auto fn = makeExtrapolatedFunction(
            name, make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
            Array{UInt64{10}, UInt64{40}, UInt64{10}, UInt64{20}});
        using S = RawSample<UInt32, Float64>;
        for (Float64 reset : {0.1, 1e16, std::numeric_limits<Float64>::infinity()})
        {
            const std::vector<S> first{{1, reset}, {2, 0.0}};
            const std::vector<S> second{{11, 5.0}, {12, 3.0}, {13, 4.0}};
            const std::vector<S> third{{21, 6.0}, {22, 7.0}, {31, 8.0}, {32, 2.0}};
            const auto expected = evaluateMaterialized<UInt32, Float64>(fn, {first, second, third}, true);
            const auto actual = evaluateStreamingByExternalBuckets<UInt32, Float64>(fn, {{first}, {second}, {third}}, true);
            expectGridBitIdentical(actual, extractGridRow(*expected));
        }
    }
}

TEST(TimeSeriesRateToGridStreaming, FailClosedErrorContracts)
{
    auto rate_fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{100}, UInt64{200}, UInt64{50}, UInt64{50}});
    auto delta_fn = makeExtrapolatedFunction(
        "timeSeriesDeltaToGrid",
        make_intrusive<DataTypeDateTime>(),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{100}, UInt64{200}, UInt64{50}, UInt64{50}});

    const auto * streaming_rate = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(rate_fn.get());
    const auto * streaming_delta = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(delta_fn.get());
    ASSERT_NE(streaming_rate, nullptr);
    ASSERT_NE(streaming_delta, nullptr);

    auto [ts1, val1] = makeFlatColumns<UInt32, Float64>({{60, 1.0}, {80, 3.0}});
    auto [ts_overlap, val_overlap] = makeFlatColumns<UInt32, Float64>({{80, 4.0}, {90, 5.0}});
    auto [ts_backwards, val_backwards] = makeFlatColumns<UInt32, Float64>({{70, 2.0}});

    /// 1. Unfinished external bucket before `insertStreamingResultInto` throws LOGICAL_ERROR.
    {
        auto state = streaming_rate->createStreamingState(test_limits);
        streaming_rate->addRawSamples(*state, *ts1, *val1, 0, 2, true);
        auto out = rate_fn->getResultType()->createColumn();
        expectLogicalError([&] { streaming_rate->insertStreamingResultInto(*state, *out); });
    }

    /// 2. Overlapping external buckets throw INCORRECT_DATA, leave state un-emittable until reset, and recover after reset.
    {
        auto state = streaming_rate->createStreamingState(test_limits);
        streaming_rate->addRawSamples(*state, *ts1, *val1, 0, 2, true);
        streaming_rate->finishExternalBucket(*state);

        streaming_rate->addRawSamples(*state, *ts_overlap, *val_overlap, 0, 2, true);
        try
        {
            streaming_rate->finishExternalBucket(*state);
            FAIL() << "Expected INCORRECT_DATA for overlapping external buckets";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
        }

        auto out = rate_fn->getResultType()->createColumn();
        expectLogicalError([&] { streaming_rate->insertStreamingResultInto(*state, *out); });

        /// Reset restores a clean state.
        streaming_rate->resetStreamingState(*state);
        streaming_rate->addRawSamples(*state, *ts1, *val1, 0, 2, true);
        streaming_rate->finishExternalBucket(*state);
        streaming_rate->insertStreamingResultInto(*state, *out);
        EXPECT_EQ(out->size(), 1u);
    }

    /// 3. Strictly backwards external bucket throws INCORRECT_DATA.
    {
        auto state = streaming_rate->createStreamingState(test_limits);
        streaming_rate->addRawSamples(*state, *ts1, *val1, 0, 2, true);
        streaming_rate->finishExternalBucket(*state);
        streaming_rate->addRawSamples(*state, *ts_backwards, *val_backwards, 0, 1, true);
        try
        {
            streaming_rate->finishExternalBucket(*state);
            FAIL() << "Expected INCORRECT_DATA for backwards external bucket";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
        }
    }

    /// 4. Invalid sample bounds, mismatched column types, and foreign streaming state throw LOGICAL_ERROR.
    {
        auto state = streaming_rate->createStreamingState(test_limits);
        auto wrong_vals = ColumnFloat32::create();
        wrong_vals->insertValue(1.0f);
        wrong_vals->insertValue(2.0f);

        expectLogicalError([&] { streaming_rate->addRawSamples(*state, *ts1, *val1, 2, 1, true); });
        streaming_rate->resetStreamingState(*state);
        expectLogicalError([&] { streaming_rate->addRawSamples(*state, *ts1, *val1, 0, 3, true); });
        streaming_rate->resetStreamingState(*state);
        expectLogicalError([&] { streaming_rate->addRawSamples(*state, *ts1, *wrong_vals, 0, 2, true); });

        auto delta_state = streaming_delta->createStreamingState(test_limits);
        expectLogicalError([&] { streaming_rate->addRawSamples(*delta_state, *ts1, *val1, 0, 2, true); });

        auto dt64_rate_fn = makeExtrapolatedFunction(
            "timeSeriesRateToGrid",
            make_intrusive<DataTypeDateTime64>(3),
            make_intrusive<DataTypeFloat64>(),
            Array{UInt64{100}, UInt64{200}, UInt64{50}, UInt64{50}});
        const auto * streaming_dt64 = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(dt64_rate_fn.get());
        ASSERT_NE(streaming_dt64, nullptr);
        auto dt64_state = streaming_dt64->createStreamingState(test_limits);
        auto [wrong_scale_ts, dt64_vals] = makeFlatColumns<DateTime64, Float64>({{60000000, 1.0}, {80000000, 3.0}}, /*ts_scale=*/6);
        expectLogicalError([&] { streaming_dt64->addRawSamples(*dt64_state, *wrong_scale_ts, *dt64_vals, 0, 2, true); });
    }
}

TEST(TimeSeriesRateToGridStreaming, RejectStateFromDifferentGridInstance)
{
    /// Two `timeSeriesRateToGrid` instances with identical template types (`DateTime64(3)`, `Float64`)
    /// but different grid bounds (`t=100` vs `t=200`). State created by one must be rejected by the other
    /// across all operations rather than reinterpreting bucket indices on a foreign grid.
    auto fn_grid_100 = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime64>(3),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{100}, UInt64{100}, UInt64{10}, UInt64{60}});
    auto fn_grid_200 = makeExtrapolatedFunction(
        "timeSeriesRateToGrid",
        make_intrusive<DataTypeDateTime64>(3),
        make_intrusive<DataTypeFloat64>(),
        Array{UInt64{200}, UInt64{200}, UInt64{10}, UInt64{60}});

    const auto * streaming_100 = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn_grid_100.get());
    const auto * streaming_200 = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn_grid_200.get());
    ASSERT_NE(streaming_100, nullptr);
    ASSERT_NE(streaming_200, nullptr);

    auto state_100 = streaming_100->createStreamingState(test_limits);
    auto [ts_col, val_col] = makeFlatColumns<DateTime64, Float64>({{50000, 10.0}, {90000, 22.0}}, /*ts_scale=*/3);
    streaming_100->addRawSamples(*state_100, *ts_col, *val_col, 0, 2, true);
    streaming_100->finishExternalBucket(*state_100);

    auto foreign_out = fn_grid_200->getResultType()->createColumn();
    expectLogicalError([&] { streaming_200->addRawSamples(*state_100, *ts_col, *val_col, 0, 2, true); });
    expectLogicalError([&] { streaming_200->finishExternalBucket(*state_100); });
    expectLogicalError([&] { streaming_200->insertStreamingResultInto(*state_100, *foreign_out); });
    expectLogicalError([&] { streaming_200->resetStreamingState(*state_100); });
    EXPECT_EQ(foreign_out->size(), 0u);

    /// The original state remains intact and emits bit-identically on its owning instance.
    auto own_out = fn_grid_100->getResultType()->createColumn();
    streaming_100->insertStreamingResultInto(*state_100, *own_out);
    const auto expected = extractGridRow(*evaluateMaterialized<DateTime64, Float64>(
        fn_grid_100, {{{50000, 10.0}, {90000, 22.0}}}, /*filter_stale_markers=*/true, /*ts_scale=*/3));
    expectGridBitIdentical(extractGridRow(*own_out), expected);

    /// A new grid must not be able to reuse the owner's address while the state survives.
    std::weak_ptr<const IAggregateFunction> lifetime = fn_grid_100;
    fn_grid_100.reset();
    ASSERT_FALSE(lifetime.expired());
    state_100.reset();
    EXPECT_TRUE(lifetime.expired());
}

TEST(TimeSeriesRateToGridStreaming, RollBackOnNullMapAllocationFailure)
{
    MainThreadStatus::getInstance();
    constexpr size_t grid_size = 262144;
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid", make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
        Array{UInt64{1}, UInt64{grid_size}, UInt64{1}, UInt64{2}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    auto state = streaming->createStreamingState(test_limits);
    auto out = fn->getResultType()->createColumn();
    out->insert(Array{Float64{42}, Field{}});
    auto & array = typeid_cast<ColumnArray &>(*out);
    auto & nullable = typeid_cast<ColumnNullable &>(array.getData());
    /// Only the null map needs to grow its allocation, after both other sizes change.
    array.getOffsets().reserve(2);
    nullable.getNestedColumn().reserve(grid_size + 2);
    ASSERT_LT(nullable.getNullMapData().capacity(), grid_size);
    int error = 0;
    {
        auto & thread = CurrentThread::get();
        auto & tracker = thread.memory_tracker;
        const auto saved_limit = tracker.getHardLimit();
        const auto saved_untracked = thread.untracked_memory_limit;
        SCOPE_EXIT({
            tracker.setHardLimit(saved_limit);
            thread.untracked_memory_limit = saved_untracked;
            CurrentThread::flushUntrackedMemory();
        });
        CurrentThread::flushUntrackedMemory();
        thread.untracked_memory_limit = 0;
        tracker.setHardLimit(tracker.get() + 64 * 1024);
        try
        {
            streaming->insertStreamingResultInto(*state, *out);
        }
        catch (const Exception & e)
        {
            error = e.code();
        }
    }
    ASSERT_EQ(error, ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    ASSERT_EQ(array.size(), 1u);
    ASSERT_EQ(array.getOffsets().back(), 2u);
    ASSERT_EQ(nullable.getNestedColumn().size(), 2u);
    ASSERT_EQ(nullable.getNullMapData().size(), 2u);
    expectGridBitIdentical(extractGridRow(*out), {42., std::nullopt});
    streaming->insertStreamingResultInto(*state, *out);
    ASSERT_EQ(array.size(), 2u);
    EXPECT_EQ(array.getOffsets().back(), grid_size + 2);
    EXPECT_TRUE(nullable.isNullAt(grid_size + 1));
}

TEST(TimeSeriesRateToGridStreaming, CancelSingleBucketUpdates)
{
    MainThreadStatus::getInstance();
    /// All samples contribute to just one internal bucket and one result point.
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid", make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
        Array{UInt64{65535}, UInt64{65535}, UInt64{65535}, UInt64{65535}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    std::vector<RawSample<UInt32, Float64>> samples;
    for (UInt32 t = 1; t <= 65535; ++t)
        samples.push_back({t, static_cast<Float64>(t)});
    auto [ts, values] = makeFlatColumns(samples);
    auto state = streaming->createStreamingState({samples.size(), 1});
    auto add = [&] { streaming->addRawSamples(*state, *ts, *values, 0, samples.size(), true); };
    auto finish = [&] { streaming->finishExternalBucket(*state); };
    auto out = fn->getResultType()->createColumn();
    auto emit = [&] { streaming->insertStreamingResultInto(*state, *out); };

    /// Cancel on entry, then after work has already started.
    for (size_t checks_left : {0u, 2u})
    {
        expectCancellation(checks_left, add);
        expectLogicalError(emit);
        streaming->resetStreamingState(*state);
        add();
        expectCancellation(checks_left, finish);
        expectLogicalError(emit);
        streaming->resetStreamingState(*state);
    }
    add();
    finish();
    expectCancellation(0, emit);
    ASSERT_EQ(out->size(), 0u);
    emit();
    const auto expected = evaluateMaterialized<UInt32, Float64>(fn, {samples}, true);
    expectGridBitIdentical(extractGridRow(*out), extractGridRow(*expected));
}

TEST(TimeSeriesRateToGridStreaming, CancelOverlappingRunsOnGrowthAndFinish)
{
    MainThreadStatus::getInstance();
    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid", make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
        Array{UInt64{4096}, UInt64{8192}, UInt64{4096}, UInt64{4096}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    std::vector<RawSample<UInt32, Float64>> run;
    for (UInt32 t = 1; t <= 3072; ++t)
        run.push_back({t, static_cast<Float64>(t)});
    auto [ts, values] = makeFlatColumns(run);
    const auto expected = extractGridRow(*evaluateMaterialized<UInt32, Float64>(fn, {run}, true));

    /// Two grid buckets are available, only the first is populated. Exercise both
    /// the per-index budget check and the raw acceptance path.
    for (size_t limit : {1u, 2u})
    {
        for (bool on_growth : {false, true})
        {
            SCOPED_TRACE(::testing::Message() << "limit=" << limit << ", on_growth=" << on_growth);
            auto state = streaming->createStreamingState({9 * run.size(), limit});
            auto add_run = [&] { streaming->addRawSamples(*state, *ts, *values, 0, run.size(), true); };
            /// Eight runs fill the chunk vector. Adding the ninth or finishing the
            /// external bucket merges the buffered runs. Only 3072 samples survive,
            /// so summary traversal cannot account for the cancellation.
            for (size_t i = 0; i < 8; ++i)
                add_run();
            expectCancellation(3, [&]
            {
                if (on_growth)
                    add_run();
                else
                    streaming->finishExternalBucket(*state);
            });
            auto out = fn->getResultType()->createColumn();
            expectLogicalError([&] { streaming->finishExternalBucket(*state); });
            expectLogicalError([&] { streaming->insertStreamingResultInto(*state, *out); });
            streaming->resetStreamingState(*state);
            for (size_t i = 0; i < 9; ++i)
                add_run();
            streaming->finishExternalBucket(*state);
            streaming->insertStreamingResultInto(*state, *out);
            expectGridBitIdentical(extractGridRow(*out), expected);
        }
    }

    /// Several small merges can occur between two input checks. Each one alone
    /// stays below the polling interval. Allow just the initial input check.
    std::vector<RawSample<UInt32, Float64>> block;
    for (size_t i = 0; i < 16; ++i)
        block.insert(block.end(), run.begin(), run.begin() + 256);
    auto [block_ts, block_values] = makeFlatColumns(block);
    auto state = streaming->createStreamingState({8 * 256 + block.size(), 2});
    for (size_t i = 0; i < 8; ++i)
        streaming->addRawSamples(*state, *ts, *values, 0, 256, true);
    expectCancellation(1, [&] { streaming->addRawSamples(*state, *block_ts, *block_values, 0, block.size(), true); });
    expectLogicalError([&] { streaming->finishExternalBucket(*state); });
}

TEST(TimeSeriesRateToGridStreaming, PollDuringLongMergeCopiesAndBucketSplits)
{
    MainThreadStatus::getInstance();
    using Samples = AggregateFunctionTimeseriesSamples<UInt32, Float64, CurrentThread::checkIfNotCancelled>;
    Samples samples;
    /// Six runs overlap only at their endpoints. The second pass has three
    /// 8191-point runs, including a long unpaired copy.
    static constexpr size_t run_size = 4096;
    std::vector<UInt32> timestamps(run_size);
    std::vector<Float64> values(run_size);
    for (size_t run = 0; run < 6; ++run)
    {
        for (size_t i = 0; i < run_size; ++i)
        {
            timestamps[i] = static_cast<UInt32>(run * (run_size - 1) + i);
            values[i] = timestamps[i];
        }
        samples.addMany(timestamps.data(), values.data(), run_size);
    }

    /// Count work in the merge itself, without any streaming entry or summary checks.
    size_t checks_left = 100;
    auto group = makeCancellingGroup(checks_left);
    ThreadGroupSwitcher switcher(group, ThreadName::UNKNOWN, /*allow_existing_group=*/true);
    const auto chunks = samples.getSortedChunks();
    EXPECT_GE(100 - checks_left, 18u); /// Three passes of just under six intervals each.
    ASSERT_EQ(chunks.size(), 1u);
    ASSERT_EQ(chunks.front()->size(), 6 * (run_size - 1) + 1);
    UInt32 expected_timestamp = 0;
    for (const auto & [timestamp, value] : *chunks.front())
    {
        ASSERT_EQ(timestamp, expected_timestamp);
        ASSERT_EQ(value, expected_timestamp);
        ++expected_timestamp;
    }

    /// A partially consumed merged chunk and many consecutive chunks can both
    /// make the splitter do linear work before the first summary is visited.
    auto check_split = [](std::span<const Samples::ChunkPtr> input)
    {
        Samples::BucketSplitter splitter(input);
        if (splitter.isFinished())
            FAIL() << "Expected samples to split";
        size_t work = 0;
        auto check = [&]
        {
            if (++work == run_size)
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Cancel bucket split");
        };
        EXPECT_THROW(splitter.nextBucket(2 * run_size, check), Exception);
        EXPECT_EQ(work, run_size);
    };
    check_split(chunks);
    VectorWithMemoryTracking<Samples::ChunkPtr> disjoint;
    for (UInt32 i = 0; i <= run_size; ++i)
    {
        auto chunk = std::make_shared<Samples::Chunk>();
        chunk->emplace_back(i, i);
        disjoint.push_back(std::move(chunk));
    }
    check_split(disjoint);
}

TEST(TimeSeriesRateToGridStreaming, CancelWhileMergingChunkLists)
{
    MainThreadStatus::getInstance();
    using Samples = AggregateFunctionTimeseriesSamples<UInt32, Float64, CurrentThread::checkIfNotCancelled>;
    /// Sixteen ordered chunks avoid a merge on growth. A final run of even
    /// timestamps spans all sixteen, forcing a second batch and a list merge.
    std::vector<RawSample<UInt32, Float64>> input;
    for (UInt32 run = 0; run <= 16; ++run)
    {
        for (UInt32 i = 0; i < 4096; ++i)
        {
            const UInt32 timestamp = run < 16 ? 2 * (run * 4096 + i) + 1 : 32 * i + 2;
            input.push_back({timestamp, static_cast<Float64>(timestamp)});
        }
    }
    auto [ts, values] = makeFlatColumns(input);
    auto fill = [&](Samples & samples)
    {
        const auto & timestamps = typeid_cast<const ColumnUInt32 &>(*ts).getData();
        const auto & data = typeid_cast<const ColumnFloat64 &>(*values).getData();
        samples.addMany(timestamps.data(), data.data(), input.size());
    };

    Samples interrupted;
    fill(interrupted);
    /// The entry check and the first batch (four passes of 65536 samples)
    /// account for 65 polls. Even polling at both list boundaries is not enough:
    /// the first copied prefix alone spans 65280 samples.
    expectCancellation(74, [&] { interrupted.getSortedChunks(); });

    Samples complete;
    fill(complete);
    const auto chunks = complete.getSortedChunks();
    ASSERT_GT(chunks.size(), 1u);
    UInt32 expected = 1;
    for (const auto & chunk : chunks)
    {
        for (const auto & [timestamp, value] : *chunk)
        {
            ASSERT_EQ(timestamp, expected);
            ASSERT_EQ(value, expected);
            expected += (expected - 1) % 32 <= 1 ? 1 : 2;
        }
    }
    EXPECT_EQ(expected, 2u * 65536 + 1);

    auto fn = makeExtrapolatedFunction(
        "timeSeriesRateToGrid", make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
        Array{UInt64{131072}, UInt64{131072}, UInt64{131072}, UInt64{131072}});
    const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
    ASSERT_NE(streaming, nullptr);
    auto state = streaming->createStreamingState({input.size(), 1});
    auto add = [&] { streaming->addRawSamples(*state, *ts, *values, 0, input.size(), true); };
    auto finish = [&] { streaming->finishExternalBucket(*state); };
    auto out = fn->getResultType()->createColumn();
    auto emit = [&] { streaming->insertStreamingResultInto(*state, *out); };
    add();
    expectCancellation(74, finish);
    expectLogicalError(finish);
    expectLogicalError(emit);
    streaming->resetStreamingState(*state);
    add();
    finish();
    emit();
    const auto reference = evaluateMaterialized<UInt32, Float64>(fn, {input}, true);
    expectGridBitIdentical(extractGridRow(*out), extractGridRow(*reference));
}

TEST(TimeSeriesRateToGridStreaming, CancelStreamingEmissionAndRetry)
{
    MainThreadStatus::getInstance();
    /// A long first window visits many summaries but emits only two points.
    /// A long empty grid does the opposite.
    for (bool long_window : {true, false})
    {
        auto fn = makeExtrapolatedFunction(
            "timeSeriesRateToGrid", make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeFloat64>(),
            long_window ? Array{UInt64{131072}, UInt64{131073}, UInt64{1}, UInt64{131072}}
                        : Array{UInt64{1}, UInt64{8192}, UInt64{1}, UInt64{4}});
        const auto * streaming = dynamic_cast<const ITimeSeriesRateToGridStreaming *>(fn.get());
        ASSERT_NE(streaming, nullptr);
        std::vector<RawSample<UInt32, Float64>> samples;
        if (long_window)
        {
            for (UInt32 i = 1; i <= 65535; ++i)
                samples.push_back({i, static_cast<Float64>(i)});
        }
        auto [ts, values] = makeFlatColumns(samples);
        auto state = streaming->createStreamingState({samples.size(), samples.size()});
        streaming->addRawSamples(*state, *ts, *values, 0, samples.size(), true);
        streaming->finishExternalBucket(*state);
        auto out = fn->getResultType()->createColumn();
        /// Even an empty series can be appended to a large all-non-null result.
        const size_t prefix_size = long_window ? 1 : 65536;
        Array prefix;
        for (size_t i = 0; i < prefix_size; ++i)
            prefix.emplace_back(static_cast<Float64>(i + 42));
        out->insert(prefix);
        auto & array = typeid_cast<ColumnArray &>(*out);
        auto & nullable = typeid_cast<ColumnNullable &>(array.getData());
        ASSERT_TRUE(nullable.dropNullMapIfNoNulls());
        ColumnPtr expected;
        {
            /// Allow the entry check so cancellation exercises rollback after the writer grows the row.
            size_t checks_left = 1;
            auto group = makeCancellingGroup(checks_left);
            ThreadGroupSwitcher switcher(group, ThreadName::UNKNOWN, /*allow_existing_group=*/true);
            try
            {
                streaming->insertStreamingResultInto(*state, *out);
                FAIL() << "Expected cancellation during grid emission";
            }
            catch (const Exception & e)
            {
                ASSERT_EQ(e.code(), ErrorCodes::QUERY_WAS_CANCELLED);
            }
            /// The new cancellation checks are specific to streaming emission.
            expected = evaluateMaterialized<UInt32, Float64>(fn, {samples}, true);
        }
        ASSERT_EQ(out->size(), 1u);
        ASSERT_EQ(array.getOffsets().back(), prefix_size);
        ASSERT_EQ(nullable.size(), prefix_size);
        ASSERT_FALSE(nullable.hasNullMap());
        const auto & restored = std::as_const(nullable).getNestedColumn();
        for (size_t i = 0; i < prefix_size; ++i)
            ASSERT_EQ(restored.getFloat64(i), static_cast<Float64>(i + 42));
        streaming->insertStreamingResultInto(*state, *out);
        ASSERT_EQ(out->size(), 2u);
        expectGridBitIdentical(extractGridRow(*out, 1), extractGridRow(*expected));
    }
}
