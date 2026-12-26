#include <gtest/gtest.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <Core/SortDescription.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Processors/Chunk.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Transforms/FilterSortedStreamByRange.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <string>
#include <vector>

using namespace DB;

namespace
{

/// Deterministic predicate function that records every execution and evaluates `predicate(key_col, row)`.
class CountingRangeExecutableFunction final : public IExecutableFunction
{
public:
    using RowPredicate = std::function<bool(const IColumn &, size_t)>;

    CountingRangeExecutableFunction(RowPredicate predicate_, std::shared_ptr<std::atomic<size_t>> eval_count_)
        : predicate(std::move(predicate_))
        , eval_count(std::move(eval_count_))
    {
    }

    String getName() const override { return "test_counting_range_filter"; }
    bool useDefaultImplementationForNulls() const override { return false; }
    bool useDefaultImplementationForConstants() const override { return false; }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    bool useDefaultImplementationForSparseColumns() const override { return false; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        eval_count->fetch_add(1, std::memory_order_relaxed);
        const auto & key_col = *arguments.at(0).column;
        auto res = ColumnUInt8::create(input_rows_count);
        auto & data = res->getData();
        for (size_t i = 0; i < input_rows_count; ++i)
            data[i] = predicate(key_col, i) ? 1 : 0;
        return res;
    }

private:
    RowPredicate predicate;
    std::shared_ptr<std::atomic<size_t>> eval_count;
};

class CountingRangeFunctionBase final : public IFunctionBase
{
public:
    CountingRangeFunctionBase(
        DataTypePtr arg_type_,
        CountingRangeExecutableFunction::RowPredicate predicate_,
        std::shared_ptr<std::atomic<size_t>> eval_count_)
        : arg_types({std::move(arg_type_)})
        , result_type(make_intrusive<DataTypeUInt8>())
        , predicate(std::move(predicate_))
        , eval_count(std::move(eval_count_))
    {
    }

    String getName() const override { return "test_counting_range_filter"; }
    const DataTypes & getArgumentTypes() const override { return arg_types; }
    const DataTypePtr & getResultType() const override { return result_type; }
    bool isDeterministic() const override { return true; }
    bool isDeterministicInScopeOfQuery() const override { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_shared<CountingRangeExecutableFunction>(predicate, eval_count);
    }

private:
    DataTypes arg_types;
    DataTypePtr result_type;
    CountingRangeExecutableFunction::RowPredicate predicate;
    std::shared_ptr<std::atomic<size_t>> eval_count;
};

struct TransformHarness
{
    SharedHeader header;
    std::shared_ptr<std::atomic<size_t>> eval_count;
    std::unique_ptr<FilterSortedStreamByRange> transform;
};

TransformHarness makeHarness(
    const DataTypePtr & key_type,
    CountingRangeExecutableFunction::RowPredicate predicate,
    std::optional<FilterSortedStreamByRange::KeyRange> key_range,
    bool on_totals = false)
{
    Block header_block{
        ColumnWithTypeAndName(key_type->createColumn(), key_type, "k"),
        ColumnWithTypeAndName(ColumnUInt64::create(), make_intrusive<DataTypeUInt64>(), "payload"),
    };
    auto header = std::make_shared<const Block>(header_block);
    auto eval_count = std::make_shared<std::atomic<size_t>>(0);

    ActionsDAG dag(header_block.getColumnsWithTypeAndName());
    auto func = std::make_shared<CountingRangeFunctionBase>(key_type, std::move(predicate), eval_count);
    const auto * key_input = dag.getInputs().at(0);
    const auto * filter_node = &dag.addFunction(func, {key_input}, "__filter");
    dag.getOutputs().push_back(filter_node);

    auto actions = std::make_shared<ExpressionActions>(std::move(dag));
    auto transform = std::make_unique<FilterSortedStreamByRange>(
        header, actions, "__filter", /*remove_filter_column_=*/true, on_totals, std::move(key_range));
    /// Reset header-analysis invocations performed during transform construction.
    eval_count->store(0, std::memory_order_relaxed);

    return TransformHarness{
        .header = std::move(header),
        .eval_count = std::move(eval_count),
        .transform = std::move(transform),
    };
}

ColumnPtr makeUInt64Column(const std::vector<UInt64> & values)
{
    auto col = ColumnUInt64::create();
    col->reserve(values.size());
    for (UInt64 v : values)
        col->insertValue(v);
    return col;
}

ColumnPtr makeStringColumn(const std::vector<String> & values)
{
    auto col = ColumnString::create();
    for (const auto & v : values)
        col->insertData(v.data(), v.size());
    return col;
}

UUID makeTestUUID(UInt64 high, UInt64 low)
{
    UUID id{};
    id.toUnderType().items[0] = low;
    id.toUnderType().items[1] = high;
    return id;
}

DataTypePtr makeTimeSeriesIdType()
{
    return make_intrusive<DataTypeTuple>(DataTypes{
        make_intrusive<DataTypeUInt64>(),
        make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeUUID>()),
    });
}

ColumnPtr makeTimeSeriesIdColumn(const std::vector<std::pair<UInt64, UUID>> & values, size_t extra_dict_entries = 0)
{
    auto col_u64 = ColumnUInt64::create();
    auto col_lc = DataTypeLowCardinality(make_intrusive<DataTypeUUID>()).createColumn();

    if (extra_dict_entries > 0)
    {
        auto tmp_lc = DataTypeLowCardinality(make_intrusive<DataTypeUUID>()).createColumn();
        for (size_t i = 0; i < extra_dict_entries; ++i)
            tmp_lc->insert(Field(makeTestUUID(0xFFFF, i + 1)));
        for (const auto & [_, uuid] : values)
            tmp_lc->insert(Field(uuid));
        col_lc = tmp_lc->cut(extra_dict_entries, values.size())->assumeMutable();
    }
    else
    {
        for (const auto & [_, uuid] : values)
            col_lc->insert(Field(uuid));
    }

    for (const auto & [first, _] : values)
        col_u64->insertValue(first);

    MutableColumns elems;
    elems.push_back(std::move(col_u64));
    elems.push_back(std::move(col_lc));
    return ColumnTuple::create(std::move(elems));
}

SortDescription makeMergeOrder(const KeyDescription & pk, int direction = 1)
{
    SortDescription order;
    for (const auto & name : pk.column_names)
        order.emplace_back(name, direction);
    return order;
}

Chunk makeChunk(ColumnPtr key_col, const std::vector<UInt64> & payloads)
{
    const size_t rows = payloads.size();
    Columns cols{std::move(key_col), makeUInt64Column(payloads)};
    return Chunk(std::move(cols), rows);
}

std::vector<UInt64> extractPayloads(const Chunk & chunk)
{
    std::vector<UInt64> out;
    if (chunk.getNumRows() == 0)
        return out;
    const auto & col = assert_cast<const ColumnUInt64 &>(*chunk.getColumns().at(1));
    out.reserve(col.size());
    for (size_t i = 0; i < col.size(); ++i)
        out.push_back(col.getElement(i));
    return out;
}

std::shared_ptr<MarkRangesInfo> attachMarkRangesInfo(Chunk & chunk, size_t rows_per_mark)
{
    auto info = std::make_shared<MarkRangesInfo>(
        UUID{},
        "all_1_1_0",
        /*marks_count_=*/4,
        /*has_final_mark_=*/true,
        MarkRanges{MarkRange{0, 2}});
    info->rows_per_mark = rows_per_mark;
    chunk.getChunkInfos().add(info);
    return info;
}

}

TEST(FilterSortedStreamByRange, UInt64AllPassAllDropStraddleAndMarkRangesCoW)
{
    auto type = make_intrusive<DataTypeUInt64>();
    auto lower = makeUInt64Column({10});
    auto upper = makeUInt64Column({20});
    auto predicate = [](const IColumn & col, size_t row)
    {
        const UInt64 v = col.getUInt(row);
        return v > 10 && v <= 20;
    };

    auto h = makeHarness(type, predicate, FilterSortedStreamByRange::KeyRange{0, lower, upper});

    /// All pass, including upper equality.
    {
        Chunk chunk = makeChunk(makeUInt64Column({11, 15, 20}), {1, 2, 3});
        auto shared_info = attachMarkRangesInfo(chunk, 8192);
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{1, 2, 3}));
        auto info = chunk.getChunkInfos().get<MarkRangesInfo>();
        ASSERT_NE(info, nullptr);
        EXPECT_FALSE(info->has_dropped_rows);
        EXPECT_FALSE(shared_info->has_dropped_rows);
    }

    /// All dropped at lower equality (`<= lower`), verifying CoW on MarkRangesInfo.
    {
        Chunk chunk = makeChunk(makeUInt64Column({5, 10}), {10, 20});
        auto shared_info = attachMarkRangesInfo(chunk, 8192);
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(chunk.getNumRows(), 0u);
        auto info = chunk.getChunkInfos().get<MarkRangesInfo>();
        ASSERT_NE(info, nullptr);
        EXPECT_NE(info.get(), shared_info.get());
        EXPECT_TRUE(info->has_dropped_rows);
        EXPECT_FALSE(shared_info->has_dropped_rows);
        EXPECT_EQ(info->rows_per_mark, 8192u);
    }

    /// All dropped strictly above upper (`> upper`).
    {
        Chunk chunk = makeChunk(makeUInt64Column({21, 30}), {30, 40});
        auto shared_info = attachMarkRangesInfo(chunk, 8192);
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(chunk.getNumRows(), 0u);
        auto info = chunk.getChunkInfos().get<MarkRangesInfo>();
        ASSERT_NE(info, nullptr);
        EXPECT_TRUE(info->has_dropped_rows);
        EXPECT_FALSE(shared_info->has_dropped_rows);
    }

    /// Single-row chunks at lower (excluded), upper (included), and above upper (excluded).
    {
        Chunk at_lower = makeChunk(makeUInt64Column({10}), {1});
        h.transform->transform(at_lower);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(at_lower.getNumRows(), 0u);

        Chunk at_upper = makeChunk(makeUInt64Column({20}), {2});
        h.transform->transform(at_upper);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(at_upper), (std::vector<UInt64>{2}));

        Chunk above_upper = makeChunk(makeUInt64Column({21}), {3});
        h.transform->transform(above_upper);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(above_upper.getNumRows(), 0u);
    }

    /// Straddling both bounds: skips 2-row probe and invokes filter_transform exactly once.
    {
        Chunk chunk = makeChunk(makeUInt64Column({9, 10, 11, 20, 21}), {1, 2, 3, 4, 5});
        auto shared_info = attachMarkRangesInfo(chunk, 8192);
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 1u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{3, 4}));
        auto info = chunk.getChunkInfos().get<MarkRangesInfo>();
        ASSERT_NE(info, nullptr);
        EXPECT_TRUE(info->has_dropped_rows);
        EXPECT_FALSE(shared_info->has_dropped_rows);
    }
}

TEST(FilterSortedStreamByRange, ConstantKeys)
{
    auto type = make_intrusive<DataTypeUInt64>();
    auto lower = makeUInt64Column({10});
    auto upper = makeUInt64Column({20});
    auto predicate = [](const IColumn & col, size_t row)
    {
        const UInt64 v = col.getUInt(row);
        return v > 10 && v <= 20;
    };

    auto h = makeHarness(type, predicate, FilterSortedStreamByRange::KeyRange{0, lower, upper});

    Chunk pass = makeChunk(makeUInt64Column({20, 20, 20}), {30, 31, 32});
    h.transform->transform(pass);
    EXPECT_EQ(extractPayloads(pass), (std::vector<UInt64>{30, 31, 32}));

    Chunk drop_low = makeChunk(makeUInt64Column({10, 10, 10}), {33, 34, 35});
    h.transform->transform(drop_low);
    EXPECT_EQ(drop_low.getNumRows(), 0u);

    Chunk drop_high = makeChunk(makeUInt64Column({21, 21, 21}), {36, 37, 38});
    h.transform->transform(drop_high);
    EXPECT_EQ(drop_high.getNumRows(), 0u);
    EXPECT_EQ(h.eval_count->load(), 0u);
}

TEST(FilterSortedStreamByRange, StringAndOpenBounds)
{
    auto type = make_intrusive<DataTypeString>();

    /// Open lower bound `(-inf, "m"]`.
    {
        auto upper = makeStringColumn({"m"});
        auto pred = [](const IColumn & col, size_t row) { return col.getDataAt(row) <= std::string_view("m"); };
        auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, nullptr, upper});

        Chunk pass = makeChunk(makeStringColumn({"a", "m"}), {1, 2});
        h.transform->transform(pass);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(pass), (std::vector<UInt64>{1, 2}));

        Chunk drop = makeChunk(makeStringColumn({"n", "z"}), {3, 4});
        h.transform->transform(drop);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(drop.getNumRows(), 0u);

        Chunk straddle = makeChunk(makeStringColumn({"l", "m", "n"}), {5, 6, 7});
        h.transform->transform(straddle);
        EXPECT_EQ(h.eval_count->load(), 1u);
        EXPECT_EQ(extractPayloads(straddle), (std::vector<UInt64>{5, 6}));
    }

    /// Open upper bound `("m", +inf)`.
    {
        auto lower = makeStringColumn({"m"});
        auto pred = [](const IColumn & col, size_t row) { return col.getDataAt(row) > std::string_view("m"); };
        auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, nullptr});

        Chunk drop = makeChunk(makeStringColumn({"a", "m"}), {1, 2});
        h.transform->transform(drop);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(drop.getNumRows(), 0u);

        Chunk pass = makeChunk(makeStringColumn({"ma", "z"}), {3, 4});
        h.transform->transform(pass);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(pass), (std::vector<UInt64>{3, 4}));

        Chunk straddle = makeChunk(makeStringColumn({"m", "ma", "z"}), {5, 6, 7});
        h.transform->transform(straddle);
        EXPECT_EQ(h.eval_count->load(), 1u);
        EXPECT_EQ(extractPayloads(straddle), (std::vector<UInt64>{6, 7}));
    }
}

TEST(FilterSortedStreamByRange, TupleWithWideLowCardinalityDictionary)
{
    auto type = makeTimeSeriesIdType();
    const UUID u1 = makeTestUUID(1, 1);
    const UUID u2 = makeTestUUID(1, 2);
    const UUID u3 = makeTestUUID(1, 3);
    const UUID u4 = makeTestUUID(1, 4);

    auto lower = makeTimeSeriesIdColumn({{10, u2}});
    auto upper = makeTimeSeriesIdColumn({{20, u2}});
    auto pred = [&](const IColumn & col, size_t row)
    {
        const bool gt_lower = col.compareAt(row, 0, *lower, 1) > 0;
        const bool le_upper = col.compareAt(row, 0, *upper, 1) <= 0;
        return gt_lower && le_upper;
    };

    auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, upper});

    /// Chunk uses a UInt16 LowCardinality dictionary (>256 distinct entries) while boundary columns use UInt8.
    Chunk pass = makeChunk(makeTimeSeriesIdColumn({{10, u3}, {15, u1}, {20, u2}}, /*extra_dict_entries=*/300), {1, 2, 3});
    h.transform->transform(pass);
    EXPECT_EQ(h.eval_count->load(), 0u);
    EXPECT_EQ(extractPayloads(pass), (std::vector<UInt64>{1, 2, 3}));

    Chunk drop_low = makeChunk(makeTimeSeriesIdColumn({{5, u4}, {10, u2}}, /*extra_dict_entries=*/300), {4, 5});
    h.transform->transform(drop_low);
    EXPECT_EQ(h.eval_count->load(), 0u);
    EXPECT_EQ(drop_low.getNumRows(), 0u);

    Chunk drop_high = makeChunk(makeTimeSeriesIdColumn({{20, u3}, {25, u1}}, /*extra_dict_entries=*/300), {6, 7});
    h.transform->transform(drop_high);
    EXPECT_EQ(h.eval_count->load(), 0u);
    EXPECT_EQ(drop_high.getNumRows(), 0u);

    Chunk straddle = makeChunk(makeTimeSeriesIdColumn({{10, u2}, {10, u3}, {20, u2}, {20, u3}}, /*extra_dict_entries=*/300), {8, 9, 10, 11});
    h.transform->transform(straddle);
    EXPECT_EQ(h.eval_count->load(), 1u);
    EXPECT_EQ(extractPayloads(straddle), (std::vector<UInt64>{9, 10}));
}

TEST(FilterSortedStreamByRange, ConstSparseAndReplicatedColumnWrappers)
{
    auto type = make_intrusive<DataTypeUInt64>();
    auto lower = makeUInt64Column({10});
    auto upper = makeUInt64Column({20});
    auto pred = [](const IColumn & col, size_t row)
    {
        const UInt64 v = col.getUInt(row);
        return v > 10 && v <= 20;
    };

    auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, upper});

    /// ColumnConst in-range and out-of-range.
    {
        Chunk in_range = makeChunk(ColumnConst::create(makeUInt64Column({15}), 3), {1, 2, 3});
        h.transform->transform(in_range);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(in_range), (std::vector<UInt64>{1, 2, 3}));

        Chunk out_of_range = makeChunk(ColumnConst::create(makeUInt64Column({10}), 3), {4, 5, 6});
        h.transform->transform(out_of_range);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(out_of_range.getNumRows(), 0u);
    }

    /// ColumnSparse (leading default 0s then 15, 25 -> straddles).
    {
        auto sparse = ColumnSparse::create(ColumnUInt64::create());
        sparse->insertDefault();
        sparse->insertDefault();
        sparse->insert(Field(UInt64(15)));
        sparse->insert(Field(UInt64(25)));
        Chunk chunk = makeChunk(std::move(sparse), {1, 2, 3, 4});
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 1u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{3}));
    }

    /// ColumnReplicated wholly inside range -> AllPass with 0 filter evaluations.
    {
        h.eval_count->store(0, std::memory_order_relaxed);
        auto nested = makeUInt64Column({12, 18});
        auto indexes = ColumnUInt8::create();
        indexes->insertValue(0);
        indexes->insertValue(0);
        indexes->insertValue(1);
        auto replicated = ColumnReplicated::create(nested, std::move(indexes));
        Chunk chunk = makeChunk(std::move(replicated), {10, 20, 30});
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{10, 20, 30}));
    }

    /// Constant `ColumnTuple` wrapped in `ColumnConst` (`ColumnConst` wraps tuples as a whole).
    {
        auto tuple_type = make_intrusive<DataTypeTuple>(DataTypes{
            make_intrusive<DataTypeUInt64>(),
            make_intrusive<DataTypeUInt64>(),
        });
        auto make_tuple_col = [](const std::vector<std::pair<UInt64, UInt64>> & vals) -> ColumnPtr
        {
            auto c0 = ColumnUInt64::create();
            auto c1 = ColumnUInt64::create();
            for (const auto & [a, b] : vals)
            {
                c0->insertValue(a);
                c1->insertValue(b);
            }
            MutableColumns cols;
            cols.push_back(std::move(c0));
            cols.push_back(std::move(c1));
            return ColumnTuple::create(std::move(cols));
        };
        auto t_lower = make_tuple_col({{5, 10}});
        auto t_upper = make_tuple_col({{5, 20}});
        auto t_pred = [&](const IColumn & col, size_t row)
        {
            const auto full = col.convertToFullColumnIfConst();
            const auto & tuple = assert_cast<const ColumnTuple &>(*full);
            const UInt64 a = tuple.getColumn(0).getUInt(row);
            const UInt64 b = tuple.getColumn(1).getUInt(row);
            const std::pair key{a, b};
            return key > std::pair<UInt64, UInt64>{5, 10} && key <= std::pair<UInt64, UInt64>{5, 20};
        };
        auto th = makeHarness(tuple_type, t_pred, FilterSortedStreamByRange::KeyRange{0, t_lower, t_upper});

        Chunk in_range = makeChunk(ColumnConst::create(make_tuple_col({{5, 15}}), 2), {7, 8});
        th.transform->transform(in_range);
        EXPECT_EQ(th.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(in_range), (std::vector<UInt64>{7, 8}));

        Chunk out_of_range = makeChunk(ColumnConst::create(make_tuple_col({{5, 10}}), 2), {9, 10});
        th.transform->transform(out_of_range);
        EXPECT_EQ(th.eval_count->load(), 0u);
        EXPECT_EQ(out_of_range.getNumRows(), 0u);
    }
}

TEST(FilterSortedStreamByRange, VirtualRowTotalsCancellationAndFailClosedTypes)
{
    auto type = make_intrusive<DataTypeUInt64>();
    auto lower = makeUInt64Column({10});
    auto upper = makeUInt64Column({20});
    auto pred = [](const IColumn & col, size_t row)
    {
        const UInt64 v = col.getUInt(row);
        return v > 10 && v <= 20;
    };

    /// Virtual row outside range must NOT be dropped by the fast-path.
    {
        auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, upper});
        Chunk chunk = makeChunk(makeUInt64Column({1}), {99});
        Block pk_block{ColumnWithTypeAndName(makeUInt64Column({1}), type, "k")};
        chunk.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(0, pk_block, nullptr));
        ASSERT_TRUE(isVirtualRow(chunk));

        h.transform->transform(chunk);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{99}));
    }

    /// `on_totals = true` disables the fast-path so totals pass through untouched.
    {
        auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, upper}, /*on_totals=*/true);
        EXPECT_FALSE(h.transform->hasKeyRange());
        Chunk chunk = makeChunk(makeUInt64Column({1}), {42});
        h.transform->transform(chunk);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{42}));
    }

    /// Cancellation before transform drops the chunk without entering fast-path or filter_transform.
    {
        auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, upper});
        h.transform->cancel();
        Chunk chunk = makeChunk(makeUInt64Column({15, 16}), {1, 2});
        h.transform->transform(chunk);
        EXPECT_EQ(h.eval_count->load(), 0u);
        EXPECT_EQ(chunk.getNumRows(), 0u);
    }

    /// 0-row chunk with valid header columns is handled cleanly.
    {
        auto h = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, lower, upper});
        Chunk empty_chunk(h.header->getColumns(), 0);
        h.transform->transform(empty_chunk);
        EXPECT_EQ(empty_chunk.getNumRows(), 0u);
    }

    /// Mismatched bound column type (`String` bound for `UInt64` header) fails closed at construction.
    {
        auto mismatched = makeHarness(type, pred, FilterSortedStreamByRange::KeyRange{0, makeStringColumn({"10"}), upper});
        EXPECT_FALSE(mismatched.transform->hasKeyRange());
        Chunk chunk = makeChunk(makeUInt64Column({9, 15, 25}), {1, 2, 3});
        mismatched.transform->transform(chunk);
        EXPECT_GT(mismatched.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{2}));
    }

    /// Nullable key fails closed (`hasKeyRange() == false`) to `filter_transform`.
    {
        auto nullable_type = make_intrusive<DataTypeNullable>(type);
        auto make_nullable_col = [&](const std::vector<std::optional<UInt64>> & vals)
        {
            auto col = nullable_type->createColumn();
            for (const auto & v : vals)
            {
                if (v)
                    col->insert(Field(*v));
                else
                    col->insertDefault();
            }
            return ColumnPtr(std::move(col));
        };
        auto n_lower = make_nullable_col({10});
        auto n_upper = make_nullable_col({20});
        auto n_pred = [](const IColumn & col, size_t row)
        {
            if (col.isNullAt(row))
                return false;
            const auto & nullable = assert_cast<const ColumnNullable &>(col);
            const UInt64 v = nullable.getNestedColumn().getUInt(row);
            return v > 10 && v <= 20;
        };
        auto h = makeHarness(nullable_type, n_pred, FilterSortedStreamByRange::KeyRange{0, n_lower, n_upper});
        EXPECT_FALSE(h.transform->hasKeyRange());
        Chunk chunk = makeChunk(make_nullable_col({15, std::nullopt}), {1, 2});
        h.transform->transform(chunk);
        EXPECT_GT(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{1}));
    }

    /// Float64 key fails closed (`hasKeyRange() == false`) to `filter_transform` (NaN safety).
    {
        auto float_type = make_intrusive<DataTypeFloat64>();
        auto make_f64 = [](const std::vector<Float64> & vals)
        {
            auto col = ColumnFloat64::create();
            for (Float64 v : vals)
                col->insertValue(v);
            return ColumnPtr(std::move(col));
        };
        auto f_lower = make_f64({1.0});
        auto f_upper = make_f64({5.0});
        auto f_pred = [](const IColumn & col, size_t row)
        {
            const Float64 v = assert_cast<const ColumnFloat64 &>(col).getElement(row);
            return v > 1.0 && v <= 5.0;
        };
        auto h = makeHarness(float_type, f_pred, FilterSortedStreamByRange::KeyRange{0, f_lower, f_upper});
        EXPECT_FALSE(h.transform->hasKeyRange());
        Chunk chunk = makeChunk(make_f64({2.0, std::numeric_limits<Float64>::quiet_NaN()}), {1, 2});
        h.transform->transform(chunk);
        EXPECT_GT(h.eval_count->load(), 0u);
        EXPECT_EQ(extractPayloads(chunk), (std::vector<UInt64>{1}));
    }

    /// Array(Nullable(UInt64)) key fails closed (`hasKeyRange() == false`) even if passed directly.
    {
        auto arr_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeNullable>(type));
        auto arr_lower = arr_type->createColumn();
        arr_lower->insert(Field(Array{Field(UInt64(10))}));
        auto arr_upper = arr_type->createColumn();
        arr_upper->insert(Field(Array{Field(UInt64(20))}));
        auto arr_pred = [](const IColumn &, size_t row) { return row == 0; };
        auto h = makeHarness(
            arr_type,
            arr_pred,
            FilterSortedStreamByRange::KeyRange{0, ColumnPtr(std::move(arr_lower)), ColumnPtr(std::move(arr_upper))});
        EXPECT_FALSE(h.transform->hasKeyRange());
    }
}

TEST(FilterSortedStreamByRange, DistributedFinalReverseReadAcrossLayerBoundary)
{
    tryRegisterFunctions();
    auto context = Context::createCopy(getContext().context);
    auto type = make_intrusive<DataTypeUInt64>();
    ColumnsDescription cols;
    cols.add(ColumnDescription("k", type));
    cols.add(ColumnDescription("payload", type));
    auto pk = KeyDescription::getKeyFromAST(make_intrusive<ASTIdentifier>("k"), cols, {}, context);
    const VectorWithMemoryTracking<SplitPartsByRanges::Values> borders{{Field(UInt64(10))}};

    /// Both lanes read the same boundary granule backwards. Equal keys must stay in
    /// one lane, in input order, so that its FINAL merge can pick the winning row.
    auto check_layer = [&](size_t layer, const std::vector<UInt64> & expected)
    {
        SCOPED_TRACE(layer);
        Block header{{type->createColumn(), type, "k"}, {type->createColumn(), type, "payload"}};
        Pipe pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(std::move(header))));
        addLayerRangeFilterToPipe(pipe, pk, borders, layer, /*in_reverse_order=*/false, makeMergeOrder(pk, -1), context);
        auto * filter = typeid_cast<FilterSortedStreamByRange *>(pipe.getProcessors().back().get());
        ASSERT_NE(filter, nullptr);
        EXPECT_FALSE(filter->hasKeyRange());
        auto chunk = makeChunk(makeUInt64Column({11, 10, 10, 9}), {1, 2, 3, 4});
        filter->transform(chunk);
        EXPECT_EQ(extractPayloads(chunk), expected);
    };
    check_layer(0, {2, 3, 4});
    check_layer(1, {1});
}

TEST(FilterSortedStreamByRange, PartsSplitterKeyRangeWiring)
{
    tryRegisterFunctions();

    const auto & context_holder = getContext();
    auto context = Context::createCopy(context_holder.context);

    auto find_range_filter = [](const Pipe & pipe) -> const FilterSortedStreamByRange *
    {
        for (const auto & proc : pipe.getProcessors())
        {
            if (const auto * filter = typeid_cast<const FilterSortedStreamByRange *>(proc.get()))
                return filter;
        }
        return nullptr;
    };

    auto build_pipe = [](const ColumnsDescription & cols)
    {
        Block header_block;
        for (const auto & col : cols)
            header_block.insert(ColumnWithTypeAndName(col.type->createColumn(), col.type, col.name));
        auto header = std::make_shared<const Block>(std::move(header_block));
        return Pipe(std::make_shared<SourceFromSingleChunk>(std::move(header)));
    };

    using Borders = VectorWithMemoryTracking<VectorWithMemoryTracking<Field>>;

    /// 1. Tuple(UInt64, LowCardinality(UUID)) leading key (TimeSeries shape) -> KeyRange enabled.
    {
        ColumnsDescription cols;
        auto id_type = makeTimeSeriesIdType();
        cols.add(ColumnDescription("id", id_type));
        cols.add(ColumnDescription("bucket", make_intrusive<DataTypeUInt64>()));
        ASTPtr order_by = makeASTFunction("tuple", make_intrusive<ASTIdentifier>("id"), make_intrusive<ASTIdentifier>("bucket"));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(Tuple{Field(UInt64(10)), Field(makeTestUUID(1, 2))})});
        borders.push_back({Field(Tuple{Field(UInt64(20)), Field(makeTestUUID(1, 3))})});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/1, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_TRUE(filter->hasKeyRange());
        EXPECT_NE(filter->getDescription().find("(key range)"), String::npos);
    }

    /// 2. Plain UInt64 leading key -> KeyRange enabled in forward order, disabled in reverse order
    /// and disabled for multi-column borders.
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
        cols.add(ColumnDescription("b", make_intrusive<DataTypeUInt64>()));
        ASTPtr order_by = makeASTFunction("tuple", make_intrusive<ASTIdentifier>("k"), make_intrusive<ASTIdentifier>("b"));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders single_col_borders;
        single_col_borders.push_back({Field(UInt64(10))});

        const auto order = makeMergeOrder(pk);
        Pipe forward_pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(forward_pipe, pk, single_col_borders, /*layer_index=*/0, /*in_reverse_order=*/false, order, context);
        const auto * forward_filter = find_range_filter(forward_pipe);
        ASSERT_NE(forward_filter, nullptr);
        EXPECT_TRUE(forward_filter->hasKeyRange());

        /// A payload with the generated predicate's name must survive header construction.
        const String payload = "greater(tuple(k), tuple(__layer_lower_0))";
        cols.add(ColumnDescription(payload, make_intrusive<DataTypeString>()));
        Pipe last_layer = build_pipe(cols);
        addLayerRangeFilterToPipe(last_layer, pk, single_col_borders, /*layer_index=*/1, /*in_reverse_order=*/false, order, context);
        EXPECT_EQ(last_layer.getHeader().getByName(payload).type->getName(), "String");

        Pipe reverse_pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(reverse_pipe, pk, single_col_borders, /*layer_index=*/0, /*in_reverse_order=*/true, order, context);
        const auto * reverse_filter = find_range_filter(reverse_pipe);
        ASSERT_NE(reverse_filter, nullptr);
        EXPECT_FALSE(reverse_filter->hasKeyRange());

        Borders multi_col_borders;
        multi_col_borders.push_back({Field(UInt64(10)), Field(UInt64(5))});

        Pipe multi_col_pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(multi_col_pipe, pk, multi_col_borders, /*layer_index=*/0, /*in_reverse_order=*/false, order, context);
        const auto * multi_col_filter = find_range_filter(multi_col_pipe);
        ASSERT_NE(multi_col_filter, nullptr);
        EXPECT_FALSE(multi_col_filter->hasKeyRange());

        /// Neither endpoint probe is valid for a stream not sorted by the compared prefix.
        Pipe invalid = build_pipe(cols);
        auto add_filter = [&](const SortDescription & merge_order)
        {
            addLayerRangeFilterToPipe(invalid, pk, multi_col_borders, 0, false, merge_order, context);
        };
        EXPECT_THROW(add_filter({}), Exception);
        auto wrong_order = order;
        wrong_order.front().column_name = "b";
        EXPECT_THROW(add_filter(wrong_order), Exception);
        wrong_order = order;
        wrong_order.back().direction = -1;
        EXPECT_THROW(add_filter(wrong_order), Exception);
        EXPECT_EQ(find_range_filter(invalid), nullptr);
    }

    /// 3. String leading key -> KeyRange enabled.
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeString>()));
        cols.add(ColumnDescription("b", make_intrusive<DataTypeUInt64>()));
        ASTPtr order_by = makeASTFunction("tuple", make_intrusive<ASTIdentifier>("k"), make_intrusive<ASTIdentifier>("b"));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(String("mid"))});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/1, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_TRUE(filter->hasKeyRange());
        EXPECT_NE(filter->getDescription().find("(key range)"), String::npos);
    }

    /// 4. Computed expression leading key (`plus(k, 1)`) -> KeyRange disabled.
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
        cols.add(ColumnDescription("b", make_intrusive<DataTypeUInt64>()));
        ASTPtr order_by = makeASTFunction(
            "tuple",
            makeASTFunction("plus", make_intrusive<ASTIdentifier>("k"), make_intrusive<ASTLiteral>(UInt64(1))),
            make_intrusive<ASTIdentifier>("b"));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(UInt64(10))});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/0, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_FALSE(filter->hasKeyRange());
        EXPECT_EQ(filter->getDescription().find("(key range)"), String::npos);
    }

    /// 5. Descending leading key (`k DESC, b ASC`) -> KeyRange disabled.
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
        cols.add(ColumnDescription("b", make_intrusive<DataTypeUInt64>()));
        auto desc_elem = make_intrusive<ASTStorageOrderByElement>();
        desc_elem->direction = -1;
        desc_elem->children.push_back(make_intrusive<ASTIdentifier>("k"));
        auto asc_elem = make_intrusive<ASTStorageOrderByElement>();
        asc_elem->direction = 1;
        asc_elem->children.push_back(make_intrusive<ASTIdentifier>("b"));
        ASTPtr order_by = makeASTFunction("tuple", std::move(desc_elem), std::move(asc_elem));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(UInt64(10))});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/0, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_FALSE(filter->hasKeyRange());
        EXPECT_EQ(filter->getDescription().find("(key range)"), String::npos);
    }

    /// 6. Float64 and Nullable(UInt64) leading keys -> KeyRange disabled.
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeFloat64>()));
        ASTPtr order_by = make_intrusive<ASTIdentifier>("k");
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(Float64(1.5))});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/0, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_FALSE(filter->hasKeyRange());
        EXPECT_EQ(filter->getDescription().find("(key range)"), String::npos);
    }
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>())));
        ASTPtr order_by = make_intrusive<ASTIdentifier>("k");
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(UInt64(10))});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/0, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_FALSE(filter->hasKeyRange());
        EXPECT_EQ(filter->getDescription().find("(key range)"), String::npos);
    }

    /// 7. Aliased leading key (`k AS a`) -> KeyRange disabled.
    {
        ColumnsDescription cols;
        cols.add(ColumnDescription("k", make_intrusive<DataTypeUInt64>()));
        cols.add(ColumnDescription("b", make_intrusive<DataTypeUInt64>()));
        auto aliased_k = make_intrusive<ASTIdentifier>("k");
        aliased_k->setAlias("a");
        ASTPtr order_by = makeASTFunction("tuple", std::move(aliased_k), make_intrusive<ASTIdentifier>("b"));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);

        Borders borders;
        borders.push_back({Field(UInt64(10))});

        Pipe pipe = build_pipe(cols);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/0, /*in_reverse_order=*/false, makeMergeOrder(pk), context);
        const auto * filter = find_range_filter(pipe);
        ASSERT_NE(filter, nullptr);
        EXPECT_FALSE(filter->hasKeyRange());
        EXPECT_EQ(filter->getDescription().find("(key range)"), String::npos);
    }
}


/// Informational microbenchmark (`--gtest_also_run_disabled_tests --gtest_filter=*Microbench*`):
/// compares `FilterSortedStreamByRange` with `KeyRange` fast-path vs legacy 2-row `ExpressionActions` probe
/// on identical `(id > lower) AND (id <= upper)` DAGs over TimeSeries `(id Tuple(UInt64, LowCardinality(UUID)), ts Int64, v Float64)` chunks.
TEST(FilterSortedStreamByRange, DISABLED_MicrobenchTimeSeriesTupleLC)
{
    tryRegisterFunctions();
    auto context = getContext().context;

    const UUID u1 = makeTestUUID(1, 10);
    const UUID u2 = makeTestUUID(1, 20);
    const UUID u3 = makeTestUUID(1, 30);

    auto id_type = makeTimeSeriesIdType();
    ColumnsDescription cols;
    cols.add(ColumnDescription("id", id_type));
    cols.add(ColumnDescription("ts", make_intrusive<DataTypeInt64>()));
    cols.add(ColumnDescription("v", make_intrusive<DataTypeFloat64>()));

    using Borders = VectorWithMemoryTracking<VectorWithMemoryTracking<Field>>;
    Borders borders;
    borders.push_back({Field(Tuple{Field(UInt64(100)), Field(u1)})});
    borders.push_back({Field(Tuple{Field(UInt64(900)), Field(u3)})});

    Block sample;
    for (const auto & cd : cols.getAllPhysical())
        sample.insert(ColumnWithTypeAndName{cd.type->createColumn(), cd.type, cd.name});

    VectorWithMemoryTracking<Processors> arenas;
    auto make_filter = [&](bool with_key_range) -> FilterSortedStreamByRange *
    {
        Pipe pipe(std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(sample)));
        ASTPtr id_ast = make_intrusive<ASTIdentifier>("id");
        if (!with_key_range)
            id_ast->setAlias("id_alias");
        ASTPtr order_by = makeASTFunction("tuple", std::move(id_ast), make_intrusive<ASTIdentifier>("ts"));
        auto pk = KeyDescription::getKeyFromAST(order_by, cols, {}, context);
        addLayerRangeFilterToPipe(pipe, pk, borders, /*layer_index=*/1, /*in_reverse_order=*/false, makeMergeOrder(pk), context);


        arenas.push_back(Pipe::detachProcessors(std::move(pipe)));
        for (const auto & proc : arenas.back())
        {
            if (auto * f = dynamic_cast<FilterSortedStreamByRange *>(proc.get()))
                return f;
        }
        return nullptr;
    };

    auto * fast_filter = make_filter(/*with_key_range=*/true);
    auto * slow_filter = make_filter(/*with_key_range=*/false);
    ASSERT_NE(fast_filter, nullptr);
    ASSERT_NE(slow_filter, nullptr);
    ASSERT_TRUE(fast_filter->hasKeyRange());
    ASSERT_FALSE(slow_filter->hasKeyRange());

    constexpr size_t rows_per_chunk = 8192;
    constexpr size_t chunks_per_iter = 2000;
    constexpr size_t warmup_iters = 3;
    constexpr size_t measured_iters = 21;

    auto build_chunk = [&](UInt64 base_fp) -> Chunk
    {
        std::vector<std::pair<UInt64, UUID>> keys;
        keys.reserve(rows_per_chunk);
        auto ts_col = ColumnInt64::create(rows_per_chunk);
        auto v_col = ColumnFloat64::create(rows_per_chunk);
        for (size_t i = 0; i < rows_per_chunk; ++i)
        {
            keys.emplace_back(base_fp + (i / 64), u2);
            ts_col->getData()[i] = static_cast<Int64>(1700000000000LL + i);
            v_col->getData()[i] = static_cast<Float64>(i) * 0.25;
        }
        Columns c;
        c.push_back(makeTimeSeriesIdColumn(keys, /*extra_dict_entries=*/300));
        c.push_back(std::move(ts_col));
        c.push_back(std::move(v_col));
        Chunk ch(std::move(c), rows_per_chunk);
        attachMarkRangesInfo(ch, rows_per_chunk);
        return ch;
    };

    const Chunk pass_proto = build_chunk(/*base_fp=*/200);
    const Chunk drop_proto = build_chunk(/*base_fp=*/1200);
    const Chunk straddle_proto = build_chunk(/*base_fp=*/50);

    auto run_case = [&](const char * label, const Chunk & proto, size_t expected_rows_per_chunk)
    {
        std::vector<double> fast_ns_per_chunk;
        std::vector<double> slow_ns_per_chunk;
        fast_ns_per_chunk.reserve(measured_iters);
        slow_ns_per_chunk.reserve(measured_iters);

        for (size_t iter = 0; iter < warmup_iters + measured_iters; ++iter)
        {
            auto measure_one = [&](FilterSortedStreamByRange * filter) -> double
            {
                std::vector<Chunk> batch;
                batch.reserve(chunks_per_iter);
                for (size_t i = 0; i < chunks_per_iter; ++i)
                {
                    Chunk c(proto.getColumns(), proto.getNumRows());
                    c.getChunkInfos() = proto.getChunkInfos();
                    batch.push_back(std::move(c));
                }

                const auto t0 = std::chrono::steady_clock::now();
                size_t total_rows = 0;
                for (auto & c : batch)
                {
                    filter->transform(c);
                    total_rows += c.getNumRows();
                }
                const auto dt = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - t0).count();
                EXPECT_EQ(total_rows, chunks_per_iter * expected_rows_per_chunk);
                return static_cast<double>(dt) / static_cast<double>(chunks_per_iter);
            };

            double f_ns = 0.0;
            double s_ns = 0.0;
            if ((iter & 1u) == 0u)
            {
                f_ns = measure_one(fast_filter);
                s_ns = measure_one(slow_filter);
            }
            else
            {
                s_ns = measure_one(slow_filter);
                f_ns = measure_one(fast_filter);
            }

            if (iter >= warmup_iters)
            {
                fast_ns_per_chunk.push_back(f_ns);
                slow_ns_per_chunk.push_back(s_ns);
            }
        }

        std::sort(fast_ns_per_chunk.begin(), fast_ns_per_chunk.end());
        std::sort(slow_ns_per_chunk.begin(), slow_ns_per_chunk.end());
        auto pct = [](const std::vector<double> & v, double q) -> double
        {
            const size_t idx = std::min(v.size() - 1, static_cast<size_t>(q * static_cast<double>(v.size() - 1)));
            return v[idx];
        };

        std::cerr << "[microbench] " << label
                  << " fast_ns/chunk p50=" << pct(fast_ns_per_chunk, 0.50)
                  << " p95=" << pct(fast_ns_per_chunk, 0.95)
                  << " p99=" << pct(fast_ns_per_chunk, 0.99)
                  << " | legacy_ns/chunk p50=" << pct(slow_ns_per_chunk, 0.50)
                  << " p95=" << pct(slow_ns_per_chunk, 0.95)
                  << " p99=" << pct(slow_ns_per_chunk, 0.99)
                  << " | speedup_p50=" << (pct(slow_ns_per_chunk, 0.50) / pct(fast_ns_per_chunk, 0.50)) << "x\n";
    };

    run_case("AllPass(8192r,Tuple(UInt64,LC(UUID)))", pass_proto, rows_per_chunk);
    run_case("AllDropped(8192r,Tuple(UInt64,LC(UUID)))", drop_proto, 0);
    run_case("Straddles(8192r,Tuple(UInt64,LC(UUID)))", straddle_proto, rows_per_chunk - (50 * 64));
}
