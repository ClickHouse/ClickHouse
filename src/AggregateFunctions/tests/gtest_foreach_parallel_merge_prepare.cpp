#include <AggregateFunctions/Combinators/AggregateFunctionForEach.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Common/AlignedBuffer.h>
#include <Common/Arena.h>
#include <Common/ThreadPool.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>

#include <gtest/gtest.h>

#include <vector>

using namespace DB;

namespace
{

/// Records the places passed to each `parallelizeMergePrepare` call.
class RecordingPrepare final : public IAggregateFunctionDataHelper<UInt64, RecordingPrepare>
{
public:
    RecordingPrepare()
        : IAggregateFunctionDataHelper({DB::make_intrusive<DataTypeUInt64>()}, {}, DB::make_intrusive<DataTypeUInt64>())
    {
    }

    String getName() const override { return "recordingPrepare"; }
    bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr, const IColumn **, size_t, Arena *) const override { }
    void mergeImpl(AggregateDataPtr, ConstAggregateDataPtr, Arena *) const override { }
    void serialize(ConstAggregateDataPtr, WriteBuffer &, std::optional<size_t>) const override { }
    void deserialize(AggregateDataPtr, ReadBuffer &, std::optional<size_t>, Arena *) const override { }
    void insertResultInto(AggregateDataPtr, IColumn & to, Arena *) const override { to.insertDefault(); }

    bool isAbleToParallelizeMerge() const override { return true; }
    bool isParallelizeMergePrepareNeeded() const override { return true; }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool &, std::atomic<bool> &) const override
    {
        calls.push_back(places);
    }

    mutable std::vector<AggregateDataPtrs> calls;
};

}

TEST(AggregateFunctionForEachParallelMerge, PrepareOnlyTheDestinationElements)
{
    auto nested = std::make_shared<RecordingPrepare>();
    AggregateFunctionForEach for_each(nested, {DB::make_intrusive<DataTypeArray>(DB::make_intrusive<DataTypeUInt64>())}, {});
    Arena arena;

    AlignedBuffer dst_buf(for_each.sizeOfData(), for_each.alignOfData());
    AlignedBuffer src1_buf(for_each.sizeOfData(), for_each.alignOfData());
    AlignedBuffer src2_buf(for_each.sizeOfData(), for_each.alignOfData());
    AggregateDataPtr dst = dst_buf.data();
    AggregateDataPtr src1 = src1_buf.data();
    AggregateDataPtr src2 = src2_buf.data();
    for_each.create(dst);
    for_each.create(src1);
    for_each.create(src2);

    /// Rows `[1]` and `[1, 2]`.
    auto values = ColumnUInt64::create();
    values->insertValue(1);
    values->insertValue(1);
    values->insertValue(2);
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insertValue(1);
    offsets->insertValue(3);
    auto array = ColumnArray::create(std::move(values), std::move(offsets));
    const IColumn * columns[] = {array.get()};

    for_each.add(dst, columns, 0, &arena);
    for_each.add(src1, columns, 1, &arena);
    for_each.add(src2, columns, 1, &arena);

    ThreadPool pool(CurrentMetrics::end(), CurrentMetrics::end(), CurrentMetrics::end(), 4);
    std::atomic<bool> is_cancelled{false};
    AggregateDataPtrs places{dst, src1, src2};
    for_each.parallelizeMergePrepare(places, pool, is_cancelled);

    ASSERT_EQ(nested->calls.size(), 1);
    ASSERT_EQ(nested->calls[0].size(), 3);
    ASSERT_EQ(nested->calls[0][0], reinterpret_cast<AggregateFunctionForEachData *>(dst)->array_of_aggregate_datas);

    for_each.destroy(dst);
    for_each.destroy(src1);
    for_each.destroy(src2);
}
