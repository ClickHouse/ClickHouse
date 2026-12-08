#pragma once

#include <Columns/ColumnTuple.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeTuple.h>
#include <AggregateFunctions/IAggregateFunction.h>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace FailPoints
{
extern const char aggregate_function_state_transfer_throw_after_child[];
}

/** Adaptor for aggregate functions.
  * Adding -Tuple suffix to aggregate function
  *  will convert that aggregate function to a function, accepting Tuples,
  *  and applies aggregation for each element of the Tuple independently,
  *  returning a Tuple of aggregated values.
  *
  * Example: avgTuple of:
  *  (1, 2.0, 3.0),
  *  (3, 4.0, 5.0),
  *  (6, 7.0, 8.0)
  * will return:
  *  (avg(1,3,6), avg(2.0,4.0,7.0), avg(3.0,5.0,8.0))
  *
  * An aggregate function with several arguments takes one Tuple per argument, all of the same
  * size, and element i aggregates the i-th element of every tuple:
  *  corrTuple((x1, x2), (y1, y2)) returns (corr(x1, y1), corr(x2, y2)).
  *
  * Since each tuple element may have a different type, the factory resolves
  * a separate nested aggregate function instance per element.
  */
class AggregateFunctionTuple final : public IAggregateFunctionHelper<AggregateFunctionTuple>
{
private:
    /// One nested aggregate function per tuple element (may be different instantiations).
    VectorWithMemoryTracking<AggregateFunctionPtr> nested_functions;
    /// Precomputed byte offsets of each nested state within the aggregation data block.
    VectorWithMemoryTracking<size_t> state_offsets;
    size_t total_state_size = 0;
    size_t max_state_align = 1;
    size_t num_zero_sized_states = 0;
    String nested_func_name;

    /// Result type: a Tuple of the nested result types, preserving explicit element names.
    static DataTypePtr deriveResultType(
        const VectorWithMemoryTracking<AggregateFunctionPtr> & nested_functions,
        const DataTypes & arguments);

public:
    /// Receives one nested aggregate function per tuple element, resolved by the factory.
    AggregateFunctionTuple(
        const String & nested_name,
        VectorWithMemoryTracking<AggregateFunctionPtr> nested_functions_,
        const DataTypes & arguments,
        const Array & params);

    String getName() const override { return nested_func_name + "Tuple"; }

    bool isStateStorable() const override
    {
        return std::ranges::all_of(nested_functions, [](const auto & nested) { return nested->isStateStorable(); });
    }

    void cancelExecution() const override
    {
        for (const auto & nested : nested_functions)
            nested->cancelExecution();
    }

    void checkAllowedBySettings(const Settings & settings) const override
    {
        for (const auto & nested : nested_functions)
            nested->checkAllowedBySettings(settings);
    }

    bool isVersioned() const override;
    size_t getDefaultVersion() const override;
    size_t getVersionFromRevision(size_t revision) const override;
    DataTypePtr getStateType() const override;

    size_t sizeOfData() const override { return total_state_size; }
    size_t alignOfData() const override { return max_state_align; }

    void create(AggregateDataPtr __restrict place) const override;
    void destroy(AggregateDataPtr __restrict place) const noexcept override;
    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override;
    bool hasTrivialDestructor() const override;

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override;
    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override;
    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override;
    void addBatchSinglePlace( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override;
    void addBatchSinglePlaceNotNull( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override;
    /// Only if all nested functions have it: they are called with the same lookup table.
    [[nodiscard]] bool hasAddBatchLookupTable8() const override;
    void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * map,
        size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const override;
    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override;

    bool isParallelizeMergePrepareNeeded() const override;
    bool isAbleToParallelizeMerge() const override;
    size_t getEstimatedMergeWork(ConstAggregateDataPtr place) const override;
    size_t getStateBytesPerDistinctInput() const override;
    bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override;
    bool canOptimizeEqualKeysRanges() const override;
    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override;
    void mergeImpl(
        AggregateDataPtr __restrict place,
        ConstAggregateDataPtr rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override;
    void parallelizeMergeMulti(
        AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override;
    void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override;
    void mergeAndDestroyBatch(
        AggregateDataPtr * dst_places,
        AggregateDataPtr * rhs_places,
        size_t size,
        size_t offset,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override;

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override;
    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override;

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override;
    void insertMergeResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override;
    void rollbackInsertResult(ConstAggregateDataPtr __restrict place, IColumn & to) const noexcept override;

    bool allocatesMemoryInArena() const override;
    bool isState() const override;

    bool haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const override;
    DataTypePtr getNormalizedStateType() const override;

private:
    /// `transferred` counts the elements whose transfer returned, so a caller that catches can undo those.
    template <bool for_merge>
    void transferElements(AggregateDataPtr __restrict place, ColumnTuple & tuple_to, size_t & transferred, Arena * arena) const
    {
        for (; transferred < nested_functions.size(); ++transferred)
        {
            if constexpr (!for_merge)
            {
                /// Only past the first element, whose transfer returned, is there a completed child to undo.
                if (unlikely(transferred > 0))
                {
                    fiu_do_on(FailPoints::aggregate_function_state_transfer_throw_after_child,
                    {
                        throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected failure in AggregateFunctionTuple::insertResultInto");
                    });
                }
            }

            if constexpr (for_merge)
                nested_functions[transferred]->insertMergeResultInto(
                    place + state_offsets[transferred], tuple_to.getColumn(transferred), arena);
            else
                nested_functions[transferred]->insertResultInto(
                    place + state_offsets[transferred], tuple_to.getColumn(transferred), arena);
        }
    }

    template <bool for_merge>
    void insertResultIntoImpl(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const
    {
        auto & tuple_to = assert_cast<ColumnTuple &>(to);
        size_t transferred = 0;

        if constexpr (!for_merge)
        {
            /// An element that is not a state aliases nothing and need not be atomic.
            if (isState())
            {
                try
                {
                    transferElements<false>(place, tuple_to, transferred, arena);
                }
                catch (...)
                {
                    for (size_t j = transferred; j > 0; --j)
                    {
                        const size_t i = j - 1;
                        nested_functions[i]->rollbackInsertResult(place + state_offsets[i], tuple_to.getColumn(i));
                    }
                    throw;
                }

                return;
            }
        }

        transferElements<for_merge>(place, tuple_to, transferred, arena);
    }

    /// Shared implementation of the batch add overrides. Hoists the per-element column pointers, so
    /// no per-row unwrapping work remains in the row loop.
    /// `get_place` returns the aggregation state for a row, or nullptr when the row has none.
    /// The elements without sparse columns are passed to the nested functions for the whole batch by
    /// `add_nested_batch(nested_function, state_offset, nested_columns)`, which calls
    /// the batch method of the nested function corresponding to the caller. This way the nested functions process
    /// the batch at once (for example, -Distinct over a `Variant` argument passes the new rows to the conversion together).
    template <bool has_null_map, bool all_places_are_non_null, typename GetPlace, typename AddNestedBatch>
    void addBatchImpl(
        size_t row_begin,
        size_t row_end,
        const IColumn ** columns,
        const UInt8 * null_map,
        ssize_t if_argument_pos,
        Arena * arena,
        GetPlace && get_place,
        AddNestedBatch && add_nested_batch) const;
};

}
