#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Defines.h>
#include <DataTypes/DataTypeArray.h>
#include <Common/FailPoint.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/memory.h>
#include <base/arithmeticOverflow.h>

#include <bit>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace FailPoints
{
extern const char aggregate_function_state_transfer_throw[];
}

template <typename Key>
class AggregateFunctionResample : public IAggregateFunctionHelper<AggregateFunctionResample<Key>>
{
protected:
    /// Sanity threshold to avoid creation of too large arrays. The choice of this number is arbitrary.
    static constexpr size_t max_elements = 1048576;

    /// Sanity threshold for the total size of the state. Nested Resample combinators multiply
    /// the sizes, and a product that avoids the overflow check can still be absurdly large:
    /// the allocator treats sizes of 2^63 and more as a logical error, and anything close
    /// to this threshold could never be allocated anyway.
    static constexpr size_t max_state_size = 1ULL << 40;

    AggregateFunctionPtr nested_function;

    size_t last_col;

    Key begin;
    Key end;
    size_t step;

    size_t total;
    size_t align_of_data;
    size_t size_of_data;

    using Base = IAggregateFunctionHelper<AggregateFunctionResample<Key>>;

    static Key readKey(const IColumn & column, size_t row)
    {
        if constexpr (std::is_signed_v<Key>)
            return column.getInt(row);
        else
            return column.getUInt(row);
    }

    /// Use the scalar accessor for other representations, such as `DateTime64`.
    template <typename F>
    static bool withKeys(const IColumn & column, F && visit)
    {
        auto try_column = [&]<typename UInt>()
        {
            using T = std::conditional_t<std::is_signed_v<Key>, std::make_signed_t<UInt>, UInt>;
            if (const auto * keys = typeid_cast<const ColumnVector<T> *>(&column))
            {
                visit(keys->getData().data());
                return true;
            }
            return false;
        };

        return try_column.template operator()<UInt8>() || try_column.template operator()<UInt16>()
            || try_column.template operator()<UInt32>() || try_column.template operator()<UInt64>();
    }

public:
    AggregateFunctionResample(
        AggregateFunctionPtr nested_function_,
        Key begin_,
        Key end_,
        size_t step_,
        const DataTypes & arguments,
        const Array & params)
        : Base{arguments, params, createResultType(nested_function_)}
        , nested_function{nested_function_}
        , last_col{arguments.size() - 1}
        , begin{begin_}
        , end{end_}
        , step{step_}
        , total{0}
        , align_of_data{nested_function->alignOfData()}
        , size_of_data{::Memory::alignUp(nested_function->sizeOfData(), align_of_data)}
    {
        // notice: argument types has been checked before
        if (step == 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The step given in function {} should not be zero", getName());

        if (end < begin)
            total = 0;
        else
        {
            Key dif;
            size_t sum = 0;
            if (common::subOverflow(end, begin, dif)
                || common::addOverflow(static_cast<size_t>(dif), step, sum))
            {
                throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Overflow in internal computations in function {}. "
                    "Too large arguments", getName());
            }

            total = (sum - 1) / step; // total = (end - begin + step - 1) / step
        }

        /// A state of an empty range holds no nested state and serializes to zero bytes, and a column of
        /// states is read back one state at a time with no length in front of any of them.
        if (total == 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The range given in function {} is empty", getName());

        if (total > max_elements)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "The range given in function {} contains too many elements",
                    getName());
    }

    [[nodiscard]] String getName() const override
    {
        return nested_function->getName() + "Resample";
    }

    [[nodiscard]] bool isState() const override
    {
        return nested_function->isState();
    }

    [[nodiscard]] bool isVersioned() const override
    {
        return nested_function->isVersioned();
    }

    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override
    {
        return nested_function->getVersionFromRevision(revision);
    }

    [[nodiscard]] size_t getDefaultVersion() const override
    {
        return nested_function->getDefaultVersion();
    }

    [[nodiscard]] DataTypePtr getStateType() const override
    {
        return this->getStateTypeWithVersionOf(*nested_function);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override
    {
        return nested_function->allocatesMemoryInArena();
    }

    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return nested_function->hasTrivialDestructor();
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        /// Nested Resample combinators multiply the sizes, and every layer is only checked against
        /// `max_elements` on its own, so the product can wrap around or exceed any sane allocation.
        size_t result = 0;
        if (common::mulOverflow(total, size_of_data, result) || result > max_state_size)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                "Overflow in internal computations in function {}. The state is too large", getName());
        return result;
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return align_of_data;
    }

    void create(AggregateDataPtr __restrict place) const override
    {
        nested_function->createNestedStates(place, total, size_of_data);
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        for (size_t i = 0; i < total; ++i)
            nested_function->destroy(place + i * size_of_data);
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        for (size_t i = 0; i < total; ++i)
            nested_function->destroyUpToState(place + i * size_of_data);
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        const Key key = readKey(*columns[last_col], row_num);
        if (key < begin || key >= end)
            return;

        size_t pos = (key - begin) / step;

        nested_function->add(place + pos * size_of_data, columns, row_num, arena);
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t first, size_t last, AggregateDataPtr * places, size_t offset,
        const IColumn ** columns, Arena * arena, ssize_t filter = -1) const override
    {
        auto batch = [&](const auto * keys)
        {
            const auto * nested = nested_function.get();
            const auto lower = begin;
            const auto upper = end;
            const size_t stride = size_of_data;
            size_t row = first;

            /// Batch hashing pays off for distinct counts even with gaps. Other functions
            /// get only the contiguous prefix. A slice would need unused pointers before first.
            const bool batch_distinct = nested->getStateBytesPerDistinctInput() != 0;
            if (first == 0 && (batch_distinct || last <= DEFAULT_BLOCK_SIZE))
            {
                PODArrayWithStackMemory<AggregateDataPtr, 4096> targets;
                targets.resize(last);
                for (; row < last; ++row)
                {
                    if (keys[row] < lower || keys[row] >= upper)
                        break;
                    targets[row] = places[row] + (keys[row] - lower) * stride;
                }
                if (row < last && batch_distinct)
                {
                    for (; row < last; ++row)
                    {
                        const auto key = keys[row];
                        targets[row] = key >= lower && key < upper ? places[row] + (key - lower) * stride : nullptr;
                    }
                    nested->addBatch(0, last, targets.data(), offset, columns, arena);
                    return;
                }
                if (row)
                    nested->addBatchWithNonNullPlaces(0, row, targets.data(), offset, columns, arena);
                if (row == last)
                    return;
            }

            /// Check 64 keys at once to avoid an unpredictable branch per row.
            /// Visit matching rows in order for aggregates such as `groupArray`.
            const auto add_row = nested->getAddressOfAddFunction();
            auto add_match = [&](size_t i)
            {
                add_row(nested, places[i] + offset + (keys[i] - lower) * stride, columns, i, arena);
            };
            for (; last - row >= 64; row += 64)
            {
                UInt8 matches[64];
                for (size_t j = 0; j < 64; ++j)
                    matches[j] = keys[row + j] >= lower && keys[row + j] < upper;
                for (UInt64 mask = bytes64MaskToBits64Mask(matches); mask; mask &= mask - 1)
                    add_match(row + std::countr_zero(mask));
            }
            for (; row < last; ++row)
                if (keys[row] >= lower && keys[row] < upper)
                    add_match(row);
        };

        if (first == last || step != 1 || filter >= 0 || !withKeys(*columns[last_col], batch))
            Base::addBatchWithNonNullPlaces(first, last, places, offset, columns, arena, filter);
    }

    void addBatchSinglePlace( /// NOLINT
        size_t first, size_t last, AggregateDataPtr place, const IColumn ** columns, Arena * arena, ssize_t filter = -1) const override
    {
        auto batch = [&](const auto * keys)
        {
            const auto * nested = nested_function.get();
            const auto add_row = nested->getAddressOfAddFunction();
            const auto lower = begin;
            const auto upper = end;
            const auto stride = size_of_data;
            for (size_t i = first; i < last; ++i)
                if (keys[i] >= lower && keys[i] < upper)
                    add_row(nested, place + (keys[i] - lower) * stride, columns, i, arena);
        };
        if (first == last || step != 1 || filter >= 0 || !withKeys(*columns[last_col], batch))
            Base::addBatchSinglePlace(first, last, place, columns, arena, filter);
    }

    virtual void addBatchNotNull(
        size_t first, size_t last, AggregateDataPtr * places, size_t offset,
        const IColumn ** columns, Arena * arena, const UInt8 * nulls) const
    {
        for (size_t i = first; i < last; ++i)
            if (!nulls[i])
                add(places[i] + offset, columns, i, arena);
    }

    [[nodiscard]] AggregateFunctionPtr
    getOwnNullAdapter(const AggregateFunctionPtr & self, const DataTypes & types, const Array & params, const AggregateFunctionProperties &)
        const override;

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        for (size_t i = 0; i < total; ++i)
            nested_function->merge(place + i * size_of_data, rhs + i * size_of_data, arena);
    }

    [[nodiscard]] bool isParallelizeMergePrepareNeeded() const override { return nested_function->isParallelizeMergePrepareNeeded(); }
    [[nodiscard]] bool isAbleToParallelizeMerge() const override { return nested_function->isAbleToParallelizeMerge(); }

    bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override
    {
        /// The whole state with all its buckets is deferred as one unit (the deferred pointers are later passed
        /// to `parallelizeMergeMulti` of this function), so it is large as soon as one bucket pair is.
        for (size_t i = 0; i < total; ++i)
            if (nested_function->isLargeMergePair(place + i * size_of_data, rhs + i * size_of_data))
                return true;
        return false;
    }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override
    {
        AggregateDataPtrs nested_places(places.size());
        for (size_t i = 0; i < total; ++i)
        {
            for (size_t p = 0; p < places.size(); ++p)
                nested_places[p] = places[p] + i * size_of_data;
            nested_function->parallelizeMergePrepare(nested_places, thread_pool, is_cancelled);
        }
    }

    void mergeImpl(
        AggregateDataPtr __restrict place,
        ConstAggregateDataPtr rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override
    {
        for (size_t i = 0; i < total; ++i)
            nested_function->merge(place + i * size_of_data, rhs + i * size_of_data, thread_pool, is_cancelled, arena);
    }

    void parallelizeMergeMulti(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        AggregateDataPtrs nested_places(places.size());
        for (size_t i = 0; i < total; ++i)
        {
            if (is_cancelled.load(std::memory_order_seq_cst))
                return;
            for (size_t p = 0; p < places.size(); ++p)
                nested_places[p] = places[p] + i * size_of_data;
            nested_function->parallelizeMergeMulti(nested_places, thread_pool, is_cancelled, arena);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        for (size_t i = 0; i < total; ++i)
            nested_function->serialize(place + i * size_of_data, buf, version);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        for (size_t i = 0; i < total; ++i)
            nested_function->deserialize(place + i * size_of_data, buf, version, arena);
    }

    static DataTypePtr createResultType(const AggregateFunctionPtr & nested_function_)
    {
        return make_intrusive<DataTypeArray>(nested_function_->getResultType());
    }

    /// `transferred` counts the buckets whose transfer returned, so a caller that catches can undo those.
    template <bool merge>
    void transferBuckets(AggregateDataPtr __restrict place, ColumnArray & col, size_t & transferred, Arena * arena) const
    {
        for (; transferred < total; ++transferred)
        {
            if constexpr (merge)
                nested_function->insertMergeResultInto(place + transferred * size_of_data, col.getData(), arena);
            else
                nested_function->insertResultInto(place + transferred * size_of_data, col.getData(), arena);
        }

        if constexpr (!merge)
        {
            fiu_do_on(FailPoints::aggregate_function_state_transfer_throw,
            {
                throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED, "Injected failure in AggregateFunctionResample::insertResultInto");
            });
        }

        auto & col_offsets = assert_cast<ColumnArray::ColumnOffsets &>(col.getOffsetsColumn());
        col_offsets.getData().push_back(col.getData().size());
    }

    template <bool merge>
    void insertResultIntoImpl(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const
    {
        auto & col = assert_cast<ColumnArray &>(to);
        size_t transferred = 0;

        if constexpr (!merge)
        {
            /// A nested function that is not a state aliases nothing and need not be atomic.
            if (nested_function->isState())
            {
                const size_t offsets_before = assert_cast<ColumnArray::ColumnOffsets &>(col.getOffsetsColumn()).size();

                try
                {
                    transferBuckets<false>(place, col, transferred, arena);
                }
                catch (...)
                {
                    auto & col_offsets = assert_cast<ColumnArray::ColumnOffsets &>(col.getOffsetsColumn());
                    col_offsets.getData().resize_assume_reserved(offsets_before);
                    for (size_t i = transferred; i > 0; --i)
                        nested_function->rollbackInsertResult(place + (i - 1) * size_of_data, col.getData());
                    throw;
                }

                return;
            }
        }

        transferBuckets<merge>(place, col, transferred, arena);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        insertResultIntoImpl<false>(place, to, arena);
    }

    void insertMergeResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        insertResultIntoImpl<true>(place, to, arena);
    }

    void rollbackInsertResult(ConstAggregateDataPtr __restrict place, IColumn & to) const noexcept override
    {
        auto & col = assert_cast<ColumnArray &>(to);
        auto & col_offsets = assert_cast<ColumnArray::ColumnOffsets &>(col.getOffsetsColumn());

        col_offsets.getData().resize_assume_reserved(col_offsets.size() - 1);
        for (size_t i = total; i > 0; --i)
            nested_function->rollbackInsertResult(place + (i - 1) * size_of_data, col.getData());
    }

    [[nodiscard]] AggregateFunctionPtr getNestedFunction() const override { return nested_function; }
};

}
