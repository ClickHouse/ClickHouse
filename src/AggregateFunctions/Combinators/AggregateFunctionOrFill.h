#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/Combinators/AggregateFunctionNull.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Common/memory.h>
#include <Common/PODArray.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNullable.h>

#include <algorithm>
#include <cstring>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
}

/**
  * -OrDefault and -OrNull combinators for aggregate functions.
  * If there are no input values, return NULL or a default value, accordingly.
  * Use a single additional byte of data after the nested function data:
  * 0 means there was no input, 1 means there was some.
  */
template <bool UseNull>
class AggregateFunctionOrFill final : public IAggregateFunctionHelper<AggregateFunctionOrFill<UseNull>>
{
private:
    AggregateFunctionPtr nested_function;

    size_t size_of_data;
    InputPresenceTracking input_presence_tracking;

    bool inner_nullable;
    bool result_is_nullable;
    VectorWithMemoryTracking<size_t> nested_if_argument_positions;
    bool nested_if_has_only_null_condition;

    UInt8 & inputPresence(AggregateDataPtr place) const
    {
        return *reinterpret_cast<UInt8 *>(place + size_of_data);
    }


    bool isNestedRowAccepted(const IColumn ** columns, size_t row_num) const
    {
        if (nested_if_has_only_null_condition)
            return false;

        for (auto position : nested_if_argument_positions)
            if (!assert_cast<const ColumnUInt8 &>(*columns[position]).getData()[row_num])
                return false;
        return true;
    }

    const UInt8 * getNestedIfFlags(
        const IColumn ** columns, size_t row_begin, size_t row_end, PaddedPODArray<UInt8> & combined_flags) const
    {
        if (nested_if_argument_positions.empty() || row_begin == row_end)
            return nullptr;

        if (nested_if_has_only_null_condition)
        {
            combined_flags.resize_fill(row_end - row_begin);
            return combined_flags.data();
        }

        /// Returned flags start at `row_begin`, so a short window update does not allocate for the preceding rows.
        const auto * flags = assert_cast<const ColumnUInt8 &>(*columns[nested_if_argument_positions.front()]).getData().data() + row_begin;
        if (nested_if_argument_positions.size() == 1)
            return flags;

        combined_flags.resize(row_end - row_begin);
        memcpy(combined_flags.data(), flags, row_end - row_begin);
        for (size_t arg = 1; arg < nested_if_argument_positions.size(); ++arg)
        {
            flags = assert_cast<const ColumnUInt8 &>(*columns[nested_if_argument_positions[arg]]).getData().data() + row_begin;
            for (size_t row = 0; row < row_end - row_begin; ++row)
                combined_flags[row] = combined_flags[row] && flags[row];
        }
        return combined_flags.data();
    }

    void setFlagIfAnyRowAccepted(
        AggregateDataPtr place, const IColumn ** columns, size_t row_begin, size_t row_end,
        const UInt8 * null_map, ssize_t if_argument_pos) const
    {
        if (row_begin == row_end)
            return;

        PaddedPODArray<UInt8> combined_flags;
        const auto * nested_flags = getNestedIfFlags(columns, row_begin, row_end, combined_flags);
        const auto * flags = if_argument_pos >= 0 ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() : nullptr;
        if (!nested_flags && !flags && !null_map)
        {
            place[size_of_data] = 1;
            return;
        }

        for (size_t row = row_begin; row < row_end; ++row)
        {
            if ((!nested_flags || nested_flags[row - row_begin]) && (!flags || flags[row]) && (!null_map || !null_map[row]))
            {
                place[size_of_data] = 1;
                break;
            }
        }
    }

public:
    AggregateFunctionOrFill(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : IAggregateFunctionHelper<AggregateFunctionOrFill>{arguments, params, createResultType(nested_function_->getResultType())}
        , nested_function{nested_function_}
        , size_of_data{nested_function->sizeOfData()}
        , input_presence_tracking{nested_function->getInputPresenceTracking()}
        , inner_nullable{nested_function->getResultType()->isNullable()}
        , result_is_nullable{createResultType(nested_function_->getResultType())->isNullable()}
        , nested_if_argument_positions{nested_function->getIfArgumentPositions()}
        , nested_if_has_only_null_condition{std::any_of(
            nested_if_argument_positions.begin(), nested_if_argument_positions.end(),
            [&](size_t position)
            {
                return arguments[position]->onlyNull();
            })}
    {
    }

    [[nodiscard]] String getName() const override
    {
        if constexpr (UseNull)
            return nested_function->getName() + "OrNull";
        else
            return nested_function->getName() + "OrDefault";
    }

    [[nodiscard]] bool canMergeStateFromDifferentVariant(const IAggregateFunction & rhs) const override
    {
        if (!this->haveSameDefinition(rhs))
            return false;

        auto rhs_nested = rhs.getNestedFunction();
        chassert(rhs_nested != nullptr);

        return nested_function->canMergeStateFromDifferentVariant(*rhs_nested);
    }

    void mergeStateFromDifferentVariant(
        AggregateDataPtr __restrict place, const IAggregateFunction & rhs, ConstAggregateDataPtr rhs_place, Arena * arena) const override
    {
        auto rhs_nested = rhs.getNestedFunction();
        chassert(rhs_nested != nullptr);

        if (input_presence_tracking == InputPresenceTracking::State)
        {
            nested_function->mergeWithInputPresence(
                place, *rhs_nested, rhs_place, arena, inputPresence(place), rhs_place[rhs_nested->sizeOfData()]);
            return;
        }

        nested_function->mergeStateFromDifferentVariant(place, *rhs_nested, rhs_place, arena);

        const size_t rhs_size_of_data = rhs_nested->sizeOfData();
        place[size_of_data] |= rhs_place[rhs_size_of_data];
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

    [[nodiscard]] bool isState() const override
    {
        return nested_function->isState();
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
        /// Pad to alignment so that arrays of states (e.g. in -ForEach) keep each element aligned.
        return ::Memory::alignUp(size_of_data + sizeof(char), alignOfData());
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return nested_function->alignOfData();
    }

    void create(AggregateDataPtr __restrict place) const override
    {
        nested_function->create(place);
        place[size_of_data] = 0;
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        nested_function->destroy(place);
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        nested_function->destroyUpToState(place);
    }

    void add(
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        size_t row_num,
        Arena * arena) const override
    {
        if (input_presence_tracking != InputPresenceTracking::Arguments)
        {
            nested_function->addWithInputPresence(place, columns, row_num, arena, inputPresence(place));
            return;
        }

        nested_function->add(place, columns, row_num, arena);
        if (isNestedRowAccepted(columns, row_num))
            place[size_of_data] = 1;
    }

    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if (input_presence_tracking != InputPresenceTracking::Arguments)
        {
            IAggregateFunctionHelper<AggregateFunctionOrFill>::addBatch(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (flags[i] && places[i])
                    add(places[i] + place_offset, columns, i, arena);
            }
        }
        else
        {
            PaddedPODArray<UInt8> combined_flags;
            const auto * flags = getNestedIfFlags(columns, row_begin, row_end, combined_flags);
            nested_function->addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            for (size_t i = row_begin; i < row_end; ++i)
                if (places[i] && (!flags || flags[i - row_begin]))
                    (places[i] + place_offset)[size_of_data] = 1;
        }
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if (input_presence_tracking != InputPresenceTracking::Arguments)
        {
            IAggregateFunctionHelper<AggregateFunctionOrFill>::addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (flags[i])
                    add(places[i] + place_offset, columns, i, arena);
            }
        }
        else
        {
            PaddedPODArray<UInt8> combined_flags;
            const auto * flags = getNestedIfFlags(columns, row_begin, row_end, combined_flags);
            nested_function->addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            for (size_t i = row_begin; i < row_end; ++i)
                if (!flags || flags[i - row_begin])
                    (places[i] + place_offset)[size_of_data] = 1;
        }
    }

    void addBatchSinglePlace( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if (input_presence_tracking != InputPresenceTracking::Arguments)
        {
            IAggregateFunctionHelper<AggregateFunctionOrFill>::addBatchSinglePlace(
                row_begin, row_end, place, columns, arena, if_argument_pos);
            return;
        }

        nested_function->addBatchSinglePlace(row_begin, row_end, place, columns, arena, if_argument_pos);
        setFlagIfAnyRowAccepted(place, columns, row_begin, row_end, nullptr, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if (input_presence_tracking != InputPresenceTracking::Arguments)
        {
            IAggregateFunctionHelper<AggregateFunctionOrFill>::addBatchSinglePlaceNotNull(
                row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
            return;
        }

        nested_function->addBatchSinglePlaceNotNull(row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
        setFlagIfAnyRowAccepted(place, columns, row_begin, row_end, null_map, if_argument_pos);
    }

    void mergeImpl(
        AggregateDataPtr __restrict place,
        ConstAggregateDataPtr rhs,
        Arena * arena) const override
    {
        if (input_presence_tracking == InputPresenceTracking::State)
        {
            nested_function->mergeWithInputPresence(place, *nested_function, rhs, arena, inputPresence(place), rhs[size_of_data]);
            return;
        }

        nested_function->merge(place, rhs, arena);
        place[size_of_data] |= rhs[size_of_data];
    }

    /// State-selecting combinators must update admission together with each nested merge.
    [[nodiscard]] bool isAbleToParallelizeMerge() const override
    {
        return input_presence_tracking != InputPresenceTracking::State && nested_function->isAbleToParallelizeMerge();
    }
    [[nodiscard]] bool isParallelizeMergePrepareNeeded() const override { return nested_function->isParallelizeMergePrepareNeeded(); }
    [[nodiscard]] size_t getEstimatedMergeWork(ConstAggregateDataPtr place) const override { return nested_function->getEstimatedMergeWork(place); }
    [[nodiscard]] size_t getStateBytesPerDistinctInput() const override { return nested_function->getStateBytesPerDistinctInput(); }

    bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override
    {
        return nested_function->isLargeMergePair(place, rhs);
    }
    [[nodiscard]] bool canOptimizeEqualKeysRanges() const override { return nested_function->canOptimizeEqualKeysRanges(); }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override
    {
        nested_function->parallelizeMergePrepare(places, thread_pool, is_cancelled);
    }

    void mergeImpl(
        AggregateDataPtr __restrict place,
        ConstAggregateDataPtr rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override
    {
        if (input_presence_tracking == InputPresenceTracking::State)
        {
            nested_function->mergeWithInputPresence(place, *nested_function, rhs, arena, inputPresence(place), rhs[size_of_data]);
            return;
        }

        nested_function->merge(place, rhs, thread_pool, is_cancelled, arena);
        place[size_of_data] |= rhs[size_of_data];
    }

    void parallelizeMergeMulti(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        if (input_presence_tracking == InputPresenceTracking::State)
        {
            for (size_t i = 1; i < places.size(); ++i)
                mergeImpl(places[0], places[i], arena);
            return;
        }

        for (size_t i = 1; i < places.size(); ++i)
            places[0][size_of_data] |= places[i][size_of_data];

        nested_function->parallelizeMergeMulti(places, thread_pool, is_cancelled, arena);
    }

    void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        ThreadPool & thread_pool,
        std::atomic<bool> & is_cancelled,
        Arena * arena) const override
    {
        if (input_presence_tracking == InputPresenceTracking::State)
        {
            IAggregateFunctionHelper<AggregateFunctionOrFill>::mergeBatch(
                row_begin, row_end, places, place_offset, rhs, thread_pool, is_cancelled, arena);
            return;
        }

        nested_function->mergeBatch(row_begin, row_end, places, place_offset, rhs, thread_pool, is_cancelled, arena);
        for (size_t i = row_begin; i < row_end; ++i)
            if (places[i])
                (places[i] + place_offset)[size_of_data] |= rhs[i][size_of_data];
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        nested_function->serialize(place, buf, version);

        writeChar(place[size_of_data], buf);
    }

    [[nodiscard]] std::optional<size_t> getSerializedSizeBound(std::optional<size_t> version) const override
    {
        if (auto nested_bound = nested_function->getSerializedSizeBound(version))
            return *nested_bound + sizeof(char);
        return std::nullopt;
    }

    char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> version) const override
    {
        dst = nested_function->serializeToMemory(place, dst, version);
        writeBinary(place[size_of_data], dst);
        return dst;
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        nested_function->deserialize(place, buf, version, arena);

        readChar(place[size_of_data], buf);
    }

    static DataTypePtr createResultType(const DataTypePtr & inner_type_)
    {
        if constexpr (UseNull)
        {
            // -OrNull

            if (inner_type_->isNullable())
                return inner_type_;

            if (!inner_type_->canBeInsideNullable())
                return inner_type_;

            return std::make_shared<DataTypeNullable>(inner_type_);
        }
        else
        {
            // -OrDefault

            return inner_type_;
        }
    }

    template <bool merge>
    void insertResultIntoImpl(
        AggregateDataPtr __restrict place,
        IColumn & to,
        Arena * arena) const
    {
        if (place[size_of_data])
        {
            if constexpr (UseNull)
            {
                // -OrNull

                if (!result_is_nullable || inner_nullable)
                {
                    if constexpr (merge)
                        nested_function->insertMergeResultInto(place, to, arena);
                    else
                        nested_function->insertResultInto(place, to, arena);
                }
                else
                {
                    ColumnNullable & col = typeid_cast<ColumnNullable &>(to);

                    col.getNullMapColumn().insertDefault();
                    /// The null map entry is this call's own, and the nested transfer restores the nested
                    /// column itself when it throws, so only the entry has to go.
                    try
                    {
                        if constexpr (merge)
                            nested_function->insertMergeResultInto(place, col.getNestedColumn(), arena);
                        else
                            nested_function->insertResultInto(place, col.getNestedColumn(), arena);
                    }
                    catch (...)
                    {
                        col.getNullMapColumn().getData().pop_back();
                        throw;
                    }
                }
            }
            else
            {
                // -OrDefault
                if constexpr (merge)
                    nested_function->insertMergeResultInto(place, to, arena);
                else
                    nested_function->insertResultInto(place, to, arena);
            }
        }
        else if (nested_function->isState())
        {
            /// Mirror the flag-set branch for State-nested combinators: routing
            /// flag-unset rows through `to.insertDefault()` would call
            /// `ColumnAggregateFunction::ensureOwnership()` on the inner column and
            /// reset its `src`, leaving subsequent flag-set rows pushing externally-
            /// owned state pointers without `src` protection (double-destroy under
            /// `MemorySanitizer`, issue #105462). The state at `place` is already
            /// default-initialized by `create()` above, so it is safe to forward.
            if constexpr (UseNull)
            {
                if (!result_is_nullable || inner_nullable)
                {
                    if constexpr (merge)
                        nested_function->insertMergeResultInto(place, to, arena);
                    else
                        nested_function->insertResultInto(place, to, arena);
                }
                else
                {
                    ColumnNullable & col = typeid_cast<ColumnNullable &>(to);
                    col.getNullMapColumn().getData().push_back(static_cast<UInt8>(1));
                    try
                    {
                        if constexpr (merge)
                            nested_function->insertMergeResultInto(place, col.getNestedColumn(), arena);
                        else
                            nested_function->insertResultInto(place, col.getNestedColumn(), arena);
                    }
                    catch (...)
                    {
                        col.getNullMapColumn().getData().pop_back();
                        throw;
                    }
                }
            }
            else
            {
                if constexpr (merge)
                    nested_function->insertMergeResultInto(place, to, arena);
                else
                    nested_function->insertResultInto(place, to, arena);
            }
        }
        else if (this->result_type->isDefaultInsertTrivial())
            to.insertDefault();
        else
            this->result_type->insertDefaultInto(to);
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
        /// The flag-unset branches are indistinguishable from the appended row alone: with a state-nested
        /// function they alias like the flag-set branch, otherwise they append a default `to` owns.
        if (!place[size_of_data] && !nested_function->isState())
        {
            to.popBack(1);
            return;
        }

        if constexpr (UseNull)
        {
            if (!result_is_nullable || inner_nullable)
            {
                nested_function->rollbackInsertResult(place, to);
            }
            else
            {
                ColumnNullable & col = typeid_cast<ColumnNullable &>(to);
                col.getNullMapColumn().getData().pop_back();
                nested_function->rollbackInsertResult(place, col.getNestedColumn());
            }
        }
        else
        {
            nested_function->rollbackInsertResult(place, to);
        }
    }

    [[nodiscard]] AggregateFunctionPtr getNestedFunction() const override { return nested_function; }

    /// After `Nullable(Tuple)` was introduced, Tuple's `canBeInsideNullable` now returns true,
    /// which changed the default null adapter for Tuple-returning functions:
    ///   - single-arg: from `<false, false>` to `<true, true>` (flag byte added to serialization).
    ///   - multi-arg: from `<false, true>` to `<true, true>` (flag byte was already present).
    /// Only single-arg functions are affected because the multi-arg (variadic) Null combinator
    /// always serialized the flag byte unconditionally, so its serialization format did not change.
    /// Only OrDefault is affected. OrNull also has no backward compat concern since it
    /// didn't work for Tuple-returning functions before `Nullable(Tuple)` was introduced.
    /// Currently, the only single-arg Tuple-returning aggregate function is `sumCount`.
    /// We hardcode the check for `sumCount` rather than matching all single-arg Tuple-returning
    /// functions, so that future functions with the same shape get the correct new behavior
    /// (`<true, true>`) by default and are not silently forced into the legacy adapter.
    [[nodiscard]] AggregateFunctionPtr getOwnNullAdapter(
        const AggregateFunctionPtr & nested_function_,
        const DataTypes & arguments,
        const Array & params,
        const AggregateFunctionProperties & /*properties*/) const override
    {
        if constexpr (!UseNull) /// OrDefault only
        {
            if (nested_function->getName() == "sumCount")
                return std::make_shared<AggregateFunctionNullUnary<false, false>>(nested_function_, arguments, params);
        }
        return nullptr;
    }
};

}
