#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsCommon.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <base/find_symbols.h>

#include <array>
#include <cstring>

#include "config.h"

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/IRBuilder.h>
#    include <DataTypes/Native.h>
#endif

namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


/// This class implements a wrapper around an aggregate function. Despite its name,
/// this is an adapter. It is used to handle aggregate functions that are called with
/// at least one nullable argument. It implements the logic according to which any
/// row that contains at least one NULL is skipped.

/// If all rows had NULL, the behaviour is determined by "result_is_nullable" template parameter.
///  true - return NULL; false - return value from empty aggregation state of nested function.

/// When serialize_flag is set to true, the flag about presence of values is serialized
///  regardless to the "result_is_nullable" even if it's unneeded - for protocol compatibility.

template <bool result_is_nullable, bool serialize_flag, typename Derived>
class AggregateFunctionNullBase : public IAggregateFunctionHelper<Derived>
{
protected:
    const AggregateFunctionPtr nested_function;
    const size_t prefix_size;

    /** In addition to data for nested aggregate function, we keep a flag
      *  indicating - was there at least one non-NULL value accumulated.
      * In case of no not-NULL values, the function will return NULL.
      *
      * We use prefix_size bytes for flag to satisfy the alignment requirement of nested state.
      */

    AggregateDataPtr nestedPlace(AggregateDataPtr __restrict place) const noexcept
    {
        if constexpr (result_is_nullable)
            return place + prefix_size;
        else
            return place;
    }

    ConstAggregateDataPtr nestedPlace(ConstAggregateDataPtr __restrict place) const noexcept
    {
        if constexpr (result_is_nullable)
            return place + prefix_size;
        else
            return place;
    }

    static void initFlag(AggregateDataPtr __restrict place) noexcept
    {
        if constexpr (result_is_nullable)
            place[0] = 0;
    }

    static void setFlag(AggregateDataPtr __restrict place) noexcept
    {
        if constexpr (result_is_nullable)
            place[0] = 1;
    }

    static bool getFlag(ConstAggregateDataPtr __restrict place) noexcept
    {
        if constexpr (result_is_nullable)
            return place[0];
        else
            return true;
    }

public:
    AggregateFunctionNullBase(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : IAggregateFunctionHelper<Derived>(arguments, params, createResultType(nested_function_))
        , nested_function{nested_function_}
        , prefix_size(result_is_nullable ? nested_function->alignOfData() : 0)
    {
    }

    [[nodiscard]] String getName() const override
    {
        /// This is just a wrapper. The function for Nullable arguments is named the same as the nested function itself.
        return nested_function->getName();
    }

    static DataTypePtr createResultType(const AggregateFunctionPtr & nested_function_)
    {
        if constexpr (result_is_nullable)
            return makeNullable(nested_function_->getResultType());
        else
            return nested_function_->getResultType();
    }

    void create(AggregateDataPtr __restrict place) const override
    {
        initFlag(place);
        nested_function->create(nestedPlace(place));
    }

    /// `count` is the number of non-NULL rows: none means no value was seen, and the state stays as created.
    void setSumAndCount(AggregateDataPtr __restrict place, const Field & sum, UInt64 count) const override
    {
        if (count == 0)
            return;
        setFlag(place);
        nested_function->setSumAndCount(nestedPlace(place), sum, count);
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        nested_function->destroy(nestedPlace(place));
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        nested_function->destroyUpToState(nestedPlace(place));
    }

    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return nested_function->hasTrivialDestructor();
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return prefix_size + nested_function->sizeOfData();
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return nested_function->alignOfData();
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        if constexpr (result_is_nullable)
            if (getFlag(rhs))
                setFlag(place);

        nested_function->merge(nestedPlace(place), nestedPlace(rhs), arena);
    }

    [[nodiscard]] bool canIntersect() const override { return nested_function->canIntersect(); }

    bool intersect(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        /// The flag tells whether any non-NULL value was aggregated, i.e. whether the intersection is not empty.
        /// It is cleared both when an operand had no values and when the operands are disjoint.
        const bool has_values = nested_function->intersect(nestedPlace(place), nestedPlace(rhs), arena);
        if constexpr (result_is_nullable)
            if (!has_values)
                initFlag(place);
        return has_values;
    }

    [[nodiscard]] bool isAbleToParallelizeMerge() const override { return nested_function->isAbleToParallelizeMerge(); }
    [[nodiscard]] bool isParallelizeMergePrepareNeeded() const override { return nested_function->isParallelizeMergePrepareNeeded(); }
    [[nodiscard]] size_t getEstimatedMergeWork(ConstAggregateDataPtr place) const override
    {
        return nested_function->getEstimatedMergeWork(nestedPlace(place));
    }
    [[nodiscard]] size_t getStateBytesPerDistinctInput() const override { return nested_function->getStateBytesPerDistinctInput(); }

    [[nodiscard]] bool isLargeMergePair(ConstAggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs) const override
    {
        return nested_function->isLargeMergePair(nestedPlace(place), nestedPlace(rhs));
    }
    [[nodiscard]] bool canOptimizeEqualKeysRanges() const override { return nested_function->canOptimizeEqualKeysRanges(); }
    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        return AggregateFunctionRowSelection::ofRowFilter(nested_function->getRowSelection());
    }

    void parallelizeMergePrepare(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled) const override
    {
        AggregateDataPtrs nested_places(places.begin(), places.end());
        for (auto & nested_place : nested_places)
            nested_place = nestedPlace(nested_place);

        nested_function->parallelizeMergePrepare(nested_places, thread_pool, is_cancelled);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        if constexpr (result_is_nullable)
            if (getFlag(rhs))
                setFlag(place);

        nested_function->merge(nestedPlace(place), nestedPlace(rhs), thread_pool, is_cancelled, arena);
    }

    void parallelizeMergeMulti(AggregateDataPtrs & places, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled, Arena * arena) const override
    {
        if constexpr (result_is_nullable)
            for (size_t i = 1; i < places.size(); ++i)
                if (getFlag(places[i]))
                {
                    setFlag(places[0]);
                    break;
                }

        AggregateDataPtrs nested_places(places.size());
        for (size_t i = 0; i < places.size(); ++i)
            nested_places[i] = nestedPlace(places[i]);

        nested_function->parallelizeMergeMulti(nested_places, thread_pool, is_cancelled, arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        bool flag = getFlag(place);
        if constexpr (serialize_flag)
            writeBinary(flag, buf);
        if (flag)
            nested_function->serialize(nestedPlace(place), buf, version);
    }

    [[nodiscard]] std::optional<size_t> getSerializedSizeBound(std::optional<size_t> version) const override
    {
        if (auto nested_bound = nested_function->getSerializedSizeBound(version))
            return (serialize_flag ? sizeof(bool) : 0) + *nested_bound;
        return std::nullopt;
    }

    char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> version) const override
    {
        bool flag = getFlag(place);
        if constexpr (serialize_flag)
            writeBinary(flag, dst);
        if (flag)
            dst = nested_function->serializeToMemory(nestedPlace(place), dst, version);
        return dst;
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        bool flag = true;
        if constexpr (serialize_flag)
            readBinary(flag, buf);
        if (flag)
        {
            setFlag(place);
            nested_function->deserialize(nestedPlace(place), buf, version, arena);
        }
    }

    template <bool merge>
    void insertResultIntoImpl(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const
    {
        if constexpr (result_is_nullable)
        {
            ColumnNullable & to_concrete = assert_cast<ColumnNullable &>(to);
            if (getFlag(place))
            {
                /// Keep the result without a null map while there are no NULLs.
                IColumn & to_nested = to_concrete.getNestedColumnNoMaterialize();
                if constexpr (merge)
                {
                    nested_function->insertMergeResultInto(nestedPlace(place), to_nested, arena);
                    if (to_concrete.hasNullMap())
                        to_concrete.getNullMapData().push_back(false);
                }
                else
                {
                    nested_function->insertResultInto(nestedPlace(place), to_nested, arena);

                    /// A nested call that threw has already restored the nested column itself.
                    try
                    {
                        if (to_concrete.hasNullMap())
                            to_concrete.getNullMapData().push_back(false);
                    }
                    catch (...)
                    {
                        nested_function->rollbackInsertResult(nestedPlace(place), to_nested);
                        throw;
                    }
                }
            }
            else
            {
                to_concrete.insertDefault();
            }
        }
        else
        {
            if constexpr (merge)
                nested_function->insertMergeResultInto(nestedPlace(place), to, arena);
            else
                nested_function->insertResultInto(nestedPlace(place), to, arena);
        }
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
        if constexpr (result_is_nullable)
        {
            ColumnNullable & to_concrete = assert_cast<ColumnNullable &>(to);
            if (getFlag(place))
            {
                if (to_concrete.hasNullMap())
                    to_concrete.getNullMapData().pop_back();
                nested_function->rollbackInsertResult(nestedPlace(place), to_concrete.getNestedColumnNoMaterialize());
            }
            else
            {
                /// insertResultInto appended a state the column itself owns, so this pop must destroy it.
                to_concrete.popBack(1);
            }
        }
        else
        {
            nested_function->rollbackInsertResult(nestedPlace(place), to);
        }
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override
    {
        return nested_function->allocatesMemoryInArena();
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

    [[nodiscard]] AggregateFunctionPtr getNestedFunction() const override { return nested_function; }

    void collectIfConditionPositions(VectorWithMemoryTracking<size_t> & positions) const override
    {
        nested_function->collectIfConditionPositions(positions);
    }

    /// The arguments are passed to the nested function at the same positions, so the nested function decides
    /// which of them may be a bare `NULL`. This matters when the adapter is wrapped into another combinator
    /// (`-If`, `-State`, ...) that the `Null` combinator is applied to once more.
    [[nodiscard]] UnorderedSetWithMemoryTracking<size_t> getArgumentsThatCanBeOnlyNullThroughCombinators() const override
    {
        return nested_function->getArgumentsThatCanBeOnlyNullThroughCombinators();
    }

    /// Only the `Subadditive` bound survives the wrapping: a group whose rows are all NULL has an
    /// untouched nested state, whose value is 0 for the subadditive functions (`count`,
    /// `uniqExact`) - consistent with the bound - but is a bogus default for an extremum. A
    /// nullable result is excluded because its NULLs do not take part in the nested comparison.
    [[nodiscard]] MergedValueBound getMergedValueBound() const override
    {
        if (!result_is_nullable && nested_function->getMergedValueBound() == MergedValueBound::Subadditive)
            return MergedValueBound::Subadditive;
        return MergedValueBound::Unknown;
    }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        return this->nested_function->isCompilable();
    }

    void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        if constexpr (result_is_nullable)
            b.CreateMemSet(aggregate_data_ptr, llvm::ConstantInt::get(b.getInt8Ty(), 0), this->prefix_size, llvm::assumeAligned(this->alignOfData()));

        auto * aggregate_data_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, this->prefix_size);
        this->nested_function->compileCreate(b, aggregate_data_ptr_with_prefix_size_offset);
    }

    void compileMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        if constexpr (result_is_nullable)
        {
            auto * aggregate_data_is_null_dst_value = b.CreateLoad(b.getInt8Ty(), aggregate_data_dst_ptr);
            auto * aggregate_data_is_null_src_value = b.CreateLoad(b.getInt8Ty(), aggregate_data_src_ptr);

            auto * is_src_null = nativeBoolCast(b, make_intrusive<DataTypeUInt8>(), aggregate_data_is_null_src_value);
            auto * is_null_result_value = b.CreateSelect(is_src_null, llvm::ConstantInt::get(b.getInt8Ty(), 1), aggregate_data_is_null_dst_value);
            b.CreateStore(is_null_result_value, aggregate_data_dst_ptr);
        }

        auto * aggregate_data_dst_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_dst_ptr, this->prefix_size);
        auto * aggregate_data_src_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_src_ptr, this->prefix_size);

        this->nested_function->compileMerge(b, aggregate_data_dst_ptr_with_prefix_size_offset, aggregate_data_src_ptr_with_prefix_size_offset);
    }

    llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());

        llvm::Value * result = nullptr;

        if constexpr (result_is_nullable)
        {
            auto * place = b.CreateLoad(b.getInt8Ty(), aggregate_data_ptr);

            auto * head = b.GetInsertBlock();

            auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
            auto * if_null = llvm::BasicBlock::Create(head->getContext(), "if_null", head->getParent());
            auto * if_not_null = llvm::BasicBlock::Create(head->getContext(), "if_not_null", head->getParent());

            auto * nullable_value_ptr = b.CreateAlloca(return_type);
            b.CreateStore(llvm::ConstantInt::getNullValue(return_type), nullable_value_ptr);
            auto * nullable_value = b.CreateLoad(return_type, nullable_value_ptr);

            b.CreateCondBr(nativeBoolCast(b, make_intrusive<DataTypeUInt8>(), place), if_not_null, if_null);

            b.SetInsertPoint(if_null);
            b.CreateStore(b.CreateInsertValue(nullable_value, b.getInt1(true), {1}), nullable_value_ptr);
            b.CreateBr(join_block);

            b.SetInsertPoint(if_not_null);
            auto * aggregate_data_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, this->prefix_size);
            auto * nested_result = this->nested_function->compileGetResult(builder, aggregate_data_ptr_with_prefix_size_offset);
            b.CreateStore(b.CreateInsertValue(nullable_value, nested_result, {0}), nullable_value_ptr);
            b.CreateBr(join_block);

            b.SetInsertPoint(join_block);

            result = b.CreateLoad(return_type, nullable_value_ptr);
        }
        else
        {
            result = this->nested_function->compileGetResult(b, aggregate_data_ptr);
        }

        return result;
    }

#endif

};


/** There are two cases: for single argument and variadic.
  * Code for single argument is much more efficient.
  */
template <bool result_is_nullable, bool serialize_flag>
class AggregateFunctionNullUnary final
    : public AggregateFunctionNullBase<result_is_nullable, serialize_flag,
        AggregateFunctionNullUnary<result_is_nullable, serialize_flag>>
{
public:
    AggregateFunctionNullUnary(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : AggregateFunctionNullBase<result_is_nullable, serialize_flag,
            AggregateFunctionNullUnary<result_is_nullable, serialize_flag>>(std::move(nested_function_), arguments, params)
    {
    }

    using IAggregateFunction::argument_types;
    using IAggregateFunction::parameters;
    [[nodiscard]] AggregateFunctionPtr getAggregateFunctionForMergingFinal() const override
    {
        auto nested_function_for_merging_final = this->nested_function->getAggregateFunctionForMergingFinal();
        /// Create new aggregate function for merging final states if the nested function has a different implementation
        if (nested_function_for_merging_final.get() != this->nested_function.get())
            return std::make_shared<AggregateFunctionNullUnary<result_is_nullable, serialize_flag>>(
                nested_function_for_merging_final, argument_types, parameters);
        return IAggregateFunction::getAggregateFunctionForMergingFinal();
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const IColumn * nested_column = &column->getNestedColumn();
        if (!column->isNullAt(row_num))
        {
            this->setFlag(place);
            this->nested_function->add(this->nestedPlace(place), &nested_column, row_num, arena);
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
        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const IColumn * nested_column = &column->getNestedColumn();
        auto null_map_data = column->tryGetNullMapData();
        if (!null_map_data)
        {
            /// No NULLs.
            this->nested_function->addBatchSinglePlace(
                row_begin, row_end, this->nestedPlace(place), &nested_column, arena, if_argument_pos);

            if constexpr (result_is_nullable)
                if (row_begin < row_end)
                    this->setFlag(place);
            return;
        }

        const UInt8 * null_map = null_map_data->data();

        this->nested_function->addBatchSinglePlaceNotNull(
            row_begin, row_end, this->nestedPlace(place), &nested_column, null_map, arena, if_argument_pos);

        /// Any nonzero byte of the null map means NULL, so there is a value only if there is a zero byte.
        if constexpr (result_is_nullable)
            if (row_begin < row_end && memchr(null_map + row_begin, 0, row_end - row_begin))
                this->setFlag(place);
    }

    void addBatchConsecutivePlaces(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        size_t place_stride,
        const IColumn ** columns,
        Arena * arena) const override
    {
        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const IColumn * nested_column = &column->getNestedColumn();
        auto null_map_data = column->tryGetNullMapData();
        if (!null_map_data)
        {
            /// No NULLs.
            this->nested_function->addBatchConsecutivePlaces(
                row_begin, row_end, this->nestedPlace(place), place_stride, &nested_column, arena);

            if constexpr (result_is_nullable)
            {
                for (size_t i = row_begin; i < row_end; ++i, place += place_stride)
                    this->setFlag(place);
            }
            return;
        }

        const UInt8 * null_map = null_map_data->data();

        /// One call for all rows, the nested function skips the NULL ones itself, instead of a virtual call per row.
        this->nested_function->addBatchConsecutivePlacesNotNull(
            row_begin, row_end, this->nestedPlace(place), place_stride, &nested_column, null_map, arena);

        if constexpr (result_is_nullable)
        {
            for (size_t i = row_begin; i < row_end; ++i, place += place_stride)
                if (!null_map[i])
                    this->setFlag(place);
        }
    }

    void addManyDefaults(
        AggregateDataPtr __restrict /*place*/,
        const IColumn ** /*columns*/,
        size_t /*length*/,
        Arena * /*arena*/) const override
    {
    }

    void addBatchSparseSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena) const override
    {
        const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
        const auto & offsets = column_sparse.getOffsetsData();
        const auto & values = column_sparse.getValuesColumn();
        const auto * nested_column = &assert_cast<const ColumnNullable &>(values).getNestedColumn();

        auto from = std::lower_bound(offsets.begin(), offsets.end(), row_begin) - offsets.begin() + 1;
        auto to = std::lower_bound(offsets.begin(), offsets.end(), row_end) - offsets.begin() + 1;

        if (from >= to)
            return;

        this->setFlag(place);
        this->nested_function->addBatchSinglePlace(from, to, this->nestedPlace(place), &nested_column, arena, -1);
    }

    void addBatchSparse(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena) const override
    {
        const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
        const auto & offsets = column_sparse.getOffsetsData();
        const auto & values = column_sparse.getValuesColumn();
        const auto * nested_column = &assert_cast<const ColumnNullable &>(values).getNestedColumn();

        size_t from = std::lower_bound(offsets.begin(), offsets.end(), row_begin) - offsets.begin();
        size_t to = std::lower_bound(offsets.begin(), offsets.end(), row_end) - offsets.begin();

        for (size_t i = from; i < to; ++i)
        {
            size_t offset = offsets[i];
            if (places[offset])
            {
                this->nested_function->add(
                    this->nestedPlace(places[offset] + place_offset),
                    &nested_column, i + 1, arena);

                this->setFlag(places[offset] + place_offset);
            }
        }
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
        addBatchImpl<false>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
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
        addBatchImpl<true>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

#if USE_EMBEDDED_COMPILER

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        const auto & nullable_type = arguments[0].type;
        const auto & nullable_value = arguments[0].value;

        auto * wrapped_value = b.CreateExtractValue(nullable_value, {0});
        auto * is_null_value = b.CreateExtractValue(nullable_value, {1});

        auto * head = b.GetInsertBlock();

        auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
        auto * if_null = llvm::BasicBlock::Create(head->getContext(), "if_null", head->getParent());
        auto * if_not_null = llvm::BasicBlock::Create(head->getContext(), "if_not_null", head->getParent());

        b.CreateCondBr(is_null_value, if_null, if_not_null);

        b.SetInsertPoint(if_null);
        b.CreateBr(join_block);

        b.SetInsertPoint(if_not_null);

        if constexpr (result_is_nullable)
            b.CreateStore(llvm::ConstantInt::get(b.getInt8Ty(), 1), aggregate_data_ptr);

        auto * aggregate_data_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, this->prefix_size);
        this->nested_function->compileAdd(b, aggregate_data_ptr_with_prefix_size_offset, { ValueWithType(wrapped_value, removeNullable(nullable_type)) });
        b.CreateBr(join_block);

        b.SetInsertPoint(join_block);
    }

#endif

private:
    template <bool places_are_non_null>
    void addBatchImpl(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const
    {
        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        /// A column without a null map has no NULLs.
        auto null_map_data = column->tryGetNullMapData();
        const UInt8 * null_map = null_map_data ? null_map_data->data() : nullptr;
        const bool has_nulls = null_map && !memoryIsZero(null_map, row_begin, row_end);
        if (if_argument_pos >= 0 || (has_nulls && hasManyNulls(null_map, row_begin, row_end)))
        {
            addBatchRowByRow<places_are_non_null>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        if (!has_nulls)
        {
            addBatchWithoutNulls<places_are_non_null>(row_begin, row_end, places, place_offset, &column->getNestedColumn(), arena);
            return;
        }

        forEachRangeWithoutNulls(null_map, row_begin, row_end, [&](size_t begin, size_t end)
        {
            addBatchWithoutNulls<places_are_non_null>(begin, end, places, place_offset, &column->getNestedColumn(), arena);
        });
    }

    /// With more NULLs the ranges between them are short, and the nested function may pay a setup cost per range.
    static bool hasManyNulls(const UInt8 * null_map, size_t row_begin, size_t row_end)
    {
        static constexpr size_t min_rows_per_null = 16;
        return countBytesInFilter(null_map, row_begin, row_end) * min_rows_per_null > row_end - row_begin;
    }

    template <bool places_are_non_null>
    NO_INLINE void addBatchRowByRow(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const
    {
        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const IColumn * nested_column = &column->getNestedColumn();
        auto null_map_data = column->tryGetNullMapData();
        const UInt8 * null_map = null_map_data ? null_map_data->data() : nullptr;
        const UInt8 * flags = if_argument_pos >= 0 ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() : nullptr;
        const IAggregateFunction & nested = *this->nested_function;

        for (size_t i = row_begin; i < row_end; ++i)
        {
            if ((flags && !flags[i]) || (!places_are_non_null && !places[i]) || (null_map && null_map[i]))
                continue;

            AggregateDataPtr place = places[i] + place_offset;
            this->setFlag(place);
            nested.add(this->nestedPlace(place), &nested_column, i, arena);
        }
    }

    template <typename Func>
    static void forEachRangeWithoutNulls(const UInt8 * null_map, size_t row_begin, size_t row_end, Func && func)
    {
        const char * map = reinterpret_cast<const char *>(null_map);
        size_t begin = row_begin;
        while (begin < row_end)
        {
            const size_t end = find_first_not_symbols<'\0'>(map + begin, map + row_end) - map;
            if (begin < end)
                func(begin, end);
            begin = find_first_symbols<'\0'>(map + end, map + row_end) - map;
        }
    }

    template <bool places_are_non_null>
    void addBatchWithoutNulls(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn * nested_column,
        Arena * arena) const
    {
        auto add_to_nested = [&](size_t begin, size_t end)
        {
            if constexpr (places_are_non_null)
                this->nested_function->addBatchWithNonNullPlaces(
                    begin, end, places, place_offset + this->prefix_size, &nested_column, arena, -1);
            else
                this->nested_function->addBatch(begin, end, places, place_offset + this->prefix_size, &nested_column, arena, -1);
        };

        if constexpr (!result_is_nullable)
        {
            add_to_nested(row_begin, row_end);
        }
        else
        {
            /// Setting the flags of a chunk right before adding it keeps the states of the chunk in the cache.
            static constexpr size_t chunk_size = 256;
            for (size_t chunk_begin = row_begin; chunk_begin < row_end; chunk_begin += chunk_size)
            {
                const size_t chunk_end = std::min(chunk_begin + chunk_size, row_end);
                for (size_t i = chunk_begin; i < chunk_end; ++i)
                    if (places_are_non_null || places[i])
                        this->setFlag(places[i] + place_offset);
                add_to_nested(chunk_begin, chunk_end);
            }
        }
    }
};


/** `Variant` and `Dynamic` store `NULL` as one of their values instead of using
  * `ColumnNullable`. Keep the original columns and types for the nested aggregate,
  * but skip rows where any such argument contains `NULL`.
  */
class AggregateFunctionInternalNulls final
    : public AggregateFunctionNullBase<false, false, AggregateFunctionInternalNulls>
{
public:
    AggregateFunctionInternalNulls(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : AggregateFunctionNullBase<false, false, AggregateFunctionInternalNulls>(std::move(nested_function_), arguments, params)
        , number_of_arguments(arguments.size())
        , has_internal_nulls(number_of_arguments)
    {
        for (size_t i = 0; i < number_of_arguments; ++i)
            has_internal_nulls[i] = canContainNull(*arguments[i]) && !arguments[i]->isNullable();
    }

    using IAggregateFunction::argument_types;
    using IAggregateFunction::parameters;

    DataTypePtr getNormalizedStateType() const override
    {
        return this->nested_function->getNormalizedStateType();
    }

    const IAggregateFunction & getBaseAggregateFunctionWithSameStateRepresentation() const override
    {
        return this->nested_function->getBaseAggregateFunctionWithSameStateRepresentation();
    }

    AggregateFunctionPtr getOwnNullAdapter(
        const AggregateFunctionPtr &,
        const DataTypes & arguments,
        const Array & params,
        const AggregateFunctionProperties & properties) const override
    {
        return this->nested_function->getOwnNullAdapter(this->nested_function, arguments, params, properties);
    }

    UnorderedSetWithMemoryTracking<size_t> getArgumentsThatCanBeOnlyNull() const override
    {
        return this->nested_function->getArgumentsThatCanBeOnlyNull();
    }

    AggregateFunctionPtr getAggregateFunctionForMergingFinal() const override
    {
        auto nested_function_for_merging_final = this->nested_function->getAggregateFunctionForMergingFinal();
        if (nested_function_for_merging_final.get() != this->nested_function.get())
            return std::make_shared<AggregateFunctionInternalNulls>(
                nested_function_for_merging_final, argument_types, parameters);
        return IAggregateFunction::getAggregateFunctionForMergingFinal();
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if (hasInternalNull(columns, row_num))
            return;

        this->nested_function->add(this->nestedPlace(place), columns, row_num, arena);
    }

    void addBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (!hasInternalNull(columns, row_begin, row_end))
        {
            this->nested_function->addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        auto filtered_places = filterPlaces(row_begin, row_end, places, place_offset, columns);
        this->nested_function->addBatch(row_begin, row_end, filtered_places.get(), 0, columns, arena, if_argument_pos);
    }

    void addBatchWithNonNullPlaces(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (!hasInternalNull(columns, row_begin, row_end))
        {
            this->nested_function->addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        auto filtered_places = filterPlaces(row_begin, row_end, places, place_offset, columns);
        this->nested_function->addBatch(row_begin, row_end, filtered_places.get(), 0, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (!hasInternalNull(columns, row_begin, row_end))
        {
            this->nested_function->addBatchSinglePlace(
                row_begin, row_end, this->nestedPlace(place), columns, arena, if_argument_pos);
            return;
        }

        auto null_map = makeNullMap(row_begin, row_end, columns, nullptr);
        this->nested_function->addBatchSinglePlaceNotNull(
            row_begin, row_end, this->nestedPlace(place), columns, null_map.get(), arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (!hasInternalNull(columns, row_begin, row_end))
        {
            this->nested_function->addBatchSinglePlaceNotNull(
                row_begin, row_end, this->nestedPlace(place), columns, null_map, arena, if_argument_pos);
            return;
        }

        auto combined_null_map = makeNullMap(row_begin, row_end, columns, null_map);
        this->nested_function->addBatchSinglePlaceNotNull(
            row_begin, row_end, this->nestedPlace(place), columns, combined_null_map.get(), arena, if_argument_pos);
    }

    [[nodiscard]] bool hasAddBatchLookupTable8() const override { return this->nested_function->hasAddBatchLookupTable8(); }

    void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * map,
        size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const override
    {
        if (!hasInternalNull(columns, row_begin, row_end))
        {
            this->nested_function->addBatchLookupTable8(
                row_begin, row_end, map, place_offset, std::move(init), key, columns, arena);
            return;
        }

        auto filtered_places = std::make_unique_for_overwrite<AggregateDataPtr[]>(row_end);
        for (size_t row = row_begin; row < row_end; ++row)
        {
            AggregateDataPtr & place = map[key[row]];
            if (unlikely(!place))
                init(place);

            if (hasInternalNull(columns, row))
            {
                filtered_places[row] = nullptr;
                continue;
            }

            filtered_places[row] = this->nestedPlace(place + place_offset);
        }

        this->nested_function->addBatch(row_begin, row_end, filtered_places.get(), 0, columns, arena);
    }

    void addManyDefaults(
        AggregateDataPtr __restrict,
        const IColumn **,
        size_t,
        Arena *) const override
    {
    }

private:
    bool hasInternalNull(const IColumn ** columns, size_t row) const
    {
        for (size_t argument = 0; argument < number_of_arguments; ++argument)
            if (has_internal_nulls[argument] && columns[argument]->isNullAt(row))
                return true;
        return false;
    }

    bool hasInternalNull(const IColumn ** columns, size_t row_begin, size_t row_end) const
    {
        if (row_begin == row_end)
            return false;

        for (size_t argument = 0; argument < number_of_arguments; ++argument)
        {
            if (!has_internal_nulls[argument])
                continue;

            const IColumn * column = columns[argument];
            if (const auto * constant = checkAndGetColumn<ColumnConst>(column))
            {
                if (constant->isNullAt(0))
                    return true;
                continue;
            }

            if (const auto * variant = checkAndGetColumn<ColumnVariant>(column))
            {
                if (variant->getLocalDiscriminatorOfOneNoneEmptyVariantNoNulls())
                    continue;
            }
            else if (const auto * dynamic = checkAndGetColumn<ColumnDynamic>(column))
            {
                if (dynamic->getVariantColumn().getLocalDiscriminatorOfOneNoneEmptyVariantNoNulls())
                    continue;
            }

            for (size_t row = row_begin; row < row_end; ++row)
                if (column->isNullAt(row))
                    return true;
        }
        return false;
    }

    std::unique_ptr<AggregateDataPtr[]> filterPlaces(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns) const
    {
        auto filtered_places = std::make_unique_for_overwrite<AggregateDataPtr[]>(row_end);
        for (size_t row = row_begin; row < row_end; ++row)
        {
            filtered_places[row] = !places[row] || hasInternalNull(columns, row)
                ? nullptr
                : this->nestedPlace(places[row] + place_offset);
        }
        return filtered_places;
    }

    std::unique_ptr<UInt8[]> makeNullMap(
        size_t row_begin,
        size_t row_end,
        const IColumn ** columns,
        const UInt8 * null_map) const
    {
        auto combined_null_map = std::make_unique_for_overwrite<UInt8[]>(row_end);
        for (size_t row = row_begin; row < row_end; ++row)
            combined_null_map[row] = (null_map && null_map[row]) || hasInternalNull(columns, row);
        return combined_null_map;
    }

    const size_t number_of_arguments;
    VectorWithMemoryTracking<UInt8> has_internal_nulls;
};


template <bool result_is_nullable, bool serialize_flag>
class AggregateFunctionNullVariadic final : public AggregateFunctionNullBase<
                                                result_is_nullable,
                                                serialize_flag,
                                                AggregateFunctionNullVariadic<result_is_nullable, serialize_flag>>
{
public:
    AggregateFunctionNullVariadic(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : AggregateFunctionNullBase<result_is_nullable, serialize_flag, AggregateFunctionNullVariadic<result_is_nullable, serialize_flag>>(
            std::move(nested_function_), arguments, params)
        , number_of_arguments(arguments.size())
    {
        if (number_of_arguments == 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Single argument is passed to AggregateFunctionNullVariadic");

        if (number_of_arguments > MAX_ARGS)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Maximum number of arguments for aggregate function with Nullable types is {}",
                size_t(MAX_ARGS));

        for (size_t i = 0; i < number_of_arguments; ++i)
            is_nullable[i] = arguments[i]->isNullable();
    }

    using IAggregateFunction::argument_types;
    using IAggregateFunction::parameters;
    [[nodiscard]] AggregateFunctionPtr getAggregateFunctionForMergingFinal() const override
    {
        auto nested_function_for_merging_final = this->nested_function->getAggregateFunctionForMergingFinal();
        /// Create new aggregate function for merging final states if the nested function has a different implementation
        if (nested_function_for_merging_final.get() != this->nested_function.get())
            return std::make_shared<AggregateFunctionNullVariadic<result_is_nullable, serialize_flag>>(
                nested_function_for_merging_final, argument_types, parameters);
        return IAggregateFunction::getAggregateFunctionForMergingFinal();
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        /// This container stores the columns we really pass to the nested function.
        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);

        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            if (is_nullable[i])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[i]);
                if (nullable_col.isNullAt(row_num))
                {
                    /// If at least one column has a null value in the current row,
                    /// we don't process this row.
                    return;
                }
                nested_columns[i] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[i] = columns[i];
        }

        this->setFlag(place);
        this->nested_function->add(this->nestedPlace(place), nested_columns.data(), row_num, arena);
    }

    /// Pass the rows to the nested function in one batch instead of calling `add` for every row: the batch
    /// methods of some nested functions are much faster (e.g. the `-Sparkbar` combinator routes the rows of
    /// the batch to its buckets and passes them to its nested function together).
    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        addBatchToNested<false>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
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
        addBatchToNested<true>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * map,
        size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const override
    {
        if (row_begin >= row_end)
            return;

        /// The aggregator relies on this method to create the state of every key, including the keys whose rows are all skipped.
        PaddedPODArray<AggregateDataPtr> places;
        places.resize(row_end);
        for (size_t row = row_begin; row < row_end; ++row)
        {
            AggregateDataPtr & place = map[key[row]];
            if (unlikely(!place))
                init(place);
            places[row] = place;
        }

        addBatchToNested<true>(row_begin, row_end, places.data(), place_offset, columns, arena, -1);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const final
    {
        /// We are going to merge all the flags into a single one to be able to call the nested batching functions
        VectorWithMemoryTracking<const UInt8 *> nullable_filters;
        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);

        std::unique_ptr<UInt8[]> final_flags;
        const UInt8 * final_flags_ptr = nullptr;

        if (if_argument_pos >= 0)
        {
            /// Default-init: the loop below fills [row_begin, row_end) and nothing reads the rest.
            final_flags = std::make_unique_for_overwrite<UInt8[]>(row_end);
            final_flags_ptr = final_flags.get();

            size_t included_elements = 0;
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; i++)
            {
                final_flags[i] = !flags.data()[i];
                included_elements += !!flags.data()[i];
            }

            if (included_elements == 0)
                return;
            if (included_elements != (row_end - row_begin))
            {
                nullable_filters.push_back(final_flags_ptr);
            }
        }

        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            if (is_nullable[i])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[i]);
                nested_columns[i] = &nullable_col.getNestedColumn();
                /// The columns without a null map have no NULLs.
                if (auto null_map = nullable_col.tryGetNullMapData())
                    nullable_filters.push_back(null_map->data());
            }
            else
            {
                nested_columns[i] = columns[i];
            }
        }

        if (nullable_filters.empty())
        {
            /// No NULLs, and the `if` argument (if any) passes all rows.
            if (row_begin < row_end)
            {
                this->setFlag(place);
                this->nested_function->addBatchSinglePlace(
                    row_begin, row_end, this->nestedPlace(place), nested_columns.data(), arena, -1);
            }
            return;
        }

        bool found_one = false;
        if (nullable_filters.size() == 1)
        {
            /// We can avoid making copies of the only filter but we still need to check that there is data to be added
            final_flags_ptr = nullable_filters[0];
            for (size_t i = row_begin; i < row_end; i++)
            {
                if (!final_flags_ptr[i])
                {
                    found_one = true;
                    break;
                }
            }
        }
        else
        {
            if (!final_flags)
            {
                final_flags = std::make_unique_for_overwrite<UInt8[]>(row_end);
                final_flags_ptr = final_flags.get();
            }

            /// The span holds a merged filter only when the buffer already is one of `nullable_filters`.
            if (nullable_filters[0] != final_flags_ptr)
            {
                for (size_t i = row_begin; i < row_end; i++)
                    final_flags[i] = nullable_filters[0][i];
            }

            for (size_t filter = 1; filter < nullable_filters.size(); filter++)
            {
                for (size_t i = row_begin; i < row_end; i++)
                    final_flags[i] |= nullable_filters[filter][i];
            }

            for (size_t i = row_begin; i < row_end; i++)
            {
                if (!final_flags_ptr[i])
                {
                    found_one = true;
                    break;
                }
            }
        }

        if (!found_one)
            return; // Nothing to do and nothing to mark

        this->setFlag(place);
        this->nested_function->addBatchSinglePlaceNotNull(
            row_begin, row_end, this->nestedPlace(place), nested_columns.data(), final_flags_ptr, arena, -1);
    }


#if USE_EMBEDDED_COMPILER

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        size_t arguments_size = arguments.size();

        ValuesWithType wrapped_arguments;
        wrapped_arguments.reserve(arguments_size);

        VectorWithMemoryTracking<llvm::Value *> is_null_values;
        is_null_values.reserve(arguments_size);

        for (size_t i = 0; i < arguments_size; ++i)
        {
            const auto & argument_value = arguments[i].value;
            const auto & argument_type = arguments[i].type;

            if (is_nullable[i])
            {
                auto * wrapped_value = b.CreateExtractValue(argument_value, {0});
                is_null_values.emplace_back(b.CreateExtractValue(argument_value, {1}));
                wrapped_arguments.emplace_back(wrapped_value, removeNullable(argument_type));
            }
            else
            {
                wrapped_arguments.emplace_back(argument_value, argument_type);
            }
        }

        auto * head = b.GetInsertBlock();

        auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
        auto * if_null = llvm::BasicBlock::Create(head->getContext(), "if_null", head->getParent());
        auto * if_not_null = llvm::BasicBlock::Create(head->getContext(), "if_not_null", head->getParent());

        auto * values_have_null_ptr = b.CreateAlloca(b.getInt1Ty());
        b.CreateStore(b.getInt1(false), values_have_null_ptr);

        for (auto * is_null_value : is_null_values)
        {
            auto * values_have_null = b.CreateLoad(b.getInt1Ty(), values_have_null_ptr);
            b.CreateStore(b.CreateOr(values_have_null, is_null_value), values_have_null_ptr);
        }

        b.CreateCondBr(b.CreateLoad(b.getInt1Ty(), values_have_null_ptr), if_null, if_not_null);

        b.SetInsertPoint(if_null);
        b.CreateBr(join_block);

        b.SetInsertPoint(if_not_null);

        if constexpr (result_is_nullable)
            b.CreateStore(llvm::ConstantInt::get(b.getInt8Ty(), 1), aggregate_data_ptr);

        auto * aggregate_data_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, this->prefix_size);
        this->nested_function->compileAdd(b, aggregate_data_ptr_with_prefix_size_offset, wrapped_arguments);
        b.CreateBr(join_block);

        b.SetInsertPoint(join_block);
    }

#endif

private:
    enum { MAX_ARGS = 8 };

    template <bool places_are_non_null>
    void addBatchToNested(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const
    {
        if (row_begin >= row_end)
            return;

        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);
        InlinedVectorWithMemoryTracking<const UInt8 *, 5> null_maps;
        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            if (is_nullable[i])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[i]);
                nested_columns[i] = &nullable_col.getNestedColumn();
                /// A column without a null map has no NULLs.
                if (const auto null_map = nullable_col.tryGetNullMapData())
                    null_maps.push_back(null_map->data());
            }
            else
                nested_columns[i] = columns[i];
        }

        const UInt8 * flags = if_argument_pos >= 0
            ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data()
            : nullptr;

        /// Indexed by the row number, as the nested function expects. The skipped rows have no place.
        /// Only the entries of [row_begin, row_end) are initialized: the nested function does not read the others.
        PaddedPODArray<AggregateDataPtr> nested_places;
        nested_places.resize(row_end);
        bool has_rows = false;
        for (size_t row = row_begin; row < row_end; ++row)
        {
            bool skip = (!places_are_non_null && !places[row]) || (flags && !flags[row]);
            for (const UInt8 * null_map : null_maps)
                skip |= null_map[row] != 0;

            if (skip)
            {
                nested_places[row] = nullptr;
                continue;
            }

            AggregateDataPtr place = places[row] + place_offset;
            this->setFlag(place);
            nested_places[row] = this->nestedPlace(place);
            has_rows = true;
        }

        if (has_rows)
            this->nested_function->addBatch(row_begin, row_end, nested_places.data(), 0, nested_columns.data(), arena, -1);
    }

    size_t number_of_arguments = 0;
    std::array<char, MAX_ARGS> is_nullable;    /// Plain array is better than std::vector due to one indirection less.
};

}
