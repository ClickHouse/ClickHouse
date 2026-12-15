#include <AggregateFunctions/AggregateFunctionSkipNaN.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionNull.h>
#include <AggregateFunctions/Combinators/AggregateFunctionSimpleState.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <Parsers/NullsAction.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// An argument of a floating-point type, also inside `Nullable`.
struct FloatArgument
{
    size_t position;
    TypeIndex type;
    bool is_nullable;
};

/// Calls the function with the values of the argument. For a `Nullable` argument these are the nested values,
/// including the ones under NULLs: the nested function skips the rows with NULLs anyway.
template <typename Func>
ALWAYS_INLINE auto withValues(const FloatArgument & argument, const IColumn & column, Func && func)
{
    const IColumn & values = argument.is_nullable ? assert_cast<const ColumnNullable &>(column).getNestedColumn() : column;
    switch (argument.type)
    {
        case TypeIndex::Float32:
            return func(assert_cast<const ColumnFloat32 &>(values).getData().data());
        case TypeIndex::Float64:
            return func(assert_cast<const ColumnFloat64 &>(values).getData().data());
        default:
            return func(assert_cast<const ColumnBFloat16 &>(values).getData().data());
    }
}

std::optional<FloatArgument> tryGetFloatArgument(size_t position, const DataTypePtr & type)
{
    WhichDataType which(removeNullable(type));
    if (!which.isFloat())
        return {};
    return FloatArgument{.position = position, .type = which.idx, .is_nullable = type->isNullable()};
}


/** Skips the rows in which an argument of a floating-point type is NaN, as if there were no such rows.
  * It is an adapter, like the ones for the arguments that can be NULL: it has the name, the result type
  * and the state of the nested function.
  *
  * The adapter is outside of the adapter for `Nullable` arguments, so if all values are NaN or NULL,
  * the result is the same as if all of them were NULL.
  */
class AggregateFunctionSkipNaN final : public AggregateFunctionNullBase<false, false, AggregateFunctionSkipNaN>
{
public:
    AggregateFunctionSkipNaN(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : AggregateFunctionNullBase<false, false, AggregateFunctionSkipNaN>(std::move(nested_function_), arguments, params)
    {
        for (size_t i = 0; i < arguments.size(); ++i)
            if (auto argument = tryGetFloatArgument(i, arguments[i]))
                float_arguments.push_back(*argument);
    }

    /// The state is the state of the nested function, and it does not tell whether rows with NaN were skipped.
    [[nodiscard]] DataTypePtr getStateType() const override { return nested_function->getStateType(); }

    [[nodiscard]] DataTypePtr getNormalizedStateType() const override { return nested_function->getNormalizedStateType(); }

    [[nodiscard]] const IAggregateFunction & getBaseAggregateFunctionWithSameStateRepresentation() const override
    {
        return nested_function->getBaseAggregateFunctionWithSameStateRepresentation();
    }

    /// The code compiled for the function with the adapter differs from the code of the function itself.
    [[nodiscard]] String getDescription() const override { return nested_function->getDescription() + " skipping NaN"; }

    /// The sum and the count from the statistics of a column are calculated with NaN values.
    void setSumAndCount(AggregateDataPtr __restrict /*place*/, const Field & /*sum*/, UInt64 /*count*/) const override
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method setSumAndCount is not implemented for {} that skips NaN values", getName());
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if (hasNaN(columns, row_num))
            return;

        nested_function->add(place, columns, row_num, arena);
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
        addBatchImpl<false>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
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
        addBatchImpl<true>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        addBatchSinglePlaceImpl(row_begin, row_end, place, columns, nullptr, arena, if_argument_pos);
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
        addBatchSinglePlaceImpl(row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
    }

    [[nodiscard]] bool hasAddBatchLookupTable8() const override { return nested_function->hasAddBatchLookupTable8(); }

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
        /// The rows are not processed in chunks here: the nested function creates and merges
        /// a thousand temporary states on every call.
        if (!hasNaN(columns, row_begin, row_end))
        {
            nested_function->addBatchLookupTable8(row_begin, row_end, map, place_offset, std::move(init), key, columns, arena);
            return;
        }

        /// The states are created for the rows that are skipped as well: the keys of such rows are in the result.
        PaddedPODArray<UInt8> rows_to_skip;
        fillRowsToSkip(rows_to_skip, row_begin, row_end, row_end, columns, nullptr);
        PaddedPODArray<AggregateDataPtr> filtered_places(row_end);
        for (size_t row = row_begin; row < row_end; ++row)
        {
            AggregateDataPtr & place = map[key[row]];
            if (unlikely(!place))
                init(place);

            filtered_places[row] = rows_to_skip[row] ? nullptr : place + place_offset;
        }

        nested_function->addBatch(row_begin, row_end, filtered_places.data(), 0, columns, arena);
    }

    /// It adds the row number zero many times.
    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t length, Arena * arena) const override
    {
        if (hasNaN(columns, 0))
            return;

        nested_function->addManyDefaults(place, columns, length, arena);
    }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        if (!nested_function->isCompilable())
            return false;

        for (const auto & argument : float_arguments)
            if (argument.type != TypeIndex::Float32 && argument.type != TypeIndex::Float64)
                return false;

        return true;
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        llvm::Value * is_nan = nullptr;
        for (const auto & argument : float_arguments)
        {
            llvm::Value * value = arguments[argument.position].value;

            /// The value under NULL is checked as well: the nested function skips the row with NULL anyway.
            if (argument.is_nullable)
                value = b.CreateExtractValue(value, {0});

            /// The comparison is true if any of the operands is NaN.
            auto * argument_is_nan = b.CreateFCmpUNO(value, value);
            is_nan = is_nan ? b.CreateOr(is_nan, argument_is_nan) : argument_is_nan;
        }

        auto * head = b.GetInsertBlock();

        auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
        auto * if_not_nan = llvm::BasicBlock::Create(head->getContext(), "if_not_nan", head->getParent());

        b.CreateCondBr(is_nan, join_block, if_not_nan);

        b.SetInsertPoint(if_not_nan);
        nested_function->compileAdd(b, aggregate_data_ptr, arguments);
        b.CreateBr(join_block);

        b.SetInsertPoint(join_block);
    }

#endif

private:
    bool hasNaN(const IColumn ** columns, size_t row) const
    {
        for (const auto & argument : float_arguments)
            if (withValues(argument, *columns[argument.position], [&](const auto * values) { return isNaN(values[row]); }))
                return true;
        return false;
    }

    /// Most of the data has no NaN values, and then the rows are passed to the nested function as is,
    /// so the only overhead is this check.
    bool hasNaN(const IColumn ** columns, size_t row_begin, size_t row_end) const
    {
        for (const auto & argument : float_arguments)
        {
            bool has_nan = withValues(argument, *columns[argument.position], [&](const auto * values)
            {
                bool res = false;
                for (size_t row = row_begin; row < row_end; ++row)
                    res |= isNaN(values[row]);
                return res;
            });

            if (has_nan)
                return true;
        }
        return false;
    }

    /// The rows are processed in chunks that fit in the L1 cache of a CPU, so the values that were checked for NaN
    /// are still there when the nested function reads them: reading a large block twice is twice as slow.
    /// Also only the chunks with NaN are processed in the slower way.
    static constexpr size_t CHUNK_SIZE = 1024;

    void addBatchSinglePlaceImpl(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos) const
    {
        PaddedPODArray<UInt8> rows_to_skip;

        for (size_t chunk_begin = row_begin; chunk_begin < row_end; chunk_begin += CHUNK_SIZE)
        {
            size_t chunk_end = std::min(chunk_begin + CHUNK_SIZE, row_end);

            if (hasNaN(columns, chunk_begin, chunk_end))
            {
                fillRowsToSkip(rows_to_skip, chunk_begin, chunk_end, row_end, columns, null_map);
                nested_function->addBatchSinglePlaceNotNull(
                    chunk_begin, chunk_end, place, columns, rows_to_skip.data(), arena, if_argument_pos);
            }
            else if (null_map)
                nested_function->addBatchSinglePlaceNotNull(chunk_begin, chunk_end, place, columns, null_map, arena, if_argument_pos);
            else
                nested_function->addBatchSinglePlace(chunk_begin, chunk_end, place, columns, arena, if_argument_pos);
        }
    }

    template <bool non_null_places>
    void addBatchImpl(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const
    {
        PaddedPODArray<AggregateDataPtr> filtered_places;

        for (size_t chunk_begin = row_begin; chunk_begin < row_end; chunk_begin += CHUNK_SIZE)
        {
            size_t chunk_end = std::min(chunk_begin + CHUNK_SIZE, row_end);

            if (hasNaN(columns, chunk_begin, chunk_end))
            {
                fillFilteredPlaces(filtered_places, chunk_begin, chunk_end, row_end, places, place_offset, columns);
                nested_function->addBatch(chunk_begin, chunk_end, filtered_places.data(), 0, columns, arena, if_argument_pos);
            }
            else if (non_null_places)
                nested_function->addBatchWithNonNullPlaces(chunk_begin, chunk_end, places, place_offset, columns, arena, if_argument_pos);
            else
                nested_function->addBatch(chunk_begin, chunk_end, places, place_offset, columns, arena, if_argument_pos);
        }
    }

    /// Marks the rows of the chunk that have NaN in an argument or are marked in `null_map`, if there is one.
    /// The map is indexed by the row number, as well as the columns, so it has `row_end` elements,
    /// and it is allocated for the first chunk with NaN.
    void fillRowsToSkip(
        PaddedPODArray<UInt8> & rows_to_skip,
        size_t chunk_begin,
        size_t chunk_end,
        size_t row_end,
        const IColumn ** columns,
        const UInt8 * null_map) const
    {
        if (rows_to_skip.empty())
            rows_to_skip.resize(row_end);

        UInt8 * res = rows_to_skip.data();

        if (null_map)
            memcpy(res + chunk_begin, null_map + chunk_begin, chunk_end - chunk_begin);
        else
            memset(res + chunk_begin, 0, chunk_end - chunk_begin);

        for (const auto & argument : float_arguments)
        {
            withValues(argument, *columns[argument.position], [&](const auto * values)
            {
                for (size_t row = chunk_begin; row < chunk_end; ++row)
                    res[row] |= isNaN(values[row]);
            });
        }
    }

    /// Replaces the places of the rows of the chunk that have NaN in an argument with null pointers:
    /// the nested function skips such rows. The places are indexed by the row number as well.
    void fillFilteredPlaces(
        PaddedPODArray<AggregateDataPtr> & filtered_places,
        size_t chunk_begin,
        size_t chunk_end,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns) const
    {
        if (filtered_places.empty())
            filtered_places.resize(row_end);

        AggregateDataPtr * res = filtered_places.data();

        for (size_t row = chunk_begin; row < chunk_end; ++row)
            res[row] = places[row] ? places[row] + place_offset : nullptr;

        for (const auto & argument : float_arguments)
        {
            withValues(argument, *columns[argument.position], [&](const auto * values)
            {
                for (size_t row = chunk_begin; row < chunk_end; ++row)
                    if (isNaN(values[row]))
                        res[row] = nullptr;
            });
        }
    }

    VectorWithMemoryTracking<FloatArgument> float_arguments;
};

}


bool isAggregateFunctionSkippingNaN(const IAggregateFunction & function)
{
    if (typeid_cast<const AggregateFunctionSkipNaN *>(&function))
        return true;

    if (typeid_cast<const AggregateFunctionState *>(&function) || typeid_cast<const AggregateFunctionSimpleState *>(&function))
        return isAggregateFunctionSkippingNaN(*function.getNestedFunction());

    return false;
}

bool canAggregateFunctionSkipNaN(const IAggregateFunction & function)
{
    if (isAggregateFunctionSkippingNaN(function))
        return false;

    const auto & argument_types = function.getArgumentTypes();
    if (std::ranges::none_of(argument_types, [](const auto & type) { return tryGetFloatArgument(0, type).has_value(); }))
        return false;

    /// The functions that process NULLs themselves instead of skipping the rows with them, such as `any_respect_nulls`,
    /// process NaN values as well. It is the condition by which `AggregateFunctionFactory` does not add the adapter
    /// for `Nullable` arguments, so the rows with NaN are skipped by the functions that skip the rows with NULL.
    auto properties = AggregateFunctionFactory::instance().tryGetProperties(function.getName(), NullsAction::EMPTY, argument_types);
    return !properties || !properties->is_window_function;
}

AggregateFunctionPtr makeAggregateFunctionSkippingNaN(const AggregateFunctionPtr & function)
{
    if (!canAggregateFunctionSkipNaN(*function))
        return function;

    /// Keep the state combinators outside the adapter, so `Aggregator` can unwrap them and call the
    /// adapter's batch methods instead of the per-row methods inherited by the state combinators.
    if (typeid_cast<const AggregateFunctionState *>(function.get()))
        return std::make_shared<AggregateFunctionState>(
            makeAggregateFunctionSkippingNaN(function->getNestedFunction()), function->getArgumentTypes(), function->getParameters());

    if (typeid_cast<const AggregateFunctionSimpleState *>(function.get()))
        return std::make_shared<AggregateFunctionSimpleState>(
            makeAggregateFunctionSkippingNaN(function->getNestedFunction()), function->getArgumentTypes(), function->getParameters());

    return std::make_shared<AggregateFunctionSkipNaN>(function, function->getArgumentTypes(), function->getParameters());
}

}
