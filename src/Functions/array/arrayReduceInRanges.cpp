#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionState.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/parseAggregateFunctionParameters.h>
#include <Common/Arena.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Common/scope_guard_safe.h>

#include <optional>


namespace DB
{

namespace Setting
{
    extern const SettingsBool cast_fixed_string_to_string_strip_trailing_zeros;
}

namespace ErrorCodes
{
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
}


/** Applies an aggregate function to value ranges in the array.
  * The function does what arrayReduce do on a structure similar to segment tree.
  * Space complexity: n * log(n)
  *
  * arrayReduceInRanges('agg', indices, lengths, arr1, ...)
  */
class FunctionArrayReduceInRanges final : public IFunction
{
public:
    static const size_t minimum_step = 64;
    static constexpr auto name = "arrayReduceInRanges";

    explicit FunctionArrayReduceInRanges(AggregateFunctionPtr aggregate_function_)
        : aggregate_function(std::move(aggregate_function_)) {}

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// With a non-deterministic aggregate this must stay off: the default implementation executes the
    /// function on a single row and replicates the result to the whole block, which turns per-row draws
    /// into one draw for the query. `executeImpl` materializes a constant array argument itself.
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Documentation-only — the result is `Array(<agg>::ResultType)` where
    /// `<agg>` is resolved at query time from the const-string first argument.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(const String, Array(Tuple(Integer, Integer)), Array, ...) -> Array";
    }

    /// The declarative signature above is documentation-only — the exact result type isn't
    /// expressible in the DSL, so the `ColumnsWithTypeAndName` override below is authoritative.
    /// Route the types-only path to it too, so the base `IFunction::getReturnTypeImpl(DataTypes)`
    /// fallback never evaluates the bare container return type (which would yield a wrong type or
    /// an internal error).
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});
        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & /*arguments*/) const override
    {
        return make_intrusive<DataTypeArray>(aggregate_function->getResultType());
    }

    /// The aggregate that the string argument names decides this: a `groupArraySample` without a seed
    /// makes the expression non-deterministic, and both the filter push-down and constant folding have
    /// to see that. A deterministic aggregate - the overwhelmingly common case - is unaffected.
    [[nodiscard]] bool isDeterministic() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override { return aggregate_function->isDeterministic(); }
    [[nodiscard]] bool isSuitableForConstantFolding() const override { return aggregate_function->isDeterministic(); }

    /// The parameters of the aggregate are evaluated from the constant name in the scope that parsed it, and the
    /// aggregate may capture settings that change its result, see `updateHashOfAggregateFunctionWithParameters`.
    void updateHash(SipHash & hash) const override { updateHashOfAggregateFunctionWithParameters(hash, *aggregate_function); }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override;

private:
    AggregateFunctionPtr aggregate_function;
};


ColumnPtr FunctionArrayReduceInRanges::executeImpl(
    const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
{
    const IAggregateFunction & agg_func = *aggregate_function;
    std::unique_ptr<Arena> arena = std::make_unique<Arena>();

    /// A zero-byte arena allocation does not advance the arena, so states of a zero-size aggregate
    /// function would all share one address.
    const size_t state_size = std::max<size_t>(agg_func.sizeOfData(), 1);

    /// Aggregate functions do not support constant columns. Therefore, we materialize them.
    VectorWithMemoryTracking<ColumnPtr> materialized_columns;

    /// Handling ranges

    const IColumn * ranges_col_array = arguments[1].column.get();
    const IColumn * ranges_col_tuple = nullptr;
    std::optional<ColumnArray::OffsetsView> ranges_offsets;
    if (const ColumnArray * arr = checkAndGetColumn<ColumnArray>(ranges_col_array))
    {
        ranges_col_tuple = &arr->getData();
        ranges_offsets = arr->getOffsets();
    }
    else if (const ColumnConst * const_arr = checkAndGetColumnConst<ColumnArray>(ranges_col_array))
    {
        materialized_columns.emplace_back(const_arr->convertToFullColumn());
        const auto & materialized_arr = typeid_cast<const ColumnArray &>(*materialized_columns.back());
        ranges_col_tuple = &materialized_arr.getData();
        ranges_offsets = materialized_arr.getOffsets();
    }
    else
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} as argument of function {}", ranges_col_array->getName(), getName());

    const IColumn & indices_col = static_cast<const ColumnTuple *>(ranges_col_tuple)->getColumn(0);
    const IColumn & lengths_col = static_cast<const ColumnTuple *>(ranges_col_tuple)->getColumn(1);
    const bool is_index_uint64 = typeid_cast<const ColumnUInt64 *>(&indices_col) != nullptr;

    /// Handling arguments
    /// The code is mostly copied from `arrayReduce`. Maybe create a utility header?

    const size_t num_arguments_columns = arguments.size() - 2;

    VectorWithMemoryTracking<const IColumn *> aggregate_arguments_vec(num_arguments_columns);
    std::optional<ColumnArray::OffsetsView> offsets;

    for (size_t i = 0; i < num_arguments_columns; ++i)
    {
        const IColumn * col = arguments[i + 2].column.get();

        std::optional<ColumnArray::OffsetsView> offsets_i;
        if (const ColumnArray * arr = checkAndGetColumn<ColumnArray>(col))
        {
            aggregate_arguments_vec[i] = &arr->getData();
            offsets_i = arr->getOffsets();
        }
        else if (const ColumnConst * const_arr = checkAndGetColumnConst<ColumnArray>(col))
        {
            materialized_columns.emplace_back(const_arr->convertToFullColumn());
            const auto & materialized_arr = typeid_cast<const ColumnArray &>(*materialized_columns.back());
            aggregate_arguments_vec[i] = &materialized_arr.getData();
            offsets_i = materialized_arr.getOffsets();
        }
        else
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} as argument of function {}", col->getName(), getName());

        if (i == 0)
            offsets = offsets_i;
        else if (*offsets_i != *offsets)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Lengths of all arrays passed to {} must be equal.",
                getName());
    }
    const IColumn ** aggregate_arguments = aggregate_arguments_vec.data();

    /// Handling results

    MutableColumnPtr result_holder = result_type->createColumn();
    ColumnArray * result_arr = static_cast<ColumnArray *>(result_holder.get());
    IColumn & result_data = result_arr->getData();

    result_arr->getOffsets().insert(ranges_offsets->begin(), ranges_offsets->end());

    /// Perform the aggregation

    size_t begin = 0;
    size_t end = 0;
    size_t ranges_begin = 0;
    size_t ranges_end = 0;

    for (size_t i = 0; i < input_rows_count; ++i)
    {
        begin = end;
        end = (*offsets)[i];
        ranges_begin = ranges_end;
        ranges_end = (*ranges_offsets)[i];

        /// We will allocate pre-aggregation places for each `minimum_place << level` rows.
        /// The value of `level` starts from 0, and it will never exceed the number of bits in a `size_t`.
        /// We calculate the offset (and thus size) of those places in each level.
        size_t place_offsets[sizeof(size_t) * 8];
        size_t place_total = 0;
        {
            size_t place_in_level = (end - begin) / minimum_step;

            place_offsets[0] = place_in_level;
            for (size_t level = 0; place_in_level; ++level)
            {
                place_in_level >>= 1;
                place_total = place_offsets[level] + place_in_level;
                place_offsets[level + 1] = place_total;
            }
        }

        PODArray<AggregateDataPtr> places(place_total);
        for (size_t j = 0; j < place_total; ++j)
        {
            try
            {
                places[j] = arena->alignedAlloc(state_size, agg_func.alignOfData());
                agg_func.create(places[j]);
            }
            catch (...)
            {
                for (size_t k = 0; k < j; ++k)
                    agg_func.destroy(places[k]);
                throw;
            }
        }

        SCOPE_EXIT_MEMORY_SAFE({
            for (size_t j = 0; j < place_total; ++j)
                agg_func.destroy(places[j]);
        });

        const auto * true_func = &agg_func;
        /// Unnest consecutive trailing -State combinators
        while (const auto * func = typeid_cast<const AggregateFunctionState *>(true_func))
            true_func = func->getNestedFunction().get();

        /// Adds the rows [from, to) of the current array to one state, in order.
        auto add_rows = [&](AggregateDataPtr place, size_t from, size_t to)
        {
            true_func->addBatchConsecutivePlaces(begin + from, begin + to, place, 0, aggregate_arguments, arena.get());
        };

        /// Pre-aggregate to the initial level
        for (size_t j = 0; j < place_offsets[0]; ++j)
        {
            size_t local_begin = j * minimum_step;
            size_t local_end = (j + 1) * minimum_step;

            add_rows(places[j], local_begin, local_end);
        }

        /// Pre-aggregate to the higher levels by merging
        {
            size_t place_in_level = place_offsets[0] >> 1;
            size_t place_begin = 0;

            for (size_t level = 0; place_in_level; ++level)
            {
                size_t next_place_begin = place_offsets[level];

                for (size_t j = 0; j < place_in_level; ++j)
                {
                    true_func->merge(places[next_place_begin + j], places[place_begin + (j << 1)], arena.get());
                    true_func->merge(places[next_place_begin + j], places[place_begin + (j << 1) + 1], arena.get());
                }

                place_in_level >>= 1;
                place_begin = next_place_begin;
            }
        }

        for (size_t j = ranges_begin; j < ranges_end; ++j)
        {
            size_t local_begin = 0;
            size_t local_end = 0;

            {
                Int64 index = indices_col.getInt(j);
                UInt64 length = lengths_col.getUInt(j);

                /// `getInt` reads a UInt64 index of 2^63 or more as negative, but it is after the end of the array.
                if (is_index_uint64 && index < 0)
                    index = std::numeric_limits<Int64>::max();

                /// Keep the same as in arraySlice: the range is clipped to the array.
                /// The bounds are compared with the remaining size instead of being added to the user-controlled
                /// `index` and `length`, which could wrap around.
                const size_t size = end - begin;

                if (index > 0)
                {
                    const UInt64 offset = static_cast<UInt64>(index) - 1;
                    if (offset < size)
                    {
                        local_begin = offset;
                        local_end = local_begin + std::min<UInt64>(length, size - local_begin);
                    }
                }
                else if (index < 0)
                {
                    /// Written this way to not overflow for the minimum `Int64`.
                    const UInt64 offset_from_end = static_cast<UInt64>(-(index + 1)) + 1;
                    if (offset_from_end <= size)
                    {
                        local_begin = size - offset_from_end;
                        local_end = local_begin + std::min<UInt64>(length, size - local_begin);
                    }
                    else
                    {
                        /// The range starts before the array: skip the part of it that is before the start.
                        const UInt64 before_start = offset_from_end - size;
                        if (length > before_start)
                            local_end = std::min<UInt64>(length - before_start, size);
                    }
                }
            }

            size_t place_begin = (local_begin + minimum_step - 1) / minimum_step;
            size_t place_end = local_end / minimum_step;

            AggregateDataPtr place = arena->alignedAlloc(agg_func.sizeOfData(), agg_func.alignOfData());
            agg_func.create(place);

            SCOPE_EXIT_MEMORY_SAFE({
                agg_func.destroy(place);
            });

            if (place_begin < place_end)
            {
                /// In this case, we can use pre-aggregated data.

                /// Aggregate rows before
                add_rows(place, local_begin, place_begin * minimum_step);

                /// Aggregate using pre-aggretated data
                {
                    size_t level = 0;
                    size_t place_curr = place_begin;

                    while (place_curr < place_end)
                    {
                        while (((place_curr >> level) & 1) == 0 && place_curr + (2 << level) <= place_end)
                            level += 1;
                        while (place_curr + (1 << level) > place_end)
                            level -= 1;

                        size_t place_offset = 0;
                        if (level)
                            place_offset = place_offsets[static_cast<ssize_t>(level) - 1];

                        true_func->merge(place, places[place_offset + (place_curr >> level)], arena.get());
                        place_curr += 1 << level;
                    }
                }

                /// Aggregate rows after
                add_rows(place, place_end * minimum_step, local_end);
            }
            else
            {
                /// In this case, we can not use pre-aggregated data.

                add_rows(place, local_begin, local_end);
            }
            /// We should use insertMergeResultInto to insert result into ColumnAggregateFunction
            /// correctly if result contains AggregateFunction's states
            agg_func.insertMergeResultInto(place, result_data, arena.get());
        }
    }

    return result_holder;
}


namespace
{

class FunctionArrayReduceInRangesOverloadResolver final : public IFunctionOverloadResolver, private WithContext
{
public:
    static constexpr auto name = "arrayReduceInRanges";
    static FunctionOverloadResolverPtr create(ContextPtr context_) { return std::make_unique<FunctionArrayReduceInRangesOverloadResolver>(context_); }
    explicit FunctionArrayReduceInRangesOverloadResolver(ContextPtr context_)
        : WithContext(context_)
        , cast_fixed_string_to_string_strip_trailing_zeros(AggregateFunctionFactory::getCastFixedStringToStringStripTrailingZeros())
        , parameters_cast_fixed_string_to_string_strip_trailing_zeros(
              context_ && context_->getSettingsRef()[Setting::cast_fixed_string_to_string_strip_trailing_zeros])
    {
    }

    /// The adaptors for `Dynamic` and `Variant` arguments hash the resolver rather than the built function, see
    /// `IFunctionOverloadResolver::updateHash`. The aggregate built from it captures the conversion mode of
    /// `FixedString` to `String`, see `IAggregateFunction::updateHash`. Hash the mode the aggregate is created with,
    /// which is not the one of the scope of this function if a subquery overrides the setting. Also hash the mode
    /// of the scope of this function: the parameters of the aggregate are evaluated from its constant name in this
    /// scope, e.g. the delimiter `toString(toFixedString('x', 2))` of `groupConcat`.
    void updateHash(SipHash & hash) const override
    {
        hash.update(cast_fixed_string_to_string_strip_trailing_zeros);
        hash.update(parameters_cast_fixed_string_to_string_strip_trailing_zeros);
    }

    String getName() const override { return name; }
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// Declarative signature — like `arrayReduce` but per-range; the result
    /// is `Array(R)` where `R` is the named aggregator's finalised return
    /// type computed over the array element types.
    String getSignatureString() const override
    {
        return "(const a String, Array(Tuple(UInt, UInt)), Array(T1 : Any), ...) -> Array(aggregateFunctionReturnType(AggregateFunction(a, T1, ...)))";
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return make_intrusive<DataTypeArray>(resolveAggregateFunction(arguments)->getResultType());
    }

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & return_type) const override
    {
        /// buildImpl receives the original arguments which may still have Nullable and/or LowCardinality
        /// wrappers, because the framework only unwraps these for getReturnTypeImpl, not for buildImpl.
        auto args_without_nullable = createBlockWithNestedColumns(arguments);
        for (auto & arg : args_without_nullable)
        {
            arg.type = recursiveRemoveLowCardinality(arg.type);
            arg.column = recursiveRemoveLowCardinality(arg.column);
        }
        auto aggregate_function = resolveAggregateFunction(args_without_nullable);
        auto function = std::make_shared<FunctionArrayReduceInRanges>(std::move(aggregate_function));

        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;

        return std::make_unique<FunctionToFunctionBaseAdaptor>(function, data_types, return_type);
    }

private:
    const bool cast_fixed_string_to_string_strip_trailing_zeros;
    const bool parameters_cast_fixed_string_to_string_strip_trailing_zeros;
    CachedAggregateFunctionNameAndParameters parsed_aggregate_function_name;

    AggregateFunctionPtr resolveAggregateFunction(const ColumnsWithTypeAndName & arguments) const
    {
        if (arguments.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Number of arguments for function {} doesn't match: passed {}, should be at least 3.",
                getName(), arguments.size());

        const ColumnConst * aggregate_function_name_column = checkAndGetColumnConst<ColumnString>(arguments[0].column.get());
        if (!aggregate_function_name_column)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument for function {} must be constant string: "
                "name of aggregate function.", getName());

        const DataTypeArray * ranges_type_array = checkAndGetDataType<DataTypeArray>(arguments[1].type.get());
        if (!ranges_type_array)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Second argument for function {} must be an array of ranges.",
                getName());
        const DataTypeTuple * ranges_type_tuple = checkAndGetDataType<DataTypeTuple>(ranges_type_array->getNestedType().get());
        if (!ranges_type_tuple || ranges_type_tuple->getElements().size() != 2)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Each array element in the second argument for function {} must be a tuple (index, length).",
                            getName());
        if (!isNativeInteger(ranges_type_tuple->getElements()[0]))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "First tuple member in the second argument for function {} must be ints or uints.", getName());
        if (!WhichDataType(ranges_type_tuple->getElements()[1]).isNativeUInt())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Second tuple member in the second argument for function {} must be uints.", getName());

        DataTypes argument_types(arguments.size() - 2);
        for (size_t i = 2, size = arguments.size(); i < size; ++i)
        {
            const DataTypeArray * arg = checkAndGetDataType<DataTypeArray>(arguments[i].type.get());
            if (!arg)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "Argument {} for function {} must be an array but it has type {}.",
                                i, getName(), arguments[i].type->getName());

            argument_types[i - 2] = arg->getNestedType();
        }

        String aggregate_function_name_with_params = aggregate_function_name_column->getValue<String>();

        if (aggregate_function_name_with_params.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "First argument for function {} (name of aggregate function) cannot be empty.", getName());

        String aggregate_function_name;
        Array params_row;
        parsed_aggregate_function_name.get(
            aggregate_function_name_with_params, aggregate_function_name, params_row, "function " + getName(),
            [this] { return getContext(); });

        AggregateFunctionProperties properties;
        auto action = NullsAction::EMPTY;
        auto aggregate_function = AggregateFunctionFactory::instance().get(aggregate_function_name, action, argument_types, params_row, properties);
        parsed_aggregate_function_name.checkAllowedBySettings(
            aggregate_function_name_with_params, *aggregate_function, [this] { return getContext(); });
        return aggregate_function;
    }
};

}


REGISTER_FUNCTION(ArrayReduceInRanges)
{
    FunctionDocumentation::Description description = R"(
Applies an aggregate function to array elements in the given ranges and returns an array containing the result corresponding to each range.
The function will return the same result as multiple `arrayReduce(agg_func, arraySlice(arr1, index, length), ...)`.
The only difference is that the length is unsigned: a length greater than the maximum `Int64` value selects the rest of the array,
while `arraySlice` interprets such a value as a negative length. Likewise, a `UInt64` index greater than the maximum `Int64` value
is after the end of the array.
)";
    FunctionDocumentation::Syntax syntax = "arrayReduceInRanges(agg_f, ranges, arr1[, arr2, ... ,arrN])";
    FunctionDocumentation::Arguments arguments = {
        {"agg_f", "The name of the aggregate function to use.", {"String"}},
        {"ranges", "The range over which to aggregate. An array of tuples, `(i, r)` containing the index `i` from which to begin from and the range `r` over which to aggregate.", {"Array(T)", "Tuple(T)"}},
        {"arr1[, arr2, ... ,arrN]", "N arrays as arguments to the aggregate function.", {"Array(T)"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array containing results of the aggregate function over the specified ranges", {"Array(T)"}};
    FunctionDocumentation::Examples examples = {{"Usage example", R"(
SELECT arrayReduceInRanges(
    'sum',
    [(1, 5), (2, 3), (3, 4), (4, 4)],
    [1000000, 200000, 30000, 4000, 500, 60, 7]
) AS res)", R"(
┌─res─────────────────────────┐
│ [1234500,234000,34560,4567] │
└─────────────────────────────┘
)"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 4};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Array;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionArrayReduceInRangesOverloadResolver>(documentation);
}

}
