#include <AggregateFunctions/AggregateFunctionCount.h>
#include <AggregateFunctions/AggregateFunctionSum.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionNull.h>
#include <AggregateFunctions/Combinators/AggregateFunctionOrFill.h>
#include <AggregateFunctions/Combinators/AggregateFunctionResample.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Common/typeid_cast.h>

#include <memory>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// When only the value or the key is nullable, unwrap that column once per batch.
/// An array result needs the same serialized flag as the variadic null adapter.
template <typename Key>
class NullableResample final : public AggregateFunctionNullBase<false, true, NullableResample<Key>>
{
    using Base = AggregateFunctionNullBase<false, true, NullableResample<Key>>;

public:
    using Base::Base;
    using Base::nested_function;

    void add(AggregateDataPtr place, const IColumn ** columns, size_t row, Arena * arena) const override
    {
        const IColumn * nested[2];
        const auto * nulls = unwrap(columns, nested);
        if (!nulls[row])
            nested_function->add(place, nested, row, arena);
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t first, size_t last, AggregateDataPtr * places, size_t offset,
        const IColumn ** columns, Arena * arena, ssize_t filter = -1) const override
    {
        if (filter >= 0 || first == last)
            return Base::addBatchWithNonNullPlaces(first, last, places, offset, columns, arena, filter);

        const IColumn * nested[2];
        const auto * nulls = unwrap(columns, nested);
        if (memoryIsZero(nulls, first, last))
            nested_function->addBatchWithNonNullPlaces(first, last, places, offset, nested, arena);
        else
            static_cast<const AggregateFunctionResample<Key> &>(*nested_function)
                .addBatchNotNull(first, last, places, offset, nested, arena, nulls);
    }

    void addBatchSinglePlace( /// NOLINT
        size_t first, size_t last, AggregateDataPtr place,
        const IColumn ** columns, Arena * arena, ssize_t filter = -1) const override
    {
        if (filter >= 0 || first == last)
            return Base::addBatchSinglePlace(first, last, place, columns, arena, filter);

        const IColumn * nested[2];
        const auto * nulls = unwrap(columns, nested);
        nested_function->addBatchSinglePlaceNotNull(first, last, place, nested, nulls, arena);
    }

    void insertResultIntoBatch(
        size_t first, size_t last, AggregateDataPtr * places, size_t offset, IColumn & to, Arena * arena) const override
    {
        nested_function->insertResultIntoBatch(first, last, places, offset, to, arena);
    }

private:
    const size_t nullable_index = this->argument_types.front()->isNullable() ? 0 : 1;

    const UInt8 * unwrap(const IColumn ** columns, const IColumn ** nested) const
    {
        const auto & nullable = assert_cast<const ColumnNullable &>(*columns[nullable_index]);
        nested[nullable_index] = &nullable.getNestedColumn();
        nested[1 - nullable_index] = columns[1 - nullable_index];
        return nullable.getNullMapData().data();
    }
};

/// Store sums or counts consecutively. For `-OrNull`, keep one presence byte per bucket
/// after the values. This avoids up to 15 bytes of padding per bucket.
template <typename Key, typename Function, typename Data>
class NumericResample final : public AggregateFunctionResample<Key>
{
    using Base = AggregateFunctionResample<Key>;

    const Function & function; /// Owned by the nested aggregate.
    const bool or_null;

public:
    NumericResample(
        const AggregateFunctionPtr & nested, Key lower, Key upper, size_t width,
        const DataTypes & arguments, const Array & params, const Function & function_, bool or_null_)
        : Base(nested, lower, upper, width, arguments, params)
        , function(function_)
        , or_null(or_null_)
    {
        static_assert(std::is_trivially_destructible_v<Data>);
        chassert(function.sizeOfData() == sizeof(Data));
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return ::Memory::alignUp((sizeof(Data) + or_null) * this->total, alignof(Data));
    }

    void create(AggregateDataPtr place) const override
    {
        std::uninitialized_value_construct_n(reinterpret_cast<Data *>(place), this->total);
        if (or_null)
            memset(flags(place), 0, this->total);
    }

    void destroy(AggregateDataPtr) const noexcept override { }
    void destroyUpToState(AggregateDataPtr) const noexcept override { }

    void add(AggregateDataPtr place, const IColumn ** columns, size_t row, Arena * arena) const override
    {
        const Key key = this->readKey(*columns[this->last_col], row);
        if (key >= this->begin && key < this->end)
            addAt(place, (key - this->begin) / this->step, columns, row, arena);
    }

    /// Preserve the serialized order. Each presence byte follows its value.
    void serialize(ConstAggregateDataPtr place, WriteBuffer & buf, std::optional<size_t> version) const override
    {
        for (size_t i = 0; i < this->total; ++i)
        {
            function.serialize(place + sizeof(Data) * i, buf, version);
            if (or_null)
                writeChar(flags(place)[i], buf);
        }
    }

    void deserialize(AggregateDataPtr place, ReadBuffer & buf, std::optional<size_t> version, Arena * arena) const override
    {
        for (size_t i = 0; i < this->total; ++i)
        {
            function.deserialize(place + sizeof(Data) * i, buf, version, arena);
            if (or_null)
                readChar(flags(place)[i], buf);
        }
    }

    [[nodiscard]] bool isLargeMergePair(ConstAggregateDataPtr, ConstAggregateDataPtr) const override { return false; }

    void mergeImpl(AggregateDataPtr place, ConstAggregateDataPtr rhs, ThreadPool &, std::atomic<bool> &, Arena * arena) const override
    {
        mergeImpl(place, rhs, arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr __restrict rhs, Arena *) const override
    {
        const size_t n = this->total;
        auto * dst = reinterpret_cast<Data *>(place);
        const auto * src = reinterpret_cast<const Data *>(rhs);
        for (size_t i = 0; i < n; ++i)
        {
            if constexpr (std::is_same_v<Data, AggregateFunctionCountData>)
                dst[i].count = common::addIgnoreOverflow(dst[i].count, src[i].count);
            else
                dst[i].merge(src[i]);
        }
        if (or_null)
        {
            auto * present = flags(place);
            const auto * other = flags(rhs);
            for (size_t i = 0; i < n; ++i)
                present[i] |= other[i];
        }
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t first, size_t last, AggregateDataPtr * places, size_t offset,
        const IColumn ** columns, Arena * arena, ssize_t filter = -1) const override
    {
        const auto * include = filter < 0 ? nullptr : assert_cast<const ColumnUInt8 &>(*columns[filter]).getData().data();
        if (!addRows(first, last, columns, [&](size_t i) { return places[i] + offset; }, include, nullptr))
            Base::addBatchWithNonNullPlaces(first, last, places, offset, columns, arena, filter);
    }

    void addBatchNotNull(
        size_t first, size_t last, AggregateDataPtr * places, size_t offset,
        const IColumn ** columns, Arena * arena, const UInt8 * nulls) const override
    {
        if (!addRows(first, last, columns, [&](size_t i) { return places[i] + offset; }, nullptr, nulls))
            Base::addBatchNotNull(first, last, places, offset, columns, arena, nulls);
    }

    void addBatchSinglePlace( /// NOLINT
        size_t first, size_t last, AggregateDataPtr place,
        const IColumn ** columns, Arena * arena, ssize_t filter = -1) const override
    {
        if (filter >= 0 || !addRows(first, last, columns, [&](size_t) { return place; }, nullptr, nullptr))
            Base::addBatchSinglePlace(first, last, place, columns, arena, filter);
    }

    void addBatchSinglePlaceNotNull( /// NOLINT
        size_t first, size_t last, AggregateDataPtr place, const IColumn ** columns,
        const UInt8 * nulls, Arena * arena, ssize_t filter = -1) const override
    {
        if (filter >= 0 || !addRows(first, last, columns, [&](size_t) { return place; }, nullptr, nulls))
            Base::addBatchSinglePlaceNotNull(first, last, place, columns, nulls, arena, filter);
    }

    void insertResultInto(AggregateDataPtr place, IColumn & to, Arena * arena) const override
    {
        insertResultIntoBatch(0, 1, &place, 0, to, arena);
    }

    /// The output array owns all numeric values. Rollback does not need the per-bucket states.
    void rollbackInsertResult(ConstAggregateDataPtr, IColumn & to) const noexcept override
    {
        to.popBack(1);
    }

    void insertMergeResultInto(AggregateDataPtr place, IColumn & to, Arena * arena) const override
    {
        insertResultInto(place, to, arena);
    }

    void insertResultIntoBatch(
        size_t first, size_t last, AggregateDataPtr * places, size_t offset, IColumn & to, Arena *) const override
    {
        if (first == last)
            return;
        const size_t count = last - first;
        using Result = decltype(result(Data{}));
        auto & array = assert_cast<ColumnArray &>(to);
        auto & column = array.getData();
        auto * nullable = or_null ? &assert_cast<ColumnNullable &>(column) : nullptr;
        auto & values = assert_cast<ColumnVectorOrDecimal<Result> &>(nullable ? nullable->getNestedColumn() : column).getData();
        auto & offsets = array.getOffsets();
        const size_t start = values.size();
        const size_t n = this->total;
        const size_t rows = offsets.size();
        size_t length = 0;
        size_t end_pos = 0;
        if (common::mulOverflow(count, n, length) || common::addOverflow(start, length, end_pos))
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Too many result elements for {}", this->getName());

        /// Allocate once per batch. For individual inserts, preserve geometric growth.
        auto reserve = [&](auto & data)
        {
            if (start == 0 && count > 1)
                data.reserve_exact(end_pos);
            else
                data.reserve(end_pos);
        };
        offsets.reserve(rows + count);
        reserve(values);
        UInt8 * nulls = nullptr;
        if (nullable)
        {
            auto & null_map = nullable->getNullMapData();
            reserve(null_map);
            null_map.resize_assume_reserved(end_pos);
            nulls = null_map.data();
        }
        values.resize_assume_reserved(end_pos);
        offsets.resize_assume_reserved(rows + count);
        for (size_t row = 0; row < count; ++row)
        {
            const auto * place = places[first + row] + offset;
            const size_t pos = start + row * n;
            if (nulls)
            {
                const auto * present = flags(place);
                for (size_t i = 0; i < n; ++i)
                    nulls[pos + i] = !present[i];
            }
            for (size_t i = 0; i < n; ++i)
            {
                const auto & value = *reinterpret_cast<const Data *>(place + i * sizeof(Data));
                values[pos + i] = result(value);
            }
            offsets[rows + row] = pos + n;
        }
    }

private:
    auto flags(auto * place) const { return place + sizeof(Data) * this->total; }

    void addAt(AggregateDataPtr place, size_t index, const IColumn ** columns, size_t row, Arena * arena) const
    {
        function.add(place + index * sizeof(Data), columns, row, arena);
        if (or_null)
            flags(place)[index] = 1;
    }

    template <typename Place>
    bool addRows(
        size_t first, size_t last, const IColumn ** columns, Place place_at, const UInt8 * include, const UInt8 * nulls) const
    {
        if (first == last)
            return true;
        const Key lower = this->begin;
        const Key upper = this->end;
        const size_t step = this->step;
        return this->withKeys(*columns[this->last_col], [&](const auto * keys)
        {
            for (size_t i = first; i < last; ++i)
            {
                if ((include && !include[i]) || (nulls && nulls[i]))
                    continue;
                const auto key = keys[i];
                if (key >= lower && key < upper)
                {
                    const size_t delta = key - lower;
                    addAt(place_at(i), step == 1 ? delta : delta / step, columns, i, nullptr);
                }
            }
        });
    }

    static auto result(const Data & value)
    {
        if constexpr (std::is_same_v<Data, AggregateFunctionCountData>)
            return value.count;
        else
            return value.get();
    }
};

template <typename Key>
AggregateFunctionPtr
makeResample(const AggregateFunctionPtr & nested, Key lower, Key upper, size_t width, const DataTypes & arguments, const Array & params)
{
    /// Match concrete functions, since wrappers such as `-State` need each bucket in its original layout.
    const bool or_null = typeid_cast<const AggregateFunctionOrFill<true> *>(nested.get()) != nullptr;
    const auto inner = or_null ? nested->getNestedFunction() : nested;
    auto make = [&]<typename Function, typename Data>() -> AggregateFunctionPtr
    {
        if (const auto * function = typeid_cast<const Function *>(inner.get()))
            return std::make_shared<NumericResample<Key, Function, Data>>(
                nested, lower, upper, width, arguments, params, *function, or_null);
        return nullptr;
    };
    if (auto count = make.template operator()<AggregateFunctionCount, AggregateFunctionCountData>())
        return count;

    /// Match the accumulator type of `sum` for native numbers and decimals up to 128 bits.
    /// Other accumulators and `sumWithOverflow` use the general implementation.
    auto make_sum = [&]<typename T>()
    {
        using Result = std::conditional_t<is_decimal<T>, Decimal128, NearestFieldType<T>>;
        using Data = AggregateFunctionSumData<Result>;
        return make.template operator()<AggregateFunctionSum<T, Result, Data, AggregateFunctionTypeSum>, Data>();
    };

#define TRY_SUM(T) \
    if (auto sum = make_sum.template operator()<T>()) \
        return sum;
    FOR_BASIC_NUMERIC_TYPES(TRY_SUM)
    TRY_SUM(Decimal32)
    TRY_SUM(Decimal64)
    TRY_SUM(Decimal128)
#undef TRY_SUM

    return std::make_shared<AggregateFunctionResample<Key>>(nested, lower, upper, width, arguments, params);
}

class AggregateFunctionCombinatorResample final : public IAggregateFunctionCombinator
{
public:
    [[nodiscard]] String getName() const override
    {
        return "Resample";
    }

    [[nodiscard]] DataTypes transformArguments(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Incorrect number of arguments for aggregate function with {} suffix", getName());

        return DataTypes(arguments.begin(), arguments.end() - 1);
    }

    [[nodiscard]] VectorWithMemoryTracking<size_t> getVariantArgumentsToConvert(const DataTypes & arguments) const override
    {
        if (!arguments.empty() && isVariant(arguments.back()))
            return {arguments.size() - 1};
        return {};
    }

    [[nodiscard]] VariantArgumentsOfNestedFunction getVariantArgumentsOfNestedFunction() const override { return VariantArgumentsOfNestedFunction::ConvertedAround; }

    [[nodiscard]] Array transformParameters(const Array & params) const override
    {
        if (params.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                    "Incorrect number of parameters for aggregate function with {} suffix", getName());

        return Array(params.begin(), params.end() - 3);
    }

    [[nodiscard]] AggregateFunctionPtr transformAggregateFunction(
        const AggregateFunctionPtr & nested_function,
        const AggregateFunctionProperties &,
        const DataTypes & arguments,
        const Array & params) const override
    {
        WhichDataType which{arguments.back()};

        if (params.size() < 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of parameters for aggregate function with {} suffix", getName());

        if (which.isNativeUInt() || which.isDate() || which.isDateTime() || which.isDateTime64())
        {
            UInt64 begin = params[params.size() - 3].safeGet<UInt64>();
            UInt64 end = params[params.size() - 2].safeGet<UInt64>();

            UInt64 step = params[params.size() - 1].safeGet<UInt64>();

            return makeResample<UInt64>(
                nested_function,
                begin,
                end,
                step,
                arguments,
                params);
        }

        if (which.isNativeInt() || which.isEnum() || which.isInterval())
        {
            Int64 begin = 0;
            Int64 end = 0;

            // notice: UInt64 -> Int64 may lead to overflow
            if (!params[params.size() - 3].tryGet<Int64>(begin))
                begin = params[params.size() - 3].safeGet<UInt64>();
            if (!params[params.size() - 2].tryGet<Int64>(end))
                end = params[params.size() - 2].safeGet<UInt64>();

            UInt64 step = params[params.size() - 1].safeGet<UInt64>();

            return makeResample<Int64>(
                nested_function,
                begin,
                end,
                step,
                arguments,
                params);
        }

        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal types of argument for aggregate function {}, the type "
                        "of the last argument should be native integer or integer-like", getName());
    }
};

}

template <typename Key>
AggregateFunctionPtr AggregateFunctionResample<Key>::getOwnNullAdapter(
    const AggregateFunctionPtr & self, const DataTypes & types, const Array & params, const AggregateFunctionProperties &) const
{
    if (types.size() == 2 && types.front()->isNullable() != types.back()->isNullable())
        return std::make_shared<NullableResample<Key>>(self, types, params);
    return nullptr;
}

void registerAggregateFunctionCombinatorResample(AggregateFunctionCombinatorFactory & factory);
void registerAggregateFunctionCombinatorResample(AggregateFunctionCombinatorFactory & factory)
{
    factory.registerCombinator(std::make_shared<AggregateFunctionCombinatorResample>(), Documentation{
        .description = "Applied as a suffix to an aggregate function name (e.g. `sumResample`), it partitions the data into intervals `[start, end)` of width `step` according to a resampling key column and aggregates each interval separately, returning an array of results. `start` must be less than `end`: a range that spans no interval throws an exception. The interval bounds and step are passed in the first parameter list; the nested aggregate function arguments and the resampling key are passed in the second.",
        .syntax = "<aggregate_function>Resample(start, end, step)(<aggregate_function_arguments>, resampling_key)",
        .related = {}});
}

}
