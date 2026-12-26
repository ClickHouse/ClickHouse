#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/SingleValueData.h>
#include <AggregateFunctions/SingleValueDataTuple.h>
#include <AggregateFunctions/StoredFixedSizeValues.h>
#include <Columns/ColumnTuple.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/Prefetching.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <base/unaligned.h>

#include <variant>


namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

namespace
{

template <class ResultType, class ValueType>
struct AggregateFunctionArgMinMaxData
{
private:
    ResultType result_data;
    ValueType value_data;

public:
    ResultType & result() { return result_data; }
    [[nodiscard]] const ResultType & result() const { return result_data; }
    ValueType & value() { return value_data; }
    [[nodiscard]] const ValueType & value() const { return value_data; }

    /// A numeric result has no layout that the states share. An empty type keeps the hundreds of numeric
    /// instantiations as they were: it takes no space in the function, and `allocatesMemoryInArena` stays a
    /// constant for them.
    using ResultLayout = std::monostate;
    static ResultLayout createResultLayout(const DataTypePtr &) { return {}; }

    AggregateFunctionArgMinMaxData() = default;
    AggregateFunctionArgMinMaxData(const DataTypePtr &, const ResultLayout &) {}

    static bool allocatesMemoryInArena(TypeIndex, const ResultLayout &)
    {
        return ResultType::allocatesMemoryInArena() || ValueType::allocatesMemoryInArena();
    }
};

/// The fixed-size result of `argMin` and `argMax`, stored as `StoredValueOfWidth` of its width (see `StoredFixedSizeValues.h`).
template <typename Storage_>
struct ArgMinMaxResultOfWidth
{
    using Storage = Storage_;

    Storage value{};
    bool has_value = false;

    static constexpr bool allocatesMemoryInArena() { return false; }

    [[nodiscard]] bool has() const { return has_value; }
    [[nodiscard]] Storage get() const { return value; }

    void set(const IColumn & column, size_t row_num, Arena *)
    {
        has_value = true;
        value = loadStoredValue<Storage>(column, row_num);
    }

    void set(const ArgMinMaxResultOfWidth & to, Arena *)
    {
        if (to.has_value)
        {
            has_value = true;
            value = to.value;
        }
    }

    void write(WriteBuffer & out, const ISerialization &) const
    {
        writeBinary(has_value, out);
        if (has_value)
            writeBinaryLittleEndian(value, out);
    }

    void read(ReadBuffer & buf, const ISerialization &, const DataTypePtr &, Arena *)
    {
        readBinary(has_value, buf);
        if (has_value)
            readBinaryLittleEndian(value, buf);
    }

    void insertResultInto(IColumn & to, const DataTypePtr &) const
    {
        unalignedStore<Storage>(appendStoredValues<Storage>(to, 1), value);
    }
};

template <class ValueType>
struct AggregateFunctionArgMinMaxDataGeneric
{
private:
    /// Raw storage populated by `generateSingleValueFromType` via placement construction in the
    /// `DataTypePtr` constructor. Default-initializing with `{}` would zero the whole block on every
    /// aggregate-state creation (hot for high-cardinality `GROUP BY`); skip it deliberately.
    SingleValueDataBaseMemoryBlock result_data; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    ValueType value_data;

public:
    SingleValueDataBase & result() { return result_data.get(); }
    [[nodiscard]] const SingleValueDataBase & result() const { return result_data.get(); }
    ValueType & value() { return value_data; }
    [[nodiscard]] const ValueType & value() const { return value_data; }

    /// The layout of a `Tuple` result, which `SingleValueDataTuple` keeps, and null for a result type without
    /// one (see `SingleValueTupleLayout::create`).
    using ResultLayout = std::unique_ptr<const SingleValueTupleLayout>;
    static ResultLayout createResultLayout(const DataTypePtr & result_type) { return SingleValueTupleLayout::create(result_type); }

    [[noreturn]] AggregateFunctionArgMinMaxDataGeneric() // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AggregateFunctionArgMinMaxData initialized empty");
    }

    /// The caller guarantees that `result_layout` outlives the state.
    AggregateFunctionArgMinMaxDataGeneric(const DataTypePtr & result_type, const ResultLayout & result_layout) // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        : value_data()
    {
        if (result_layout)
            new (&result_data.memory) SingleValueDataTuple(*result_layout);
        else
            generateSingleValueFromType(result_type, result_data);
    }

    static bool allocatesMemoryInArena(TypeIndex result_type_index, const ResultLayout & result_layout)
    {
        const bool result_allocates
            = result_layout ? SingleValueDataTuple::allocatesMemoryInArena() : singleValueTypeAllocatesMemoryInArena(result_type_index);
        return result_allocates || ValueType::allocatesMemoryInArena();
    }

    ~AggregateFunctionArgMinMaxDataGeneric() { result().~SingleValueDataBase(); }
};

static_assert(
    sizeof(AggregateFunctionArgMinMaxDataGeneric<Int8>) <= 2 * SingleValueDataBase::MAX_STORAGE_SIZE,
    "Incorrect size of AggregateFunctionArgMinMaxData struct");

/// The validation and throw paths are outlined into non-template functions: they would otherwise
/// be duplicated (together with the exception-message formatting) into the constructor and
/// `deserialize` of every one of the hundreds of template instantiations below.
NO_INLINE void validateArgMinMaxValueType(const DataTypePtr & type_val, const String & function_name)
{
    if (!type_val->isComparable())
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of second argument of aggregate function {} because the values of that data type are not comparable",
            type_val->getName(),
            function_name);

    auto check_not_dynamic_or_variant = [&](const IDataType & type)
    {
        if (isDynamic(type) || isVariant(type))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Illegal type {} of argument of aggregate function {} because the values of that data type can contain values with "
                "different data types. Consider using typed subcolumns or cast column to a specific data type{}",
                type_val->getName(),
                function_name,
                getNumericVariantSupertypeHint(type.getPtr()));
    };
    forEachInTypeTree(*type_val, check_not_dynamic_or_variant);
}

[[noreturn]] NO_INLINE void throwArgMinMaxInvalidDeserializedState(const String & function_name, bool has_value, bool has_result)
{
    throw Exception(
        ErrorCodes::INCORRECT_DATA,
        "Invalid state of the aggregate function {}: has_value ({}) != has_result ({})",
        function_name,
        has_value,
        has_result);
}

/// Whether the result of `Data` has its type chosen at runtime, as in `AggregateFunctionArgMinMaxDataGeneric`.
template <typename Data>
constexpr bool has_runtime_result_type
    = std::is_same_v<std::remove_cvref_t<decltype(std::declval<const Data &>().result())>, SingleValueDataBase>;

template <typename Result>
constexpr bool is_result_of_width = false;

template <typename Storage>
constexpr bool is_result_of_width<ArgMinMaxResultOfWidth<Storage>> = true;

/// Whether the result of `Data` is an `ArgMinMaxResultOfWidth`.
template <typename Data>
constexpr bool has_result_of_width = is_result_of_width<std::remove_cvref_t<decltype(std::declval<const Data &>().result())>>;

/// Prefetches the cache lines that `[begin, begin + size)` intersects, at most `max_lines` of them.
ALWAYS_INLINE inline void prefetchLines(const void * begin, size_t size, size_t max_lines)
{
    if (size == 0 || max_lines == 0)
        return;
    const uintptr_t first = reinterpret_cast<uintptr_t>(begin) / CH_CACHE_LINE_SIZE;
    const uintptr_t last_in_range = (reinterpret_cast<uintptr_t>(begin) + size - 1) / CH_CACHE_LINE_SIZE;
    const uintptr_t last = first + std::min<uintptr_t>(last_in_range - first, max_lines - 1);
    for (uintptr_t line = first; line <= last; ++line)
        prefetchAddress(reinterpret_cast<const void *>(line * CH_CACHE_LINE_SIZE));
}

/// Returns the first arg value found for the minimum/maximum value. Example: argMin(arg, value).
/// When return_both is true, returns tuple (arg, value). Example: argAndMin(arg, value).
template <typename Data, bool isMin>
class AggregateFunctionArgMinMax final : public IAggregateFunctionDataHelper<Data, AggregateFunctionArgMinMax<Data, isMin>>
{
private:
    const DataTypePtr & type_val;
    const DataTypePtr data_type_res;
    const SerializationPtr serialization_res;
    const DataTypePtr data_type_val;
    const SerializationPtr serialization_val;
    const TypeIndex result_type_index;
    const bool return_both;

    /// The layout of the result, which all states share (see `Data::ResultLayout`). It is empty for the
    /// numeric data.
    [[no_unique_address]] const typename Data::ResultLayout result_layout;

    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionArgMinMax<Data, isMin>>;

public:
    explicit AggregateFunctionArgMinMax(const DataTypes & argument_types_, const Array & parameters_, bool return_both_)
        : Base(argument_types_, parameters_, createResultType(argument_types_, return_both_))
        , type_val(this->argument_types[1])
        , data_type_res(this->argument_types[0])
        , serialization_res(this->argument_types[0]->getDefaultSerialization())
        , data_type_val(this->argument_types[1])
        , serialization_val(this->argument_types[1]->getDefaultSerialization())
        , result_type_index(WhichDataType(this->argument_types[0]).idx)
        , return_both(return_both_)
        , result_layout(Data::createResultLayout(this->argument_types[0]))
    {
        validateArgMinMaxValueType(type_val, getName());
    }

    static DataTypePtr createResultType(const DataTypes & argument_types_, bool return_both_)
    {
        if (return_both_)
        {
            DataTypes types = {argument_types_[0], argument_types_[1]};
            return make_intrusive<DataTypeTuple>(std::move(types));
        }
        return argument_types_[0];
    }

    /// Parameters are non-semantic here and never reach the serialized state, so parameterized and
    /// parameterless states share one representation and stay Merge-/CAST-compatible.
    [[nodiscard]] DataTypePtr getNormalizedStateType() const override
    {
        DataTypes normalized_argument_types;
        normalized_argument_types.reserve(this->argument_types.size());
        for (const auto & arg : this->argument_types)
            normalized_argument_types.emplace_back(arg->getNormalizedType());
        return make_intrusive<DataTypeAggregateFunction>(this->shared_from_this(), normalized_argument_types, Array{});
    }

    void create(AggregateDataPtr __restrict place) const override /// NOLINT
    {
        new (place) Data(data_type_res, result_layout);
    }

    [[nodiscard]] String getName() const override
    {
        if (return_both)
        {
            if constexpr (isMin)
                return "argAndMin";
            else
                return "argAndMax";
        }
        else
        {
            if constexpr (isMin)
                return "argMin";
            else
                return "argMax";
        }
    }

    /// The row with the extreme value, the second argument, of the rows that a state receives, and the first
    /// of several rows with that value, because the value replaces the kept one only when it is strictly
    /// better. The values compare as in `min` and `max`, so the same rules hold: selecting the row needs a
    /// total order of the values, and without one a repeated row still changes nothing.
    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        if (singleValueTypeIsTotallyOrdered(type_val))
            return {.kind = AggregateFunctionRowSelection::Kind::BestRow, .ordering_argument = 1, .largest = !isMin};
        return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if constexpr (isMin)
        {
            if (this->data(place).value().setIfSmaller(*columns[1], row_num, arena))
                this->data(place).result().set(*columns[0], row_num, arena);
        }
        else
        {
            if (this->data(place).value().setIfGreater(*columns[1], row_num, arena))
                this->data(place).result().set(*columns[0], row_num, arena);
        }
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t, Arena * arena) const override
    {
        add(place, columns, 0, arena);
    }

    /// Only for a number the batch search agrees with `add`. For a string it may pick another row of equal
    /// values than the first, and other types also order NaN and NULL nested in the value differently.
    [[nodiscard]] bool canOptimizeEqualKeysRanges() const override
    {
        using ValueData = std::decay_t<decltype(std::declval<const Data &>().value())>;
        return !std::is_same_v<ValueData, SingleValueDataString> && !std::is_same_v<ValueData, SingleValueDataGeneric>
            && !std::is_same_v<ValueData, SingleValueDataGenericWithColumn>;
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        std::optional<size_t> idx;
        if (if_argument_pos >= 0)
        {
            const auto & if_map = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            if constexpr (isMin)
                idx = this->data(place).value().getSmallestIndexNotNullIf(*columns[1], nullptr, if_map.data(), row_begin, row_end);
            else
                idx = this->data(place).value().getGreatestIndexNotNullIf(*columns[1], nullptr, if_map.data(), row_begin, row_end);
        }
        else
        {
            if constexpr (isMin)
                idx = this->data(place).value().getSmallestIndex(*columns[1], row_begin, row_end);
            else
                idx = this->data(place).value().getGreatestIndex(*columns[1], row_begin, row_end);
        }

        if (idx)
            add(place, columns, *idx, arena);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        const UInt8 * __restrict null_map,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        std::optional<size_t> idx;
        if (if_argument_pos >= 0)
        {
            const auto & if_map = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            if constexpr (isMin)
                idx = this->data(place).value().getSmallestIndexNotNullIf(*columns[1], null_map, if_map.data(), row_begin, row_end);
            else
                idx = this->data(place).value().getGreatestIndexNotNullIf(*columns[1], null_map, if_map.data(), row_begin, row_end);
        }
        else
        {
            if constexpr (isMin)
                idx = this->data(place).value().getSmallestIndexNotNullIf(*columns[1], null_map, nullptr, row_begin, row_end);
            else
                idx = this->data(place).value().getGreatestIndexNotNullIf(*columns[1], null_map, nullptr, row_begin, row_end);
        }

        if (idx)
            add(place, columns, *idx, arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        if constexpr (isMin)
        {
            if (this->data(place).value().setIfSmaller(this->data(rhs).value(), arena))
                this->data(place).result().set(this->data(rhs).result(), arena);
        }
        else
        {
            if (this->data(place).value().setIfGreater(this->data(rhs).value(), arena))
                this->data(place).result().set(this->data(rhs).result(), arena);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).result().write(buf, *serialization_res);
        this->data(place).value().write(buf, *serialization_val);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        this->data(place).result().read(buf, *serialization_res, data_type_res, arena);
        this->data(place).value().read(buf, *serialization_val, data_type_val, arena);
        if (unlikely(this->data(place).value().has() != this->data(place).result().has()))
            throwArgMinMaxInvalidDeserializedState(getName(), this->data(place).value().has(), this->data(place).result().has());
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override
    {
        return Data::allocatesMemoryInArena(result_type_index, result_layout);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        if (return_both)
        {
            auto & col_tuple = assert_cast<ColumnTuple &>(to);

            this->data(place).result().insertResultInto(col_tuple.getColumn(0), data_type_res);
            this->data(place).value().insertResultInto(col_tuple.getColumn(1), data_type_val);
        }
        else
        {
            this->data(place).result().insertResultInto(to, data_type_res);
        }
    }

    void insertResultIntoBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const override
    {
        if constexpr (has_runtime_result_type<Data>)
        {
            if (result_type_index == TypeIndex::String)
                insertResultsWithPrefetch<true, true>(row_begin, row_end, places, place_offset, to, arena);
            else
                insertResultsWithPrefetch<true, false>(row_begin, row_end, places, place_offset, to, arena);
            return;
        }
        if constexpr (has_result_of_width<Data>)
        {
            if (!return_both)
            {
                insertResultsOfWidth(row_begin, row_end, places, place_offset, to);
                return;
            }
        }
        Base::insertResultIntoBatch(row_begin, row_end, places, place_offset, to, arena);
    }

    void insertResultIntoBatchWithoutDestroying(
        size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const override
    {
        if constexpr (has_runtime_result_type<Data>)
        {
            if (result_type_index == TypeIndex::String)
                insertResultsWithPrefetch<false, true>(row_begin, row_end, places, place_offset, to, arena);
            else
                insertResultsWithPrefetch<false, false>(row_begin, row_end, places, place_offset, to, arena);
            return;
        }
        if constexpr (has_result_of_width<Data>)
        {
            if (!return_both)
            {
                insertResultsOfWidth(row_begin, row_end, places, place_offset, to);
                return;
            }
        }
        Base::insertResultIntoBatchWithoutDestroying(row_begin, row_end, places, place_offset, to, arena);
    }

private:
    /// A state is prefetched this many places ahead, and a long `String` value once its state has arrived.
    static constexpr size_t state_prefetch_distance = 32;
    static constexpr size_t value_prefetch_distance = 16;
    static constexpr size_t max_state_lines = sizeof(Data) / CH_CACHE_LINE_SIZE + 2;
    static constexpr size_t max_value_lines = 4;

    void insertResultsOfWidth(size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to) const
    {
        static_assert(std::is_trivially_destructible_v<Data>);
        using Storage = typename std::remove_cvref_t<decltype(std::declval<const Data &>().result())>::Storage;
        char * dst = appendStoredValues<Storage>(to, row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i)
        {
            unalignedStore<Storage>(dst, this->data(places[i] + place_offset).result().get());
            dst += sizeof(Storage);
        }
    }

    template <bool destroy, bool prefetch_string_values>
    void insertResultsWithPrefetch(
        size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const
    {
        size_t i = row_begin;
        try
        {
            for (; i < row_end; ++i)
            {
                if (i + state_prefetch_distance < row_end)
                    prefetchLines(places[i + state_prefetch_distance] + place_offset, sizeof(Data), max_state_lines);
                if (prefetch_string_values && i + value_prefetch_distance < row_end)
                {
                    const std::string_view value = assert_cast<const SingleValueDataString &>(
                        this->data(places[i + value_prefetch_distance] + place_offset).result()).getValueOutsideState();
                    prefetchLines(value.data(), value.size(), max_value_lines);
                }
                insertResultInto(places[i] + place_offset, to, arena);
                if constexpr (destroy)
                    this->destroyUpToState(places[i] + place_offset);
            }
        }
        catch (...)
        {
            if constexpr (destroy)
                for (; i < row_end; ++i)
                    this->destroy(places[i] + place_offset);
            throw;
        }
    }
};


template <bool isMin, typename ResultType, typename ValueType>
IAggregateFunction * createWithResultOfWidth(const DataTypes & argument_types, const Array & parameters, const bool return_both)
{
    using Data = AggregateFunctionArgMinMaxData<ArgMinMaxResultOfWidth<ResultType>, SingleValueDataFixed<ValueType>>;
    return new AggregateFunctionArgMinMax<Data, isMin>(argument_types, parameters, return_both);
}

template <bool isMin, typename ResultType>
IAggregateFunction * createWithTwoTypesSecond(const DataTypes & argument_types, const Array & parameters, const bool return_both)
{
    switch (WhichDataType(argument_types[1]).idx)
    {
        case TypeIndex::UInt8:
            return createWithResultOfWidth<isMin, ResultType, UInt8>(argument_types, parameters, return_both);
        case TypeIndex::UInt16:
        case TypeIndex::Date:
            return createWithResultOfWidth<isMin, ResultType, UInt16>(argument_types, parameters, return_both);
        case TypeIndex::UInt32:
        case TypeIndex::DateTime:
            return createWithResultOfWidth<isMin, ResultType, UInt32>(argument_types, parameters, return_both);
        case TypeIndex::UInt64:
            return createWithResultOfWidth<isMin, ResultType, UInt64>(argument_types, parameters, return_both);
        case TypeIndex::Int8:
            return createWithResultOfWidth<isMin, ResultType, Int8>(argument_types, parameters, return_both);
        case TypeIndex::Int16:
            return createWithResultOfWidth<isMin, ResultType, Int16>(argument_types, parameters, return_both);
        case TypeIndex::Int32:
        case TypeIndex::Date32:
        case TypeIndex::Time:
            return createWithResultOfWidth<isMin, ResultType, Int32>(argument_types, parameters, return_both);
        case TypeIndex::Int64:
            return createWithResultOfWidth<isMin, ResultType, Int64>(argument_types, parameters, return_both);
        case TypeIndex::Float32:
            return createWithResultOfWidth<isMin, ResultType, Float32>(argument_types, parameters, return_both);
        case TypeIndex::Float64:
            return createWithResultOfWidth<isMin, ResultType, Float64>(argument_types, parameters, return_both);
        case TypeIndex::DateTime64:
            return createWithResultOfWidth<isMin, ResultType, DateTime64>(argument_types, parameters, return_both);
        default:
            return nullptr;
    }
}

template <bool isMin>
IAggregateFunction * createWithTwoTypes(const DataTypes & argument_types, const Array & parameters, const bool return_both)
{
    const DataTypePtr & result_type = argument_types[0];
    switch (WhichDataType(result_type).idx)
    {
        case TypeIndex::UInt8:
        case TypeIndex::Int8:
            return createWithTwoTypesSecond<isMin, StoredValueOfWidth<1>>(argument_types, parameters, return_both);
        case TypeIndex::UInt16:
        case TypeIndex::Int16:
        case TypeIndex::Date:
            return createWithTwoTypesSecond<isMin, StoredValueOfWidth<2>>(argument_types, parameters, return_both);
        case TypeIndex::UInt32:
        case TypeIndex::Int32:
        case TypeIndex::Float32:
        case TypeIndex::Date32:
        case TypeIndex::DateTime:
        case TypeIndex::Time:
        case TypeIndex::Decimal32:
        case TypeIndex::IPv4:
            return createWithTwoTypesSecond<isMin, StoredValueOfWidth<4>>(argument_types, parameters, return_both);
        case TypeIndex::UInt64:
        case TypeIndex::Int64:
        case TypeIndex::Float64:
        case TypeIndex::DateTime64:
        case TypeIndex::Time64:
        case TypeIndex::Decimal64:
            return createWithTwoTypesSecond<isMin, StoredValueOfWidth<8>>(argument_types, parameters, return_both);
        default:
            return nullptr;
    }
}


template <bool isMin>
AggregateFunctionPtr createAggregateFunctionArgMinMax(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *, const bool return_both)
{
    assertBinary(name, argument_types);

    AggregateFunctionPtr result = AggregateFunctionPtr(createWithTwoTypes<isMin>(argument_types, parameters, return_both));

    if (!result)
    {
        const DataTypePtr & value_type = argument_types[1];
        WhichDataType which(value_type);
#define DISPATCH(TYPE) \
        if (which.idx == TypeIndex::TYPE) \
            return AggregateFunctionPtr(new AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxDataGeneric<SingleValueDataFixed<TYPE>>, isMin>(argument_types, parameters, return_both)); /// NOLINT
        FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
        FOR_SINGLE_VALUE_WIDE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

        if (which.idx == TypeIndex::Date)
            return AggregateFunctionPtr(
                new AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxDataGeneric<SingleValueDataFixed<DataTypeDate::FieldType>>, isMin>(
                    argument_types, parameters, return_both));
        if (which.idx == TypeIndex::DateTime)
            return AggregateFunctionPtr(new AggregateFunctionArgMinMax<
                                        AggregateFunctionArgMinMaxDataGeneric<SingleValueDataFixed<DataTypeDateTime::FieldType>>,
                                        isMin>(argument_types, parameters, return_both));
        if (which.idx == TypeIndex::String)
            return AggregateFunctionPtr(new AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxDataGeneric<SingleValueDataString>, isMin>(
                argument_types, parameters, return_both));

        if (canUseFieldForValueData(value_type))
            return AggregateFunctionPtr(
                new AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxDataGeneric<SingleValueDataGeneric>, isMin>(
                    argument_types, parameters, return_both));
        return AggregateFunctionPtr(
            new AggregateFunctionArgMinMax<AggregateFunctionArgMinMaxDataGeneric<SingleValueDataGenericWithColumn>, isMin>(
                argument_types, parameters, return_both));
    }
    return result;
}

}

void registerAggregateFunctionsArgMinArgMax(AggregateFunctionFactory & factory);
void registerAggregateFunctionsArgMinArgMax(AggregateFunctionFactory & factory)
{
    AggregateFunctionProperties properties = {.returns_default_when_only_null = false, .is_order_dependent = true, .variant_arguments_conversion = VariantArgumentsConversion::AllExceptFirst};

    FunctionDocumentation::Description description_argMin = R"(
Calculates the `arg` value for a minimum `val` value. If there are multiple rows with equal `val` being the maximum, which of the associated `arg` is returned is not deterministic.
Both parts the `arg` and the `min` behave as [aggregate functions](/reference/functions/aggregate-functions/index), they both [skip `Null`](/reference/functions/aggregate-functions/index#null-processing) during processing and return not `Null` values if not `Null` values are available.

**See also**

- [Tuple](/reference/data-types/tuple)
    )";
    FunctionDocumentation::Syntax syntax_argMin = R"(
argMin(arg, val)
    )";
    FunctionDocumentation::Parameters parameters_argMin = {};
    FunctionDocumentation::Arguments arguments_argMin = {
        {"arg", "Argument for which to find the maximum value.", {"const String"}},
        {"val", "The minimum value.", {"(U)Int8/16/32/64", "Float*", "Date", "DateTime", "Tuple"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_argMin = {"Returns the `arg` value that corresponds to minimum `val` value. Type matches `arg` type.", {}};
    FunctionDocumentation::Examples examples_argMin = {
    {
        "Basic usage",
        R"(
CREATE TABLE salary
(
    user String,
    salary UInt32
)
ENGINE = Memory AS
SELECT *
FROM VALUES(('worker', 1000), ('manager', 3000), ('director', 5000));

SELECT argMin(user, salary) FROM salary;
        )",
        R"(
┌─argMin(user, salary)─┐
│ worker               │
└──────────────────────┘
        )"
    },
    {
        "Extended example with NULL handling",
        R"(
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = Memory AS
SELECT *
FROM VALUES((NULL, 0), ('a', 1), ('b', 2), ('c', 2), (NULL, NULL), ('d', NULL));

SELECT argMin(a, b), min(b) FROM test;
        )",
        R"(
┌─argMin(a, b)─┬─min(b)─┐
│ a            │      0 │
└──────────────┴────────┘
        )"
    },
    {
        "Using Tuple in arguments",
        R"(
SELECT argMin(a, (b, a)), min(tuple(b, a)) FROM test;
        )",
        R"(
┌─argMin(a, (b, a))─┬─min((b, a))─┐
│ a                 │ (0,NULL)    │
└───────────────────┴─────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_argMin = {1, 1};
    FunctionDocumentation::Category category_argMin = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_argMin = {description_argMin, syntax_argMin, arguments_argMin, parameters_argMin, returned_value_argMin, examples_argMin, introduced_in_argMin, category_argMin};

    factory.registerFunction(
        "argMin",
        {[](const std::string & name, const DataTypes & argument_types, const Array & params, const Settings * settings)
         { return createAggregateFunctionArgMinMax<true>(name, argument_types, params, settings, false); },
         documentation_argMin, properties});

    FunctionDocumentation::Description description_argMax = R"(
Calculates the `arg` value for a maximum `val` value. If there are multiple rows with equal `val` being the maximum, which of the associated `arg` is returned is not deterministic.
Both parts the `arg` and the `max` behave as [aggregate functions](/reference/functions/aggregate-functions/index), they both [skip `Null`](/reference/functions/aggregate-functions/index#null-processing) during processing and return not `Null` values if not `Null` values are available.

**See also**

- [Tuple](/reference/data-types/tuple)
    )";
    FunctionDocumentation::Syntax syntax_argMax = R"(
argMax(arg, val)
    )";
    FunctionDocumentation::Parameters parameters_argMax = {};
    FunctionDocumentation::Arguments arguments_argMax = {
        {"arg", "Argument for which to find the maximum value.", {"const String"}},
        {"val", "The maximum value.", {"(U)Int8/16/32/64", "Float*", "Date", "DateTime", "Tuple"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_argMax = {"Returns the `arg` value that corresponds to maximum `val` value. Type matches `arg` type.", {}};
    FunctionDocumentation::Examples examples_argMax = {
    {
        "Basic usage",
        R"(
CREATE TABLE salary
(
    user String,
    salary UInt32
)
ENGINE = Memory AS
SELECT *
FROM VALUES(('worker', 1000), ('manager', 3000), ('director', 5000));

SELECT argMax(user, salary) FROM salary;
        )",
        R"(
┌─argMax(user, salary)─┐
│ director             │
└──────────────────────┘
        )"
    },
    {
        "Extended example with NULL handling",
        R"(
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = Memory AS
SELECT *
FROM VALUES(('a', 1), ('b', 2), ('c', 2), (NULL, 3), (NULL, NULL), ('d', NULL));

SELECT argMax(a, b), max(b) FROM test;
        )",
        R"(
┌─argMax(a, b)─┬─max(b)─┐
│ b            │      3 │
└──────────────┴────────┘
        )"
    },
    {
        "Using Tuple in arguments",
        R"(
SELECT argMax(a, (b,a)) FROM test;
        )",
        R"(
┌─argMax(a, (b, a))─┐
│ c                 │
└───────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_argMax = {1, 1};
    FunctionDocumentation::Category category_argMax = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_argMax = {description_argMax, syntax_argMax, arguments_argMax, parameters_argMax, returned_value_argMax, examples_argMax, introduced_in_argMax, category_argMax};

    factory.registerFunction(
        "argMax",
        {[](const std::string & name, const DataTypes & argument_types, const Array & params, const Settings * settings)
         { return createAggregateFunctionArgMinMax<false>(name, argument_types, params, settings, false); },
         documentation_argMax, properties});

    factory.registerAlias("min_by", "argMin", AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("max_by", "argMax", AggregateFunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description description_argAndMin = R"(
Calculates the `arg` and `val` value for a minimum `val` value.
If there are multiple rows with equal `val` being the minimum, which of the associated `arg` and `val` is returned is not deterministic.
Both parts the `arg` and the `min` behave as [aggregate functions](/reference/functions/aggregate-functions/index), they both [skip `Null`](/reference/functions/aggregate-functions/index#null-processing) during processing and return not `Null` values if not `Null` values are available.

<Note>
The only difference with `argMin` is that `argAndMin` returns both argument and value.
</Note>

**See also**

- [argMin](/reference/functions/aggregate-functions/argMin)
- [Tuple](/reference/data-types/tuple)
    )";
    FunctionDocumentation::Syntax syntax_argAndMin = R"(
argAndMin(arg, val)
    )";
    FunctionDocumentation::Parameters parameters_argAndMin = {};
    FunctionDocumentation::Arguments arguments_argAndMin = {
        {"arg", "Argument for which to find the minimum value.", {"const String"}},
        {"val", "The minimum value.", {"(U)Int8/16/32/64", "Float*", "Date", "DateTime", "Tuple"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_argAndMin = {"Returns a tuple containing the `arg` value that corresponds to minimum `val` value and the minimum `val` value.", {"Tuple"}};
    FunctionDocumentation::Examples examples_argAndMin = {
    {
        "Basic usage",
        R"(
CREATE TABLE salary
(
    user String,
    salary UInt32
)
ENGINE = Memory AS
SELECT *
FROM VALUES(('worker', 1000), ('manager', 3000), ('director', 5000));

SELECT argAndMin(user, salary) FROM salary;
        )",
        R"(
┌─argAndMin(user, salary)─┐
│ ('worker',1000)         │
└─────────────────────────┘
        )"
    },
    {
        "Extended example with NULL handling",
        R"(
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = Memory AS
SELECT *
FROM VALUES((NULL, 0), ('a', 1), ('b', 2), ('c', 2), (NULL, NULL), ('d', NULL));

SELECT argMin(a,b), argAndMin(a, b), min(b) FROM test;
        )",
        R"(
┌─argMin(a, b)─┬─argAndMin(a, b)─┬─min(b)─┐
│ a            │ ('a',1)         │      0 │
└──────────────┴─────────────────┴────────┘
        )"
    },
    {
        "Using Tuple in arguments",
        R"(
SELECT argAndMin(a, (b, a)), min(tuple(b, a)) FROM test;
        )",
        R"(
┌─argAndMin(a, (b, a))─┬─min((b, a))─┐
│ ('a',(1,'a'))        │ (0,NULL)    │
└──────────────────────┴─────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_argAndMin = {1, 1};
    FunctionDocumentation::Category category_argAndMin = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_argAndMin = {description_argAndMin, syntax_argAndMin, arguments_argAndMin, parameters_argAndMin, returned_value_argAndMin, examples_argAndMin, introduced_in_argAndMin, category_argAndMin};

    factory.registerFunction(
        "argAndMin",
        {[](const std::string & name, const DataTypes & argument_types, const Array & params, const Settings * settings)
         { return createAggregateFunctionArgMinMax<true>(name, argument_types, params, settings, true); },
         documentation_argAndMin, properties});

    FunctionDocumentation::Description description_argAndMax = R"(
Calculates the `arg` and `val` value for a maximum `val` value.
If there are multiple rows with equal `val` being the maximum, which of the associated `arg` and `val` is returned is not deterministic.
Both parts the `arg` and the `max` behave as [aggregate functions](/reference/functions/aggregate-functions/index), they both [skip `Null`](/reference/functions/aggregate-functions/index#null-processing) during processing and return not `Null` values if not `Null` values are available.

<Note>
The only difference with `argMax` is that `argAndMax` returns both argument and value.
</Note>

**See also**

- [argMax](/reference/functions/aggregate-functions/argMax)
- [Tuple](/reference/data-types/tuple)
    )";
    FunctionDocumentation::Syntax syntax_argAndMax = R"(
argAndMax(arg, val)
    )";
    FunctionDocumentation::Parameters parameters_argAndMax = {};
    FunctionDocumentation::Arguments arguments_argAndMax = {
        {"arg", "Argument for which to find the maximum value.", {"const String"}},
        {"val", "The maximum value.", {"(U)Int8/16/32/64", "Float*", "Date", "DateTime", "Tuple"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_argAndMax = {"Returns a tuple containing the `arg` value that corresponds to maximum `val` value and the maximum `val` value.", {"Tuple"}};
    FunctionDocumentation::Examples examples_argAndMax = {
    {
        "Basic usage",
        R"(
CREATE TABLE salary
(
    user String,
    salary UInt32
)
ENGINE = Memory AS
SELECT *
FROM VALUES(('worker', 1000), ('manager', 3000), ('director', 5000));

SELECT argAndMax(user, salary) FROM salary;
        )",
        R"(
┌─argAndMax(user, salary)─┐
│ ('director',5000)       │
└─────────────────────────┘
        )"
    },
    {
        "Extended example with NULL handling",
        R"(
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = Memory AS
SELECT *
FROM VALUES(('a', 1), ('b', 2), ('c', 2), (NULL, 3), (NULL, NULL), ('d', NULL));

SELECT argMax(a, b), argAndMax(a, b), max(b) FROM test;
        )",
        R"(
┌─argMax(a, b)─┬─argAndMax(a, b)─┬─max(b)─┐
│ b            │ ('b',2)         │      3 │
└──────────────┴─────────────────┴────────┘
        )"
    },
    {
        "Using Tuple in arguments",
        R"(
SELECT argAndMax(a, (b,a)) FROM test;
        )",
        R"(
┌─argAndMax(a, (b, a))─┐
│ ('c',(2,'c'))        │
└──────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_argAndMax = {1, 1};
    FunctionDocumentation::Category category_argAndMax = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_argAndMax = {description_argAndMax, syntax_argAndMax, arguments_argAndMax, parameters_argAndMax, returned_value_argAndMax, examples_argAndMax, introduced_in_argAndMax, category_argAndMax};

    factory.registerFunction(
        "argAndMax",
        {[](const std::string & name, const DataTypes & argument_types, const Array & params, const Settings * settings)
         { return createAggregateFunctionArgMinMax<false>(name, argument_types, params, settings, true); },
         documentation_argAndMax, properties});
}

}
