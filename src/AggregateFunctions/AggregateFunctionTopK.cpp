#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Columns/ColumnTuple.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypesNumber.h>

#include <IO/WriteHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>

#include <Common/CacheLine.h>
#include <Common/PODArray.h>
#include <Common/SpaceSaving.h>
#include <Common/assert_cast.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/KeyHolderHelpers.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int TOO_MANY_ARGUMENTS_FOR_FUNCTION;
}


namespace
{

inline constexpr UInt64 TOP_K_MAX_SIZE = 0xFFFFFF;

using TopKWeightBuffer = PODArrayWithStackMemory<UInt64, 512>;

/// Convert native weights once per batch. Otherwise each weight type duplicates the
/// aggregation loops for every key type. The common `UInt64` case needs no copy.
const UInt64 * getTopKWeights(const IColumn * weights, size_t begin, size_t end, TopKWeightBuffer & buffer)
{
    if (!weights)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The weight column is missing for `topKWeighted`");
    if (begin == end)
        return nullptr;
    if (const auto * column = typeid_cast<const ColumnUInt64 *>(weights))
        return column->getData().data() + begin;

    auto convert = [&]<typename T>()
    {
        const auto * column = typeid_cast<const ColumnVector<T> *>(weights);
        if (!column)
            return false;
        buffer.resize(end - begin);
        const auto * data = column->getData().data();
        std::transform(data + begin, data + end, buffer.data(), [](T value) { return static_cast<UInt64>(value); });
        return true;
    };
    if (convert.template operator()<Int64>()
        || convert.template operator()<UInt32>() || convert.template operator()<Int32>()
        || convert.template operator()<UInt16>() || convert.template operator()<Int16>()
        || convert.template operator()<UInt8>() || convert.template operator()<Int8>())
        return buffer.data();
    return nullptr;
}

template <bool weighted, typename Skip, typename F>
void withTopKWeights(const IColumn ** columns, size_t begin, size_t end, Skip skip, F && run)
{
    if constexpr (!weighted)
        run([](size_t) -> UInt64 { return 1; });
    else
    {
        TopKWeightBuffer buffer;
        const auto * weights = columns[1];
        const auto * data = getTopKWeights(weights, begin, end, buffer);
        if (!data && begin != end)
        {
            /// Only accepted rows can trigger range checks in `getUInt`.
            buffer.resize(end - begin);
            for (size_t i = begin; i < end; ++i)
                if (!skip(i))
                    buffer[i - begin] = weights->getUInt(i);
            data = buffer.data();
        }
        run([data, begin](size_t i) { return data[i - begin]; });
    }
}

/// Numeric aggregates initialize empty batches. Generic aggregates wait for the first accepted row.
/// This distinction affects the serialized bytes of empty states.
template <bool weighted, bool padded = false, typename Set, typename GetKey>
void addTopKRange(
    Set & set, size_t begin, size_t end, const IColumn ** columns, const UInt8 * null_map,
    ssize_t if_argument_pos, size_t reserved, GetKey get_key)
{
    const UInt8 * flags = if_argument_pos >= 0
        ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data()
        : nullptr;

    auto skip = [null_map, flags](size_t i) { return (null_map && null_map[i]) || (flags && !flags[i]); };
    if constexpr (std::is_same_v<decltype(get_key(begin)), std::string_view>)
    {
        while (begin < end && skip(begin))
            ++begin;
        if (begin == end)
            return;
    }
    if (unlikely(set.capacity() != reserved))
        set.resize(reserved);

    withTopKWeights<weighted>(columns, begin, end, skip, [&](auto get_weight)
    {
        if (null_map || flags)
            set.template insertBatch<padded>(begin, end, get_key, get_weight, skip);
        else
            set.template insertBatch<padded>(begin, end, get_key, get_weight, [](size_t) { return false; });
    });
}

/// Prefetch the state first, then the storage it points to. Adaptive aggregation can leave holes in `places`.
template <typename State, bool weighted, bool nullable_places, typename GetKey>
void addTopKBatch(
    size_t begin, size_t end, AggregateDataPtr * places, size_t offset, const IColumn ** columns, size_t reserved, GetKey get_key)
{
    /// Use the same two prefetch distances as `argMin` and `argMax`.
    constexpr size_t lookahead = 16;
    auto state = [&](size_t i) { return reinterpret_cast<State *>(places[i] + offset); };
    auto skip = [places](size_t i) { return nullable_places && !places[i]; };
    withTopKWeights<weighted>(columns, begin, end, skip, [&](auto get_weight)
    {
        for (size_t i = begin; i < end; ++i)
        {
            if (i + 2 * lookahead < end && (!nullable_places || places[i + 2 * lookahead]))
            {
                const auto * next = reinterpret_cast<const char *>(state(i + 2 * lookahead));
                for (size_t line = 0; line < sizeof(State); line += CH_CACHE_LINE_SIZE)
                    prefetchAddress(next + line);
            }
            if (i + lookahead < end && (!nullable_places || places[i + lookahead]))
                state(i + lookahead)->value.prefetch();
            if (skip(i))
                continue;
            auto & set = state(i)->value;
            if (unlikely(set.capacity() != reserved))
                set.resize(reserved);
            set.insertRow(get_key(i), get_weight(i));
        }
    });
}

template <typename T>
struct AggregateFunctionTopKData
{
    using Set = SpaceSaving<T, HashCRC32<T>>;

    Set value;
};


template <typename T, bool is_weighted>
class AggregateFunctionTopK
    : public IAggregateFunctionDataHelper<AggregateFunctionTopKData<T>, AggregateFunctionTopK<T, is_weighted>>
{
protected:
    using State = AggregateFunctionTopKData<T>;
    UInt64 threshold;
    UInt64 reserved;
    bool include_counts;
    bool is_approx_top_k;

    using Base = IAggregateFunctionDataHelper<AggregateFunctionTopKData<T>, AggregateFunctionTopK<T, is_weighted>>;

public:
    AggregateFunctionTopK(
        UInt64 threshold_,
        UInt64 reserved_,
        bool include_counts_,
        bool is_approx_top_k_,
        const DataTypes & argument_types_,
        const Array & params)
        : Base(argument_types_, params, createResultType(argument_types_, include_counts_))
        , threshold(threshold_)
        , reserved(reserved_)
        , include_counts(include_counts_)
        , is_approx_top_k(is_approx_top_k_)
    {}

    AggregateFunctionTopK(
        UInt64 threshold_,
        UInt64 reserved_,
        bool include_counts_,
        bool is_approx_top_k_,
        const DataTypes & argument_types_,
        const Array & params,
        const DataTypePtr & result_type_)
        : Base(argument_types_, params, result_type_)
        , threshold(threshold_)
        , reserved(reserved_)
        , include_counts(include_counts_)
        , is_approx_top_k(is_approx_top_k_)
    {}

    [[nodiscard]] String getName() const override
    {
        if (is_approx_top_k)
            return  is_weighted ? "approx_top_sum" : "approx_top_k";
        return is_weighted ? "topKWeighted" : "topK";
    }

    static DataTypePtr createResultType(const DataTypes & argument_types_, bool include_counts_)
    {
        if (include_counts_)
        {
            DataTypes types
            {
                argument_types_[0],
                make_intrusive<DataTypeUInt64>(),
                make_intrusive<DataTypeUInt64>(),
            };

            Strings names
            {
                "item",
                "count",
                "error",
            };

            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(
                std::move(types),
                std::move(names)
            ));
        }
        return make_intrusive<DataTypeArray>(argument_types_[0]);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void ensureCapacity(AggregateFunctionTopKData<T>::Set & set) const
    {
        if (unlikely(set.capacity() != reserved))
            set.resize(reserved);
    }

    template <bool nullable_places>
    void addBatchImpl(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const
    {
        if (if_argument_pos >= 0)
            return Base::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        const auto * keys = assert_cast<const ColumnVector<T> &>(*columns[0]).getData().data();
        addTopKBatch<State, is_weighted, nullable_places>(row_begin, row_end, places, place_offset, columns, reserved,
            [keys](size_t i) { return keys[i]; });
    }

    void addBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchImpl<true>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchWithNonNullPlaces(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchImpl<false>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns,
        Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchSinglePlaceNotNull(row_begin, row_end, place, columns, nullptr, arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns,
        const UInt8 * null_map, Arena *, ssize_t if_argument_pos) const override
    {
        const auto * keys = assert_cast<const ColumnVector<T> &>(*columns[0]).getData().data();
        addTopKRange<is_weighted>(this->data(place).value, row_begin, row_end, columns, null_map, if_argument_pos, reserved,
            [keys](size_t i) { return keys[i]; });
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t length, Arena * /*arena*/) const override
    {
        auto & set = this->data(place).value;
        ensureCapacity(set);

        const auto & data = assert_cast<const ColumnVector<T> &>(*columns[0]).getData();
        if constexpr (is_weighted)
            set.insert(data[0], length * columns[1]->getUInt(0));
        else
            set.insert(data[0], length);
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        auto & set = this->data(place).value;
        ensureCapacity(set);

        if constexpr (is_weighted)
            set.insert(assert_cast<const ColumnVector<T> &>(*columns[0]).getData()[row_num], columns[1]->getUInt(row_num));
        else
            set.insert(assert_cast<const ColumnVector<T> &>(*columns[0]).getData()[row_num]);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        if (this->data(rhs).value.empty())
            return;

        auto & set = this->data(place).value;
        ensureCapacity(set);
        set.merge(this->data(rhs).value);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).value.write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version  */, Arena *) const override
    {
        auto & set = this->data(place).value;
        set.read(buf, reserved);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = arr_to.getOffsets();

        const typename State::Set & set = this->data(place).value;
        auto & data_to = arr_to.getData();
        if (include_counts)
        {
            auto & tuple = assert_cast<ColumnTuple &>(data_to);
            auto & keys = assert_cast<ColumnVector<T> &>(tuple.getColumn(0)).getData();
            auto & counts = assert_cast<ColumnUInt64 &>(tuple.getColumn(1)).getData();
            auto & errors = assert_cast<ColumnUInt64 &>(tuple.getColumn(2)).getData();
            set.forEachTopK(threshold, [&](const auto & counter)
            {
                keys.push_back(counter.key);
                counts.push_back(counter.count);
                errors.push_back(counter.error);
            });
        }
        else
        {
            auto & keys = assert_cast<ColumnVector<T> &>(data_to).getData();
            set.forEachTopK(threshold, [&](const auto & counter) { keys.push_back(counter.key); });
        }
        offsets_to.push_back(data_to.size());
    }
};


/// Generic implementation, it uses serialized representation as object descriptor.
struct AggregateFunctionTopKGenericData
{
    using Set = SpaceSaving<std::string_view, StringViewHash>;

    Set value;
};

/** Template parameter with true value should be used for columns that store their elements in memory continuously.
 *  For such columns topK() can be implemented more efficiently (especially for small numeric arrays).
 */
template <bool is_plain_column, bool is_weighted>
class AggregateFunctionTopKGeneric final
    : public IAggregateFunctionDataHelper<AggregateFunctionTopKGenericData, AggregateFunctionTopKGeneric<is_plain_column, is_weighted>>
{
private:
    using Base = IAggregateFunctionDataHelper<AggregateFunctionTopKGenericData, AggregateFunctionTopKGeneric<is_plain_column, is_weighted>>;
    using State = AggregateFunctionTopKGenericData;

    UInt64 threshold;
    UInt64 reserved;
    bool include_counts;
    bool is_approx_top_k;

public:
    AggregateFunctionTopKGeneric(
        UInt64 threshold_, UInt64 reserved_, bool include_counts_, bool is_approx_top_k_, const DataTypes & argument_types_, const Array & params)
        : Base(argument_types_, params, createResultType(argument_types_, include_counts_))
        , threshold(threshold_), reserved(reserved_), include_counts(include_counts_), is_approx_top_k(is_approx_top_k_) {}

    [[nodiscard]] String getName() const override
    {
        if (is_approx_top_k)
            return  is_weighted ? "approx_top_sum" : "approx_top_k";
        return is_weighted ? "topKWeighted" : "topK";
    }

    void ensureCapacity(AggregateFunctionTopKGenericData::Set & set) const
    {
        if (unlikely(set.capacity() != reserved))
            set.resize(reserved);
    }

    static DataTypePtr createResultType(const DataTypes & argument_types_, bool include_counts_)
    {
        if (include_counts_)
        {
            DataTypes types
            {
                argument_types_[0],
                make_intrusive<DataTypeUInt64>(),
                make_intrusive<DataTypeUInt64>(),
            };

            Strings names
            {
                "item",
                "count",
                "error",
            };

            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(
                std::move(types),
                std::move(names)
            ));

        }
        return make_intrusive<DataTypeArray>(argument_types_[0]);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override
    {
        return !is_plain_column;
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).value.write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        auto & set = this->data(place).value;
        set.read(buf, reserved);
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        auto & set = this->data(place).value;
        ensureCapacity(set);

        if constexpr (is_plain_column)
        {
            if constexpr (is_weighted)
                set.insert(columns[0]->getDataAt(row_num), columns[1]->getUInt(row_num));
            else
                set.insert(columns[0]->getDataAt(row_num));
        }
        else
        {
            const char * begin = nullptr;
            auto settings = IColumn::SerializationSettings::createForAggregationState();
            auto str_serialized = columns[0]->serializeValueIntoArena(row_num, *arena, begin, &settings);
            if constexpr (is_weighted)
                set.insertRow(str_serialized, columns[1]->getUInt(row_num));
            else
                set.insertRow(str_serialized, 1);
            arena->rollback(str_serialized.size());
        }
    }

    template <bool nullable_places>
    void addBatchImpl(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const
    {
        if constexpr (is_plain_column)
        {
            if (if_argument_pos < 0)
            {
                if (const auto * keys = typeid_cast<const ColumnString *>(columns[0]))
                    return addTopKBatch<State, is_weighted, nullable_places>(row_begin, row_end, places, place_offset, columns, reserved,
                        [keys](size_t i) { return keys->getDataAt(i); });
            }
        }
        Base::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchImpl<true>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchWithNonNullPlaces(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns, Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchImpl<false>(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns,
        Arena * arena, ssize_t if_argument_pos) const override
    {
        addBatchSinglePlaceNotNull(row_begin, row_end, place, columns, nullptr, arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns,
        const UInt8 * null_map, Arena * arena, ssize_t if_argument_pos) const override
    {
        if constexpr (is_plain_column)
        {
            const auto add_range = [&]<typename Column>(const Column * keys)
            {
                /// Both string columns store their bytes in a `PaddedPODArray`.
                constexpr bool padded = std::is_same_v<Column, ColumnString> || std::is_same_v<Column, ColumnFixedString>;
                return addTopKRange<is_weighted, padded>(
                    this->data(place).value, row_begin, row_end, columns, null_map, if_argument_pos, reserved,
                    [keys](size_t i) { return keys->getDataAt(i); });
            };

            if (const auto * keys = typeid_cast<const ColumnString *>(columns[0]))
                return add_range(keys);
            if (const auto * keys = typeid_cast<const ColumnFixedString *>(columns[0]))
                return add_range(keys);
            /// Arrays of fixed-width elements expose stable views into the nested column.
            if (const auto * keys = typeid_cast<const ColumnArray *>(columns[0]))
                return add_range(keys);
        }
        if (null_map)
            Base::addBatchSinglePlaceNotNull(row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
        else
            Base::addBatchSinglePlace(row_begin, row_end, place, columns, arena, if_argument_pos);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        if (this->data(rhs).value.empty())
            return;

        auto & set = this->data(place).value;
        ensureCapacity(set);

        set.merge(this->data(rhs).value);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = arr_to.getOffsets();

        const typename State::Set & set = this->data(place).value;
        IColumn & data_to = arr_to.getData();
        if (include_counts)
        {
            auto & tuple = assert_cast<ColumnTuple &>(data_to);
            auto & keys = tuple.getColumn(0);
            auto & counts = assert_cast<ColumnUInt64 &>(tuple.getColumn(1)).getData();
            auto & errors = assert_cast<ColumnUInt64 &>(tuple.getColumn(2)).getData();
            set.forEachTopK(threshold, [&](const auto & counter)
            {
                deserializeAndInsert<is_plain_column>(counter.key, keys);
                counts.push_back(counter.count);
                errors.push_back(counter.error);
            });
        }
        else if (auto * strings = typeid_cast<ColumnString *>(&data_to); is_plain_column && strings)
        {
            set.forEachTopK(threshold, [&](const auto & counter) { strings->insertData(counter.key.data(), counter.key.size()); });
        }
        else
        {
            set.forEachTopK(threshold, [&](const auto & counter) { deserializeAndInsert<is_plain_column>(counter.key, data_to); });
        }
        offsets_to.push_back(data_to.size());
    }
};


/// Substitute return type for Date and DateTime
template <bool is_weighted>
class AggregateFunctionTopKDate final : public AggregateFunctionTopK<DataTypeDate::FieldType, is_weighted>
{
public:
    using AggregateFunctionTopK<DataTypeDate::FieldType, is_weighted>::AggregateFunctionTopK;

    AggregateFunctionTopKDate(UInt64 threshold_, UInt64 reserved_, bool include_counts_, bool is_approx_top_k_, const DataTypes & argument_types_, const Array & params)
        : AggregateFunctionTopK<DataTypeDate::FieldType, is_weighted>(
            threshold_,
            reserved_,
            include_counts_,
            is_approx_top_k_,
            argument_types_,
            params)
    {}
};

template <bool is_weighted>
class AggregateFunctionTopKDateTime final : public AggregateFunctionTopK<DataTypeDateTime::FieldType, is_weighted>
{
public:
    using AggregateFunctionTopK<DataTypeDateTime::FieldType, is_weighted>::AggregateFunctionTopK;

    AggregateFunctionTopKDateTime(UInt64 threshold_, UInt64 reserved_, bool include_counts_, bool is_approx_top_k_, const DataTypes & argument_types_, const Array & params)
        : AggregateFunctionTopK<DataTypeDateTime::FieldType, is_weighted>(
            threshold_,
            reserved_,
            include_counts_,
            is_approx_top_k_,
            argument_types_,
            params)
    {}
};

template <bool is_weighted>
class AggregateFunctionTopKIPv4 final : public AggregateFunctionTopK<DataTypeIPv4::FieldType, is_weighted>
{
public:
    using AggregateFunctionTopK<DataTypeIPv4::FieldType, is_weighted>::AggregateFunctionTopK;

    AggregateFunctionTopKIPv4(UInt64 threshold_, UInt64 reserved_, bool include_counts_, bool is_approx_top_k_, const DataTypes & argument_types_, const Array & params)
        : AggregateFunctionTopK<DataTypeIPv4::FieldType, is_weighted>(
            threshold_,
            reserved_,
            include_counts_,
            is_approx_top_k_,
            argument_types_,
            params)
    {}
};


template <bool is_weighted>
IAggregateFunction * createWithExtraTypes(const DataTypes & argument_types, UInt64 threshold, UInt64 reserved, bool include_counts, bool is_approx_top_k, const Array & params)
{
    if (argument_types.empty())
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Got empty arguments list");

    WhichDataType which(argument_types[0]);
    if (which.idx == TypeIndex::Date)
        return new AggregateFunctionTopKDate<is_weighted>(threshold, reserved, include_counts, is_approx_top_k, argument_types, params);
    if (which.idx == TypeIndex::DateTime)
        return new AggregateFunctionTopKDateTime<is_weighted>(threshold, reserved, include_counts, is_approx_top_k, argument_types, params);
    if (which.idx == TypeIndex::IPv4)
        return new AggregateFunctionTopKIPv4<is_weighted>(threshold, reserved, include_counts, is_approx_top_k, argument_types, params);

    /// Check that we can use plain version of AggregateFunctionTopKGeneric
    if (argument_types[0]->isValueUnambiguouslyRepresentedInContiguousMemoryRegion())
        return new AggregateFunctionTopKGeneric<true, is_weighted>(threshold, reserved, include_counts, is_approx_top_k, argument_types, params);
    return new AggregateFunctionTopKGeneric<false, is_weighted>(
        threshold, reserved, include_counts, is_approx_top_k, argument_types, params);
}


template <bool is_weighted, bool is_approx_top_k>
AggregateFunctionPtr createAggregateFunctionTopK(const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    if (!is_weighted)
    {
        assertUnary(name, argument_types);
    }
    else
    {
        assertBinary(name, argument_types);
        if (!isInteger(argument_types[1]))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The second argument for aggregate function 'topKWeighted' must have integer type");
    }

    UInt64 threshold = 10;  /// default values
    UInt64 load_factor = 3;
    bool include_counts = is_approx_top_k;
    UInt64 reserved = threshold * load_factor;

    if (!params.empty())
    {
        if (params.size() > 3)
            throw Exception(ErrorCodes::TOO_MANY_ARGUMENTS_FOR_FUNCTION,
                            "Aggregate function '{}' requires three parameters or less", name);

        threshold = applyVisitor(FieldVisitorConvertToNumber<UInt64>(), params[0]);

        if (params.size() >= 2)
        {
            if (is_approx_top_k)
            {
                reserved = applyVisitor(FieldVisitorConvertToNumber<UInt64>(), params[1]);

                if (reserved < 1)
                    throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                                    "Too small parameter 'reserved' for aggregate function '{}' (got {}, minimum is 1)", name, reserved);
            }
            else
            {
                load_factor = applyVisitor(FieldVisitorConvertToNumber<UInt64>(), params[1]);

                if (load_factor < 1)
                    throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                                    "Too small parameter 'load_factor' for aggregate function '{}' (got {}, minimum is 1)", name, load_factor);
            }
        }

        if (params.size() == 3)
        {
            String option = params.at(2).safeGet<String>();

            if (option == "counts")
                include_counts = true;
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Aggregate function {} doesn't support a parameter: {}", name, option);

        }

        if (!is_approx_top_k || params.size() == 1)
        {
            /// Bounded right below; the product only wraps once an operand is already out of range.
            reserved = common::mulIgnoreOverflow(threshold, load_factor);
        }

        if (reserved > DB::TOP_K_MAX_SIZE || load_factor > DB::TOP_K_MAX_SIZE || threshold > DB::TOP_K_MAX_SIZE)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                            "Too large parameter(s) for aggregate function '{}' (maximum is {})", name, toString(TOP_K_MAX_SIZE));

        if (threshold == 0 || reserved == 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Parameter 0 is illegal for aggregate function '{}'", name);
    }

    AggregateFunctionPtr res(createWithNumericType<AggregateFunctionTopK, is_weighted>(
        *argument_types[0], threshold, reserved, include_counts, is_approx_top_k, argument_types, params));

    if (!res)
        res = AggregateFunctionPtr(createWithExtraTypes<is_weighted>(argument_types, threshold, reserved, include_counts, is_approx_top_k, params));

    if (!res)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal type {} of argument for aggregate function '{}'", argument_types[0]->getName(), name);
    return res;
}

}

void registerAggregateFunctionTopK(AggregateFunctionFactory & factory);
void registerAggregateFunctionTopK(AggregateFunctionFactory & factory)
{
    AggregateFunctionProperties properties = { .returns_default_when_only_null = false, .is_order_dependent = true };
    AggregateFunctionProperties weighted_properties = { .returns_default_when_only_null = false, .is_order_dependent = true, .variant_arguments_conversion = VariantArgumentsConversion::AllExceptFirst };

    FunctionDocumentation::Description description_topK = R"(
Returns an array of the approximately most frequent values in the specified column. The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).

Implements the [Filtered Space-Saving](https://doi.org/10.1016/j.ins.2010.08.024) algorithm for analyzing TopK, based on the reduce-and-combine algorithm from [Parallel Space Saving](https://doi.org/10.1016/j.ins.2015.09.003).

This function does not provide a guaranteed result. In certain situations, errors might occur and it might return frequent values that aren't the most frequent values.

**See Also**

- [topKWeighted](/reference/functions/aggregate-functions/topKWeighted)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
- [approx_top_sum](/reference/functions/aggregate-functions/approxtopsum)
    )";
    FunctionDocumentation::Syntax syntax_topK = R"(
topK(N)(column)
topK(N, load_factor)(column)
topK(N, load_factor, 'counts')(column)
    )";
    FunctionDocumentation::Parameters parameters_topK = {
        {"N", "The number of elements to return. Default value: 10. Maximum value: 16777215. `N * load_factor` must not be greater than 16777215 either, so with the default `load_factor` the maximum `N` is 5592405.", {"UInt64"}},
        {"load_factor", "Optional. Defines, how many cells reserved for values. If `uniq(column) > N * load_factor`, result of topK function will be approximate. Default value: 3.", {"UInt64"}},
        {"counts", "Optional. Defines whether the result should contain an approximate count and error value.", {"Bool"}}
    };
    FunctionDocumentation::Arguments arguments_topK = {
        {"column", "The name of the column for which to find the most frequent values.", {"String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_topK = {"Returns an array of the approximately most frequent values, sorted in descending order of approximate frequency.", {"Array"}};
    FunctionDocumentation::Examples examples_topK = {
    {
        "Usage example",
        R"(
SELECT topK(3)(AirlineID) AS res
FROM VALUES('AirlineID UInt32', (19393), (19393), (19393), (19393), (19790), (19790), (19790), (19805), (19805), (20304));
        )",
        R"(
┌─res─────────────────┐
│ [19393,19790,19805] │
└─────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_topK = {1, 1};
    FunctionDocumentation::Category category_topK = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_topK = {description_topK, syntax_topK, arguments_topK, parameters_topK, returned_value_topK, examples_topK, introduced_in_topK, category_topK};

    factory.registerFunction("topK", { createAggregateFunctionTopK<false, false>, documentation_topK, properties });

    FunctionDocumentation::Description description_topKWeighted = R"(
Returns an array of the approximately most frequent values in the specified column.
The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).
Additionally, the weight of the value is taken into account.

**See Also**

- [topK](/reference/functions/aggregate-functions/topK)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
- [approx_top_sum](/reference/functions/aggregate-functions/approxtopsum)
    )";
    FunctionDocumentation::Syntax syntax_topKWeighted = R"(
topKWeighted(N)(column, weight)
topKWeighted(N, load_factor)(column, weight)
topKWeighted(N, load_factor, 'counts')(column, weight)
    )";
    FunctionDocumentation::Parameters parameters_topKWeighted = {
        {"N", "The number of elements to return. Default value: 10. Maximum value: 16777215. `N * load_factor` must not be greater than 16777215 either, so with the default `load_factor` the maximum `N` is 5592405.", {"UInt64"}},
        {"load_factor", "Optional. Defines, how many cells reserved for values. If `uniq(column) > N * load_factor`, result of topK function will be approximate. Default value: 3.", {"UInt64"}},
        {"counts", "Optional. Defines whether the result should contain an approximate count and error value.", {"Bool"}}
    };
    FunctionDocumentation::Arguments arguments_topKWeighted = {
        {"column", "The name of the column for which to find the most frequent values.", {}},
        {"weight", "The weight. Every value is accounted `weight` times for frequency calculation.", {"UInt64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_topKWeighted = {"Returns an array of the values with maximum approximate sum of weights.", {"Array"}};
    FunctionDocumentation::Examples examples_topKWeighted = {
    {
        "Usage example",
        R"(
SELECT topKWeighted(2)(k, w) FROM
VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
        )",
        R"(
┌─topKWeighted(2)(k, w)─┐
│ ['z','x']             │
└───────────────────────┘
        )"
    },
    {
        "With counts parameter",
        R"(
SELECT topKWeighted(2, 10, 'counts')(k, w)
FROM VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
        )",
        R"(
┌─topKWeighted(2, 10, 'counts')(k, w)─┐
│ [('z',10,0),('x',5,0)]              │
└─────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_topKWeighted = {1, 1};
    FunctionDocumentation::Category category_topKWeighted = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_topKWeighted = {description_topKWeighted, syntax_topKWeighted, arguments_topKWeighted, parameters_topKWeighted, returned_value_topKWeighted, examples_topKWeighted, introduced_in_topKWeighted, category_topKWeighted};

    factory.registerFunction("topKWeighted", { createAggregateFunctionTopK<true, false>, documentation_topKWeighted, weighted_properties });

    FunctionDocumentation::Description description_approx_top_k = R"(
Returns an array of the approximately most frequent values and their counts in the specified column.
The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).

This function does not provide a guaranteed result.
In certain situations, errors might occur and it might return frequent values that aren't the most frequent values.
    )";
    FunctionDocumentation::Syntax syntax_approx_top_k = R"(
approx_top_k(N[, reserved])(column)
    )";
    FunctionDocumentation::Arguments arguments_approx_top_k = {
        {"column", "The name of the column for which to find the most frequent values.", {"String"}}
    };
    FunctionDocumentation::Parameters parameters_approx_top_k = {
        {"N", "The number of elements to return. Default value: `10`. Maximum value: `16777215`. Without `reserved`, `N * 3` must not be greater than `16777215` either, so the maximum `N` is `5592405`.", {"UInt64"}},
        {"reserved", "Optional. Defines how many cells reserved for values. If `uniq(column) > reserved`, the result will be approximate. Default value: `N * 3`. Maximum value: `16777215`.", {"UInt64"}},
    };
    FunctionDocumentation::ReturnedValue returned_value_approx_top_k = {"Returns an array of the approximately most frequent values and their counts, sorted in descending order of approximate frequency.", {"Array"}};
    FunctionDocumentation::Examples examples_approx_top_k = {
    {
        "Usage example",
        R"(
SELECT approx_top_k(2)(k)
FROM VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
        )",
        R"(
┌─approx_top_k(2)(k)────┐
│ [('y',3,0),('z',1,0)] │
└───────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_approx_top_k = {1, 1};
    FunctionDocumentation::Category category_approx_top_k = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_approx_top_k = {description_approx_top_k, syntax_approx_top_k, arguments_approx_top_k, parameters_approx_top_k, returned_value_approx_top_k, examples_approx_top_k, introduced_in_approx_top_k, category_approx_top_k};

    factory.registerFunction("approx_top_k", { createAggregateFunctionTopK<false, true>, documentation_approx_top_k, properties }, AggregateFunctionFactory::Case::Insensitive);

    FunctionDocumentation::Description description_approx_top_sum = R"(
Returns an array of the approximately most frequent values and their counts in the specified column.
The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).
Additionally, the weight of the value is taken into account.

This function does not provide a guaranteed result.
In certain situations, errors might occur and it might return frequent values that aren't the most frequent values.

**See Also**

- [topK](/reference/functions/aggregate-functions/topK)
- [topKWeighted](/reference/functions/aggregate-functions/topKWeighted)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
    )";
    FunctionDocumentation::Syntax syntax_approx_top_sum = R"(
approx_top_sum(N[, reserved])(column, weight)
    )";
    FunctionDocumentation::Parameters parameters_approx_top_sum = {
        {"N", "The number of elements to return. Optional. Default value: 10. Maximum value: 16777215. Without `reserved`, `N * 3` must not be greater than 16777215 either, so the maximum `N` is 5592405.", {"UInt64"}},
        {"reserved", "Optional. Defines, how many cells reserved for values. If `uniq(column) > reserved`, result of topK function will be approximate. Default value: `N * 3`. Maximum value: `16777215`.", {"UInt64"}}
    };
    FunctionDocumentation::Arguments arguments_approx_top_sum = {
        {"column", "The name of the column for which to find the most frequent values.", {"String"}},
        {"weight", "The weight. Every value is accounted `weight` times for frequency calculation.", {"UInt64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_approx_top_sum = {"Returns an array of the approximately most frequent values and their counts, sorted in descending order of approximate frequency.", {"Array"}};
    FunctionDocumentation::Examples examples_approx_top_sum = {
    {
        "Usage example",
        R"(
SELECT approx_top_sum(2)(k, w)
FROM VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
        )",
        R"(
┌─approx_top_sum(2)(k, w)─┐
│ [('z',10,0),('x',5,0)]  │
└─────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_approx_top_sum = {1, 1};
    FunctionDocumentation::Category category_approx_top_sum = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_approx_top_sum = {description_approx_top_sum, syntax_approx_top_sum, arguments_approx_top_sum, parameters_approx_top_sum, returned_value_approx_top_sum, examples_approx_top_sum, introduced_in_approx_top_sum, category_approx_top_sum};

    factory.registerFunction("approx_top_sum", { createAggregateFunctionTopK<true, true>, documentation_approx_top_sum, weighted_properties }, AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("approx_top_count", "approx_top_k", AggregateFunctionFactory::Case::Insensitive);
}

}
