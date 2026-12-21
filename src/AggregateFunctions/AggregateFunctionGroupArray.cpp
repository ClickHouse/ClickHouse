#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/KeyHolderHelpers.h>
#include <AggregateFunctions/StoredFixedSizeValues.h>
#include <Interpreters/Context.h>
#include <Core/ServerSettings.h>

#include <IO/Operators_pcg_random.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>

#include <Common/ArenaAllocator.h>
#include <Common/assert_cast.h>
#include <Common/memcpySmall.h>
#include <Common/thread_local_rng.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include <base/arithmeticOverflow.h>

#include <type_traits>

constexpr size_t AGGREGATE_FUNCTION_GROUP_ARRAY_MAX_ELEMENT_SIZE = 0xFFFFFF;


namespace DB
{
struct Settings;

namespace ServerSetting
{
    extern const ServerSettingsGroupArrayActionWhenLimitReached aggregate_function_group_array_action_when_limit_is_reached;
    extern const ServerSettingsUInt64 aggregate_function_group_array_max_element_size;
}

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int INCORRECT_DATA;
}

namespace
{

enum class Sampler : uint8_t
{
    NONE,
    RNG,
};

template <bool Thas_limit, bool Tlast, Sampler Tsampler>
struct GroupArrayTrait
{
    static constexpr bool has_limit = Thas_limit;
    static constexpr bool last = Tlast;
    static constexpr Sampler sampler = Tsampler;
};

template <typename Trait>
constexpr const char * getNameByTrait()
{
    if constexpr (Trait::last)
        return "groupArrayLast";
    switch (Trait::sampler)
    {
        case Sampler::NONE: return "groupArray";
        case Sampler::RNG: return "groupArraySample";
    }
}

template <typename T>
struct GroupArraySamplerData
{
    /// For easy serialization.
    static_assert(std::has_unique_object_representations_v<T> || is_floating_point<T>);

    // Switch to ordinary Allocator after 4096 bytes to avoid fragmentation and trash in Arena
    using Allocator = MixedAlignedArenaAllocator<alignof(T), 4096>;
    using Array = PODArray<T, 32, Allocator>;

    Array value;
    size_t total_values = 0;
    pcg32_fast rng;

    /// The counter may come from a deserialized state, so it can be arbitrarily large,
    /// and wrapping it around would make `genRandom` divide by zero.
    void addTotalValues(UInt64 count)
    {
        UInt64 new_total_values = 0;
        if (common::addOverflow(static_cast<UInt64>(total_values), count, new_total_values))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The number of values in groupArraySample state overflows: {} + {}", total_values, count);
        total_values = new_total_values;
    }

    UInt64 genRandom(size_t lim)
    {
        chassert(lim != 0);

        /// With a large number of values, we will generate random numbers several times slower.
        if (lim <= static_cast<UInt64>(pcg32_fast::max()))
            return rng() % lim;  /// NOLINT(clang-analyzer-core.DivideZero)
        return (static_cast<UInt64>(rng()) * (static_cast<UInt64>(pcg32::max()) + 1ULL) + static_cast<UInt64>(rng())) % lim;
    }

    void randomShuffle()
    {
        size_t size = value.size();
        chassert(size < std::numeric_limits<size_t>::max());

        for (size_t i = 1; i < size; ++i)
        {
            size_t j = genRandom(i + 1);
            std::swap(value[i], value[j]);
        }
    }
};

/// A particular case is an implementation for numeric types, which stores them as `StoredValueOfWidth` of their width
/// (see `StoredFixedSizeValues.h`).
template <typename T, bool has_sampler>
struct GroupArrayNumericData;

template <typename T>
struct GroupArrayNumericData<T, false>
{
    /// For easy serialization.
    static_assert(std::has_unique_object_representations_v<T> || is_floating_point<T>);

    // Switch to ordinary Allocator after 4096 bytes to avoid fragmentation and trash in Arena
    using Allocator = MixedAlignedArenaAllocator<alignof(T), 4096>;
    static constexpr size_t initial_bytes = 32;
    using Array = PODArray<T, initial_bytes, Allocator>;

    // For groupArrayLast()
    size_t total_values = 0;
    Array value;
};

template <typename T>
struct GroupArrayNumericData<T, true> : public GroupArraySamplerData<T>
{
};

template <typename T, typename Trait>
class GroupArrayNumericImpl final
    : public IAggregateFunctionDataHelper<GroupArrayNumericData<T, Trait::sampler != Sampler::NONE>, GroupArrayNumericImpl<T, Trait>>
{
    using Data = GroupArrayNumericData<T, Trait::sampler != Sampler::NONE>;
    using Base = IAggregateFunctionDataHelper<Data, GroupArrayNumericImpl<T, Trait>>;
    static constexpr bool limit_num_elems = Trait::has_limit;
    UInt64 max_elems;
    std::optional<UInt64> seed;
    bool respect_nulls;

public:
    explicit GroupArrayNumericImpl(
        const DataTypePtr & data_type_, const Array & parameters_, UInt64 max_elems_, std::optional<UInt64> seed_, bool respect_nulls_ = false)
        : IAggregateFunctionDataHelper<GroupArrayNumericData<T, Trait::sampler != Sampler::NONE>, GroupArrayNumericImpl<T, Trait>>(
            {data_type_}, parameters_, make_intrusive<DataTypeArray>(data_type_))
        , max_elems(max_elems_)
        , seed(seed_)
        , respect_nulls(respect_nulls_)
    {
    }

    [[nodiscard]] String getName() const override { return respect_nulls ? "groupArray_respect_nulls" : getNameByTrait<Trait>(); }

    /// The sampler seeds itself from `thread_local_rng` unless the query names a seed, and then every
    /// evaluation of the same expression draws differently.
    [[nodiscard]] bool isDeterministic() const override { return Trait::sampler != Sampler::RNG || seed.has_value(); }

    void insertWithSampler(Data & a, const T & v, Arena * arena) const
    {
        a.addTotalValues(1);
        if (a.value.size() < max_elems)
            a.value.push_back(v, arena);
        else
        {
            UInt64 rnd = a.genRandom(a.total_values);
            if (rnd < max_elems)
                a.value[rnd] = v;
        }
    }

    void create(AggregateDataPtr __restrict place) const override /// NOLINT
    {
        [[maybe_unused]] auto a = new (place) Data;
        if constexpr (Trait::sampler == Sampler::RNG)
            a->rng.seed(seed.value_or(thread_local_rng()));
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        const T row_value = loadStoredValue<T>(*columns[0], row_num);
        auto & cur_elems = this->data(place);

        if constexpr (Trait::sampler == Sampler::NONE)
            ++cur_elems.total_values;
        else
            cur_elems.addTotalValues(1);

        if constexpr (Trait::sampler == Sampler::NONE)
        {
            if constexpr (limit_num_elems)
            {
                if (cur_elems.value.size() >= max_elems)
                {
                    if constexpr (Trait::last)
                        cur_elems.value[(cur_elems.total_values - 1) % max_elems] = row_value;
                    return;
                }
            }

            cur_elems.value.push_back(row_value, arena);
        }

        if constexpr (Trait::sampler == Sampler::RNG)
        {
            if (cur_elems.value.size() < max_elems)
                cur_elems.value.push_back(row_value, arena);
            else
            {
                UInt64 rnd = cur_elems.genRandom(cur_elems.total_values);
                if (rnd < max_elems)
                    cur_elems.value[rnd] = row_value;
            }
        }
    }

    void addBatchSinglePlace( /// NOLINT
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** __restrict columns,
        Arena * arena, ssize_t if_argument_pos = -1) const override
    {
        if constexpr (Trait::sampler == Sampler::NONE && !limit_num_elems)
        {
            if (if_argument_pos < 0)
            {
                if (row_begin >= row_end)
                    return;
                size_t count = row_end - row_begin;
                auto & cur_elems = this->data(place);
                auto & value = cur_elems.value;
                size_t size = value.size();
                size_t capacity = value.capacity();
                /// Copies the range at once, into the capacity that `push_back` of each row would reach.
                if (size + count > capacity)
                {
                    if (capacity == 0)
                        capacity = integerRoundUp(Data::initial_bytes, sizeof(T)) / sizeof(T);
                    while (capacity < size + count)
                        capacity *= 2;
                    value.reserve_exact(capacity, arena);
                }
                value.resize_assume_reserved(size + count);
                memcpy(value.data() + size, storedValuesBegin<T>(*columns[0]) + row_begin * sizeof(T), count * sizeof(T));
                cur_elems.total_values += count;
                return;
            }
        }
        Base::addBatchSinglePlace(row_begin, row_end, place, columns, arena, if_argument_pos);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        auto & cur_elems = this->data(place);
        auto & rhs_elems = this->data(rhs);

        if (rhs_elems.value.empty())
            return;

        if constexpr (Trait::last)
            mergeNoSamplerLast(cur_elems, rhs_elems, arena);
        else if constexpr (Trait::sampler == Sampler::NONE)
            mergeNoSampler(cur_elems, rhs_elems, arena);
        else if constexpr (Trait::sampler == Sampler::RNG)
            mergeWithRNGSampler(cur_elems, rhs_elems, arena);
    }

    void mergeNoSamplerLast(Data & cur_elems, const Data & rhs_elems, Arena * arena) const
    {
        UInt64 new_elements = std::min(static_cast<size_t>(max_elems), cur_elems.value.size() + rhs_elems.value.size());
        cur_elems.value.resize_exact(new_elements, arena);
        for (auto & value : rhs_elems.value)
        {
            cur_elems.value[cur_elems.total_values % max_elems] = value;
            ++cur_elems.total_values;
        }
        chassert(rhs_elems.total_values >= rhs_elems.value.size());
        cur_elems.total_values += rhs_elems.total_values - rhs_elems.value.size();
    }

    void mergeNoSampler(Data & cur_elems, const Data & rhs_elems, Arena * arena) const
    {
        if constexpr (!limit_num_elems)
        {
            if (rhs_elems.value.size())
                cur_elems.value.insertByOffsets(rhs_elems.value, 0, rhs_elems.value.size(), arena);
        }
        else
        {
            UInt64 elems_to_insert = std::min(static_cast<size_t>(max_elems) - cur_elems.value.size(), rhs_elems.value.size());
            if (elems_to_insert)
                cur_elems.value.insertByOffsets(rhs_elems.value, 0, elems_to_insert, arena);
        }
    }

    void mergeWithRNGSampler(Data & cur_elems, const Data & rhs_elems, Arena * arena) const
    {
        if (rhs_elems.total_values <= max_elems)
        {
            for (size_t i = 0; i < rhs_elems.value.size(); ++i)
                insertWithSampler(cur_elems, rhs_elems.value[i], arena);
        }
        else if (cur_elems.total_values <= max_elems)
        {
            decltype(cur_elems.value) from;
            from.swap(cur_elems.value, arena);
            cur_elems.value.assign(rhs_elems.value.begin(), rhs_elems.value.end(), arena);
            cur_elems.total_values = rhs_elems.total_values;
            for (size_t i = 0; i < from.size(); ++i)
                insertWithSampler(cur_elems, from[i], arena);
        }
        else
        {
            cur_elems.addTotalValues(rhs_elems.total_values);
            cur_elems.randomShuffle();
            for (size_t i = 0; i < max_elems; ++i)
            {
                UInt64 rnd = cur_elems.genRandom(cur_elems.total_values);
                if (rnd < rhs_elems.total_values)
                    cur_elems.value[i] = rhs_elems.value[i];
            }
        }
    }

    static void checkArraySize(size_t elems, size_t max_elems)
    {
        if (unlikely(elems > max_elems))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                            "Too large array size {} (maximum: {})", elems, max_elems);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        const auto & value = this->data(place).value;
        const UInt64 size = value.size();
        checkArraySize(size, max_elems);
        writeVarUInt(size, buf);


        if constexpr (std::endian::native == std::endian::little)
        {
            buf.write(reinterpret_cast<const char *>(value.data()), size * sizeof(value[0]));
        }
        else
        {
            for (const auto & element : value)
                writeBinaryLittleEndian(element, buf);
        }

        if constexpr (Trait::last)
            writeBinaryLittleEndian(this->data(place).total_values, buf);

        if constexpr (Trait::sampler == Sampler::RNG)
        {
            writeBinaryLittleEndian(this->data(place).total_values, buf);
            WriteBufferFromOwnString rng_buf;
            rng_buf << this->data(place).rng;
            writeStringBinary(rng_buf.str(), buf);
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        size_t size = 0;
        readVarUInt(size, buf);
        checkArraySize(size, max_elems);

        auto & value = this->data(place).value;

        value.resize_exact(size, arena);

        if constexpr (std::endian::native == std::endian::little)
        {
            buf.readStrict(reinterpret_cast<char *>(value.data()), size * sizeof(value[0]));
        }
        else
        {
            for (auto & element : value)
                readBinaryLittleEndian(element, buf);
        }

        if constexpr (Trait::last || Trait::sampler == Sampler::RNG)
        {
            readBinaryLittleEndian(this->data(place).total_values, buf);
            if (static_cast<UInt64>(this->data(place).value.size()) != std::min<UInt64>(max_elems, this->data(place).total_values))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Malformed {} state: {} stored elements, but total_values = {} with max_elems = {}",
                    getName(), this->data(place).value.size(), this->data(place).total_values, max_elems);
        }

        if constexpr (Trait::sampler == Sampler::RNG)
        {
            std::string rng_string;
            readStringBinary(rng_string, buf);
            ReadBufferFromString rng_buf(rng_string);
            rng_buf >> this->data(place).rng;
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        const auto & value = this->data(place).value;
        size_t size = value.size();

        ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = arr_to.getOffsets();

        offsets_to.push_back(offsets_to.back() + size);

        if (size)
            memcpy(appendStoredValues<T>(arr_to.getData(), size), value.data(), size * sizeof(T));
    }

    void insertResultIntoBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena *) const override
    {
        insertResultsInto<true>(row_begin, row_end, places, place_offset, to);
    }

    void insertResultIntoBatchWithoutDestroying(
        size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena *) const override
    {
        insertResultsInto<false>(row_begin, row_end, places, place_offset, to);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return true; }

private:
    /// Grows `values_to` for a state that does not fit: exactly for the rest of the batch once the values copied so far
    /// reach 64 bytes per remaining state, else by doubling. Out of line, so that the copy loop keeps its registers.
    NO_INLINE size_t growForStates(
        IColumn & values_to, size_t num_values, size_t value_size, size_t capacity,
        const AggregateDataPtr * begin, const AggregateDataPtr * end, size_t place_offset) const
    {
        const size_t needed = num_values + value_size;
        if (needed * sizeof(T) >= static_cast<size_t>(end - begin) * 64)
        {
            size_t total_values = num_values;
            for (const auto * it = begin; it != end; ++it)
                total_values += this->data(*it + place_offset).value.size();
            values_to.reserve(total_values);
        }
        else
            values_to.reserve(std::max(needed, 2 * capacity));
        return values_to.capacity();
    }

    template <bool destroy>
    void insertResultsInto(size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to) const
    {
        ColumnArray & arr_to = assert_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = arr_to.getOffsets();
        IColumn & values_to = arr_to.getData();
        size_t num_values = values_to.size();

        size_t i = row_begin;
        try
        {
            offsets_to.reserve(offsets_to.size() + (row_end - row_begin));
            size_t capacity = values_to.capacity();
            for (; i < row_end; ++i)
            {
                const auto & value = this->data(places[i] + place_offset).value;
                const size_t size = value.size();
                if (unlikely(num_values + size > capacity))
                    capacity = growForStates(values_to, num_values, size, capacity, places + i, places + row_end, place_offset);
                if (size)
                {
                    /// Most states hold a value or two: copy them inline, without a call to `memcpy`.
                    char * dst = appendStoredValues<T>(values_to, num_values, size);
                    if (size * sizeof(T) <= 16)
                        memcpySmall(dst, value.data(), size * sizeof(T));
                    else
                        memcpy(dst, value.data(), size * sizeof(T));
                }
                num_values += size;
                offsets_to.push_back(num_values);
                if constexpr (destroy)
                    this->destroy(places[i] + place_offset);
            }
        }
        catch (...)
        {
            if constexpr (destroy)
            {
                for (; i < row_end; ++i)
                    this->destroy(places[i] + place_offset);
            }
            throw;
        }
    }
};


/// General case


/// Nodes used to implement a linked list for storage of groupArray states

template <typename Node>
struct GroupArrayNodeBase
{
    UInt64 size; // size of payload

    /// Returns pointer to actual payload
    char * data() { return reinterpret_cast<char *>(this) + sizeof(Node); }

    [[nodiscard]] const char * data() const { return reinterpret_cast<const char *>(this) + sizeof(Node); }

    /// Clones existing node (does not modify next field)
    Node * clone(Arena * arena) const
    {
        return reinterpret_cast<Node *>(
            const_cast<char *>(arena->alignedInsert(reinterpret_cast<const char *>(this), sizeof(Node) + size, alignof(Node))));
    }

    static void checkElementSize(size_t size, size_t max_size)
    {
        if (unlikely(size > max_size))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                            "Too large array element size {} (maximum: {})", size, max_size);
    }

    /// Write node to buffer
    void write(WriteBuffer & buf) const
    {
        checkElementSize(size, AGGREGATE_FUNCTION_GROUP_ARRAY_MAX_ELEMENT_SIZE);
        writeVarUInt(size, buf);
        buf.write(data(), size);
    }

    /// Reads and allocates node from ReadBuffer's data (doesn't set next)
    static Node * read(ReadBuffer & buf, Arena * arena)
    {
        UInt64 size = 0;
        readVarUInt(size, buf);
        checkElementSize(size, AGGREGATE_FUNCTION_GROUP_ARRAY_MAX_ELEMENT_SIZE);

        Node * node = reinterpret_cast<Node *>(arena->alignedAlloc(sizeof(Node) + size, alignof(Node)));
        node->size = size;
        buf.readStrict(node->data(), size);
        return node;
    }
};

struct GroupArrayNodeString : public GroupArrayNodeBase<GroupArrayNodeString>
{
    using Node = GroupArrayNodeString;

    /// Create node from string
    static Node * allocate(const IColumn & column, size_t row_num, Arena * arena)
    {
        auto string = assert_cast<const ColumnString &>(column).getDataAt(row_num);

        Node * node = reinterpret_cast<Node *>(arena->alignedAlloc(sizeof(Node) + string.size(), alignof(Node)));
        node->size = string.size();
        memcpy(node->data(), string.data(), string.size());

        return node;
    }

    void insertInto(IColumn & column)
    {
        assert_cast<ColumnString &>(column).insertData(data(), size);
    }
};

struct GroupArrayNodeGeneral : public GroupArrayNodeBase<GroupArrayNodeGeneral>
{
    using Node = GroupArrayNodeGeneral;

    static Node * allocate(const IColumn & column, size_t row_num, Arena * arena)
    {
        const char * begin = arena->alignedAlloc(sizeof(Node), alignof(Node));
        auto settings = IColumn::SerializationSettings::createForAggregationState();
        auto value = column.serializeValueIntoArena(row_num, *arena, begin, &settings);

        Node * node = reinterpret_cast<Node *>(const_cast<char *>(begin));
        node->size = value.size();

        return node;
    }

    void insertInto(IColumn & column)
    {
        deserializeAndInsert<false>({data(), size}, column);
    }
};

template <typename Node, bool has_sampler>
struct GroupArrayGeneralData;

template <typename Node>
struct GroupArrayGeneralData<Node, false>
{
    // Switch to ordinary Allocator after 4096 bytes to avoid fragmentation and trash in Arena
    using Allocator = MixedAlignedArenaAllocator<alignof(Node *), 4096>;
    using Array = PODArray<Node *, 32, Allocator>;

    // For groupArrayLast()
    size_t total_values = 0;
    Array value;
};

template <typename Node>
struct GroupArrayGeneralData<Node, true> : public GroupArraySamplerData<Node *>
{
};

/// Implementation of groupArray for String or any ComplexObject via Array
template <typename Node, typename Trait>
class GroupArrayGeneralImpl final
    : public IAggregateFunctionDataHelper<GroupArrayGeneralData<Node, Trait::sampler != Sampler::NONE>, GroupArrayGeneralImpl<Node, Trait>>
{
    static constexpr bool limit_num_elems = Trait::has_limit;
    using Data = GroupArrayGeneralData<Node, Trait::sampler != Sampler::NONE>;
    static Data & data(AggregateDataPtr __restrict place) { return *reinterpret_cast<Data *>(place); }  /// NOLINT(readability-non-const-parameter)
    static const Data & data(ConstAggregateDataPtr __restrict place) { return *reinterpret_cast<const Data *>(place); }

    DataTypePtr & data_type;
    UInt64 max_elems;
    std::optional<UInt64> seed;
    bool respect_nulls;

public:
    GroupArrayGeneralImpl(
        const DataTypePtr & data_type_, const Array & parameters_, UInt64 max_elems_, std::optional<UInt64> seed_, bool respect_nulls_ = false)
        : IAggregateFunctionDataHelper<GroupArrayGeneralData<Node, Trait::sampler != Sampler::NONE>, GroupArrayGeneralImpl<Node, Trait>>(
            {data_type_}, parameters_, make_intrusive<DataTypeArray>(data_type_))
        , data_type(this->argument_types[0])
        , max_elems(max_elems_)
        , seed(seed_)
        , respect_nulls(respect_nulls_)
    {
    }

    [[nodiscard]] String getName() const override { return respect_nulls ? "groupArray_respect_nulls" : getNameByTrait<Trait>(); }

    /// The RESPECT NULLS variant keeps the NULL rows itself.
    [[nodiscard]] AggregateFunctionPtr getOwnNullAdapter(
        const AggregateFunctionPtr & original_function,
        const DataTypes & /*arguments*/,
        const Array & /*params*/,
        const AggregateFunctionProperties & /*properties*/) const override
    {
        return respect_nulls ? original_function : nullptr;
    }

    /// The sampler seeds itself from `thread_local_rng` unless the query names a seed, and then every
    /// evaluation of the same expression draws differently.
    [[nodiscard]] bool isDeterministic() const override { return Trait::sampler != Sampler::RNG || seed.has_value(); }

    void insertWithSampler(Data & a, const Node * v, Arena * arena) const
    {
        a.addTotalValues(1);
        if (a.value.size() < max_elems)
            a.value.push_back(v->clone(arena), arena);
        else
        {
            UInt64 rnd = a.genRandom(a.total_values);
            if (rnd < max_elems)
                a.value[rnd] = v->clone(arena);
        }
    }

    void create(AggregateDataPtr __restrict place) const override /// NOLINT
    {
        [[maybe_unused]] auto a = new (place) Data;
        if constexpr (Trait::sampler == Sampler::RNG)
            a->rng.seed(seed.value_or(thread_local_rng()));
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        auto & cur_elems = data(place);

        if constexpr (Trait::sampler == Sampler::NONE)
            ++cur_elems.total_values;
        else
            cur_elems.addTotalValues(1);

        if constexpr (Trait::sampler == Sampler::NONE)
        {
            if (limit_num_elems && cur_elems.value.size() >= max_elems)
            {
                if (Trait::last)
                {
                    Node * node = Node::allocate(*columns[0], row_num, arena);
                    cur_elems.value[(cur_elems.total_values - 1) % max_elems] = node;
                }
                return;
            }

            Node * node = Node::allocate(*columns[0], row_num, arena);
            cur_elems.value.push_back(node, arena);
        }

        if constexpr (Trait::sampler == Sampler::RNG)
        {
            if (cur_elems.value.size() < max_elems)
                cur_elems.value.push_back(Node::allocate(*columns[0], row_num, arena), arena);
            else
            {
                UInt64 rnd = cur_elems.genRandom(cur_elems.total_values);
                if (rnd < max_elems)
                    cur_elems.value[rnd] = Node::allocate(*columns[0], row_num, arena);
            }
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        auto & cur_elems = data(place);
        auto & rhs_elems = data(rhs);

        if (rhs_elems.value.empty())
            return;

        if constexpr (Trait::last)
            mergeNoSamplerLast(cur_elems, rhs_elems, arena);
        else if constexpr (Trait::sampler == Sampler::NONE)
            mergeNoSampler(cur_elems, rhs_elems, arena);
        else if constexpr (Trait::sampler == Sampler::RNG)
            mergeWithRNGSampler(cur_elems, rhs_elems, arena);
    }

    void ALWAYS_INLINE mergeNoSamplerLast(Data & cur_elems, const Data & rhs_elems, Arena * arena) const
    {
        UInt64 new_elements = std::min(static_cast<size_t>(max_elems), cur_elems.value.size() + rhs_elems.value.size());
        cur_elems.value.resize_exact(new_elements, arena);
        for (auto & value : rhs_elems.value)
        {
            cur_elems.value[cur_elems.total_values % max_elems] = value->clone(arena);
            ++cur_elems.total_values;
        }
        chassert(rhs_elems.total_values >= rhs_elems.value.size());
        cur_elems.total_values += rhs_elems.total_values - rhs_elems.value.size();
    }

    void ALWAYS_INLINE mergeNoSampler(Data & cur_elems, const Data & rhs_elems, Arena * arena) const
    {
        UInt64 new_elems = 0;
        if (limit_num_elems)
        {
            if (cur_elems.value.size() >= max_elems)
                return;
            new_elems = std::min(rhs_elems.value.size(), static_cast<size_t>(max_elems) - cur_elems.value.size());
        }
        else
            new_elems = rhs_elems.value.size();

        for (UInt64 i = 0; i < new_elems; ++i)
            cur_elems.value.push_back(rhs_elems.value[i]->clone(arena), arena);
    }

    void ALWAYS_INLINE mergeWithRNGSampler(Data & cur_elems, const Data & rhs_elems, Arena * arena) const
    {
        if (rhs_elems.total_values <= max_elems)
        {
            for (size_t i = 0; i < rhs_elems.value.size(); ++i)
                insertWithSampler(cur_elems, rhs_elems.value[i], arena);
        }
        else if (cur_elems.total_values <= max_elems)
        {
            decltype(cur_elems.value) from;
            from.swap(cur_elems.value, arena);
            for (auto & node : rhs_elems.value)
                cur_elems.value.push_back(node->clone(arena), arena);
            cur_elems.total_values = rhs_elems.total_values;
            for (size_t i = 0; i < from.size(); ++i)
                insertWithSampler(cur_elems, from[i], arena);
        }
        else
        {
            cur_elems.addTotalValues(rhs_elems.total_values);
            cur_elems.randomShuffle();
            for (size_t i = 0; i < max_elems; ++i)
            {
                UInt64 rnd = cur_elems.genRandom(cur_elems.total_values);
                if (rnd < rhs_elems.total_values)
                    cur_elems.value[i] = rhs_elems.value[i]->clone(arena);
            }
        }
    }

    static void checkArraySize(size_t elems, size_t max_elems)
    {
        if (unlikely(elems > max_elems))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                            "Too large array size {} (maximum: {})", elems, max_elems);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        UInt64 elems = data(place).value.size();
        checkArraySize(elems, max_elems);
        writeVarUInt(elems, buf);

        auto & value = data(place).value;
        for (auto & node : value)
            node->write(buf);

        if constexpr (Trait::last)
            writeBinaryLittleEndian(data(place).total_values, buf);

        if constexpr (Trait::sampler == Sampler::RNG)
        {
            writeBinaryLittleEndian(data(place).total_values, buf);
            WriteBufferFromOwnString rng_buf;
            rng_buf << data(place).rng;
            writeStringBinary(rng_buf.str(), buf);
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        UInt64 elems = 0;
        readVarUInt(elems, buf);
        checkArraySize(elems, max_elems);

        if (likely(elems > 0))
        {
            auto & value = data(place).value;

            value.resize_exact(elems, arena);
            for (UInt64 i = 0; i < elems; ++i)
                value[i] = Node::read(buf, arena);
        }

        if constexpr (Trait::last || Trait::sampler == Sampler::RNG)
        {
            readBinaryLittleEndian(data(place).total_values, buf);
            if (static_cast<UInt64>(data(place).value.size()) != std::min<UInt64>(max_elems, data(place).total_values))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Malformed {} state: {} stored elements, but total_values = {} with max_elems = {}",
                    getName(), data(place).value.size(), data(place).total_values, max_elems);
        }

        if constexpr (Trait::sampler == Sampler::RNG)
        {
            std::string rng_string;
            readStringBinary(rng_string, buf);
            ReadBufferFromString rng_buf(rng_string);
            rng_buf >> data(place).rng;
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & column_array = assert_cast<ColumnArray &>(to);

        auto & offsets = column_array.getOffsets();
        offsets.push_back(offsets.back() + data(place).value.size());

        auto & column_data = column_array.getData();

        if (std::is_same_v<Node, GroupArrayNodeString>)
        {
            auto & string_offsets = assert_cast<ColumnString &>(column_data).getOffsets();
            string_offsets.reserve(string_offsets.size() + data(place).value.size());
        }

        auto & value = data(place).value;
        for (auto & node : value)
            node->insertInto(column_data);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return true; }
};


template <template <typename, typename> class AggregateFunctionTemplate, typename Data, typename ... TArgs>
IAggregateFunction * createWithStoredValueType(const IDataType & argument_type, TArgs && ... args)
{
    switch (WhichDataType(argument_type).idx)
    {
        case TypeIndex::UInt8:
        case TypeIndex::Int8:
        case TypeIndex::Enum8:
            return new AggregateFunctionTemplate<StoredValueOfWidth<1>, Data>(std::forward<TArgs>(args)...);
        case TypeIndex::UInt16:
        case TypeIndex::Int16:
        case TypeIndex::BFloat16:
        case TypeIndex::Enum16:
        case TypeIndex::Date:
            return new AggregateFunctionTemplate<StoredValueOfWidth<2>, Data>(std::forward<TArgs>(args)...);
        case TypeIndex::UInt32:
        case TypeIndex::Int32:
        case TypeIndex::Float32:
        case TypeIndex::DateTime:
        case TypeIndex::IPv4:
            return new AggregateFunctionTemplate<StoredValueOfWidth<4>, Data>(std::forward<TArgs>(args)...);
        case TypeIndex::UInt64:
        case TypeIndex::Int64:
        case TypeIndex::Float64:
            return new AggregateFunctionTemplate<StoredValueOfWidth<8>, Data>(std::forward<TArgs>(args)...);
        case TypeIndex::UInt128:
        case TypeIndex::Int128:
            return new AggregateFunctionTemplate<StoredValueOfWidth<16>, Data>(std::forward<TArgs>(args)...);
        case TypeIndex::UInt256:
        case TypeIndex::Int256:
            return new AggregateFunctionTemplate<StoredValueOfWidth<32>, Data>(std::forward<TArgs>(args)...);
        case TypeIndex::UInt512:
        case TypeIndex::Int512:
            return new AggregateFunctionTemplate<StoredValueOfWidth<64>, Data>(std::forward<TArgs>(args)...);
        default:
            return nullptr;
    }
}


template <typename Trait, typename ... TArgs>
inline AggregateFunctionPtr createAggregateFunctionGroupArrayImpl(const DataTypePtr & argument_type, const Array & parameters, TArgs ... args)
{
    if (auto res = createWithStoredValueType<GroupArrayNumericImpl, Trait>(*argument_type, argument_type, parameters, args...))
        return AggregateFunctionPtr(res);

    WhichDataType which(argument_type);
    if (which.idx == TypeIndex::String)
        return std::make_shared<GroupArrayGeneralImpl<GroupArrayNodeString, Trait>>(argument_type, parameters, args...);

    return std::make_shared<GroupArrayGeneralImpl<GroupArrayNodeGeneral, Trait>>(argument_type, parameters, args...);
}

size_t getMaxArraySize()
{
    if (auto context = Context::getGlobalContextInstance())
        return context->getServerSettings()[ServerSetting::aggregate_function_group_array_max_element_size];

    return 0xFFFFFF;
}

bool discardOnLimitReached()
{
    if (auto context = Context::getGlobalContextInstance())
        return context->getServerSettings()[ServerSetting::aggregate_function_group_array_action_when_limit_is_reached]
            == GroupArrayActionWhenLimitReached::DISCARD;

    return false;
}

template <bool Tlast, bool Trespect_nulls = false>
AggregateFunctionPtr createAggregateFunctionGroupArray(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertUnary(name, argument_types);

    bool has_limit = discardOnLimitReached();
    UInt64 max_elems = getMaxArraySize();

    if (parameters.empty())
    {
        // no limit
    }
    else if (parameters.size() == 1)
    {
        auto type = parameters[0].getType();
        if (type != Field::Types::Int64 && type != Field::Types::UInt64)
               throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should be positive number", name);

        if ((type == Field::Types::Int64 && parameters[0].safeGet<Int64>() <= 0) ||
            (type == Field::Types::UInt64 && parameters[0].safeGet<UInt64>() == 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should be positive number", name);

        has_limit = true;
        max_elems = parameters[0].safeGet<UInt64>();
    }
    else
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of parameters for aggregate function {}, should be 0 or 1", name);

    if (!has_limit)
    {
        if (Tlast)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "groupArrayLast make sense only with max_elems (groupArrayLast(max_elems)())");
        return createAggregateFunctionGroupArrayImpl<GroupArrayTrait</* Thas_limit= */ false, Tlast, /* Tsampler= */ Sampler::NONE>>(argument_types[0], parameters, max_elems, std::nullopt, Trespect_nulls);
    }
    return createAggregateFunctionGroupArrayImpl<GroupArrayTrait</* Thas_limit= */ true, Tlast, /* Tsampler= */ Sampler::NONE>>(
        argument_types[0], parameters, max_elems, std::nullopt, Trespect_nulls);
}

AggregateFunctionPtr createAggregateFunctionGroupArraySample(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertUnary(name, argument_types);

    if (parameters.size() != 1 && parameters.size() != 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of parameters for aggregate function {}, should be 1 or 2", name);

    auto get_parameter = [&](size_t i)
    {
        auto type = parameters[i].getType();
        if (type != Field::Types::Int64 && type != Field::Types::UInt64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should be positive number", name);

        if ((type == Field::Types::Int64 && parameters[i].safeGet<Int64>() <= 0) ||
                (type == Field::Types::UInt64 && parameters[i].safeGet<UInt64>() == 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should be positive number", name);

        return parameters[i].safeGet<UInt64>();
    };

    UInt64 max_elems = get_parameter(0);

    std::optional<UInt64> seed;
    if (parameters.size() >= 2)
        seed = get_parameter(1);

    return createAggregateFunctionGroupArrayImpl<GroupArrayTrait</* Thas_limit= */ true, /* Tlast= */ false, /* Tsampler= */ Sampler::RNG>>(argument_types[0], parameters, max_elems, seed);
}

}


void registerAggregateFunctionGroupArray(AggregateFunctionFactory & factory);
void registerAggregateFunctionGroupArray(AggregateFunctionFactory & factory)
{
    AggregateFunctionProperties properties = { .returns_default_when_only_null = false, .is_order_dependent = true };

    /// groupArray
    FunctionDocumentation::Description description_groupArray = R"(
Creates an array of argument values.
Values can be added to the array in any (indeterminate) order.

The second version (with the `max_size` parameter) limits the size of the resulting array to `max_size` elements. For example, `groupArray(1)(x)` is equivalent to `[any(x)]`.

In some cases, you can still rely on the order of execution. This applies to cases when `SELECT` comes from a subquery that uses `ORDER BY` if the subquery result is small enough.

The `groupArray` function will remove `NULL` values from the result. Since version 27.1, `groupArray(x) RESPECT NULLS` keeps them.
    )";
    FunctionDocumentation::Syntax syntax_groupArray = R"(
groupArray(x)
groupArray(max_size)(x)
    )";
    FunctionDocumentation::Parameters parameters_groupArray = {
        {"max_size", "Optional. Limits the size of the resulting array to `max_size` elements.", {"UInt64"}}
    };
    FunctionDocumentation::Arguments arguments_groupArray = {
        {"x", "Argument values to collect into an array.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_groupArray = {"Returns an array of argument values.", {"Array"}};
    FunctionDocumentation::Examples examples_groupArray = {
    {
        "Basic usage",
        R"(
CREATE TABLE ck (id UInt8, name String) ENGINE = Memory;
INSERT INTO ck VALUES (1, 'zhangsan'), (1, 'lisi'), (2, 'wangwu');

SELECT id, groupArray(10)(name) FROM ck GROUP BY id ORDER BY id;
        )",
        R"(
┌─id─┬─groupArray(10)(name)─┐
│  1 │ ['zhangsan','lisi']  │
│  2 │ ['wangwu']           │
└────┴──────────────────────┘
        )"
    },
    {
        "Keeping NULL values",
        R"(
SELECT groupArray(x) AS skipped, groupArray(x) RESPECT NULLS AS kept FROM VALUES('x Nullable(Int32)', NULL, 42, NULL, 7);
        )",
        R"(
┌─skipped─┬─kept─────────────┐
│ [42,7]  │ [NULL,42,NULL,7] │
└─────────┴──────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_groupArray = {1, 1};
    FunctionDocumentation::Category category_groupArray = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_groupArray = {description_groupArray, syntax_groupArray, arguments_groupArray, parameters_groupArray, returned_value_groupArray, examples_groupArray, introduced_in_groupArray, category_groupArray};

    factory.registerFunction("groupArray", { createAggregateFunctionGroupArray<false>, documentation_groupArray, properties });
    factory.registerAlias("array_agg", "groupArray", AggregateFunctionFactory::Case::Insensitive);

    AggregateFunctionProperties properties_respect_nulls
        = {.returns_default_when_only_null = false, .is_order_dependent = true, .is_window_function = true};
    factory.registerFunction("groupArray_respect_nulls",
        {createAggregateFunctionGroupArray</* Tlast= */ false, /* Trespect_nulls= */ true>,
         {.description = R"DOC(Creates an array of argument values, including NULL values (unlike groupArray, which skips NULLs).)DOC",
          .introduced_in = {27, 1},
          .category = FunctionDocumentation::Category::AggregateFunction},
         properties_respect_nulls});
    factory.registerNullsActionTransformation("groupArray", "groupArray_respect_nulls");

    factory.registerAliasUnchecked("array_concat_agg", "groupArrayArray", AggregateFunctionFactory::Case::Insensitive);

    /// groupArraySample
    FunctionDocumentation::Description description_groupArraySample = R"(
Creates an array of sample argument values.
The size of the resulting array is limited to `max_size` elements.
Argument values are selected and added to the array randomly.
    )";
    FunctionDocumentation::Syntax syntax_groupArraySample = R"(
groupArraySample(max_size[, seed])(x)
    )";
    FunctionDocumentation::Arguments arguments_groupArraySample = {
        {"array_column", "Column containing arrays to be aggregated.", {"Array"}}
    };
    FunctionDocumentation::Parameters parameters_groupArraySample = {
        {"max_size", "Maximum size of the resulting array.", {"UInt64"}},
        {"seed", "Optional. Seed for the random number generator. When omitted, every aggregation state seeds itself from a thread-local generator, so the sample is different for every evaluation and the function is non-deterministic. Pass a seed for a reproducible sample.", {"UInt64"}},
        {"x", "Argument (column name or expression).", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_groupArraySample = {
        "Array of randomly selected x arguments.",
        {"Array(T)"}
    };
    FunctionDocumentation::Examples examples_groupArraySample = {
    {
         "Usage example",
         R"(
CREATE TABLE colors (
    id Int32,
    color String
) ENGINE = Memory;

INSERT INTO colors VALUES
(1, 'red'),
(2, 'blue'),
(3, 'green'),
(4, 'white'),
(5, 'orange');

SELECT groupArraySample(3)(color) as newcolors FROM colors;
         )",
         R"(
┌─newcolors──────────────────┐
│ ['white','blue','green']   │
└────────────────────────────┘
         )"
    },
    {
         "Example using a seed",
         R"(
-- Query with column name and different seed
SELECT groupArraySample(3, 987654321)(color) as newcolors FROM colors;
        )",
        R"(
┌─newcolors────────────────┐
│ ['red','orange','green'] │
└──────────────────────────┘
        )"
    },
    {
         "Using an expression as an argument",
         R"(
-- Query with expression as argument
SELECT groupArraySample(3)(concat('light-', color)) as newcolors FROM colors;
        )",
        R"(
┌─newcolors───────────────────────────────────┐
│ ['light-blue','light-orange','light-green'] │
└─────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_groupArraySample = {20, 3};
    FunctionDocumentation::Category category_groupArraySample = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_groupArraySample = {description_groupArraySample, syntax_groupArraySample, arguments_groupArraySample, parameters_groupArraySample, returned_value_groupArraySample, examples_groupArraySample, introduced_in_groupArraySample, category_groupArraySample};

factory.registerFunction("groupArraySample", {createAggregateFunctionGroupArraySample, documentation_groupArraySample, properties});

    /// groupArrayLast
    FunctionDocumentation::Description description_groupArrayLast = R"(
Creates an array of the last argument values.
For example, `groupArrayLast(1)(x)` is equivalent to `[anyLast(x)]`.
In some cases, you can still rely on the order of execution.
This applies to cases when SELECT comes from a subquery that uses ORDER BY if the subquery result is small enough.
    )";
    FunctionDocumentation::Syntax syntax_groupArrayLast = R"(
groupArrayLast(max_size)(x)
    )";
    FunctionDocumentation::Arguments arguments_groupArrayLast = {
        {"max_size", "Maximum size of the resulting array.", {"UInt64"}},
        {"x", "Argument (column name or expression).", {"Any"}}
    };
    FunctionDocumentation::Parameters parameters_groupArrayLast = {
        {"max_size", "Maximum size of the resulting array.", {"UInt64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_groupArrayLast = {
        "Returns an array of the last argument values.",
        {"Array(T)"}
    };
    FunctionDocumentation::Examples examples_groupArrayLast = {
    {
        "Usage example",
        R"(
SELECT groupArrayLast(2)(number+1) numbers FROM numbers(10);
        )",
        R"(
┌─numbers─┐
│ [9,10]  │
└─────────┘
        )"
    },
    {
        "Comparison with groupArray",
        R"(
-- Compare with groupArray (first values)
SELECT groupArray(2)(number+1) numbers FROM numbers(10);)",
        R"(
┌─numbers─┐
│ [1,2]   │
└─────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_groupArrayLast = {23, 1};
    FunctionDocumentation::Category category_groupArrayLast = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_groupArrayLast = {description_groupArrayLast, syntax_groupArrayLast, arguments_groupArrayLast, parameters_groupArrayLast, returned_value_groupArrayLast, examples_groupArrayLast, introduced_in_groupArrayLast, category_groupArrayLast};

    factory.registerFunction("groupArrayLast", {createAggregateFunctionGroupArray<true>, documentation_groupArrayLast, properties});
}

}
