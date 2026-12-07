#include <Functions/UserDefined/AggregateFunctionUserDefinedWasm.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/FormatSettings.h>
#include <Functions/UserDefined/UserDefinedWebAssemblyExecutor.h>
#include <Functions/UserDefined/UserDefinedWebAssemblyTypeHelpers.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromStringWithMemoryTracking.h>
#include <Interpreters/Context.h>
#include <Interpreters/castColumn.h>
#include <Common/Allocator.h>
#include <Common/CurrentThread.h>
#include <Common/HashTable/HashMap.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/StopToken.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/scope_guard.h>

#include <fmt/ranges.h>
#include <mutex>
#include <numeric>
#include <ranges>


namespace DB
{

namespace ErrorCodes
{
extern const int AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/// The `RowBinary` bytes of one state value. No bytes means the initial state: the default value of the state type.
/// Small states are inside the structure. Larger states are in heap memory that the memory tracker counts.
struct WasmAggregateState
{
    static constexpr size_t inline_capacity = 24;
    static constexpr size_t max_size = 1ULL << 30;

    UInt32 size = 0;
    /// Zero while the bytes are in `inline_data`.
    UInt32 heap_capacity = 0;
    union
    {
        char inline_data[inline_capacity]{};
        char * heap_data;
    };

    [[nodiscard]] bool empty() const { return size == 0; }
    [[nodiscard]] std::string_view view() const { return {heap_capacity ? heap_data : inline_data, size}; }

    /// Does not change the state if it throws.
    void assign(std::string_view bytes)
    {
        if (bytes.size() > (heap_capacity ? heap_capacity : inline_capacity))
        {
            if (bytes.size() > max_size)
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "Too large state of a WebAssembly aggregate function: {} bytes, the maximum is {}", bytes.size(), max_size);

            const size_t new_capacity = roundUpToPowerOfTwoOrZero(bytes.size());
            char * new_data = static_cast<char *>(Allocator<false>().alloc(new_capacity));
            release();
            heap_data = new_data;
            heap_capacity = static_cast<UInt32>(new_capacity);
        }

        memcpy(heap_capacity ? heap_data : inline_data, bytes.data(), bytes.size());
        size = static_cast<UInt32>(bytes.size());
    }

    void release() noexcept
    {
        if (heap_capacity)
            Allocator<false>().free(heap_data, heap_capacity);
        heap_capacity = 0;
        size = 0;
    }
};

static_assert(sizeof(WasmAggregateState) == 32);

/// Pairs of a state and a number. The number is a row of the argument columns, or an index of another state.
struct StatesWithNumbers
{
    PaddedPODArray<AggregateDataPtr> places;
    PaddedPODArray<UInt64> numbers;

    void reserve(size_t size)
    {
        places.reserve(size);
        numbers.reserve(size);
    }

    void add(AggregateDataPtr place, UInt64 number)
    {
        places.push_back(place);
        numbers.push_back(number);
    }

    [[nodiscard]] size_t size() const { return places.size(); }
};

/// Entries with the same state make one group. One group is one row of a guest call.
struct Groups
{
    /// The distinct states, in the order of the first use.
    PaddedPODArray<AggregateDataPtr> places;
    /// Positions of the entries, ordered by group. The order of entries inside a group does not change.
    PaddedPODArray<UInt64> order;
    /// The end of each group in `order`.
    ColumnArray::ColumnOffsets::MutablePtr ends = ColumnArray::ColumnOffsets::create();
};

Groups groupByPlace(const AggregateDataPtr * places, size_t size)
{
    Groups res;
    auto & ends = res.ends->getData();
    res.order.resize(size);

    if (std::all_of(places, places + size, [&](ConstAggregateDataPtr place) { return place == places[0]; }))
    {
        res.places.push_back(places[0]);
        ends.push_back(size);
        std::iota(res.order.begin(), res.order.end(), 0);
        return res;
    }

    /// Counting sort by the group number.
    HashMap<UInt64, UInt32> place_to_group;
    PaddedPODArray<UInt32> group_of_entry(size);
    for (size_t i = 0; i < size; ++i)
    {
        HashMap<UInt64, UInt32>::LookupResult it = nullptr;
        bool inserted = false;
        place_to_group.emplace(reinterpret_cast<UInt64>(places[i]), it, inserted);
        if (inserted)
        {
            it->getMapped() = static_cast<UInt32>(res.places.size());
            res.places.push_back(places[i]);
            ends.push_back(0);
        }
        group_of_entry[i] = it->getMapped();
        ++ends[group_of_entry[i]];
    }

    size_t begin = 0;
    for (auto & end : ends)
        begin += std::exchange(end, begin);

    /// `ends[group]` is the begin of the group now. Each entry moves it to the right.
    for (size_t i = 0; i < size; ++i)
        res.order[ends[group_of_entry[i]]++] = i;

    return res;
}

/// The guest calls of one function object that run at this moment.
/// A stop reaches only these calls. A column of states holds the function object, so the object can
/// outlive the pipeline that cancels it, and a stop must not fail a later call.
class RunningGuestCalls
{
public:
    class Call
    {
    public:
        explicit Call(RunningGuestCalls & calls_)
            : calls(calls_)
        {
            std::lock_guard lock(calls.mutex);
            position = calls.sources.insert(calls.sources.end(), &source);
        }

        ~Call()
        {
            std::lock_guard lock(calls.mutex);
            calls.sources.erase(position);
        }

        [[nodiscard]] StopToken getToken() const { return source.get_token(); }

    private:
        RunningGuestCalls & calls;
        StopSource source;
        ListWithMemoryTracking<StopSource *>::iterator position;
    };

    void stop()
    {
        std::lock_guard lock(mutex);
        for (auto * source : sources)
            source->request_stop();
    }

private:
    std::mutex mutex;
    ListWithMemoryTracking<StopSource *> sources;
};

/// Input and output formats need a context. The function object can outlive the query that created it, so it keeps no context.
ContextPtr getExecutionContext()
{
    if (auto query_context = CurrentThread::tryGetQueryContext())
        return query_context;
    return Context::getGlobalContextInstance();
}

/** An aggregate function whose logic is in a WebAssembly module.
  *
  * ClickHouse owns the states. The guest keeps nothing between calls: each step is a pure function
  * of typed values, and it is an ordinary `BUFFERED_V1` function. One guest call processes many groups.
  * A new state costs no guest call, and `destroy` only releases memory.
  *
  * The state cannot be serialized yet. So it exists only in memory, inside one query on one server.
  */
class AggregateFunctionUserDefinedWasm final : public IAggregateFunctionHelper<AggregateFunctionUserDefinedWasm>
{
public:
    AggregateFunctionUserDefinedWasm(
        const String & name_,
        UserDefinedWebAssemblyAggregateFunctionPtr definition_,
        const DataTypes & argument_types_,
        const Array & parameters_,
        const Settings & settings)
        : IAggregateFunctionHelper<AggregateFunctionUserDefinedWasm>(argument_types_, parameters_, definition_->result_type)
        , name(name_)
        , definition(std::move(definition_))
        , state_serialization(definition->state_type->getDefaultSerialization())
        , executor(definition->accumulate->getModule(), definition->accumulate->getSettings().getFuelMode(), settings)
    {
    }

    String getName() const override { return name; }

    bool isDeterministic() const override { return definition->is_deterministic; }
    bool isStateStorable() const override { return false; }
    bool allocatesMemoryInArena() const override { return false; }

    void cancelExecution() const override { running_calls.stop(); }

    /// The state does not depend on the actual argument types: ClickHouse converts them to the declared types.
    bool haveSameStateRepresentationImpl(const IAggregateFunction & rhs) const override
    {
        const auto * other = typeid_cast<const AggregateFunctionUserDefinedWasm *>(&rhs);
        return other && other->name == name && other->definition->state_type->equals(*definition->state_type);
    }

    void create(AggregateDataPtr __restrict place) const override { new (place) WasmAggregateState; }
    void destroy(AggregateDataPtr __restrict place) const noexcept override { state(place).release(); }
    bool hasTrivialDestructor() const override { return false; }
    size_t sizeOfData() const override { return sizeof(WasmAggregateState); }
    size_t alignOfData() const override { return alignof(WasmAggregateState); }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        StatesWithNumbers rows;
        rows.add(place, row_num);
        accumulate(rows, columns);
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t length, Arena *) const override
    {
        StatesWithNumbers rows;
        rows.reserve(length);
        for (size_t i = 0; i < length; ++i)
            rows.add(place, 0);
        accumulate(rows, columns);
    }

    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena *,
        ssize_t if_argument_pos = -1) const override
    {
        const UInt8 * flags = getFlags(columns, if_argument_pos);

        StatesWithNumbers rows;
        rows.reserve(row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i)
            if (places[i] && (!flags || flags[i]))
                rows.add(places[i] + place_offset, i);
        accumulate(rows, columns);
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
        addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    /// `accumulate` takes the rows with `IColumn::index`, which accepts a sparse column.
    void addBatchSparse(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset, const IColumn ** columns, Arena * arena) const override
    {
        addBatch(row_begin, row_end, places, place_offset, columns, arena, -1);
    }

    void addBatchSparseSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena * arena) const override
    {
        addBatchSinglePlace(row_begin, row_end, place, columns, arena, -1);
    }

    void addBatchSinglePlace( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        addBatchSinglePlaceNotNull(row_begin, row_end, place, columns, nullptr, arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos = -1) const override
    {
        const UInt8 * flags = getFlags(columns, if_argument_pos);

        StatesWithNumbers rows;
        rows.reserve(row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i)
            if ((!null_map || !null_map[i]) && (!flags || flags[i]))
                rows.add(place, i);
        accumulate(rows, columns);
    }

    void addBatchArray(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        const UInt64 * offsets,
        Arena *) const override
    {
        StatesWithNumbers rows;
        size_t current_offset = offsets[static_cast<ssize_t>(row_begin) - 1];
        for (size_t i = row_begin; i < row_end; ++i)
        {
            size_t next_offset = offsets[i];
            if (places[i])
                for (size_t j = current_offset; j < next_offset; ++j)
                    rows.add(places[i] + place_offset, j);
            current_offset = next_offset;
        }
        accumulate(rows, columns);
    }

    void addBatchConsecutivePlaces(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, size_t place_stride, const IColumn ** columns, Arena * arena) const override
    {
        addBatchConsecutivePlacesNotNull(row_begin, row_end, place, place_stride, columns, nullptr, arena);
    }

    void addBatchConsecutivePlacesNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        size_t place_stride,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *) const override
    {
        StatesWithNumbers rows;
        rows.reserve(row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i, place += place_stride)
            if (!null_map || !null_map[i])
                rows.add(place, i);
        accumulate(rows, columns);
    }

    void addBatchLookupTable8(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * map,
        size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena *) const override
    {
        StatesWithNumbers rows;
        rows.reserve(row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i)
        {
            AggregateDataPtr & place = map[key[i]];
            if (unlikely(!place))
                init(place);
            rows.add(place + place_offset, i);
        }
        accumulate(rows, columns);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        StatesWithNumbers pairs;
        pairs.add(place, 0);
        mergeStates(pairs, &rhs);
    }

    void mergeBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const AggregateDataPtr * rhs,
        ThreadPool &,
        std::atomic<bool> &,
        Arena *) const override
    {
        StatesWithNumbers pairs;
        pairs.reserve(row_end - row_begin);
        PaddedPODArray<ConstAggregateDataPtr> sources;
        sources.reserve(row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i)
        {
            if (!places[i])
                continue;
            pairs.add(places[i] + place_offset, sources.size());
            sources.push_back(rhs[i]);
        }
        mergeStates(pairs, sources.data());
    }

    void mergeAndDestroyBatch(
        AggregateDataPtr * dst_places,
        AggregateDataPtr * src_places,
        size_t size,
        size_t offset,
        ThreadPool &,
        std::atomic<bool> &,
        Arena *) const override
    {
        /// If it throws, every source state must be destroyed too.
        SCOPE_EXIT({ destroyBatch(0, size, src_places, offset); });

        if (size > 1)
            injectMergeBatchFault();

        StatesWithNumbers pairs;
        pairs.reserve(size);
        PaddedPODArray<ConstAggregateDataPtr> sources(size);
        for (size_t i = 0; i < size; ++i)
        {
            pairs.add(dst_places[i] + offset, i);
            sources[i] = src_places[i] + offset;
        }
        mergeStates(pairs, sources.data());
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        ConstAggregateDataPtr const_place = place;
        insertResults(&const_place, 1, to);
    }

    void insertResultIntoBatchWithoutDestroying(
        size_t row_begin, size_t row_end, const AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena *) const override
    {
        PaddedPODArray<ConstAggregateDataPtr> states(row_end - row_begin);
        for (size_t i = row_begin; i < row_end; ++i)
            states[i - row_begin] = places[i] + place_offset;
        insertResults(states.data(), states.size(), to);
    }

    void insertResultIntoBatch(
        size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset, IColumn & to, Arena * arena) const override
    {
        /// The caller does not own the states after this call, also when it throws.
        SCOPE_EXIT({ destroyBatch(row_begin, row_end, places, place_offset); });
        insertResultIntoBatchWithoutDestroying(row_begin, row_end, places, place_offset, to, arena);
    }

    void serialize(ConstAggregateDataPtr __restrict, WriteBuffer &, std::optional<size_t>) const override
    {
        throwCannotSerialize();
    }

    void deserialize(AggregateDataPtr __restrict, ReadBuffer &, std::optional<size_t>, Arena *) const override
    {
        throwCannotSerialize();
    }

private:
    static WasmAggregateState & state(AggregateDataPtr __restrict place) { return *reinterpret_cast<WasmAggregateState *>(place); } /// NOLINT(readability-non-const-parameter)
    static const WasmAggregateState & state(ConstAggregateDataPtr __restrict place) { return *reinterpret_cast<const WasmAggregateState *>(place); }

    static const UInt8 * getFlags(const IColumn ** columns, ssize_t if_argument_pos)
    {
        return if_argument_pos >= 0 ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() : nullptr;
    }

    [[noreturn]] void throwCannotSerialize() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The state of WebAssembly aggregate function `{}` cannot leave the query: it cannot be sent to another server "
            "or to a client, written to disk, or read from them. "
            "So distributed queries, external aggregation and output of states are not supported for this function",
            name);
    }

    void insertStateValue(ConstAggregateDataPtr place, IColumn & to) const
    {
        const auto & bytes = state(place);
        if (bytes.empty())
        {
            to.insertDefault();
            return;
        }

        ReadBufferFromMemory buf(bytes.view());
        state_serialization->deserializeBinary(to, buf, format_settings);
    }

    template <typename Places>
    ColumnWithTypeAndName getStatesColumn(const Places & places, size_t size) const
    {
        auto column = definition->state_type->createColumn();
        column->reserve(size);
        for (size_t i = 0; i < size; ++i)
            insertStateValue(places[i], *column);
        return {std::move(column), definition->state_type, "state"};
    }

    /// Replaces the states with the values that a guest call returned. The values are already decoded, so they are valid.
    void setStates(const PaddedPODArray<AggregateDataPtr> & places, const IColumn & values) const
    {
        if (values.size() != places.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "WebAssembly aggregate function {} returned {} states, expected {}", name, values.size(), places.size());

        StringWithMemoryTracking bytes;
        PaddedPODArray<size_t> ends(places.size());
        {
            WriteBufferFromStringWithMemoryTracking buf(bytes);
            for (size_t i = 0; i < places.size(); ++i)
            {
                state_serialization->serializeBinary(values, i, buf, format_settings);
                ends[i] = buf.count();
            }
            buf.finalize();
        }

        size_t begin = 0;
        for (size_t i = 0; i < places.size(); ++i)
        {
            state(places[i]).assign({bytes.data() + begin, ends[i] - begin});
            begin = ends[i];
        }
    }

    /// Adds the row `rows.numbers[i]` of `columns` to the state `rows.places[i]`.
    void accumulate(const StatesWithNumbers & rows, const IColumn ** columns) const
    {
        if (rows.size() == 0)
            return;

        const auto & function = *definition->accumulate;

        /// The groups of the last block. The executor gives the result of a block before it asks for the next one.
        Groups groups;

        auto build_block = [&](size_t start, size_t length)
        {
            groups = groupByPlace(rows.places.data() + start, length);

            auto ordered_rows = ColumnUInt64::create(length);
            for (size_t i = 0; i < length; ++i)
                ordered_rows->getData()[i] = rows.numbers[start + groups.order[i]];

            Block block;
            block.insert(getStatesColumn(groups.places, groups.places.size()));
            for (size_t i = 0; i < argument_types.size(); ++i)
            {
                const auto & array_type = function.getArguments()[i + 1];
                const auto & declared_type = definition->argument_types[i];
                const auto & argument_name = function.getArgumentNames()[i + 1];

                ColumnPtr values = recursiveRemoveSparse(columns[i]->index(*ordered_rows, 0)->convertToFullColumnIfConst());
                if (!argument_types[i]->equals(*declared_type))
                    values = castColumn(ColumnWithTypeAndName(values, argument_types[i], argument_name), declared_type);
                block.insert({ColumnArray::create(values, groups.ends->getPtr()), array_type, argument_name});
            }
            return block;
        };

        auto consume_result = [&](size_t, size_t, MutableColumnPtr result) { setStates(groups.places, *result); };

        callGuest(function, rows.size(), build_block, consume_result);
    }

    /// Adds the state `sources[pairs.numbers[i]]` to the state `pairs.places[i]`.
    void mergeStates(StatesWithNumbers & pairs, const ConstAggregateDataPtr * sources) const
    {
        /// The initial state is neutral for `merge`. So a merge with it needs no guest call.
        size_t num_pairs = 0;
        for (size_t i = 0; i < pairs.size(); ++i)
        {
            const auto & source = state(sources[pairs.numbers[i]]);
            auto & destination = state(pairs.places[i]);

            if (source.empty())
                continue;

            if (destination.empty())
            {
                destination.assign(source.view());
                continue;
            }

            pairs.places[num_pairs] = pairs.places[i];
            pairs.numbers[num_pairs] = pairs.numbers[i];
            ++num_pairs;
        }

        if (num_pairs == 0)
            return;

        const auto & function = *definition->merge;
        Groups groups;

        auto build_block = [&](size_t start, size_t length)
        {
            groups = groupByPlace(pairs.places.data() + start, length);

            auto others = definition->state_type->createColumn();
            others->reserve(length);
            for (size_t i = 0; i < length; ++i)
                insertStateValue(sources[pairs.numbers[start + groups.order[i]]], *others);

            Block block;
            block.insert(getStatesColumn(groups.places, groups.places.size()));
            block.insert({ColumnArray::create(std::move(others), groups.ends->getPtr()), function.getArguments()[1], function.getArgumentNames()[1]});
            return block;
        };

        auto consume_result = [&](size_t, size_t, MutableColumnPtr result) { setStates(groups.places, *result); };

        callGuest(function, num_pairs, build_block, consume_result);
    }

    void insertResults(const ConstAggregateDataPtr * places, size_t size, IColumn & to) const
    {
        /// Without `finalize`, the result is the state value.
        if (!definition->finalize)
        {
            for (size_t i = 0; i < size; ++i)
                insertStateValue(places[i], to);
            return;
        }

        auto build_block = [&](size_t start, size_t length)
        {
            Block block;
            block.insert(getStatesColumn(places + start, length));
            return block;
        };

        auto consume_result = [&](size_t, size_t, MutableColumnPtr result) { to.insertRangeFrom(*result, 0, result->size()); };

        callGuest(*definition->finalize, size, build_block, consume_result);
    }

    void callGuest(
        const UserDefinedWebAssemblyFunction & function,
        size_t num_rows,
        const UserDefinedWebAssemblyExecutor::BuildBlock & build_block,
        const UserDefinedWebAssemblyExecutor::ConsumeResult & consume_result) const
    {
        RunningGuestCalls::Call call(running_calls);
        /// A kill of the query can come before the call is registered. Then the stop does not reach the call.
        CurrentThread::checkIfNotCancelled();
        executor.execute(function, getExecutionContext(), num_rows, build_block, consume_result, call.getToken());
    }

    const String name;
    const UserDefinedWebAssemblyAggregateFunctionPtr definition;
    const SerializationPtr state_serialization;
    /// The bytes of a state do not depend on the settings of a query.
    const FormatSettings format_settings;

    mutable RunningGuestCalls running_calls;
    UserDefinedWebAssemblyExecutor executor;
};

}

AggregateFunctionPtr createAggregateFunctionUserDefinedWasm(
    const String & name,
    UserDefinedWebAssemblyAggregateFunctionPtr definition,
    const DataTypes & argument_types,
    const Array & parameters,
    const Settings & settings)
{
    if (!parameters.empty())
        throw Exception(ErrorCodes::AGGREGATE_FUNCTION_DOESNT_ALLOW_PARAMETERS, "Aggregate function {} cannot have parameters", name);

    const auto & declared_types = definition->argument_types;
    if (argument_types.size() != declared_types.size())
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Aggregate function {} requires {} arguments, got {}",
            name,
            declared_types.size(),
            argument_types.size());

    for (size_t i = 0; i < argument_types.size(); ++i)
    {
        if (argument_types[i]->equals(*declared_types[i]))
            continue;

        /// The same implicit conversions as for regular WebAssembly functions.
        auto actual_kind = WebAssembly::wasmKindForDataType(argument_types[i].get());
        auto declared_kind = WebAssembly::wasmKindForDataType(declared_types[i].get());
        if (actual_kind && declared_kind && WebAssembly::canCoerce(*actual_kind, *declared_kind))
            continue;

        auto get_type_names = std::views::transform([](const auto & type) { return type->getName(); });
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal types of arguments of aggregate function {}, expected ({}), got ({})",
            name,
            fmt::join(declared_types | get_type_names, ", "),
            fmt::join(argument_types | get_type_names, ", "));
    }

    return std::make_shared<AggregateFunctionUserDefinedWasm>(name, std::move(definition), argument_types, parameters, settings);
}

}
