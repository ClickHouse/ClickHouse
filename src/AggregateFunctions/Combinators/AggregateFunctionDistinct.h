#pragma once

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/Combinators/AggregateFunctionNull.h>
#include <AggregateFunctions/KeyHolderHelpers.h>
#include <Columns/ColumnsNumber.h>
#include <IO/ReadHelpersArena.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/assert_cast.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/scope_guard.h>


namespace DB
{
struct Settings;


template <typename T>
struct AggregateFunctionDistinctSingleNumericData
{
    /// CRC32 for integer keys, like uniqExact.
    using Hash = std::conditional_t<is_integer<T>, HashCRC32<T>, DefaultHash<T>>;

    /// When creating, the hash table must be small.
    using Set = HashSetWithStackMemory<T, Hash, 4>;
    using Self = AggregateFunctionDistinctSingleNumericData<T>;

    /// history will hold all values added so far
    Set history;

    bool add(const IColumn ** __restrict columns, size_t /* columns_num */, size_t row_num, Arena *)
    {
        return add(getValues(*columns[0]), row_num);
    }

    static const T * getValues(const IColumn & column)
    {
        return assert_cast<const ColumnVector<T> &>(column).getData().data();
    }

    bool add(const T * values, size_t row_num)
    {
        return history.insert(values[row_num]).second;
    }

    /// Pass the new values from rhs to the nested function via argument_columns
    void merge(const Self & rhs, MutableColumns & argument_columns, Arena *)
    {
        for (const auto & elem : rhs.history)
        {
            const auto & value = elem.getValue();
            bool inserted = history.insert(value).second;

            if (inserted)
                argument_columns[0]->insert(value);
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        history.write(buf);
    }

    void deserialize(ReadBuffer & buf, Arena *)
    {
        history.read(buf);
    }
};


/** Ordered variant for productDistinct. Its on-disk format is the same as the
  * regular numeric Distinct set: a count followed by binary-encoded keys.
  * Recording insertion order also lets us reconstruct the nested aggregate
  * after deserialization without changing the order of multiplication.
  */
template <typename T>
struct AggregateFunctionDistinctSingleNumericOrderedData : AggregateFunctionDistinctSingleNumericData<T>
{
    VectorWithMemoryTracking<T> insertion_order;

    bool add(const IColumn ** columns, size_t, size_t row_num, Arena *)
    {
        return add(this->getValues(*columns[0]), row_num);
    }

    /// Hides `add` of the base struct: the batch loops of `AggregateFunctionDistinct` call it
    /// through `rowAdder` when `Data::getValues` exists, and the insertion order must be recorded.
    bool add(const T * values, size_t row_num)
    {
        const T value = values[row_num];
        if (!this->history.insert(value).second)
            return false;

        insertion_order.push_back(value);
        return true;
    }

    void merge(const AggregateFunctionDistinctSingleNumericOrderedData & rhs, MutableColumns & argument_columns, Arena *)
    {
        for (const T & value : rhs.insertion_order)
        {
            if (this->history.insert(value).second)
            {
                insertion_order.push_back(value);
                argument_columns[0]->insert(value);
            }
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        writeVarUInt(insertion_order.size(), buf);
        for (const T & value : insertion_order)
            writeBinaryLittleEndian(value, buf);
    }

    void deserialize(ReadBuffer & buf, Arena *)
    {
        size_t size = 0;
        readVarUInt(size, buf);
        for (size_t i = 0; i < size; ++i)
        {
            T value{};
            readBinaryLittleEndian(value, buf);
            if (this->history.insert(value).second)
                insertion_order.push_back(value);
        }
    }

    void insertOrderedValues(MutableColumns & argument_columns) const
    {
        for (const T & value : insertion_order)
            argument_columns[0]->insert(value);
    }
};

struct AggregateFunctionDistinctGenericData
{
    /// When creating, the hash table must be small.
    using Set = HashSetWithSavedHashWithStackMemory<std::string_view, StringViewHash, 4>;
    using Self = AggregateFunctionDistinctGenericData;

    Set history;

    void serialize(WriteBuffer & buf) const
    {
        writeVarUInt(history.size(), buf);
        for (const auto & elem : history)
            writeStringBinary(elem.getValue(), buf);
    }

    void deserialize(ReadBuffer & buf, Arena * arena)
    {
        size_t size = 0;
        readVarUInt(size, buf);
        for (size_t i = 0; i < size; ++i)
            history.insert(readStringBinaryInto(*arena, buf));
    }
};

template <bool is_plain_column>
struct AggregateFunctionDistinctSingleGenericData : public AggregateFunctionDistinctGenericData
{
    bool add(const IColumn ** columns, size_t /* columns_num */, size_t row_num, Arena * arena)
    {
        auto key_holder = getKeyHolder<is_plain_column>(*columns[0], row_num, *arena);
        Set::LookupResult it = nullptr;
        bool inserted = false;
        history.emplace(key_holder, it, inserted);

        return inserted;
    }

    void merge(const Self & rhs, MutableColumns & argument_columns, Arena * arena)
    {
        for (const auto & elem : rhs.history)
        {
            const auto & value = elem.getValue();
            Set::LookupResult it = nullptr;
            bool inserted = false;
            history.emplace(ArenaKeyHolder{value, *arena}, it, inserted);

            if (inserted)
                deserializeAndInsert<is_plain_column>(it->getValue(), *argument_columns[0]);
        }
    }
};


/** Shared ordered history for generic DISTINCT keys. Keep the same serialized key format,
  * but write and replay keys in their first-seen order.
  */
struct AggregateFunctionDistinctGenericOrderedData : AggregateFunctionDistinctGenericData
{
    VectorWithMemoryTracking<std::string_view> insertion_order;

    void recordInserted(Set::LookupResult it, bool inserted)
    {
        if (inserted)
            insertion_order.push_back(it->getValue());
    }

    template <typename AppendToColumns>
    void mergeOrdered(const AggregateFunctionDistinctGenericOrderedData & rhs, Arena * arena, AppendToColumns && append_to_columns)
    {
        for (const auto & key : rhs.insertion_order)
        {
            Set::LookupResult it = nullptr;
            bool inserted = false;
            history.emplace(ArenaKeyHolder{key, *arena}, it, inserted);
            if (inserted)
            {
                insertion_order.push_back(it->getValue());
                append_to_columns(it->getValue());
            }
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        writeVarUInt(insertion_order.size(), buf);
        for (const auto & key : insertion_order)
            writeStringBinary(key, buf);
    }

    void deserialize(ReadBuffer & buf, Arena * arena)
    {
        size_t size = 0;
        readVarUInt(size, buf);
        for (size_t i = 0; i < size; ++i)
        {
            /// The decoded key already belongs to the Arena.
            const auto [it, inserted] = history.insert(readStringBinaryInto(*arena, buf));
            recordInserted(it, inserted);
        }
    }
};

template <bool is_plain_column>
struct AggregateFunctionDistinctSingleGenericOrderedData : AggregateFunctionDistinctGenericOrderedData
{
    bool add(const IColumn ** columns, size_t, size_t row_num, Arena * arena)
    {
        auto key_holder = getKeyHolder<is_plain_column>(*columns[0], row_num, *arena);
        Set::LookupResult it = nullptr;
        bool inserted = false;
        history.emplace(key_holder, it, inserted);
        recordInserted(it, inserted);
        return inserted;
    }

    void merge(const AggregateFunctionDistinctSingleGenericOrderedData & rhs, MutableColumns & argument_columns, Arena * arena)
    {
        mergeOrdered(rhs, arena, [&](std::string_view key)
        {
            deserializeAndInsert<is_plain_column>(key, *argument_columns[0]);
        });
    }

    void insertOrderedValues(MutableColumns & argument_columns) const
    {
        for (const auto & key : insertion_order)
            deserializeAndInsert<is_plain_column>(key, *argument_columns[0]);
    }
};

struct AggregateFunctionDistinctMultipleGenericData : public AggregateFunctionDistinctGenericData
{
    bool add(const IColumn ** columns, size_t columns_num, size_t row_num, Arena * arena)
    {
        const char * begin = nullptr;
        std::string_view value;
        for (size_t i = 0; i < columns_num; ++i)
        {
            auto settings = IColumn::SerializationSettings::createForAggregationState();
            auto cur_ref = columns[i]->serializeValueIntoArena(row_num, *arena, begin, &settings);
            value = std::string_view{cur_ref.data() - value.size(), value.size() + cur_ref.size()};
        }

        Set::LookupResult it = nullptr;
        bool inserted = false;
        history.emplace(SerializedKeyHolder{value, *arena}, it, inserted);

        return inserted;
    }

    void merge(const Self & rhs, MutableColumns & argument_columns, Arena * arena)
    {
        for (const auto & elem : rhs.history)
        {
            const auto & value = elem.getValue();
            if (!history.contains(value))
            {
                Set::LookupResult it = nullptr;
                bool inserted = false;
                history.emplace(ArenaKeyHolder{value, *arena}, it, inserted);
                ReadBufferFromString in(it->getValue());
                /// Multiple columns are serialized one by one
                auto settings = IColumn::SerializationSettings::createForAggregationState();
                for (auto & column : argument_columns)
                    column->deserializeAndInsertFromArena(in, &settings);
            }
        }
    }
};


/** Ordered multi-argument DISTINCT keys use the same shared history as the unary
  * generic case, but deserialize each key into multiple argument columns.
  */
struct AggregateFunctionDistinctMultipleGenericOrderedData : AggregateFunctionDistinctGenericOrderedData
{
    static void insertColumns(std::string_view key, MutableColumns & argument_columns)
    {
        ReadBufferFromString in(key);
        auto settings = IColumn::SerializationSettings::createForAggregationState();
        for (auto & column : argument_columns)
            column->deserializeAndInsertFromArena(in, &settings);
    }

    bool add(const IColumn ** columns, size_t columns_num, size_t row_num, Arena * arena)
    {
        const char * begin = nullptr;
        std::string_view value;
        for (size_t i = 0; i < columns_num; ++i)
        {
            auto settings = IColumn::SerializationSettings::createForAggregationState();
            auto cur_ref = columns[i]->serializeValueIntoArena(row_num, *arena, begin, &settings);
            value = std::string_view{cur_ref.data() - value.size(), value.size() + cur_ref.size()};
        }

        Set::LookupResult it = nullptr;
        bool inserted = false;
        history.emplace(SerializedKeyHolder{value, *arena}, it, inserted);
        recordInserted(it, inserted);
        return inserted;
    }

    void merge(const AggregateFunctionDistinctMultipleGenericOrderedData & rhs, MutableColumns & argument_columns, Arena * arena)
    {
        mergeOrdered(rhs, arena, [&](std::string_view key)
        {
            insertColumns(key, argument_columns);
        });
    }

    void insertOrderedValues(MutableColumns & argument_columns) const
    {
        for (const auto & key : insertion_order)
            insertColumns(key, argument_columns);
    }
};

/** Adaptor for aggregate functions.
  * Adding -Distinct suffix to aggregate function
**/
template <typename Data>
class AggregateFunctionDistinct final : public IAggregateFunctionHelper<AggregateFunctionDistinct<Data>>
{
private:
    static Data & data(AggregateDataPtr __restrict place) { return *reinterpret_cast<Data *>(place); }  /// NOLINT(readability-non-const-parameter)
    static const Data & data(ConstAggregateDataPtr __restrict place) { return *reinterpret_cast<const Data *>(place); }

    AggregateFunctionPtr nested_func;
    size_t prefix_size;
    size_t arguments_num;
    bool preserve_input_order;

    AggregateDataPtr getNestedPlace(AggregateDataPtr __restrict place) const noexcept
    {
        return place + prefix_size;
    }

    ConstAggregateDataPtr getNestedPlace(ConstAggregateDataPtr __restrict place) const noexcept
    {
        return place + prefix_size;
    }

    [[nodiscard]] MutableColumns prepareArgumentColumns() const
    {
        MutableColumns argument_columns;
        argument_columns.reserve(this->argument_types.size());
        for (const auto & type : this->argument_types)
            argument_columns.emplace_back(type->createColumn());

        return argument_columns;
    }

    void addToNested(size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena * arena) const
    {
        nested_func->addBatchSinglePlace(row_begin, row_end, getNestedPlace(place), columns, arena);
    }

    void addToNested(AggregateDataPtr __restrict place, const MutableColumns & argument_columns, Arena * arena) const
    {
        ColumnRawPtrs arguments_raw(argument_columns.size());
        for (size_t i = 0; i < argument_columns.size(); ++i)
            arguments_raw[i] = argument_columns[i].get();

        chassert(!argument_columns.empty());
        addToNested(0, argument_columns[0]->size(), place, arguments_raw.data(), arena);
    }

    /// Returns a function `(Data & data, size_t row) -> bool` that adds the row to the data and returns true if its value is seen
    /// for the first time.
    auto rowAdder(const IColumn ** columns, Arena * arena) const
    {
        /// Detect whether Data reads the values of a single column through `getValues`.
        constexpr bool is_single_numeric = requires(const IColumn & c) { Data::getValues(c); };

        if constexpr (is_single_numeric)
        {
            const auto * values = Data::getValues(*columns[0]);
            return [values](Data & data, size_t row) ALWAYS_INLINE { return data.add(values, row); };
        }
        else
        {
            return [this, columns, arena](Data & data, size_t row) ALWAYS_INLINE { return data.add(columns, arguments_num, row, arena); };
        }
    }

    /// The argument columns with only the rows from `indexes`, and the pointers to them.
    std::pair<Columns, ColumnRawPtrs> indexColumns(const IColumn ** columns, const IColumn & indexes) const
    {
        std::pair<Columns, ColumnRawPtrs> res{Columns(arguments_num), ColumnRawPtrs(arguments_num)};
        for (size_t i = 0; i < arguments_num; ++i)
        {
            res.first[i] = columns[i]->index(indexes, 0);
            res.second[i] = res.first[i].get();
        }
        return res;
    }

    /// Adds the rows in [row_begin, row_end) to the places returned by `get_place(row)` (nullptr to skip the row).
    /// The rows with the values seen for the first time in their place are collected and passed to the nested function together,
    /// because adding them one by one is slow for some nested functions (example: the conversion of `Variant` arguments).
    /// `places` with `place_offset`, if not nullptr, give the same places as `get_place` (they are changed during the call and restored).
    template <typename GetPlace>
    void addBatchToNested(
        size_t row_begin, size_t row_end, const IColumn ** columns, Arena * arena, ssize_t if_argument_pos, GetPlace && get_place,
        AggregateDataPtr * places = nullptr, size_t place_offset = 0) const
    {
        const UInt8 * flags = if_argument_pos >= 0 ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() : nullptr;
        PODArrayWithStackMemory<UInt64, 512> new_rows_data;
        PODArrayWithStackMemory<AggregateDataPtr, 512> new_places;
        const auto add_row = rowAdder(columns, arena);
        for (size_t row = row_begin; row < row_end; ++row)
        {
            if (flags && !flags[row])
                continue;

            AggregateDataPtr place = get_place(row);
            if (!place)
                continue;

            if (add_row(this->data(place), row))
            {
                new_rows_data.push_back(row);
                new_places.push_back(place);
            }
        }

        if (new_rows_data.empty())
            return;

        /// All rows are new, there is no need to copy them.
        if (new_rows_data.size() == row_end - row_begin)
        {
            if (places)
            {
                nested_func->addBatchWithNonNullPlaces(row_begin, row_end, places, place_offset + prefix_size, columns, arena);
                return;
            }
            if (row_begin == 0)
            {
                nested_func->addBatchWithNonNullPlaces(0, row_end, new_places.data(), prefix_size, columns, arena);
                return;
            }
        }

        /// A short range is not copied: it is passed as it is, with the places of the rows that are not new set to nullptr for the call.
        static constexpr size_t max_rows_to_hide = 64;
        if (places && row_end - row_begin <= max_rows_to_hide)
        {
            const size_t num_rows = row_end - row_begin;
            AggregateDataPtr saved_places[max_rows_to_hide];
            memcpy(saved_places, places + row_begin, num_rows * sizeof(AggregateDataPtr));
            SCOPE_EXIT(memcpy(places + row_begin, saved_places, num_rows * sizeof(AggregateDataPtr)));

            size_t next_new = 0;
            for (size_t row = row_begin; row < row_end; ++row)
            {
                if (next_new < new_rows_data.size() && new_rows_data[next_new] == row)
                    ++next_new;
                else
                    places[row] = nullptr;
            }

            nested_func->addBatch(row_begin, row_end, places, place_offset + prefix_size, columns, arena);
            return;
        }

        auto new_rows = ColumnUInt64::create();
        new_rows->getData().assign(new_rows_data.begin(), new_rows_data.end());
        auto new_columns = indexColumns(columns, *new_rows);
        nested_func->addBatchWithNonNullPlaces(0, new_rows_data.size(), new_places.data(), prefix_size, new_columns.second.data(), arena);
    }

    /// Adds the rows in [row_begin, row_end) to a single place, skipping the rows where `null_map` (if not nullptr) is set.
    /// The rows with the values seen for the first time are collected and passed to the nested function together,
    /// because adding them one by one is slow for some nested functions (example: the conversion of `Variant` arguments).
    /// While the new rows are contiguous, they are passed as a range without copying and without allocations:
    /// it is the common case of window functions, which add a few rows at a time.
    void addBatchSinglePlaceToNested(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns,
        const UInt8 * null_map, Arena * arena, ssize_t if_argument_pos) const
    {
        auto & data = this->data(place);
        const UInt8 * flags = if_argument_pos >= 0 ? assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data() : nullptr;

        size_t run_begin = 0;
        size_t run_end = 0;
        ColumnUInt64::MutablePtr new_rows;
        const auto add_row = rowAdder(columns, arena);
        for (size_t row = row_begin; row < row_end; ++row)
        {
            if ((flags && !flags[row]) || (null_map && null_map[row]))
                continue;

            if (!add_row(data, row))
                continue;

            if (!new_rows)
            {
                if (run_begin == run_end)
                {
                    run_begin = row;
                    run_end = row + 1;
                    continue;
                }
                if (row == run_end)
                {
                    ++run_end;
                    continue;
                }

                new_rows = ColumnUInt64::create();
                auto & new_rows_data = new_rows->getData();
                for (size_t i = run_begin; i < run_end; ++i)
                    new_rows_data.push_back(i);
            }
            new_rows->getData().push_back(row);
        }

        if (!new_rows)
        {
            if (run_begin != run_end)
                addToNested(run_begin, run_end, place, columns, arena);
            return;
        }

        auto new_columns = indexColumns(columns, *new_rows);
        addToNested(0, new_rows->size(), place, new_columns.second.data(), arena);
    }

public:
    AggregateFunctionDistinct(
        AggregateFunctionPtr nested_func_, const DataTypes & arguments, const Array & params_, bool preserve_input_order_)
    : IAggregateFunctionHelper<AggregateFunctionDistinct>(arguments, params_, nested_func_->getResultType())
    , nested_func(nested_func_)
    , arguments_num(arguments.size())
    , preserve_input_order(preserve_input_order_)
    {
        size_t nested_size = nested_func->alignOfData();
        prefix_size = (sizeof(Data) + nested_size - 1) / nested_size * nested_size;
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        bool added = this->data(place).add(columns, arguments_num, row_num, arena);
        if (added)
            addToNested(row_num, row_num + 1, place, columns, arena);
    }

    void addBatchSinglePlace(
        size_t row_begin, size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        addBatchSinglePlaceToNested(row_begin, row_end, place, columns, nullptr, arena, if_argument_pos);
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin, size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        addBatchSinglePlaceToNested(row_begin, row_end, place, columns, null_map, arena, if_argument_pos);
    }

    void addBatch(
        size_t row_begin, size_t row_end,
        AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        addBatchToNested(row_begin, row_end, columns, arena, if_argument_pos,
            [&](size_t row) { return places[row] ? places[row] + place_offset : nullptr; }, places, place_offset);
    }

    void addBatchWithNonNullPlaces(
        size_t row_begin, size_t row_end,
        AggregateDataPtr * places, size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        addBatchToNested(
            row_begin, row_end, columns, arena, if_argument_pos, [&](size_t row) { return places[row] + place_offset; }, places, place_offset);
    }

    /// The states of the rows are found in the lookup table inside the loop of `addBatchToNested`,
    /// which is faster than to find them with a separate pass, and this class has only a few instantiations.
    [[nodiscard]] bool hasAddBatchLookupTable8() const override { return true; }

    void addBatchLookupTable8(
        size_t row_begin, size_t row_end,
        AggregateDataPtr * map, size_t place_offset,
        std::function<void(AggregateDataPtr &)> init,
        const UInt8 * key,
        const IColumn ** columns,
        Arena * arena) const override
    {
        addBatchToNested(row_begin, row_end, columns, arena, -1, [&](size_t row)
        {
            AggregateDataPtr & place = map[key[row]];
            if (unlikely(!place))
                init(place);
            return place + place_offset;
        });
    }


    /// Keep sparse rows in input order for order-dependent aggregates wrapped in DISTINCT.
    void addBatchSparseSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena) const override
    {
        if (!preserve_input_order)
        {
            IAggregateFunctionHelper<AggregateFunctionDistinct<Data>>::addBatchSparseSinglePlace(
                row_begin, row_end, place, columns, arena);
            return;
        }

        const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
        const auto * values = &column_sparse.getValuesColumn();
        auto offset_it = column_sparse.getIterator(row_begin);

        for (size_t row = row_begin; row < row_end; ++row, ++offset_it)
            add(place, &values, offset_it.getValueIndex(), arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        auto argument_columns = prepareArgumentColumns();
        this->data(place).merge(this->data(rhs), argument_columns, arena);
        addToNested(place, argument_columns, arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        this->data(place).deserialize(buf, arena);
        /// Ordered Distinct states serialize only their unique keys. Rebuild the
        /// nested product in the same order when loading a persisted state.
        if constexpr (requires(const Data & data, MutableColumns & columns) { data.insertOrderedValues(columns); })
        {
            auto argument_columns = prepareArgumentColumns();
            this->data(place).insertOrderedValues(argument_columns);
            addToNested(place, argument_columns, arena);
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        nested_func->insertResultInto(getNestedPlace(place), to, arena);
    }

    void insertMergeResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        nested_func->insertMergeResultInto(getNestedPlace(place), to, arena);
    }

    void rollbackInsertResult(ConstAggregateDataPtr __restrict place, IColumn & to) const noexcept override
    {
        nested_func->rollbackInsertResult(getNestedPlace(place), to);
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return prefix_size + nested_func->sizeOfData();
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return std::max(alignof(Data), nested_func->alignOfData());
    }

    void create(AggregateDataPtr __restrict place) const override
    {
        new (place) Data;
        try
        {
            nested_func->create(getNestedPlace(place));
        }
        catch (...)
        {
            this->data(place).~Data();
            throw;
        }
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        this->data(place).~Data();
        nested_func->destroy(getNestedPlace(place));
    }

    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return std::is_trivially_destructible_v<Data> && nested_func->hasTrivialDestructor();
    }

    void destroyUpToState(AggregateDataPtr __restrict place) const noexcept override
    {
        this->data(place).~Data();
        nested_func->destroyUpToState(getNestedPlace(place));
    }

    [[nodiscard]] String getName() const override
    {
        return nested_func->getName() + "Distinct";
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override
    {
        return true;
    }

    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
    }

    [[nodiscard]] bool isState() const override
    {
        return nested_func->isState();
    }

    [[nodiscard]] bool isVersioned() const override
    {
        return nested_func->isVersioned();
    }

    [[nodiscard]] size_t getVersionFromRevision(size_t revision) const override
    {
        return nested_func->getVersionFromRevision(revision);
    }

    [[nodiscard]] size_t getDefaultVersion() const override
    {
        return nested_func->getDefaultVersion();
    }

    [[nodiscard]] DataTypePtr getStateType() const override
    {
        return this->getStateTypeWithVersionOf(*nested_func);
    }

    [[nodiscard]] AggregateFunctionPtr getNestedFunction() const override { return nested_func; }

    [[nodiscard]] AggregateFunctionPtr getOwnNullAdapter(
        const AggregateFunctionPtr & nested_function,
        const DataTypes & arguments,
        const Array & params,
        const AggregateFunctionProperties & /*properties*/) const override
    {
        /// After `Nullable(Tuple)` was introduced, Tuple's `canBeInsideNullable` now returns true,
        /// which changed the default null adapter for Tuple-returning functions:
        ///   - single-arg: from `<false, false>` to `<true, true>` (flag byte added to serialization).
        ///   - multi-arg: from `<false, true>` to `<true, true>` (flag byte was already present).
        /// Only single-arg functions are affected because the multi-arg (variadic) Null combinator
        /// always serialized the flag byte unconditionally, so its serialization format did not change.
        /// Currently, the only single-arg Tuple-returning aggregate function is `sumCount`.
        /// We hardcode the check for `sumCount` rather than matching all single-arg Tuple-returning
        /// functions, so that future functions with the same shape get the correct new behavior
        /// (`<true, true>`) by default and are not silently forced into the legacy adapter.
        if (nested_func->getName() == "sumCount")
            return std::make_shared<AggregateFunctionNullUnary<false, false>>(nested_function, arguments, params);
        return nullptr;
    }
};

}
