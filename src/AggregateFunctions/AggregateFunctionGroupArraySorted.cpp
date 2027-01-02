#include <AggregateFunctions/IAggregateFunction.h>
#include <Formats/FormatSettings.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/SingleValueData.h>

#include <base/sort.h>
#include <algorithm>
#include <type_traits>
#include <utility>

#include <Common/ArenaAllocator.h>
#include <Common/Exception.h>
#include <Common/NaNUtils.h>
#include <Common/RadixSort.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <Interpreters/convertFieldToType.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>

#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

enum class GroupArraySortedStrategy : uint8_t
{
    heap,
    sort
};


constexpr size_t group_array_sorted_sort_strategy_max_elements_threshold = 1000000;

template <typename T, GroupArraySortedStrategy strategy>
struct GroupArraySortedData
{
    static constexpr bool is_value_generic_field = std::is_same_v<T, Field>;

    using Allocator = MixedAlignedArenaAllocator<alignof(T), 4096>;
    using Array = typename std::conditional_t<is_value_generic_field, VectorWithMemoryTracking<T>, PODArray<T, 32, Allocator>>;

    static constexpr size_t partial_sort_max_elements_factor = 2;

    /// The sort strategy trims the values only when there are `max_elements * partial_sort_max_elements_factor` of them.
    static size_t maxStateSize(size_t max_elements)
    {
        if constexpr (strategy == GroupArraySortedStrategy::heap)
            return max_elements;
        else
            return max_elements * partial_sort_max_elements_factor - 1;
    }

    Array values;

    static bool compare(const T & lhs, const T & rhs)
    {
        if constexpr (is_value_generic_field)
        {
            return lhs < rhs;
        }
        else
        {
            return CompareHelper<T>::less(lhs, rhs, 1);
        }
    }

    struct Comparator
    {
        bool operator()(const T & lhs, const T & rhs)
        {
            return compare(lhs, rhs);
        }
    };

    ALWAYS_INLINE void heapReplaceTop()
    {
        size_t size = values.size();
        if (size < 2)
            return;

        size_t child_index = 1;

        if (values.size() > 2 && compare(values[1], values[2]))
            ++child_index;

        /// Check if we are in order
        if (compare(values[child_index], values[0]))
            return;

        size_t current_index = 0;
        auto current = values[current_index];

        do
        {
            /// We are not in heap-order, swap the parent with it's largest child.
            values[current_index] = values[child_index];
            current_index = child_index;

            // Recompute the child based off of the updated parent
            child_index = 2 * child_index + 1;

            if (child_index >= size)
                break;

            if ((child_index + 1) < size && compare(values[child_index], values[child_index + 1]))
            {
                /// Right child exists and is greater than left child.
                ++child_index;
            }

            /// Check if we are in order.
        } while (!compare(values[child_index], current));

        values[current_index] = current;
    }

    ALWAYS_INLINE void sortAndLimit(size_t max_elements, Arena * arena)
    {
        if constexpr (is_value_generic_field)
        {
            ::sort(values.begin(), values.end(), Comparator());
        }
        else
        {
            bool try_sort = trySort(values.begin(), values.end(), Comparator());
            if (!try_sort)
            {
                auto * sort_end = values.end();
                /// RadixSort puts NaNs with the sign bit set first, so move all NaNs to the end and sort the rest.
                if constexpr (is_floating_point<T>)
                    sort_end = std::partition(values.begin(), values.end(), [](T value) { return !isNaN(value); });
                RadixSort<RadixSortNumTraits<T>>::executeLSD(values.data(), static_cast<size_t>(sort_end - values.begin()));
            }
        }

        if (values.size() > max_elements)
            resize(max_elements, arena);
    }

    ALWAYS_INLINE void partialSortAndLimitIfNeeded(size_t max_elements, Arena * arena)
    {
        if (values.size() < max_elements * partial_sort_max_elements_factor)
            return;

        ::nth_element(values.begin(), values.begin() + max_elements, values.end(), Comparator());
        resize(max_elements, arena);
    }

    ALWAYS_INLINE void resize(size_t n, Arena * arena)
    {
        if constexpr (is_value_generic_field)
            values.resize(n);
        else
            values.resize(n, arena);
    }

    ALWAYS_INLINE void push_back(T && element, Arena * arena)
    {
        if constexpr (is_value_generic_field)
            values.push_back(element);
        else
            values.push_back(element, arena);
    }

    ALWAYS_INLINE void addElement(T && element, size_t max_elements, Arena * arena)
    {
        if constexpr (strategy == GroupArraySortedStrategy::heap)
        {
            if (values.size() >= max_elements)
            {
                /// Element is greater or equal than current max element, it cannot be in k min elements
                if (!compare(element, values[0]))
                    return;

                values[0] = std::move(element);
                heapReplaceTop();
                return;
            }

            push_back(std::move(element), arena);
            std::push_heap(values.begin(), values.end(), Comparator());
        }
        else
        {
            push_back(std::move(element), arena);
            partialSortAndLimitIfNeeded(max_elements, arena);
        }
    }

    ALWAYS_INLINE void insertResultInto(IColumn & to, size_t max_elements, Arena * arena)
    {
        auto & result_array = assert_cast<ColumnArray &>(to);
        auto & result_array_offsets = result_array.getOffsets();

        sortAndLimit(max_elements, arena);

        result_array_offsets.push_back(result_array_offsets.back() + values.size());

        if (values.empty())
            return;

        if constexpr (is_value_generic_field)
        {
            auto & result_array_data = result_array.getData();
            for (auto & value : values)
                result_array_data.insert(value);
        }
        else
        {
            auto & result_array_data = assert_cast<ColumnVector<T> &>(result_array.getData()).getData();

            size_t result_array_data_insert_begin = result_array_data.size();
            result_array_data.resize(result_array_data_insert_begin + values.size());

            for (size_t i = 0; i < values.size(); ++i)
                result_array_data[result_array_data_insert_begin + i] = values[i];
        }
    }
};

template <typename T>
using GroupArraySortedDataHeap = GroupArraySortedData<T, GroupArraySortedStrategy::heap>;

template <typename T>
using GroupArraySortedDataSort = GroupArraySortedData<T, GroupArraySortedStrategy::sort>;

constexpr UInt64 aggregate_function_group_array_sorted_max_element_size = 0xFFFFFF;

template <typename Data, typename T>
class GroupArraySorted final
    : public IAggregateFunctionDataHelper<Data, GroupArraySorted<Data, T>>
{
public:
    explicit GroupArraySorted(
        const DataTypePtr & data_type_, const Array & parameters_, UInt64 max_elements_)
        : IAggregateFunctionDataHelper<Data, GroupArraySorted<Data, T>>(
            {data_type_}, parameters_, make_intrusive<DataTypeArray>(data_type_))
        , max_elements(max_elements_)
        , serialization(data_type_->getDefaultSerialization())
    {
        if (max_elements > aggregate_function_group_array_sorted_max_element_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Too large limit parameter for groupArraySorted aggregate function, it should not exceed {}",
                aggregate_function_group_array_sorted_max_element_size);
    }

    [[nodiscard]] String getName() const override { return "groupArraySorted"; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if constexpr (std::is_same_v<T, Field>)
        {
            auto row_value = (*columns[0])[row_num];
            this->data(place).addElement(std::move(row_value), max_elements, arena);
        }
        else
        {
            auto row_value = assert_cast<const ColumnVector<T> &>(*columns[0]).getData()[row_num];
            this->data(place).addElement(std::move(row_value), max_elements, arena);
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * arena) const override
    {
        auto & rhs_values = this->data(rhs).values;
        for (auto rhs_element : rhs_values)
            this->data(place).addElement(std::move(rhs_element), max_elements, arena);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        auto & values = this->data(place).values;
        size_t size = values.size();
        writeVarUInt(size, buf);

        if constexpr (std::is_same_v<T, Field>)
        {
            for (const Field & element : values)
            {
                if (element.isNull())
                {
                    writeBinary(false, buf);
                }
                else
                {
                    writeBinary(true, buf);
                    serialization->serializeBinary(element, buf, getDefaultFormatSettings());
                }
            }
        }
        else
        {
            if constexpr (std::endian::native == std::endian::little)
            {
                buf.write(reinterpret_cast<const char *>(values.data()), size * sizeof(values[0]));
            }
            else
            {
                for (const auto & element : values)
                    writeBinaryLittleEndian(element, buf);
            }
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * arena) const override
    {
        size_t size = 0;
        readVarUInt(size, buf);

        const size_t max_size = Data::maxStateSize(max_elements);
        if (unlikely(size > max_size))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size {}, it should not exceed {}", size, max_size);

        auto & values = this->data(place).values;

        if constexpr (Data::is_value_generic_field)
        {
            values.resize(size);
            for (Field & element : values)
            {
                bool has_value = false;
                readBinary(has_value, buf);
                if (has_value)
                    serialization->deserializeBinary(element, buf, getDefaultFormatSettings());
            }
        }
        else
        {
            values.resize_exact(size, arena);
            if constexpr (std::endian::native == std::endian::little)
            {
                buf.readStrict(reinterpret_cast<char *>(values.data()), size * sizeof(values[0]));
            }
            else
            {
                for (auto & element : values)
                    readBinaryLittleEndian(element, buf);
            }
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * arena) const override
    {
        this->data(place).insertResultInto(to, max_elements, arena);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return true; }

private:
    UInt64 max_elements;
    SerializationPtr serialization;
};

/// The values of a type that contains a `Variant`, a `Dynamic` or a `JSON` and can have a `UUID2` value are kept in a
/// column of that type, so they keep their types. A `Field` of the value would lose them: e.g. a `UUID2` value of a
/// `Dynamic` is extracted in the layout of `UUID`, and the comparison of the fields would follow the order of `UUID`.
/// The values are compared by their sort keys (see `getSortKey`), like the values kept in a `Field`.
struct GroupArraySortedColumnData
{
    MutableColumnPtr values;
    /// When `has_threshold`, `values` holds at least `max_elements` values that are not greater than `threshold_key`,
    /// so a value that is not less than it cannot be in the result.
    Field threshold_key;
    bool has_threshold = false;
};

class GroupArraySortedColumn final : public IAggregateFunctionDataHelper<GroupArraySortedColumnData, GroupArraySortedColumn>
{
public:
    GroupArraySortedColumn(const DataTypePtr & data_type_, const Array & parameters_, UInt64 max_elements_)
        : IAggregateFunctionDataHelper<GroupArraySortedColumnData, GroupArraySortedColumn>(
            {data_type_}, parameters_, make_intrusive<DataTypeArray>(data_type_))
        , max_elements(max_elements_)
        , data_type(data_type_)
        , serialization(data_type_->getDefaultSerialization())
    {
        if (max_elements > aggregate_function_group_array_sorted_max_element_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Too large limit parameter for groupArraySorted aggregate function, it should not exceed {}",
                aggregate_function_group_array_sorted_max_element_size);
    }

    String getName() const override { return "groupArraySorted"; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        auto & state = data(place);
        auto & values = getValues(place);
        if (state.has_threshold && !(getSortKey(*columns[0], row_num) < state.threshold_key))
            return;

        values->insertFrom(*columns[0], row_num);
        limitIfNeeded(state);
    }

    /// Inserting the values one by one into a column of a `Variant`, a `Dynamic` or a `JSON` is slow, and so is
    /// sorting the column every few rows. So the rows that can be in the result are selected with one comparison each,
    /// then inserted at once, and the column is limited once per batch.
    void addBatchSinglePlace( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** __restrict columns,
        Arena *,
        ssize_t if_argument_pos = -1) const override
    {
        if (row_begin >= row_end)
            return;

        const IColumn & column = *columns[0];
        auto & state = data(place);
        auto & values = getValues(place);

        const UInt8 * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        IColumn::Filter filter(column.size(), 0);
        size_t selected = 0;
        for (size_t row = row_begin; row < row_end; ++row)
        {
            if (flags && !flags[row])
                continue;
            if (state.has_threshold && !(getSortKey(column, row) < state.threshold_key))
                continue;
            filter[row] = 1;
            ++selected;
        }

        if (selected == 0)
            return;

        if (selected == column.size())
        {
            values->insertRangeFrom(column, 0, selected);
        }
        else
        {
            const ColumnPtr selected_values = column.filter(filter, selected);
            values->insertRangeFrom(*selected_values, 0, selected_values->size());
        }
        limitIfNeeded(state);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        const auto & rhs_values = data(rhs).values;
        if (!rhs_values || rhs_values->empty())
            return;

        auto & values = getValues(place);
        values->insertRangeFrom(*rhs_values, 0, rhs_values->size());
        limitIfNeeded(data(place));
    }

    /// The same format as for the values kept in a `Field`.
    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        const auto & values = data(place).values;
        IColumn::Permutation permutation;
        size_t size = getSortedPermutation(values, permutation);
        writeVarUInt(size, buf);

        for (size_t i = 0; i < size; ++i)
        {
            size_t row = permutation[i];
            if (values->isNullAt(row))
            {
                writeBinary(false, buf);
            }
            else
            {
                writeBinary(true, buf);
                serialization->serializeBinary(*values, row, buf, {});
            }
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        size_t size = 0;
        readVarUInt(size, buf);

        /// A state written by the `Field`-backed function of a version before `UUID2` can have more values than
        /// `max_elements`: with a large limit, its sort strategy keeps up to `2 * max_elements - 1` of them.
        const size_t max_size = max_elements > group_array_sorted_sort_strategy_max_elements_threshold
            ? GroupArraySortedData<Field, GroupArraySortedStrategy::sort>::maxStateSize(max_elements)
            : max_elements;
        if (unlikely(size > max_size))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size {}, it should not exceed {}", size, max_size);

        auto & values = getValues(place);
        for (size_t i = 0; i < size; ++i)
        {
            bool has_value = false;
            readBinary(has_value, buf);
            if (has_value)
                serialization->deserializeBinary(*values, buf, {});
            else
                values->insertDefault();
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & result_array = assert_cast<ColumnArray &>(to);
        auto & result_array_offsets = result_array.getOffsets();

        const auto & values = data(place).values;
        IColumn::Permutation permutation;
        size_t size = getSortedPermutation(values, permutation);

        auto & result_array_data = result_array.getData();
        for (size_t i = 0; i < size; ++i)
            result_array_data.insertFrom(*values, permutation[i]);
        result_array_offsets.push_back(result_array_offsets.back() + size);
    }

    bool allocatesMemoryInArena() const override { return false; }

private:
    static constexpr size_t min_values_to_limit = 128;

    UInt64 max_elements;
    DataTypePtr data_type;
    SerializationPtr serialization;

    MutableColumnPtr & getValues(AggregateDataPtr __restrict place) const
    {
        auto & values = data(place).values;
        if (!values)
            values = data_type->createColumn();
        return values;
    }

    /// Whether a value of the type can have a `UUID2` value, whose layout `ColumnDynamic::get` changes: a nested `Dynamic`
    /// or `JSON` can have it whatever the type says.
    static bool mayHaveUUID2(const IDataType & type)
    {
        return anyInTypeTree(type, [](const IDataType & t)
        {
            WhichDataType which(t);
            return which.isUUID2() || which.isDynamic() || which.isObject();
        });
    }

    /// The value of the row as a `Field` to compare the values with, the same as the `Field` of the value (so the values
    /// are ordered as before `UUID2` was introduced: e.g. the numbers of different types in a `Dynamic` by their values,
    /// `NULL` first and `NaN` last at every level of nesting), except that the `UUID2` values nested in a `Dynamic` or a
    /// `JSON` keep the layout of `UUID2`, which orders them by their canonical bytes. The types of the values are not
    /// needed outside of a `Dynamic`: only `ColumnDynamic::get` changes the layout of `UUID2` values. Inside a `Dynamic`,
    /// `type` is the type of the value (null when it is not known), and the leaves are converted to their types, as
    /// `ColumnDynamic::get` does, so e.g. a `Bool` stays a `Bool` instead of becoming a number.
    static Field getSortKey(const IColumn & column, size_t row, const IDataType * type = nullptr)
    {
        /// Object, Dynamic and Variant values nest into each other to a depth that comes from the data.
        checkStackSize();

        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(&column))
        {
            if (column_nullable->isNullAt(row))
                return Null();
            const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type);
            return getSortKey(column_nullable->getNestedColumn(), row, nullable_type ? nullable_type->getNestedType().get() : nullptr);
        }

        if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
        {
            if (column_low_cardinality->isNullAt(row))
                return Null();
            const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(type);
            const DataTypePtr dictionary_type = low_cardinality_type ? removeNullable(low_cardinality_type->getDictionaryType()) : nullptr;
            /// The row is not `NULL`, so its value is in the not nullable column, which matches the type without `Nullable`.
            return getSortKey(
                *column_low_cardinality->getDictionary().getNestedNotNullableColumn(),
                column_low_cardinality->getIndexAt(row),
                dictionary_type.get());
        }

        if (const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column))
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type);
            if (tuple_type && tuple_type->getElements().size() != column_tuple->tupleSize())
                tuple_type = nullptr;
            Tuple result;
            result.reserve(column_tuple->tupleSize());
            for (size_t i = 0; i < column_tuple->tupleSize(); ++i)
                result.push_back(getSortKey(column_tuple->getColumn(i), row, tuple_type ? tuple_type->getElement(i).get() : nullptr));
            return result;
        }

        if (const auto * column_array = typeid_cast<const ColumnArray *>(&column))
        {
            const size_t begin = column_array->getOffset(row);
            const size_t end = begin + column_array->getSize(row);
            const auto * array_type = typeid_cast<const DataTypeArray *>(type);
            const IDataType * nested_type = array_type ? array_type->getNestedType().get() : nullptr;
            Array result;
            result.reserve(end - begin);
            for (size_t i = begin; i < end; ++i)
                result.push_back(getSortKey(column_array->getData(), i, nested_type));
            return result;
        }

        if (const auto * column_map = typeid_cast<const ColumnMap *>(&column))
        {
            const auto * map_type = typeid_cast<const DataTypeMap *>(type);
            const auto entries = getSortKey(column_map->getNestedColumn(), row, map_type ? map_type->getNestedType().get() : nullptr);
            Map result;
            for (const auto & entry : entries.safeGet<Array>())
                result.push_back(entry);
            return result;
        }

        if (const auto * column_variant = typeid_cast<const ColumnVariant *>(&column))
        {
            const auto discriminator = column_variant->globalDiscriminatorAt(row);
            if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                return Null();
            /// The leaves of a `Variant` are not converted to the type of the alternative: `convertFieldToType` returns
            /// a value that a `Variant` accepts as is, so the `Field` of a `Dynamic` value has them as they are in their
            /// columns (e.g. a `Bool` alternative is a number), and a `UUID2` value in its column has its own layout.
            return getSortKey(column_variant->getVariantByGlobalDiscriminator(discriminator), column_variant->offsetAt(row));
        }

        if (const auto * column_dynamic = typeid_cast<const ColumnDynamic *>(&column))
        {
            const auto & variant_column = column_dynamic->getVariantColumn();
            const auto discriminator = variant_column.globalDiscriminatorAt(row);
            if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                return Null();

            if (discriminator != column_dynamic->getSharedVariantDiscriminator())
            {
                const auto value_type = column_dynamic->getTypeAt(row);
                if (!mayHaveUUID2(*value_type))
                    return column[row];
                return getSortKey(variant_column.getVariantByGlobalDiscriminator(discriminator), variant_column.offsetAt(row), value_type.get());
            }

            /// The value in the shared variant is serialized together with its type.
            ReadBufferFromMemory buf(column_dynamic->getSharedVariant().getDataAt(variant_column.offsetAt(row)));
            const auto value_type = decodeDataType(buf);
            if (!mayHaveUUID2(*value_type))
                return column[row];
            auto value = value_type->createColumn();
            value_type->getDefaultSerialization()->deserializeBinary(*value, buf, getDefaultFormatSettings());
            return getSortKey(*value, 0, value_type.get());
        }

        if (const auto * column_object = typeid_cast<const ColumnObject *>(&column))
        {
            /// The same paths as in `ColumnObject::operator[]`. The values of the typed paths are not converted to their
            /// types, because the `Field` of a `JSON` value has them as they are in their columns (e.g. a `Bool` is a
            /// number, see `convertFieldToType` of an `Object`), and a `UUID2` value in its column has its own layout.
            Object result;
            for (const auto & [path, path_column] : column_object->getTypedPaths())
                result[path] = getSortKey(*path_column, row);
            for (const auto & [path, path_column] : column_object->getDynamicPathsPtrs())
            {
                if (!path_column->isNullAt(row))
                    result[path] = getSortKey(*path_column, row);
            }

            const auto & shared_data_offsets = column_object->getSharedDataOffsets();
            const auto [shared_paths, shared_values] = column_object->getSharedDataPathsAndValues();
            const size_t begin = shared_data_offsets[static_cast<ssize_t>(row) - 1];
            const size_t end = shared_data_offsets[row];
            const auto dynamic_serialization = DataTypeDynamic().getDefaultSerialization();
            for (size_t i = begin; i < end; ++i)
            {
                ReadBufferFromMemory buf(shared_values->getDataAt(i));
                auto value = ColumnDynamic::create();
                dynamic_serialization->deserializeBinary(*value, buf, getDefaultFormatSettings());
                result[String{shared_paths->getDataAt(i)}] = getSortKey(*value, 0);
            }
            return result;
        }

        Field result = column[row];
        /// As in `getColumnFieldInUUIDLayout`, except that `UUID2` values keep their layout.
        if (type && !result.isNull() && !WhichDataType(*type).isUUID2())
            result = convertFieldToType(result, *type);
        return result;
    }

    /// Returns the number of the first values in ascending order, which are the first in `permutation`.
    /// If `threshold_key` is not null, it is set to the key of the last of these values.
    size_t getSortedPermutation(const MutableColumnPtr & values, IColumn::Permutation & permutation, Field * threshold_key = nullptr) const
    {
        if (!values || values->empty())
            return 0;

        const size_t size = std::min<size_t>(values->size(), max_elements);
        permutation.resize(values->size());
        for (size_t i = 0; i < permutation.size(); ++i)
            permutation[i] = i;

        /// The keys are extracted once, because the extraction is much slower than the comparison.
        VectorWithMemoryTracking<Field> keys;
        keys.reserve(values->size());
        for (size_t i = 0; i < values->size(); ++i)
            keys.push_back(getSortKey(*values, i));

        const auto less = [&](size_t lhs, size_t rhs) { return keys[lhs] < keys[rhs]; };
        ::partial_sort(permutation.begin(), permutation.begin() + size, permutation.end(), less);
        permutation.resize(size);
        if (threshold_key)
            *threshold_key = std::move(keys[permutation.back()]);
        return size;
    }

    /// Keeps only the first `max_elements` values when there are twice as many of them, but not less than
    /// `min_values_to_limit`: rebuilding the column for every few rows would be slow with a small limit.
    void limitIfNeeded(GroupArraySortedColumnData & state) const
    {
        auto & values = state.values;
        if (values->size() < std::max<size_t>(max_elements * 2, min_values_to_limit))
            return;

        IColumn::Permutation permutation;
        size_t size = getSortedPermutation(values, permutation, &state.threshold_key);
        values = IColumn::mutate(values->permute(permutation, size));

        /// There are `max_elements` values now, and none of them is greater than `threshold_key`.
        state.has_threshold = true;
    }
};

template <typename T>
using GroupArraySortedHeap = GroupArraySorted<GroupArraySortedDataHeap<T>, T>;

template <typename T>
using GroupArraySortedSort = GroupArraySorted<GroupArraySortedDataSort<T>, T>;

template <template <typename> class AggregateFunctionTemplate, typename ... TArgs>
AggregateFunctionPtr createWithNumericOrTimeType(const IDataType & argument_type, TArgs && ... args)
{
    WhichDataType which(argument_type);

    if (which.idx == TypeIndex::Date) return std::make_shared<AggregateFunctionTemplate<UInt16>>(std::forward<TArgs>(args)...);
    if (which.idx == TypeIndex::DateTime) return std::make_shared<AggregateFunctionTemplate<UInt32>>(std::forward<TArgs>(args)...);
    if (which.idx == TypeIndex::IPv4) return std::make_shared<AggregateFunctionTemplate<IPv4>>(std::forward<TArgs>(args)...);

    return AggregateFunctionPtr(createWithNumericType<AggregateFunctionTemplate, TArgs...>(argument_type, std::forward<TArgs>(args)...));
}

template <template <typename> class AggregateFunctionTemplate, typename ... TArgs>
inline AggregateFunctionPtr createAggregateFunctionGroupArraySortedImpl(const DataTypePtr & argument_type, const Array & parameters, TArgs ... args)
{
    if (auto res = createWithNumericOrTimeType<AggregateFunctionTemplate>(*argument_type, argument_type, parameters, args...))
        return AggregateFunctionPtr(res);

    return std::make_shared<AggregateFunctionTemplate<Field>>(argument_type, parameters, args...);
}

AggregateFunctionPtr createAggregateFunctionGroupArray(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertUnary(name, argument_types);

    UInt64 max_elems = std::numeric_limits<UInt64>::max();

    if (parameters.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should have limit argument", name);
    }
    if (parameters.size() == 1)
    {
        auto type = parameters[0].getType();
        if (type != Field::Types::Int64 && type != Field::Types::UInt64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should be positive number", name);

        if ((type == Field::Types::Int64 && parameters[0].safeGet<Int64>() <= 0)
            || (type == Field::Types::UInt64 && parameters[0].safeGet<UInt64>() == 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Parameter for aggregate function {} should be positive number", name);

        max_elems = parameters[0].safeGet<UInt64>();
    }
    else
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} does not support this number of arguments", name);

    /// Only the types that can have a `UUID2` value need the slower column-backed state: a `Field` of a `Variant`
    /// without `UUID2` compares as before, but a `Dynamic` or a `JSON` can hold a `UUID2` value of any row.
    const auto can_have_uuid2_value = [](const IDataType & type)
    {
        WhichDataType which(type);
        return which.isUUID2() || which.isDynamic() || which.isObject();
    };
    if (!canUseFieldForValueData(argument_types[0]) && anyInTypeTree(*argument_types[0], can_have_uuid2_value))
        return std::make_shared<GroupArraySortedColumn>(argument_types[0], parameters, max_elems);

    /// The values of a type without a specialization are kept in a `Field`.
    assertTypeCanBeKeptInField(name, *argument_types[0]);

    if (max_elems > group_array_sorted_sort_strategy_max_elements_threshold)
        return createAggregateFunctionGroupArraySortedImpl<GroupArraySortedSort>(argument_types[0], parameters, max_elems);

    return createAggregateFunctionGroupArraySortedImpl<GroupArraySortedHeap>(argument_types[0], parameters, max_elems);
}

}

void registerAggregateFunctionGroupArraySorted(AggregateFunctionFactory & factory);
void registerAggregateFunctionGroupArraySorted(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Returns an array with the first N items in ascending order.
    )";
    FunctionDocumentation::Syntax syntax = R"(
groupArraySorted(N)(column)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"column", "Column for which to group into an array.", {"Any"}}
    };
    FunctionDocumentation::Parameters parameters = {
        {"N", "The number of elements to return.", {"UInt64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns an array with the first N items in ascending order.", {"Array"}};
    FunctionDocumentation::Examples examples = {
    {
        "Getting first 10 numbers",
        R"(
SELECT groupArraySorted(10)(number) FROM numbers(100);
        )",
        R"(
┌─groupArraySorted(10)(number)─┐
│ [0,1,2,3,4,5,6,7,8,9]        │
└──────────────────────────────┘
        )"
    },
    {
        "String sorting example",
        R"(
SELECT groupArraySorted(5)(str) FROM (SELECT toString(number) AS str FROM numbers(5));
        )",
        R"(
┌─groupArraySorted(5)(str)─┐
│ ['0','1','2','3','4']    │
└──────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {24, 2};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    AggregateFunctionProperties properties = { .returns_default_when_only_null = false, .is_order_dependent = false };

    factory.registerFunction("groupArraySorted", { createAggregateFunctionGroupArray, documentation, properties });
}

}
