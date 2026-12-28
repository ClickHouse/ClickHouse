#pragma once
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/Context_fwd.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/ColumnsHashing.h>

#include <algorithm>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

class FunctionArrayEnumerateUniq;
class FunctionArrayEnumerateDense;

template <typename Derived>
class FunctionArrayEnumerateExtended : public IFunction
{
public:
    static FunctionPtr create(ContextPtr) { return std::make_shared<Derived>(); }

    [[nodiscard]] String getName() const override { return Derived::name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Declarative signature — accepts one or more arrays of any element
    /// type and returns an array of `UInt32` enumeration ranks.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Array, ...) -> Array(UInt32)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION,
                "Number of arguments for function {} doesn't match: passed {}, should be at least 1.",
                getName(), arguments.size());

        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const DataTypeArray * array_type = checkAndGetDataType<DataTypeArray>(arguments[i].get());
            if (!array_type)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                                "All arguments for function {} must be arrays but argument {} has type {}.",
                                getName(), i + 1, arguments[i]->getName());
        }

        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt32>());
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override;

private:
    /// Initially allocate a piece of memory for 64 elements. NOTE: This is just a guess.
    static constexpr size_t INITIAL_SIZE_DEGREE = 6;

    template <typename T>
    struct MethodOneNumber
    {
        using Set = ClearableHashMapWithStackMemory<T, UInt32, DefaultHash<T>,
            INITIAL_SIZE_DEGREE>;

        using Method = ColumnsHashing::HashMethodOneNumber<typename Set::value_type, UInt32, T, false>;
    };

    struct MethodString
    {
        using Set = ClearableHashMapWithStackMemory<std::string_view, UInt32, StringViewHash,
            INITIAL_SIZE_DEGREE>;

        using Method = ColumnsHashing::HashMethodString<typename Set::value_type, UInt32, false, false>;
    };

    struct MethodFixedString
    {
        using Set = ClearableHashMapWithStackMemory<std::string_view, UInt32, StringViewHash,
            INITIAL_SIZE_DEGREE>;

        using Method = ColumnsHashing::HashMethodFixedString<typename Set::value_type, UInt32, false, false>;
    };

    struct MethodFixed
    {
        using Set = ClearableHashMapWithStackMemory<UInt128, UInt32, UInt128HashCRC32,
            INITIAL_SIZE_DEGREE>;

        using Method = ColumnsHashing::HashMethodKeysFixed<typename Set::value_type, UInt128, UInt32, false, false, false>;
    };

    struct MethodHashed
    {
        using Set = ClearableHashMapWithStackMemory<UInt128, UInt32, UInt128TrivialHash,
            INITIAL_SIZE_DEGREE>;

        using Method = ColumnsHashing::HashMethodHashed<typename Set::value_type, UInt32, false>;
    };

    template <typename Method>
    void executeMethod(ColumnArray::OffsetsView offsets, const ColumnRawPtrs & columns, const Sizes & key_sizes,
                       std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const;

    template <typename Method, bool has_null_map>
    void executeMethodImpl(ColumnArray::OffsetsView offsets, const ColumnRawPtrs & columns, const Sizes & key_sizes,
                           std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const;

    template <typename T>
    bool executeNumber(ColumnArray::OffsetsView offsets, const IColumn & data, std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const;
    bool executeString(ColumnArray::OffsetsView offsets, const IColumn & data, std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const;
    bool executeFixedString(ColumnArray::OffsetsView offsets, const IColumn & data, std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const;
    bool execute128bit(ColumnArray::OffsetsView offsets, const ColumnRawPtrs & columns, ColumnUInt32::Container & res_values) const;
    void executeHashed(
        ColumnArray::OffsetsView offsets,
        const ColumnRawPtrs & columns,
        std::optional<NullMapView> null_map,
        ColumnUInt32::Container & res_values) const;
};


template <typename Derived>
ColumnPtr FunctionArrayEnumerateExtended<Derived>::executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t /*input_rows_count*/) const
{
    std::optional<ColumnArray::OffsetsView> offsets;
    size_t num_arguments = arguments.size();
    ColumnRawPtrs data_columns(num_arguments);

    Columns array_holders;
    ColumnPtr offsets_column;
    for (size_t i = 0; i < num_arguments; ++i)
    {
        const ColumnPtr & array_ptr = arguments[i].column;
        const ColumnArray * array = checkAndGetColumn<ColumnArray>(array_ptr.get());
        if (!array)
        {
            const ColumnConst * const_array = checkAndGetColumnConst<ColumnArray>(
                arguments[i].column.get());
            if (!const_array)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of {}-th argument of function {}",
                    arguments[i].column->getName(), i + 1, getName());
            array_holders.emplace_back(const_array->convertToFullColumn());
            array = checkAndGetColumn<ColumnArray>(array_holders.back().get());
        }

        ColumnArray::OffsetsView offsets_i = array->getOffsets();
        if (i == 0)
        {
            offsets = offsets_i;
            offsets_column = array->getOffsetsPtr();
        }
        else if (offsets_i != *offsets)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "Lengths of all arrays passed to {} must be equal.",
                getName());

        const auto * array_data = &array->getData();
        data_columns[i] = array_data;
    }

    std::optional<NullMapView> null_map;

    for (size_t i = 0; i < num_arguments; ++i)
    {
        if (const auto * nullable_col = checkAndGetColumn<ColumnNullable>(data_columns[i]))
        {
            if (num_arguments == 1)
                data_columns[i] = &nullable_col->getNestedColumn();

            null_map = nullable_col->tryGetNullMapData();
            break;
        }
    }

    auto res_nested = ColumnUInt32::create();

    ColumnUInt32::Container & res_values = res_nested->getData();
    if (!offsets->empty())
        res_values.resize(offsets->back());

    if (num_arguments == 1)
    {
        if (!(executeNumber<UInt8>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<UInt16>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<UInt32>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<UInt64>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<Int8>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<Int16>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<Int32>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<Int64>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<Float32>(*offsets, *data_columns[0], null_map, res_values)
            || executeNumber<Float64>(*offsets, *data_columns[0], null_map, res_values)
            || executeString(*offsets, *data_columns[0], null_map, res_values)
            || executeFixedString(*offsets, *data_columns[0], null_map, res_values)))
            executeHashed(*offsets, data_columns, null_map, res_values);
    }
    else
    {
        if (!execute128bit(*offsets, data_columns, res_values))
            executeHashed(*offsets, data_columns, std::nullopt, res_values);
    }

    return ColumnArray::create(std::move(res_nested), offsets_column);
}

template <typename Derived>
template <typename Method, bool has_null_map>
void FunctionArrayEnumerateExtended<Derived>::executeMethodImpl(
        ColumnArray::OffsetsView offsets,
        const ColumnRawPtrs & columns,
        const Sizes & key_sizes,
        std::optional<NullMapView> null_map,
        ColumnUInt32::Container & res_values) const
{
    typename Method::Set indices;
    /// The state can prepare the keys of all the rows it is built for, so it is built for about one chunk of rows at a time.
    std::optional<ColumnsHashing::SubRangeState<typename Method::Method>> method;
    size_t method_end = 0;
    Arena pool; /// Won't use it;

    const std::function<void()> check_cancellation = makeCancellationCheck(getName());
    CancellationBudget budget(check_cancellation);
    size_t bytes_per_element = 0;
    for (const auto * column : columns)
        bytes_per_element += column->byteSize() / std::max<size_t>(1, column->size());
    const size_t units_per_element = 1 + bytes_per_element / CancellationBudget::bytes_per_unit;
    const size_t elements_per_chunk = (CancellationBudget::units_per_check + units_per_element - 1) / units_per_element;

    ColumnArray::Offset prev_off = 0;

    if constexpr (std::is_same_v<Derived, FunctionArrayEnumerateUniq>)
    {
        // Unique
        for (size_t off : offsets)
        {
            indices.clear();
            UInt32 null_count = 0;
            for (size_t chunk_begin = prev_off; chunk_begin < off;)
            {
                const size_t chunk_end = std::min<size_t>(off, chunk_begin + elements_per_chunk);
                if (chunk_end > method_end)
                {
                    method_end = chunk_begin + elements_per_chunk;
                    method.emplace(columns, key_sizes, nullptr, ColumnsHashing::RowRange{chunk_begin, method_end});
                }
                for (size_t j = chunk_begin; j < chunk_end; ++j)
                {
                    if constexpr (has_null_map)
                    {
                        if ((*null_map)[j])
                        {
                            ++null_count;
                            res_values[j] = null_count;
                            continue;
                        }
                    }

                    auto emplace_result = method->emplaceKey(indices, j, pool);
                    auto idx = emplace_result.getMapped() + 1;
                    emplace_result.setMapped(idx);

                    res_values[j] = idx;
                }
                budget.chargeUnits((chunk_end - chunk_begin) * units_per_element);
                chunk_begin = chunk_end;
            }
            prev_off = off;
        }
    }
    else
    {
        // Dense
        for (size_t off : offsets)
        {
            indices.clear();
            UInt32 rank = 0;
            [[maybe_unused]] UInt32 null_index = 0;
            for (size_t chunk_begin = prev_off; chunk_begin < off;)
            {
                const size_t chunk_end = std::min<size_t>(off, chunk_begin + elements_per_chunk);
                if (chunk_end > method_end)
                {
                    method_end = chunk_begin + elements_per_chunk;
                    method.emplace(columns, key_sizes, nullptr, ColumnsHashing::RowRange{chunk_begin, method_end});
                }
                for (size_t j = chunk_begin; j < chunk_end; ++j)
                {
                    if constexpr (has_null_map)
                    {
                        if ((*null_map)[j])
                        {
                            if (!null_index)
                            {
                                ++rank;
                                null_index = rank;
                            }

                            res_values[j] = null_index;
                            continue;
                        }
                    }

                    auto emplace_result = method->emplaceKey(indices, j, pool);
                    auto idx = emplace_result.getMapped();

                    if (!idx)
                    {
                        ++rank;
                        idx = rank;
                        emplace_result.setMapped(idx);
                    }

                    res_values[j] = idx;
                }
                budget.chargeUnits((chunk_end - chunk_begin) * units_per_element);
                chunk_begin = chunk_end;
            }
            prev_off = off;
        }
    }
}

template <typename Derived>
template <typename Method>
void FunctionArrayEnumerateExtended<Derived>::executeMethod(
    ColumnArray::OffsetsView offsets,
    const ColumnRawPtrs & columns,
    const Sizes & key_sizes,
    std::optional<NullMapView> null_map,
    ColumnUInt32::Container & res_values) const
{
    if (null_map)
        executeMethodImpl<Method, true>(offsets, columns, key_sizes, null_map, res_values);
    else
        executeMethodImpl<Method, false>(offsets, columns, key_sizes, null_map, res_values);

}

template <typename Derived>
template <typename T>
bool FunctionArrayEnumerateExtended<Derived>::executeNumber(
    ColumnArray::OffsetsView offsets, const IColumn & data, std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const
{
    const auto * nested = checkAndGetColumn<ColumnVector<T>>(&data);
    if (!nested)
        return false;

    executeMethod<MethodOneNumber<T>>(offsets, {nested}, {}, null_map, res_values);
    return true;
}

template <typename Derived>
bool FunctionArrayEnumerateExtended<Derived>::executeString(
    ColumnArray::OffsetsView offsets, const IColumn & data, std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const
{
    const auto * nested = checkAndGetColumn<ColumnString>(&data);
    if (nested)
        executeMethod<MethodString>(offsets, {nested}, {}, null_map, res_values);

    return nested;
}

template <typename Derived>
bool FunctionArrayEnumerateExtended<Derived>::executeFixedString(
        ColumnArray::OffsetsView offsets, const IColumn & data, std::optional<NullMapView> null_map, ColumnUInt32::Container & res_values) const
{
    const auto * nested = checkAndGetColumn<ColumnFixedString>(&data);
    if (nested)
        executeMethod<MethodFixedString>(offsets, {nested}, {}, null_map, res_values);

    return nested;
}

template <typename Derived>
bool FunctionArrayEnumerateExtended<Derived>::execute128bit(
    ColumnArray::OffsetsView offsets,
    const ColumnRawPtrs & columns,
    ColumnUInt32::Container & res_values) const
{
    size_t count = columns.size();
    size_t keys_bytes = 0;
    Sizes key_sizes(count);

    for (size_t j = 0; j < count; ++j)
    {
        if (!columns[j]->isFixedAndContiguous())
            return false;
        key_sizes[j] = columns[j]->sizeOfValueIfFixed();
        keys_bytes += key_sizes[j];
    }

    if (keys_bytes > 16)
        return false;

    executeMethod<MethodFixed>(offsets, columns, key_sizes, std::nullopt, res_values);
    return true;
}

template <typename Derived>
void FunctionArrayEnumerateExtended<Derived>::executeHashed(
    ColumnArray::OffsetsView offsets,
    const ColumnRawPtrs & columns,
    std::optional<NullMapView> null_map,
    ColumnUInt32::Container & res_values) const
{
    executeMethod<MethodHashed>(offsets, columns, {}, null_map, res_values);
}

}
