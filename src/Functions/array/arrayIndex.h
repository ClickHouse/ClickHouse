#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <optional>
#include <type_traits>

#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/LowCardinalityExecutionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Common/FieldAccurateComparison.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalComparison.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/memcmpSmall.h>
#include <Common/assert_cast.h>
#include <Columns/ColumnLowCardinality.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/castColumn.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnDynamic.h>
#include <DataTypes/DataTypeObject.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool type_json_skip_null_typed_paths;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

using NullMap = PaddedPODArray<UInt8>;

/// ConcreteActions -- what to do when the index was found.

struct HasAction
{
    using ResultType = UInt8;
    static constexpr const bool resume_execution = false;
    static constexpr bool is_boolean_valued = true;
    static constexpr void apply(ResultType & current, size_t) noexcept { current = 1; }
};

/// The index is returned starting from 1.
struct IndexOfAction
{
    using ResultType = UInt64;
    static constexpr const bool resume_execution = false;
    static constexpr void apply(ResultType & current, size_t j) noexcept { current = j + 1; }
};

struct IndexOfAssumeSorted : public IndexOfAction
{
};

struct CountEqualAction
{
    using ResultType = UInt64;
    static constexpr const bool resume_execution = true;
    static constexpr void apply(ResultType & current, size_t) noexcept { ++current; }
};

/// How to perform the search depending on the arguments data types.
namespace Impl
{
template <typename T>
concept ArrayIndexNumeric = std::is_integral_v<T> || std::is_floating_point_v<T>;

/// Constant, exactly representable needles in non-nullable numeric arrays.
template <typename ConcreteAction, ArrayIndexNumeric T>
    requires (std::is_same_v<ConcreteAction, HasAction> || std::is_same_v<ConcreteAction, IndexOfAction>)
struct NumericArrayIndex
{
private:
    using ResultType = typename ConcreteAction::ResultType;

    static ALWAYS_INLINE ResultType findScalar(const T * data, size_t size, T value, size_t offset = 0)
    {
        ResultType result = 0;
        for (size_t i = 0; i < size; ++i)
        {
            if (data[i] == value)
            {
                ConcreteAction::apply(result, offset + i);
                break;
            }
        }
        return result;
    }

    static ALWAYS_INLINE ResultType findInBlocks(const T * data, size_t size, T value, size_t offset)
    {
        constexpr size_t elements_per_block = 64 / sizeof(T);
        if (size < elements_per_block)
            return findScalar(data, size, value, offset);

        if constexpr (sizeof(T) == 1 && std::is_integral_v<T>)
        {
            const auto * found = static_cast<const T *>(std::memchr(data, static_cast<unsigned char>(value), size));
            ResultType result = 0;
            if (found)
                ConcreteAction::apply(result, offset + static_cast<size_t>(found - data));
            return result;
        }

        size_t i = 0;
        for (; size - i >= elements_per_block; i += elements_per_block)
        {
            unsigned found = 0;
            for (size_t j = 0; j < elements_per_block; ++j)
                found |= static_cast<unsigned>(data[i + j] == value);

            if (found)
            {
#if defined(__x86_64__)
                /// On x86 the rescan of a whole block becomes branchless code that reuses the comparisons above.
                if constexpr (std::is_same_v<ConcreteAction, HasAction>)
                    return 1;
                else
                    return findScalar(data + i, elements_per_block, value, offset + i);
#else
                /// Elsewhere it keeps the comparisons above from being vectorized for 4- and 8-byte elements
                /// (checked on ARM), so only `break` here and rescan after the loop.
                break;
#endif
            }
        }

        if constexpr (std::is_same_v<ConcreteAction, HasAction>)
            if (size - i >= elements_per_block)
                return 1;

        /// The first match, if any, is in the block at `i` or, if no block matched, in the tail.
        return findScalar(data + i, std::min(size - i, elements_per_block), value, offset + i);
    }

    static ALWAYS_INLINE ResultType find(const T * data, size_t size, T value)
    {
        /// Keep early matches cheap before the branchless block scan.
        constexpr size_t scalar_prefix_size = 8;
        const size_t prefix_size = std::min(size, scalar_prefix_size);

        const auto result = findScalar(data, prefix_size, value);
        if (result || prefix_size == size)
            return result;

        return findInBlocks(data + prefix_size, size - prefix_size, value, prefix_size);
    }

public:
    /// It is called once for a block, from the code for every pair of types of the array and of the needle, so there is
    /// nothing to gain from inlining it. Yet the search in 1-byte elements is small enough for the compiler to inline:
    /// `executeIntegral` of `has` then gets 17 copies of it (10 KiB of code), and `has(materialize(range(10)), 5)` takes
    /// 7% more CPU cycles on x86-64 in such a copy than in the function of its own, with the same instructions per row.
    static NO_INLINE void vector(
        PaddedSpan<const T> data,
        ColumnArray::OffsetsView offsets,
        T value,
        PaddedPODArray<ResultType> & result)
    {
        const size_t size = offsets.size();
        result.resize(size);

        const T * __restrict raw_data = data.data();
        const ColumnArray::Offset * __restrict raw_offsets = offsets.data();
        ResultType * __restrict raw_result = result.data();

        ColumnArray::Offset current_offset = 0;
        for (size_t i = 0; i < size; ++i)
        {
            const ColumnArray::Offset next_offset = raw_offsets[i];
            raw_result[i] = find(raw_data + current_offset, next_offset - current_offset, value);
            current_offset = next_offset;
        }
    }
};

template <
    typename ConcreteAction,
    bool RightArgIsConstant = false,
    typename IntegralInitial = UInt64,
    typename IntegralResult = UInt64>
struct Main
{
private:
    using Initial = IntegralInitial;
    using Result = IntegralResult;

    using ResultType = typename ConcreteAction::ResultType;
    using ResultArr = PaddedPODArray<ResultType>;

    using ArrOffset = ColumnArray::Offset;

    static bool compare(const Initial & left, PaddedSpan<const Result> right, size_t, size_t i)
    {
        return accurate::equalsOp(left, right[i]);
    }

    static bool compare(PaddedSpan<const Initial> left, const Result & right, size_t i, size_t)
    {
        return accurate::equalsOp(left[i], right);
    }

    static bool compare(
            PaddedSpan<const Initial> left, PaddedSpan<const Result> right, size_t i, size_t j)
    {
        return accurate::equalsOp(left[i], right[j]);
    }

    /// LowCardinality
    static bool compare(const IColumn & left, const Result & right, size_t i, size_t)
    {
        return left.getUInt(i) == right;
    }

    /// Generic
    static bool compare(const IColumn & left, const IColumn & right, size_t i, size_t j)
    {
        return 0 == left.compareAt(i, RightArgIsConstant ? 0 : j, right, 1);
    }

    static bool compare(const Array & arr, const Field& rhs, size_t pos, size_t)
    {
        return accurateEquals(arr[pos], rhs);
    }

    static bool lessOrEqual(PaddedSpan<const Initial> left, const Result & right, size_t i, size_t)
    {
        return accurate::greaterOrEqualsOp(left[i], right);
    }

    static bool lessOrEqual(const IColumn & left, const Result & right, size_t i, size_t) { return left[i] >= right; }

    static bool lessOrEqual(const Array & arr, const Field & rhs, size_t pos, size_t)
    {
        return accurateLessOrEqual(rhs, arr[pos]);
    }

public:
    /** Assuming that the array is sorted, use a binary search */
    template <typename Data, typename Target>
    static constexpr ResultType lowerBound(const Data & data, const Target & target, size_t array_size, ArrOffset current_offset)
    {
        ResultType current = 0;
        size_t low = 0;
        size_t high = array_size;
        while (high - low > 0)
        {
            auto middle = low + ((high - low) >> 1);
            auto compare_result = lessOrEqual(data, target, current_offset + middle, 0);
            /// avoid conditional branching
            high = compare_result ? middle : high;
            low = compare_result ? low : middle + 1;
        }
        if (low < array_size && compare(data, target, current_offset + low, 0))
        {
            ConcreteAction::apply(current, low);
        }
        return current;
    }

    template <size_t Case, typename Data, typename Target>
    static constexpr ResultType linearSearch(
        const Data & data,
        const Target & target,
        size_t array_size,
        const UInt8 * null_map_data,
        const UInt8 * null_map_item,
        size_t row_index,
        ArrOffset current_offset)
    {
        ResultType current = 0;
        for (size_t j = 0; j < array_size; ++j)
        {
            if constexpr (Case == 2) /// Right arg is Nullable
                if (hasNull(null_map_item, row_index))
                    continue;

            if constexpr (Case == 3) /// Left arg is an array of Nullables
                if (hasNull(null_map_data, current_offset + j))
                    continue;

            if constexpr (Case == 4) /// Both args are nullable
            {
                const bool right_is_null = hasNull(null_map_data, current_offset + j);
                const bool left_is_null = hasNull(null_map_item, row_index);

                if (right_is_null != left_is_null)
                    continue;

                if (!right_is_null && !compare(data, target, current_offset + j, row_index))
                    continue;
            }
            else if (!compare(data, target, current_offset + j, row_index))
                continue;

            ConcreteAction::apply(current, j);

            if constexpr (!ConcreteAction::resume_execution)
                break;
        }
        return current;
    }

    static ResultType linearSearchConst(const Array & arr, const Field & value)
    {
        ResultType current = 0;
        for (size_t i = 0, size = arr.size(); i < size; ++i)
        {
            if (!accurateEquals(arr[i], value))
                continue;

            ConcreteAction::apply(current, i);

            if constexpr (!ConcreteAction::resume_execution)
                break;
        }
        return current;
    }

private:
    /** Looking for the target element index in the data (array) */
    template <size_t Case, typename Data, typename Target>
    static constexpr ResultType getIndex(
        const Data & data,
        const Target & target,
        size_t array_size,
        const UInt8 * null_map_data,
        const UInt8 * null_map_item,
        size_t row_index,
        ArrOffset current_offset)
    {
        if constexpr (std::is_same_v<ConcreteAction, IndexOfAssumeSorted> && Case == 1 && !std::is_same_v<Target, IColumn>)
        {
            if constexpr (!std::is_same_v<Target, PaddedSpan<const Result>>)
                return lowerBound(data, target, array_size, current_offset);
            else if constexpr (std::is_integral_v<Initial>)
                return lowerBound(data, target[row_index], array_size, current_offset);
        }
        return linearSearch<Case>(data, target, array_size, null_map_data, null_map_item, row_index, current_offset);
    }

    static constexpr bool hasNull(const UInt8 * null_map, size_t i) noexcept { return null_map[i]; }

    template <size_t Case, typename Data, typename Target>
    static void process(
        const Data & data,
        ColumnArray::OffsetsView offsets,
        const Target & target,
        ResultArr & result,
        const UInt8 * null_map_data,
        const UInt8 * null_map_item)
    {
        if constexpr (std::is_same_v<Data, IColumn> && std::is_same_v<Target, IColumn>)
        {
            /// Generic variant is using IColumn::compare function that only allows to compare columns of identical types.
            if (!typeidEquals(typeid(data), typeid(target)))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Columns {} and {} cannot be compared", data.getName(), target.getName());
        }

        const size_t size = offsets.size();
        result.resize(size);

        ArrOffset current_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            const size_t array_size = offsets[i] - current_offset;
            result[i] = getIndex<Case>(data, target, array_size, null_map_data, null_map_item, i, current_offset);
            current_offset = offsets[i];
        }
    }

public:
    template <typename Data, typename Target>
    static void vector(
        const Data & data,
        ColumnArray::OffsetsView offsets,
        const Target & value,
        ResultArr & result,
        const std::optional<NullMapView> & null_map_data,
        const std::optional<NullMapView> & null_map_item)
    {
        /// The functions above take a null map as a pointer to its bytes, which is null if there is no map.
        /// They are instantiated for every pair of types and for each of the four cases, and the search loop reads the map
        /// for every element. An optional view there is 24 bytes that are passed in memory, with a check of presence
        /// at every access, and the code of the instantiations was larger by one fifth.
        if (!null_map_data && !null_map_item)
            process<1>(data, offsets, value, result, nullptr, nullptr);
        else if (!null_map_data)
            process<2>(data, offsets, value, result, nullptr, null_map_item->data());
        else if (!null_map_item)
            process<3>(data, offsets, value, result, null_map_data->data(), nullptr);
        else
            process<4>(data, offsets, value, result, null_map_data->data(), null_map_item->data());
    }
};

/// When the 2nd function argument is a NULL value.
template <typename ConcreteAction>
struct Null
{
    using ResultType = typename ConcreteAction::ResultType;

    static void process(
        ColumnArray::OffsetsView offsets,
        PaddedPODArray<ResultType> & result,
        std::optional<NullMapView> null_map_data)
    {
        const size_t size = offsets.size();

        if (!null_map_data)
        {
            result.resize_fill(size);
            return;
        }

        result.resize(size);

        ColumnArray::Offset current_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            ResultType current = 0;
            const size_t array_size = offsets[i] - current_offset;

            for (size_t j = 0; j < array_size; ++j)
            {
                if (!(*null_map_data)[current_offset + j])
                    continue;

                ConcreteAction::apply(current, j);

                if constexpr (!ConcreteAction::resume_execution)
                    break;
            }

            result[i] = current;
            current_offset = offsets[i];
        }
    }
};

template <typename ConcreteAction>
struct String
{
private:
    using Offset = ColumnString::Offset;
    template <bool IsConst> using OffsetT = std::conditional_t<IsConst, Offset, ColumnString::OffsetsView>;
    using ArrayOffset = ColumnArray::Offset;
    using ResultType = typename ConcreteAction::ResultType;

    template <bool IsConst, bool HasNullMapData, bool HasNullMapItem>
    static void processImpl(
        ColumnString::CharsView data,
        ColumnArray::OffsetsView offsets,
        ColumnString::OffsetsView string_offsets,
        ColumnString::CharsView item_values,
        OffsetT<IsConst> item_offsets,
        PaddedPODArray<ResultType> & result,
        std::optional<NullMapView> data_map,
        std::optional<NullMapView> item_map)
    {
        const size_t size = offsets.size();
        result.resize(size);

        ArrayOffset current_offset = 0;

        for (size_t i = 0; i < size; ++i)
        {
            const ArrayOffset array_size = offsets[i] - current_offset;

            [[maybe_unused]] Offset value_pos = 0;
            [[maybe_unused]] Offset value_size = 0;

            if constexpr (!IsConst) // workaround because ?: ternary operator is not constexpr
            {
                value_pos = item_offsets[static_cast<ssize_t>(i) - 1];
                value_size = item_offsets[i] - value_pos;
            }

            ResultType current = 0;

            [[maybe_unused]] bool item_is_null = false;
            if constexpr (!IsConst && HasNullMapItem)
                item_is_null = (*item_map)[i];

            if constexpr (!IsConst && HasNullMapItem && !HasNullMapData)
            {
                if (item_is_null)
                {
                    result[i] = current;
                    current_offset = offsets[i];
                    continue;
                }
            }

            for (size_t j = 0; j < array_size; ++j)
            {
                const ArrayOffset string_pos = string_offsets[static_cast<ssize_t>(current_offset + j) - 1];
                const ArrayOffset string_size = string_offsets[current_offset + j] - string_pos;

                if constexpr (IsConst)
                {
                    if constexpr (HasNullMapData)
                        if ((*data_map)[current_offset + j])
                            continue;

                    if (!memequalSmallAllowOverflow15(item_values.data(), item_offsets, &data[string_pos], string_size))
                        continue;
                }
                else if constexpr (HasNullMapData)
                {
                    if ((*data_map)[current_offset + j])
                    {
                        if constexpr (!HasNullMapItem)
                            continue;

                        if (!item_is_null)
                            continue;
                    }
                    else
                    {
                        if constexpr (HasNullMapItem)
                            if (item_is_null)
                                continue;

                        if (!memequalSmallAllowOverflow15(&item_values[value_pos], value_size, &data[string_pos], string_size))
                            continue;
                    }
                }
                else
                {
                    if constexpr (HasNullMapItem)
                        if (item_is_null)
                            continue;

                    if (!memequalSmallAllowOverflow15(&item_values[value_pos], value_size, &data[string_pos], string_size))
                        continue;
                }

                ConcreteAction::apply(current, j);

                if constexpr (!ConcreteAction::resume_execution)
                    break;
            }

            result[i] = current;
            current_offset = offsets[i];
        }
    }

    template <bool IsConst>
    static void invokeCheckNullMaps(
        ColumnString::CharsView data, ColumnArray::OffsetsView offsets,
        ColumnString::OffsetsView str_offsets, ColumnString::CharsView values,
        OffsetT<IsConst> item_offsets,
        PaddedPODArray<ResultType> & result, std::optional<NullMapView> data_map, std::optional<NullMapView> item_map)
    {
        if (data_map && item_map)
            processImpl<IsConst, true, true>(data, offsets, str_offsets, values, item_offsets, result, data_map, item_map);
        else if (data_map)
            processImpl<IsConst, true, false>(data, offsets, str_offsets, values, item_offsets, result, data_map, item_map);
        else if (item_map)
            processImpl<IsConst, false, true>(data, offsets, str_offsets, values, item_offsets, result, data_map, item_map);
        else
            processImpl<IsConst, false, false>(data, offsets, str_offsets, values, item_offsets, result, data_map, item_map);
    }

public:
    static void process(
        ColumnString::CharsView data, ColumnArray::OffsetsView offsets,
        ColumnString::OffsetsView string_offsets, ColumnString::CharsView item_values,
        Offset item_offsets, PaddedPODArray<ResultType> & result,
        std::optional<NullMapView> data_map, std::optional<NullMapView> item_map)
    {
        invokeCheckNullMaps<true>(data, offsets, string_offsets, item_values, item_offsets, result, data_map, item_map);
    }

    static void process(
        ColumnString::CharsView data, ColumnArray::OffsetsView offsets,
        ColumnString::OffsetsView string_offsets, ColumnString::CharsView item_values,
        ColumnString::OffsetsView item_offsets, PaddedPODArray<ResultType> & result,
        std::optional<NullMapView> data_map, std::optional<NullMapView> item_map)
    {
        invokeCheckNullMaps<false>(data, offsets, string_offsets, item_values, item_offsets, result, data_map, item_map);
    }
};
}

template <typename ConcreteAction, typename Name>
class FunctionArrayIndex final : public IFunction
{
public:
    static constexpr auto name = Name::name;

    static FunctionPtr create(ContextPtr context)
    {
        return std::make_shared<FunctionArrayIndex>(context->getSettingsRef()[Setting::type_json_skip_null_typed_paths]);
    }

    /// The default is for Map adapters that hold this function as a member; JSON is not reachable from them.
    explicit FunctionArrayIndex(bool skip_null_typed_paths_ = false) : skip_null_typed_paths(skip_null_typed_paths_) {}

    /// Get function name.
    [[nodiscard]] String getName() const override { return name; }

    /// The setting decides which paths count for the same arguments, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override { hash.update(skip_null_typed_paths); }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    [[nodiscard]] bool isBooleanValued() const override
    {
        if constexpr (requires { ConcreteAction::is_boolean_valued; })
            return ConcreteAction::is_boolean_valued;
        return false;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] String getSignatureString() const override
    {
        if constexpr (std::is_same_v<ConcreteAction, HasAction>)
            return "(Array, Any) -> UInt8"
                   " OR (Map(Any, Any), Any) -> UInt8"
                   " OR (JSON, String | FixedString) -> UInt8";
        else
            return "(Array, Any) -> UInt64";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        auto first_argument_type = arguments[0].type;
        auto second_argument_type = arguments[1].type;

        const DataTypeArray * array_type = checkAndGetDataType<DataTypeArray>(first_argument_type.get());
        const DataTypeMap * map_type = checkAndGetDataType<DataTypeMap>(first_argument_type.get());

        DataTypePtr inner_type;

        const DataTypeObject * object_type = checkAndGetDataType<DataTypeObject>(first_argument_type.get());
        if constexpr (std::is_same_v<ConcreteAction, HasAction>)
        {
            if (!array_type && !map_type && !object_type)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "First argument for function {} must be an array, map or JSON. Actual {}",
                    getName(),
                    first_argument_type->getName());

            if (object_type)
            {
                if (!isStringOrFixedString(second_argument_type))
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Second argument for function {} must be String when the first argument is JSON. Actual {}",
                        getName(), second_argument_type->getName());

                return make_intrusive<DataTypeUInt8>();
            }

            inner_type = map_type ? map_type->getKeyType() : array_type->getNestedType();
        }
        else
        {
            if (!array_type)
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "First argument for function {} must be an array. Actual {}",
                    getName(),
                    first_argument_type->getName());

            inner_type = array_type->getNestedType();
        }

        if (!second_argument_type->onlyNull() && !allowArguments(inner_type, second_argument_type))
        {
            const char * first_argument_type_name = map_type ? "map" : "array";
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Types of {} and 2nd argument of function `{}` must be identical up to nullability, cardinality, "
                "numeric types, or Enum and numeric type. Passed: {} and {}.",
                first_argument_type_name,
                getName(),
                first_argument_type->getName(),
                second_argument_type->getName());
        }

        return make_intrusive<DataTypeNumber<ResultType>>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t /*input_rows_count*/) const override
    {
        if (auto res = executeMap(arguments, result_type))
            return res;

        if (auto res = executeObject(arguments, result_type))
            return res;

        if (auto res = executeArrayLowCardinality(arguments))
            return res;

        auto new_arguments = arguments;

        for (auto & argument : new_arguments)
        {
            argument.column = recursiveRemoveLowCardinality(argument.column);
            argument.type = recursiveRemoveLowCardinality(argument.type);
        }

        return executeArrayImpl(new_arguments, result_type);
    }

private:
    using ResultType = typename ConcreteAction::ResultType;
    using ResultColumnType = ColumnVector<ResultType>;
    using ResultColumnPtr = decltype(ResultColumnType::create());

    using NullMaps = std::pair<std::optional<NullMapView>, std::optional<NullMapView>>;

    static bool allowArguments(const DataTypePtr & inner_type, const DataTypePtr & arg)
    {
        auto inner_type_decayed = removeNullable(removeLowCardinality(inner_type));
        auto arg_decayed = removeNullable(removeLowCardinality(arg));

        return ((isNativeNumber(inner_type_decayed) || isEnum(inner_type_decayed)) && isNativeNumber(arg_decayed))
            || getLeastSupertype(DataTypes{inner_type_decayed, arg_decayed});
    }

    /// An array of `Enum` values searched for a `String` is compared by the name of the enum value,
    /// because the common type of `Enum` and `String` is `String`. Returns the type of the elements
    /// in that case, and `nullptr` otherwise.
    static const IDataTypeEnum * getEnumToCompareByName(const ColumnsWithTypeAndName & arguments)
    {
        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
        if (!array_type)
            return nullptr;

        if (!isStringOrFixedString(removeNullable(removeLowCardinality(arguments[1].type))))
            return nullptr;

        /// The nested type is owned by the array type, which outlives this call.
        const auto & nested_type = array_type->getNestedType();
        return dynamic_cast<const IDataTypeEnum *>(removeNullable(removeLowCardinality(nested_type)).get());
    }

    /// What a date or time type counts. Two types that count different things are told apart by a
    /// cast between them, and not by the comparison of the raw numbers they are stored as.
    enum class DateTimeUnit : uint8_t
    {
        NotDateTime,
        Days,
        EpochSeconds,
        TimeOfDay,
    };

    static DateTimeUnit dateTimeUnitOf(const DataTypePtr & type)
    {
        if (isDateOrDate32(type))
            return DateTimeUnit::Days;
        if (isDateTimeOrDateTime64(type))
            return DateTimeUnit::EpochSeconds;
        if (isTimeOrTime64(type))
            return DateTimeUnit::TimeOfDay;
        return DateTimeUnit::NotDateTime;
    }

    [[nodiscard]] static bool countsDifferentDateTimeUnits(const DataTypePtr & element_type, const DataTypePtr & needle_type)
    {
        const auto element_unit = dateTimeUnitOf(removeNullable(element_type));
        const auto needle_unit = dateTimeUnitOf(removeNullable(needle_type));
        return element_unit != DateTimeUnit::NotDateTime && needle_unit != DateTimeUnit::NotDateTime && element_unit != needle_unit;
    }

    /// A `Date` counts days, a `DateTime` counts seconds since the epoch and a `Time` counts seconds
    /// within a day, and every comparison below reads both sides as the raw numbers they are stored
    /// as, where 19723 days is not 1704067200 seconds. So `has` did not find
    /// `toDateTime('2024-01-01 00:00:00')` in an `Array(Date)` holding that same instant, although
    /// `equals` -- which brings such a pair to the type the two meet in -- does consider them equal,
    /// and although the `Array(LowCardinality(Date))` encoding of the same haystack, which resolves
    /// the needle by a cast, did find it. Bring the pair to that type first, so that what is compared
    /// here is what `equals` compares, whichever way the haystack is encoded.
    [[nodiscard]] ColumnPtr executeDifferentDateTimeUnits(
        const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
        if (!array_type)
            return nullptr;

        const auto & element_type = array_type->getNestedType();
        const auto & needle_type = arguments[1].type;

        if (!countsDifferentDateTimeUnits(element_type, needle_type))
            return nullptr;

        /// A pair of date or time types always has a common type, which `allowArguments` has already
        /// required of it: neither side is a native number, so it took the `getLeastSupertype` branch.
        return executeInCommonType(arguments, result_type);
    }

    static bool isDateTime64OfDifferentScales(const DataTypePtr & left, const DataTypePtr & right)
    {
        return isDateTime64(left) && isDateTime64(right) && getDecimalScale(*left) != getDecimalScale(*right);
    }

    /// The common type of two `DateTime64` of different scales is the finer one, and the cast to it saturates a value
    /// that the finer scale cannot hold: `2299-12-31` becomes the largest `DateTime64(9)`, which may be the value searched
    /// for, although `equals` tells them apart. So replace each such pair, also inside `Nullable`, `Array`, `Tuple` and
    /// `Map`, by `Decimal128` of the same scales: their common type `Decimal128(38, s)` holds every `DateTime64` tick
    /// exactly, and an equal instant is an equal decimal. Everything else is left to the common type as it was.
    static std::pair<DataTypePtr, DataTypePtr> replaceDateTime64OfDifferentScales(const DataTypePtr & left, const DataTypePtr & right)
    {
        if (const auto * left_nullable = typeid_cast<const DataTypeNullable *>(left.get()))
        {
            auto [nested, other] = replaceDateTime64OfDifferentScales(left_nullable->getNestedType(), right);
            return {makeNullable(nested), other};
        }
        if (const auto * right_nullable = typeid_cast<const DataTypeNullable *>(right.get()))
        {
            auto [other, nested] = replaceDateTime64OfDifferentScales(left, right_nullable->getNestedType());
            return {other, makeNullable(nested)};
        }

        if (isDateTime64OfDifferentScales(left, right))
        {
            const auto to_decimal = [](const DataTypePtr & type) -> DataTypePtr
            { return make_intrusive<DataTypeDecimal128>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal128>), getDecimalScale(*type)); };
            return {to_decimal(left), to_decimal(right)};
        }

        const auto * left_array = typeid_cast<const DataTypeArray *>(left.get());
        const auto * right_array = typeid_cast<const DataTypeArray *>(right.get());
        if (left_array && right_array)
        {
            auto [left_nested, right_nested] = replaceDateTime64OfDifferentScales(left_array->getNestedType(), right_array->getNestedType());
            return {make_intrusive<DataTypeArray>(left_nested), make_intrusive<DataTypeArray>(right_nested)};
        }

        const auto * left_map = typeid_cast<const DataTypeMap *>(left.get());
        const auto * right_map = typeid_cast<const DataTypeMap *>(right.get());
        if (left_map && right_map)
        {
            auto [left_key, right_key] = replaceDateTime64OfDifferentScales(left_map->getKeyType(), right_map->getKeyType());
            auto [left_value, right_value] = replaceDateTime64OfDifferentScales(left_map->getValueType(), right_map->getValueType());
            return {make_intrusive<DataTypeMap>(left_key, left_value), make_intrusive<DataTypeMap>(right_key, right_value)};
        }

        /// Positionally, as `getLeastSupertype` pairs the elements of tuples.
        const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left.get());
        const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right.get());
        if (left_tuple && right_tuple && left_tuple->getElements().size() == right_tuple->getElements().size())
        {
            DataTypes left_elements;
            DataTypes right_elements;
            for (size_t i = 0; i < left_tuple->getElements().size(); ++i)
            {
                auto [left_element, right_element] = replaceDateTime64OfDifferentScales(left_tuple->getElement(i), right_tuple->getElement(i));
                left_elements.push_back(left_element);
                right_elements.push_back(right_element);
            }
            const auto make_tuple = [](const DataTypeTuple & tuple, const DataTypes & elements) -> DataTypePtr
            {
                if (tuple.hasExplicitNames())
                    return make_intrusive<DataTypeTuple>(elements, tuple.getElementNames());
                return make_intrusive<DataTypeTuple>(elements);
            };
            return {make_tuple(*left_tuple, left_elements), make_tuple(*right_tuple, right_elements)};
        }

        return {left, right};
    }

    /// The type that the elements and the needle are cast to before they are compared.
    static DataTypePtr getCommonTypeToCompare(const DataTypePtr & element_type, const DataTypePtr & needle_type)
    {
        auto [element, needle] = replaceDateTime64OfDifferentScales(element_type, needle_type);
        return getLeastSupertype(DataTypes{element, needle});
    }

    [[nodiscard]] ColumnPtr executeInCommonType(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        const auto & element_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const auto common_type = getCommonTypeToCompare(element_type, arguments[1].type);
        const auto common_array_type = make_intrusive<DataTypeArray>(common_type);

        ColumnsWithTypeAndName new_arguments = arguments;
        new_arguments[0].column = castColumn(arguments[0], common_array_type);
        new_arguments[0].type = common_array_type;
        new_arguments[1].column = castColumn(arguments[1], common_type);
        new_arguments[1].type = common_type;

        return executeArrayImpl(new_arguments, result_type);
    }

    /// A constant array is searched by comparing `Field`s, and the `Field` of an `Enum` value is its number,
    /// while the non-constant path compares it with a `String` by name, in their common type.
    /// Cast before `executeArrayImpl` splits a `Nullable` needle: its `NULL` rows hold `0`, maybe not an enum value.
    [[nodiscard]] ColumnPtr executeEnumNeedleInConstantStrings(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        if (!isColumnConst(*arguments[0].column))
            return nullptr;

        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
        if (!array_type
            || !isStringOrFixedString(removeLowCardinalityAndNullable(array_type->getNestedType()))
            || !isEnum(removeLowCardinalityAndNullable(arguments[1].type)))
            return nullptr;

        return executeInCommonType(arguments, result_type);
    }

    static bool isContainerType(const DataTypePtr & type) { return isTuple(type) || isArray(type) || isMap(type); }

    /// Two container `Field`s are equal only when their members have the same `Field` type: a `Date` member counts days
    /// and a `DateTime` one seconds. So compare a constant array of containers in the common type, as the non-constant path does.
    [[nodiscard]] ColumnPtr executeContainersInConstant(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        if (!isColumnConst(*arguments[0].column))
            return nullptr;

        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
        if (!array_type)
            return nullptr;

        const auto element_type = removeNullable(array_type->getNestedType());
        const auto needle_type = removeNullable(arguments[1].type);
        if (!isContainerType(element_type) || !isContainerType(needle_type) || element_type->equals(*needle_type))
            return nullptr;

        return executeInCommonType(arguments, result_type);
    }

    /** If one or both arguments passed to this function are nullable,
      * we create a new column that contains non-nullable arguments:
      *
      * - if the 1st argument is a non-constant array of nullable values,
      * it is turned into a non-constant array of ordinary values + a null
      * byte map;
      * - if the 2nd argument is a nullable value, it is turned into an
      * ordinary value + a null byte map.
      *
      * Note that since constant arrays have quite a specific structure
      * (they are vectors of Fields, which may represent the NULL value),
      * they do not require any preprocessing.
      */
    [[nodiscard]] ColumnPtr executeArrayImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        /// A `Nullable(Interval)` takes the generic path, the only one that converts different units before comparing.
        if (const auto * needle_nullable = checkAndGetColumnConstData<ColumnNullable>(arguments[1].column.get());
            needle_nullable && !needle_nullable->isNullAt(0) && !isInterval(removeNullable(arguments[1].type)))
        {
            ColumnsWithTypeAndName new_arguments = arguments;
            new_arguments[1].column = ColumnConst::create(needle_nullable->getNestedColumnPtr(), arguments[1].column->size());
            new_arguments[1].type = removeNullable(arguments[1].type);
            return executeArrayImpl(new_arguments, result_type);
        }

        if (auto res = executeDifferentDateTimeUnits(arguments, result_type))
            return res;

        if (auto res = executeEnumNeedleInConstantStrings(arguments, result_type))
            return res;

        if (auto res = executeContainersInConstant(arguments, result_type))
            return res;

        const ColumnPtr & ptr = arguments[0].column;

        /** The columns here have two general cases, either being Array(T) or Const(Array(T)).
          * The last type will return nullptr after casting to ColumnArray, so we leave the casting
          * to execute* functions.
          */
        const ColumnArray * col_array = checkAndGetColumn<ColumnArray>(ptr.get());
        const ColumnNullable * nullable = nullptr;

        if (col_array)
            nullable = checkAndGetColumn<ColumnNullable>(&col_array->getData());

        const auto & arg_column = arguments[1].column;
        const ColumnNullable * arg_nullable = checkAndGetColumn<ColumnNullable>(&*arg_column);

        if (!nullable && !arg_nullable)
        {
            return executeOnNonNullable(arguments, result_type);
        }

        /** To correctly process the Nullable values (either #col_array, #arg_column or both) we create a new columns
          * and operate on it. The columns structure follows:
          * {0, 1, 2, 3, 4}
          * {data (array) argument, "value" argument, data null map, "value" null map, function result}.
          */
        ColumnsWithTypeAndName source_columns(4);

        if (nullable)
        {
            const auto & nested_col = nullable->getNestedColumnPtr();

            auto & data = source_columns[0];

            data.column = ColumnArray::create(nested_col, col_array->getOffsetsPtr());
            data.type = make_intrusive<DataTypeArray>(
                static_cast<const DataTypeNullable &>(*static_cast<const DataTypeArray &>(*arguments[0].type).getNestedType())
                    .getNestedType());

            auto & null_map = source_columns[2];

            null_map.column = nullable->tryGetNullMapColumnPtr();
            null_map.type = make_intrusive<DataTypeUInt8>();
        }
        else
        {
            auto & data = source_columns[0];
            data = arguments[0];
        }

        if (arg_nullable)
        {
            auto & arg = source_columns[1];
            arg.column = arg_nullable->getNestedColumnPtr();
            arg.type = static_cast<const DataTypeNullable &>(*arguments[1].type).getNestedType();

            auto & null_map = source_columns[3];
            null_map.column = arg_nullable->tryGetNullMapColumnPtr();
            null_map.type = make_intrusive<DataTypeUInt8>();
        }
        else
        {
            auto & arg = source_columns[1];
            arg = arguments[1];
        }

        /// Now perform the function.
        return executeOnNonNullable(source_columns, result_type);
    }

#define INTEGRAL_PACK UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, Float32, Float64

    [[nodiscard]] ColumnPtr executeOnNonNullable(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        ColumnPtr res = executeNothing(arguments);
        if (!res)
            res = executeIntegral<INTEGRAL_PACK>(arguments);
        if (!res)
            res = executeConst(arguments, result_type);
        if (!res)
            res = executeString(arguments);
        if (!res)
            res = executeDecimals(arguments);
        if (!res)
            res = executeGeneric(arguments);
        if (!res)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal internal type of first argument of function {}", getName());

        return res;
    }

#undef INTEGRAL_PACK

    /**
     * The Array's internal data type may be quite tricky (containing a Nullable type somewhere). To process the
     * Nullable types correctly, for each data type specialisation we provide two null maps (one for the data and one
     * for the items). By convention they are passed as the third and the fourth argument, respectively
     * (counting from 1).
     *
     * @return no null maps if there are less than 3 arguments.
     * @return only null_map_data if there are three arguments
     * @return only null_map_item if there are four arguments but the third is missing.
     * @return {null_map_data, null_map_item} if there are four arguments.
     */
    static NullMaps getNullMaps(const ColumnsWithTypeAndName & arguments)
    {
        if (arguments.size() < 3)
            return {};

        std::optional<NullMapView> null_map_data;
        std::optional<NullMapView> null_map_item;

        if (const auto & data_map = arguments[2].column; data_map)
            null_map_data = assert_cast<const ColumnUInt8 &>(*data_map).getData();

        if (const auto & item_map = arguments[3].column; item_map)
            null_map_item = assert_cast<const ColumnUInt8 &>(*item_map).getData();

        return {null_map_data, null_map_item};
    }

    /// Under a NULL, the nested column of a `Nullable` argument holds an unspecified value: for an `Enum` it is usually 0,
    /// which the enum may not declare, and casting it throws. Put the type's default there; the null map hides it.
    static ColumnPtr getColumnWithDefaultsUnderNulls(const ColumnPtr & column, std::optional<NullMapView> null_map, const DataTypePtr & type)
    {
        if (!null_map || type->isDefaultInsertTrivial() || memoryIsZero(null_map->data(), 0, null_map->size()))
            return column;

        auto patched = type->createColumn();
        patched->reserve(column->size());
        for (size_t row = 0; row < column->size(); ++row)
        {
            if ((*null_map)[row])
                type->insertDefaultInto(*patched);
            else
                patched->insertFrom(*column, row);
        }
        return patched;
    }

    /// It is an aggregate with references and a span, so it cannot be created without its members,
    /// while the check proposes to initialize the span with `{}`.
    struct ExecutionData /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    {
        const IColumn & left;
        const IColumn & right;
        ColumnArray::OffsetsView offsets;
        NullMaps null_maps;
    };

    /**
     * Given a variadic pack #Integral, apply executeIntegralExpanded with such parameters:
     * Integral s = {s1, s2, ...}
     * (s1, s1, s2, ...), (s2, s1, s2, ...), (s3, s1, s2, ...)
     */
    template <typename... Integral>
    static ColumnPtr executeIntegral(const ColumnsWithTypeAndName & arguments)
    {
        const auto * array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!array)
            return nullptr;

        ExecutionData data
        {
            .left = array->getData(),
            .right = *arguments[1].column,
            .offsets = array->getOffsets(),
            .null_maps = getNullMaps(arguments),
        };

        auto result = ResultColumnType::create();
        return executeIntegral<Integral...>(data, *result) ? std::move(result) : nullptr;
    }

    template <typename... Integral>
    static bool executeIntegral(const ExecutionData & data, ResultColumnType & result)
    {
        return (executeIntegralExpanded<Integral, Integral...>(data, result) || ...);
    }

    /// Invoke executeIntegralImpl with such parameters: (A, other1), (A, other2), ...
    template <typename A, typename... Other>
    static bool executeIntegralExpanded(const ExecutionData & data, ResultColumnType & result)
    {
        return (executeIntegralImpl<A, Other>(data, result) || ...);
    }

    /**
     * The internal data type of the first argument (target array), if it's integral, like UInt8, may differ from the
     * second argument, namely, the @e value, so it's possible to invoke the <tt>has(Array(Int8), UInt64)</tt> e.g.
     * so we have to check all possible variants for #Initial and #Resulting types.
     */
    template <typename Initial, typename Resulting>
    static bool executeIntegralImpl(const ExecutionData & data, ResultColumnType & result)
    {
        const auto * left_typed = checkAndGetColumn<ColumnVector<Initial>>(&data.left);
        if (!left_typed)
            return false;

        if (const auto * item_arg_const = checkAndGetColumnConst<ColumnVector<Resulting>>(&data.right))
        {
            if constexpr (
                Impl::ArrayIndexNumeric<Initial>
                && (std::is_same_v<ConcreteAction, HasAction> || std::is_same_v<ConcreteAction, IndexOfAction>))
            {
                if (!data.null_maps.first && !data.null_maps.second)
                {
                    const auto needle = item_arg_const->template getValue<Resulting>();
                    Initial converted_needle{};
                    if (isNaN(needle) || !accurate::convertNumeric<Resulting, Initial>(needle, converted_needle))
                    {
                        result.getData().resize_fill(data.offsets.size());
                        return true;
                    }

                    Impl::NumericArrayIndex<ConcreteAction, Initial>::vector(
                        left_typed->getData(),
                        data.offsets,
                        converted_needle,
                        result.getData());
                    return true;
                }
            }

            Impl::Main<ConcreteAction, true, Initial, Resulting>::vector(
                left_typed->getData(),
                data.offsets,
                item_arg_const->template getValue<Resulting>(),
                result.getData(),
                data.null_maps.first,
                std::nullopt);
        }
        else if (const auto * item_arg_vector = checkAndGetColumn<ColumnVector<Resulting>>(&data.right))
            Impl::Main<ConcreteAction, false, Initial, Resulting>::vector(
                left_typed->getData(),
                data.offsets,
                item_arg_vector->getData(),
                result.getData(),
                data.null_maps.first,
                data.null_maps.second);
        else
            return false;

        return true;
    }

    /**
     * Catches arguments of type LowCardinality(T) (left) and U (right).
     *
     * The perftests showed that the amount of action needed to convert the non-constant right argument to the index column
     * (similar to the left one's) is significantly higher than converting the array itself to an ordinary column.
     *
     * So, in terms of performance it's more optimal to fall back to default implementation and catch only constant
     * right arguments.
     *
     * Tips and tricks tried can be found at https://github.com/ClickHouse/ClickHouse/pull/12550 .
     */
    static ColumnPtr executeArrayLowCardinality(const ColumnsWithTypeAndName & arguments)
    {
        /// The LowCardinality optimization compares dictionary indices instead of actual values.
        /// This is correct for linear scan (indexOf, has, countEqual) where only equality is checked,
        /// but incorrect for binary search (indexOfAssumeSorted) where ordering matters --
        /// dictionary indices are assigned in insertion order, not in sorted order of values.
        if constexpr (std::is_same_v<ConcreteAction, IndexOfAssumeSorted>)
            return nullptr;

        const auto * col_array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        const auto * col_array_const = checkAndGetColumnConstData<ColumnArray>(arguments[0].column.get());

        if (!col_array && !col_array_const)
            return nullptr;

        if (col_array_const)
            col_array = col_array_const;

        const auto * left_lc = checkAndGetColumn<ColumnLowCardinality>(&col_array->getData());
        if (!left_lc)
            return nullptr;

        const auto * right_const = checkAndGetColumn<ColumnConst>(arguments[1].column.get());
        if (!right_const)
            return nullptr;

        const auto & array_type  = assert_cast<const DataTypeArray &>(*arguments[0].type);
        const auto target_type = recursiveRemoveLowCardinality(array_type.getNestedType());

        /// A float zero equals two byte-distinct dictionary entries, -0.0 and 0.0, and a single index
        /// cannot denote both, so leave a zero needle to the path that compares values. The needle
        /// type is narrowed only so that reading it as a float is total.
        const auto needle_type = removeNullable(recursiveRemoveLowCardinality(arguments[1].type));
        if (isFloat(removeNullable(target_type)) && (isNumber(needle_type) || isEnum(needle_type))
            && !right_const->isNullAt(0) && right_const->getDataColumnPtr()->getFloat64(0) == 0.0)
            return nullptr;

        /// The dictionary is searched for the needle cast to the element type, not in the type such a pair meets in.
        if (countsDifferentDateTimeUnits(target_type, needle_type))
            return nullptr;

        UInt64 index = 0;
        UInt64 left_size = arguments[0].column->size();
        ResultColumnPtr col_result = ResultColumnType::create();

        if (!LowCardinalityExecutionHelpers::dictionaryIndexForConstant(
                *left_lc, right_const->getDataColumnPtr(), arguments[1].type, target_type, index))
        {
            col_result->getData().resize_fill(col_array->size());

            if (col_array_const)
                return ColumnConst::create(std::move(col_result), left_size);

            return col_result;
        }

        Impl::Main<ConcreteAction, true>::vector(
            left_lc->getIndexes(),
            col_array->getOffsets(),
            index, /** Assuming LowCardinality has index of NULL always as zero. */
            col_result->getData(),
            std::nullopt,
            std::nullopt);

        if (col_array_const)
            return ColumnConst::create(std::move(col_result), left_size);

        return col_result;
    }

    [[nodiscard]] ColumnPtr executeMap(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        if constexpr (!std::is_same_v<ConcreteAction, HasAction>)
            return nullptr;

        if (!isMap(arguments[0].type))
            return nullptr;

        auto non_const_map_column = arguments[0].column->convertToFullColumnIfConst();

        const auto & map_column = assert_cast<const ColumnMap &>(*non_const_map_column);
        const auto & map_array_column = map_column.getNestedColumn();
        auto offsets = map_array_column.getOffsetsPtr();
        auto keys = map_column.getNestedData().getColumnPtr(0);
        auto array_column = ColumnArray::create(keys, offsets);

        const auto & type_map = assert_cast<const DataTypeMap &>(*arguments[0].type);
        auto array_type = make_intrusive<DataTypeArray>(type_map.getKeyType());

        auto arguments_copy = arguments;
        arguments_copy[0].column = std::move(array_column);
        arguments_copy[0].type = std::move(array_type);
        arguments_copy[0].name = arguments[0].name;

        /// executeImpl strips LowCardinality before executeArrayImpl, but the Map path bypasses it.
        /// Strip here too so executeArrayImpl sees a ColumnNullable lookup column and fills null_map_item,
        /// keeping null-needle semantics identical to the plain array path.
        for (auto & argument : arguments_copy)
        {
            argument.column = recursiveRemoveLowCardinality(argument.column);
            argument.type = recursiveRemoveLowCardinality(argument.type);
        }

        return executeArrayImpl(arguments_copy, result_type);
    }

    /**
     * Helper function to check if a path or its prefix exists in shared data.
     */
     static bool hasPathInSharedData(
        const String & path,
        const String & prefix,
        const ColumnString * shared_paths,
        ColumnVector<UInt64>::ContainerView shared_offsets,
        size_t row)
    {
        if (!shared_paths)
            return false;

        size_t start = shared_offsets[static_cast<ssize_t>(row) - 1];
        size_t end = shared_offsets[row];

        if (start == end)
            return false;

        /// Check for exact match
        size_t pos = ColumnObject::findPathLowerBoundInSharedData(path, *shared_paths, start, end);
        if (pos < end && shared_paths->getDataAt(pos) == path)
            return true;

        /// Check for prefix match (path + ".")
        pos = ColumnObject::findPathLowerBoundInSharedData(prefix, *shared_paths, start, end);
        if (pos < end && shared_paths->getDataAt(pos).starts_with(prefix))
            return true;

        return false;
    }

    /**
     * Check if a path exists in JSON object for a specific row.
     * Returns true if the path (or any path with this prefix) exists.
     */
    bool hasPathInObjectRow(
        const ColumnObject & object_column,
        size_t row,
        const String & path,
        const String & prefix,
        const ColumnString * shared_paths,
        ColumnVector<UInt64>::ContainerView shared_offsets) const
    {
        /// First, check for the requested path in typed paths.
        /// Typed paths are always considered to be present in each row (even if null),
        /// unless skip_null_typed_paths is enabled.
        const auto & typed_paths = object_column.getTypedPaths();
        if (auto it = typed_paths.find(path); it != typed_paths.end() && (!skip_null_typed_paths || !it->second->isNullAt(row)))
            return true;

        for (const auto & [key, col] : typed_paths)
        {
            if (key.starts_with(prefix) && (!skip_null_typed_paths || !col->isNullAt(row)))
                return true;
        }

        /// Second, check for the requested path in dynamic paths.
        /// For dynamic paths, we consider null equivalent to absence of the value.
        const auto & dynamic_paths = object_column.getDynamicPathsPtrs();
        if (auto it = dynamic_paths.find(path); it != dynamic_paths.end() && !it->second->isNullAt(row))
            return true;

        for (const auto & [key, col] : dynamic_paths)
        {
            if (key.starts_with(prefix) && !col->isNullAt(row))
                return true;
        }

        /// Third, check for the requested path in shared data.
        return hasPathInSharedData(path, prefix, shared_paths, shared_offsets, row);
    }

    /**
     * Execute has() function for JSON/Object type.
     * Checks if a path exists in the JSON object.
     *
     * The function checks three storage tiers in order:
     * 1. Typed paths - explicitly declared paths that are always present (even if null,
     *    unless skip_null_typed_paths is enabled)
     * 2. Dynamic paths - paths inferred at runtime, null means absence
     * 3. Shared data - overflow storage for rare paths, uses binary search
     *
     * Optimizations:
     * - For constant path: if found in typed paths, returns 1 for all rows immediately
     * - For constant path: pre-collects relevant columns to avoid repeated lookups
     * - For non-constant path: uses hasPathInObjectRow() helper with early returns
     *
     * @param arguments - [0] JSON column (or const JSON), [1] path column
     * @return ColumnUInt8 with 1 if path exists, 0 otherwise
    */
    [[nodiscard]] ColumnPtr executeObject(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/) const
    {
        if constexpr (!std::is_same_v<ConcreteAction, HasAction>)
            return nullptr;

        const auto * object_type = checkAndGetDataType<DataTypeObject>(arguments[0].type.get());
        if (!object_type)
            return nullptr;

        auto non_const_object_column = arguments[0].column->convertToFullColumnIfConst();
        const auto & object_column = assert_cast<const ColumnObject &>(*non_const_object_column);
        const auto & path_column = *arguments[1].column;
        const size_t input_rows_count = object_column.size();

        if (input_rows_count == 0)
            return ColumnUInt8::create();

        auto res_col = ColumnUInt8::create(input_rows_count);
        auto & res_data = res_col->getData();

        const auto [shared_paths, shared_values] = object_column.getSharedDataPathsAndValues();
        const auto & shared_offsets = object_column.getSharedDataOffsets();

        if (isColumnConst(path_column))
        {
            const String path(path_column.getDataAt(0));
            const String prefix = path + ".";

            /// Collect columns that match exact path or prefix.
            /// These columns need to be checked for non-null values per row.
            VectorWithMemoryTracking<const IColumn *> relevant_columns;

            const auto & typed_paths = object_column.getTypedPaths();
            bool found_in_typed = false;

            if (auto it = typed_paths.find(path); it != typed_paths.end())
            {
                found_in_typed = true;
                relevant_columns.push_back(it->second.get());
            }

            for (const auto & [key, col] : typed_paths)
            {
                if (key.starts_with(prefix))
                {
                    found_in_typed = true;
                    relevant_columns.push_back(col.get());
                }
            }

            /// Optimization: typed paths are always present, so a match means 1 for all rows.
            /// With skip_null_typed_paths the typed columns are checked per row instead.
            if (found_in_typed && !skip_null_typed_paths)
            {
                std::fill(res_data.begin(), res_data.end(), 1);
                return res_col;
            }

            const auto & dynamic_paths = object_column.getDynamicPathsPtrs();

            if (auto it = dynamic_paths.find(path); it != dynamic_paths.end())
                relevant_columns.push_back(it->second);

            for (const auto & [key, col] : dynamic_paths)
            {
                if (key.starts_with(prefix))
                    relevant_columns.push_back(col);
            }

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                bool found = false;

                for (const auto * col : relevant_columns)
                {
                    if (!col->isNullAt(i))
                    {
                        found = true;
                        break;
                    }
                }

                /// Check shared data if not found in typed or dynamic paths
                if (!found)
                {
                    found = hasPathInSharedData(path, prefix, shared_paths, shared_offsets, i);
                }
                res_data[i] = found;
            }
        }
        else
        {
            /// Non-constant path: check each row individually
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const String path(path_column.getDataAt(i));
                const String prefix = path + ".";

                res_data[i] = hasPathInObjectRow(object_column, i, path, prefix, shared_paths, shared_offsets);
            }
        }

        return res_col;
    }

    static ColumnPtr executeString(const ColumnsWithTypeAndName & arguments)
    {
        const auto * array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!array)
            return nullptr;

        const auto * left = checkAndGetColumn<ColumnString>(&array->getData());
        if (!left)
            return nullptr;

        const auto & right = *arguments[1].column;
        const auto [null_map_data, null_map_item] = getNullMaps(arguments);

        auto result = ResultColumnType::create();

        if (const auto * item_arg_const = checkAndGetColumnConstStringOrFixedString(&right))
        {
            const auto * item_const_string = checkAndGetColumn<ColumnString>(&item_arg_const->getDataColumn());
            const auto * item_const_fixedstring = checkAndGetColumn<ColumnFixedString>(&item_arg_const->getDataColumn());

            if (item_const_string)
                Impl::String<ConcreteAction>::process(
                    left->getChars(),
                    array->getOffsets(),
                    left->getOffsets(),
                    item_const_string->getChars(),
                    item_const_string->getDataAt(0).size(),
                    result->getData(),
                    null_map_data,
                    null_map_item);
            else if (item_const_fixedstring)
                Impl::String<ConcreteAction>::process(
                    left->getChars(),
                    array->getOffsets(),
                    left->getOffsets(),
                    item_const_fixedstring->getChars(),
                    item_const_fixedstring->getN(),
                    result->getData(),
                    null_map_data,
                    null_map_item);
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnConst contains not String nor FixedString column");
        }
        else if (const auto * item_arg_vector = checkAndGetColumn<ColumnString>(&right))
        {
            Impl::String<ConcreteAction>::process(
                left->getChars(),
                array->getOffsets(),
                left->getOffsets(),
                item_arg_vector->getChars(),
                item_arg_vector->getOffsets(),
                result->getData(),
                null_map_data,
                null_map_item);
        }
        else
        {
            return nullptr;
        }

        return result;
    }

    static ColumnPtr executeConst(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
    {
        const ColumnConst * col_array = checkAndGetColumnConst<ColumnArray>(arguments[0].column.get());

        if (!col_array)
            return nullptr;

        Array arr = col_array->getValue<Array>();
        const IColumn * item_arg = arguments[1].column.get();

        /// The elements of a constant array of `Enum` values are the numeric values of the enum, while a
        /// `String` argument is the name of an enum value, so a direct comparison of the fields never matches.
        /// The common type of `Enum` and `String` is `String`, hence `equals` (and the non-constant code path
        /// below, which casts both arguments to the common type) compares them by the name of the enum value.
        /// Do the same here by replacing the values of the constant array by their names, and by casting the
        /// searched value to `String` as well: a `FixedString` is padded with zero bytes, which the cast to
        /// the common type removes, so comparing its raw bytes with a name would disagree with `equals`.
        ColumnPtr searched_value_holder;
        const auto * enum_type = getEnumToCompareByName(arguments);
        if (enum_type)
        {
            for (auto & element : arr)
                if (!element.isNull())
                    element = enum_type->castToName(element);

            if (!isString(removeNullable(arguments[1].type)))
            {
                DataTypePtr string_type = make_intrusive<DataTypeString>();
                if (arguments[1].type->isNullable())
                    string_type = make_intrusive<DataTypeNullable>(string_type);

                searched_value_holder = castColumn(arguments[1], string_type);
                item_arg = searched_value_holder.get();
            }
        }

        /// Enum names need not follow numeric order, the cast of a container to the common type may not keep the order,
        /// and `Field` comparisons put NULLs first.
        const bool can_use_binary_search = std::is_same_v<ConcreteAction, IndexOfAssumeSorted> && !enum_type
            && !isContainerType(removeNullable(assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType()))
            && !isColumnNullableOrLowCardinalityNullable(assert_cast<const ColumnArray &>(col_array->getDataColumn()).getData());

        if (isColumnConst(*item_arg))
        {
            ResultType current = 0;
            const auto & value = (*item_arg)[0];
            if constexpr (std::is_same_v<ConcreteAction, IndexOfAssumeSorted>)
            {
                if (!can_use_binary_search)
                    current = Impl::Main<ConcreteAction, true>::linearSearchConst(arr, value);
                else
                    current = Impl::Main<ConcreteAction, true>::lowerBound(arr, value, arr.size(), 0);
            }
            else
            {
                current = Impl::Main<ConcreteAction, true>::linearSearchConst(arr, value);
            }

            return result_type->createColumnConst(item_arg->size(), current);
        }

        /// Null map of the 2nd function argument, if it applies.
        std::optional<NullMapView> null_map;

        if (arguments.size() > 2)
            if (const auto & col = arguments[3].column; col)
                null_map = assert_cast<const ColumnUInt8 &>(*col).getData();

        const size_t size = item_arg->size();
        auto col_res = ResultColumnType::create(size);

        auto & data = col_res->getData();

        if constexpr (std::is_same_v<ConcreteAction, IndexOfAssumeSorted>)
        {
            /// Restrict varying needles to integers because `Field` comparisons can differ from the array sort order.
            /// Even identical types can disagree, for example tuples with nested NULLs.
            const auto array_nested_type = removeLowCardinalityAndNullable(
                assert_cast<const DataTypeArray &>(*removeLowCardinalityAndNullable(arguments[0].type)).getNestedType());
            const auto needle_type = removeLowCardinalityAndNullable(arguments[1].type);
            if (can_use_binary_search && isInteger(array_nested_type) && isInteger(needle_type))
            {
                for (size_t row = 0; row < size; ++row)
                {
                    if (null_map && (*null_map)[row])
                        data[row] = 0;
                    else
                        data[row] = Impl::Main<ConcreteAction, false>::lowerBound(arr, (*item_arg)[row], arr.size(), 0);
                }
                return col_res;
            }
        }

        for (size_t row = 0; row < size; ++row)
        {
            const auto & value = (*item_arg)[row];

            data[row] = 0;

            for (size_t i = 0, arr_size = arr.size(); i < arr_size; ++i)
            {
                if (arr[i].isNull())
                {
                    if (!null_map)
                        continue;

                    if (!(*null_map)[row])
                        continue;
                }
                else
                {
                    if (null_map && (*null_map)[row])
                        continue;
                    if (!accurateEquals(arr[i], value))
                        continue;
                }

                ConcreteAction::apply(data[row], i);

                if constexpr (!ConcreteAction::resume_execution)
                    break;
            }
        }

        return col_res;
    }

    static ColumnPtr executeNothing(const ColumnsWithTypeAndName & arguments)
    {
        const auto * array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!array)
            return nullptr;

        if (arguments[1].column->onlyNull())
        {
            auto result = ResultColumnType::create();
            Impl::Null<ConcreteAction>::process(array->getOffsets(), result->getData(), getNullMaps(arguments).first);
            return result;
        }

        return nullptr;
    }

    /// The cast of two decimals to their common type rescales one side and can overflow: `Decimal(38, 0)` and
    /// `Decimal(38, 30)` meet in `Decimal(38, 30)`. Compare such a pair as `equals` does instead.
    /// So for two `DateTime64` of different scales, whose cast saturates (see `replaceDateTime64OfDifferentScales`).
    static ColumnPtr executeDecimals(const ColumnsWithTypeAndName & arguments)
    {
        const auto * col_array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!col_array)
            return nullptr;

        const DataTypePtr & element_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const DataTypePtr & needle_type = arguments[1].type;
        if (!isDateTime64OfDifferentScales(element_type, needle_type)
            && (!isDecimal(element_type) || !isDecimal(needle_type) || element_type->equals(*needle_type)))
            return nullptr;

        /// Exact: `Decimal256` holds every narrower decimal at the same scale, and `Decimal512` holds every decimal.
        const bool is_512_bit = WhichDataType(element_type).isDecimal512() || WhichDataType(needle_type).isDecimal512();
        auto widen = [is_512_bit](const ColumnPtr & column, const DataTypePtr & type)
        {
            /// `compareDecimalColumns` takes a `DateTime64` as it is, as `equals` passes it.
            if (!isDecimal(type))
                return ColumnWithTypeAndName{column, type, ""};

            DataTypePtr wide_type;
            if (is_512_bit)
                wide_type = make_intrusive<DataTypeDecimal512>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal512>), getDecimalScale(*type));
            else
                wide_type = make_intrusive<DataTypeDecimal256>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal256>), getDecimalScale(*type));
            return ColumnWithTypeAndName{castColumn({column, type, ""}, wide_type), wide_type, ""};
        };

        ColumnWithTypeAndName elements = widen(col_array->getDataPtr(), element_type);
        ColumnWithTypeAndName needle = widen(arguments[1].column, needle_type);
        if (const auto * needle_const = checkAndGetColumn<ColumnConst>(needle.column.get()))
            needle.column = ColumnConst::create(needle_const->getDataColumnPtr(), elements.column->size());
        else
            needle.column = needle.column->replicate(col_array->getOffsets());

        ColumnPtr found = compareDecimalColumns(decimal_comparison_kernels<EqualsOp>, elements, needle, /* check_overflow */ true)
                              ->convertToFullColumnIfConst();

        auto [null_map_data, null_map_item] = getNullMaps(arguments);
        auto col_res = ResultColumnType::create();
        auto one = ColumnUInt8::create(1, UInt8(1));
        const IColumn & found_value = *one;
        Impl::Main<ConcreteAction, true>::vector(*found, col_array->getOffsets(), found_value, col_res->getData(), null_map_data, null_map_item);
        return col_res;
    }

    static ColumnPtr executeGeneric(const ColumnsWithTypeAndName & arguments)
    {
        const auto * col_array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!col_array)
            return nullptr;

        DataTypePtr array_elements_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const DataTypePtr & index_type = arguments[1].type;

        DataTypePtr common_type = getCommonTypeToCompare(array_elements_type, arguments[1].type);
        auto [null_map_data, null_map_item] = getNullMaps(arguments);
        ColumnPtr col_nested = castColumn({ getColumnWithDefaultsUnderNulls(col_array->getDataPtr(), null_map_data, array_elements_type), array_elements_type, "" }, common_type);
        ColumnPtr item_arg = castColumn({ getColumnWithDefaultsUnderNulls(arguments[1].column, null_map_item, index_type), removeLowCardinality(index_type), "" }, common_type);

        auto col_res = ResultColumnType::create();

        if (const auto * item_arg_const = checkAndGetColumn<ColumnConst>(item_arg.get()))
        {
            Impl::Main<ConcreteAction, true>::vector(
                *col_nested,
                col_array->getOffsets(),
                item_arg_const->getDataColumn(),
                col_res->getData(), /// TODO This is wrong.
                null_map_data,
                std::nullopt);
        }
        else
        {
            Impl::Main<ConcreteAction>::vector(
                *col_nested,
                col_array->getOffsets(),
                *item_arg,
                col_res->getData(),
                null_map_data,
                null_map_item);
        }

        return col_res;
    }

    bool skip_null_typed_paths;
};
}
