#pragma once

#include <array>
#include <algorithm>
#include <cstddef>
#include <cstring>
#include <limits>
#include <optional>
#include <type_traits>

#include <Core/Defines.h>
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
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/MapWithMemoryTracking.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalComparison.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/iota.h>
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
    extern const SettingsBool use_variant_default_implementation_for_comparisons;
}

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NO_COMMON_TYPE;
    extern const int NOT_IMPLEMENTED;
}

using NullMap = PaddedPODArray<UInt8>;

/// True when `type` is Dynamic or Variant, at the top level or inside any chain of Tuple wrappers,
/// each of which may be Nullable. Stops at Array/Map on purpose: equality for identical Array/Map
/// types is itself compareAt-based, so descending there could not change the answer. forEachChild
/// cannot express that barrier.
inline bool hasTypeErasingElement(const IDataType & type, bool only_variant = false)
{
    checkStackSize();

    if (isVariant(type) || (isDynamic(type) && !only_variant))
        return true;

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(type.getPtr()).get()))
    {
        for (const auto & element : tuple_type->getElements())
            if (hasTypeErasingElement(*element, only_variant))
                return true;
    }

    return false;
}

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
    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionArrayIndex>(context); }

    FunctionArrayIndex() = default;

    /// A null context is benign: `equals` then resolves with default `ComparisonParams`, so the
    /// relation stays correct and only query settings go unapplied.
    explicit FunctionArrayIndex(ContextPtr context)
        : equals_resolver(FunctionFactory::instance().get("equals", context))
        , context_for_unchecked_equals(context)
        , equals_unwraps_variant(!context || context->getSettingsRef()[Setting::use_variant_default_implementation_for_comparisons])
        , skip_null_typed_paths(context && context->getSettingsRef()[Setting::type_json_skip_null_typed_paths])
    {
    }

    /// Get function name.
    [[nodiscard]] String getName() const override { return name; }

    /// The settings decide what matches for the same arguments, see `IFunctionBase::updateHash`.
    void updateHash(SipHash & hash) const override
    {
        hash.update(skip_null_typed_paths);
        if (!equals_resolver)
            return;

        /// The settings that `equals` captures do not depend on the argument types.
        const ColumnWithTypeAndName argument{nullptr, make_intrusive<DataTypeUInt8>(), ""};
        equals_resolver->build({argument, argument})->updateHash(hash);
    }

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

        return executeArray(arguments, result_type);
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

    [[nodiscard]] ColumnPtr executeInCommonType(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        const auto & element_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const auto common_type = getLeastSupertype(DataTypes{element_type, arguments[1].type});
        const auto common_array_type = make_intrusive<DataTypeArray>(common_type);

        ColumnsWithTypeAndName new_arguments = arguments;
        new_arguments[0].column = castColumn(arguments[0], common_array_type);
        new_arguments[0].type = common_array_type;
        new_arguments[1].column = castColumn(arguments[1], common_type);
        new_arguments[1].type = common_type;

        return executeArrayImpl(new_arguments, result_type);
    }

    /// Sole owner of the array-shaped dispatch, so both entry points (executeImpl and executeMap)
    /// see the same arms in the same order. The Map path normalises cardinality before calling this,
    /// because a Map key cannot be nullable and so cannot use the arm below that assumes it can.
    [[nodiscard]] ColumnPtr executeArray(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        if (auto res = executeErasedEquality(arguments, result_type))
            return res;

        return executeArrayAfterErasedEquality(arguments, result_type);
    }

    /// The arms that answer whenever the erased-equality one declines. Kept separate so that path can
    /// ask them for the rows it leaves undecided without re-entering itself.
    [[nodiscard]] ColumnPtr executeArrayAfterErasedEquality(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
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

    /// The common type of the array element and the needle, with the wrappers that do not affect
    /// which equality relation applies removed.
    static DataTypePtr tryGetDecayedCommonType(const ColumnsWithTypeAndName & arguments)
    {
        const auto * array_type = checkAndGetDataType<DataTypeArray>(arguments[0].type.get());
        if (!array_type)
            return nullptr;

        auto element_type = removeNullable(recursiveRemoveLowCardinality(array_type->getNestedType()));
        auto needle_type = removeNullable(recursiveRemoveLowCardinality(arguments[1].type));

        return tryGetLeastSupertype(DataTypes{element_type, needle_type});
    }

    /// Fold a per-element `equals` result plus both operands' nullness into one match bitmap.
    /// Two NULLs count as equal, per the documented has([NULL], NULL) -> 1 contract; an
    /// indeterminate (NULL) comparison counts as no match.
    static ColumnUInt8::MutablePtr foldEqualityResult(
        const ColumnPtr & equality_result, const IColumn & elements, const IColumn & needles, size_t size)
    {
        auto matches = ColumnUInt8::create(size);
        auto & matches_data = matches->getData();

        auto flat_result = equality_result->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        const auto * nullable_result = checkAndGetColumn<ColumnNullable>(flat_result.get());
        const IColumn & result_values = nullable_result ? nullable_result->getNestedColumn() : *flat_result;

        /// `equals` yields Nullable(Nothing) when no comparison is possible at all (an erased operand
        /// with no compatible alternative and the matching *_throw_on_type_mismatch setting disabled).
        const bool result_is_nothing = result_values.getDataType() == TypeIndex::Nothing;

        for (size_t i = 0; i < size; ++i)
        {
            const bool element_is_null = elements.isNullAt(i);
            const bool needle_is_null = needles.isNullAt(i);

            if (element_is_null || needle_is_null)
                matches_data[i] = element_is_null && needle_is_null;
            else if (result_is_nothing || (nullable_result && nullable_result->isNullAt(i)))
                matches_data[i] = 0;
            else
                matches_data[i] = result_values.getBool(i) ? 1 : 0;
        }

        return matches;
    }

    /// Strip a Nullable wrapper, handing back the null map column so the caller can fold the outer
    /// nullness itself: a wrapper's isNullAt answers about the wrapper, not about a nested NULL.
    /// The caller must keep the returned null map column alive while reading its data.
    static ColumnWithTypeAndName unwrapNullable(const ColumnWithTypeAndName & operand, ColumnPtr & null_map_column)
    {
        auto full_column = operand.column->convertToFullColumnIfConst();
        const auto * nullable_column = checkAndGetColumn<ColumnNullable>(full_column.get());
        if (!nullable_column)
            return operand;

        null_map_column = nullable_column->tryGetNullMapColumnPtr();
        return {nullable_column->getNestedColumnPtr(), removeNullable(operand.type), operand.name};
    }

    /// A column positionally aligned with the original rows, plus a null map marking the rows holding
    /// no value. A null `operand.column` means every row is NULL.
    struct PeeledOperand
    {
        ColumnWithTypeAndName operand;
        ColumnPtr null_map_column;
    };

    /// Whether `row` is marked NULL by `mask`, a null map that may be absent.
    static bool isMasked(const ColumnPtr & mask, size_t row)
    {
        return mask && assert_cast<const ColumnUInt8 &>(*mask).getData()[row];
    }

    /// The null map of `nullable_column` as rows to hide, or nullptr when it hides none, which spares
    /// the readers of the rows from consulting it.
    static ColumnPtr hiddenRowsOf(const ColumnNullable & nullable_column)
    {
        const auto * null_map_column = nullable_column.tryGetNullMapColumn();
        if (!null_map_column)
            return nullptr;
        const auto & null_map = null_map_column->getData();
        if (memoryIsZero(null_map.data(), 0, null_map.size()))
            return nullptr;
        return nullable_column.tryGetNullMapColumnPtr();
    }

    /// The one global discriminator the rows not hidden by `hidden_rows` carry, NULL_DISCRIMINATOR
    /// when they hold only NULLs, or nothing when they disagree.
    static std::optional<ColumnVariant::Discriminator> visibleAlternative(const ColumnVariant & variant_column, const ColumnPtr & hidden_rows)
    {
        const auto & local_discriminators = variant_column.getLocalDiscriminators();
        std::optional<ColumnVariant::Discriminator> alternative;

        for (size_t row = 0, rows = variant_column.size(); row < rows; ++row)
        {
            auto local = local_discriminators[row];
            if (local == ColumnVariant::NULL_DISCRIMINATOR || isMasked(hidden_rows, row))
                continue;

            auto global = variant_column.globalDiscriminatorByLocal(local);
            if (!alternative)
                alternative = global;
            else if (*alternative != global)
                return {};
        }

        return alternative.value_or(ColumnVariant::NULL_DISCRIMINATOR);
    }

    /// Replace a Dynamic/Variant operand by the one concrete alternative it holds, or return nothing
    /// so the caller declines. Mirrors the two fast paths of FunctionVariantAdaptor.
    /// Rows marked in `hidden_rows` are NULL at an outer wrapper level, which decides them on its
    /// own, so the alternative they retain underneath does not count: `nullIf` over a Tuple keeps
    /// the value beneath its NULL, and that value must not make a row look heterogeneous.
    static std::optional<PeeledOperand> tryPeelErased(const ColumnWithTypeAndName & operand, const ColumnPtr & hidden_rows)
    {
        if (!isDynamic(operand.type) && !isVariant(operand.type))
            return {};

        auto full_column = operand.column->convertToFullColumnIfConst();

        const ColumnVariant * variant_column = nullptr;
        DataTypes alternative_types;
        std::optional<ColumnVariant::Discriminator> shared_variant_discriminator;

        if (const auto * dynamic_column = checkAndGetColumn<ColumnDynamic>(full_column.get()))
        {
            variant_column = &dynamic_column->getVariantColumn();
            alternative_types = assert_cast<const DataTypeVariant &>(*dynamic_column->getVariantInfo().variant_type).getVariants();
            shared_variant_discriminator = dynamic_column->getSharedVariantDiscriminator();
        }
        else if (const auto * as_variant = checkAndGetColumn<ColumnVariant>(full_column.get()))
        {
            variant_column = as_variant;
            alternative_types = assert_cast<const DataTypeVariant &>(*operand.type).getVariants();
        }

        if (!variant_column)
            return {};

        /// Every row is NULL: there is no alternative to peel, so the answer comes from the null maps
        /// alone. Comparing anything here would fail, because a Nothing-typed argument is rejected
        /// unless the result is Nothing too.
        if (variant_column->hasOnlyNulls())
            return PeeledOperand{{nullptr, operand.type, operand.name}, ColumnUInt8::create(variant_column->size(), UInt8(1))};

        auto discriminator = variant_column->getGlobalDiscriminatorOfOneNoneEmptyVariant();
        if ((!discriminator || discriminator == shared_variant_discriminator) && hidden_rows)
        {
            auto visible = visibleAlternative(*variant_column, hidden_rows);
            if (!visible)
                return {};

            /// Every row holding a value is hidden, so nullness alone decides them all.
            if (*visible == ColumnVariant::NULL_DISCRIMINATOR)
                return PeeledOperand{{nullptr, operand.type, operand.name}, ColumnUInt8::create(variant_column->size(), UInt8(1))};

            discriminator = *visible;
        }

        if (!discriminator || discriminator == shared_variant_discriminator)
            return {};

        const auto & alternative_type = alternative_types[*discriminator];

        /// Equality for identical Array/Map types is compareAt-based, the very relation the guard
        /// stops at, so peeling into one would reintroduce it behind the guard's back.
        if (hasContainer(*alternative_type))
            return {};

        auto alternative_column = variant_column->getVariantPtrByGlobalDiscriminator(*discriminator);

        if (alternative_column->size() == variant_column->size())
            return PeeledOperand{{alternative_column, alternative_type, operand.name}, nullptr};

        /// The alternative was reported non-empty above, so index 0 below is always in range.
        if (alternative_column->empty())
            return {};

        /// The alternative holds only the rows that selected it, each at its own offset. Indexing by
        /// that offset rather than expanding by a mask avoids assuming the offsets ascend with the
        /// superproject row order, which ColumnVariant::validateState does not check.
        const size_t rows = variant_column->size();
        const auto local_discriminator = variant_column->localDiscriminatorByGlobal(*discriminator);
        const auto & local_discriminators = variant_column->getLocalDiscriminators();
        const auto & alternative_offsets = variant_column->getOffsets();

        auto selector = ColumnUInt64::create(rows);
        auto & selector_data = selector->getData();
        auto null_map = ColumnUInt8::create(rows);
        auto & null_map_data = null_map->getData();

        for (size_t row = 0; row < rows; ++row)
        {
            const bool selected = local_discriminators[row] == local_discriminator;
            null_map_data[row] = !selected;
            /// An unselected row reads no value, so any in-range index does; 0 keeps index() in bounds.
            selector_data[row] = selected ? alternative_offsets[row] : 0;
        }

        auto expanded = alternative_column->index(*selector, rows);

        return PeeledOperand{{std::move(expanded), alternative_type, operand.name}, std::move(null_map)};
    }

    /// The erased column reached by descending `elements` through the Tuple wrappers named by
    /// `path`, or nothing when the column shape does not match the type. Used to read a row's
    /// discriminators at the site the peel will act on. `holder` keeps the returned column alive: a
    /// level of the descent may materialise a temporary, which the caller must outlive.
    /// `hidden_rows` receives the rows a Nullable wrapper on the way marks NULL: that wrapper decides
    /// them, so the alternatives they retain underneath must not count, just as in tryPeelErased.
    static const ColumnVariant * findVariantAtPath(
        const IColumn & elements, const VectorWithMemoryTracking<size_t> & path, ColumnPtr & holder, ColumnPtr & hidden_rows)
    {
        const IColumn * current = &elements;
        auto held = current->getPtr();

        for (size_t position : path)
        {
            held = current->convertToFullColumnIfConst();
            const auto * as_nullable = checkAndGetColumn<ColumnNullable>(held.get());
            if (as_nullable)
            {
                foldNullMapInto(hidden_rows, hiddenRowsOf(*as_nullable));
                held = as_nullable->getNestedColumnPtr();
            }

            const auto * as_tuple = checkAndGetColumn<ColumnTuple>(held.get());
            if (!as_tuple || position >= as_tuple->tupleSize())
                return nullptr;

            held = as_tuple->getColumnPtr(position);
            current = held.get();
        }

        held = current->convertToFullColumnIfConst();
        if (const auto * as_nullable = checkAndGetColumn<ColumnNullable>(held.get()))
            held = as_nullable->getNestedColumnPtr();

        if (const auto * as_dynamic = checkAndGetColumn<ColumnDynamic>(held.get()))
        {
            /// The pointee lives inside the dynamic column, so that is what has to stay alive.
            holder = held;
            return &as_dynamic->getVariantColumn();
        }

        const auto * as_variant = checkAndGetColumn<ColumnVariant>(held.get());
        if (as_variant)
            holder = held;

        return as_variant;
    }

    using ErasedPath = VectorWithMemoryTracking<size_t>;

    /// The paths of Tuple positions leading to every erased type inside `type`; none when `type`
    /// erases nothing. Mirrors hasTypeErasingElement's traversal, including its Array/Map stop.
    static void collectErasedPaths(const IDataType & type, ErasedPath & prefix, VectorWithMemoryTracking<ErasedPath> & paths)
    {
        checkStackSize();

        if (isDynamic(type) || isVariant(type))
        {
            paths.push_back(prefix);
            return;
        }

        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(type.getPtr()).get());
        if (!tuple_type)
            return;

        const auto & elements = tuple_type->getElements();
        for (size_t position = 0; position < elements.size(); ++position)
        {
            prefix.push_back(position);
            collectErasedPaths(*elements[position], prefix, paths);
            prefix.pop_back();
        }
    }

    /// The erased columns of one operand, one per erased position of its type, each kept alive by
    /// the holder at the same index, together with the types of their alternatives and, for a
    /// Dynamic column, the discriminator of its shared variant.
    struct ErasedSites
    {
        VectorWithMemoryTracking<const ColumnVariant *> variants;
        VectorWithMemoryTracking<ColumnPtr> holders;
        VectorWithMemoryTracking<DataTypes> alternative_types;
        VectorWithMemoryTracking<std::optional<ColumnVariant::Discriminator>> shared_variant_discriminators;
        /// The rows a Nullable wrapper above the site marks NULL, or nullptr when there are none.
        VectorWithMemoryTracking<ColumnPtr> hidden_rows;
        /// The sites inside the alternatives of each site that erase again inside, by global
        /// discriminator, found on first use (see nestedSites); nullptr when they cannot be found.
        mutable VectorWithMemoryTracking<MapWithMemoryTracking<ColumnVariant::Discriminator, std::shared_ptr<const ErasedSites>>> nested;
    };

    /// The type reached by descending `type` through the Tuple positions of `path`.
    static DataTypePtr typeAtPath(const DataTypePtr & type, const ErasedPath & path)
    {
        DataTypePtr current = type;
        for (size_t position : path)
            current = assert_cast<const DataTypeTuple &>(*removeNullable(current)).getElement(position);
        return removeNullable(current);
    }

    /// Every erased column inside `column`, or nothing when the column shape does not match `type`
    /// or an erased column is not aligned with the `expected_size` rows of `column`.
    static std::optional<ErasedSites> findErasedSites(const IColumn & column, const DataTypePtr & type, size_t expected_size)
    {
        ErasedPath prefix;
        VectorWithMemoryTracking<ErasedPath> paths;
        collectErasedPaths(*type, prefix, paths);

        ErasedSites sites;
        sites.variants.reserve(paths.size());
        sites.holders.reserve(paths.size());
        sites.alternative_types.reserve(paths.size());
        sites.shared_variant_discriminators.reserve(paths.size());
        sites.hidden_rows.reserve(paths.size());
        sites.nested.resize(paths.size());

        for (const auto & path : paths)
        {
            ColumnPtr holder;
            ColumnPtr hidden_rows;
            const auto * variant_column = findVariantAtPath(column, path, holder, hidden_rows);
            if (!variant_column || variant_column->size() != expected_size)
                return {};

            if (const auto * dynamic_column = checkAndGetColumn<ColumnDynamic>(holder.get()))
            {
                sites.alternative_types.push_back(
                    assert_cast<const DataTypeVariant &>(*dynamic_column->getVariantInfo().variant_type).getVariants());
                sites.shared_variant_discriminators.push_back(dynamic_column->getSharedVariantDiscriminator());
            }
            else
            {
                auto site_type = typeAtPath(type, path);
                const auto * variant_type = typeid_cast<const DataTypeVariant *>(site_type.get());
                if (!variant_type)
                    return {};

                sites.alternative_types.push_back(variant_type->getVariants());
                sites.shared_variant_discriminators.push_back(std::nullopt);
            }

            sites.variants.push_back(variant_column);
            sites.holders.push_back(std::move(holder));
            sites.hidden_rows.push_back(std::move(hidden_rows));
        }

        return sites;
    }

    /// The label of a group of rows that carry the same alternatives, or no_group for a row that
    /// belongs to no group.
    using GroupKey = UInt32;
    static constexpr GroupKey no_group = std::numeric_limits<GroupKey>::max();

    using Positions = VectorWithMemoryTracking<size_t>;
    /// Positions `[first, second)`.
    using PositionRange = std::pair<size_t, size_t>;
    using PositionRanges = VectorWithMemoryTracking<PositionRange>;
    using Alternatives = VectorWithMemoryTracking<ColumnVariant::Discriminator>;

    /// The one global discriminator every one of `positions` carries, NULL_DISCRIMINATOR when they
    /// hold only NULLs, or nothing when they disagree. NULLs are skipped: the peel answers those
    /// from the null maps. So are the positions in `hidden_rows`, NULL at an enclosing wrapper.
    static std::optional<ColumnVariant::Discriminator> rowAlternative(
        const ColumnVariant & variant_column, const Positions & positions, const ColumnPtr & hidden_rows)
    {
        const auto & local_discriminators = variant_column.getLocalDiscriminators();
        std::optional<ColumnVariant::Discriminator> alternative;

        for (size_t position : positions)
        {
            auto local = local_discriminators[position];
            if (local == ColumnVariant::NULL_DISCRIMINATOR || isMasked(hidden_rows, position))
                continue;

            auto global = variant_column.globalDiscriminatorByLocal(local);
            if (!alternative)
                alternative = global;
            else if (*alternative != global)
                return {};
        }

        return alternative.value_or(ColumnVariant::NULL_DISCRIMINATOR);
    }

    /// The one local discriminator every non-NULL one in `[begin, end)` of `local_discriminators` is,
    /// NULL_DISCRIMINATOR when all are NULL, or nothing when they disagree.
    static std::optional<ColumnVariant::Discriminator> uniformLocalDiscriminator(
        const ColumnVariant::DiscriminatorsView & local_discriminators, size_t begin, size_t end)
    {
        size_t position = begin;
        while (position < end && local_discriminators[position] == ColumnVariant::NULL_DISCRIMINATOR)
            ++position;

        if (position == end)
            return ColumnVariant::NULL_DISCRIMINATOR;

        const auto first = local_discriminators[position];
        bool disagree = false;
        for (; position < end; ++position)
        {
            const auto local = local_discriminators[position];
            disagree |= (local != first) & (local != ColumnVariant::NULL_DISCRIMINATOR);
        }

        if (disagree)
            return {};

        return first;
    }

    /// Append to `alternatives` what `positions` carry at every erased site, or return false when
    /// they disagree at any of them. An alternative that erases again inside, such as a
    /// Tuple(Dynamic) held by a Dynamic, is descended into: the peel exposes its erased positions
    /// and must find them uniform as well, which the declared type alone cannot tell.
    static bool appendAlternatives(const ErasedSites & sites, const Positions & positions, Alternatives & alternatives)
    {
        checkStackSize();

        for (size_t site = 0; site < sites.variants.size(); ++site)
        {
            const auto & variant_column = *sites.variants[site];
            const auto & hidden_rows = sites.hidden_rows[site];
            auto alternative = rowAlternative(variant_column, positions, hidden_rows);
            if (!alternative)
                return false;

            alternatives.push_back(*alternative);

            if (*alternative == ColumnVariant::NULL_DISCRIMINATOR || alternative == sites.shared_variant_discriminators[site])
                continue;

            const auto & alternative_type = sites.alternative_types[site][*alternative];
            if (!hasTypeErasingElement(*alternative_type))
                continue;

            const auto * nested_sites = nestedSites(sites, site, *alternative);
            if (!nested_sites)
                return false;

            const auto local_discriminator = variant_column.localDiscriminatorByGlobal(*alternative);
            const auto & local_discriminators = variant_column.getLocalDiscriminators();

            Positions nested_positions;
            nested_positions.reserve(positions.size());
            for (size_t position : positions)
                if (local_discriminators[position] == local_discriminator && !isMasked(hidden_rows, position))
                    nested_positions.push_back(variant_column.offsetAt(position));

            if (!appendAlternatives(*nested_sites, nested_positions, alternatives))
                return false;
        }

        return true;
    }

    /// The erased sites inside the alternative `global` of the site `site` of `sites`, an alternative
    /// erasing again inside, or nullptr when they cannot be found. Found once per alternative, as every
    /// row reaching it asks for the same ones.
    static const ErasedSites * nestedSites(const ErasedSites & sites, size_t site, ColumnVariant::Discriminator global)
    {
        auto & cache = sites.nested[site];
        auto it = cache.find(global);
        if (it == cache.end())
        {
            const auto & alternative_column = sites.variants[site]->getVariantByGlobalDiscriminator(global);
            auto found = findErasedSites(alternative_column, sites.alternative_types[site][global], alternative_column.size());
            it = cache.emplace(global, found ? std::make_shared<const ErasedSites>(std::move(*found)) : nullptr).first;
        }
        return it->second.get();
    }

    /// Like uniformLocalDiscriminator, but skipping the positions set in `hidden_rows` too, which may be nullptr.
    static std::optional<ColumnVariant::Discriminator> uniformVisibleLocalDiscriminator(
        const ColumnVariant::DiscriminatorsView & local_discriminators, const ColumnPtr & hidden_rows, size_t begin, size_t end)
    {
        if (!hidden_rows)
            return uniformLocalDiscriminator(local_discriminators, begin, end);

        const auto & hidden = assert_cast<const ColumnUInt8 &>(*hidden_rows).getData();
        std::optional<ColumnVariant::Discriminator> found;
        for (size_t position = begin; position < end; ++position)
        {
            const auto local = local_discriminators[position];
            if (local == ColumnVariant::NULL_DISCRIMINATOR || hidden[position])
                continue;

            if (!found)
                found = local;
            else if (*found != local)
                return {};
        }

        return found.value_or(ColumnVariant::NULL_DISCRIMINATOR);
    }

    /// Where the column of the alternative `local` keeps the values of the positions `[begin, end)`: a
    /// range, as it keeps them in the order of the rows.
    static PositionRange alternativeRange(
        const ColumnVariant & variant_column, ColumnVariant::Discriminator local, size_t begin, size_t end)
    {
        const auto & local_discriminators = variant_column.getLocalDiscriminators();
        while (begin < end && local_discriminators[begin] != local)
            ++begin;
        while (begin < end && local_discriminators[end - 1] != local)
            --end;

        if (begin == end)
            return {0, 0};
        return {variant_column.offsetAt(begin), variant_column.offsetAt(end - 1) + 1};
    }

    /// appendAlternatives for the positions `[begin, end)`, which reads the discriminators in place
    /// rather than listing the positions, as listing them would cost more than the search itself when
    /// rows match early. The values an alternative erasing again inside holds for these positions are
    /// descended into as a range too, unless some of them are hidden.
    static bool appendAlternativesOfRange(const ErasedSites & sites, size_t begin, size_t end, Alternatives & alternatives)
    {
        checkStackSize();

        for (size_t site = 0; site < sites.variants.size(); ++site)
        {
            const auto & variant_column = *sites.variants[site];
            const auto & hidden_rows = sites.hidden_rows[site];
            const auto & local_discriminators = variant_column.getLocalDiscriminators();

            auto local = uniformVisibleLocalDiscriminator(local_discriminators, hidden_rows, begin, end);
            if (!local)
                return false;

            if (*local == ColumnVariant::NULL_DISCRIMINATOR)
            {
                alternatives.push_back(ColumnVariant::NULL_DISCRIMINATOR);
                continue;
            }

            const auto global = variant_column.globalDiscriminatorByLocal(*local);
            alternatives.push_back(global);

            if (global == sites.shared_variant_discriminators[site] || !hasTypeErasingElement(*sites.alternative_types[site][global]))
                continue;

            const auto * nested_sites = nestedSites(sites, site, global);
            if (!nested_sites)
                return false;

            bool nested_ok = false;
            if (hidden_rows)
            {
                Positions nested_positions;
                for (size_t position = begin; position < end; ++position)
                    if (local_discriminators[position] == *local && !isMasked(hidden_rows, position))
                        nested_positions.push_back(variant_column.offsetAt(position));

                nested_ok = appendAlternatives(*nested_sites, nested_positions, alternatives);
            }
            else
            {
                const auto [nested_begin, nested_end] = alternativeRange(variant_column, *local, begin, end);
                nested_ok = appendAlternativesOfRange(*nested_sites, nested_begin, nested_end, alternatives);
            }

            if (!nested_ok)
                return false;
        }

        return true;
    }

    /// One group label per row, keyed by the alternatives it carries at every erased position of
    /// both sides: a group is only answerable as a whole if every member peels the same way at each
    /// of them, so a Tuple with several erased fields is keyed by all of them and not by the first,
    /// and an alternative erasing again inside is keyed by what it holds there too.
    /// A row whose own elements disagree at some position is labelled no_group, and nothing means no
    /// group formed at all. A side that erases nothing adds nothing to the key, so grouping keys off
    /// whichever side is erased.
    static std::optional<VectorWithMemoryTracking<GroupKey>> groupRowsByAlternative(
        const ColumnArray & array, const DataTypePtr & element_type,
        const IColumn & needle, const DataTypePtr & needle_type)
    {
        const auto & offsets = array.getOffsets();

        auto element_sites = findErasedSites(array.getData(), element_type, array.getData().size());
        if (!element_sites)
            return {};

        auto needle_sites = findErasedSites(needle, needle_type, offsets.size());
        if (!needle_sites)
            return {};

        VectorWithMemoryTracking<GroupKey> labels(offsets.size(), no_group);
        MapWithMemoryTracking<Alternatives, GroupKey> group_keys;
        Alternatives alternatives;

        for (size_t row = 0; row < offsets.size(); ++row)
        {
            alternatives.clear();
            if (!appendAlternativesOfRange(*element_sites, offsets[static_cast<ssize_t>(row) - 1], offsets[row], alternatives)
                || !appendAlternativesOfRange(*needle_sites, row, row + 1, alternatives))
                continue;

            labels[row] = group_keys.try_emplace(alternatives, static_cast<GroupKey>(group_keys.size())).first->second;
        }

        if (group_keys.empty())
            return {};

        return labels;
    }

    /// True when `type` is an Array or Map, at the top level or inside a chain of bare Tuple wrappers.
    /// A Nullable wrapper ends the chain, unlike in hasTypeErasingElement: a container below one is
    /// reached by decomposing, and `equals` decides it exactly as it decides the plain twin.
    static bool hasContainer(const IDataType & type)
    {
        checkStackSize();

        if (isArray(type) || isMap(type))
            return true;

        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
        {
            for (const auto & element : tuple_type->getElements())
                if (hasContainer(*element))
                    return true;
        }

        return false;
    }

    /// Split a Tuple operand into its element columns, or return nothing when it is not a plain
    /// Tuple. A Nullable wrapper is removed by unwrapNullable before this is reached.
    static std::optional<ColumnsWithTypeAndName> tryDecomposeTuple(const ColumnWithTypeAndName & operand)
    {
        auto full_column = operand.column->convertToFullColumnIfConst();
        const auto * tuple_column = checkAndGetColumn<ColumnTuple>(full_column.get());
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(operand.type.get());

        if (!tuple_column || !tuple_type || tuple_column->tupleSize() != tuple_type->getElements().size())
            return {};

        ColumnsWithTypeAndName elements;
        elements.reserve(tuple_column->tupleSize());
        for (size_t i = 0, size = tuple_column->tupleSize(); i < size; ++i)
            elements.emplace_back(tuple_column->getColumnPtr(i), tuple_type->getElement(i), operand.name);

        return elements;
    }

    /// Apply one wrapper level's nullness to an already-computed match bitmap: two NULLs match, a
    /// lone NULL does not. Each level folds its own map, so an outer NULL and a nested one stay
    /// distinguishable.
    static void foldNullMaps(
        PaddedPODArray<UInt8> & matches_data,
        const ColumnWithTypeAndName & elements,
        const ColumnPtr & elements_null_map_column,
        const ColumnWithTypeAndName & needles,
        const ColumnPtr & needles_null_map_column)
    {
        if (!elements_null_map_column && !needles_null_map_column)
            return;

        /// A column may report its own nullness too, so both sources are consulted: pairing a NULL a
        /// wrapper knows about with one only the column knows about must still count as two NULLs.
        for (size_t row = 0; row < matches_data.size(); ++row)
        {
            const bool element_is_null = isNullAtRow(elements.column, elements_null_map_column, row);
            const bool needle_is_null = isNullAtRow(needles.column, needles_null_map_column, row);

            if (element_is_null || needle_is_null)
                matches_data[row] = element_is_null && needle_is_null;
        }
    }

    /// Fold `equals` over `elements` against `needles` into a match bitmap. Nothing means the pair
    /// cannot be compared, so the caller must abandon the call rather than combine a partial result.
    /// Tuples are decomposed here because ColumnTuple has no isNullAt to report a NULL nested in one.
    /// `elements_hidden` and `needles_hidden` mark the rows an enclosing level already found NULL:
    /// that level decides them, so what they hold here must not make a peel decline.
    [[nodiscard]] std::optional<ColumnUInt8::MutablePtr> evaluateElementwiseEquality(
        const ColumnWithTypeAndName & elements,
        const ColumnWithTypeAndName & needles,
        const ColumnPtr & elements_hidden = nullptr,
        const ColumnPtr & needles_hidden = nullptr) const
    {
        checkStackSize();

        /// `equals` then tells the alternatives of a Variant apart. The declared types were checked for one
        /// already, but a Tuple held by a Dynamic may have a Variant field too.
        if (!equals_unwraps_variant && (isVariant(elements.type) || isVariant(needles.type)))
            return {};

        const size_t rows = elements.column->size();

        /// Hold the null map columns for as long as their data is read below.
        ColumnPtr elements_null_map_column;
        ColumnPtr needles_null_map_column;
        auto bare_elements = unwrapNullable(elements, elements_null_map_column);
        auto bare_needles = unwrapNullable(needles, needles_null_map_column);

        /// The rows NULL at this level or at an enclosing one.
        ColumnPtr elements_hidden_here = elements_hidden;
        foldNullMapInto(elements_hidden_here, elements_null_map_column);
        ColumnPtr needles_hidden_here = needles_hidden;
        foldNullMapInto(needles_hidden_here, needles_null_map_column);

        /// Peel before decomposing, so an erased operand holding a Tuple reaches the branch below.
        if (auto peeled_elements = tryPeelErased(bare_elements, elements_hidden_here))
        {
            bare_elements = peeled_elements->operand;
            foldNullMapInto(elements_null_map_column, peeled_elements->null_map_column);
        }
        else if (isDynamic(bare_elements.type) || isVariant(bare_elements.type))
            return {};

        if (auto peeled_needles = tryPeelErased(bare_needles, needles_hidden_here))
        {
            bare_needles = peeled_needles->operand;
            foldNullMapInto(needles_null_map_column, peeled_needles->null_map_column);
        }
        else if (isDynamic(bare_needles.type) || isVariant(bare_needles.type))
            return {};

        /// What the Tuple positions below must ignore: the rows hidden above, plus the rows this
        /// level found NULL, including those the peel just exposed as holding no value.
        foldNullMapInto(elements_hidden_here, elements_null_map_column);
        foldNullMapInto(needles_hidden_here, needles_null_map_column);

        /// A Nothing-typed operand carries no value either, and comparing one is rejected outright
        /// unless the result is Nothing too, so mark it the same way a fully-NULL erased column is.
        markAsAllNull(bare_elements, elements_null_map_column, rows);
        markAsAllNull(bare_needles, needles_null_map_column, rows);

        /// One side holds no value in any row, so nullness alone decides every row. The surviving
        /// side may still report its own nullness positionally, as a LowCardinality dictionary does,
        /// so it is asked here the same way the leaf fold asks it.
        if (!bare_elements.column || !bare_needles.column)
        {
            auto matches = ColumnUInt8::create(rows);
            auto & matches_data = matches->getData();
            for (size_t row = 0; row < rows; ++row)
                matches_data[row] = isNullAtRow(bare_elements.column, elements_null_map_column, row)
                    && isNullAtRow(bare_needles.column, needles_null_map_column, row);
            return matches;
        }

        if (auto element_parts = tryDecomposeTuple(bare_elements))
        {
            if (auto needle_parts = tryDecomposeTuple(bare_needles); needle_parts && element_parts->size() == needle_parts->size()
                    && !element_parts->empty())
            {
                /// A tuple matches iff every position does.
                auto matches = evaluateElementwiseEquality(
                    (*element_parts)[0], (*needle_parts)[0], elements_hidden_here, needles_hidden_here);
                if (!matches)
                    return {};

                auto & matches_data = (*matches)->getData();

                for (size_t i = 1, size = element_parts->size(); i < size; ++i)
                {
                    auto part_matches = evaluateElementwiseEquality(
                        (*element_parts)[i], (*needle_parts)[i], elements_hidden_here, needles_hidden_here);
                    if (!part_matches)
                        return {};

                    const auto & part_matches_data = (*part_matches)->getData();
                    for (size_t row = 0; row < matches_data.size(); ++row)
                        matches_data[row] &= part_matches_data[row];
                }

                foldNullMaps(
                    matches_data, bare_elements, elements_null_map_column, bare_needles, needles_null_map_column);
                return matches;
            }
        }

        /// The positions NULL at this level or an enclosing one are decided by the null maps alone, and
        /// the values they retain need not be comparable with the other side: a `Decimal` kept under
        /// NULL overflows when the needle is scaled to it. So only the remaining positions are compared.
        ColumnPtr hidden_either = elements_hidden_here;
        foldNullMapInto(hidden_either, needles_hidden_here);
        std::optional<IColumn::Filter> compared_filter;
        size_t compared_rows = rows;
        if (hidden_either)
        {
            const auto & hidden_data = assert_cast<const ColumnUInt8 &>(*hidden_either).getData();
            if (!memoryIsZero(hidden_data.data(), 0, hidden_data.size()))
            {
                compared_filter.emplace(rows);
                compared_rows = 0;
                for (size_t row = 0; row < rows; ++row)
                {
                    (*compared_filter)[row] = !hidden_data[row];
                    compared_rows += !hidden_data[row];
                }
            }
        }

        if (compared_filter && compared_rows == 0)
        {
            auto matches = ColumnUInt8::create(rows, UInt8(0));
            foldNullMaps(matches->getData(), bare_elements, elements_null_map_column, bare_needles, needles_null_map_column);
            return matches;
        }

        ColumnWithTypeAndName compared_elements = bare_elements;
        ColumnWithTypeAndName compared_needles = bare_needles;
        if (compared_filter)
        {
            compared_elements.column = bare_elements.column->filter(*compared_filter, compared_rows);
            compared_needles.column = bare_needles.column->filter(*compared_filter, compared_rows);
        }

        ColumnsWithTypeAndName equals_arguments{compared_elements, compared_needles};
        FunctionBasePtr equals_function;
        try
        {
            equals_function = equals_resolver->build(equals_arguments);
        }
        catch (const Exception & e)
        {
            if (!isIncomparableTypesError(e))
                throw;
            return {};
        }

        auto compared_matches = evaluateEqualityOverflowingAsNoMatch(equals_function, compared_elements, compared_needles);
        if (!compared_matches)
            return {};
        auto matches = std::move(*compared_matches);
        if (compared_filter)
        {
            /// Spread the compared positions back; the hidden ones are left for the null maps to decide.
            auto expanded = ColumnUInt8::create(rows, UInt8(0));
            auto & expanded_data = expanded->getData();
            const auto & compared_data = matches->getData();
            for (size_t row = 0, compared = 0; row < rows; ++row)
            {
                if ((*compared_filter)[row])
                {
                    expanded_data[row] = compared_data[compared];
                    ++compared;
                }
            }
            matches = std::move(expanded);
        }
        foldNullMaps(matches->getData(), bare_elements, elements_null_map_column, bare_needles, needles_null_map_column);
        return matches;
    }

    /// The peeled types are not comparable, which the comparison subsystem alone can decide: its
    /// String arms are admitted by type and then converted per value, and a supertype it does accept
    /// may still have no conversion. The caller declines, so the existing dispatch answers exactly as
    /// it does today.
    static bool isIncomparableTypesError(const Exception & e)
    {
        return e.code() == ErrorCodes::NO_COMMON_TYPE || e.code() == ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT
            || e.code() == ErrorCodes::NOT_IMPLEMENTED;
    }

    /// Compare both operands with `equals` and fold the result into a match bitmap. A `Decimal` side
    /// may overflow when the other is scaled to it, as an out-of-range integer needle does. That
    /// depends on the value, not on the types: the overflowing value lies outside the range of the
    /// other side, so it equals nothing there, as the existing dispatch answers too. Only those
    /// positions answer as no match; the others in the block keep the answer of `equals`.
    /// Returns nothing when the types are not comparable, for the caller to decline.
    [[nodiscard]] std::optional<ColumnUInt8::MutablePtr> evaluateEqualityOverflowingAsNoMatch(
        const FunctionBasePtr & equals_function, const ColumnWithTypeAndName & elements, const ColumnWithTypeAndName & needles) const
    {
        const size_t size = elements.column->size();
        try
        {
            return executeEquality(equals_function, elements, needles);
        }
        catch (const Exception & e)
        {
            if (isIncomparableTypesError(e))
                return {};
            if (e.code() != ErrorCodes::DECIMAL_OVERFLOW)
                throw;
        }

        /// Without the overflow check, an overflowing position wraps around and may compare equal by
        /// accident, but a position whose values are equal never overflows: the scaled value equals
        /// the other one, so it fits in its type. So this pass misses no match, and only its matches
        /// are compared again with the check, which leaves the accidental ones to overflow there.
        auto context = context_for_unchecked_equals.lock();
        if (!context)
            return {};
        auto unchecked_context = Context::createCopy(context);
        unchecked_context->setSetting("decimal_check_overflow", Field(false));
        ColumnsWithTypeAndName equals_arguments{elements, needles};
        auto unchecked_equals = FunctionFactory::instance().get("equals", unchecked_context)->build(equals_arguments);

        ColumnUInt8::MutablePtr matches;
        try
        {
            matches = executeEquality(unchecked_equals, elements, needles);
        }
        catch (const Exception & e)
        {
            if (!isIncomparableTypesError(e) && e.code() != ErrorCodes::DECIMAL_OVERFLOW)
                throw;
            return {};
        }

        auto & matches_data = matches->getData();
        IColumn::Filter to_verify(size, UInt8(0));
        size_t verified_rows = 0;
        for (size_t row = 0; row < size; ++row)
        {
            /// Two NULLs match without a comparison.
            if (matches_data[row] && !elements.column->isNullAt(row) && !needles.column->isNullAt(row))
            {
                to_verify[row] = 1;
                ++verified_rows;
            }
        }

        if (verified_rows == 0)
            return matches;

        ColumnWithTypeAndName verified_elements = elements;
        ColumnWithTypeAndName verified_needles = needles;
        verified_elements.column = elements.column->filter(to_verify, verified_rows);
        verified_needles.column = needles.column->filter(to_verify, verified_rows);
        auto verified = evaluateEqualityBisectingOverflow(equals_function, verified_elements, verified_needles, 0, verified_rows);
        if (!verified)
            return {};

        const auto & verified_data = (*verified)->getData();
        for (size_t row = 0, verified_row = 0; row < size; ++row)
        {
            if (to_verify[row])
            {
                matches_data[row] = verified_data[verified_row];
                ++verified_row;
            }
        }
        return matches;
    }

    static ColumnUInt8::MutablePtr executeEquality(
        const FunctionBasePtr & equals_function, const ColumnWithTypeAndName & elements, const ColumnWithTypeAndName & needles)
    {
        const size_t size = elements.column->size();
        ColumnsWithTypeAndName equals_arguments{elements, needles};
        auto equality_result = equals_function->execute(equals_arguments, equals_function->getResultType(), size, /* dry_run = */ false);
        return foldEqualityResult(equality_result, *elements.column, *needles.column, size);
    }

    /// Compare the positions `[begin, end)` with `equals`, splitting the range until the overflowing
    /// positions are alone, which answer as no match. The positions passed here are expected to be
    /// equal, so there are few such splits.
    static std::optional<ColumnUInt8::MutablePtr> evaluateEqualityBisectingOverflow(
        const FunctionBasePtr & equals_function,
        const ColumnWithTypeAndName & elements,
        const ColumnWithTypeAndName & needles,
        size_t begin,
        size_t end)
    {
        const size_t size = end - begin;
        ColumnWithTypeAndName range_elements = elements;
        ColumnWithTypeAndName range_needles = needles;
        if (size != elements.column->size())
        {
            range_elements.column = elements.column->cut(begin, size);
            range_needles.column = needles.column->cut(begin, size);
        }

        try
        {
            return executeEquality(equals_function, range_elements, range_needles);
        }
        catch (const Exception & e)
        {
            if (isIncomparableTypesError(e))
                return {};
            if (e.code() != ErrorCodes::DECIMAL_OVERFLOW)
                throw;
        }

        if (size == 1)
            return ColumnUInt8::create(1, UInt8(0));

        const size_t middle = begin + size / 2;
        auto left = evaluateEqualityBisectingOverflow(equals_function, elements, needles, begin, middle);
        if (!left)
            return {};
        auto right = evaluateEqualityBisectingOverflow(equals_function, elements, needles, middle, end);
        if (!right)
            return {};

        auto & left_data = (*left)->getData();
        const auto & right_data = (*right)->getData();
        left_data.insert(right_data.begin(), right_data.end());
        return left;
    }

    /// Whether one row of an operand holds no value: either a wrapper level said so, or the column
    /// itself reports it. A missing column means the operand holds no value in any row.
    static bool isNullAtRow(const ColumnPtr & column, const ColumnPtr & null_map_column, size_t row)
    {
        if (null_map_column && assert_cast<const ColumnUInt8 &>(*null_map_column).getData()[row])
            return true;

        return !column || column->isNullAt(row);
    }

    /// Drop a Nothing-typed operand's column and mark every row NULL instead, so the fold answers
    /// from the null maps rather than attempting a comparison there.
    static void markAsAllNull(ColumnWithTypeAndName & operand, ColumnPtr & null_map_column, size_t rows)
    {
        if (!operand.column || !isNothing(operand.type))
            return;

        operand.column = nullptr;
        foldNullMapInto(null_map_column, ColumnUInt8::create(rows, UInt8(1)));
    }

    /// Merge a newly-peeled level's null map into the one already collected for this operand.
    /// Both mark absent rows of the same positional space, so a row is NULL if either says so.
    static void foldNullMapInto(ColumnPtr & accumulated, const ColumnPtr & addition)
    {
        if (!addition)
            return;

        if (!accumulated)
        {
            accumulated = addition;
            return;
        }

        auto merged = ColumnUInt8::create(assert_cast<const ColumnUInt8 &>(*accumulated).getData().begin(),
                                         assert_cast<const ColumnUInt8 &>(*accumulated).getData().end());
        auto & merged_data = merged->getData();
        const auto & addition_data = assert_cast<const ColumnUInt8 &>(*addition).getData();
        for (size_t row = 0; row < merged_data.size(); ++row)
            merged_data[row] |= addition_data[row];

        accumulated = std::move(merged);
    }

    /// Reduce a per-element match bitmap to one result per array row.
    [[nodiscard]] ResultColumnPtr foldMatchesPerRow(const PaddedPODArray<UInt8> & matches, ColumnArray::OffsetsView offsets) const
    {
        auto col_result = ResultColumnType::create(offsets.size());
        auto & result_data = col_result->getData();

        ColumnArray::Offset current_offset = 0;
        for (size_t row = 0; row < offsets.size(); ++row)
        {
            ResultType current = 0;
            for (size_t j = 0, array_size = offsets[row] - current_offset; j < array_size; ++j)
            {
                if (!matches[current_offset + j])
                    continue;

                ConcreteAction::apply(current, j);

                if constexpr (!ConcreteAction::resume_execution)
                    break;
            }
            result_data[row] = current;
            current_offset = offsets[row];
        }

        return col_result;
    }

    /// Membership over a type-erasing common type, using the registered `equals` rather than
    /// compareAt, which for such a column orders by variant name before value.
    /// Returns nullptr for every other common type, leaving the existing dispatch untouched.
    [[nodiscard]] ColumnPtr executeErasedEquality(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type) const
    {
        if (!equals_resolver)
            return nullptr;

        auto common_type = tryGetDecayedCommonType(arguments);
        if (!common_type || !hasTypeErasingElement(*common_type))
            return nullptr;

        const auto & array_type = assert_cast<const DataTypeArray &>(*arguments[0].type);
        auto element_type = array_type.getNestedType();
        const auto & needle_type = arguments[1].type;

        /// `equals` then tells apart equal values of different `Variant` alternatives, as the existing dispatch does.
        if (!equals_unwraps_variant
            && (hasTypeErasingElement(*element_type, /*only_variant=*/ true) || hasTypeErasingElement(*needle_type, /*only_variant=*/ true)))
            return nullptr;

        const auto * col_array_const = checkAndGetColumnConstData<ColumnArray>(arguments[0].column.get());
        const auto * col_array = col_array_const ? col_array_const : checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!col_array)
            return nullptr;

        const auto * needle_const = checkAndGetColumn<ColumnConst>(arguments[1].column.get());

        /// Const array and const needle: one evaluation over the single logical array, so the cost
        /// stays proportional to the array length instead of to the row count.
        if (col_array_const && needle_const)
        {
            const auto & elements = col_array->getDataPtr();
            size_t elements_count = elements->size();
            const IColumn::Offsets replicate_offsets(1, elements_count);

            auto matches = evaluateElementwiseEquality(
                {elements, element_type, "elements"},
                {needle_const->getDataColumnPtr()->cloneResized(1)->replicate(replicate_offsets), needle_type, "needle"});
            if (!matches)
                return nullptr;

            ResultType current = 0;
            for (size_t i = 0; i < elements_count; ++i)
            {
                if (!(*matches)->getData()[i])
                    continue;

                ConcreteAction::apply(current, i);

                if constexpr (!ConcreteAction::resume_execution)
                    break;
            }

            return result_type->createColumnConst(arguments[0].column->size(), current);
        }

        if (col_array_const)
            if (auto res = executeErasedEqualityConstArray(arguments, result_type, *col_array, element_type, needle_type))
                return res;

        auto full_array = arguments[0].column->convertToFullColumnIfConst();
        const auto & array = assert_cast<const ColumnArray &>(*full_array);
        auto full_needle = arguments[1].column->convertToFullColumnIfConst();

        if constexpr (!ConcreteAction::resume_execution)
        {
            if (auto res = executeErasedEqualityEarlyExit(array, full_needle, element_type, needle_type))
                return res;
        }

        /// Elements of several alternatives decline as a whole, so do not pay for replicating the needle
        /// over every element first.
        if (!peelSurelyDeclines(array.getData(), element_type, needle_type, nullptr, full_needle.get()))
        {
            if (auto matches = evaluateElementwiseEquality(
                    {array.getDataPtr(), element_type, "elements"},
                    {full_needle->replicate(array.getOffsets()), needle_type, "needle"}))
                return foldMatchesPerRow((*matches)->getData(), array.getOffsets());
        }

        return executeErasedEqualityPerRowGroup(arguments, result_type, array, full_needle, element_type, needle_type);
    }

    /// The variant column inside `column`, a plain Dynamic or Variant column of `type`, with the types of its
    /// alternatives and, for a Dynamic column, the discriminator of its shared variant.
    struct PlainErasedColumn
    {
        const ColumnVariant * variant_column = nullptr;
        DataTypes alternative_types;
        std::optional<ColumnVariant::Discriminator> shared_variant_discriminator;
    };

    static std::optional<PlainErasedColumn> getPlainErasedColumn(const IColumn & column, const DataTypePtr & type)
    {
        PlainErasedColumn result;

        if (const auto * dynamic_column = checkAndGetColumn<ColumnDynamic>(&column))
        {
            result.variant_column = &dynamic_column->getVariantColumn();
            result.alternative_types = assert_cast<const DataTypeVariant &>(*dynamic_column->getVariantInfo().variant_type).getVariants();
            result.shared_variant_discriminator = dynamic_column->getSharedVariantDiscriminator();
        }
        else if (const auto * as_variant = checkAndGetColumn<ColumnVariant>(&column); as_variant && isVariant(type))
        {
            result.variant_column = as_variant;
            result.alternative_types = assert_cast<const DataTypeVariant &>(*type).getVariants();
        }
        else
            return {};

        return result;
    }

    /// Whether peeling takes the alternative `discriminator` as it is: not the shared variant, not a
    /// container, and not one erasing again inside.
    static bool isFlatAlternative(const PlainErasedColumn & erased, ColumnVariant::Discriminator discriminator)
    {
        if (discriminator == erased.shared_variant_discriminator)
            return false;

        const auto & alternative_type = *erased.alternative_types[discriminator];
        return !hasContainer(alternative_type) && !hasTypeErasingElement(alternative_type);
    }

    /// Whether `column`, a plain Dynamic or Variant column, holds values of one alternative only,
    /// which peeling takes as it is (see isFlatAlternative), or one the peel exposes and that is not a
    /// container, such as a Tuple(Dynamic), whose own values peel the same way in every subset of their
    /// rows, or only NULLs. Such a column peels the same way in every subset of its rows: a subset selects a subset of
    /// the alternative's values, and the rows the peel exposes as holding none are hidden below it.
    static bool hasOneAlternativePeelingAlike(const IColumn & column, const DataTypePtr & type)
    {
        auto erased = getPlainErasedColumn(column, type);
        if (!erased)
            return false;

        /// Every subset of a column holding only NULLs holds only NULLs too, which the peel answers from
        /// the null maps alone, as groupPeelsAlike accepts for a group.
        if (erased->variant_column->hasOnlyNulls())
            return true;

        auto discriminator = erased->variant_column->getGlobalDiscriminatorOfOneNoneEmptyVariant();
        if (!discriminator)
            return false;

        if (isFlatAlternative(*erased, *discriminator))
            return true;

        if (discriminator == erased->shared_variant_discriminator)
            return false;

        const auto & alternative_type = erased->alternative_types[*discriminator];
        if (hasContainer(*alternative_type))
            return false;

        return peelsAlikeInEverySubset(erased->variant_column->getVariantByGlobalDiscriminator(*discriminator), alternative_type);
    }

    /// Whether every subset of the rows of `column` peels the same way as all of them: a column of a type
    /// erasing nothing, which is not peeled at all, one hasOneAlternativePeelingAlike accepts, or a Tuple, possibly
    /// Nullable, whose every position is one of these. evaluateElementwiseEquality peels each position of
    /// a Tuple on its own, and a position holding one flat alternative peels into it in every subset,
    /// whatever rows an enclosing Nullable hides.
    static bool peelsAlikeInEverySubset(const IColumn & column, const DataTypePtr & type)
    {
        checkStackSize();

        if (!hasTypeErasingElement(*removeNullable(recursiveRemoveLowCardinality(type))))
            return true;

        const IColumn * bare_column = &column;
        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(bare_column))
            bare_column = &nullable_column->getNestedColumn();

        if (const auto * tuple_column = checkAndGetColumn<ColumnTuple>(bare_column))
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(type).get());
            if (!tuple_type || tuple_column->tupleSize() != tuple_type->getElements().size())
                return false;

            for (size_t i = 0, size = tuple_column->tupleSize(); i < size; ++i)
                if (!peelsAlikeInEverySubset(tuple_column->getColumn(i), tuple_type->getElement(i)))
                    return false;

            return true;
        }

        return hasOneAlternativePeelingAlike(column, type);
    }

    /// Whether the evaluation of `column` against needles of `needle_type` surely declines: `column` is a
    /// plain Dynamic or Variant column holding values of several alternatives, or of the shared variant
    /// only, in the rows no enclosing Nullable hides, or a Tuple, possibly Nullable, with such a position,
    /// compared with a Tuple needle of the same size. evaluateElementwiseEquality decomposes both then,
    /// and a position that declines makes the whole Tuple decline. The rows a Nullable hides are those
    /// the peel ignores (see tryPeelErased), so an alternative they retain does not count. An evaluation
    /// over the whole column can then be skipped, as it would give no answer anyway.
    /// A column holding one alternative the peel exposes, such as a Tuple(Dynamic), is looked into when
    /// `needle_column`, the needles of `needle_type`, peels into a Tuple of the same size as well: the
    /// evaluation decomposes both after peeling, so a position of that alternative declining decides it.
    static bool peelSurelyDeclines(
        const IColumn & column,
        const DataTypePtr & type,
        const DataTypePtr & needle_type,
        ColumnPtr hidden_rows = nullptr,
        const IColumn * needle_column = nullptr)
    {
        checkStackSize();

        const IColumn * bare_column = &column;
        DataTypePtr bare_type = type;
        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(&column))
        {
            bare_column = &nullable_column->getNestedColumn();
            bare_type = removeNullable(type);
            foldNullMapInto(hidden_rows, hiddenRowsOf(*nullable_column));
        }

        if (const auto * tuple_column = checkAndGetColumn<ColumnTuple>(bare_column))
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(bare_type.get());
            const auto * needle_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(needle_type).get());
            const size_t size = tuple_column->tupleSize();
            if (!tuple_type || !needle_tuple_type || tuple_type->getElements().size() != size
                || needle_tuple_type->getElements().size() != size)
                return false;

            const ColumnTuple * needle_tuple_column = nullptr;
            if (needle_column)
            {
                const IColumn * bare_needle_column = needle_column;
                if (const auto * nullable_needle_column = checkAndGetColumn<ColumnNullable>(bare_needle_column))
                    bare_needle_column = &nullable_needle_column->getNestedColumn();
                needle_tuple_column = checkAndGetColumn<ColumnTuple>(bare_needle_column);
                if (needle_tuple_column && needle_tuple_column->tupleSize() != size)
                    needle_tuple_column = nullptr;
            }

            for (size_t i = 0; i < size; ++i)
                if (peelSurelyDeclines(
                        tuple_column->getColumn(i),
                        tuple_type->getElement(i),
                        needle_tuple_type->getElement(i),
                        hidden_rows,
                        needle_tuple_column ? &needle_tuple_column->getColumn(i) : nullptr))
                    return true;

            return false;
        }

        auto erased = getPlainErasedColumn(*bare_column, bare_type);
        if (!erased || erased->variant_column->hasOnlyNulls())
            return false;

        auto discriminator = erased->variant_column->getGlobalDiscriminatorOfOneNoneEmptyVariant();
        if (discriminator && discriminator != erased->shared_variant_discriminator)
        {
            /// The rows an enclosing Nullable hides may hold what makes the alternative decline, which the
            /// peel would then ignore, so look into it only when nothing is hidden.
            if (!needle_column || isFlatAlternative(*erased, *discriminator)
                || (hidden_rows && !memoryIsZero(assert_cast<const ColumnUInt8 &>(*hidden_rows).getData().data(), 0, hidden_rows->size())))
                return false;

            const auto & alternative_type = erased->alternative_types[*discriminator];
            if (!isTuple(alternative_type))
                return false;

            /// The needles must peel into one alternative too, or the evaluation declines on their side.
            const IColumn * peeled_needle_column = needle_column;
            DataTypePtr peeled_needle_type = needle_type;
            if (auto needle_erased = getPlainErasedColumn(*needle_column, needle_type))
            {
                auto needle_discriminator = needle_erased->variant_column->getGlobalDiscriminatorOfOneNoneEmptyVariant();
                if (!needle_discriminator || needle_discriminator == needle_erased->shared_variant_discriminator)
                    return false;
                peeled_needle_column = &needle_erased->variant_column->getVariantByGlobalDiscriminator(*needle_discriminator);
                peeled_needle_type = needle_erased->alternative_types[*needle_discriminator];
            }

            return peelSurelyDeclines(
                erased->variant_column->getVariantByGlobalDiscriminator(*discriminator),
                alternative_type,
                peeled_needle_type,
                nullptr,
                peeled_needle_column);
        }

        if (!hidden_rows)
            return true;

        auto visible = visibleAlternative(*erased->variant_column, hidden_rows);
        return !visible || visible == erased->shared_variant_discriminator;
    }

    using Rows = ColumnUInt64::Container;

    static Rows allRows(size_t size)
    {
        Rows rows(size);
        iota(rows.data(), rows.size(), UInt64(0));
        return rows;
    }

    /// Whether every subset of the rows `group` of `column` peels the same way as all of them,
    /// for a group of groupRowsByAlternative, whose rows carry at most one visible alternative at each
    /// erased site, including the sites an alternative erasing again inside exposes. A column of a type
    /// erasing nothing is not peeled at all. A plain Dynamic or Variant column must hold an alternative
    /// isFlatAlternative accepts, one the peel exposes whose values in the group peel alike in turn,
    /// such as a Tuple(Dynamic), or only NULLs. A Tuple, possibly Nullable, needs this of every
    /// position, since evaluateElementwiseEquality peels each on its own.
    /// Below a Nullable, the rows it hides may retain other alternatives, which a subset of hidden rows
    /// alone would still try to peel into, so every alternative present must be one of these there.
    /// `group` holds the positions of these rows in `column`.
    static bool groupPeelsAlike(
        const IColumn & column, const DataTypePtr & type, const PositionRanges & group, bool below_nullable = false)
    {
        checkStackSize();

        if (!hasTypeErasingElement(*removeNullable(recursiveRemoveLowCardinality(type))))
            return true;

        const IColumn * bare_column = &column;
        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(bare_column))
        {
            bare_column = &nullable_column->getNestedColumn();
            below_nullable |= hiddenRowsOf(*nullable_column) != nullptr;
        }

        if (const auto * tuple_column = checkAndGetColumn<ColumnTuple>(bare_column))
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(type).get());
            if (!tuple_type || tuple_column->tupleSize() != tuple_type->getElements().size())
                return false;

            for (size_t i = 0, size = tuple_column->tupleSize(); i < size; ++i)
                if (!groupPeelsAlike(tuple_column->getColumn(i), tuple_type->getElement(i), group, below_nullable))
                    return false;

            return true;
        }

        auto erased = getPlainErasedColumn(column, type);
        if (!erased)
            return false;

        const auto & variant_column = *erased->variant_column;
        const auto & local_discriminators = variant_column.getLocalDiscriminators();

        /// Calls `callback` with every position of the group, stopping when it returns false.
        auto for_each_position = [&](auto && callback)
        {
            for (const auto & [begin, end] : group)
                for (size_t position = begin; position < end; ++position)
                    if (!callback(position))
                        return;
        };

        /// Whether the values of the group holding the local discriminator `local` peel alike.
        auto alternative_peels_alike = [&](ColumnVariant::Discriminator local)
        {
            const auto global = variant_column.globalDiscriminatorByLocal(local);
            if (isFlatAlternative(*erased, global))
                return true;

            if (global == erased->shared_variant_discriminator)
                return false;

            const auto & alternative_type = erased->alternative_types[global];
            if (hasContainer(*alternative_type))
                return false;

            /// The values of the group within the column of the alternative, which the peel exposes.
            const auto & alternative_column = variant_column.getVariantByLocalDiscriminator(local);
            PositionRanges nested_group;
            nested_group.reserve(group.size());
            for (const auto & [begin, end] : group)
                nested_group.push_back(alternativeRange(variant_column, local, begin, end));

            return groupPeelsAlike(alternative_column, alternative_type, nested_group, below_nullable);
        };

        /// The group carries one alternative here, so its first value tells which.
        if (!below_nullable)
        {
            std::optional<ColumnVariant::Discriminator> first_local;
            for_each_position([&](size_t position)
            {
                if (local_discriminators[position] == ColumnVariant::NULL_DISCRIMINATOR)
                    return true;

                first_local = local_discriminators[position];
                return false;
            });

            return !first_local || alternative_peels_alike(*first_local);
        }

        static constexpr size_t discriminators_count = size_t(std::numeric_limits<ColumnVariant::Discriminator>::max()) + 1;
        std::array<bool, discriminators_count> present{};
        for_each_position([&](size_t position)
        {
            present[local_discriminators[position]] = true;
            return true;
        });

        for (size_t local = 0; local < discriminators_count; ++local)
        {
            if (present[local] && local != ColumnVariant::NULL_DISCRIMINATOR
                && !alternative_peels_alike(static_cast<ColumnVariant::Discriminator>(local)))
                return false;
        }

        return true;
    }

    /// `has` and `indexOf` stop at a row's first match, which the generic search exploits by comparing
    /// one element at a time. Comparing every element at once with `equals` would make an early match
    /// cost as much as an absent one, so the rows are searched in windows of positions doubling in
    /// length, and a row leaves the search at its first match: an early match costs about one
    /// comparison and an absent one about as much as a single pass over the row.
    /// Only taken when every row resolves to the same single alternative as the whole block, so each
    /// window is answered exactly as the whole block would be. Returns nullptr otherwise, or when a
    /// window cannot be compared at all, leaving the call to the eager evaluation.
    [[nodiscard]] ColumnPtr executeErasedEqualityEarlyExit(
        const ColumnArray & array,
        const ColumnPtr & full_needle,
        const DataTypePtr & element_type,
        const DataTypePtr & needle_type) const
    {
        if (!peelsAlikeInEverySubset(array.getData(), element_type) || !peelsAlikeInEverySubset(*full_needle, needle_type))
            return nullptr;

        const size_t rows = array.size();
        auto col_result = ResultColumnType::create(rows, ResultType(0));
        if (!searchInWindows(array, full_needle, element_type, needle_type, allRows(rows), col_result->getData()))
            return nullptr;

        return col_result;
    }

    /// The search of executeErasedEqualityEarlyExit over `pending_rows`, whose answers it
    /// writes to `result_data`, which must hold zeros for them. The caller guarantees that every
    /// subset of these rows peels the same way as all of them. Returns false when a window cannot
    /// be compared; the answers of these rows are then incomplete and must be computed otherwise.
    [[nodiscard]] bool searchInWindows(
        const ColumnArray & array,
        const ColumnPtr & full_needle,
        const DataTypePtr & element_type,
        const DataTypePtr & needle_type,
        Rows pending_rows,
        typename ResultColumnType::Container & result_data) const
    {
        const auto & offsets = array.getOffsets();
        const auto & elements = array.getDataPtr();

        auto element_selector = ColumnUInt64::create();
        auto needle_selector = ColumnUInt64::create();
        auto & element_selector_data = element_selector->getData();
        auto & needle_selector_data = needle_selector->getData();
        /// Where the current window of each pending row ends.
        VectorWithMemoryTracking<size_t> window_ends;

        for (size_t start = 0, length = 1;; start += length, length *= 2)
        {
            element_selector_data.clear();
            needle_selector_data.clear();
            window_ends.clear();

            /// A row leaves the search at its end here, and at its first match below.
            size_t unfinished = 0;
            for (const auto row : pending_rows)
            {
                const size_t row_begin = offsets[static_cast<ssize_t>(row) - 1];
                const size_t row_size = offsets[row] - row_begin;
                if (row_size <= start)
                    continue;

                const size_t window_size = std::min(length, row_size - start);
                for (size_t position = row_begin + start; position < row_begin + start + window_size; ++position)
                {
                    element_selector_data.push_back(position);
                    needle_selector_data.push_back(row);
                }

                window_ends.push_back(element_selector_data.size());
                pending_rows[unfinished] = row;
                ++unfinished;
            }
            pending_rows.resize(unfinished);

            if (pending_rows.empty())
                break;

            const size_t window_elements = element_selector_data.size();
            auto matches = evaluateElementwiseEquality(
                {elements->index(*element_selector, window_elements), element_type, "elements"},
                {full_needle->index(*needle_selector, window_elements), needle_type, "needle"});
            if (!matches)
                return false;

            const auto & matches_data = (*matches)->getData();
            size_t window_begin = 0;
            size_t unmatched = 0;
            for (size_t i = 0; i < pending_rows.size(); ++i)
            {
                const auto row = pending_rows[i];
                size_t position = window_begin;
                while (position < window_ends[i] && !matches_data[position])
                    ++position;

                if (position < window_ends[i])
                {
                    ConcreteAction::apply(result_data[row], start + position - window_begin);
                }
                else
                {
                    pending_rows[unmatched] = row;
                    ++unmatched;
                }
                window_begin = window_ends[i];
            }
            pending_rows.resize(unmatched);
        }

        return true;
    }

    /// `has` and `indexOf` over a constant array, searched in windows of positions doubling in length
    /// like executeErasedEqualityEarlyExit does, so a needle matching early costs about one comparison
    /// instead of one per element. Every row shares the elements, so the rows still searched all take
    /// the same window, which is copied as one contiguous range per row. Only taken when every subset
    /// of the elements peels the same way as all of them. Needles of several alternatives are searched
    /// per alternative, as the grouping of executeErasedEqualityPerRowGroup would split them; the rows
    /// of a group whose windows cannot be compared are set in `undecided`, which must hold zeros, as the
    /// evaluation declines for them however they are batched. Returns false when not taken, or when no
    /// row is answered; `result_data` must then be computed otherwise.
    [[nodiscard]] bool searchConstArrayInWindows(
        const ColumnPtr & elements,
        const ColumnPtr & full_needle,
        const DataTypePtr & element_type,
        const DataTypePtr & needle_type,
        size_t rows_per_batch,
        typename ResultColumnType::Container & result_data,
        IColumn::Filter & undecided) const
    {
        if (!peelsAlikeInEverySubset(*elements, element_type))
            return false;

        if (peelsAlikeInEverySubset(*full_needle, needle_type))
            return searchConstArrayRowsInWindows(elements, full_needle, element_type, needle_type, rows_per_batch, result_data);

        /// The rows of the needle carrying the same alternatives at every erased site, the ones an
        /// alternative erasing again inside exposes included, as groupRowsByAlternative keys them. Every
        /// such group peels the same way in each of its subsets when groupPeelsAlike accepts it.
        const size_t rows = full_needle->size();
        auto needle_sites = findErasedSites(*full_needle, needle_type, rows);
        if (!needle_sites)
            return false;

        MapWithMemoryTracking<Alternatives, size_t> group_indices;
        VectorWithMemoryTracking<ColumnUInt64::MutablePtr> rows_by_group;
        Alternatives alternatives;
        for (size_t row = 0; row < rows; ++row)
        {
            alternatives.clear();
            if (!appendAlternativesOfRange(*needle_sites, row, row + 1, alternatives))
                return false;

            auto [it, inserted] = group_indices.try_emplace(alternatives, rows_by_group.size());
            if (inserted)
                rows_by_group.push_back(ColumnUInt64::create());
            rows_by_group[it->second]->getData().push_back(row);
        }

        /// Every group is checked before any is searched, so a search is not wasted on a block that
        /// is computed otherwise anyway.
        Columns group_needles;
        group_needles.reserve(rows_by_group.size());
        for (const auto & selector : rows_by_group)
        {
            auto group_needle = full_needle->index(*selector, 0);
            if (!groupPeelsAlike(*group_needle, needle_type, {{0, group_needle->size()}}))
                return false;
            group_needles.push_back(std::move(group_needle));
        }

        typename ResultColumnType::Container group_result;
        bool any_group_decided = false;
        for (size_t group = 0; group < rows_by_group.size(); ++group)
        {
            const auto & selector_data = rows_by_group[group]->getData();
            group_result.resize(selector_data.size());
            if (!searchConstArrayRowsInWindows(
                    elements, group_needles[group], element_type, needle_type, rows_per_batch, group_result))
            {
                for (auto row : selector_data)
                    undecided[row] = 1;
                continue;
            }

            any_group_decided = true;
            for (size_t i = 0; i < selector_data.size(); ++i)
                result_data[selector_data[i]] = group_result[i];
        }

        return any_group_decided;
    }

    /// The window search of searchConstArrayInWindows over needles whose every subset peels the same way.
    [[nodiscard]] bool searchConstArrayRowsInWindows(
        const ColumnPtr & elements,
        const ColumnPtr & full_needle,
        const DataTypePtr & element_type,
        const DataTypePtr & needle_type,
        size_t rows_per_batch,
        typename ResultColumnType::Container & result_data) const
    {
        const size_t elements_count = elements->size();
        const size_t rows = full_needle->size();
        IColumn::Offsets window_offsets;

        for (size_t first_row = 0; first_row < rows; first_row += rows_per_batch)
        {
            const size_t batch_rows = std::min(rows_per_batch, rows - first_row);
            auto batch_needle = full_needle->cut(first_row, batch_rows);

            /// The rows of the batch whose search goes on: a row leaves at its first match.
            IColumn::Filter pending(batch_rows, 1);
            size_t pending_rows = batch_rows;
            for (size_t row = 0; row < batch_rows; ++row)
                result_data[first_row + row] = 0;

            for (size_t start = 0, length = 1; start < elements_count && pending_rows != 0; start += length, length *= 2)
            {
                const size_t window_size = std::min(length, elements_count - start);
                auto window = elements->cut(start, window_size);

                auto window_elements = window->cloneEmpty();
                window_elements->reserve(window_size * pending_rows);
                window_offsets.resize(pending_rows);
                for (size_t i = 0; i < pending_rows; ++i)
                {
                    window_elements->insertRangeFrom(*window, 0, window_size);
                    window_offsets[i] = (i + 1) * window_size;
                }

                auto pending_needle = pending_rows == batch_rows ? batch_needle : batch_needle->filter(pending, pending_rows);
                auto matches = evaluateElementwiseEquality(
                    {std::move(window_elements), element_type, "elements"},
                    {pending_needle->replicate(window_offsets), needle_type, "needle"});
                if (!matches)
                    return false;

                const auto & matches_data = (*matches)->getData();
                size_t window_row = 0;
                for (size_t row = 0; row < batch_rows; ++row)
                {
                    if (!pending[row])
                        continue;

                    const size_t window_begin = window_row * window_size;
                    ++window_row;
                    for (size_t j = 0; j < window_size; ++j)
                    {
                        if (!matches_data[window_begin + j])
                            continue;

                        ConcreteAction::apply(result_data[first_row + row], start + j);
                        pending[row] = 0;
                        --pending_rows;
                        break;
                    }
                }
            }
        }

        return true;
    }

    /// Pairs the needles against a constant array in batches, so the temporary stays proportional to a
    /// batch rather than to the row count. A batch whose needles cannot be compared as a whole is
    /// grouped on its own, keeping that bound for the declining case too.
    [[nodiscard]] ColumnPtr executeErasedEqualityConstArray(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        const ColumnArray & col_array,
        const DataTypePtr & element_type,
        const DataTypePtr & needle_type) const
    {
        const auto & elements = col_array.getDataPtr();
        const size_t elements_count = elements->size();
        const size_t rows = arguments[0].column->size();

        if (elements_count == 0 || rows == 0)
            return nullptr;

        const size_t rows_per_batch = std::max<size_t>(1, DEFAULT_BLOCK_SIZE / elements_count);
        if (rows_per_batch >= rows)
            return nullptr;

        auto full_needle = arguments[1].column->convertToFullColumnIfConst();

        auto col_result = ResultColumnType::create(rows);
        auto & result_data = col_result->getData();

        if constexpr (!ConcreteAction::resume_execution)
        {
            IColumn::Filter undecided(rows, 0);
            if (searchConstArrayInWindows(elements, full_needle, element_type, needle_type, rows_per_batch, result_data, undecided))
            {
                /// The rows of a group the evaluation declines for get the answer of the existing dispatch,
                /// as every batch holding them would give them.
                if (countBytesInFilter(undecided) != 0)
                    fillFromExistingDispatch(arguments, result_type, undecided, result_data);
                return col_result;
            }
        }

        ColumnArray::Offsets batch_offsets;
        batch_offsets.reserve(rows_per_batch);

        for (size_t first_row = 0; first_row < rows; first_row += rows_per_batch)
        {
            const size_t batch_rows = std::min(rows_per_batch, rows - first_row);

            /// One array's worth of elements per row, so these offsets both replicate the needles and
            /// describe the row boundaries the matches are folded over.
            batch_offsets.resize(batch_rows);
            for (size_t row = 0; row < batch_rows; ++row)
                batch_offsets[row] = (row + 1) * elements_count;

            auto batch_elements_mutable = elements->cloneEmpty();
            batch_elements_mutable->reserve(elements_count * batch_rows);
            for (size_t row = 0; row < batch_rows; ++row)
                batch_elements_mutable->insertRangeFrom(*elements, 0, elements_count);
            ColumnPtr batch_elements = std::move(batch_elements_mutable);

            auto batch_needle = full_needle->cut(first_row, batch_rows);

            ColumnPtr batch_result;
            if (auto matches = evaluateElementwiseEquality(
                    {batch_elements, element_type, "elements"},
                    {batch_needle->replicate(batch_offsets), needle_type, "needle"}))
            {
                batch_result = foldMatchesPerRow((*matches)->getData(), batch_offsets);
            }
            else
            {
                auto offsets_column = ColumnArray::ColumnOffsets::create(batch_rows);
                offsets_column->getData().assign(batch_offsets);
                auto batch_array = ColumnArray::create(batch_elements, std::move(offsets_column));

                /// The grouping needs the array flattened and the arm below it needs it constant.
                ColumnsWithTypeAndName batch_arguments = arguments;
                batch_arguments[0].column = arguments[0].column->cloneResized(batch_rows);
                batch_arguments[1].column = batch_needle;

                batch_result = executeErasedEqualityPerRowGroup(
                    batch_arguments, result_type, *batch_array, batch_needle, element_type, needle_type);

                if (!batch_result)
                    batch_result = executeArrayAfterErasedEquality(batch_arguments, result_type);

                batch_result = batch_result->convertToFullColumnIfConst();
            }

            const auto & batch_data = assert_cast<const ResultColumnType &>(*batch_result).getData();
            for (size_t row = 0; row < batch_rows; ++row)
                result_data[first_row + row] = batch_data[row];
        }

        return col_result;
    }

    /// Second attempt after a whole-block evaluation declined. A block shares one flattened element
    /// column, so that verdict covers the union of every row's elements; grouping asks it per row
    /// instead. Rows left out keep the answer the existing dispatch gives them.
    [[nodiscard]] ColumnPtr executeErasedEqualityPerRowGroup(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        const ColumnArray & array,
        const ColumnPtr & full_needle,
        const DataTypePtr & element_type,
        const DataTypePtr & needle_type) const
    {
        auto labels = groupRowsByAlternative(array, element_type, *full_needle, needle_type);
        if (!labels)
            return nullptr;

        const size_t rows = array.size();
        auto col_result = ResultColumnType::create(rows, ResultType(0));
        auto & result_data = col_result->getData();
        IColumn::Filter undecided(rows, 1);
        bool any_group_decided = false;

        /// The rows of every group, collected in one pass: labels are dense, from 0 to the number of
        /// groups. Only a block heterogeneous on one of the two sides reaches here: a homogeneous one
        /// was answered above. A group is then built from its own rows, not from a filter over the block.
        VectorWithMemoryTracking<ColumnUInt64::MutablePtr> rows_by_group;
        for (size_t row = 0; row < rows; ++row)
        {
            const GroupKey group_key = (*labels)[row];
            if (group_key == no_group)
                continue;
            while (rows_by_group.size() <= group_key)
                rows_by_group.push_back(ColumnUInt64::create());
            rows_by_group[group_key]->getData().push_back(row);
        }

        /// For `has` and `indexOf`, a group is searched like a block of executeErasedEqualityEarlyExit
        /// when every subset of its rows peels the same way as the whole group (see groupPeelsAlike), on
        /// both sides: a plain erased element, or a Tuple of such positions, holding one flat alternative
        /// across the group at each of them.
        constexpr bool may_search_in_windows = !ConcreteAction::resume_execution;

        for (const auto & selector : rows_by_group)
        {
            const auto & group_rows = selector->getData();
            if (group_rows.empty())
                continue;

            auto group_peels_alike = [&]
            {
                const auto & offsets = array.getOffsets();
                PositionRanges element_ranges;
                PositionRanges needle_ranges;
                element_ranges.reserve(group_rows.size());
                needle_ranges.reserve(group_rows.size());
                for (const auto row : group_rows)
                {
                    element_ranges.emplace_back(offsets[static_cast<ssize_t>(row) - 1], offsets[row]);
                    needle_ranges.emplace_back(row, row + 1);
                }

                return groupPeelsAlike(array.getData(), element_type, element_ranges)
                    && groupPeelsAlike(*full_needle, needle_type, needle_ranges);
            };

            if (may_search_in_windows && group_peels_alike()
                && searchInWindows(array, full_needle, element_type, needle_type, Rows(group_rows.begin(), group_rows.end()), result_data))
            {
                any_group_decided = true;
                for (auto row : group_rows)
                    undecided[row] = 0;
                continue;
            }

            /// A search that gave up midway may have left answers for some of the rows; the evaluation
            /// below overwrites every row of the group, and the fallback every row it leaves undecided.
            /// `index` keeps the rows in their order and reads only the elements of the group's rows.

            auto group_array = array.index(*selector, 0);
            const auto & group = assert_cast<const ColumnArray &>(*group_array);

            auto group_matches = evaluateElementwiseEquality(
                {group.getDataPtr(), element_type, "elements"},
                {full_needle->index(*selector, 0)->replicate(group.getOffsets()), needle_type, "needle"});
            if (!group_matches)
                continue;

            any_group_decided = true;
            auto group_result = foldMatchesPerRow((*group_matches)->getData(), group.getOffsets());

            const auto & group_result_data = group_result->getData();
            for (size_t group_row = 0; group_row < group_rows.size(); ++group_row)
            {
                result_data[group_rows[group_row]] = group_result_data[group_row];
                undecided[group_rows[group_row]] = 0;
            }
        }

        /// Nothing was gained over the whole-block attempt, so leave the call as it was.
        if (!any_group_decided)
            return nullptr;

        /// Rows left over are the ones whose elements disagree, or whose group declined; they must get
        /// exactly the answer the existing dispatch gives them, so it is asked for just those rows.
        if (countBytesInFilter(undecided) != 0)
            fillFromExistingDispatch(arguments, result_type, undecided, result_data);

        return col_result;
    }

    /// Writes to `result_data` the answers the existing dispatch gives to the rows set in `rows_to_fill`.
    void fillFromExistingDispatch(
        const ColumnsWithTypeAndName & arguments,
        const DataTypePtr & result_type,
        const IColumn::Filter & rows_to_fill,
        typename ResultColumnType::Container & result_data) const
    {
        /// Filtering keeps a constant argument constant, which these rows need: for an erased element,
        /// a constant array's elements compare as `Field`s and a materialized one's as columns, and differ.
        auto fallback_arguments = arguments;
        for (auto & argument : fallback_arguments)
            argument.column = argument.column->filter(rows_to_fill, -1);

        auto fallback = executeArrayAfterErasedEquality(fallback_arguments, result_type);
        auto fallback_values = fallback->convertToFullColumnIfConst();
        const auto & fallback_data = assert_cast<const ResultColumnType &>(*fallback_values).getData();

        size_t fallback_row = 0;
        for (size_t row = 0; row < rows_to_fill.size(); ++row)
        {
            if (rows_to_fill[row])
            {
                result_data[row] = fallback_data[fallback_row];
                ++fallback_row;
            }
        }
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

        /// A Map key can never be Nullable, so the dictionary of a LowCardinality key column has no
        /// null entry for executeArrayLowCardinality's index-0 NULL needle convention to name.
        /// Normalise the cardinality away before the dispatch reaches that arm.
        for (auto & argument : arguments_copy)
        {
            argument.column = recursiveRemoveLowCardinality(argument.column);
            argument.type = recursiveRemoveLowCardinality(argument.type);
        }

        return executeArray(arguments_copy, result_type);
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
    static ColumnPtr executeDecimals(const ColumnsWithTypeAndName & arguments)
    {
        const auto * col_array = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!col_array)
            return nullptr;

        const DataTypePtr & element_type = assert_cast<const DataTypeArray &>(*arguments[0].type).getNestedType();
        const DataTypePtr & needle_type = arguments[1].type;
        if (!isDecimal(element_type) || !isDecimal(needle_type) || element_type->equals(*needle_type))
            return nullptr;

        /// Exact: `Decimal256` holds every narrower decimal at the same scale, and `Decimal512` holds every decimal.
        const bool is_512_bit = WhichDataType(element_type).isDecimal512() || WhichDataType(needle_type).isDecimal512();
        auto widen = [is_512_bit](const ColumnPtr & column, const DataTypePtr & type)
        {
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

        DataTypePtr common_type = getLeastSupertype(DataTypes{array_elements_type, arguments[1].type});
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

    /// Null only when default-constructed, i.e. no context was supplied at all; executeErasedEquality
    /// then declines.
    FunctionOverloadResolverPtr equals_resolver;

    /// To compare without the `Decimal` overflow check, see `evaluateEqualityOverflowingAsNoMatch`.
    ContextWeakPtr context_for_unchecked_equals;

    /// Whether `equals` compares the values that `Variant` operands hold, and not the `Variant` values themselves.
    bool equals_unwraps_variant = true;

    bool skip_null_typed_paths = false;
};
}
