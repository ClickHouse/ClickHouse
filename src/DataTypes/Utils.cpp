#include <DataTypes/Utils.h>
#include <Columns/IColumn.h>
#include <Core/DecimalFunctions.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/TypeTree.h>
#include <Formats/FormatSettings.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Core/AccurateComparison.h>
#include <Common/DateLUTImpl.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <Functions/castTypeToEither.h>
#include <base/TypeList.h>

#include <algorithm>
#include <bit>

namespace DB
{

namespace
{

/// The stored integer of a decimal is bounded by its native type, not by the declared precision.
std::pair<Int512, Int512> decimalNativeRange(TypeIndex type)
{
    switch (type)
    {
        case TypeIndex::Decimal32:
            return {std::numeric_limits<Int32>::min(), std::numeric_limits<Int32>::max()};
        case TypeIndex::Decimal64:
            return {std::numeric_limits<Int64>::min(), std::numeric_limits<Int64>::max()};
        case TypeIndex::Decimal128:
            return {std::numeric_limits<Int128>::min(), std::numeric_limits<Int128>::max()};
        case TypeIndex::Decimal256:
            return {std::numeric_limits<Int256>::min(), std::numeric_limits<Int256>::max()};
        case TypeIndex::Decimal512:
            return {std::numeric_limits<Int512>::min(), std::numeric_limits<Int512>::max()};
        default:
            break;
    }
    UNREACHABLE();
}

}

bool canBeSafelyCast(const DataTypePtr & from_type, const DataTypePtr & to_type)
{
    auto from_which_type = WhichDataType(from_type->getTypeId());
    bool to_type_was_nullable = isNullableOrLowCardinalityNullable(to_type);
    auto to_type_unwrapped = removeNullable(removeLowCardinality(to_type));

    if (from_type->equals(*to_type_unwrapped))
        return true;

    auto to_which_type = WhichDataType(to_type_unwrapped->getTypeId());

    switch (from_which_type.idx)
    {
        case TypeIndex::UInt8:
        case TypeIndex::UInt16:
        case TypeIndex::UInt32:
        case TypeIndex::UInt64:
        case TypeIndex::UInt128:
        case TypeIndex::UInt256:
        case TypeIndex::UInt512:
        {
            if (to_which_type.isUInt() &&
                to_type_unwrapped->getSizeOfValueInMemory() >= from_type->getSizeOfValueInMemory())
                return true;

            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Int8:
        case TypeIndex::Int16:
        case TypeIndex::Int32:
        case TypeIndex::Int64:
        case TypeIndex::Int128:
        case TypeIndex::Int256:
        case TypeIndex::Int512:
        {
            if (to_which_type.isInt() &&
                to_type_unwrapped->getSizeOfValueInMemory() >= from_type->getSizeOfValueInMemory())
                return true;

            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::BFloat16:
        {
            if (to_which_type.isFloat32() || to_which_type.isFloat64() || to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Float32:
        {
            if (to_which_type.isFloat64() || to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Float64:
        case TypeIndex::Date:
        case TypeIndex::Date32:
        case TypeIndex::DateTime:
        case TypeIndex::DateTime64:
        case TypeIndex::Time:
        case TypeIndex::Time64:
        case TypeIndex::FixedString:
        case TypeIndex::Enum8:
        case TypeIndex::Enum16:
        case TypeIndex::IPv6:
        {
            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Decimal32:
        case TypeIndex::Decimal64:
        case TypeIndex::Decimal128:
        case TypeIndex::Decimal256:
        case TypeIndex::Decimal512:
        {
            if (to_which_type.isDecimal())
            {
                auto from_type_decimal_precision = getDecimalPrecision(*from_type);
                auto to_type_decimal_precision = getDecimalPrecision(*to_type_unwrapped);
                if (from_type_decimal_precision > to_type_decimal_precision)
                    return false;

                auto from_type_decimal_scale = getDecimalScale(*from_type);
                auto to_type_decimal_scale = getDecimalScale(*to_type_unwrapped);
                if (from_type_decimal_scale > to_type_decimal_scale)
                    return false;

                auto [from_min, from_max] = decimalNativeRange(from_which_type.idx);
                auto [to_min, to_max] = decimalNativeRange(to_which_type.idx);
                Int512 multiplier = DecimalUtils::scaleMultiplier<Int512>(to_type_decimal_scale - from_type_decimal_scale);
                return from_max <= to_max / multiplier && from_min >= to_min / multiplier;
            }

            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::UUID:
        {
            if (to_which_type.isUInt128() || to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::IPv4:
        {
            if (to_which_type.isUInt32() || to_which_type.isUInt64() || to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Nullable:
        {
            if (to_type_was_nullable)
            {
                const auto & from_type_nullable = assert_cast<const DataTypeNullable &>(*from_type);
                return canBeSafelyCast(from_type_nullable.getNestedType(), to_type_unwrapped);
            }

            /// A NULL value has no representation in a non-nullable type, `String` included:
            /// `SELECT accurateCast(NULL, 'String')` throws `CANNOT_CONVERT_TYPE`.
            return false;
        }
        case TypeIndex::LowCardinality:
        {
            /// The target keeps its nullability here, because a Nullable dictionary type needs a target
            /// that can hold a NULL. Stripping only LowCardinality leaves the unwrapped target the same.
            const auto & from_type_low_cardinality = assert_cast<const DataTypeLowCardinality &>(*from_type);
            return canBeSafelyCast(from_type_low_cardinality.getDictionaryType(), removeLowCardinality(to_type));
        }
        case TypeIndex::Array:
        {
            if (to_which_type.isArray())
            {
                const auto & from_type_array = assert_cast<const DataTypeArray &>(*from_type);
                const auto & to_type_array = assert_cast<const DataTypeArray &>(*to_type_unwrapped);
                return canBeSafelyCast(from_type_array.getNestedType(), to_type_array.getNestedType());
            }

            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Map:
        {
            if (to_which_type.isMap())
            {
                const auto & from_type_map = assert_cast<const DataTypeMap &>(*from_type);
                const auto & to_type_map = assert_cast<const DataTypeMap &>(*to_type_unwrapped);
                if (!canBeSafelyCast(from_type_map.getKeyType(), to_type_map.getKeyType()))
                    return false;

                if (!canBeSafelyCast(from_type_map.getValueType(), to_type_map.getValueType()))
                    return false;

                return true;
            }

            if (to_which_type.isArray())
            {
                // Map nested type is Array(Tuple(key_type, value_type))
                const auto & from_type_map = assert_cast<const DataTypeMap &>(*from_type);
                const auto & to_type_array = assert_cast<const DataTypeArray &>(*to_type_unwrapped);
                const auto * to_type_nested_tuple_type = typeid_cast<const DataTypeTuple *>(to_type_array.getNestedType().get());
                if (!to_type_nested_tuple_type)
                    return false;

                const auto & to_type_tuple_elements = to_type_nested_tuple_type->getElements();
                if (to_type_tuple_elements.size() != 2)
                    return false;

                if (!canBeSafelyCast(from_type_map.getKeyType(), to_type_tuple_elements[0]))
                    return false;

                if (!canBeSafelyCast(from_type_map.getValueType(), to_type_tuple_elements[1]))
                    return false;

                return true;
            }

            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Tuple:
        {
            if (to_which_type.isTuple())
            {
                const auto & from_type_tuple = assert_cast<const DataTypeTuple &>(*from_type);
                const auto & to_type_tuple = assert_cast<const DataTypeTuple &>(*to_type_unwrapped);

                const auto & from_tuple_type_elements = from_type_tuple.getElements();
                const auto & to_tuple_type_elements = to_type_tuple.getElements();

                size_t lhs_type_elements_size = from_tuple_type_elements.size();
                if (lhs_type_elements_size != to_tuple_type_elements.size())
                    return false;

                for (size_t i = 0; i < lhs_type_elements_size; ++i)
                    if (!canBeSafelyCast(from_tuple_type_elements[i], to_tuple_type_elements[i]))
                        return false;

                return true;
            }

            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::QBit:
            return to_which_type.isQBit();
        case TypeIndex::Object:
        {
            if (to_which_type.isString())
                return true;

            return false;
        }
        case TypeIndex::Variant:
        case TypeIndex::Dynamic:
            /// Both encode a NULL via NULL_DISCRIMINATOR, so only a target that can hold one is safe.
            return to_type_was_nullable && to_which_type.isString();
        case TypeIndex::String:
        case TypeIndex::Set:
        case TypeIndex::Interval:
        case TypeIndex::Function:
        case TypeIndex::AggregateFunction:
        case TypeIndex::Nothing:
        case TypeIndex::JSONPaths:
            return false;
    }

    return true;
}

bool conversionPreservesOrder(const IDataType & from, const IDataType & to)
{
    if (from.equals(to))
        return true;

    const WhichDataType which_from(from);
    const WhichDataType which_to(to);

    /// An `Enum` is `static_cast` to the target's field type, so the order survives only when that
    /// mapping is the identity: the target must agree on the values AND be wide enough not to
    /// truncate, which `contains` does not check. An unsigned target keeps every value as is only
    /// when none of them is negative. An unmatched `to` falls through to the unwrapping.
    if (const auto * from_enum = dynamic_cast<const IDataTypeEnum *>(&from))
    {
        if (const auto * to_enum = dynamic_cast<const IDataTypeEnum *>(&to))
        {
            if (from.getSizeOfValueInMemory() <= to.getSizeOfValueInMemory() && to_enum->contains(*from_enum))
                return true;
        }
        /// Check the target is an integer before asking its size: `getSizeOfValueInMemory` throws
        /// for types without a fixed size, such as `Nullable`, which the unwrapping below handles.
        else if ((which_to.isInt() || which_to.isUInt()) && from.getSizeOfValueInMemory() <= to.getSizeOfValueInMemory())
        {
            if (which_to.isInt())
                return true;

            if (which_to.isUInt() && to.getName() != "Bool")
            {
                auto has_negative = [](const auto & values)
                {
                    return std::any_of(values.begin(), values.end(), [](const auto & value) { return value.second < 0; });
                };
                if (const auto * enum8 = typeid_cast<const DataTypeEnum8 *>(&from); enum8 && !has_negative(enum8->getValues()))
                    return true;
                if (const auto * enum16 = typeid_cast<const DataTypeEnum16 *>(&from); enum16 && !has_negative(enum16->getValues()))
                    return true;
            }
        }
    }

    /// Widening an integer keeps the order when the signedness is preserved or the target is
    /// signed, mirroring `ToNumberMonotonicity`'s expansion branch. An equal width can flip the
    /// sign bit and a narrowing wraps, so both stay refused. `isInteger` covers the wide types as
    /// well: `getLeastSupertype` derives `Int128`/`UInt128`/`Int256`/`UInt256` for an ordinary
    /// column-list-less `Merge` over mixed integer widths, and those casts are just as injective.
    if (which_from.isInteger() && which_to.isInteger()
        && from.getSizeOfValueInMemory() < to.getSizeOfValueInMemory()
        && (from.isValueRepresentedByUnsignedInteger() == to.isValueRepresentedByUnsignedInteger()
            || !to.isValueRepresentedByUnsignedInteger()))
        return true;

    /// Exact widenings: every source value is representable in the target and the mapping is strictly
    /// monotonic, so both the order and the distinctness survive.
    ///   - `Float32` to `Float64`: every `Float32` is a `Float64`.
    ///   - `Date` to `Date32`: the same day number in a wider integer.
    ///   - `DateTime` to `DateTime64`: the seconds are multiplied by `10^scale`; the largest `DateTime`
    ///     (2106) at the largest scale (9) is about 4.3e18 and fits an `Int64`.
    ///   - `Decimal(P1, S1)` to `Decimal(P2, S2)` with `S2 >= S1` and `P2 - S2 >= P1 - S1`: the value is
    ///     multiplied by `10^(S2 - S1)` and the integer part is not narrowed, so nothing overflows.
    ///     A smaller target scale rounds, which collapses distinct values.
    ///   - `FixedString(N)` to `String`: the cast trims the trailing zero bytes, which is still strictly
    ///     monotonic on a fixed length. Two distinct fixed strings differ at some byte; the one holding
    ///     the smaller byte there is the smaller value, and trimming only removes zero bytes - the
    ///     minimum - from the end, so it can neither change that first difference nor make the trimmed
    ///     value the prefix of the other unless it was already the smaller one.
    if (which_from.isFloat32() && which_to.isFloat64())
        return true;
    if (which_from.isDate() && which_to.isDate32())
        return true;
    if (which_from.isDateTime() && which_to.isDateTime64())
        return true;
    if (which_from.isDecimal() && which_to.isDecimal())
        return getDecimalScale(from) <= getDecimalScale(to)
            && getDecimalPrecision(from) - getDecimalScale(from) <= getDecimalPrecision(to) - getDecimalScale(to);
    if (which_from.isFixedString() && which_to.isString())
        return true;

    /// `ColumnLowCardinality::compareAt` compares through the dictionary, so a `LowCardinality`
    /// column orders exactly like its nested type. The wrapper is therefore stripped from either
    /// side; it never nests, so the stripped side is not `LowCardinality` again.
    const auto * from_lc = typeid_cast<const DataTypeLowCardinality *>(&from);
    const auto * to_lc = typeid_cast<const DataTypeLowCardinality *>(&to);
    if (from_lc || to_lc)
        return conversionPreservesOrder(
            from_lc ? *from_lc->getDictionaryType() : from, to_lc ? *to_lc->getDictionaryType() : to);

    /// Keeping or adding nullability moves no value: no NULL appears and every non-NULL keeps its
    /// place, so only the nested pair matters. Removing it falls through, because a nullable value
    /// then has to become a concrete one and NULL placement changes.
    if (const auto * to_nullable = typeid_cast<const DataTypeNullable *>(&to))
    {
        const auto * from_nullable = typeid_cast<const DataTypeNullable *>(&from);
        return conversionPreservesOrder(from_nullable ? *from_nullable->getNestedType() : from, *to_nullable->getNestedType());
    }

    /// `ColumnArray::compareAt` compares elementwise then by length, so a strictly monotonic element
    /// conversion orders arrays the same way. Both sides must be `Array`: wrapping or unwrapping one
    /// changes what is compared. `Tuple` and `Map` need their own analysis and stay refused.
    const auto * from_array = typeid_cast<const DataTypeArray *>(&from);
    const auto * to_array = typeid_cast<const DataTypeArray *>(&to);
    if (from_array && to_array)
        return conversionPreservesOrder(*from_array->getNestedType(), *to_array->getNestedType());

    return false;
}

bool comparesStringWithEnum(const DataTypePtr & string_side, const DataTypePtr & enum_side)
{
    const auto string_type = removeLowCardinalityAndNullable(string_side);
    const auto enum_type = removeLowCardinalityAndNullable(enum_side);

    const auto * string_tuple = typeid_cast<const DataTypeTuple *>(string_type.get());
    const auto * enum_tuple = typeid_cast<const DataTypeTuple *>(enum_type.get());
    if (string_tuple && enum_tuple)
    {
        const auto & string_elements = string_tuple->getElements();
        const auto & enum_elements = enum_tuple->getElements();
        if (string_elements.size() != enum_elements.size())
            return false;
        for (size_t i = 0; i < string_elements.size(); ++i)
            if (comparesStringWithEnum(string_elements[i], enum_elements[i]))
                return true;
        return false;
    }

    /// A `Dynamic` or a `Variant` may hold a string in `string_side` or an `Enum` in `enum_side`,
    /// also in a tuple aligned with a tuple on the other side.
    const bool string_carrier = isDynamic(string_type) || isVariant(string_type);
    const bool enum_carrier = isDynamic(enum_type) || isVariant(enum_type);
    if (string_carrier && enum_tuple)
    {
        for (const auto & element : enum_tuple->getElements())
            if (comparesStringWithEnum(string_type, element))
                return true;
        return false;
    }
    if (enum_carrier && string_tuple)
    {
        for (const auto & element : string_tuple->getElements())
            if (comparesStringWithEnum(element, enum_type))
                return true;
        return false;
    }

    return (string_carrier || isStringOrFixedString(string_type)) && (enum_carrier || isEnum(enum_type));
}

namespace
{

bool isEnumOrStringCarrier(const DataTypePtr & type)
{
    return isDynamic(type) || isVariant(type);
}

/// A `Map` compares as the array of its key-value tuples.
DataTypePtr comparedShape(const DataTypePtr & type)
{
    auto shape = removeLowCardinalityAndNullable(type);
    if (const auto * map = typeid_cast<const DataTypeMap *>(shape.get()))
        return map->getNestedType();
    return shape;
}

bool containsEnumOrString(const DataTypePtr & type)
{
    const auto shape = comparedShape(type);
    if (isEnum(shape) || isStringOrFixedString(shape) || isEnumOrStringCarrier(shape))
        return true;
    if (const auto * array = typeid_cast<const DataTypeArray *>(shape.get()))
        return containsEnumOrString(array->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(shape.get()))
        return std::ranges::any_of(tuple->getElements(), containsEnumOrString);
    return false;
}

}

bool mixesEnumAndString(const DataTypePtr & left, const DataTypePtr & right)
{
    const auto left_shape = comparedShape(left);
    const auto right_shape = comparedShape(right);

    /// A `Dynamic` or a `Variant` can hold an `Enum` or a string of any shape.
    if (isEnumOrStringCarrier(left_shape) || isEnumOrStringCarrier(right_shape))
        return containsEnumOrString(left_shape) && containsEnumOrString(right_shape);

    const auto * left_array = typeid_cast<const DataTypeArray *>(left_shape.get());
    const auto * right_array = typeid_cast<const DataTypeArray *>(right_shape.get());
    if (left_array && right_array)
        return mixesEnumAndString(left_array->getNestedType(), right_array->getNestedType());

    const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left_shape.get());
    const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right_shape.get());
    if (left_tuple && right_tuple)
    {
        const auto & left_elements = left_tuple->getElements();
        const auto & right_elements = right_tuple->getElements();
        if (left_elements.size() != right_elements.size())
            return false;
        for (size_t i = 0; i < left_elements.size(); ++i)
            if (mixesEnumAndString(left_elements[i], right_elements[i]))
                return true;
        return false;
    }

    return (isEnum(left_shape) && isStringOrFixedString(right_shape)) || (isStringOrFixedString(left_shape) && isEnum(right_shape));
}

bool mixesEnumAndStringInArray(const DataTypePtr & left, const DataTypePtr & right)
{
    const auto left_shape = comparedShape(left);
    const auto right_shape = comparedShape(right);

    const auto * left_array = typeid_cast<const DataTypeArray *>(left_shape.get());
    const auto * right_array = typeid_cast<const DataTypeArray *>(right_shape.get());
    if (left_array && right_array)
        return mixesEnumAndString(left_array->getNestedType(), right_array->getNestedType());

    const auto * left_tuple = typeid_cast<const DataTypeTuple *>(left_shape.get());
    const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right_shape.get());
    if (left_tuple && right_tuple)
    {
        const auto & left_elements = left_tuple->getElements();
        const auto & right_elements = right_tuple->getElements();
        if (left_elements.size() != right_elements.size())
            return false;
        for (size_t i = 0; i < left_elements.size(); ++i)
            if (mixesEnumAndStringInArray(left_elements[i], right_elements[i]))
                return true;
    }

    return false;
}

DataTypePtr tryGetNumberTypeOfColumn(const IDataType & type)
{
    DataTypePtr number_type;
    callOnBasicType<void, /*_int=*/true, /*_float=*/true, /*_decimal=*/false, /*_datetime=*/false>(
        type.createColumn()->getDataType(),
        [&](const auto & types)
        {
            number_type = make_intrusive<DataTypeNumber<typename std::decay_t<decltype(types)>::RightType>>();
            return true;
        });

    return number_type;
}

namespace
{

using IntegerTypes = TypeList<
    DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64, DataTypeUInt128, DataTypeUInt256, DataTypeUInt512,
    DataTypeInt8, DataTypeInt16, DataTypeInt32, DataTypeInt64, DataTypeInt128, DataTypeInt256, DataTypeInt512>;
using FloatTypes = TypeList<DataTypeBFloat16, DataTypeFloat32, DataTypeFloat64>;

template <typename DataType>
auto getNumber(const IColumn & column, size_t n)
{
    return assert_cast<const ColumnVector<typename DataType::FieldType> &>(column).getData()[n];
}

/// The conversion is exact for all floating point types.
template <typename T>
Float64 toFloat64(T value)
{
    if constexpr (std::is_same_v<T, BFloat16>)
        return static_cast<Float64>(static_cast<Float32>(value));
    else
        return static_cast<Float64>(value);
}

/// Empty if a type is not an integer.
std::optional<bool> isSameInteger(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m)
{
    std::optional<bool> result;
    castTypeToEither(IntegerTypes{}, &lhs_type, [&]<typename LhsType>(const LhsType &)
    {
        return castTypeToEither(IntegerTypes{}, &rhs_type, [&]<typename RhsType>(const RhsType &)
        {
            result = accurate::equalsOp(getNumber<LhsType>(lhs, n), getNumber<RhsType>(rhs, m));
            return true;
        });
    });
    return result;
}

/// Empty if a type is not a floating point type.
std::optional<bool> isSameFloat(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m)
{
    std::optional<bool> result;
    castTypeToEither(FloatTypes{}, &lhs_type, [&]<typename LhsType>(const LhsType &)
    {
        return castTypeToEither(FloatTypes{}, &rhs_type, [&]<typename RhsType>(const RhsType &)
        {
            const auto lhs_value = getNumber<LhsType>(lhs, n);
            const auto rhs_value = getNumber<RhsType>(rhs, m);
            if constexpr (std::is_same_v<LhsType, RhsType>)
            {
                using Bits = std::conditional_t<sizeof(lhs_value) == 8, UInt64, std::conditional_t<sizeof(lhs_value) == 4, UInt32, UInt16>>;
                static_assert(sizeof(Bits) == sizeof(lhs_value));
                result = std::bit_cast<Bits>(lhs_value) == std::bit_cast<Bits>(rhs_value);
            }
            else
            {
                /// The conversion of a NaN can change its payload, e.g. it makes a signaling NaN quiet.
                const Float64 lhs_float64 = toFloat64(lhs_value);
                const Float64 rhs_float64 = toFloat64(rhs_value);
                result = !isNaN(lhs_float64) && !isNaN(rhs_float64) && std::bit_cast<UInt64>(lhs_float64) == std::bit_cast<UInt64>(rhs_float64);
            }
            return true;
        });
    });
    return result;
}


/// Whether the aggregate function states in row `n` of `lhs` and in row `m` of `rhs` are the same. `compareAt` cannot compare them,
/// but the same serialized state is the same state. The same state can also be serialized in other ways, e.g. a hash table in
/// another order, so other serialized states are not known to be other states.
std::optional<bool> isSameAggregateState(const ColumnAggregateFunction & lhs, size_t n, const ColumnAggregateFunction & rhs, size_t m)
{
    WriteBufferFromOwnString lhs_state;
    lhs.getAggregateFunction()->serialize(lhs.getData()[n], lhs_state);
    WriteBufferFromOwnString rhs_state;
    rhs.getAggregateFunction()->serialize(rhs.getData()[m], rhs_state);
    if (lhs_state.str() == rhs_state.str())
        return true;
    return std::nullopt;
}

}

namespace
{

/// The time zones of the `DateTime` and `DateTime64` types in `type` without an explicit time zone, in the order of the type tree.
std::vector<std::string_view> getImplicitTimeZones(const IDataType & type)
{
    std::vector<std::string_view> result;
    forEachInTypeTree(type, [&](const IDataType & element)
    {
        const TimezoneMixin * time_zone = nullptr;
        if (const auto * date_time = typeid_cast<const DataTypeDateTime *>(&element))
            time_zone = date_time;
        else if (const auto * date_time64 = typeid_cast<const DataTypeDateTime64 *>(&element))
            time_zone = date_time64;

        if (time_zone && !time_zone->hasExplicitTimeZone())
            result.push_back(time_zone->getTimeZone().getTimeZone());
    });
    return result;
}

}

bool haveSameImplicitTimeZones(const IDataType & lhs, const IDataType & rhs)
{
    return getImplicitTimeZones(lhs) == getImplicitTimeZones(rhs);
}

bool hasImplicitTimeZoneOtherThan(const IDataType & type, std::string_view time_zone)
{
    return std::ranges::any_of(getImplicitTimeZones(type), [&](std::string_view implicit_time_zone) { return implicit_time_zone != time_zone; });
}

bool isSameTypeWithTimeZones(const IDataType & lhs, const IDataType & rhs)
{
    return isSameType(lhs, rhs) && haveSameImplicitTimeZones(lhs, rhs);
}

namespace
{

std::optional<bool> tryIsSameValueImpl(
    const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m, bool decoded);

/// A value of `Dynamic` or of a path of `JSON` with its type.
struct DynamicValue
{
    DataTypePtr type;
    /// Holds the column of a decoded value.
    ColumnPtr holder;
    const IColumn * column = nullptr;
    size_t row = 0;
    /// The value is decoded from the binary form, with its type.
    bool decoded = false;
};

/// Decodes a value from the binary form of the shared variant of `Dynamic` and of the shared data of `JSON`: the type, then the value.
DynamicValue decodeDynamicValue(std::string_view data)
{
    ReadBufferFromMemory buf(data);
    DynamicValue result;
    result.type = decodeDataType(buf);
    auto column = result.type->createColumn();
    result.type->getDefaultSerialization()->deserializeBinary(*column, buf, getDefaultFormatSettings());
    result.column = column.get();
    result.holder = std::move(column);
    result.decoded = true;
    return result;
}

/// The value in row `n` of a `Dynamic` column, empty for NULL.
std::optional<DynamicValue> getDynamicValue(const ColumnDynamic & column, size_t n)
{
    const auto & variant = column.getVariantColumn();
    const auto discriminator = variant.globalDiscriminatorAt(n);
    if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
        return std::nullopt;
    if (discriminator == column.getSharedVariantDiscriminator())
        return decodeDynamicValue(column.getSharedVariant().getDataAt(variant.offsetAt(n)));

    DynamicValue result;
    result.type = assert_cast<const DataTypeVariant &>(*column.getVariantInfo().variant_type).getVariant(discriminator);
    result.column = &variant.getVariantByGlobalDiscriminator(discriminator);
    result.row = variant.offsetAt(n);
    return result;
}

/// The type of a value is a part of the value, so the caller cannot compare its time zone. The binary form has no time zone of a
/// `DateTime` type without an explicit time zone: a decoded type has the time zone of the decoding, so the time zone of the value
/// is not known, e.g. for `CAST(toDateTime(0), 'Dynamic(max_types=0)')`. So are the types of the values inside a decoded value.
/// Then the values are still compared without the time zones: other values, e.g. `0.` and `-0.` in `Tuple(DateTime, Float64)`,
/// are other values in all time zones, but the same values are not known to be the same.
std::optional<bool> isSameDynamicValue(const DynamicValue & lhs, const DynamicValue & rhs, bool decoded)
{
    decoded = decoded || lhs.decoded || rhs.decoded;
    if (decoded && (!getImplicitTimeZones(*lhs.type).empty() || !getImplicitTimeZones(*rhs.type).empty()))
    {
        if (!isSameType(*lhs.type, *rhs.type))
            return false;
        if (tryIsSameValueImpl(*lhs.column, *lhs.type, lhs.row, *rhs.column, *rhs.type, rhs.row, decoded) == false)
            return false;
        return std::nullopt;
    }
    if (!isSameTypeWithTimeZones(*lhs.type, *rhs.type))
        return false;
    return tryIsSameValueImpl(*lhs.column, *lhs.type, lhs.row, *rhs.column, *rhs.type, rhs.row, decoded);
}

/// Combines the results for the parts of a value: other parts give other values even if some parts are not known to be the same.
void combineResults(std::optional<bool> & result, std::optional<bool> part_result)
{
    if (part_result == false)
        result = false;
    else if (!part_result && result == true)
        result.reset();
}

/// Row `n` of `lhs` and row `m` of `rhs`, which have the same `JSON` type `type`. `SortedPathsIterator` gives the paths of a row in
/// sorted order, wherever they are stored: in the typed paths, in the dynamic paths, or in the shared data. A NULL in a dynamic
/// path is the same as no path. Unlike `ColumnObject::compareAt`, the values are compared with `tryIsSameValue`.
std::optional<bool> isSameObject(const ColumnObject & lhs, const DataTypeObject & type, size_t n, const ColumnObject & rhs, size_t m, bool decoded)
{
    const auto dynamic_type = type.getDynamicType();
    ColumnObject::SortedPathsIterator lhs_it(lhs, n);
    ColumnObject::SortedPathsIterator rhs_it(rhs, m);
    std::optional<bool> result = true;
    for (; !lhs_it.end() && !rhs_it.end(); lhs_it.next(), rhs_it.next())
    {
        const auto lhs_path = lhs_it.getCurrentPathInfo();
        const auto rhs_path = rhs_it.getCurrentPathInfo();
        if (lhs_path.path != rhs_path.path)
            return false;

        using PathType = ColumnObject::SortedPathsIterator::PathType;
        /// The same type has the same typed paths, and the other paths have other names.
        chassert((lhs_path.type == PathType::TYPED) == (rhs_path.type == PathType::TYPED));
        if (lhs_path.type == PathType::TYPED)
        {
            const auto & path_type = *type.getTypedPaths().at(String(lhs_path.path));
            combineResults(result, tryIsSameValueImpl(*lhs_path.column, path_type, lhs_path.row, *rhs_path.column, path_type, rhs_path.row, decoded));
        }
        else
        {
            /// A value in the shared data is decoded into a temporary `Dynamic` column, with the type from its binary form.
            const bool path_decoded = decoded || lhs_path.type == PathType::SHARED_DATA || rhs_path.type == PathType::SHARED_DATA;
            combineResults(result, tryIsSameValueImpl(
                *lhs_path.column, *dynamic_type, lhs_path.row, *rhs_path.column, *dynamic_type, rhs_path.row, path_decoded));
        }

        if (result == false)
            return false;
    }

    if (!lhs_it.end() || !rhs_it.end())
        return false;
    return result;
}

std::optional<bool> tryIsSameValueImpl(
    const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m, bool decoded)
{
    /// The wrappers of the columns. A constant has the value in row 0 of its data.
    if (const auto * column_const = typeid_cast<const ColumnConst *>(&lhs))
        return tryIsSameValueImpl(column_const->getDataColumn(), lhs_type, 0, rhs, rhs_type, m, decoded);
    if (const auto * column_const = typeid_cast<const ColumnConst *>(&rhs))
        return tryIsSameValueImpl(lhs, lhs_type, n, column_const->getDataColumn(), rhs_type, 0, decoded);
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(&lhs))
        return tryIsSameValueImpl(column_sparse->getValuesColumn(), lhs_type, column_sparse->getValueIndex(n), rhs, rhs_type, m, decoded);
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(&rhs))
        return tryIsSameValueImpl(lhs, lhs_type, n, column_sparse->getValuesColumn(), rhs_type, column_sparse->getValueIndex(m), decoded);

    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&lhs))
        return tryIsSameValueImpl(
            *low_cardinality->getDictionary().getNestedColumn(),
            *assert_cast<const DataTypeLowCardinality &>(lhs_type).getDictionaryType(),
            low_cardinality->getIndexAt(n),
            rhs, rhs_type, m, decoded);
    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&rhs))
        return tryIsSameValueImpl(
            lhs, lhs_type, n,
            *low_cardinality->getDictionary().getNestedColumn(),
            *assert_cast<const DataTypeLowCardinality &>(rhs_type).getDictionaryType(),
            low_cardinality->getIndexAt(m), decoded);

    const auto * lhs_nullable = typeid_cast<const ColumnNullable *>(&lhs);
    const auto * rhs_nullable = typeid_cast<const ColumnNullable *>(&rhs);
    if (lhs_nullable || rhs_nullable)
    {
        const bool lhs_is_null = lhs_nullable && lhs_nullable->isNullAt(n);
        const bool rhs_is_null = rhs_nullable && rhs_nullable->isNullAt(m);
        if (lhs_is_null || rhs_is_null)
            return lhs_is_null && rhs_is_null;

        return tryIsSameValueImpl(
            lhs_nullable ? lhs_nullable->getNestedColumn() : lhs,
            lhs_nullable ? *assert_cast<const DataTypeNullable &>(lhs_type).getNestedType() : lhs_type,
            n,
            rhs_nullable ? rhs_nullable->getNestedColumn() : rhs,
            rhs_nullable ? *assert_cast<const DataTypeNullable &>(rhs_type).getNestedType() : rhs_type,
            m, decoded);
    }

    if (auto result = isSameInteger(lhs, lhs_type, n, rhs, rhs_type, m))
        return *result;
    if (auto result = isSameFloat(lhs, lhs_type, n, rhs, rhs_type, m))
        return *result;

    const WhichDataType lhs_which(lhs_type);
    const WhichDataType rhs_which(rhs_type);

    if (lhs_which.isArray() && rhs_which.isArray())
    {
        const auto & lhs_array = assert_cast<const ColumnArray &>(lhs);
        const auto & rhs_array = assert_cast<const ColumnArray &>(rhs);
        const auto & lhs_nested_type = *assert_cast<const DataTypeArray &>(lhs_type).getNestedType();
        const auto & rhs_nested_type = *assert_cast<const DataTypeArray &>(rhs_type).getNestedType();
        const size_t size = lhs_array.getSize(n);
        if (size != rhs_array.getSize(m))
            return false;

        /// Other elements give other values even if some elements are not known to be the same.
        std::optional<bool> result = true;
        for (size_t i = 0; i < size; ++i)
        {
            const auto element_result = tryIsSameValueImpl(
                lhs_array.getData(), lhs_nested_type, lhs_array.getOffset(n) + i,
                rhs_array.getData(), rhs_nested_type, rhs_array.getOffset(m) + i, decoded);
            if (element_result == false)
                return false;
            if (!element_result)
                result.reset();
        }
        return result;
    }

    if (lhs_which.isTuple() && rhs_which.isTuple())
    {
        const auto & lhs_tuple = assert_cast<const ColumnTuple &>(lhs);
        const auto & rhs_tuple = assert_cast<const ColumnTuple &>(rhs);
        const auto & lhs_element_types = assert_cast<const DataTypeTuple &>(lhs_type).getElements();
        const auto & rhs_element_types = assert_cast<const DataTypeTuple &>(rhs_type).getElements();
        if (lhs_element_types.size() != rhs_element_types.size())
            return false;

        std::optional<bool> result = true;
        for (size_t i = 0; i < lhs_element_types.size(); ++i)
        {
            const auto element_result = tryIsSameValueImpl(lhs_tuple.getColumn(i), *lhs_element_types[i], n, rhs_tuple.getColumn(i), *rhs_element_types[i], m, decoded);
            if (element_result == false)
                return false;
            if (!element_result)
                result.reset();
        }
        return result;
    }

    if (lhs_which.isMap() && rhs_which.isMap())
        return tryIsSameValueImpl(
            assert_cast<const ColumnMap &>(lhs).getNestedColumn(), *assert_cast<const DataTypeMap &>(lhs_type).getNestedType(), n,
            assert_cast<const ColumnMap &>(rhs).getNestedColumn(), *assert_cast<const DataTypeMap &>(rhs_type).getNestedType(), m, decoded);

    /// The discriminator of a `Variant` is the position of the type in the sorted list of its types, so it is the same value only
    /// in the same `Variant` type.
    if (lhs_which.isVariant() && rhs_which.isVariant())
    {
        if (!lhs_type.equals(rhs_type))
            return false;

        const auto & lhs_variant = assert_cast<const ColumnVariant &>(lhs);
        const auto & rhs_variant = assert_cast<const ColumnVariant &>(rhs);
        const auto discriminator = lhs_variant.globalDiscriminatorAt(n);
        if (discriminator != rhs_variant.globalDiscriminatorAt(m))
            return false;
        if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
            return true;

        const auto & variant_type = *assert_cast<const DataTypeVariant &>(lhs_type).getVariant(discriminator);
        return tryIsSameValueImpl(
            lhs_variant.getVariantByGlobalDiscriminator(discriminator), variant_type, lhs_variant.offsetAt(n),
            rhs_variant.getVariantByGlobalDiscriminator(discriminator), variant_type, rhs_variant.offsetAt(m), decoded);
    }

    /// A value of `Dynamic` has its own type, and the values of other types are other values.
    if (lhs_which.isDynamic() && rhs_which.isDynamic())
    {
        const auto lhs_value = getDynamicValue(assert_cast<const ColumnDynamic &>(lhs), n);
        const auto rhs_value = getDynamicValue(assert_cast<const ColumnDynamic &>(rhs), m);
        if (!lhs_value || !rhs_value)
            return !lhs_value && !rhs_value;
        return isSameDynamicValue(*lhs_value, *rhs_value, decoded);
    }

    /// `compareAt` finds `0.` and `-0.` equal in a `JSON`, and the paths of a `JSON` can be stored in other ways: in typed paths,
    /// in dynamic paths, in the shared data, and the nested objects in other orders. So the paths are compared one by one.
    if (lhs_which.isObject() && rhs_which.isObject())
    {
        if (!isSameTypeWithTimeZones(lhs_type, rhs_type))
            return std::nullopt;
        return isSameObject(
            assert_cast<const ColumnObject &>(lhs), assert_cast<const DataTypeObject &>(lhs_type), n,
            assert_cast<const ColumnObject &>(rhs), m, decoded);
    }

    /// The argument of an aggregate function can be `DateTime`, so the types are compared with their time zones.
    if (lhs_which.isAggregateFunction() && rhs_which.isAggregateFunction())
    {
        if (!isSameTypeWithTimeZones(lhs_type, rhs_type))
            return std::nullopt;
        return isSameAggregateState(assert_cast<const ColumnAggregateFunction &>(lhs), n, assert_cast<const ColumnAggregateFunction &>(rhs), m);
    }

    /// The types in which `compareAt` finds only the same values equal: the types without floating point values, and `QBit`, which
    /// compares the bit planes of its floating point values as `FixedString`, so `0.` and `-0.` differ.
    const bool is_compared_exactly = lhs_which.isStringOrFixedString() || lhs_which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64()
        || lhs_which.isDecimal() || lhs_which.isEnum() || lhs_which.isUUID() || lhs_which.isIPv4() || lhs_which.isIPv6()
        || lhs_which.isInterval() || lhs_which.isQBit();
    if (!is_compared_exactly)
        return std::nullopt;
    if (!lhs_type.equals(rhs_type))
        return false;

    return lhs.compareAt(n, m, rhs, /*nan_direction_hint=*/1) == 0;
}

}

std::optional<bool> tryIsSameValue(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m)
{
    return tryIsSameValueImpl(lhs, lhs_type, n, rhs, rhs_type, m, /*decoded=*/ false);
}

bool isSameValue(const IColumn & lhs, const IDataType & lhs_type, size_t n, const IColumn & rhs, const IDataType & rhs_type, size_t m)
{
    return tryIsSameValue(lhs, lhs_type, n, rhs, rhs_type, m).value_or(false);
}

}
