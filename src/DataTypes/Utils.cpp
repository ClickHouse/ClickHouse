#include <DataTypes/Utils.h>
#include <Core/Block.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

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

namespace
{

bool isBoolNode(const IDataType & type)
{
    const auto * custom_name = type.getCustomName();
    return (custom_name && custom_name->getName() == "Bool") || isSimpleAggregateFunctionOfBool(type);
}

}

bool convertsToBool(const IDataType & from, const IDataType & to)
{
    /// `CAST` removes `LowCardinality` and `Nullable` from each side independently.
    if (const auto * from_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&from))
        return convertsToBool(*from_low_cardinality->getDictionaryType(), to);
    if (const auto * to_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&to))
        return convertsToBool(from, *to_low_cardinality->getDictionaryType());
    if (const auto * from_nullable = typeid_cast<const DataTypeNullable *>(&from))
        return convertsToBool(*from_nullable->getNestedType(), to);
    if (const auto * to_nullable = typeid_cast<const DataTypeNullable *>(&to))
        return convertsToBool(from, *to_nullable->getNestedType());
    if (isBoolNode(to))
        return !isBoolNode(from);
    /// `CAST` copies a `JSON` typed path as is and matches `Variant` alternatives by name, so their children do not count.
    if (to.getTypeId() == TypeIndex::Object || to.getTypeId() == TypeIndex::Variant)
        return false;
    /// `CAST` matches the elements of named tuples by name when they share one.
    const auto * from_tuple = typeid_cast<const DataTypeTuple *>(&from);
    const auto * to_tuple = typeid_cast<const DataTypeTuple *>(&to);
    if (from_tuple && to_tuple && from_tuple->hasExplicitNames() && to_tuple->hasExplicitNames()
        && from_tuple->getElementNames() != to_tuple->getElementNames())
    {
        const auto & from_names = from_tuple->getElementNames();
        UnorderedMapWithMemoryTracking<std::string_view, size_t> from_positions;
        from_positions.reserve(from_names.size());
        for (size_t i = 0; i < from_names.size(); ++i)
            from_positions.emplace(from_names[i], i);

        bool has_common_name = false;
        const auto & to_names = to_tuple->getElementNames();
        for (size_t i = 0; i < to_names.size(); ++i)
        {
            const auto it = from_positions.find(to_names[i]);
            if (it == from_positions.end())
                continue;
            has_common_name = true;
            if (convertsToBool(*from_tuple->getElement(it->second), *to_tuple->getElement(i)))
                return true;
        }
        if (has_common_name)
            return false;
    }
    const size_t num_children = to.getNumberOfChildren();
    if (num_children != from.getNumberOfChildren())
        return false;
    for (size_t i = 0; i < num_children; ++i)
        if (convertsToBool(*from.getChild(i), *to.getChild(i)))
            return true;
    return false;
}

bool isIdentityConversion(const IDataType & from, const IDataType & to)
{
    return from.equals(to) && !convertsToBool(from, to);
}

bool isIdentityConversion(const Block & from, const Block & to)
{
    if (!blocksHaveEqualStructure(from, to))
        return false;
    for (size_t i = 0; i < from.columns(); ++i)
        if (!isIdentityConversion(*from.getByPosition(i).type, *to.getByPosition(i).type))
            return false;
    return true;
}

}
