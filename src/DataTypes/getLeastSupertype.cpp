#include <algorithm>
#include <set>
#include <unordered_set>

#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <Common/typeid_cast.h>
#include <Common/checkStackSize.h>

#include <DataTypes/getLeastSupertype.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/transformTypesRecursively.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NO_COMMON_TYPE;
}

namespace
{

String typeToString(const DataTypePtr & type) { return type->getName(); }
String typeToString(const TypeIndex & type) { return String(magic_enum::enum_name(type)); }

template <typename DataTypes>
String getExceptionMessagePrefix(const DataTypes & types)
{
    WriteBufferFromOwnString res;

    bool first = true;
    for (const auto & type : types)
    {
        if (!first)
            res << ", ";
        first = false;

        res << typeToString(type);
    }

    return res.str();
}

template <LeastSupertypeOnError on_error, typename DataTypes>
DataTypePtr throwOrReturn(const DataTypes & types, std::string_view message_suffix, int error_code)
{
    if constexpr (on_error == LeastSupertypeOnError::String)
        return make_intrusive<DataTypeString>();

    if constexpr (on_error == LeastSupertypeOnError::Null)
        return nullptr;

    if (message_suffix.empty())
        throw Exception(error_code, "There is no supertype for types {}", getExceptionMessagePrefix(types));

    throw Exception(error_code, "There is no supertype for types {} {}", getExceptionMessagePrefix(types), message_suffix);
}

template <LeastSupertypeOnError on_error>
DataTypePtr getNumericType(const TypeIndexSet & types)
{
    bool all_numbers = true;

    size_t max_bits_of_signed_integer = 0;
    size_t max_bits_of_unsigned_integer = 0;
    size_t max_mantissa_bits_of_floating = 0;

    auto maximize = [](size_t & what, size_t value)
    {
        what = std::max(value, what);
    };

    for (const auto & type : types)
    {
        if (type == TypeIndex::UInt8)
            maximize(max_bits_of_unsigned_integer, 8);
        else if (type == TypeIndex::UInt16)
            maximize(max_bits_of_unsigned_integer, 16);
        else if (type == TypeIndex::UInt32 || type == TypeIndex::IPv4)
            maximize(max_bits_of_unsigned_integer, 32);
        else if (type == TypeIndex::UInt64)
            maximize(max_bits_of_unsigned_integer, 64);
        else if (type == TypeIndex::UInt128)
            maximize(max_bits_of_unsigned_integer, 128);
        else if (type == TypeIndex::UInt256)
            maximize(max_bits_of_unsigned_integer, 256);
        else if (type == TypeIndex::UInt512)
            maximize(max_bits_of_unsigned_integer, 512);
        else if (type == TypeIndex::Int8 || type == TypeIndex::Enum8)
            maximize(max_bits_of_signed_integer, 8);
        else if (type == TypeIndex::Int16 || type == TypeIndex::Enum16)
            maximize(max_bits_of_signed_integer, 16);
        else if (type == TypeIndex::Int32)
            maximize(max_bits_of_signed_integer, 32);
        else if (type == TypeIndex::Int64)
            maximize(max_bits_of_signed_integer, 64);
        else if (type == TypeIndex::Int128)
            maximize(max_bits_of_signed_integer, 128);
        else if (type == TypeIndex::Int256)
            maximize(max_bits_of_signed_integer, 256);
        else if (type == TypeIndex::Int512)
            maximize(max_bits_of_signed_integer, 512);
        else if (type == TypeIndex::BFloat16)
            maximize(max_mantissa_bits_of_floating, 8);
        else if (type == TypeIndex::Float32)
            maximize(max_mantissa_bits_of_floating, 24);
        else if (type == TypeIndex::Float64)
            maximize(max_mantissa_bits_of_floating, 53);
        else if (type != TypeIndex::Nothing)
            all_numbers = false;
    }

    if (max_bits_of_signed_integer || max_bits_of_unsigned_integer || max_mantissa_bits_of_floating)
    {
        if (!all_numbers)
            return throwOrReturn<on_error>(types, "because some of them are numbers and some of them are not", ErrorCodes::NO_COMMON_TYPE);

        /// If there are signed and unsigned types of same bit-width, the result must be signed number with at least one more bit.
        /// Example, common of Int32, UInt32 = Int64.

        size_t min_bit_width_of_integer = std::max(max_bits_of_signed_integer, max_bits_of_unsigned_integer);

        /// The 512-bit integers are a common type only of themselves and of narrower integers, and never a promotion
        /// of the 256-bit ones: `Int256` and `UInt256` have no common type, as it was before the 512-bit integers existed.
        const bool has_512_bit_integer = min_bit_width_of_integer == 512;

        /// If unsigned is not covered by signed.
        if (max_bits_of_signed_integer && max_bits_of_unsigned_integer >= max_bits_of_signed_integer)
        {
            // Because 128 and 256 bit integers are significantly slower, we should not promote to them.
            // But if we already have wide numbers, promotion is necessary.
            if (min_bit_width_of_integer != 64)
                ++min_bit_width_of_integer;
            else
                return throwOrReturn<on_error>(types,
                    "because some of them are signed integers and some are unsigned integers,"
                    " but there is no signed integer type, that can exactly represent all required unsigned integer values",
                    ErrorCodes::NO_COMMON_TYPE);
        }

        /// If the result must be floating.
        if (max_mantissa_bits_of_floating)
        {
            size_t min_mantissa_bits = std::max(min_bit_width_of_integer, max_mantissa_bits_of_floating);
            if (min_mantissa_bits <= 8)
                return make_intrusive<DataTypeBFloat16>();
            else if (min_mantissa_bits <= 24)
                return make_intrusive<DataTypeFloat32>();
            if (min_mantissa_bits <= 53)
                return make_intrusive<DataTypeFloat64>();
            return throwOrReturn<on_error>(
                types,
                " because some of them are integers and some are floating point,"
                " but there is no floating point type, that can exactly represent all required integers",
                ErrorCodes::NO_COMMON_TYPE);
        }

        /// If the result must be signed integer.
        if (max_bits_of_signed_integer)
        {
            if (min_bit_width_of_integer <= 8)
                return make_intrusive<DataTypeInt8>();
            if (min_bit_width_of_integer <= 16)
                return make_intrusive<DataTypeInt16>();
            if (min_bit_width_of_integer <= 32)
                return make_intrusive<DataTypeInt32>();
            if (min_bit_width_of_integer <= 64)
                return make_intrusive<DataTypeInt64>();
            if (min_bit_width_of_integer <= 128)
                return make_intrusive<DataTypeInt128>();
            if (min_bit_width_of_integer <= 256)
                return make_intrusive<DataTypeInt256>();
            if (min_bit_width_of_integer <= 512 && has_512_bit_integer)
                return make_intrusive<DataTypeInt512>();
            return throwOrReturn<on_error>(
                types,
                " because some of them are signed integers and some are unsigned integers,"
                " but there is no signed integer type, that can exactly represent all required unsigned integer values",
                ErrorCodes::NO_COMMON_TYPE);
        }

        /// All unsigned.
        {
            if (min_bit_width_of_integer <= 8)
                return make_intrusive<DataTypeUInt8>();
            if (min_bit_width_of_integer <= 16)
                return make_intrusive<DataTypeUInt16>();
            if (min_bit_width_of_integer <= 32)
                return make_intrusive<DataTypeUInt32>();
            if (min_bit_width_of_integer <= 64)
                return make_intrusive<DataTypeUInt64>();
            if (min_bit_width_of_integer <= 128)
                return make_intrusive<DataTypeUInt128>();
            if (min_bit_width_of_integer <= 256)
                return make_intrusive<DataTypeUInt256>();
            if (min_bit_width_of_integer <= 512 && has_512_bit_integer)
                return make_intrusive<DataTypeUInt512>();
            return throwOrReturn<on_error>(
                types,
                " but as all data types are unsigned integers, we must have found maximum unsigned integer type",
                ErrorCodes::NO_COMMON_TYPE);
        }
    }

    return {};
}

/// Check if we can convert UInt64 to Int64 to avoid error "There is no supertype for types UInt64, Int64"
/// during inferring field types.
/// Example:
/// [-3236599669630092879, 5607475129431807682]
/// First field is inferred as Int64, but second one as UInt64, although it also can be Int64.
/// We don't support Int128 as supertype for Int64 and UInt64, because Int128 is inefficient.
/// But in this case the result type can be inferred as Array(Int64).
void convertUInt64toInt64IfPossible(const DataTypes & types, TypeIndexSet & types_set)
{
    /// Check if we have UInt64 and at least one Integer type.
    if (!types_set.contains(TypeIndex::UInt64)
        || (!types_set.contains(TypeIndex::Int8) && !types_set.contains(TypeIndex::Int16) && !types_set.contains(TypeIndex::Int32)
            && !types_set.contains(TypeIndex::Int64)))
        return;

    bool all_uint64_can_be_int64 = true;
    for (const auto & type : types)
    {
        if (const auto * uint64_type = typeid_cast<const DataTypeUInt64 *>(type.get()))
            all_uint64_can_be_int64 &= uint64_type->canUnsignedBeSigned();
    }

    if (all_uint64_can_be_int64)
    {
        types_set.erase(TypeIndex::UInt64);
        types_set.insert(TypeIndex::Int64);
    }
}

bool hasBoolLabel(const IDataType & type)
{
    if (const auto * simple = typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(type.getCustomName()))
        return hasBoolLabel(*simple->getArgumentsDataTypes().front()) && hasBoolLabel(*simple->getFunction()->getResultType());
    return type.hasCustomName() && type.getName() == "Bool";
}

/// `equals` of aggregate states compares the argument types of the normalized state types.
DataTypes getStateArgumentTypes(const IDataType & type)
{
    const auto state_type = typeid_cast<const DataTypeAggregateFunction &>(type).getFunction()->getNormalizedStateType();
    return typeid_cast<const DataTypeAggregateFunction &>(*state_type).getArgumentsDataTypes();
}

bool hasBoolInside(const IDataType & type)
{
    checkStackSize();
    return anyInTypeTree(type, [](const IDataType & node)
    {
        return hasBoolLabel(node)
            || (WhichDataType(node).isAggregateFunction()
                && std::ranges::any_of(getStateArgumentTypes(node), [](const DataTypePtr & argument) { return hasBoolInside(*argument); }));
    });
}

bool haveBoolInSamePlaces(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    checkStackSize();
    bool result = true;
    replaceNestedTypesInPair(lhs, rhs,
        [&](const DataTypePtr & lhs_leaf, const DataTypePtr & rhs_leaf)
        {
            if (WhichDataType(lhs_leaf).isAggregateFunction())
            {
                const auto lhs_arguments = getStateArgumentTypes(*lhs_leaf);
                const auto rhs_arguments = getStateArgumentTypes(*rhs_leaf);
                for (size_t i = 0; i < lhs_arguments.size(); ++i)
                    result &= haveBoolInSamePlaces(lhs_arguments[i], rhs_arguments[i]);
            }
            else
                result &= hasBoolLabel(*lhs_leaf) == hasBoolLabel(*rhs_leaf);
            return lhs_leaf;
        },
        /*left_is_common_type=*/ true);
    return result;
}

/// `CAST` converts a `Variant` only to an extension of it, matching the alternatives by name.
bool haveDifferentVariantsInSamePlace(const IDataType & lhs, const IDataType & rhs)
{
    checkStackSize();
    if (isVariant(lhs))
        return lhs.getName() != rhs.getName();
    for (size_t i = 0; i < lhs.getNumberOfChildren(); ++i)
        if (haveDifferentVariantsInSamePlace(*lhs.getChild(i), *rhs.getChild(i)))
            return true;
    return false;
}

DataTypePtr findSmallestIntervalSuperType(const DataTypes &types, TypeIndexSet &types_set)
{
    auto min_interval = IntervalKind::Kind::Year;
    DataTypePtr smallest_type;

    bool is_higher_interval = false; // For Years, Quarters and Months

    for (const auto &type : types)
    {
        const auto * interval_type = typeid_cast<const DataTypeInterval *>(type.get());
        if (!interval_type)
            return nullptr;

        const IntervalKind::Kind current_interval = interval_type->getKind();
        if (current_interval > IntervalKind::Kind::Week)
            is_higher_interval = true;
        if (current_interval < min_interval)
        {
            min_interval = current_interval;
            smallest_type = type;
        }
    }

    if (is_higher_interval && min_interval <= IntervalKind::Kind::Week)
        throw Exception(ErrorCodes::NO_COMMON_TYPE, "Cannot compare intervals {} and {} because the number of days in a month is not fixed", types[0]->getName(), types[1]->getName());

    if (smallest_type)
    {
        types_set.clear();
        types_set.insert(smallest_type->getTypeId());
    }

    return smallest_type;
}
}

bool equalsIncludingBool(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    return lhs->equals(*rhs) && (haveDifferentVariantsInSamePlace(*lhs, *rhs) || haveBoolInSamePlaces(lhs, rhs));
}

template <LeastSupertypeOnError on_error>
DataTypePtr getLeastSuperTypeForTuple(const DataTypes & types)
{
    Strings element_names;
    size_t element_size = 0;
    std::vector<DataTypes> element_types;
    bool initialized = false;

    bool have_nullable = false;

    for (const auto & type : types)
    {
        const IDataType * unwrapped_type = type.get();

        // Unwrap Nullable if present
        if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(unwrapped_type))
        {
            have_nullable = true;
            unwrapped_type = nullable_type->getNestedType().get();
        }

        if (const auto * type_tuple = typeid_cast<const DataTypeTuple *>(unwrapped_type))
        {
            const auto & current_elements = type_tuple->getElements();
            if (!initialized)
            {
                element_size = current_elements.size();
                element_types.resize(element_size);
                for (size_t i = 0; i < element_size; ++i)
                    element_types[i].reserve(types.size());
                if (type_tuple->hasExplicitNames())
                    element_names = type_tuple->getElementNames();
                initialized = true;
            }

            if (element_size != type_tuple->getElements().size())
                return throwOrReturn<on_error>(types, "because Tuples have different sizes", ErrorCodes::NO_COMMON_TYPE);
            for (size_t i = 0; i < element_size; ++i)
                element_types[i].emplace_back(current_elements[i]);

            // If there are different names, drop all names. The result will be an unnamed tuple.
            if (element_names.empty() == type_tuple->hasExplicitNames())
                element_names.clear();
            if (!element_names.empty())
            {
                const auto & current_element_names = type_tuple->getElementNames();
                for (size_t i = 0; i < element_size; ++i)
                {
                    if (element_names[i] != current_element_names[i])
                    {
                        element_names.clear();
                        break;
                    }
                }
            }
        }
        else if (typeid_cast<const DataTypeNothing *>(unwrapped_type)) /// NULL value (i.e. Nullable(Nothing))
            continue;
        else
            return throwOrReturn<on_error>(types, "because some of them are Tuple and some of them are not", ErrorCodes::NO_COMMON_TYPE);
    }


    DataTypes commont_element_types(element_size);
    for (size_t i = 0; i < element_size; ++i)
    {
        auto common_type = getLeastSupertype<on_error>(element_types[i]);
        /// When on_error == LeastSupertypeOnError::Null and we cannot get least supertype,
        /// common_type will be nullptr, we should return nullptr in this case.
        if (!common_type)
            return nullptr;
        commont_element_types[i] = common_type;
    }

    DataTypePtr result_type;
    if (element_names.empty())
        result_type = make_intrusive<DataTypeTuple>(commont_element_types);
    else
        result_type = make_intrusive<DataTypeTuple>(commont_element_types, element_names);

    if (have_nullable && result_type->canBeInsideNullable())
        result_type = make_intrusive<DataTypeNullable>(result_type);

    return result_type;
}

template <LeastSupertypeOnError on_error>
DataTypePtr getLeastSupertype(const DataTypes & types)
{
    checkStackSize();

    /// Trivial cases

    if (types.empty())
        return make_intrusive<DataTypeNothing>();

    if (types.size() == 1)
        return types[0];

    /// All types are equal
    {
        bool all_equal = true;
        for (size_t i = 1, size = types.size(); i < size; ++i)
        {
            if (!equalsIncludingBool(types[i], types[0]))
            {
                all_equal = false;
                break;
            }
        }

        if (all_equal)
            return types[0];
    }

    /// There is no rule for aggregate states below: of `equals` states, take one without `Bool` arguments.
    if (WhichDataType(types[0]).isAggregateFunction()
        && std::ranges::all_of(types, [&](const DataTypePtr & type) { return type->equals(*types[0]); }))
    {
        for (const auto & type : types)
            if (!hasBoolInside(*type))
                return type;
        return types[0];
    }

    /// If one of the types is Dynamic, the supertype is Dynamic
    {
        bool have_dynamic = false;
        size_t max_dynamic_types = 0;

        for (const auto & type : types)
        {
            if (const auto & dynamic_type = typeid_cast<const DataTypeDynamic *>(type.get()))
            {
                have_dynamic = true;
                max_dynamic_types = std::max(max_dynamic_types, dynamic_type->getMaxDynamicTypes());
            }
        }

        if (have_dynamic)
            return make_intrusive<DataTypeDynamic>(max_dynamic_types);
    }

    /// Recursive rules

    /// If there are Nothing types, skip them
    {
        DataTypes non_nothing_types;
        non_nothing_types.reserve(types.size());

        for (const auto & type : types)
            if (!typeid_cast<const DataTypeNothing *>(type.get()))
                non_nothing_types.emplace_back(type);

        if (non_nothing_types.size() < types.size())
            return getLeastSupertype<on_error>(non_nothing_types);
    }

    /// For Arrays
    {
        bool have_array = false;
        bool all_arrays = true;

        DataTypes nested_types;
        nested_types.reserve(types.size());

        for (const auto & type : types)
        {
            if (const DataTypeArray * type_array = typeid_cast<const DataTypeArray *>(type.get()))
            {
                have_array = true;
                nested_types.emplace_back(type_array->getNestedType());
            }
            else
                all_arrays = false;
        }

        if (have_array)
        {
            if (!all_arrays)
                return throwOrReturn<on_error>(types, "because some of them are Array and some of them are not", ErrorCodes::NO_COMMON_TYPE);

            auto nested_type = getLeastSupertype<on_error>(nested_types);
            /// When on_error == LeastSupertypeOnError::Null and we cannot get least supertype,
            /// nested_type will be nullptr, we should return nullptr in this case.
            if (!nested_type)
                return nullptr;

            return make_intrusive<DataTypeArray>(nested_type);
        }
    }

    /// For tuples
    {
        bool have_tuple = false;
        for (const auto & type : types)
        {
            const IDataType * unwrapped_type = type.get();

            // Unwrap Nullable if present
            if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(unwrapped_type))
                unwrapped_type = nullable_type->getNestedType().get();

            if (typeid_cast<const DataTypeTuple *>(unwrapped_type))
            {
                have_tuple = true;
                break;
            }
        }

        if (have_tuple)
            return getLeastSuperTypeForTuple<on_error>(types);
    }

    /// For maps
    {
        bool have_maps = false;
        bool all_maps = true;
        DataTypes key_types;
        DataTypes value_types;
        key_types.reserve(types.size());
        value_types.reserve(types.size());

        for (const auto & type : types)
        {
            if (const DataTypeMap * type_map = typeid_cast<const DataTypeMap *>(type.get()))
            {
                have_maps = true;
                key_types.emplace_back(type_map->getKeyType());
                value_types.emplace_back(type_map->getValueType());
            }
            else
                all_maps = false;
        }

        if (have_maps)
        {
            if (!all_maps)
                return throwOrReturn<on_error>(types, "because some of them are Maps and some of them are not", ErrorCodes::NO_COMMON_TYPE);

            auto keys_common_type = getLeastSupertype<on_error>(key_types);

            auto values_common_type = getLeastSupertype<on_error>(value_types);
            /// When on_error == LeastSupertypeOnError::Null and we cannot get least supertype for keys or values,
            /// keys_common_type or values_common_type will be nullptr, we should return nullptr in this case.
            if (!keys_common_type || !values_common_type)
                return nullptr;

            return make_intrusive<DataTypeMap>(keys_common_type, values_common_type);
        }
    }

    /// For LowCardinality. This is above Nullable, because LowCardinality can contain Nullable but cannot be inside Nullable.
    {
        bool have_low_cardinality = false;
        bool have_not_low_cardinality = false;

        DataTypes nested_types;
        nested_types.reserve(types.size());

        for (const auto & type : types)
        {
            if (const DataTypeLowCardinality * type_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(type.get()))
            {
                have_low_cardinality = true;
                nested_types.emplace_back(type_low_cardinality->getDictionaryType());
            }
            else
            {
                have_not_low_cardinality = true;
                nested_types.emplace_back(type);
            }
        }

        /// All LowCardinality gives LowCardinality.
        /// LowCardinality with high cardinality gives high cardinality.
        if (have_low_cardinality)
        {
            if (have_not_low_cardinality)
                return getLeastSupertype<on_error>(nested_types);

            auto nested_type = getLeastSupertype<on_error>(nested_types);

            /// When on_error == LeastSupertypeOnError::Null and we cannot get least supertype,
            /// nested_type will be nullptr, we should return nullptr in this case.
            if (!nested_type)
                return nullptr;
            return make_intrusive<DataTypeLowCardinality>(nested_type);
        }
    }

    /// For Nullable
    {
        bool have_nullable = false;

        DataTypes nested_types;
        nested_types.reserve(types.size());

        for (const auto & type : types)
        {
            if (const DataTypeNullable * type_nullable = typeid_cast<const DataTypeNullable *>(type.get()))
            {
                have_nullable = true;

                if (!type_nullable->onlyNull())
                    nested_types.emplace_back(type_nullable->getNestedType());
            }
            else
                nested_types.emplace_back(type);
        }

        if (have_nullable)
        {
            auto nested_type = getLeastSupertype<on_error>(nested_types);
            /// When on_error == LeastSupertypeOnError::Null and we cannot get least supertype,
            /// nested_type will be nullptr, we should return nullptr in this case.
            if (!nested_type)
                return nullptr;
            /// Common type for Nullable(Nothing) and Variant(...) is Variant(...)
            if (isVariant(nested_type))
                return nested_type;
            return make_intrusive<DataTypeNullable>(removeSimpleAggregateFunction(nested_type));
        }
    }

    /// For JSON (Object) types.
    /// This must be after Nullable, because JSON can be inside Nullable.
    /// The Nullable handler strips Nullable wrappers first, so by this point all types are bare JSON.
    {
        bool have_object = false;
        bool all_objects = true;

        for (const auto & type : types)
        {
            if (typeid_cast<const DataTypeObject *>(type.get()))
                have_object = true;
            else
                all_objects = false;
        }

        if (have_object)
        {
            if (!all_objects)
                return throwOrReturn<on_error>(types, "because some of them are JSON and some of them are not", ErrorCodes::NO_COMMON_TYPE);

            const auto & first = assert_cast<const DataTypeObject &>(*types[0]);
            auto schema_format = first.getSchemaFormat();

            /// Merge all JSON parameters in a single pass:
            /// - schema format: verify all types match
            /// - typed paths: intersection by path name with type promotion
            /// - paths to skip / path regexps to skip: intersection using sorted sets
            /// - max_dynamic_paths / max_dynamic_types: take the maximum
            auto merged_typed_paths = first.getTypedPaths();
            std::unordered_set<String> merged_shared_typed_paths = first.getSharedTypedPaths();
            std::set<String> merged_paths_to_skip(first.getPathsToSkip()->getPaths().begin(), first.getPathsToSkip()->getPaths().end());
            std::set<String> merged_regexps_to_skip(first.getPathsToSkip()->getRegexps().begin(), first.getPathsToSkip()->getRegexps().end());
            size_t merged_max_dynamic_paths = first.getMaxDynamicPaths();
            size_t merged_max_dynamic_types = first.getMaxDynamicTypes();

            for (size_t i = 1; i < types.size(); ++i)
            {
                const auto & current = assert_cast<const DataTypeObject &>(*types[i]);

                if (current.getSchemaFormat() != schema_format)
                    return throwOrReturn<on_error>(types, "because JSON types have different schema formats", ErrorCodes::NO_COMMON_TYPE);

                /// Typed paths intersection with type promotion.
                const auto & current_typed_paths = current.getTypedPaths();
                DataTypeObject::TypedPathsMap new_merged;
                for (auto & [path, type] : merged_typed_paths)
                {
                    auto it = current_typed_paths.find(path);
                    if (it == current_typed_paths.end())
                        continue; /// Path not in current type — drop it.

                    auto common_type = getLeastSupertype<on_error>(DataTypes{type, it->second});
                    if (!common_type)
                        continue; /// Types are incompatible — drop the path.

                    new_merged.emplace(path, std::move(common_type));
                }
                merged_typed_paths = std::move(new_merged);

                /// A path stays SHARED only if it is SHARED in every type, like the other intersections.
                std::erase_if(merged_shared_typed_paths, [&](const String & path) { return !current.isSharedTypedPath(path); });

                /// Paths to skip intersection.
                std::set<String> skip_set(current.getPathsToSkip()->getPaths().begin(), current.getPathsToSkip()->getPaths().end());
                std::set<String> skip_intersection;
                std::set_intersection(
                    merged_paths_to_skip.begin(), merged_paths_to_skip.end(),
                    skip_set.begin(), skip_set.end(),
                    std::inserter(skip_intersection, skip_intersection.begin()));
                merged_paths_to_skip = std::move(skip_intersection);

                /// Path regexps to skip intersection.
                std::set<String> regexp_set(current.getPathsToSkip()->getRegexps().begin(), current.getPathsToSkip()->getRegexps().end());
                std::set<String> regexp_intersection;
                std::set_intersection(
                    merged_regexps_to_skip.begin(), merged_regexps_to_skip.end(),
                    regexp_set.begin(), regexp_set.end(),
                    std::inserter(regexp_intersection, regexp_intersection.begin()));
                merged_regexps_to_skip = std::move(regexp_intersection);

                merged_max_dynamic_paths = std::max(merged_max_dynamic_paths, current.getMaxDynamicPaths());
                merged_max_dynamic_types = std::max(merged_max_dynamic_types, current.getMaxDynamicTypes());
            }

            /// A dropped typed path takes its SHARED mark with it.
            std::erase_if(merged_shared_typed_paths, [&](const String & path) { return !merged_typed_paths.contains(path); });

            return make_intrusive<DataTypeObject>(
                schema_format,
                std::move(merged_typed_paths),
                std::make_shared<const DataTypeObject::PathsToSkip>(
                    DataTypeObject::PathsToSkip::Paths(merged_paths_to_skip.begin(), merged_paths_to_skip.end()),
                    std::vector<String>(merged_regexps_to_skip.begin(), merged_regexps_to_skip.end())),
                merged_max_dynamic_paths,
                merged_max_dynamic_types,
                std::move(merged_shared_typed_paths));
        }
    }

    /// Non-recursive rules

    TypeIndexSet type_ids;
    for (const auto & type : types)
        type_ids.insert(type->getTypeId());

    /// For String and FixedString, or for different FixedStrings, the common type is String.
    /// If there are Enums and any type of Strings, the common type is String.
    /// No other types are compatible with Strings.
    {
        size_t have_string = type_ids.count(TypeIndex::String);
        size_t have_fixed_string = type_ids.count(TypeIndex::FixedString);
        size_t have_enums = type_ids.count(TypeIndex::Enum8) + type_ids.count(TypeIndex::Enum16);

        if (have_string || have_fixed_string)
        {
            bool all_compatible_with_string = type_ids.size() == (have_string + have_fixed_string + have_enums);
            if (!all_compatible_with_string)
                return throwOrReturn<on_error>(types, "because some of them are String/FixedString/Enum and some of them are not", ErrorCodes::NO_COMMON_TYPE);

            return make_intrusive<DataTypeString>();
        }
    }

    /// For Date and DateTime/DateTime64, the common type is DateTime/DateTime64. No other types are compatible.
    {
        size_t have_date = type_ids.count(TypeIndex::Date);
        size_t have_date32 = type_ids.count(TypeIndex::Date32);
        size_t have_datetime = type_ids.count(TypeIndex::DateTime);
        size_t have_datetime64 = type_ids.count(TypeIndex::DateTime64);
        size_t have_time = type_ids.count(TypeIndex::Time);
        size_t have_time64 = type_ids.count(TypeIndex::Time64);

        if (have_date || have_date32 || have_datetime || have_datetime64 || have_time || have_time64)
        {
            bool all_date_time_family = type_ids.size()
                == (have_date + have_date32 + have_datetime + have_datetime64 + have_time + have_time64);
            if (!all_date_time_family)
                return throwOrReturn<on_error>(types,
                    "because some of them are Date/Date32/DateTime/DateTime64/Time/Time64 and some of them are not",
                    ErrorCodes::NO_COMMON_TYPE);

            if ((have_date || have_date32) && (have_time || have_time64))
                return throwOrReturn<on_error>(types,
                    "because Date/Date32 and Time/Time64 are incompatible",
                    ErrorCodes::NO_COMMON_TYPE);

            /// only Time/Time64 types
            if (!have_date && !have_date32 && !have_datetime && !have_datetime64)
            {
                if (!have_time64)
                    return make_intrusive<DataTypeTime>();

                UInt8 max_scale = 0;
                size_t max_scale_time64_index = 0;
                for (size_t i = 0; i < types.size(); ++i)
                {
                    if (const auto * time64_type = typeid_cast<const DataTypeTime64 *>(types[i].get()))
                    {
                        const auto scale = time64_type->getScale();
                        if (scale >= max_scale)
                        {
                            max_scale_time64_index = i;
                            max_scale = static_cast<UInt8>(scale);
                        }
                    }
                }

                if (have_time && have_time64)
                    return make_intrusive<DataTypeTime64>(max_scale);
                return types[max_scale_time64_index];
            }

            /// Only Date/Date32 types (no DateTime, no Time)
            if (!have_datetime && !have_datetime64 && !have_time && !have_time64)
            {
                for (const auto & type : types)
                {
                    if (isDate32(type))
                        return type;
                }
                return make_intrusive<DataTypeDate>();
            }

            /// Time/Time64 mixed with DateTime/DateTime64: promote to DateTime/DateTime64
            /// (Time gets epoch date 1970-01-01 prepended, analogous to Date getting midnight appended).
            /// Time/Time64 mixed with only Date/Date32 (no DateTime): also promote to DateTime/DateTime64.
            /// From here on, the result is always DateTime or DateTime64.

            if (!have_datetime64 && !have_date32 && !have_time64 && !have_time)
            {
                for (const auto & type : types)
                {
                    if (isDateTime(type))
                        return type;
                }
                return make_intrusive<DataTypeDateTime>();
            }

            /// For Datetime and Date32, the common type is Datetime64
            if (have_datetime == 1 && have_date32 == 1 && have_datetime64 == 0
                && !have_time && !have_time64)
            {
                return make_intrusive<DataTypeDateTime64>(0);
            }

            /// Find max scale across DateTime64 and Time64 types
            UInt8 max_scale = 0;
            size_t max_scale_date_time_index = 0;

            for (size_t i = 0; i < types.size(); ++i)
            {
                const auto & type = types[i];
                UInt8 scale = 0;
                bool is_scaled = false;

                if (const auto * date_time64_type = typeid_cast<const DataTypeDateTime64 *>(type.get()))
                {
                    scale = static_cast<UInt8>(date_time64_type->getScale());
                    is_scaled = true;
                }
                else if (const auto * time64_type = typeid_cast<const DataTypeTime64 *>(type.get()))
                {
                    scale = static_cast<UInt8>(time64_type->getScale());
                    is_scaled = true;
                }

                if (is_scaled && scale >= max_scale)
                {
                    max_scale = scale;
                    max_scale_date_time_index = i;
                }
            }

            /// If the max-scale type is already DateTime64, return it (preserves timezone)
            if (typeid_cast<const DataTypeDateTime64 *>(types[max_scale_date_time_index].get()))
                return types[max_scale_date_time_index];

            /// max scale came from Time64, find a DateTime[64] to preserve its timezone
            for (const auto & type : types)
            {
                if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(type.get()))
                    return make_intrusive<DataTypeDateTime64>(max_scale, *dt64);
                if (const auto * dt = typeid_cast<const DataTypeDateTime *>(type.get()))
                    return make_intrusive<DataTypeDateTime64>(max_scale, *dt);
            }

            return make_intrusive<DataTypeDateTime64>(max_scale);
        }
    }

    /// Decimals
    {
        size_t have_decimal32 = type_ids.count(TypeIndex::Decimal32);
        size_t have_decimal64 = type_ids.count(TypeIndex::Decimal64);
        size_t have_decimal128 = type_ids.count(TypeIndex::Decimal128);
        size_t have_decimal256 = type_ids.count(TypeIndex::Decimal256);
        size_t have_decimal512 = type_ids.count(TypeIndex::Decimal512);

        if (have_decimal32 || have_decimal64 || have_decimal128 || have_decimal256 || have_decimal512)
        {
            size_t num_supported = have_decimal32 + have_decimal64 + have_decimal128 + have_decimal256 + have_decimal512;

            std::array<TypeIndex, 8> int_ids = {TypeIndex::Int8, TypeIndex::UInt8, TypeIndex::Int16, TypeIndex::UInt16,
                                                TypeIndex::Int32, TypeIndex::UInt32, TypeIndex::Int64, TypeIndex::UInt64};

            TypeIndex max_int = TypeIndex::Nothing;
            for (auto int_id : int_ids)
            {
                size_t num = type_ids.count(int_id);
                num_supported += num;
                if (num)
                    max_int = int_id;
            }

            if (num_supported != type_ids.size())
                return throwOrReturn<on_error>(types, "because some of them have no lossless conversion to Decimal", ErrorCodes::NO_COMMON_TYPE);

            UInt32 max_scale = 0;
            for (const auto & type : types)
            {
                auto type_id = type->getTypeId();
                if (type_id != TypeIndex::Decimal32
                    && type_id != TypeIndex::Decimal64
                    && type_id != TypeIndex::Decimal128
                    && type_id != TypeIndex::Decimal256
                    && type_id != TypeIndex::Decimal512)
                {
                    continue;
                }

                max_scale = std::max(max_scale, getDecimalScale(*type));
            }

            UInt32 min_precision = max_scale + leastDecimalPrecisionFor(max_int);

            /// special cases Int32 -> Dec32, Int64 -> Dec64
            if (max_scale == 0)
            {
                if (max_int == TypeIndex::Int32)
                    min_precision = DataTypeDecimal<Decimal32>::maxPrecision();
                else if (max_int == TypeIndex::Int64)
                    min_precision = DataTypeDecimal<Decimal64>::maxPrecision();
            }

            /// `Decimal512` is a common type only when it is among the types: narrower decimals are not promoted to it,
            /// so that their common type stays what it was before `Decimal512` existed.
            const size_t max_precision = have_decimal512
                ? DataTypeDecimal<Decimal512>::maxPrecision()
                : DataTypeDecimal<Decimal256>::maxPrecision();

            if (min_precision > max_precision)
                return throwOrReturn<on_error>(types, "because the least supertype is Decimal("
                                + toString(min_precision) + ',' + toString(max_scale) + ')',
                                ErrorCodes::NO_COMMON_TYPE);

            if (have_decimal512)
                return make_intrusive<DataTypeDecimal<Decimal512>>(static_cast<UInt32>(DataTypeDecimal<Decimal512>::maxPrecision()), max_scale);
            if (have_decimal256 || min_precision > DataTypeDecimal<Decimal128>::maxPrecision())
                return make_intrusive<DataTypeDecimal<Decimal256>>(static_cast<UInt32>(DataTypeDecimal<Decimal256>::maxPrecision()), max_scale);
            if (have_decimal128 || min_precision > DataTypeDecimal<Decimal64>::maxPrecision())
                return make_intrusive<DataTypeDecimal<Decimal128>>(static_cast<UInt32>(DataTypeDecimal<Decimal128>::maxPrecision()), max_scale);
            if (have_decimal64 || min_precision > DataTypeDecimal<Decimal32>::maxPrecision())
                return make_intrusive<DataTypeDecimal<Decimal64>>(static_cast<UInt32>(DataTypeDecimal<Decimal64>::maxPrecision()), max_scale);
            return make_intrusive<DataTypeDecimal<Decimal32>>(static_cast<UInt32>(DataTypeDecimal<Decimal32>::maxPrecision()), max_scale);
        }
    }

    /// For numeric types, the most complicated part.
    {
        /// First, if we have signed integers, try to convert all UInt64 to Int64 if possible.
        convertUInt64toInt64IfPossible(types, type_ids);
        auto numeric_type = getNumericType<on_error>(type_ids);
        if (numeric_type)
            return numeric_type;
    }

    /// For interval data types.
    {
        auto res = findSmallestIntervalSuperType(types, type_ids);
        if (res)
            return res;
    }

    /// All other data types (UUID, AggregateFunction, Enum...) are compatible only if they are the same (checked in trivial cases).
    return throwOrReturn<on_error>(types, "", ErrorCodes::NO_COMMON_TYPE);
}

DataTypePtr getLeastSupertypeOrString(const DataTypes & types)
{
    return getLeastSupertype<LeastSupertypeOnError::String>(types);
}

template<>
DataTypePtr getLeastSupertype<LeastSupertypeOnError::Variant>(const DataTypes & types)
{
    auto common_type = getLeastSupertype<LeastSupertypeOnError::Null>(types);
    if (common_type)
        return common_type;

    /// Create Variant with provided arguments as variants.
    DataTypes variants;
    for (const auto & type : types)
    {
        /// Nested Variant types are not supported. If we have Variant type
        /// we use all its variants in the result Variant.
        if (isVariant(type))
        {
            const DataTypes & nested_variants = assert_cast<const DataTypeVariant &>(*type).getVariants();
            variants.insert(variants.end(), nested_variants.begin(), nested_variants.end());
        }
        else
        {
            variants.push_back(removeNullableOrLowCardinalityNullable(type));
        }
    }

    return make_intrusive<DataTypeVariant>(variants);
}

DataTypePtr getLeastSupertypeOrVariant(const DataTypes & types)
{
    return getLeastSupertype<LeastSupertypeOnError::Variant>(types);
}

namespace
{
/// Opt-in lossy fallback used when there is no lossless common type for a set of
/// numeric branches (e.g. Decimal + Float64, or Int64 + Float64). It promotes to
/// Float64, matching binary arithmetic promotion, so the result can be aggregated
/// instead of becoming a Variant. Returns nullptr when the promotion does not apply
/// (some branch is not numeric, or none of them is floating point - in the latter
/// case there is no obvious lossy numeric supertype).
DataTypePtr tryGetLossyNumericSupertype(const DataTypes & types)
{
    bool has_float = false;
    bool has_nullable = false;
    /// Mirror the regular resolver's LowCardinality rule: all non-NULL branches
    /// LowCardinality -> LowCardinality result; a mix drops it. Otherwise the wrapper
    /// is silently lost, which corrupts array/map metadata (see 02354_array_lowcardinality).
    bool all_low_cardinality = true;
    for (const auto & type : types)
    {
        if (canContainNull(*type))
            has_nullable = true;
        /// Must run before the onlyNull() skip: the regular resolver's LowCardinality phase
        /// precedes its Nullable phase, so a bare NULL counts as a non-LowCardinality branch
        /// and drops the wrapper.
        if (!typeid_cast<const DataTypeLowCardinality *>(type.get()))
            all_low_cardinality = false;
        /// Skip NULL-only branches (a bare NULL literal is Nullable(Nothing)), mirroring the
        /// lossless resolver: multiIf(c1, NULL, c2, toDecimal64(1, 2), 0.) then reaches the
        /// fallback as [Decimal, Float64] and promotes to Nullable(Float64) rather than a Variant.
        if (type->onlyNull())
            continue;
        const auto bare_type = removeLowCardinalityAndNullable(type);
        if (!isNumber(bare_type))
            return nullptr;
        if (isFloat(bare_type))
            has_float = true;
    }

    if (!has_float)
        return nullptr;

    DataTypePtr result = make_intrusive<DataTypeFloat64>();
    if (has_nullable)
        result = makeNullable(result);
    /// LowCardinality wraps Nullable (never the reverse), matching the regular resolver.
    if (all_low_cardinality)
        result = make_intrusive<DataTypeLowCardinality>(result);
    return result;
}
}

DataTypePtr getLeastSupertype(const DataTypes & types, bool allow_lossy_numeric)
{
    /// A lossless common type always wins over the lossy fallback.
    if (auto common_type = getLeastSupertype<LeastSupertypeOnError::Null>(types))
        return common_type;
    if (allow_lossy_numeric)
        if (auto lossy_type = tryGetLossyNumericSupertype(types))
            return lossy_type;
    return getLeastSupertype<LeastSupertypeOnError::Throw>(types);
}

DataTypePtr getLeastSupertypeOrVariant(const DataTypes & types, bool allow_lossy_numeric)
{
    if (auto common_type = getLeastSupertype<LeastSupertypeOnError::Null>(types))
        return common_type;
    if (allow_lossy_numeric)
        if (auto lossy_type = tryGetLossyNumericSupertype(types))
            return lossy_type;
    return getLeastSupertype<LeastSupertypeOnError::Variant>(types);
}

bool usesLossyNumericSupertype(const DataTypes & types)
{
    return !getLeastSupertype<LeastSupertypeOnError::Null>(types) && tryGetLossyNumericSupertype(types);
}

String getNumericVariantSupertypeHint(const DataTypePtr & type)
{
    const auto * variant_type = typeid_cast<const DataTypeVariant *>(removeLowCardinalityAndNullable(type).get());
    if (!variant_type)
        return {};

    /// Only suggest the setting when enabling it would actually replace the Variant with a
    /// numeric supertype. Mirror the fallback eligibility (all numeric, at least one float):
    /// integer-only sets such as Variant(Int64, UInt64) stay a Variant even with the setting on,
    /// so pointing users at it there would be misleading.
    if (!tryGetLossyNumericSupertype(variant_type->getVariants()))
        return {};

    /// Only the result type is visible here, not whether it was inferred (setting applies) or
    /// stored/cast (it does not), so the wording stays conditional.
    return ". If it is the inferred common type of if/multiIf/coalesce/ifNull/array/map over numeric "
           "arguments, enable setting 'allow_lossy_numeric_supertype' to use a numeric supertype instead";
}

DataTypePtr tryGetLeastSupertype(const DataTypes & types)
{
    return getLeastSupertype<LeastSupertypeOnError::Null>(types);
}

DataTypePtr promoteBoolForComparison(DataTypePtr common_type, const DataTypes & types)
{
    auto is_bool = [](const DataTypePtr & t) { return isBool(t) || isSimpleAggregateFunctionOfBool(*t); };
    for (const auto & type : types)
    {
        bool replaced = false;
        auto result = replaceNestedTypesInPair(common_type, type,
            [&](const DataTypePtr & leaf, const DataTypePtr & type_leaf) -> DataTypePtr
            {
                if (is_bool(leaf) && !is_bool(type_leaf) && leaf->equals(*type_leaf))
                {
                    replaced = true;
                    return make_intrusive<DataTypeUInt8>();
                }
                return leaf;
            },
            /*left_is_common_type=*/ true);
        if (replaced && result)
            common_type = std::move(result);
    }
    return common_type;
}

template<>
DataTypePtr getLeastSupertype<LeastSupertypeOnError::Dynamic>(const DataTypes & types)
{
    auto common_type = getLeastSupertype<LeastSupertypeOnError::Null>(types);
    if (common_type)
        return common_type;
    return make_intrusive<DataTypeDynamic>();
}

template <LeastSupertypeOnError on_error>
DataTypePtr getLeastSupertype(const TypeIndexSet & types)
{
    if (types.empty())
        return make_intrusive<DataTypeNothing>();

    if (types.size() == 1)
    {
        WhichDataType which(*types.begin());
        if (which.isNothing())
            return make_intrusive<DataTypeNothing>();

    #define DISPATCH(TYPE) \
        if (which.idx == TypeIndex::TYPE) \
            return make_intrusive<DataTypeNumber<TYPE>>(); /// NOLINT

        FOR_NUMERIC_TYPES(DISPATCH)
    #undef DISPATCH

        if (which.isString())
            return make_intrusive<DataTypeString>();

        return throwOrReturn<on_error>(types, "because cannot get common type by type indexes with non-simple types", ErrorCodes::NO_COMMON_TYPE);
    }

    if (types.contains(TypeIndex::String))
    {
        bool only_string = types.size() == 2 && types.contains(TypeIndex::Nothing);
        if (!only_string)
            return throwOrReturn<on_error>(types, "because some of them are String and some of them are not", ErrorCodes::NO_COMMON_TYPE);

        return make_intrusive<DataTypeString>();
    }

    auto numeric_type = getNumericType<on_error>(types);
    if (numeric_type)
        return numeric_type;

    return throwOrReturn<on_error>(types, "", ErrorCodes::NO_COMMON_TYPE);
}

DataTypePtr getLeastSupertypeOrString(const TypeIndexSet & types)
{
    return getLeastSupertype<LeastSupertypeOnError::String>(types);
}

DataTypePtr tryGetLeastSupertype(const TypeIndexSet & types)
{
    return getLeastSupertype<LeastSupertypeOnError::Null>(types);
}

template DataTypePtr getLeastSupertype<LeastSupertypeOnError::Throw>(const DataTypes & types);
template DataTypePtr getLeastSupertype<LeastSupertypeOnError::Throw>(const TypeIndexSet & types);

}
