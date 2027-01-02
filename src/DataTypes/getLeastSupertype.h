#pragma once

#include <array>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeInterval.h>
#include <Common/IntervalKind.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace DB
{

enum class LeastSupertypeOnError : uint8_t
{
    Throw,
    String,
    Null,
    Variant,
    /// When there is no common supertype, return Dynamic instead of throwing.
    /// Use this policy when the result must be storable in a ColumnDynamic
    /// (e.g. for typing Field values that will be inserted into Dynamic columns).
    Dynamic,
};

/** Get data type that covers all possible values of passed data types.
  * If there is no such data type, throws an exception.
  *
  * Examples: least common supertype for UInt8, Int8 - Int16.
  * Examples: there is no least common supertype for Array(UInt8), Int8.
  */
template <LeastSupertypeOnError on_error = LeastSupertypeOnError::Throw>
DataTypePtr getLeastSupertype(const DataTypes & types);

/// Same as above but return String type instead of throwing exception.
/// All types can be cast to String, because they can be serialized to String.
DataTypePtr getLeastSupertypeOrString(const DataTypes & types);

/// Same as getLeastSupertype but in case when there is no supertype for provided types
/// it uses Variant of these types as a supertype. Any type can be cast to a Variant
/// that contains this type.
/// As nested Variants are not allowed, if one of the types is Variant, it's variants
/// are used in the resulting Variant.
/// Examples:
/// (UInt64, String) -> Variant(UInt64, String)
/// (Array(UInt64), Array(String)) -> Variant(Array(UInt64), Array(String))
/// (Variant(UInt64, String), Array(UInt32)) -> Variant(UInt64, String, Array(UInt32))
DataTypePtr getLeastSupertypeOrVariant(const DataTypes & types);

/// Resolver used by if/multiIf/coalesce/ifNull/array/map. Tries the lossless common type
/// first. If there is none and allow_lossy_numeric is set, an all-numeric set of types
/// (e.g. Decimal + Float64, Int64 + Float64) resolves to the numeric supertype Float64
/// (matching arithmetic promotion). When neither applies, throws NO_COMMON_TYPE.
DataTypePtr getLeastSupertype(const DataTypes & types, bool allow_lossy_numeric);

/// Same as above but falls back to a Variant of the types when there is no lossless or
/// lossy numeric common type, instead of throwing.
/// With per_tuple_element, Tuples of one size get the common type of each element without the lossy numeric
/// fallback, so only the elements without a common type become a Variant: (Tuple(UInt8, UInt8), Tuple(UInt8, String)) -> Tuple(UInt8, Variant(String, UInt8)).
/// Named Tuples are matched by name, with the union of their elements: (Tuple(x UInt64), Tuple(x UInt64, y String)) -> Tuple(x UInt64, y String).
/// Arrays get the common type of their elements and Maps with a common key type that of their values: (Array(UInt8), Array(String)) -> Array(Variant(String, UInt8)).
DataTypePtr getLeastSupertypeOrVariant(const DataTypes & types, bool allow_lossy_numeric, bool per_tuple_element);

/// Same as above but return nullptr instead of throwing exception.
DataTypePtr tryGetLeastSupertype(const DataTypes & types);

/// Replaces a `Bool` of `common_type`, a common type of `types`, by `UInt8` where one of `types` has an `UInt8`
/// in that place, so that a `Bool` and an integer are compared by value, as `=` does.
DataTypePtr promoteBoolForComparison(DataTypePtr common_type, const DataTypes & types);

/// True if `getLeastSupertype(types, true)` and `getLeastSupertypeOrVariant(types, true)` resolve `types` to the lossy
/// numeric supertype, i.e. there is no lossless common type and the lossy fallback applies.
bool usesLossyNumericSupertype(const DataTypes & types);

/// If `type` is a Variant whose alternatives are all numeric (after removing any
/// Nullable/LowCardinality wrappers), returns a hint pointing at the
/// `allow_lossy_numeric_supertype` setting, suitable for appending to an aggregate
/// function "illegal type" error. Returns an empty string for any other type, so callers
/// can append it unconditionally.
String getNumericVariantSupertypeHint(const DataTypePtr & type);

using TypeIndexSet = UnorderedSetWithMemoryTracking<TypeIndex>;

template <LeastSupertypeOnError on_error = LeastSupertypeOnError::Throw>
DataTypePtr getLeastSupertype(const TypeIndexSet & types);

DataTypePtr getLeastSupertypeOrString(const TypeIndexSet & types);

DataTypePtr tryGetLeastSupertype(const TypeIndexSet & types);

/// A vector that shows the conversion rates to the next Interval type starting from NanoSecond
constexpr std::array<int, 11> interval_conversions = {1, 1000, 1000, 1000, 60, 60, 24, 7, 4, 3, 4};

}
