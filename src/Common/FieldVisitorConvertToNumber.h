#pragma once

#include <Common/Exception.h>
#include <Common/FieldVisitors.h>
#include <Common/NaNUtils.h>
#include <Core/AccurateComparison.h>
#include <base/demangle.h>
#include <type_traits>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_CONVERT_TYPE;
}


/** Converts numeric value of any type to specified type. */
template <typename T>
class FieldVisitorConvertToNumber : public StaticVisitor<T>
{
public:
    T operator() (const Null &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert NULL to {}", demangle(typeid(T).name()));
    }

    T operator() (const String &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert String to {}", demangle(typeid(T).name()));
    }

    T operator() (const Array &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert Array to {}", demangle(typeid(T).name()));
    }

    T operator() (const Tuple &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert Tuple to {}", demangle(typeid(T).name()));
    }

    T operator() (const Map &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert Map to {}", demangle(typeid(T).name()));
    }

    T operator() (const Object &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert Object to {}", demangle(typeid(T).name()));
    }

    T operator() (const ObjectWithSource &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert Object to {}", demangle(typeid(T).name()));
    }

    T operator() (const UInt64 & x) const { return T(x); }
    T operator() (const Int64 & x) const { return T(x); }
    T operator() (const UUID & x) const { return T(x.toUnderType()); }
    T operator() (const IPv4 & x) const { return T(x.toUnderType()); }
    T operator() (const IPv6 & x) const { return T(x.toUnderType()); }

    T operator() (const Float64 & x) const
    {
        /// Converting to `bool` is a truthiness test, not a numeric cast, so no range check is done:
        /// every non-zero value is `true`, including `NaN`, the infinities and values outside `{0, 1}`.
        /// This is the same rule the logical functions apply to non-constant columns (`x != 0`), so
        /// range-checking here would make `SELECT 1 OR 2.0` throw while `SELECT 1 OR materialize(2.0)`
        /// returns `1`, see issue #71904.
        if constexpr (std::is_same_v<T, bool>)
        {
            return x != 0;
        }
        else
        {
            if constexpr (!is_floating_point<T>)
            {
                /// Conversion of infinite values to integer is undefined.
                if (!isFinite(x))
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert infinite value to integer type");

                /// Use precision-correct float-vs-integer comparison via `accurate::greaterOp` / `accurate::lessOp`.
                /// A naive `x > Float64(numeric_limits<T>::max())` is wrong for wide integer types
                /// (`Int64`, `UInt64`, `Int128`, `UInt128`, `Int256`, `UInt256`): when `numeric_limits<T>::max()`
                /// has more than 53 significant bits, converting it to `Float64` rounds it UP, so the comparison
                /// fails to reject `Float64` values equal to that rounded-up boundary, leading to undefined
                /// behavior in the subsequent `static_cast<T>(x)` (UBSan: "value 1.84467e+19 is outside the range
                /// of representable values of type 'unsigned long'", see issue #103817).
                if (accurate::greaterOp(x, std::numeric_limits<T>::max())
                    || accurate::lessOp(x, std::numeric_limits<T>::lowest()))
                {
                    throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert out of range floating point value to integer type");
                }
            }

            if constexpr (std::is_same_v<Decimal256, T>)
            {
                return Int256(x);
            }
            else if constexpr (std::is_same_v<Decimal512, T>)
            {
                return Int512(x);
            }
            else
            {
                return T(x);
            }
        }
    }

    template <typename U>
    T operator() (const DecimalField<U> & x) const
    {
        /// See the `Float64` overload: converting to `bool` asks whether the value is non-zero.
        /// Dividing by the scale multiplier first would report `0.5` as `false`.
        if constexpr (std::is_same_v<T, bool>)
            return x.getValue().value != 0;
        else if constexpr (is_floating_point<T>)
            return x.getValue().template convertTo<T>() / x.getScaleMultiplier().template convertTo<T>();
        else
            return (x.getValue() / x.getScaleMultiplier()).template convertTo<T>();
    }

    T operator() (const AggregateFunctionStateData &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert AggregateFunctionStateData to {}", demangle(typeid(T).name()));
    }

    T operator() (const CustomType &) const
    {
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "Cannot convert CustomType to {}", demangle(typeid(T).name()));
    }

    T operator() (const NumberLiteral & x) const
    {
        /// Resolve to a concrete numeric type first: an integer literal wider than 2^53 would lose
        /// precision if it went through Float64.
        const Field resolved = Field(x).resolveNumberLiteral();
        return applyVisitor(*this, resolved);
    }

    template <typename U>
    requires is_big_int_v<U>
    T operator() (const U & x) const
    {
        if constexpr (is_decimal<T>)
            return static_cast<T>(static_cast<typename T::NativeType>(x));
        else
            return static_cast<T>(x);
    }

    T operator() (const bool & x) const { return T(x); }
};

extern template class FieldVisitorConvertToNumber<Int8>;
extern template class FieldVisitorConvertToNumber<UInt8>;
extern template class FieldVisitorConvertToNumber<Int16>;
extern template class FieldVisitorConvertToNumber<UInt16>;
extern template class FieldVisitorConvertToNumber<Int32>;
extern template class FieldVisitorConvertToNumber<UInt32>;
extern template class FieldVisitorConvertToNumber<Int64>;
extern template class FieldVisitorConvertToNumber<UInt64>;
extern template class FieldVisitorConvertToNumber<Int128>;
extern template class FieldVisitorConvertToNumber<UInt128>;
extern template class FieldVisitorConvertToNumber<Int256>;
extern template class FieldVisitorConvertToNumber<UInt256>;
extern template class FieldVisitorConvertToNumber<Int512>;
extern template class FieldVisitorConvertToNumber<UInt512>;
//extern template class FieldVisitorConvertToNumber<BFloat16>;
extern template class FieldVisitorConvertToNumber<Float32>;
extern template class FieldVisitorConvertToNumber<Float64>;

}
