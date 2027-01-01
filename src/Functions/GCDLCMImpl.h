#pragma once

#include <DataTypes/NumberTraits.h>
#include <Common/Exception.h>
#include <base/extended_types.h>
#include <limits>
#include <type_traits>

#include "config.h"


namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
}


template <typename A, typename B, typename Impl, typename Name>
struct GCDLCMImpl
{
    using ResultType = typename NumberTraits::ResultOfAdditionMultiplication<A, B>::Type;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// Documentation-only: the legacy widening accepts wider integers than `NativeInteger`
    /// (e.g. `Int128`) and resolves the result type via the arithmetic promotion matrix,
    /// which the current DSL cannot express. Keep the legacy `getReturnTypeImpl` authoritative.
    static constexpr auto signature_documentation = "(Integer, Integer) -> Integer";

    template <typename Result = ResultType>
    static Result apply(A a, B b)
    {
        throwIfDivisionLeadsToFPE(typename NumberTraits::ToInteger<A>::Type(a), typename NumberTraits::ToInteger<B>::Type(b));
        throwIfDivisionLeadsToFPE(typename NumberTraits::ToInteger<B>::Type(b), typename NumberTraits::ToInteger<A>::Type(a));

        using Int = typename NumberTraits::ToInteger<Result>::Type;

        if constexpr (is_signed_v<Result>)
        {
            /// The absolute value of the minimal signed value does not fit into its type. Only the signed arguments are
            /// checked: `Int` does not hold all values of an unsigned argument as wide as it.
            Int a_s = static_cast<Int>(a);
            Int b_s = static_cast<Int>(b);
            Int min = std::numeric_limits<Int>::lowest();
            Int max = std::numeric_limits<Int>::max();
            if (unlikely((is_signed_v<A> && (a_s == min || a_s == max)) || (is_signed_v<B> && (b_s == min || b_s == max))))
                throw Exception(ErrorCodes::DECIMAL_OVERFLOW,
                                "Intermediate result overflow (signed a = {}, signed b = {}, min = {}, max = {})",
                                a_s, b_s, min, max);
        }

        return Impl::applyImpl(a, b);
    }

    /// The absolute value of an argument in the unsigned type of the width of the result, which holds it exactly.
    template <typename T>
    static make_unsigned_t<typename NumberTraits::ToInteger<ResultType>::Type> absoluteValue(T x)
    {
        using Int = typename NumberTraits::ToInteger<ResultType>::Type;
        using Unsigned = make_unsigned_t<Int>;
        if constexpr (is_signed_v<T>)
        {
            const Int value = static_cast<Int>(x);
            return static_cast<Unsigned>(value < 0 ? -value : value);
        }
        else
            return static_cast<Unsigned>(x);
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = false; /// exceptions (and a non-trivial algorithm)
#endif
};

}
