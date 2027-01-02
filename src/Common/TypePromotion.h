#pragma once

#include <Common/typeid_cast.h>

namespace DB
{

/// clang cannot verify the attribute through the casts in the body.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunknown-warning-option"
#pragma clang diagnostic ignored "-Wlifetime-safety-lifetimebound-violation"
/* This base class adds public methods:
 *  -       Derived * as<Derived>()
 *  - const Derived * as<Derived>() const
 *  -       Derived & as<Derived &>()
 *  - const Derived & as<Derived &>() const
 */

template <class Base>
class TypePromotion
{
    friend Base;

private:
    TypePromotion() = default;

public:
    template <class Derived, class Self>
    decltype(auto) as(this Self && self [[clang::lifetimebound]])
    {
        using Object = std::remove_reference_t<Self>;
        using Target = std::remove_reference_t<Derived>;
        using Promoted = std::conditional_t<std::is_const_v<Object>, const Base, Base>;
        using Result = std::conditional_t<std::is_const_v<Object>, const Target, Target>;

        Promoted & base = self;
        if constexpr (std::is_reference_v<Derived>)
            return typeid_cast<Result &>(base);
        else
            return typeid_cast<Result *>(&base);
    }
};
#pragma clang diagnostic pop

}
