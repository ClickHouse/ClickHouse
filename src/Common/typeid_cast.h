#pragma once

#include <type_traits>
#include <typeinfo>
#include <memory>

#include <base/defines.h>

namespace boost
{
template <typename T> class intrusive_ptr;
}


[[noreturn]] void throwBadTypeidCast(const std::type_info & from, const std::type_info & to);


/// Whether `a` and `b` describe the same type. All C++ code, libc++ included, is linked into the `clickhouse` executable,
/// also in glibc builds, where only the C library is a shared library (and the FIPS provider of OpenSSL, a C library too).
/// So each type has one `std::type_info` object and their addresses are compared. `std::type_info::operator==` of libc++
/// relies on the same uniqueness when it compares the addresses of the names (except on Apple arm64, where RTTI can come
/// from several images).
[[nodiscard]] inline bool typeidEquals(const std::type_info & a, const std::type_info & b) noexcept
{
    chassert((&a == &b) == (a == b), "Two `std::type_info` objects of the same type");
    return &a == &b;
}


/// clang cannot verify the attribute through the casts in the body.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunknown-warning-option"
#pragma clang diagnostic ignored "-Wlifetime-safety-lifetimebound-violation"
/** Checks type by comparing typeid.
  * The exact match of the type is checked. That is, cast to the ancestor will be unsuccessful.
  * In the rest, behaves like a dynamic_cast.
  */
template <typename To, typename From>
requires std::is_reference_v<To>
To typeid_cast(From & from [[clang::lifetimebound]]) noexcept(false)
{
    if constexpr (std::is_same_v<std::remove_cv_t<From>, std::remove_cvref_t<To>>)
        return static_cast<To>(from);
    else
    {
        if (typeidEquals(typeid(from), typeid(To)))
            return static_cast<To>(from);

        throwBadTypeidCast(typeid(from), typeid(To));
    }
}


template <typename To, typename From>
requires std::is_pointer_v<To>
To typeid_cast(From * from [[clang::lifetimebound]]) noexcept
{
    if constexpr (std::is_same_v<std::remove_cv_t<From>, std::remove_cv_t<std::remove_pointer_t<To>>>)
        return static_cast<To>(from);
    else
    {
        if (from && typeidEquals(typeid(*from), typeid(std::remove_pointer_t<To>)))
            return static_cast<To>(from);
        return nullptr;
    }
}
#pragma clang diagnostic pop

namespace detail
{

template <typename T>
struct is_shared_ptr : std::false_type
{
};

template <typename T>
struct is_shared_ptr<std::shared_ptr<T>> : std::true_type
{
};

template <typename T>
inline constexpr bool is_shared_ptr_v = is_shared_ptr<T>::value;

template <typename T>
struct is_intrusive_ptr : std::false_type
{
};

template <typename T>
struct is_intrusive_ptr<boost::intrusive_ptr<T>> : std::true_type
{
};

template <typename T>
inline constexpr bool is_intrusive_ptr_v = is_intrusive_ptr<T>::value;

}

template <typename To, typename From>
requires detail::is_shared_ptr_v<To>
To typeid_cast(const std::shared_ptr<From> & from) noexcept
{
    if constexpr (std::is_same_v<std::remove_cv_t<From>, std::remove_cv_t<typename To::element_type>>)
        return std::static_pointer_cast<typename To::element_type>(from);
    else
    {
        if (from && typeidEquals(typeid(*from), typeid(typename To::element_type)))
            return std::static_pointer_cast<typename To::element_type>(from);
        return nullptr;
    }
}

template <typename To, typename From>
requires detail::is_intrusive_ptr_v<To>
To typeid_cast(const boost::intrusive_ptr<From> & from) noexcept
{
    using ToElement = typename To::element_type;
    if constexpr (std::is_same_v<std::remove_cv_t<From>, std::remove_cv_t<ToElement>>)
        return To(static_cast<ToElement *>(from.get()));
    else
    {
        if (from && typeidEquals(typeid(*from), typeid(ToElement)))
            return To(static_cast<ToElement *>(from.get()));
        return nullptr;
    }
}
