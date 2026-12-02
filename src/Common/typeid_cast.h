#pragma once

#include <type_traits>
#include <typeinfo>
#include <memory>


[[noreturn]] void throwBadTypeidCast(const std::type_info & from, const std::type_info & to);


/// Whether `a` and `b` describe the same type. Each type has one `std::type_info` object in the binary, so their addresses
/// are compared: the same assumption as `std::type_info::operator==` of libc++, which compares the addresses of the names.
[[nodiscard]] inline bool typeidEquals(const std::type_info & a, const std::type_info & b) noexcept
{
    return &a == &b;
}


/** Checks type by comparing typeid.
  * The exact match of the type is checked. That is, cast to the ancestor will be unsuccessful.
  * In the rest, behaves like a dynamic_cast.
  */
template <typename To, typename From>
requires std::is_reference_v<To>
To typeid_cast(From & from) noexcept(false)
{
    if (typeidEquals(typeid(From), typeid(To)) || typeidEquals(typeid(from), typeid(To)))
        return static_cast<To>(from);

    throwBadTypeidCast(typeid(from), typeid(To));
}


template <typename To, typename From>
requires std::is_pointer_v<To>
To typeid_cast(From * from) noexcept
{
    if (typeidEquals(typeid(From), typeid(std::remove_pointer_t<To>)) || (from && typeidEquals(typeid(*from), typeid(std::remove_pointer_t<To>))))
        return static_cast<To>(from);
    return nullptr;
}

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

}

template <typename To, typename From>
requires detail::is_shared_ptr_v<To>
To typeid_cast(const std::shared_ptr<From> & from) noexcept
{
    if (typeidEquals(typeid(From), typeid(typename To::element_type)) || (from && typeidEquals(typeid(*from), typeid(typename To::element_type))))
        return std::static_pointer_cast<typename To::element_type>(from);
    return nullptr;
}
