#pragma once

#include <cstddef>
#include <iterator>
#include <ranges>
#include <type_traits>

namespace collections
{

namespace internal
{
    /// Random access iterator over consecutive values of `CountingType`, yielding them converted to `ResultType`.
    /// Unlike the iterator of `std::views::iota`, it declares `std::random_access_iterator_tag` as its `iterator_category`,
    /// so the classic algorithms (`std::lower_bound`, `std::partition_point`, `std::distance`, ...) advance it in O(1).
    template <typename ResultType, typename CountingType>
    class CountingIterator
    {
    public:
        using iterator_category = std::random_access_iterator_tag;
        using iterator_concept = std::random_access_iterator_tag;
        using value_type = ResultType;
        using difference_type = std::common_type_t<std::ptrdiff_t, std::make_signed_t<decltype(CountingType{} - CountingType{})>>;
        using reference = ResultType;
        using pointer = void;

        constexpr CountingIterator() = default;
        constexpr explicit CountingIterator(CountingType value_) : value(value_) {}

        constexpr ResultType operator*() const { return static_cast<ResultType>(value); }
        constexpr ResultType operator[](difference_type n) const { return static_cast<ResultType>(static_cast<CountingType>(value + n)); }

        constexpr CountingIterator & operator++() { ++value; return *this; }
        constexpr CountingIterator operator++(int) { auto copy = *this; ++value; return copy; }
        constexpr CountingIterator & operator--() { --value; return *this; }
        constexpr CountingIterator operator--(int) { auto copy = *this; --value; return copy; }

        constexpr CountingIterator & operator+=(difference_type n) { value = static_cast<CountingType>(value + n); return *this; }
        constexpr CountingIterator & operator-=(difference_type n) { value = static_cast<CountingType>(value - n); return *this; }

        friend constexpr CountingIterator operator+(CountingIterator it, difference_type n) { return it += n; }
        friend constexpr CountingIterator operator+(difference_type n, CountingIterator it) { return it += n; }
        friend constexpr CountingIterator operator-(CountingIterator it, difference_type n) { return it -= n; }

        friend constexpr difference_type operator-(CountingIterator lhs, CountingIterator rhs)
        {
            return static_cast<difference_type>(lhs.value) - static_cast<difference_type>(rhs.value);
        }

        friend constexpr bool operator==(CountingIterator lhs, CountingIterator rhs) { return lhs.value == rhs.value; }
        friend constexpr auto operator<=>(CountingIterator lhs, CountingIterator rhs) { return lhs.value <=> rhs.value; }

    private:
        CountingType value{};
    };

    /// Half-closed interval [begin, end) of values of `CountingType`, yielding them converted to `ResultType`.
    template <typename ResultType, typename CountingType>
    class CountingRange : public std::ranges::view_interface<CountingRange<ResultType, CountingType>>
    {
    public:
        using iterator = CountingIterator<ResultType, CountingType>;

        constexpr CountingRange() = default;
        constexpr CountingRange(CountingType begin_, CountingType end_) : first(begin_), last(end_) {}

        [[nodiscard]] constexpr iterator begin() const { return first; }
        [[nodiscard]] constexpr iterator end() const { return last; }

    private:
        iterator first;
        iterator last;
    };

    template <typename ResultType, typename CountingType, typename BeginType, typename EndType>
    constexpr auto rangeImpl(BeginType begin, EndType end)
    {
        return CountingRange<ResultType, CountingType>(static_cast<CountingType>(begin), static_cast<CountingType>(end));
    }
}


/// For loop adaptor which is used to iterate through a half-closed interval [begin, end).
/// The parameters `begin` and `end` can have any integral or enum types.
template <typename BeginType, typename EndType>
requires((std::is_integral_v<BeginType> || std::is_enum_v<BeginType>) &&
         (std::is_integral_v<EndType> || std::is_enum_v<EndType>) &&
         (!std::is_enum_v<BeginType> || !std::is_enum_v<EndType> || std::is_same_v<BeginType, EndType>))
constexpr auto range(BeginType begin, EndType end)
{
    if constexpr (std::is_integral_v<BeginType> && std::is_integral_v<EndType>)
    {
        using CommonType = std::common_type_t<BeginType, EndType>;
        return internal::rangeImpl<CommonType, CommonType>(begin, end);
    }
    else if constexpr (std::is_enum_v<BeginType>)
    {
        return internal::rangeImpl<BeginType, std::underlying_type_t<BeginType>>(begin, end);
    }
    else
    {
        return internal::rangeImpl<EndType, std::underlying_type_t<EndType>>(begin, end);
    }
}


/// For loop adaptor which is used to iterate through a half-closed interval [0, end).
/// The parameter `end` can have any integral or enum type.
/// The same as range(0, end).
template <typename Type>
requires(std::is_integral_v<Type> || std::is_enum_v<Type>)
constexpr auto range(Type end)
{
    if constexpr (std::is_integral_v<Type>)
        return internal::rangeImpl<Type, Type>(0, end);
    else
        return internal::rangeImpl<Type, std::underlying_type_t<Type>>(0, end);
}

}

template <typename ResultType, typename CountingType>
inline constexpr bool std::ranges::enable_borrowed_range<collections::internal::CountingRange<ResultType, CountingType>> = true;
