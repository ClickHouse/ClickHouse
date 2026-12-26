#pragma once

#include <base/defines.h>

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace DB
{

/// A vector that keeps its first `N` elements inline and allocates through `Allocator` beyond them.
/// Like `absl::InlinedVector`, it keeps more elements inline if they fit in the space of the heap pointer and capacity,
/// so `N = 0` is a vector of 24 bytes that has inline storage only for elements of up to 16 bytes.
///
/// It has the size and layout of `absl::InlinedVector<T, N>`, but leaves the inline storage uninitialized on
/// construction, and it gives the exception guarantees of `std::vector`: an allocation or an element constructor
/// that throws while the vector grows leaves it unchanged, and no operation leaks memory when an element
/// constructor throws. Elements are relocated by moving, so their move constructor must not throw.
template <typename T, size_t N, typename Allocator = std::allocator<T>>
requires std::is_nothrow_move_constructible_v<T> && std::is_nothrow_destructible_v<T>
class InlinedVector
{
    static_assert(std::is_empty_v<Allocator> && std::is_default_constructible_v<Allocator>, "The allocator is not stored");
    static_assert(std::is_same_v<typename std::allocator_traits<Allocator>::value_type, T>);

public:
    using value_type = T;
    using allocator_type = Allocator;
    using size_type = size_t;
    using difference_type = ptrdiff_t;
    using reference = T &;
    using const_reference = const T &;
    using pointer = T *;
    using const_pointer = const T *;
    using iterator = T *;
    using const_iterator = const T *;
    using reverse_iterator = std::reverse_iterator<iterator>;
    using const_reverse_iterator = std::reverse_iterator<const_iterator>;

    InlinedVector() noexcept = default; /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    explicit InlinedVector(size_t n) { resizeImpl(n, n, ValueConstruct{}); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    InlinedVector(size_t n, const T & value) { resizeImpl(n, n, FillConstruct{value}); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    InlinedVector(std::initializer_list<T> list) { assign(list.begin(), list.end()); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

    template <std::forward_iterator It>
    InlinedVector(It first, It last) { assign(first, last); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

    InlinedVector(const InlinedVector & other) { assign(other.begin(), other.end()); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    InlinedVector(InlinedVector && other) noexcept { takeFrom(other); } /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)

    InlinedVector & operator=(const InlinedVector & other)
    {
        if (this != &other)
            assign(other.begin(), other.end());
        return *this;
    }

    InlinedVector & operator=(InlinedVector && other) noexcept
    {
        if (this != &other)
        {
            destroyAll();
            takeFrom(other);
        }
        return *this;
    }

    ~InlinedVector() { destroyAll(); }

    [[nodiscard]] size_t size() const { return metadata >> 1; }
    [[nodiscard]] bool empty() const { return size() == 0; }
    [[nodiscard]] size_t capacity() const { return isAllocated() ? storage.allocated.capacity : inline_capacity; }

    [[nodiscard]] T * data()
    {
        if (isAllocated()) [[unlikely]]
            return allocatedData();
        return inlinedData();
    }

    [[nodiscard]] const T * data() const
    {
        if (isAllocated()) [[unlikely]]
            return allocatedData();
        return inlinedData();
    }

    [[nodiscard]] T * begin() { return data(); }
    [[nodiscard]] T * end() { return data() + size(); }
    [[nodiscard]] const T * begin() const { return data(); }
    [[nodiscard]] const T * end() const { return data() + size(); }
    [[nodiscard]] const T * cbegin() const { return begin(); }
    [[nodiscard]] const T * cend() const { return end(); }
    [[nodiscard]] reverse_iterator rbegin() { return reverse_iterator(end()); }
    [[nodiscard]] reverse_iterator rend() { return reverse_iterator(begin()); }
    [[nodiscard]] const_reverse_iterator rbegin() const { return const_reverse_iterator(end()); }
    [[nodiscard]] const_reverse_iterator rend() const { return const_reverse_iterator(begin()); }

    [[nodiscard]] T & operator[](size_t i) { chassert(i < size()); return data()[i]; }
    [[nodiscard]] const T & operator[](size_t i) const { chassert(i < size()); return data()[i]; }
    [[nodiscard]] T & front() { checkNotEmpty(); return data()[0]; }
    [[nodiscard]] const T & front() const { checkNotEmpty(); return data()[0]; }
    [[nodiscard]] T & back() { checkNotEmpty(); return data()[size() - 1]; }
    [[nodiscard]] const T & back() const { checkNotEmpty(); return data()[size() - 1]; }

    template <typename... Args>
    T & emplace_back(Args &&... args) /// NOLINT(readability-identifier-naming)
    {
        /// One test of the allocated bit for both the capacity and the data.
        const bool allocated = isAllocated();
        const size_t old_size = size();
        if (old_size == (allocated ? storage.allocated.capacity : inline_capacity)) [[unlikely]]
        {
            /// The element is made before the allocation only if that is trivial, so a refused allocation has nothing to undo.
            if constexpr (pass_by_value && sizeof...(Args) == 1 && (std::is_same_v<std::remove_cvref_t<Args>, T> && ...)
                && std::is_trivially_constructible_v<T, Args &&...>)
                return growAndEmplaceBackValue(T(std::forward<Args>(args)...));
            else
                return growAndEmplaceBack(std::forward<Args>(args)...);
        }
        T * elements = inlinedData();
        if (allocated) [[unlikely]]
            elements = allocatedData();
        T * element = std::construct_at(elements + old_size, std::forward<Args>(args)...);
        metadata += 2;
        return *element;
    }

    void push_back(const T & value) { emplace_back(value); } /// NOLINT(readability-identifier-naming)
    void push_back(T && value) { emplace_back(std::move(value)); } /// NOLINT(readability-identifier-naming)

    void pop_back() /// NOLINT(readability-identifier-naming)
    {
        std::destroy_at(std::addressof(back()));
        metadata -= 2;
    }

    /// Like `std::vector::erase`.
    T * erase(const T * first, const T * last)
    {
        chassert(begin() <= first && first <= last && last <= end());
        T * const begin = data();
        T * const pos = begin + (first - begin);
        if (first == last)
            return pos;
        T * const new_end = std::move(pos + (last - first), end(), pos);
        std::destroy(new_end, end());
        setSize(new_end - begin);
        return pos;
    }

    /// Keeps the allocated storage, like `std::vector`.
    void clear()
    {
        std::destroy_n(data(), size());
        setSize(0);
    }

    void reserve(size_t n)
    {
        if (n <= capacity())
            return;
        T * new_data = allocate(n);
        relocate(data(), size(), new_data);
        replaceStorage(new_data, n, size());
    }

    void resize(size_t n) { resizeImpl(n, grownCapacity(n), ValueConstruct{}); }
    void resize(size_t n, const T & value) { resizeImpl(n, grownCapacity(n), FillConstruct{value}); }

    /// Like `std::vector::assign`, the vector is left empty if an element constructor throws into existing storage.
    template <std::forward_iterator It>
    void assign(It first, It last)
    {
        if constexpr (std::is_same_v<It, T *> || std::is_same_v<It, const T *>)
            chassert(first == last || last <= begin() || end() <= first);
        const auto n = static_cast<size_t>(std::ranges::distance(first, last));
        if (n <= capacity())
        {
            clear();
            copyConstruct(first, last, data());
            setSize(n);
            return;
        }

        T * new_data = allocate(n);
        try
        {
            copyConstruct(first, last, new_data);
        }
        catch (...)
        {
            deallocate(new_data, n);
            throw;
        }
        std::destroy_n(data(), size());
        replaceStorage(new_data, n, n);
    }

    friend bool operator==(const InlinedVector & lhs, const InlinedVector & rhs)
    {
        return std::equal(lhs.begin(), lhs.end(), rhs.begin(), rhs.end());
    }

private:
    struct Allocated
    {
        T * data;
        size_t capacity;
    };

    static constexpr size_t inline_capacity = std::max(N, sizeof(Allocated) / sizeof(T));
    static_assert(inline_capacity <= std::numeric_limits<ptrdiff_t>::max() / sizeof(T));

    union Storage
    {
        Allocated allocated;
        /// At least one byte, because `inline_capacity` can be zero and there are no arrays of zero length.
        alignas(T) std::byte inlined[std::max<size_t>(inline_capacity * sizeof(T), 1)];
    };

    /// Relocation by `memcpy` needs only a trivial move constructor and destructor, unlike `std::is_trivially_copyable`,
    /// which `std::pair` fails because of its assignment.
    static constexpr bool trivially_relocatable = std::is_trivially_move_constructible_v<T> && std::is_trivially_destructible_v<T>;
    /// Such a value is passed to the growth path in registers instead of through the stack.
    static constexpr bool pass_by_value = trivially_relocatable && std::is_trivially_copy_constructible_v<T> && sizeof(T) <= 16;

    /// The constructors of a range of elements: they construct `[first, last)` or, if they throw, destroy what they constructed.
    struct ValueConstruct
    {
        void operator()(T * first, T * last) const { std::uninitialized_value_construct(first, last); }
    };

    struct FillConstruct
    {
        const T & value;
        void operator()(T * first, T * last) const { std::uninitialized_fill(first, last, value); }
    };

    /// `(size << 1) | is_allocated`, as in `absl::InlinedVector`.
    size_t metadata = 0;
    /// Uninitialized until used: only the first `size` inline elements are ever read.
    Storage storage;

    [[nodiscard]] bool isAllocated() const { return metadata & 1; }
    void setSize(size_t n)
    {
        chassert(n <= capacity());
        metadata = (n << 1) | (metadata & 1);
    }

    /// Checked in release too, like `std::vector` with the hardening of libc++.
    void checkNotEmpty() const
    {
        if (empty()) [[unlikely]]
            __builtin_trap();
    }

    /// The empty `asm` cannot be speculated, so `data` stays a predicted branch: a `cmov` between the two pointers puts the
    /// load of the metadata on the dependency chain of every element access, which made a push and pop loop 1.4x slower.
    [[nodiscard]] T * allocatedData() const
    {
        T * result = storage.allocated.data;
        asm("" : "+r"(result));
        return result;
    }

    [[nodiscard]] T * inlinedData() { return reinterpret_cast<T *>(storage.inlined); }
    [[nodiscard]] const T * inlinedData() const { return reinterpret_cast<const T *>(storage.inlined); }

    [[nodiscard]] static constexpr size_t max_size() { return std::numeric_limits<ptrdiff_t>::max() / sizeof(T); } /// NOLINT(readability-identifier-naming)

    static T * allocate(size_t n)
    {
        if (n > max_size()) [[unlikely]]
            throwLengthError();
        Allocator allocator;
        return std::allocator_traits<Allocator>::allocate(allocator, n);
    }

    [[noreturn]] NO_INLINE static void throwLengthError() { throw std::length_error("InlinedVector is too large"); }

    static void deallocate(T * p, size_t n) noexcept
    {
        Allocator allocator;
        std::allocator_traits<Allocator>::deallocate(allocator, p, n);
    }

    /// Constructs copies of `[first, last)` in the uninitialized `out` or, if a copy or the iterator throws, destroys
    /// those already made. `std::uninitialized_copy` advances the iterator before it counts the last copy.
    template <typename It>
    static void copyConstruct(It first, It last, T * out)
    {
        if constexpr (std::is_pointer_v<It>)
        {
            std::uninitialized_copy(first, last, out);
        }
        else
        {
            T * current = out;
            try
            {
                for (; first != last; ++first)
                {
                    std::construct_at(current, *first);
                    ++current;
                }
            }
            catch (...)
            {
                std::destroy(out, current);
                throw;
            }
        }
    }

    /// Moves `n` elements from `from` to the uninitialized `to` and destroys them in `from`.
    static void relocate(T * from, size_t n, T * to) noexcept
    {
        if constexpr (trivially_relocatable)
        {
            if (n)
                std::memcpy(static_cast<void *>(to), static_cast<const void *>(from), n * sizeof(T));
        }
        else
        {
            std::uninitialized_move_n(from, n, to);
            std::destroy_n(from, n);
        }
    }

    [[nodiscard]] size_t grownCapacity(size_t required) const { return std::max(capacity() * 2, required); }

    /// The elements are already relocated or destroyed.
    void replaceStorage(T * new_data, size_t new_capacity, size_t new_size) noexcept
    {
        chassert(new_size <= new_capacity);
        if (isAllocated())
            deallocate(storage.allocated.data, storage.allocated.capacity);
        storage.allocated = {new_data, new_capacity};
        metadata = (new_size << 1) | 1;
    }

    void destroyAll() noexcept
    {
        std::destroy_n(data(), size());
        if (isAllocated())
            deallocate(storage.allocated.data, storage.allocated.capacity);
        metadata = 0;
    }

    /// Requires this vector to be empty and not allocated.
    void takeFrom(InlinedVector & other) noexcept
    {
        chassert(metadata == 0);
        if (trivially_relocatable || other.isAllocated())
            storage = other.storage;
        else
            relocate(other.inlinedData(), other.size(), inlinedData());
        metadata = other.metadata;
        other.metadata = 0;
    }

    template <typename... Args>
    NO_INLINE T & growAndEmplaceBack(Args &&... args) { return growAndEmplaceBackImpl(std::forward<Args>(args)...); }

    NO_INLINE T & growAndEmplaceBackValue(T value) { return growAndEmplaceBackImpl(std::move(value)); }

    /// The new element is constructed before the old ones are moved, because `args` may refer to one of them.
    template <typename... Args>
    ALWAYS_INLINE T & growAndEmplaceBackImpl(Args &&... args)
    {
        const size_t old_size = size();
        const size_t new_capacity = grownCapacity(old_size + 1);
        T * new_data = allocate(new_capacity);
        T * element = new_data + old_size;
        try
        {
            std::construct_at(element, std::forward<Args>(args)...);
        }
        catch (...)
        {
            deallocate(new_data, new_capacity);
            throw;
        }
        relocate(data(), old_size, new_data);
        replaceStorage(new_data, new_capacity, old_size + 1);
        return *element;
    }

    /// `new_capacity` is used only if the vector must grow.
    template <typename Construct>
    ALWAYS_INLINE void resizeImpl(size_t n, size_t new_capacity, const Construct & construct)
    {
        const size_t old_size = size();
        if (n <= old_size)
        {
            std::destroy(data() + n, data() + old_size);
            setSize(n);
        }
        else if (n <= capacity())
        {
            construct(data() + old_size, data() + n);
            setSize(n);
        }
        else
            growAndResize(n, new_capacity, construct);
    }

    template <typename Construct>
    NO_INLINE void growAndResize(size_t n, size_t new_capacity, const Construct & construct)
    {
        const size_t old_size = size();
        T * new_data = allocate(new_capacity);
        try
        {
            construct(new_data + old_size, new_data + n);
        }
        catch (...)
        {
            deallocate(new_data, new_capacity);
            throw;
        }
        relocate(data(), old_size, new_data);
        replaceStorage(new_data, new_capacity, n);
    }
};

}
