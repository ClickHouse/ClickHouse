#pragma once

#include <base/getPageSize.h>
#include <boost/noncopyable.hpp>
#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <Common/Allocator.h>
#include <Common/BitHelpers.h>
#include <Common/PODArray_fwd.h>
#include <Common/memcpySmall.h>

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <numeric>
#include <type_traits>
#include <utility>

#ifndef NDEBUG
#include <sys/mman.h>
#endif

#if defined(ADDRESS_SANITIZER)
#include <sanitizer/common_interface_defs.h>
#endif

/** Whether we can use memcpy instead of a loop with assignment to T from U.
  * It is Ok if types are the same. And if types are integral and of the same size,
  *  example: char, signed char, unsigned char.
  * It's not Ok for int and float.
  * Don't forget to apply std::decay when using this constexpr.
  */
template <typename T, typename U>
constexpr bool memcpy_can_be_used_for_assignment = std::is_same_v<T, U>
    || (std::is_integral_v<T> && std::is_integral_v<U> && sizeof(T) == sizeof(U)); /// NOLINT(misc-redundant-expression)

namespace DB
{

/** A dynamic array for POD types.
  * Designed for a small number of large arrays (rather than a lot of small ones).
  * To be more precise - for use in ColumnVector.
  * It differs from std::vector in that it does not initialize the elements.
  *
  * Made noncopyable so that there are no accidental copies. You can copy the data using `assign` method.
  *
  * Only part of the std::vector interface is supported.
  *
  * The default constructor creates an empty object that does not allocate memory.
  * Then the memory is allocated at least initial_bytes bytes.
  *
  * If you insert elements with push_back, without making a `reserve`, then PODArray is about 2.5 times faster than std::vector.
  *
  * The template parameter `pad_right` - always allocate at the end of the array as many unused bytes.
  * Can be used to make optimistic reading, writing, copying with unaligned SIMD instructions.
  *
  * The template parameter `pad_left` - always allocate memory before 0th element of the array (rounded up to the whole number of elements)
  *  and zero initialize -1th element. It allows to use -1th element that will have value 0.
  * This gives performance benefits when converting an array of offsets to array of sizes.
  *
  * Some methods using allocator have TAllocatorParams variadic arguments.
  * These arguments will be passed to corresponding methods of TAllocator.
  * Example: pointer to Arena, that is used for allocations.
  *
  * Why Allocator is not passed through constructor, as it is done in C++ standard library?
  * Because sometimes we have many small objects, that share same allocator with same parameters,
  *  and we must avoid larger object size due to storing the same parameters in each object.
  * This is required for states of aggregate functions.
  *
  * An array that has both paddings and uses the default allocator (`PaddedPODArray`, the array of columns)
  *  can also refer to memory that it does not own, see `borrow`.
  *
  * TODO Pass alignment to Allocator.
  * TODO Allow greater alignment than alignof(T). Example: array of char aligned to page size.
  */
static constexpr size_t empty_pod_array_size = 1024;
alignas(std::max_align_t) extern const char empty_pod_array[empty_pod_array_size];

/** Keeps alive the memory that an array refers to without owning it, see `PODArray::borrow`.
  * The owner of the memory is behind this interface: another column, an entry of a cache,
  *  a buffer of another library. The array only holds a reference, and the memory must stay valid
  *  and unchanged until the last reference is gone.
  */
class IBorrowedMemoryHolder : public boost::intrusive_ref_counter<IBorrowedMemoryHolder>
{
public:
    virtual ~IBorrowedMemoryHolder() = default;
};

using BorrowedMemoryHolderPtr = boost::intrusive_ptr<const IBorrowedMemoryHolder>;

namespace PODArrayDetails
{

void protectMemoryRegion(void * addr, size_t len, int prot);

[[noreturn]] void throw_alloc_error(); /// NOLINT

/// The amount of memory occupied by the num_elements of the elements.
inline size_t byte_size(size_t num_elements, size_t element_size)
{
    size_t amount = 0;
    if (__builtin_mul_overflow(num_elements, element_size, &amount))
        throw_alloc_error();
    return amount;
}

/// Minimum amount of memory to allocate for num_elements, including padding.
inline size_t minimum_memory_for_elements(size_t num_elements, size_t element_size, size_t pad_left, size_t pad_right)
{
    size_t amount = 0;
    if (__builtin_add_overflow(byte_size(num_elements, element_size), pad_left + pad_right, &amount))
        throw_alloc_error();
    return amount;
}

/// What an array that cannot borrow memory has in place of the holder of the borrowed memory: nothing.
struct NoBorrowedMemoryHolder
{
};

/// Drops the reference that an array had to the holder of its borrowed memory.
/// Not inlined: the arrays only test a pointer in the code that is repeated wherever an array is destroyed or modified.
void releaseBorrowedMemoryHolder(const IBorrowedMemoryHolder * holder) noexcept;

/// For `PODArray::assertOwned`. Not inlined and without arguments: the call is repeated wherever an array
/// is given out for modification.
[[noreturn]] void abortOnModificationOfBorrowedMemory();

}

/** Base class that depend only on size of element, not on element itself.
  * You can static_cast to this class if you want to insert some data regardless to the actual type T.
  */
template <size_t ELEMENT_SIZE, size_t initial_bytes, typename TAllocator, size_t pad_right_, size_t pad_left_>
class PODArrayBase : private boost::noncopyable, private TAllocator    /// empty base optimization
{
public:
    /// Round padding up to an whole number of elements to simplify arithmetic.
    static constexpr size_t pad_right = integerRoundUp(pad_right_, ELEMENT_SIZE);
    /// pad_left is also rounded up to 16 bytes to maintain alignment of allocated memory.
    static constexpr size_t pad_left = integerRoundUp(pad_left_, std::lcm(ELEMENT_SIZE, 16));
    /// Empty array will point to this static memory as padding and begin/end.
    static constexpr char * null = const_cast<char *>(empty_pod_array) + pad_left;

protected:
    static_assert(pad_left <= empty_pod_array_size && "Left Padding exceeds empty_pod_array_size. Is the element size too large?");
    static_assert(pad_left % ELEMENT_SIZE == 0, "pad_left must be multiple of element alignment");

    // If we are using allocator with inline memory, the minimal size of
    // array must be in sync with the size of this memory.
    static_assert(allocatorInitialBytes<TAllocator> == 0
                  || allocatorInitialBytes<TAllocator> == initial_bytes);

    char * c_start          = null;    /// Does not include pad_left.
    char * c_end            = null;
    char * c_end_of_storage = null;    /// Does not include pad_right.

    /// Whether the array can refer to memory that it does not own, see `PODArray::borrow`:
    /// the arrays of columns, which have both paddings and use the default allocator.
    /// The other arrays (in the states of aggregate functions, in hash tables, with memory on the stack or in an arena)
    /// have nothing in place of the holder and no code for it.
    static constexpr bool can_borrow = pad_left_ != 0 && pad_right_ != 0 && std::is_same_v<TAllocator, Allocator<false>>;

    /// Not null if the array refers to memory that it does not own. Then the memory is [c_start, c_end),
    /// and c_end_of_storage is equal to c_start: the array has no capacity, so every method that appends
    /// or reserves goes to `realloc`, which copies the elements to memory of the array's own.
    /// The array has one reference to the holder. It is a plain pointer, not `BorrowedMemoryHolderPtr`,
    /// so that the code repeated at every place that destroys an array is a test of the pointer, see `dealloc`.
    [[no_unique_address]] std::conditional_t<can_borrow, const IBorrowedMemoryHolder *, PODArrayDetails::NoBorrowedMemoryHolder> borrowed_memory_holder{};

    void alloc_for_num_elements(size_t num_elements) /// NOLINT
    {
        alloc(PODArrayDetails::minimum_memory_for_elements(num_elements, ELEMENT_SIZE, pad_left, pad_right));
    }

    template <typename ... TAllocatorParams>
    void alloc(size_t bytes, TAllocatorParams &&... allocator_params)
    {
        char * allocated = reinterpret_cast<char *>(TAllocator::alloc(bytes, std::forward<TAllocatorParams>(allocator_params)...));

        c_start = allocated + pad_left;
        c_end = c_start;
        c_end_of_storage = allocated + bytes - pad_right;
        poisonStorage();

        if (pad_left)
            memset(c_start - ELEMENT_SIZE, 0, ELEMENT_SIZE);
    }

    void dealloc()
    {
        if (c_start == null)
            return;

        if constexpr (can_borrow)
        {
            /// The arrays of columns are destroyed in a lot of places, so the code repeated there is this call.
            deallocImpl();
        }
        else
        {
            unprotect();
            unpoisonStorage();
            TAllocator::free(c_start - pad_left, allocated_bytes());
        }
    }

    /// For `dealloc` of an array that has memory, its own or borrowed.
    NO_INLINE void deallocImpl()
    {
        unprotect();
        unpoisonStorage();

        if constexpr (can_borrow)
        {
            if (borrowed_memory_holder) [[unlikely]]
            {
                /// Borrowed memory is released by its holder. An array that refers to it does not point
                /// to the static memory of empty arrays, so no other place looks at the holder when an array goes away.
                releaseBorrowedMemory();
                return;
            }
        }

        TAllocator::free(c_start - pad_left, allocated_bytes());
    }

    /// The array no longer refers to the borrowed memory. The caller sets the pointers.
    void releaseBorrowedMemory()
    {
        if constexpr (can_borrow)
            PODArrayDetails::releaseBorrowedMemoryHolder(std::exchange(borrowed_memory_holder, nullptr));
    }

    /// Copies the elements from the borrowed memory to newly allocated memory of at least `bytes` bytes
    /// (and enough for the elements), and releases the borrowed memory.
    template <typename ... TAllocatorParams>
    NO_INLINE void reallocBorrowed(size_t bytes, TAllocatorParams &&... allocator_params)
    {
        const char * borrowed_start = c_start;
        size_t size_in_bytes = c_end - c_start;

        bytes = std::max(bytes, PODArrayDetails::minimum_memory_for_elements(size(), ELEMENT_SIZE, pad_left, pad_right));

        /// If the allocation throws, the array still refers to the borrowed memory.
        char * allocated = reinterpret_cast<char *>(TAllocator::alloc(bytes, std::forward<TAllocatorParams>(allocator_params)...));

        c_start = allocated + pad_left;
        c_end = c_start + size_in_bytes;
        c_end_of_storage = allocated + bytes - pad_right;

        /// The element before the borrowed memory is whatever precedes it in the memory of its owner.
        memset(c_start - ELEMENT_SIZE, 0, ELEMENT_SIZE);
        memcpy(c_start, borrowed_start, size_in_bytes);

        /// After the copy: this may free the borrowed memory.
        releaseBorrowedMemory();
        /// Now the storage is the array's own: annotate it as `alloc` does.
        poisonStorage();
    }

    /// For `makeOwned`: only the test is inlined into its callers.
    NO_INLINE void makeOwnedImpl()
    {
        reallocBorrowed(roundUpToPowerOfTwoOrZero(PODArrayDetails::minimum_memory_for_elements(size(), ELEMENT_SIZE, pad_left, pad_right)));
    }

    template <typename ... TAllocatorParams>
    void realloc(size_t bytes, TAllocatorParams &&... allocator_params)
    {
        if (c_start == null)
        {
            alloc(bytes, std::forward<TAllocatorParams>(allocator_params)...);
            return;
        }

        if constexpr (can_borrow)
        {
            if (borrowed_memory_holder) [[unlikely]]
            {
                reallocBorrowed(bytes, std::forward<TAllocatorParams>(allocator_params)...);
                return;
            }
        }

        unprotect();
        unpoisonStorage();

        ptrdiff_t end_diff = c_end - c_start;

        char * allocated = nullptr;
        try
        {
            allocated = reinterpret_cast<char *>(
                TAllocator::realloc(c_start - pad_left, allocated_bytes(), bytes, std::forward<TAllocatorParams>(allocator_params)...));
        }
        catch (...)
        {
            /// The array keeps its storage.
            poisonStorage();
            throw;
        }

        c_start = allocated + pad_left;
        c_end = c_start + end_diff;
        c_end_of_storage = allocated + bytes - pad_right;
        poisonStorage();
    }

    /// Under ASan, the storage is annotated as a double-ended container, so that an access outside of its used part
    /// is reported as a container overflow: `[c_start - ELEMENT_SIZE, c_end + pad_right)` is accessible, the rest
    /// of the storage is not. The element -1 is accessible when there is left padding, because it is zero and may be
    /// read, such as the offset before the first row. ASan cannot poison a part of its 8-byte granules that is followed
    /// by accessible bytes, so the bytes that share a granule with the element -1 stay accessible as well.
    /// The right padding past `c_end` stays accessible, because reading and writing it is allowed by design.
    /// Every change of `c_end` goes through `setEnd`, and the storage is unpoisoned as a whole before it is
    /// given back to the allocator, which may copy or reuse it.
    void annotate(
        const char * old_begin [[maybe_unused]],
        const char * old_end [[maybe_unused]],
        const char * new_begin [[maybe_unused]],
        const char * new_end [[maybe_unused]]) const
    {
#if defined(ADDRESS_SANITIZER)
        /// Borrowed memory belongs to another array, which annotates it. The array that refers to it
        /// has no storage of its own (`c_end_of_storage` is `c_start`) and does not write to it.
        if constexpr (can_borrow)
        {
            if (borrowed_memory_holder)
                return;
        }
        __sanitizer_annotate_double_ended_contiguous_container(
            c_start - pad_left, c_end_of_storage + pad_right, old_begin, old_end, new_begin, new_end);
#endif
    }

    [[nodiscard]] const char * usedBegin() const { return pad_left ? c_start - ELEMENT_SIZE : c_start; }

    void annotateEnd(const char * old_end, const char * new_end) const
    {
        if (old_end != new_end)
            annotate(usedBegin(), old_end + pad_right, usedBegin(), new_end + pad_right);
    }

    /// Set `c_end`. Call it before writing the new elements: they are not accessible until then.
    void setEnd(char * new_end)
    {
        annotateEnd(c_end, new_end);
        c_end = new_end;
    }

    /// For storage whose capacity is accessible, keeping the left padding as it is.
    void poisonUnusedCapacity() const { annotateEnd(c_end_of_storage, c_end); }
    void unpoisonUnusedCapacity() const { annotateEnd(c_end, c_end_of_storage); }

    /// For storage that is accessible as a whole, such as just allocated, and before it is given back to the allocator.
    void poisonStorage() const { annotate(c_start - pad_left, c_end_of_storage + pad_right, usedBegin(), c_end + pad_right); }
    void unpoisonStorage() const { annotate(usedBegin(), c_end + pad_right, c_start - pad_left, c_end_of_storage + pad_right); }

    [[nodiscard]] bool isInitialized() const
    {
        return (c_start != null) && (c_end != null) && (c_end_of_storage != null);
    }

    [[nodiscard]] bool isAllocatedFromStack() const
    {
        static constexpr size_t stack_threshold = TAllocator::getStackThreshold();
        return (stack_threshold > 0) && (allocated_bytes() <= stack_threshold);
    }

    /// For `swap`: the arrays exchange what keeps their borrowed memory alive together with the pointers.
    void swapBorrowedMemoryHolder(PODArrayBase & rhs)
    {
        if constexpr (can_borrow)
            std::swap(borrowed_memory_holder, rhs.borrowed_memory_holder);
    }

    /// NO_INLINE functions for slow paths of otherwise fast small inlinable functions.

    template <typename ... TAllocatorParams>
    NO_INLINE void reserveForNextSize(TAllocatorParams &&... allocator_params)
    {
        if (empty())
        {
            // The allocated memory should be multiplication of ELEMENT_SIZE to hold the element, otherwise,
            // memory issue such as corruption could appear in edge case.
            realloc(std::max(integerRoundUp(initial_bytes, ELEMENT_SIZE),
                             PODArrayDetails::minimum_memory_for_elements(1, ELEMENT_SIZE, pad_left, pad_right)),
                    std::forward<TAllocatorParams>(allocator_params)...);
        }
        else
        {
            size_t bytes = allocated_bytes();
            if constexpr (can_borrow)
            {
                /// Borrowed memory has no capacity and no paddings: count what a full array with these elements has.
                if (borrowed_memory_holder) [[unlikely]]
                    bytes += pad_left + pad_right;
            }
            realloc(bytes * 2, std::forward<TAllocatorParams>(allocator_params)...);
        }
    }

    template <typename ... TAllocatorParams>
    NO_INLINE void reallocPowerOfTwoElements(size_t n, TAllocatorParams &&... allocator_params)
    {
        realloc(roundUpToPowerOfTwoOrZero(PODArrayDetails::minimum_memory_for_elements(n, ELEMENT_SIZE, pad_left, pad_right)), std::forward<TAllocatorParams>(allocator_params)...);
    }

#ifndef NDEBUG
    /// Make memory region readonly with mprotect if it is large enough.
    /// The operation is slow and performed only for debug builds.
    void protectImpl(int prot)
    {
        static size_t PROTECT_PAGE_SIZE = ::getPageSize();

        char * left_rounded_up = reinterpret_cast<char *>((reinterpret_cast<intptr_t>(c_start) - pad_left + PROTECT_PAGE_SIZE - 1) / PROTECT_PAGE_SIZE * PROTECT_PAGE_SIZE);
        char * right_rounded_down = reinterpret_cast<char *>((reinterpret_cast<intptr_t>(c_end_of_storage) + pad_right) / PROTECT_PAGE_SIZE * PROTECT_PAGE_SIZE);

        if (right_rounded_down > left_rounded_up)
        {
            size_t length = right_rounded_down - left_rounded_up;
            PODArrayDetails::protectMemoryRegion(left_rounded_up, length, prot);
        }
    }

    /// Restore memory protection in destructor or realloc for further reuse by allocator.
    bool mprotected = false;
#endif

public:
    [[nodiscard]] bool empty() const { return c_end == c_start; }
    [[nodiscard]] size_t size() const { return (c_end - c_start) / ELEMENT_SIZE; }
    [[nodiscard]] size_t capacity() const { return (c_end_of_storage - c_start) / ELEMENT_SIZE; }

    /// This method is safe to use only for information about memory usage.
    /// For an array that refers to borrowed memory it is the memory of its elements: whoever holds such an array
    /// keeps that much memory in use, and what decides by the memory of columns (when to spill a join or a sort
    /// to disk) must count it. Such an array has no capacity and no paddings of its own, so what compares
    /// this to the size of the elements, to give unused memory back, finds nothing to give back.
    size_t allocated_bytes() const /// NOLINT
    {
        if constexpr (can_borrow)
        {
            if (borrowed_memory_holder) [[unlikely]]
                return c_end - c_start;
        }

        return c_end_of_storage - c_start + pad_right + pad_left;
    }

    void clear() { setEnd(c_start); }

    template <typename ... TAllocatorParams>
    ALWAYS_INLINE void reserve(size_t n, TAllocatorParams &&... allocator_params)
    {
        if (n > capacity())
            reallocPowerOfTwoElements(n, std::forward<TAllocatorParams>(allocator_params)...);
    }

    template <typename ... TAllocatorParams>
    void reserve_exact(size_t n, TAllocatorParams &&... allocator_params) /// NOLINT
    {
        if (n > capacity())
            realloc(PODArrayDetails::minimum_memory_for_elements(n, ELEMENT_SIZE, pad_left, pad_right), std::forward<TAllocatorParams>(allocator_params)...);
    }

    template <typename ... TAllocatorParams>
    void resize(size_t n, TAllocatorParams &&... allocator_params)
    {
        reserve(n, std::forward<TAllocatorParams>(allocator_params)...);
        resize_assume_reserved(n);
    }

    template <typename ... TAllocatorParams>
    void resize_exact(size_t n, TAllocatorParams &&... allocator_params) /// NOLINT
    {
        reserve_exact(n, std::forward<TAllocatorParams>(allocator_params)...);
        resize_assume_reserved(n);
    }

    template <typename ... TAllocatorParams>
    void shrink_to_fit(TAllocatorParams &&... allocator_params)
    {
        /// An array that refers to borrowed memory has no memory of its own to give back.
        if (isBorrowed())
            return;

        realloc(PODArrayDetails::minimum_memory_for_elements(size(), ELEMENT_SIZE, pad_left, pad_right), std::forward<TAllocatorParams>(allocator_params)...);
    }

    void resize_assume_reserved(const size_t n) /// NOLINT
    {
        setEnd(c_start + PODArrayDetails::byte_size(n, ELEMENT_SIZE));
    }

    const char * raw_data() const /// NOLINT
    {
        return c_start;
    }

    template <typename ... TAllocatorParams>
    void push_back_raw(const void * ptr, TAllocatorParams &&... allocator_params) /// NOLINT
    {
        size_t required_capacity = size() + 1;
        if (unlikely(required_capacity > capacity()))
            reserve(required_capacity, std::forward<TAllocatorParams>(allocator_params)...);

        char * old_end = c_end;
        setEnd(old_end + ELEMENT_SIZE);
        memcpy(old_end, ptr, ELEMENT_SIZE);
    }

    /// Whether the array refers to memory that it does not own, see `PODArray::borrow`.
    [[nodiscard]] bool isBorrowed() const
    {
        if constexpr (can_borrow)
            return borrowed_memory_holder != nullptr;
        else
            return false;
    }

    /// If the array refers to borrowed memory, copies the elements to memory of the array's own.
    /// Must be called before the elements are modified in place.
    ALWAYS_INLINE void makeOwned()
    {
        if constexpr (can_borrow)
        {
            if (borrowed_memory_holder) [[unlikely]]
                makeOwnedImpl();
        }
    }

    /// For what gives the array out for modification without `makeOwned`, such as the non-constant accessors
    /// of columns: the array must own its memory. It is checked in debug and sanitizer builds only, as `chassert` is.
    /// Unlike `chassert`, it is a test of a pointer and a call without arguments: no message is built at the place
    /// of the check, which is repeated at every call of such an accessor.
    void assertOwned() const
    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
        if constexpr (can_borrow)
        {
            if (borrowed_memory_holder) [[unlikely]]
                PODArrayDetails::abortOnModificationOfBorrowedMemory();
        }
#endif
    }

    void protect()
    {
#ifndef NDEBUG
        /// Borrowed memory belongs to another object, and the pages around it are not the array's to protect.
        if (isBorrowed())
            return;

        protectImpl(PROT_READ);
        mprotected = true;
#endif
    }

    void unprotect()
    {
#ifndef NDEBUG
        if (mprotected)
            protectImpl(PROT_WRITE);
        mprotected = false;
#endif
    }

    template <typename It1, typename It2>
    void assertNotIntersects(It1 from_begin, It2 from_end)
    {
#if !defined(NDEBUG)
        const char * ptr_begin = reinterpret_cast<const char *>(&*from_begin);
        const char * ptr_end = reinterpret_cast<const char *>(&*from_end);

        /// Also it's safe if the range is empty.
        chassert(!((ptr_begin >= c_start && ptr_begin < c_end) || (ptr_end > c_start && ptr_end <= c_end)) || (ptr_begin == ptr_end));
#else
        UNUSED(from_begin, from_end);
#endif
    }

    ~PODArrayBase()
    {
        dealloc();
    }
};

template <typename T, size_t initial_bytes, typename TAllocator, size_t pad_right_, size_t pad_left_>
class PODArray : public PODArrayBase<sizeof(T), initial_bytes, TAllocator, pad_right_, pad_left_>
{
protected:
    using Base = PODArrayBase<sizeof(T), initial_bytes, TAllocator, pad_right_, pad_left_>;

    T * t_start()                      { return reinterpret_cast<T *>(this->c_start); } /// NOLINT
    T * t_end()                        { return reinterpret_cast<T *>(this->c_end); } /// NOLINT

    const T * t_start() const          { return reinterpret_cast<const T *>(this->c_start); } /// NOLINT
    const T * t_end() const            { return reinterpret_cast<const T *>(this->c_end); } /// NOLINT

public:
    using value_type = T;

    /// We cannot use boost::iterator_adaptor, because it defeats loop vectorization,
    ///  see https://github.com/ClickHouse/ClickHouse/pull/9442

    using iterator = T *;
    using const_iterator = const T *;


    PODArray() = default;

    explicit PODArray(size_t n)
    {
        this->alloc_for_num_elements(n);
        this->setEnd(this->c_end + PODArrayDetails::byte_size(n, sizeof(T)));
    }

    PODArray(size_t n, const T & x)
    {
        this->alloc_for_num_elements(n);
        assign(n, x);
    }

    PODArray(const_iterator from_begin, const_iterator from_end)
    {
        this->alloc_for_num_elements(from_end - from_begin);
        insert(from_begin, from_end);
    }

    PODArray(std::initializer_list<T> il)
    {
        this->reserve(std::size(il));

        for (const auto & x : il)
        {
            this->push_back(x);
        }
    }

    PODArray(PODArray && other) noexcept
    {
        this->swap(other);
    }

    PODArray & operator=(PODArray && other) noexcept
    {
        this->swap(other);
        return *this;
    }

    /** Makes the array refer to `borrowed_size` elements at `borrowed_begin` without copying them, instead of memory of its own.
      * `holder` keeps that memory alive. What the array had before is released.
      *
      * The memory must look like the memory of an array to its readers: `pad_left` bytes before the elements
      *  and `pad_right` bytes after them are readable (a range of elements of another array always is),
      *  and nobody changes the elements while something refers to them.
      *
      * The array does not write to borrowed memory by itself. It has no capacity, so every method that appends
      *  or reserves first copies the elements to memory of the array's own, and after that the array is an ordinary one.
      * But the methods that give out non-constant references, pointers and iterators (`operator[]`, `data`, `begin`
      *  and so on) check nothing: call `makeOwned` before the elements are modified in place.
      */
    void borrow(const T * borrowed_begin, size_t borrowed_size, BorrowedMemoryHolderPtr holder)
        requires Base::can_borrow
    {
        chassert(holder);

        size_t borrowed_bytes = PODArrayDetails::byte_size(borrowed_size, sizeof(T));

        /// This also drops the reference to the holder of the memory that the array referred to before.
        this->dealloc();
        this->c_start = Base::null;
        this->c_end = Base::null;
        this->c_end_of_storage = Base::null;

        if (!borrowed_bytes)
            return;

        this->c_start = const_cast<char *>(reinterpret_cast<const char *>(borrowed_begin));
        this->c_end = this->c_start + borrowed_bytes;
        this->c_end_of_storage = this->c_start;
        /// The reference of `holder` becomes the reference of the array.
        this->borrowed_memory_holder = holder.detach();
    }

    /// What keeps the borrowed memory alive, or nullptr if the array owns its memory.
    /// Another array can refer to a part of the same memory with it.
    [[nodiscard]] BorrowedMemoryHolderPtr getBorrowedMemoryHolder() const
    {
        if constexpr (Base::can_borrow)
            return BorrowedMemoryHolderPtr(this->borrowed_memory_holder);
        else
            return nullptr;
    }

    T * data() { return t_start(); }
    [[nodiscard]] const T * data() const { return t_start(); }

    /// The index is signed to access -1th element without pointer overflow.
    T & operator[] (ssize_t n)
    {
        /// <= size, because taking address of one element past memory range is Ok in C++ (expression like &arr[arr.size()] is perfectly valid).
        chassert((n >= (static_cast<ssize_t>(pad_left_) ? -1 : 0)) && (n <= static_cast<ssize_t>(this->size())));
        return t_start()[n];
    }

    const T & operator[] (ssize_t n) const
    {
        chassert((n >= (static_cast<ssize_t>(pad_left_) ? -1 : 0)) && (n <= static_cast<ssize_t>(this->size())));
        return t_start()[n];
    }

    T & front()             { return t_start()[0]; }
    T & back()              { return t_end()[-1]; }
    [[nodiscard]] const T & front() const { return t_start()[0]; }
    [[nodiscard]] const T & back() const  { return t_end()[-1]; }

    iterator begin()              { return t_start(); }
    iterator end()                { return t_end(); }
    [[nodiscard]] const_iterator begin() const  { return t_start(); }
    [[nodiscard]] const_iterator end() const    { return t_end(); }
    [[nodiscard]] const_iterator cbegin() const { return t_start(); }
    [[nodiscard]] const_iterator cend() const   { return t_end(); }

    /// Same as resize, but zeroes new elements.
    void resize_fill(size_t n) /// NOLINT
    {
        size_t old_size = this->size();
        if (n > old_size)
            this->reserve(n);
        char * old_end = this->c_end;
        this->setEnd(this->c_start + PODArrayDetails::byte_size(n, sizeof(T)));
        if (n > old_size)
            memset(old_end, 0, PODArrayDetails::byte_size(n - old_size, sizeof(T)));
    }

    void resize_fill(size_t n, const T & value) /// NOLINT
    {
        size_t old_size = this->size();
        if (n > old_size)
            this->reserve(n);
        T * old_end = t_end();
        this->setEnd(this->c_start + PODArrayDetails::byte_size(n, sizeof(T)));
        if (n > old_size)
            std::fill(old_end, old_end + (n - old_size), value);
    }

    template <typename U, typename ... TAllocatorParams>
    void push_back(U && x, TAllocatorParams &&... allocator_params) /// NOLINT
    {
        /// Signed: an array that refers to borrowed memory has no capacity, so its free space is negative.
        if (unlikely(this->c_end_of_storage - this->c_end < static_cast<ptrdiff_t>(sizeof(T))))
            this->reserveForNextSize(std::forward<TAllocatorParams>(allocator_params)...);
        T * old_end = t_end();
        this->setEnd(this->c_end + sizeof(T));
        new (reinterpret_cast<void*>(old_end)) T(std::forward<U>(x));
    }

    /** This method doesn't allow to pass parameters for Allocator,
      *  and it couldn't be used if Allocator requires custom parameters.
      */
    template <typename... Args>
    void emplace_back(Args &&... args) /// NOLINT
    {
        /// Signed: an array that refers to borrowed memory has no capacity, so its free space is negative.
        if (unlikely(this->c_end_of_storage - this->c_end < static_cast<ptrdiff_t>(sizeof(T))))
            this->reserveForNextSize();

        T * old_end = t_end();
        this->setEnd(this->c_end + sizeof(T));
        new (old_end) T(std::forward<Args>(args)...);
    }

    void pop_back() /// NOLINT
    {
        this->setEnd(this->c_end - sizeof(T));
    }

    /// Do not insert into the array a piece of itself. Because with the resize, the iterators on themselves can be invalidated.
    template <typename It1, typename It2, typename ... TAllocatorParams>
    void insertPrepare(It1 from_begin, It2 from_end, TAllocatorParams &&... allocator_params)
    {
        this->assertNotIntersects(from_begin, from_end);
        size_t required_capacity = this->size() + (from_end - from_begin);
        if (required_capacity > this->capacity())
            this->reallocPowerOfTwoElements(required_capacity, std::forward<TAllocatorParams>(allocator_params)...);
    }

    /// Do not insert into the array a piece of itself. Because with the resize, the iterators on themselves can be invalidated.
    template <typename It1, typename It2, typename ... TAllocatorParams>
    void insert(It1 from_begin, It2 from_end, TAllocatorParams &&... allocator_params)
    {
        insertPrepare(from_begin, from_end, std::forward<TAllocatorParams>(allocator_params)...);
        insert_assume_reserved(from_begin, from_end);
    }

    /// In contrast to 'insert' this method is Ok even for inserting from itself.
    /// Because we obtain iterators after reserving memory.
    template <typename Container, typename ... TAllocatorParams>
    void insertByOffsets(Container && rhs, size_t from_begin, size_t from_end, TAllocatorParams &&... allocator_params)
    {
        static_assert(memcpy_can_be_used_for_assignment<std::decay_t<T>, std::decay_t<decltype(rhs.front())>>);

        chassert(from_end >= from_begin);
        chassert(from_end <= rhs.size());

        size_t required_capacity = this->size() + (from_end - from_begin);
        if (required_capacity > this->capacity())
            this->reallocPowerOfTwoElements(required_capacity, std::forward<TAllocatorParams>(allocator_params)...);

        size_t bytes_to_copy = PODArrayDetails::byte_size(from_end - from_begin, sizeof(T));
        if (bytes_to_copy)
        {
            char * old_end = this->c_end;
            this->setEnd(old_end + bytes_to_copy);
            memcpy(old_end, reinterpret_cast<const void *>(rhs.begin() + from_begin), bytes_to_copy);
        }
    }

    /// Works under assumption, that it's possible to read up to 15 excessive bytes after `from_end` and this PODArray is padded.
    template <typename It1, typename It2, typename ... TAllocatorParams>
    void insertSmallAllowReadWriteOverflow15(It1 from_begin, It2 from_end, TAllocatorParams &&... allocator_params)
    {
        static_assert(pad_right_ >= PADDING_FOR_SIMD - 1);
        static_assert(sizeof(T) == sizeof(*from_begin));
        insertPrepare(from_begin, from_end, std::forward<TAllocatorParams>(allocator_params)...);
        size_t bytes_to_copy = PODArrayDetails::byte_size(from_end - from_begin, sizeof(T));
        char * old_end = this->c_end;
        this->setEnd(old_end + bytes_to_copy);
        memcpySmallAllowReadWriteOverflow15(old_end, reinterpret_cast<const void *>(&*from_begin), bytes_to_copy);
    }

    /// Do not insert into the array a piece of itself. Because with the resize, the iterators on themselves can be invalidated.
    template <typename It1, typename It2>
    void insert(iterator it, It1 from_begin, It2 from_end)
    {
        static_assert(memcpy_can_be_used_for_assignment<std::decay_t<T>, std::decay_t<decltype(*from_begin)>>);

        size_t bytes_to_copy = PODArrayDetails::byte_size(from_end - from_begin, sizeof(T));
        if (!bytes_to_copy)
            return;

        size_t bytes_to_move = PODArrayDetails::byte_size(end() - it, sizeof(T));

        insertPrepare(from_begin, from_end);

        char * old_end = this->c_end;
        this->setEnd(old_end + bytes_to_copy);

        if (unlikely(bytes_to_move))
            memmove(old_end + bytes_to_copy - bytes_to_move, old_end - bytes_to_move, bytes_to_move);

        memcpy(old_end - bytes_to_move, reinterpret_cast<const void *>(&*from_begin), bytes_to_copy);
    }

    template <typename ... TAllocatorParams>
    void insertFromItself(iterator from_begin, iterator from_end, TAllocatorParams && ... allocator_params)
    {
        static_assert(memcpy_can_be_used_for_assignment<std::decay_t<T>, std::decay_t<decltype(*from_begin)>>);

        /// Convert iterators to indexes because reserve can invalidate iterators
        size_t start_index = from_begin - begin();
        size_t end_index = from_end - begin();
        size_t copy_size = end_index - start_index;

        chassert(start_index <= end_index);

        size_t required_capacity = this->size() + copy_size;
        if (required_capacity > this->capacity())
            this->reallocPowerOfTwoElements(required_capacity, std::forward<TAllocatorParams>(allocator_params)...);

        size_t bytes_to_copy = PODArrayDetails::byte_size(copy_size, sizeof(T));
        if (bytes_to_copy)
        {
            auto begin = this->c_start + PODArrayDetails::byte_size(start_index, sizeof(T));
            char * old_end = this->c_end;
            this->setEnd(old_end + bytes_to_copy);
            memcpy(old_end, reinterpret_cast<const void *>(&*begin), bytes_to_copy);
        }
    }

    template <typename It1, typename It2>
    void insert_assume_reserved(It1 from_begin, It2 from_end) /// NOLINT
    {
        static_assert(memcpy_can_be_used_for_assignment<std::decay_t<T>, std::decay_t<decltype(*from_begin)>>);
        this->assertNotIntersects(from_begin, from_end);

        size_t bytes_to_copy = PODArrayDetails::byte_size(from_end - from_begin, sizeof(T));
        if (bytes_to_copy)
        {
            char * old_end = this->c_end;
            this->setEnd(old_end + bytes_to_copy);
            memcpy(old_end, reinterpret_cast<const void *>(&*from_begin), bytes_to_copy);
        }
    }

    template <typename... TAllocatorParams>
    void swap(PODArray & rhs, TAllocatorParams &&... allocator_params) /// NOLINT(performance-noexcept-swap)
    {
#ifndef NDEBUG
        this->unprotect();
        rhs.unprotect();
#endif

        /// Swap two PODArray objects, arr1 and arr2, that satisfy the following conditions:
        /// - The elements of arr1 are stored on stack.
        /// - The elements of arr2 are stored on heap.
        auto swap_stack_heap = [&](PODArray & arr1, PODArray & arr2)
        {
            size_t stack_size = arr1.size();
            size_t stack_allocated = arr1.allocated_bytes();

            size_t heap_size = arr2.size();
            size_t heap_allocated = arr2.allocated_bytes();

            /// Keep track of the stack content we have to copy.
            char * stack_c_start = arr1.c_start;
            /// The stack memory of arr1 is given to arr2 below, or not used anymore.
            arr1.unpoisonStorage();

            /// arr1 takes ownership of the heap memory of arr2.
            arr1.c_start = arr2.c_start;
            arr1.c_end_of_storage = arr1.c_start + heap_allocated - arr2.pad_right - arr2.pad_left;
            arr1.c_end = arr1.c_start + PODArrayDetails::byte_size(heap_size, sizeof(T));

            /// Allocate stack space for arr2.
            arr2.alloc(stack_allocated, std::forward<TAllocatorParams>(allocator_params)...);
            /// Copy the stack content.
            arr2.setEnd(arr2.c_start + PODArrayDetails::byte_size(stack_size, sizeof(T)));
            memcpy(arr2.c_start, stack_c_start, PODArrayDetails::byte_size(stack_size, sizeof(T)));
        };

        auto do_move = [&](PODArray & src, PODArray & dest)
        {
            if (src.isAllocatedFromStack())
            {
                dest.dealloc();
                dest.alloc(src.allocated_bytes(), std::forward<TAllocatorParams>(allocator_params)...);
                dest.setEnd(dest.c_start + PODArrayDetails::byte_size(src.size(), sizeof(T)));
                memcpy(dest.c_start, src.c_start, PODArrayDetails::byte_size(src.size(), sizeof(T)));

                /// The stack memory of src is not used anymore.
                src.unpoisonStorage();
                src.c_start = Base::null;
                src.c_end = Base::null;
                src.c_end_of_storage = Base::null;
            }
            else
            {
                std::swap(dest.c_start, src.c_start);
                std::swap(dest.c_end, src.c_end);
                std::swap(dest.c_end_of_storage, src.c_end_of_storage);
                dest.swapBorrowedMemoryHolder(src);
            }
        };

        if (!this->isInitialized() && !rhs.isInitialized())
        {
            return;
        }
        if (!this->isInitialized() && rhs.isInitialized())
        {
            do_move(rhs, *this);
            return;
        }
        if (this->isInitialized() && !rhs.isInitialized())
        {
            do_move(*this, rhs);
            return;
        }

        if (this->isAllocatedFromStack() && rhs.isAllocatedFromStack())
        {
            /// The elements are copied past the size of the smaller array.
            this->unpoisonUnusedCapacity();
            rhs.unpoisonUnusedCapacity();

            size_t min_size = std::min(this->size(), rhs.size());
            size_t max_size = std::max(this->size(), rhs.size());

            /// Not `operator[]`, which checks the index against the size.
            T * lhs_data = this->t_start();
            T * rhs_data = rhs.t_start();

            for (size_t i = 0; i < min_size; ++i)
                std::swap(lhs_data[i], rhs_data[i]);

            if (this->size() == max_size)
            {
                for (size_t i = min_size; i < max_size; ++i)
                    rhs_data[i] = lhs_data[i];
            }
            else
            {
                for (size_t i = min_size; i < max_size; ++i)
                    lhs_data[i] = rhs_data[i];
            }

            size_t lhs_size = this->size();
            size_t lhs_allocated = this->allocated_bytes();

            size_t rhs_size = rhs.size();
            size_t rhs_allocated = rhs.allocated_bytes();

            this->c_end_of_storage = this->c_start + rhs_allocated - Base::pad_right - Base::pad_left;
            rhs.c_end_of_storage = rhs.c_start + lhs_allocated - Base::pad_right - Base::pad_left;

            this->c_end = this->c_start + PODArrayDetails::byte_size(rhs_size, sizeof(T));
            rhs.c_end = rhs.c_start + PODArrayDetails::byte_size(lhs_size, sizeof(T));

            this->poisonUnusedCapacity();
            rhs.poisonUnusedCapacity();
        }
        else if (this->isAllocatedFromStack() && !rhs.isAllocatedFromStack())
        {
            swap_stack_heap(*this, rhs);
        }
        else if (!this->isAllocatedFromStack() && rhs.isAllocatedFromStack())
        {
            swap_stack_heap(rhs, *this);
        }
        else
        {
            std::swap(this->c_start, rhs.c_start);
            std::swap(this->c_end, rhs.c_end);
            std::swap(this->c_end_of_storage, rhs.c_end_of_storage);
            this->swapBorrowedMemoryHolder(rhs);
        }
    }

    template <typename... TAllocatorParams>
    void assign(size_t n, const T & x, TAllocatorParams &&... allocator_params)
    {
        this->resize_exact(n, std::forward<TAllocatorParams>(allocator_params)...);
        std::fill(begin(), end(), x);
    }

    template <typename It1, typename It2, typename... TAllocatorParams>
    void assign(It1 from_begin, It2 from_end, TAllocatorParams &&... allocator_params)
    {
        static_assert(memcpy_can_be_used_for_assignment<std::decay_t<T>, std::decay_t<decltype(*from_begin)>>);
        this->assertNotIntersects(from_begin, from_end);

        size_t required_capacity = from_end - from_begin;
        if (required_capacity > this->capacity())
            this->reserve_exact(required_capacity, std::forward<TAllocatorParams>(allocator_params)...);

        size_t bytes_to_copy = PODArrayDetails::byte_size(required_capacity, sizeof(T));
        this->setEnd(this->c_start + bytes_to_copy);
        if (bytes_to_copy)
            memcpy(this->c_start, reinterpret_cast<const void *>(&*from_begin), bytes_to_copy);
    }

    // ISO C++ has strict ambiguity rules, thus we cannot apply TAllocatorParams here.
    void assign(const PODArray & from)
    {
        assign(from.begin(), from.end());
    }

    void erase(const_iterator first, const_iterator last)
    {
        if (this->isBorrowed())
        {
            /// The elements after the range are moved in place.
            size_t first_index = first - begin();
            size_t last_index = last - begin();
            this->makeOwned();
            first = begin() + first_index;
            last = begin() + last_index;
        }

        iterator first_no_const = const_cast<iterator>(first);
        iterator last_no_const = const_cast<iterator>(last);

        size_t items_to_move = end() - last;

        while (items_to_move != 0)
        {
            *first_no_const = *last_no_const;

            ++first_no_const;
            ++last_no_const;

            --items_to_move;
        }

        this->setEnd(reinterpret_cast<char *>(first_no_const));
    }

    void erase(const_iterator pos)
    {
        this->erase(pos, pos + 1);
    }

    bool operator== (const PODArray & rhs) const
    {
        if (this->size() != rhs.size())
            return false;

        const_iterator lhs_it = begin();
        const_iterator rhs_it = rhs.begin();

        while (lhs_it != end())
        {
            if (*lhs_it != *rhs_it)
                return false;

            ++lhs_it;
            ++rhs_it;
        }

        return true;
    }

    bool operator!= (const PODArray & rhs) const
    {
        return !operator==(rhs);
    }
};

template <typename T, size_t initial_bytes, typename TAllocator, size_t pad_right_, size_t pad_left_>
void swap(PODArray<T, initial_bytes, TAllocator, pad_right_, pad_left_> & lhs, PODArray<T, initial_bytes, TAllocator, pad_right_, pad_left_> & rhs) /// NOLINT
{
    lhs.swap(rhs);
}

/// Prevent implicit template instantiation of PODArray for common numeric types

extern template class PODArray<UInt8, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
extern template class PODArray<UInt16, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
extern template class PODArray<UInt32, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
extern template class PODArray<UInt64, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;

extern template class PODArray<Int8, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
extern template class PODArray<Int16, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
extern template class PODArray<Int32, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;
extern template class PODArray<Int64, 4096, Allocator<false>, PADDING_FOR_SIMD - 1, PADDING_FOR_SIMD>;

extern template class PODArray<UInt8, 4096, Allocator<false>, 0, 0>;
extern template class PODArray<UInt16, 4096, Allocator<false>, 0, 0>;
extern template class PODArray<UInt32, 4096, Allocator<false>, 0, 0>;
extern template class PODArray<UInt64, 4096, Allocator<false>, 0, 0>;

extern template class PODArray<Int8, 4096, Allocator<false>, 0, 0>;
extern template class PODArray<Int16, 4096, Allocator<false>, 0, 0>;
extern template class PODArray<Int32, 4096, Allocator<false>, 0, 0>;
extern template class PODArray<Int64, 4096, Allocator<false>, 0, 0>;

}
