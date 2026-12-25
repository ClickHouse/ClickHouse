#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/InlinedVector.h>
#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>

#include <absl/container/inlined_vector.h>

#include <new>
#include <string>
#include <thread>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

using DB::InlinedVector;

namespace
{

template <typename T, size_t N>
constexpr bool same_size_as_absl = sizeof(InlinedVector<T, N>) == sizeof(absl::InlinedVector<T, N>)
    && alignof(InlinedVector<T, N>) == alignof(absl::InlinedVector<T, N>)
    && sizeof(DB::InlinedVectorWithMemoryTracking<T, N>) == sizeof(absl::InlinedVector<T, N>);

static_assert(same_size_as_absl<const void *, 5>);
static_assert(same_size_as_absl<const char *, 7>);
static_assert(same_size_as_absl<UInt8, 64>);
static_assert(same_size_as_absl<UInt8, 3>);
static_assert(same_size_as_absl<UInt32, 6>);
static_assert(same_size_as_absl<UInt64, 1>);
static_assert(same_size_as_absl<std::string, 4>);
static_assert(same_size_as_absl<std::pair<const void *, void *>, 16>);
static_assert(sizeof(InlinedVector<size_t, 7>) == 64);
static_assert(sizeof(InlinedVector<UInt64, 0>) == 24);
static_assert(sizeof(InlinedVector<std::string, 0>) == 24);

/// Counts live elements and refuses to be copied once `copies_left` reaches zero. It fills the space of the heap pointer
/// and capacity, so a vector of it keeps exactly `N` elements inline.
struct Element
{
    static inline int live = 0;
    static inline int copies_left = -1;
    static inline int copies = 0;

    int value = 0;
    char padding[12] = {};

    Element() { ++live; }
    Element(int value_) : value(value_) { ++live; } /// NOLINT(google-explicit-constructor)
    Element(const Element & other) : value(other.value)
    {
        if (copies_left == 0)
            throw std::runtime_error("copy");
        if (copies_left > 0)
            --copies_left;
        ++live;
        ++copies;
    }
    Element(Element && other) noexcept : value(other.value) { ++live; }
    Element & operator=(const Element &) = default;
    Element & operator=(Element &&) noexcept = default;
    ~Element() { --live; }

    bool operator==(const Element & other) const { return value == other.value; }
};

/// Live bytes of `CountingAllocator`, which refuses to allocate once `allocations_left` reaches zero.
size_t live_bytes = 0;
int allocations_left = -1;

template <typename T>
struct CountingAllocator
{
    using value_type = T;

    CountingAllocator() = default;
    template <typename U>
    CountingAllocator(const CountingAllocator<U> &) {} /// NOLINT(google-explicit-constructor)

    T * allocate(size_t n)
    {
        if (allocations_left == 0)
            throw std::bad_alloc();
        if (allocations_left > 0)
            --allocations_left;
        live_bytes += n * sizeof(T);
        return std::allocator<T>().allocate(n);
    }

    void deallocate(T * p, size_t n) noexcept
    {
        live_bytes -= n * sizeof(T);
        std::allocator<T>().deallocate(p, n);
    }
};

using Vector = InlinedVector<Element, 2, CountingAllocator<Element>>;

struct InlinedVectorTest : ::testing::Test
{
    void TearDown() override
    {
        EXPECT_EQ(Element::live, 0);
        EXPECT_EQ(live_bytes, 0u);
        Element::copies_left = -1;
        allocations_left = -1;
    }
};

std::vector<int> values(const Vector & v)
{
    std::vector<int> result;
    for (const auto & e : v)
        result.push_back(e.value);
    return result;
}

}

TEST_F(InlinedVectorTest, GrowAndShrink)
{
    Vector v;
    for (int i = 0; i < 100; ++i)
        v.emplace_back(i);
    EXPECT_EQ(v.size(), 100u);
    EXPECT_GE(v.capacity(), 100u);
    for (int i = 0; i < 100; ++i)
        EXPECT_EQ(v[i].value, i);
    v.pop_back();
    EXPECT_EQ(v.back().value, 98);
    v.resize(3);
    EXPECT_EQ(values(v), (std::vector<int>{0, 1, 2}));
    v.resize(5, Element(7));
    EXPECT_EQ(values(v), (std::vector<int>{0, 1, 2, 7, 7}));
    v.erase(v.begin() + 1, v.begin() + 3);
    EXPECT_EQ(values(v), (std::vector<int>{0, 7, 7}));
    v.erase(std::remove(v.begin(), v.end(), Element(7)), v.end());
    EXPECT_EQ(values(v), (std::vector<int>{0}));
    v.clear();
    EXPECT_TRUE(v.empty());
}

TEST_F(InlinedVectorTest, PushBackOfOwnElementWhileGrowing)
{
    Vector v{1, 2};
    EXPECT_EQ(v.size(), v.capacity());
    v.push_back(v[0]);
    v.push_back(v[2]);
    v.push_back(v.back());
    EXPECT_EQ(values(v), (std::vector<int>{1, 2, 1, 1, 1}));
}

TEST_F(InlinedVectorTest, RefusedAllocationLeavesVectorUnchanged)
{
    Vector v{1, 2};
    allocations_left = 0;
    EXPECT_THROW(v.emplace_back(3), std::bad_alloc);
    EXPECT_THROW(v.reserve(10), std::bad_alloc);
    EXPECT_THROW(v.resize(10), std::bad_alloc);
    Vector small{1};
    const Element three[] = {1, 2, 3};
    EXPECT_THROW(small.assign(std::begin(three), std::end(three)), std::bad_alloc);
    EXPECT_EQ(values(small), (std::vector<int>{1}));
    EXPECT_EQ(values(v), (std::vector<int>{1, 2}));
    EXPECT_EQ(v.capacity(), 2u);

    allocations_left = -1;
    v.push_back(3);
    allocations_left = 0;
    v.push_back(4);
    EXPECT_THROW(v.push_back(5), std::bad_alloc);
    EXPECT_EQ(values(v), (std::vector<int>{1, 2, 3, 4}));
}

TEST_F(InlinedVectorTest, ThrowingCopyLeavesVectorUnchangedWhileGrowing)
{
    Vector v{1, 2};
    Element extra(3);
    Element::copies_left = 0;
    EXPECT_THROW(v.push_back(extra), std::runtime_error);
    EXPECT_THROW(v.resize(10, extra), std::runtime_error);
    EXPECT_EQ(values(v), (std::vector<int>{1, 2}));
    EXPECT_EQ(v.capacity(), 2u);
}

TEST_F(InlinedVectorTest, ThrowingCopyDoesNotLeak)
{
    Vector heap{1, 2, 3, 4, 5};
    Vector inlined{1, 2};

    for (int copies = 0; copies < 5; ++copies)
    {
        Element::copies_left = copies;
        EXPECT_THROW(Vector{heap}, std::runtime_error);
        Element::copies_left = copies;
        EXPECT_THROW(Vector(heap.begin(), heap.end()), std::runtime_error);
        Element::copies_left = -1;
        Vector target{9};
        Element::copies_left = copies;
        EXPECT_THROW(target = heap, std::runtime_error);
    }
    Element::copies_left = 1;
    EXPECT_THROW(Vector{inlined}, std::runtime_error);
    Element::copies_left = -1;
    EXPECT_EQ(Vector(heap), heap);
}

TEST_F(InlinedVectorTest, MoveAndCopy)
{
    for (int size : {0, 1, 2, 3, 10})
    {
        Vector source;
        for (int i = 0; i < size; ++i)
            source.emplace_back(i);
        const auto expected = values(source);

        Vector copy(source);
        EXPECT_EQ(values(copy), expected);

        Vector moved(std::move(source));
        EXPECT_EQ(values(moved), expected);
        EXPECT_TRUE(source.empty()); /// NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved)

        Vector assigned{5, 6, 7};
        assigned = std::move(moved);
        EXPECT_EQ(values(assigned), expected);

        Vector copy_assigned{5, 6, 7};
        copy_assigned = assigned;
        EXPECT_EQ(values(copy_assigned), expected);
        EXPECT_EQ(copy_assigned, assigned);

        std::swap(copy_assigned, source);
        EXPECT_EQ(values(source), expected);
        EXPECT_TRUE(copy_assigned.empty());
    }
}

TEST(InlinedVector, EraseEmptyRangeKeepsElements)
{
    for (size_t size : {2, 5})
    {
        InlinedVector<std::string, 2> v(size, "value");
        EXPECT_EQ(v.erase(v.begin() + 1, v.begin() + 1), v.begin() + 1);
        EXPECT_EQ(v.size(), size);
        for (const auto & s : v)
            EXPECT_EQ(s, "value");
    }
}

/// A type with trivial copy and move constructors, but a user-declared constructor from a non-const reference.
struct MutatingCopy
{
    int value = 0;
    char padding[12] = {};

    MutatingCopy() = default;
    explicit MutatingCopy(int value_) : value(value_) {}
    MutatingCopy(const MutatingCopy &) = default;
    MutatingCopy(MutatingCopy &&) = default;
    MutatingCopy(MutatingCopy & other) : value(other.value + 100) { other.value = -1; } /// NOLINT
    MutatingCopy & operator=(const MutatingCopy &) = default;
};

TEST(InlinedVector, EmplaceBackWhileGrowingUsesTheChosenConstructor)
{
    InlinedVector<MutatingCopy, 1> v;
    v.emplace_back(1);
    MutatingCopy source(8);
    v.emplace_back(source);
    EXPECT_EQ(v.back().value, 108);
    EXPECT_EQ(source.value, -1);

    InlinedVector<MutatingCopy, 1, CountingAllocator<MutatingCopy>> refused;
    refused.emplace_back(42);
    allocations_left = 0;
    EXPECT_THROW(refused.emplace_back(refused[0]), std::bad_alloc);
    allocations_left = -1;
    EXPECT_EQ(refused[0].value, 42);
}

/// Trivially copyable, but its copy constructor is explicit, so copy-initialization picks the converting constructor.
struct ExplicitCopy
{
    int value = 0;
    char padding[12] = {};

    explicit ExplicitCopy(int value_) : value(value_) {}
    explicit ExplicitCopy(const ExplicitCopy &) = default; /// NOLINT(google-explicit-constructor)
    ExplicitCopy(ExplicitCopy &&) = default;
    template <typename U>
    requires std::is_same_v<std::remove_cvref_t<U>, ExplicitCopy>
    ExplicitCopy(U & other) : value(other.value + 100) {} /// NOLINT(google-explicit-constructor)
};

TEST(InlinedVector, EmplaceBackWhileGrowingKeepsExplicitCopy)
{
    InlinedVector<ExplicitCopy, 1> v;
    const ExplicitCopy source(7);
    v.emplace_back(source);
    v.emplace_back(source);
    EXPECT_EQ(v[0].value, 7);
    EXPECT_EQ(v[1].value, 7);
}

/// A C++20 forward iterator: its rvalue dereference is deleted, so it has no C++17 `iterator_traits`.
struct ConceptOnlyForwardIterator
{
    using iterator_concept = std::forward_iterator_tag;
    using value_type = int;
    using difference_type = std::ptrdiff_t;

    const int * position = nullptr;

    const int & operator*() const & { return *position; }
    const int & operator*() const && = delete;
    ConceptOnlyForwardIterator & operator++()
    {
        ++position;
        return *this;
    }
    ConceptOnlyForwardIterator operator++(int)
    {
        auto previous = *this;
        ++*this;
        return previous;
    }
    bool operator==(const ConceptOnlyForwardIterator &) const = default;
};

TEST(InlinedVector, ConstructFromConceptOnlyForwardIterator)
{
    static_assert(std::forward_iterator<ConceptOnlyForwardIterator>);
    const int source[] = {21, 42, 63};
    InlinedVector<int, 2> v(ConceptOnlyForwardIterator{source}, ConceptOnlyForwardIterator{source + 3});
    EXPECT_EQ(v.size(), 3u);
    EXPECT_EQ(v.back(), 63);
}

TEST(InlinedVector, ReserveBeyondMaxSizeThrowsLengthError)
{
    DB::InlinedVectorWithMemoryTracking<UInt8, 4> v;
    EXPECT_THROW(v.reserve(size_t(1) << 63), std::length_error);
    EXPECT_TRUE(v.empty());
}

TEST(InlinedVector, InlineCapacityIsAsInAbsl)
{
    EXPECT_EQ((InlinedVector<UInt64, 1>().capacity()), (absl::InlinedVector<UInt64, 1>().capacity()));
    EXPECT_EQ((InlinedVector<UInt8, 3>().capacity()), (absl::InlinedVector<UInt8, 3>().capacity()));
    EXPECT_EQ((InlinedVector<UInt32, 6>().capacity()), (absl::InlinedVector<UInt32, 6>().capacity()));
    EXPECT_EQ((InlinedVector<std::string, 4>().capacity()), (absl::InlinedVector<std::string, 4>().capacity()));
    EXPECT_EQ((InlinedVector<std::pair<const void *, void *>, 1>().capacity()), 1u);
    EXPECT_EQ((InlinedVector<UInt64, 0>().capacity()), 2u);
    EXPECT_EQ((InlinedVector<std::string, 0>().capacity()), 0u);
}

TEST(InlinedVector, WithoutInlineElements)
{
    InlinedVector<std::string, 0> v;
    for (int i = 0; i < 10; ++i)
        v.emplace_back(std::to_string(i));
    EXPECT_EQ(v.size(), 10u);
    EXPECT_EQ(v.back(), "9");

    InlinedVector<std::string, 0> copy(v);
    InlinedVector<std::string, 0> moved(std::move(v));
    EXPECT_EQ(copy, moved);
    EXPECT_TRUE(v.empty()); /// NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved)
    v = copy;
    v.resize(3);
    EXPECT_EQ(v.back(), "2");
}

struct Aggregate
{
    int value;
};

TEST(InlinedVector, EmplaceBackOfAggregateWhileGrowing)
{
    InlinedVector<Aggregate, 1> v;
    v.emplace_back(41);
    v.emplace_back(42);
    EXPECT_EQ(v.size(), 2u);
    EXPECT_EQ(v[0].value, 41);
    EXPECT_EQ(v[1].value, 42);
}

/// An element whose unary `operator&` does not return its address.
struct OverloadedAddressOf
{
    static inline int live = 0;
    int value = 0;

    OverloadedAddressOf() { ++live; }
    OverloadedAddressOf(const OverloadedAddressOf &) { ++live; }
    OverloadedAddressOf(OverloadedAddressOf &&) noexcept { ++live; }
    ~OverloadedAddressOf() { --live; }
    int * operator&() { return &value; } /// NOLINT(google-runtime-operator)
};

TEST(InlinedVector, PopBackDestroysElementWithOverloadedAddressOf)
{
    {
        InlinedVector<OverloadedAddressOf, 2> v(3);
        v.pop_back();
        v.pop_back();
        EXPECT_EQ(OverloadedAddressOf::live, 1);
    }
    EXPECT_EQ(OverloadedAddressOf::live, 0);
}

/// A forward iterator over `Element`s that throws when it is advanced after `throw_after_copies` copies of `Element`.
struct ThrowingIterator
{
    using iterator_category = std::forward_iterator_tag;
    using value_type = Element;
    using difference_type = std::ptrdiff_t;
    using pointer = const Element *;
    using reference = const Element &;

    const Element * current = nullptr;
    int throw_after_copies = 0;

    reference operator*() const { return *current; }
    ThrowingIterator & operator++()
    {
        if (Element::copies >= throw_after_copies)
            throw std::runtime_error("increment");
        ++current;
        return *this;
    }
    ThrowingIterator operator++(int)
    {
        auto old = *this;
        ++*this;
        return old;
    }
    bool operator==(const ThrowingIterator & other) const { return current == other.current; }
};

TEST_F(InlinedVectorTest, ThrowingIteratorDoesNotLeak)
{
    const Element source[] = {1, 2, 3, 4, 5};
    for (int throw_after = 1; throw_after <= 5; ++throw_after)
    {
        ThrowingIterator first{source, throw_after};
        ThrowingIterator last{source + 5, throw_after};

        Element::copies = 0;
        EXPECT_THROW(Vector(first, last), std::runtime_error);

        Vector target{9};
        Element::copies = 0;
        EXPECT_THROW(target.assign(first, last), std::runtime_error);
    }
}

TEST(InlinedVectorWithMemoryTracking, RespectsMemoryLimit)
{
    std::thread([]
    {
        DB::ThreadStatus thread_status;
        thread_status.untracked_memory_limit = 0;
        thread_status.memory_tracker.setHardLimit(thread_status.memory_tracker.get() + 1024 * 1024);

        DB::InlinedVectorWithMemoryTracking<UInt64, 4> v{1, 2, 3, 4};
        try
        {
            v.reserve(1024 * 1024);
            FAIL() << "Expected the memory tracker to refuse the allocation";
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED);
        }
        EXPECT_EQ(v.size(), 4u);
        EXPECT_EQ(v.capacity(), 4u);
        EXPECT_EQ(v.back(), 4u);

        const Int64 before = thread_status.memory_tracker.get();
        v.reserve(1024);
        EXPECT_GE(thread_status.memory_tracker.get(), before + 1024 * 8);
    }).join();
}
