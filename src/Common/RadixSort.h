#pragma once

#if !defined(OS_DARWIN) && !defined(OS_FREEBSD)
#include <malloc.h>
#endif
#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>
#include <memory>

#include <base/bit_cast.h>
#include <base/extended_types.h>
#include <base/simd.h>
#include <base/sort.h>
#include <base/sanitizer_defs.h>

#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/TargetSpecific.h>

/** Radix sort, has the following functionality:
  *
  * Can sort unsigned, signed numbers, and floats.
  * Can sort an array of fixed length elements that contain something else besides the key.
  * Can sort an array and form sorted result containing some transformation of elements.
  * Can do partial sort.
  * Customizable radix size.
  *
  * Two flavours of radix sort are implemented:
  *
  * 1. LSB, stable.
  * 2. MSB, unstable, with support for partial sort.
  */


/** A transformation that transforms the bit representation of a key into an unsigned integer number,
  *  that the order relation over the keys will match the order relation over the obtained unsigned numbers.
  * For floats this conversion does the following:
  *  if the signed bit is set, it flips all other bits.
  * In this case, NaN-s are bigger than all normal numbers.
  */
template <typename KeyBits>
struct RadixSortFloatTransform
{
    /// Is it worth writing the result in memory, or is it better to do calculation every time again?
    static constexpr bool transform_is_simple = false;

    static KeyBits NO_SANITIZE_UNSIGNED_OVERFLOW forward(KeyBits x)
    {
        return static_cast<KeyBits>(x ^ ((-(x >> (sizeof(KeyBits) * 8 - 1))) | (KeyBits(1) << (sizeof(KeyBits) * 8 - 1))));
    }

    static KeyBits NO_SANITIZE_UNSIGNED_OVERFLOW backward(KeyBits x)
    {
        return x ^ (((x >> (sizeof(KeyBits) * 8 - 1)) - 1) | (KeyBits(1) << (sizeof(KeyBits) * 8 - 1)));
    }
};


template <typename TElement>
struct RadixSortFloatTraits
{
    /// The type of the element. It can be a structure with a key and some other payload. Or just a key.
    using Element = TElement;

    /// The key to sort by.
    using Key = Element;

    /// Part of the element that you need in the result array.
    /// There are cases when elements are sorted by one part but you need other parts in array of results.
    using Result = Element;

    /// Type for calculating histograms. In the case of a known small number of elements, it can be less than size_t.
    using CountType = uint32_t;

    /// The type to which the key is transformed to do bit operations. This UInt is the same size as the key.
    using KeyBits = std::conditional_t<sizeof(Key) == 8, uint64_t, std::conditional_t<sizeof(Key) == 4, uint32_t, uint16_t>>;

    static constexpr size_t PART_SIZE_BITS = 8;    /// With what pieces of the key, in bits, to do one pass - reshuffle of the array.

    /// Converting a key into KeyBits is such that the order relation over the key corresponds to the order relation over KeyBits.
    using Transform = RadixSortFloatTransform<KeyBits>;

    /// The function to get the key from an array element.
    static Key & extractKey(Element & elem) { return elem; }

    /// The function to get the result part from an array element.
    static Result & extractResult(Element & elem) { return elem; }

    /// Used when fallback to comparison based sorting is needed.
    /// TODO: Correct handling of NaNs, NULLs, etc
    static bool less(Key x, Key y)
    {
        return x < y;
    }

    static bool greater(Key x, Key y)
    {
        return x > y;
    }
};


template <typename KeyBits>
struct RadixSortIdentityTransform
{
    static constexpr bool transform_is_simple = true;

    static KeyBits forward(KeyBits x)     { return x; }
    static KeyBits backward(KeyBits x)    { return x; }
};


template <typename TElement>
struct RadixSortUIntTraits
{
    using Element = TElement;
    using Result = Element;
    using Key = Element;
    using CountType = uint32_t;
    using KeyBits = Key;

    static constexpr size_t PART_SIZE_BITS = 8;

    using Transform = RadixSortIdentityTransform<KeyBits>;

    static Key & extractKey(Element & elem) { return elem; }
    static Result & extractResult(Element & elem) { return elem; }

    static bool less(Key x, Key y)
    {
        return x < y;
    }

    static bool greater(Key x, Key y)
    {
        return x > y;
    }
};


template <typename KeyBits>
struct RadixSortSignedTransform
{
    static constexpr bool transform_is_simple = true;

    static KeyBits forward(KeyBits x)     { return x ^ (KeyBits(1) << (sizeof(KeyBits) * 8 - 1)); }
    static KeyBits backward(KeyBits x)    { return x ^ (KeyBits(1) << (sizeof(KeyBits) * 8 - 1)); }
};


template <typename TElement>
struct RadixSortIntTraits
{
    using Element = TElement;
    using Result = Element;
    using Key = Element;
    using CountType = uint32_t;
    using KeyBits = make_unsigned_t<Key>;

    static constexpr size_t PART_SIZE_BITS = 8;

    using Transform = RadixSortSignedTransform<KeyBits>;

    static Key & extractKey(Element & elem) { return elem; }
    static Result & extractResult(Element & elem) { return elem; }

    static bool less(Key x, Key y)
    {
        return x < y;
    }

    static bool greater(Key x, Key y)
    {
        return x > y;
    }
};


template <typename T>
using RadixSortNumTraits = std::conditional_t<
    is_integer<T>,
    std::conditional_t<is_unsigned_v<T>, RadixSortUIntTraits<T>, RadixSortIntTraits<T>>,
    RadixSortFloatTraits<T>>;


namespace RadixSortDetail
{

template <typename T>
struct SimdLaneType
{
    using Type = void;
};

template <>
struct SimdLaneType<uint8_t>
{
    using Type = uint8_t;
};
template <>
struct SimdLaneType<int8_t>
{
    using Type = int8_t;
};
template <>
struct SimdLaneType<UInt8>
{
    using Type = uint8_t;
};
template <>
struct SimdLaneType<Int8>
{
    using Type = int8_t;
};
template <>
struct SimdLaneType<uint16_t>
{
    using Type = uint16_t;
};
template <>
struct SimdLaneType<int16_t>
{
    using Type = int16_t;
};
template <>
struct SimdLaneType<uint32_t>
{
    using Type = uint32_t;
};
template <>
struct SimdLaneType<int32_t>
{
    using Type = int32_t;
};
template <>
struct SimdLaneType<uint64_t>
{
    using Type = uint64_t;
};
template <>
struct SimdLaneType<int64_t>
{
    using Type = int64_t;
};

template <typename T>
using SimdLaneTypeT = typename SimdLaneType<T>::Type;

template <typename T>
inline constexpr bool is_simd_sortable_int = !std::is_void_v<SimdLaneTypeT<T>>;

template <typename T>
ALWAYS_INLINE void scalarCas(T & a, T & b) noexcept
{
    T lo = a < b ? a : b;
    T hi = a < b ? b : a;
    a = lo;
    b = hi;
}

template <typename V>
ALWAYS_INLINE void vectorCas(V & a, V & b) noexcept
{
    V lo = __builtin_elementwise_min(a, b);
    V hi = __builtin_elementwise_max(a, b);
    a = lo;
    b = hi;
}

template <typename V>
ALWAYS_INLINE void rev4(V & v) noexcept
{
    v = __builtin_shufflevector(v, v, 3, 2, 1, 0);
}

template <typename V>
ALWAYS_INLINE void casPairs4(V & v) noexcept
{
    V s = __builtin_shufflevector(v, v, 1, 0, 3, 2);
    V lo = __builtin_elementwise_min(v, s);
    V hi = __builtin_elementwise_max(v, s);
    v = __builtin_shufflevector(lo, hi, 0, 5, 2, 7);
}

template <typename V>
ALWAYS_INLINE void casHalf4(V & v) noexcept
{
    V s = __builtin_shufflevector(v, v, 2, 3, 0, 1);
    V lo = __builtin_elementwise_min(v, s);
    V hi = __builtin_elementwise_max(v, s);
    v = __builtin_shufflevector(lo, hi, 0, 1, 6, 7);
}

template <typename V>
ALWAYS_INLINE void casMid4(V & v) noexcept
{
    V s = __builtin_shufflevector(v, v, 0, 2, 1, 3);
    V lo = __builtin_elementwise_min(v, s);
    V hi = __builtin_elementwise_max(v, s);
    v = __builtin_shufflevector(lo, hi, 0, 1, 6, 3);
}

template <typename V>
ALWAYS_INLINE void sortVec4(V & v) noexcept
{
    casPairs4(v);
    casHalf4(v);
    casMid4(v);
}

template <typename V>
ALWAYS_INLINE void bitonicClean4(V & v) noexcept
{
    casHalf4(v);
    casPairs4(v);
}

template <typename V>
ALWAYS_INLINE void merge4x4(V & a, V & b) noexcept
{
    rev4(b);
    vectorCas(a, b);
    bitonicClean4(a);
    bitonicClean4(b);
}

template <typename V>
ALWAYS_INLINE void transpose4x4(V & v0, V & v1, V & v2, V & v3) noexcept
{
    V t0 = __builtin_shufflevector(v0, v1, 0, 4, 1, 5);
    V t1 = __builtin_shufflevector(v2, v3, 0, 4, 1, 5);
    V t2 = __builtin_shufflevector(v0, v1, 2, 6, 3, 7);
    V t3 = __builtin_shufflevector(v2, v3, 2, 6, 3, 7);
    v0 = __builtin_shufflevector(t0, t1, 0, 1, 4, 5);
    v1 = __builtin_shufflevector(t0, t1, 2, 3, 6, 7);
    v2 = __builtin_shufflevector(t2, t3, 0, 1, 4, 5);
    v3 = __builtin_shufflevector(t2, t3, 2, 3, 6, 7);
}

template <typename V>
ALWAYS_INLINE void sort8Vec4(V & v0, V & v1) noexcept
{
    sortVec4(v0);
    sortVec4(v1);
    merge4x4(v0, v1);
}

template <typename V>
ALWAYS_INLINE void bitonicClean8(V & a, V & b) noexcept
{
    vectorCas(a, b);
    bitonicClean4(a);
    bitonicClean4(b);
}

template <typename V>
ALWAYS_INLINE void merge8x8(V & a0, V & a1, V & b0, V & b1) noexcept
{
    V r0 = b1;
    V r1 = b0;
    rev4(r0);
    rev4(r1);
    vectorCas(a0, r0);
    vectorCas(a1, r1);
    b0 = r0;
    b1 = r1;
    bitonicClean8(a0, a1);
    bitonicClean8(b0, b1);
}

template <typename V>
ALWAYS_INLINE void sort16Vec4(V & v0, V & v1, V & v2, V & v3) noexcept
{
    vectorCas(v0, v1);
    vectorCas(v2, v3);
    vectorCas(v0, v2);
    vectorCas(v1, v3);
    vectorCas(v1, v2);
    transpose4x4(v0, v1, v2, v3);
    merge4x4(v0, v1);
    merge4x4(v2, v3);
    merge8x8(v0, v1, v2, v3);
}

template <typename V>
ALWAYS_INLINE void bitonicClean16(V & a0, V & a1, V & a2, V & a3) noexcept
{
    vectorCas(a0, a2);
    vectorCas(a1, a3);
    bitonicClean8(a0, a1);
    bitonicClean8(a2, a3);
}

template <typename V>
ALWAYS_INLINE void merge16x16(V a[4], V b[4]) noexcept
{
    V r0 = b[3];
    V r1 = b[2];
    V r2 = b[1];
    V r3 = b[0];
    rev4(r0);
    rev4(r1);
    rev4(r2);
    rev4(r3);
    vectorCas(a[0], r0);
    vectorCas(a[1], r1);
    vectorCas(a[2], r2);
    vectorCas(a[3], r3);
    b[0] = r0;
    b[1] = r1;
    b[2] = r2;
    b[3] = r3;
    bitonicClean16(a[0], a[1], a[2], a[3]);
    bitonicClean16(b[0], b[1], b[2], b[3]);
}

template <typename V>
ALWAYS_INLINE void bitonicClean32(V a[8]) noexcept
{
    for (size_t i = 0; i < 4; ++i)
        vectorCas(a[i], a[i + 4]);
    bitonicClean16(a[0], a[1], a[2], a[3]);
    bitonicClean16(a[4], a[5], a[6], a[7]);
}

template <typename V>
ALWAYS_INLINE void merge32x32(V a[8], V b[8]) noexcept
{
    for (size_t i = 0; i < 4; ++i)
    {
        V rb = b[7 - i];
        V rb2 = b[i];
        rev4(rb);
        rev4(rb2);
        vectorCas(a[i], rb);
        vectorCas(a[7 - i], rb2);
        b[i] = rb;
        b[7 - i] = rb2;
    }
    bitonicClean32(a);
    bitonicClean32(b);
}

template <typename T>
ALWAYS_INLINE void loadPartial4(VectorType<T, 4> & out, const T * p, size_t rem, const VectorType<T, 4> & vmax) noexcept
{
    if (rem == 0)
    {
        out = vmax;
        return;
    }
    if (rem >= 4)
    {
        SIMD::load(out, p);
        return;
    }
    out = vmax;
    out[0] = p[0];
    if (rem > 1)
        out[1] = p[1];
    if (rem > 2)
        out[2] = p[2];
}

template <typename T>
ALWAYS_INLINE void storePartial4(T * p, const VectorType<T, 4> & v, size_t rem) noexcept
{
    if (rem == 0)
        return;
    if (rem >= 4)
    {
        SIMD::store(p, v);
        return;
    }
    p[0] = v[0];
    if (rem > 1)
        p[1] = v[1];
    if (rem > 2)
        p[2] = v[2];
}

template <size_t NV, typename T>
ALWAYS_INLINE void loadPadded4(VectorType<T, 4> vecs[NV], const T * p, size_t n, const VectorType<T, 4> & vmax) noexcept
{
    for (size_t i = 0; i < NV; ++i)
    {
        size_t off = i * 4;
        if (off + 4 <= n)
            SIMD::load(vecs[i], p + off);
        else if (off < n)
            loadPartial4(vecs[i], p + off, n - off, vmax);
        else
            vecs[i] = vmax;
    }
}

template <size_t NV, typename T>
ALWAYS_INLINE void storeTruncated4(T * p, const VectorType<T, 4> vecs[NV], size_t n) noexcept
{
    for (size_t i = 0; i < NV; ++i)
    {
        size_t off = i * 4;
        if (off + 4 <= n)
            SIMD::store(p + off, vecs[i]);
        else if (off < n)
            storePartial4(p + off, vecs[i], n - off);
    }
}

/// Fast portable already-sorted pre-check using only `__builtin_elementwise_min` (no vector comparison operators).
/// Keeps already-sorted and all-equal small arrays faster than scalar insertion sort while adding ~1 ns on unsorted data.
template <typename T>
ALWAYS_INLINE bool isSortedSmall(const T * arr, size_t n) noexcept
{
    bool prefix_ok = (arr[0] <= arr[1]) & (arr[1] <= arr[2]) & (arr[2] <= arr[3]) & (arr[3] <= arr[4]);
    if (!prefix_ok) [[likely]]
        return false;
    if (n == 5)
        return true;

    using V = VectorType<T, 4>;
    using U = std::make_unsigned_t<T>;
    using UV = VectorType<U, 4>;
    UV diff = {};
    for (size_t i = 4; i + 5 < n; i += 4)
    {
        V a;
        V b;
        SIMD::load(a, arr + i);
        SIMD::load(b, arr + i + 1);
        V m = __builtin_elementwise_min(a, b);
        diff |= __builtin_bit_cast(UV, a) ^ __builtin_bit_cast(UV, m);
    }
    V a_last;
    V b_last;
    SIMD::load(a_last, arr + (n - 5));
    SIMD::load(b_last, arr + (n - 4));
    V m_last = __builtin_elementwise_min(a_last, b_last);
    diff |= __builtin_bit_cast(UV, a_last) ^ __builtin_bit_cast(UV, m_last);
    return (diff[0] | diff[1] | diff[2] | diff[3]) == 0;
}

template <typename T>
NO_INLINE void sortSmall17To32(T * arr, size_t n) noexcept
{
    using V = VectorType<T, 4>;
    const V vmax = V{} + std::numeric_limits<T>::max();

    V a[4];
    V b[4];
    for (size_t i = 0; i < 4; ++i)
        SIMD::load(a[i], arr + i * 4);
    loadPadded4<4>(b, arr + 16, n - 16, vmax);

    sort16Vec4(a[0], a[1], a[2], a[3]);
    if (n <= 24)
        sort8Vec4(b[0], b[1]);
    else
        sort16Vec4(b[0], b[1], b[2], b[3]);
    merge16x16(a, b);

    for (size_t i = 0; i < 4; ++i)
        SIMD::store(arr + i * 4, a[i]);
    storeTruncated4<4>(arr + 16, b, n - 16);
}

template <typename T>
NO_INLINE void sortSmall33To64(T * arr, size_t n) noexcept
{
    using V = VectorType<T, 4>;
    const V vmax = V{} + std::numeric_limits<T>::max();

    V a[8];
    V b[8];
    for (size_t i = 0; i < 8; ++i)
        SIMD::load(a[i], arr + i * 4);
    sort16Vec4(a[0], a[1], a[2], a[3]);
    sort16Vec4(a[4], a[5], a[6], a[7]);
    merge16x16(a, a + 4);

    loadPadded4<8>(b, arr + 32, n - 32, vmax);
    if (n <= 40)
    {
        sort8Vec4(b[0], b[1]);
    }
    else
    {
        sort16Vec4(b[0], b[1], b[2], b[3]);
        if (n > 48)
        {
            sort16Vec4(b[4], b[5], b[6], b[7]);
            merge16x16(b, b + 4);
        }
    }
    merge32x32(a, b);

    for (size_t i = 0; i < 8; ++i)
        SIMD::store(arr + i * 4, a[i]);
    storeTruncated4<8>(arr + 32, b, n - 32);
}

/// Portable SIMD sorting network for contiguous integer arrays of length `n <= 64`.
/// Shrink-wrapped so `n <= 16` stays free of callee-saved vector spills and stack frames.
template <typename T>
inline void sortSmallSimd(T * arr, size_t n) noexcept
{
    if (n <= 1)
        return;
    if (n == 2)
    {
        scalarCas(arr[0], arr[1]);
        return;
    }
    if (n == 3)
    {
        scalarCas(arr[0], arr[1]);
        scalarCas(arr[1], arr[2]);
        scalarCas(arr[0], arr[1]);
        return;
    }

    using V = VectorType<T, 4>;
    if (n == 4)
    {
        V v;
        SIMD::load(v, arr);
        sortVec4(v);
        SIMD::store(arr, v);
        return;
    }

    if (isSortedSmall(arr, n)) [[unlikely]]
        return;

    if (n > 32)
    {
        sortSmall33To64(arr, n);
        return;
    }
    if (n > 16)
    {
        sortSmall17To32(arr, n);
        return;
    }

    const V vmax = V{} + std::numeric_limits<T>::max();
    if (n <= 8)
    {
        V v0;
        V v1;
        SIMD::load(v0, arr);
        loadPartial4(v1, arr + 4, n - 4, vmax);
        sort8Vec4(v0, v1);
        SIMD::store(arr, v0);
        storePartial4(arr + 4, v1, n - 4);
        return;
    }

    V v0;
    V v1;
    V v2;
    V v3;
    SIMD::load(v0, arr);
    SIMD::load(v1, arr + 4);
    loadPartial4(v2, arr + 8, n - 8, vmax);
    if (n > 12)
        loadPartial4(v3, arr + 12, n - 12, vmax);
    else
        v3 = vmax;
    sort16Vec4(v0, v1, v2, v3);
    SIMD::store(arr, v0);
    SIMD::store(arr + 4, v1);
    storePartial4(arr + 8, v2, n - 8);
    if (n > 12)
        storePartial4(arr + 12, v3, n - 12);
}

template <typename Traits, typename Base>
consteval bool hasUnchangedExtractKey()
{
    if constexpr (requires { &Traits::extractKey; })
    {
        if constexpr (std::is_same_v<decltype(&Traits::extractKey), decltype(&Base::extractKey)>)
            return &Traits::extractKey == &Base::extractKey;
    }
    return false;
}

template <typename Traits, typename Base>
consteval bool hasUnchangedLess()
{
    if constexpr (requires { &Traits::less; })
    {
        if constexpr (std::is_same_v<decltype(&Traits::less), decltype(&Base::less)>)
            return &Traits::less == &Base::less;
    }
    return false;
}

template <typename Traits>
consteval bool canUseSimdInsertionSort()
{
    using Key = typename Traits::Key;
    using Element = typename Traits::Element;
    if constexpr (!std::is_same_v<Element, Key> || !is_simd_sortable_int<Key>)
        return false;
    else if constexpr (std::is_unsigned_v<SimdLaneTypeT<Key>> && std::is_base_of_v<RadixSortUIntTraits<Key>, Traits>)
        return hasUnchangedExtractKey<Traits, RadixSortUIntTraits<Key>>() && hasUnchangedLess<Traits, RadixSortUIntTraits<Key>>();
    else if constexpr (std::is_signed_v<SimdLaneTypeT<Key>> && std::is_base_of_v<RadixSortIntTraits<Key>, Traits>)
        return hasUnchangedExtractKey<Traits, RadixSortIntTraits<Key>>() && hasUnchangedLess<Traits, RadixSortIntTraits<Key>>();
    else
        return false;
}

template <typename Traits>
consteval bool canUseSimdSmallLSD()
{
    using Key = typename Traits::Key;
    using Element = typename Traits::Element;
    using KeyBits = typename Traits::KeyBits;
    if constexpr (!std::is_same_v<Element, Key> || !is_unsigned_v<KeyBits>)
        return false;
    else if constexpr (
        is_simd_sortable_int<Key> && std::is_unsigned_v<SimdLaneTypeT<Key>> && std::is_base_of_v<RadixSortUIntTraits<Key>, Traits>)
        return hasUnchangedExtractKey<Traits, RadixSortUIntTraits<Key>>()
            && std::is_same_v<typename Traits::Transform, RadixSortIdentityTransform<KeyBits>>;
    else if constexpr (
        is_simd_sortable_int<Key> && std::is_signed_v<SimdLaneTypeT<Key>> && std::is_base_of_v<RadixSortIntTraits<Key>, Traits>)
        return hasUnchangedExtractKey<Traits, RadixSortIntTraits<Key>>()
            && std::is_same_v<typename Traits::Transform, RadixSortSignedTransform<KeyBits>>;
    else if constexpr (
        is_simd_sortable_int<KeyBits> && sizeof(Key) == sizeof(KeyBits) && std::is_base_of_v<RadixSortFloatTraits<Key>, Traits>)
        return hasUnchangedExtractKey<Traits, RadixSortFloatTraits<Key>>()
            && std::is_same_v<typename Traits::Transform, RadixSortFloatTransform<KeyBits>>;
    else
        return false;
}

}


template <typename Traits>
struct RadixSort
{
private:
    using Element     = typename Traits::Element;
    using Result      = typename Traits::Result;
    using Key         = typename Traits::Key;
    using CountType   = typename Traits::CountType;
    using KeyBits     = typename Traits::KeyBits;

    // Use insertion sort if the size of the array is less than equal to this threshold
    static constexpr size_t INSERTION_SORT_THRESHOLD = 64;

    static constexpr size_t HISTOGRAM_SIZE = 1 << Traits::PART_SIZE_BITS;
    static constexpr size_t PART_BITMASK = HISTOGRAM_SIZE - 1;
    static constexpr size_t KEY_BITS = sizeof(Key) * 8;
    static constexpr size_t NUM_PASSES = (KEY_BITS + (Traits::PART_SIZE_BITS - 1)) / Traits::PART_SIZE_BITS;
    static constexpr size_t PREFETCH_DISTANCE = std::max(1uz, 64 / sizeof(Element) / 2);
    static constexpr size_t UNROLL_DISTANCE = std::max(1uz, 512 / (8 * sizeof(Element)));

    static KeyBits keyToBits(Key x) { return bit_cast<KeyBits>(x); }
    static Key bitsToKey(KeyBits x) { return bit_cast<Key>(x); }

    struct LessComparator
    {
        ALWAYS_INLINE bool operator()(Element & lhs, Element & rhs)
        {
            return Traits::less(Traits::extractKey(lhs), Traits::extractKey(rhs));
        }
    };

    struct GreaterComparator
    {
        ALWAYS_INLINE bool operator()(Element & lhs, Element & rhs)
        {
            return Traits::greater(Traits::extractKey(lhs), Traits::extractKey(rhs));
        }
    };

    static ALWAYS_INLINE KeyBits getPart(size_t N, KeyBits x)
    {
        if (Traits::Transform::transform_is_simple)
            x = Traits::Transform::forward(x);

        return (x >> (N * Traits::PART_SIZE_BITS)) & PART_BITMASK;
    }

    static ALWAYS_INLINE KeyBits extractPart(size_t N, Element & elem)
    {
        return getPart(N, keyToBits(Traits::extractKey(elem)));
    }

    static void insertionSortInternal(Element * arr, size_t size)
    {
        if constexpr (RadixSortDetail::canUseSimdInsertionSort<Traits>())
        {
            using LaneT = RadixSortDetail::SimdLaneTypeT<Key>;
            if constexpr (std::is_same_v<Key, LaneT>)
            {
                RadixSortDetail::sortSmallSimd<LaneT>(arr, size);
                return;
            }
            else
            {
                /// `UInt8` (`char8_t`) and `Int8` (`signed _BitInt(8)`) map cleanly to `uint8_t`/`int8_t`.
                alignas(64) LaneT tmp[INSERTION_SORT_THRESHOLD];
                memcpy(tmp, arr, size * sizeof(LaneT));
                RadixSortDetail::sortSmallSimd<LaneT>(tmp, size);
                memcpy(arr, tmp, size * sizeof(LaneT));
                return;
            }
        }

        Element * end = arr + size;
        for (Element * i = arr + 1; i < end; ++i)
        {
            if (Traits::less(Traits::extractKey(*i), Traits::extractKey(*(i - 1))))
            {
                Element * j = nullptr;
                Element tmp = *i;
                *i = *(i - 1);
                for (j = i - 1; j > arr && Traits::less(Traits::extractKey(tmp), Traits::extractKey(*(j - 1))); --j)
                    *j = *(j - 1);
                *j = tmp;
            }
        }
    }

    static constexpr size_t SMALL_LSD_STABLE_THRESHOLD = 32;

    /// Stable insertion sort using `Traits::Transform::forward` ordering (no dependency on `Traits::less`).
    static void stableInsertionSortLSD(Element * arr, size_t size)
    {
        for (size_t i = 1; i < size; ++i)
        {
            KeyBits cur_bits = Traits::Transform::forward(keyToBits(Traits::extractKey(arr[i])));
            KeyBits prev_bits = Traits::Transform::forward(keyToBits(Traits::extractKey(arr[i - 1])));
            if (cur_bits < prev_bits)
            {
                Element tmp = arr[i];
                arr[i] = arr[i - 1];
                size_t j = i - 1;
                while (j > 0 && cur_bits < Traits::Transform::forward(keyToBits(Traits::extractKey(arr[j - 1]))))
                {
                    arr[j] = arr[j - 1];
                    --j;
                }
                arr[j] = tmp;
            }
        }
    }

    static constexpr size_t TOTAL_HIST_ENTRIES = HISTOGRAM_SIZE * NUM_PASSES;
    /// Add one cache line of padding between unrolled histogram slices to prevent 4 KiB / 16 KiB aliasing stalls.
    static constexpr size_t HIST_WAY_STRIDE = TOTAL_HIST_ENTRIES + 16;
    static constexpr bool CAN_UNROLL_LSD_HIST = (HISTOGRAM_SIZE <= 256) && (TOTAL_HIST_ENTRIES * sizeof(CountType) <= 8192);
    /// Use 4-way stack histograms for 1..4-pass keys (<= 16.5 KiB) and 2-way stack histograms for 8-pass keys
    /// (~16.1 KiB) to avoid heap allocations and keep the working set inside half of a 32 KiB L1d cache.
    static constexpr size_t HIST_UNROLL = (4 * HIST_WAY_STRIDE * sizeof(CountType) <= 17408) ? 4 : 2;
    static constexpr size_t LSD_HIST_UNROLL_THRESHOLD = (HIST_UNROLL == 2) ? 16384 : std::max(size_t(512), TOTAL_HIST_ENTRIES * 2);

    static ALWAYS_INLINE KeyBits loadAndTransformKeyBits(Element & elem)
    {
        KeyBits bits = Traits::Transform::forward(keyToBits(Traits::extractKey(elem)));
        if constexpr (!Traits::Transform::transform_is_simple)
            Traits::extractKey(elem) = bitsToKey(bits);
        return bits;
    }

    /// Build all `NUM_PASSES` histograms in a single pass with `HIST_UNROLL` independent stack-allocated accumulators
    /// per pass to eliminate store-to-load forwarding stalls on repeated bytes without exceeding L1d cache.
    static NO_INLINE void buildHistogramsUnrolledLSD(Element * arr, size_t size, CountType * __restrict out_histograms)
    {
        alignas(64) CountType h[HIST_UNROLL * HIST_WAY_STRIDE]{};

        if constexpr (HIST_UNROLL == 4)
        {
            CountType * __restrict h0 = h;
            CountType * __restrict h1 = h + HIST_WAY_STRIDE;
            CountType * __restrict h2 = h + 2 * HIST_WAY_STRIDE;
            CountType * __restrict h3 = h + 3 * HIST_WAY_STRIDE;

            size_t i = 0;
            const size_t unrolled_end = size & ~size_t(3);
            for (; i < unrolled_end; i += 4)
            {
                const KeyBits b0 = loadAndTransformKeyBits(arr[i]);
                const KeyBits b1 = loadAndTransformKeyBits(arr[i + 1]);
                const KeyBits b2 = loadAndTransformKeyBits(arr[i + 2]);
                const KeyBits b3 = loadAndTransformKeyBits(arr[i + 3]);

                for (size_t pass = 0; pass < NUM_PASSES; ++pass)
                {
                    const size_t shift = pass * Traits::PART_SIZE_BITS;
                    const size_t base = pass * HISTOGRAM_SIZE;
                    ++h0[base + static_cast<size_t>((b0 >> shift) & PART_BITMASK)];
                    ++h1[base + static_cast<size_t>((b1 >> shift) & PART_BITMASK)];
                    ++h2[base + static_cast<size_t>((b2 >> shift) & PART_BITMASK)];
                    ++h3[base + static_cast<size_t>((b3 >> shift) & PART_BITMASK)];
                }
            }

            for (; i < size; ++i)
            {
                const KeyBits b0 = loadAndTransformKeyBits(arr[i]);
                for (size_t pass = 0; pass < NUM_PASSES; ++pass)
                    ++h0[pass * HISTOGRAM_SIZE + static_cast<size_t>((b0 >> (pass * Traits::PART_SIZE_BITS)) & PART_BITMASK)];
            }

            for (size_t idx = 0; idx < TOTAL_HIST_ENTRIES; ++idx)
                out_histograms[idx] = h0[idx] + h1[idx] + h2[idx] + h3[idx];
        }
        else
        {
            CountType * __restrict h0 = h;
            CountType * __restrict h1 = h + HIST_WAY_STRIDE;

            size_t i = 0;
            const size_t unrolled_end = size & ~size_t(1);
            for (; i < unrolled_end; i += 2)
            {
                const KeyBits b0 = loadAndTransformKeyBits(arr[i]);
                const KeyBits b1 = loadAndTransformKeyBits(arr[i + 1]);

                for (size_t pass = 0; pass < NUM_PASSES; ++pass)
                {
                    const size_t shift = pass * Traits::PART_SIZE_BITS;
                    const size_t base = pass * HISTOGRAM_SIZE;
                    ++h0[base + static_cast<size_t>((b0 >> shift) & PART_BITMASK)];
                    ++h1[base + static_cast<size_t>((b1 >> shift) & PART_BITMASK)];
                }
            }

            if (i < size)
            {
                const KeyBits b0 = loadAndTransformKeyBits(arr[i]);
                for (size_t pass = 0; pass < NUM_PASSES; ++pass)
                    ++h0[pass * HISTOGRAM_SIZE + static_cast<size_t>((b0 >> (pass * Traits::PART_SIZE_BITS)) & PART_BITMASK)];
            }

            for (size_t idx = 0; idx < TOTAL_HIST_ENTRIES; ++idx)
                out_histograms[idx] = h0[idx] + h1[idx];
        }
    }

    template <bool DIRECT_WRITE_TO_DESTINATION>
    static ALWAYS_INLINE void finalizeSmallLSD(Element * arr, size_t size, bool reverse, Result * destination)
    {
        if constexpr (DIRECT_WRITE_TO_DESTINATION)
        {
            if (reverse)
            {
                for (size_t i = 0; i < size; ++i)
                    destination[i] = Traits::extractResult(arr[size - 1 - i]);
            }
            else
            {
                for (size_t i = 0; i < size; ++i)
                    destination[i] = Traits::extractResult(arr[i]);
            }
        }
        else if (reverse)
        {
            std::reverse(arr, arr + size);
        }
    }

    static ALWAYS_INLINE void buildHistogramsSingleLSD(Element * arr, size_t size, CountType * __restrict histograms)
    {
        memset(histograms, 0, TOTAL_HIST_ENTRIES * sizeof(CountType));
        for (size_t i = 0; i < size; ++i)
        {
            const KeyBits bits = loadAndTransformKeyBits(arr[i]);
            for (size_t pass = 0; pass < NUM_PASSES; ++pass)
                ++histograms[pass * HISTOGRAM_SIZE + static_cast<size_t>((bits >> (pass * Traits::PART_SIZE_BITS)) & PART_BITMASK)];
        }
    }

    /// SOFTWARE_PREFETCH is used only on Intel CPUs, where software prefetching is beneficial
    /// On AMD x86 CPUs and on ARM, it does not help or even slows down
    /// See more measurements in https://github.com/ClickHouse/ClickHouse/pull/86378
    template <bool DIRECT_WRITE_TO_DESTINATION, bool SOFTWARE_PREFETCH>
    static NO_INLINE void radixSortLSDInternal(Element * arr, size_t size, bool reverse, Result * destination)
    {
        if (size == 0)
            return;

        if (size == 1)
        {
            if constexpr (DIRECT_WRITE_TO_DESTINATION)
            {
                if constexpr (!Traits::Transform::transform_is_simple)
                    Traits::extractKey(arr[0]) = bitsToKey(Traits::Transform::forward(keyToBits(Traits::extractKey(arr[0]))));
                destination[0] = Traits::extractResult(arr[0]);
            }
            return;
        }

        /// Fast zero-allocation small-array path for contiguous scalar keys (100% bit-for-bit identical to LSD).
        if constexpr (
            RadixSortDetail::canUseSimdSmallLSD<Traits>()
            && (!DIRECT_WRITE_TO_DESTINATION || Traits::Transform::transform_is_simple))
        {
            if (size <= INSERTION_SORT_THRESHOLD)
            {
                if constexpr (Traits::Transform::transform_is_simple)
                {
                    using LaneT = RadixSortDetail::SimdLaneTypeT<Key>;
                    if constexpr (std::is_same_v<Key, LaneT>)
                    {
                        RadixSortDetail::sortSmallSimd<LaneT>(arr, size);
                    }
                    else
                    {
                        alignas(64) LaneT tmp[INSERTION_SORT_THRESHOLD];
                        memcpy(tmp, arr, size * sizeof(LaneT));
                        RadixSortDetail::sortSmallSimd<LaneT>(tmp, size);
                        memcpy(arr, tmp, size * sizeof(LaneT));
                    }
                }
                else
                {
                    /// Floats: transform to order-preserving unsigned KeyBits, SIMD-sort, transform back.
                    using LaneT = RadixSortDetail::SimdLaneTypeT<KeyBits>;
                    alignas(64) LaneT tmp[INSERTION_SORT_THRESHOLD];
                    for (size_t i = 0; i < size; ++i)
                        tmp[i] = static_cast<LaneT>(Traits::Transform::forward(keyToBits(arr[i])));
                    RadixSortDetail::sortSmallSimd<LaneT>(tmp, size);
                    for (size_t i = 0; i < size; ++i)
                        arr[i] = bitsToKey(Traits::Transform::backward(static_cast<KeyBits>(tmp[i])));
                }

                finalizeSmallLSD<DIRECT_WRITE_TO_DESTINATION>(arr, size, reverse, destination);
                return;
            }
        }
        else if constexpr (is_unsigned_v<KeyBits> && (!DIRECT_WRITE_TO_DESTINATION || Traits::Transform::transform_is_simple))
        {
            if (size <= SMALL_LSD_STABLE_THRESHOLD)
            {
                stableInsertionSortLSD(arr, size);
                finalizeSmallLSD<DIRECT_WRITE_TO_DESTINATION>(arr, size, reverse, destination);
                return;
            }
        }

        /// If the array is smaller than 256, then it is better to use another algorithm.

        /// There are loops of NUM_PASSES. It is very important that they are unfolded at compile-time.

        /// For each of the NUM_PASSES bit ranges of the key, consider how many times each value of this bit range met.
        constexpr bool use_stack_histograms = TOTAL_HIST_ENTRIES * sizeof(CountType) <= 8192;
        alignas(64) CountType stack_histograms[use_stack_histograms ? TOTAL_HIST_ENTRIES : 1];
        std::unique_ptr<CountType[]> heap_histograms;
        CountType * histograms = stack_histograms;
        if constexpr (!use_stack_histograms)
        {
            heap_histograms.reset(new CountType[TOTAL_HIST_ENTRIES]);
            histograms = heap_histograms.get();
        }

        AllocatorWithMemoryTracking<typename Traits::Element> allocator;

        /// We will do several passes through the array. On each pass, the data is transferred to another array. Let's allocate this temporary array.
        Element * swap_buffer = allocator.allocate(size);

        /// Transform the array and calculate the histogram.
        if constexpr (CAN_UNROLL_LSD_HIST)
        {
            if (size >= LSD_HIST_UNROLL_THRESHOLD)
                buildHistogramsUnrolledLSD(arr, size, histograms);
            else
                buildHistogramsSingleLSD(arr, size, histograms);
        }
        else
        {
            buildHistogramsSingleLSD(arr, size, histograms);
        }

        {
            /// Replace the histograms with the accumulated sums: the value in position i is the sum of the previous positions.
            CountType sums[NUM_PASSES] = {0};

            for (size_t i = 0; i < HISTOGRAM_SIZE; ++i)
            {
                for (size_t pass = 0; pass < NUM_PASSES; ++pass)
                {
                    CountType tmp = histograms[pass * HISTOGRAM_SIZE + i] + sums[pass];
                    histograms[pass * HISTOGRAM_SIZE + i] = sums[pass];
                    sums[pass] = tmp;
                }
            }
        }

        /// Move the elements in the order starting from the least bit piece, and then do a few passes on the number of pieces.
        for (size_t pass = 0; pass < NUM_PASSES - DIRECT_WRITE_TO_DESTINATION; ++pass)
        {
            Element * writer = pass % 2 ? arr : swap_buffer;
            Element * reader = pass % 2 ? swap_buffer : arr;

            size_t unrolled_end = (size / UNROLL_DISTANCE * UNROLL_DISTANCE);

            size_t i = 0;
            /// Unrolling allows for vectorized code, but prefetching disables it
            if constexpr (!SOFTWARE_PREFETCH && UNROLL_DISTANCE >= 2)
            {
                for (; i < unrolled_end; i += UNROLL_DISTANCE)
                {
                    size_t positions[UNROLL_DISTANCE];

                    for (size_t p = 0; p < UNROLL_DISTANCE; p++)
                        positions[p] = static_cast<size_t>(extractPart(pass, reader[i + p]));

                    for (size_t p = 0; p < UNROLL_DISTANCE; p++)
                    {
                        auto element = reader[i + p];

                        /// Place the element on the next free position.
                        auto & dest = writer[histograms[pass * HISTOGRAM_SIZE + positions[p]]];
                        ++histograms[pass * HISTOGRAM_SIZE + positions[p]];
                        dest = element;

                        /// On the last pass, we do the reverse transformation.
                        if (!Traits::Transform::transform_is_simple && pass == NUM_PASSES - 1)
                            Traits::extractKey(dest) = bitsToKey(Traits::Transform::backward(keyToBits(Traits::extractKey(element))));
                    }
                }
            }

            for (; i < size; i++)
            {
                auto element = reader[i];
                auto pos = static_cast<size_t>(extractPart(pass, element));

                if constexpr (SOFTWARE_PREFETCH)
                {
                    /// Note that for prefetch to be effective, the distance must be large enough so that the memory access is ready
                    /// when we actually need it. This depends on CPU and memory subsystem.
                    if (i + PREFETCH_DISTANCE < size) [[likely]]
                    {
                        auto next_pos = static_cast<size_t>(extractPart(pass, reader[i + PREFETCH_DISTANCE]));
                        __builtin_prefetch(&writer[histograms[pass * HISTOGRAM_SIZE + next_pos]], 1);
                    }
                }

                /// Place the element on the next free position.
                auto & dest = writer[histograms[pass * HISTOGRAM_SIZE + pos]];
                ++histograms[pass * HISTOGRAM_SIZE + pos];
                dest = element;

                /// On the last pass, we do the reverse transformation.
                if (!Traits::Transform::transform_is_simple && pass == NUM_PASSES - 1)
                    Traits::extractKey(dest) = bitsToKey(Traits::Transform::backward(keyToBits(Traits::extractKey(element))));
            }
        }

        if (DIRECT_WRITE_TO_DESTINATION)
        {
            constexpr size_t pass = NUM_PASSES - 1;
            Result * writer = destination;
            Element * reader = pass % 2 ? swap_buffer : arr;

            if (reverse)
            {
                for (size_t i = 0; i < size; ++i)
                {
                    auto element = reader[i];
                    auto pos = static_cast<size_t>(extractPart(pass, element));
                    if constexpr (SOFTWARE_PREFETCH)
                    {
                        if (i + PREFETCH_DISTANCE < size) [[likely]]
                        {
                            auto next_pos = static_cast<size_t>(extractPart(pass, reader[i + PREFETCH_DISTANCE]));
                            __builtin_prefetch(&writer[size - 1 - histograms[pass * HISTOGRAM_SIZE + next_pos]], 1);
                        }
                    }
                    writer[size - 1 - (histograms[pass * HISTOGRAM_SIZE + pos])] = Traits::extractResult(element);
                    ++histograms[pass * HISTOGRAM_SIZE + pos];
                }
            }
            else
            {
                for (size_t i = 0; i < size; ++i)
                {
                    auto element = reader[i];
                    auto pos = static_cast<size_t>(extractPart(pass, element));
                    if constexpr (SOFTWARE_PREFETCH)
                    {
                        if (i + PREFETCH_DISTANCE < size)
                        {
                            auto next_pos = static_cast<size_t>(extractPart(pass, reader[i + PREFETCH_DISTANCE]));
                            __builtin_prefetch(&writer[histograms[pass * HISTOGRAM_SIZE + next_pos]], 1);
                        }
                    }
                    writer[histograms[pass * HISTOGRAM_SIZE + pos]] = Traits::extractResult(element);
                    ++histograms[pass * HISTOGRAM_SIZE + pos];
                }
            }
        }
        else
        {
            /// If the number of passes is odd, the result array is in a temporary buffer. Copy it to the place of the original array.
            if (NUM_PASSES % 2)
                memcpy(arr, swap_buffer, size * sizeof(Element));

            /// TODO This is suboptimal, we can embed it to the last pass.
            if (reverse)
                std::reverse(arr, arr + size);
        }

        allocator.deallocate(swap_buffer, size);
    }


    /* Main MSD radix sort subroutine.
     * Puts elements to buckets based on PASS-th digit, then recursively calls insertion sort or itself on the buckets.
     *
     * TODO: Provide support for 'reverse' and 'DIRECT_WRITE_TO_DESTINATION'.
     *
     * Invariant: higher significant parts of the elements than PASS are constant within arr or is is the first PASS.
     * PASS is counted from least significant (0), so the first pass is NUM_PASSES - 1.
     */
    template <size_t PASS>
    static NO_INLINE void buildHistogramUnrolledMSD(Element * arr, size_t size, CountType * __restrict out_count)
    {
        static constexpr size_t MSD_WAYS = 8;
        static constexpr size_t MSD_STRIDE = HISTOGRAM_SIZE + 16;
        alignas(64) CountType unrolled_count[MSD_WAYS * MSD_STRIDE]{};
        CountType * __restrict c0 = unrolled_count;
        CountType * __restrict c1 = unrolled_count + MSD_STRIDE;
        CountType * __restrict c2 = unrolled_count + 2 * MSD_STRIDE;
        CountType * __restrict c3 = unrolled_count + 3 * MSD_STRIDE;
        CountType * __restrict c4 = unrolled_count + 4 * MSD_STRIDE;
        CountType * __restrict c5 = unrolled_count + 5 * MSD_STRIDE;
        CountType * __restrict c6 = unrolled_count + 6 * MSD_STRIDE;
        CountType * __restrict c7 = unrolled_count + 7 * MSD_STRIDE;

        size_t unrolled_size = size & ~size_t(7);
        for (Element * elem = arr; elem < arr + unrolled_size; elem += 8)
        {
            ++c0[extractPart(PASS, elem[0])];
            ++c1[extractPart(PASS, elem[1])];
            ++c2[extractPart(PASS, elem[2])];
            ++c3[extractPart(PASS, elem[3])];
            ++c4[extractPart(PASS, elem[4])];
            ++c5[extractPart(PASS, elem[5])];
            ++c6[extractPart(PASS, elem[6])];
            ++c7[extractPart(PASS, elem[7])];
        }
        for (Element * elem = arr + unrolled_size; elem < arr + size; ++elem)
            ++c0[extractPart(PASS, *elem)];

        for (size_t i = 0; i < HISTOGRAM_SIZE; ++i)
            out_count[i] = c0[i] + c1[i] + c2[i] + c3[i] + c4[i] + c5[i] + c6[i] + c7[i];
    }

    template <size_t PASS>
    static void radixSortMSDInternal(Element * arr, size_t size, size_t limit)
    {
        /// Count histogram of current element parts.
        /// For small `HISTOGRAM_SIZE <= 256`, use stack storage for bucket pointers and histograms
        /// (~3 KiB per recursion frame) to avoid repeated heap allocations on recursive MSD buckets.
        constexpr bool use_stack_buckets = HISTOGRAM_SIZE <= 256;
        Element * stack_prev_buckets[use_stack_buckets ? HISTOGRAM_SIZE + 1 : 1];
        std::unique_ptr<Element *[]> heap_prev_buckets;
        Element ** prev_buckets = stack_prev_buckets;
        if constexpr (!use_stack_buckets)
        {
            heap_prev_buckets.reset(new Element *[HISTOGRAM_SIZE + 1]);
            prev_buckets = heap_prev_buckets.get();
        }

        /// The beginning of every i-th bucket (the same array shifted by one).
        Element ** buckets = &prev_buckets[1];

        prev_buckets[0] = arr;
        prev_buckets[1] = arr;

        /// The end of the range of buckets that we need with limit.
        Element * finish = arr + size;

        static constexpr size_t UNROLL_COUNT = 8;
        static constexpr size_t MSD_UNROLL_THRESHOLD = 1024;

        alignas(64) CountType stack_count[use_stack_buckets ? HISTOGRAM_SIZE : 1];
        std::unique_ptr<CountType[]> heap_count;
        CountType * count = stack_count;

        if constexpr (use_stack_buckets)
        {
            if (size < MSD_UNROLL_THRESHOLD)
            {
                memset(stack_count, 0, HISTOGRAM_SIZE * sizeof(CountType));
                for (Element * elem = arr; elem < arr + size; ++elem)
                    ++stack_count[extractPart(PASS, *elem)];
            }
            else
            {
                buildHistogramUnrolledMSD<PASS>(arr, size, stack_count);
            }
        }
        else
        {
            /// We use loop unrolling to minimize data dependencies and increase instruction level parallelism.
            /// Unroll 8 times looks better on experiments;
            ///  also it corresponds with the results from https://github.com/powturbo/TurboHist
            heap_count.reset(new CountType[HISTOGRAM_SIZE * UNROLL_COUNT]{});
            count = heap_count.get();
            size_t unrolled_size = size / UNROLL_COUNT * UNROLL_COUNT;

            for (Element * elem = arr; elem < arr + unrolled_size; elem += UNROLL_COUNT)
                for (size_t i = 0; i < UNROLL_COUNT; ++i)
                    ++count[i * HISTOGRAM_SIZE + extractPart(PASS, elem[i])];

            for (Element * elem = arr + unrolled_size; elem < arr + size; ++elem)
                ++count[extractPart(PASS, *elem)];

            for (size_t i = 0; i < HISTOGRAM_SIZE; ++i)
                for (size_t j = 1; j < UNROLL_COUNT; ++j)
                    count[i] += count[j * HISTOGRAM_SIZE + i];
        }

        /// If all elements share the same digit in this pass, skip scattering and recurse directly to the next pass.
        if (count[static_cast<size_t>(extractPart(PASS, arr[0]))] == size)
        {
            if constexpr (PASS > 0)
                radixSortMSDInternalHelper<PASS - 1>(arr, size, limit);
            return;
        }

        /// Fill pointers to buckets according to the histogram.

        /// How many buckets we will recurse into.
        ssize_t buckets_for_recursion = HISTOGRAM_SIZE;
        bool finish_early = false;

        for (size_t i = 1; i < HISTOGRAM_SIZE; ++i)
        {
            /// Positions are just a cumulative sum of counts.
            buckets[i] = buckets[i - 1] + count[i - 1];

            /// If this bucket starts after limit, we don't need it.
            if (!finish_early && buckets[i] >= arr + limit)
            {
                buckets_for_recursion = i;
                finish = buckets[i];
                finish_early = true;
                /// We cannot break here, because we need correct pointers to all buckets, see the next loop.
            }
        }

        /* At this point, we have the following variables:
         * count[i] is the size of i-th bucket
         * buckets[i] is a pointer to the beginning of i-th bucket, buckets[-1] == buckets[0]
         * buckets_for_recursion is the number of buckets that should be sorted, the last of them only partially
         * finish is a pointer to the end of the first buckets_for_recursion buckets
         */

        /// Scatter array elements to buckets until the first buckets_for_recursion buckets are full
        /// After the above loop, buckets are shifted towards the end and now pointing to the beginning of i+1th bucket.

        for (ssize_t i = 0; /* guarded by 'finish' */; ++i)
        {
            chassert(i < buckets_for_recursion);

            /// We look at i-1th index, because bucket pointers are shifted right on every loop iteration,
            ///  and all buckets before i was completely shifted to the beginning of the next bucket.
            /// So, the beginning of i-th bucket is at buckets[i - 1].

            Element * bucket_end = buckets[i - 1] + count[i];

            /// Fill this bucket.
            while (buckets[i] != bucket_end)
            {
                Element swapper = *buckets[i];
                KeyBits tag = extractPart(PASS, swapper);

                if (tag != KeyBits(i))
                {
                    /// Invariant: tag > i, because the elements with less tags are already at the right places.
                    chassert(tag > KeyBits(i));

                    /// While the tag (digit) of the element is not that we need,
                    /// swap the element with the next element in the bucket for that tag.

                    /// Interesting observation:
                    /// - we will definitely find the needed element,
                    ///   because the tag's bucket will contain at least one "wrong" element,
                    ///   because the "right" element is appeared in our bucket.

                    /// After this loop we shift buckets[i] and buckets[tag] pointers to the right for all found tags.
                    /// And all positions that were traversed are filled with the proper values.

                    do
                    {
                        std::swap(swapper, *buckets[tag]);
                        ++buckets[tag];
                        tag = extractPart(PASS, swapper);
                    } while (tag != KeyBits(i));
                    *buckets[i] = swapper;
                }

                /// Now we have the right element at this place.
                ++buckets[i];
            }

            if (bucket_end == finish)
                break;
        }

        /// Recursion for the relevant buckets.

        if constexpr (PASS > 0)
        {
            /// Recursively sort buckets, except the last one
            for (ssize_t i = 0; i < buckets_for_recursion - 1; ++i)
            {
                Element * start = buckets[i - 1];
                ssize_t subsize = count[i];

                if (subsize > 1)
                    radixSortMSDInternalHelper<PASS - 1>(start, subsize, subsize);
            }

            /// Sort the last necessary bucket with limit
            {
                ssize_t i = buckets_for_recursion - 1;

                Element * start = buckets[i - 1];
                ssize_t subsize = count[i];
                ssize_t sublimit = limit - (start - arr);

                if (subsize > 1)
                    radixSortMSDInternalHelper<PASS - 1>(start, subsize, sublimit);
            }
        }
    }

    // A helper to choose sorting algorithm based on array length
    template <size_t PASS>
    static void radixSortMSDInternalHelper(Element * arr, size_t size, size_t limit)
    {
        if (size <= INSERTION_SORT_THRESHOLD)
            insertionSortInternal(arr, size);
        else
            radixSortMSDInternal<PASS>(arr, size, limit);
    }

    template <bool DIRECT_WRITE_TO_DESTINATION, typename Comparator>
    static void executeLSDWithTrySortInternal(Element * arr, size_t size, bool reverse, Comparator comparator, Result * destination)
    {
        bool try_sort = ::trySort(arr, arr + size, comparator);
        if (try_sort)
        {
            if constexpr (DIRECT_WRITE_TO_DESTINATION)
            {
                for (size_t i = 0; i < size; ++i)
                    destination[i] = Traits::extractResult(arr[i]);
            }

            return;
        }
#if USE_X86_64_MULTITARGET_CODE
        if (DB::isArchSupported(DB::TargetArch::GenuineIntel))
        {
            radixSortLSDInternal<DIRECT_WRITE_TO_DESTINATION, true>(arr, size, reverse, destination);
            return;
        }
#endif
        radixSortLSDInternal<DIRECT_WRITE_TO_DESTINATION, false>(arr, size, reverse, destination);
    }

public:
    /** Least significant digit radix sort (stable).
      * This function will sort inplace (modify 'arr')
      */
    static void executeLSD(Element * arr, size_t size)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (DB::isArchSupported(DB::TargetArch::GenuineIntel))
        {
            radixSortLSDInternal<false, true>(arr, size, false, nullptr);
            return;
        }
#endif
        radixSortLSDInternal<false, false>(arr, size, false, nullptr);
    }

    static void executeLSD(Element * arr, size_t size, bool reverse)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (DB::isArchSupported(DB::TargetArch::GenuineIntel))
        {
            radixSortLSDInternal<false, true>(arr, size, reverse, nullptr);
            return;
        }
#endif
        radixSortLSDInternal<false, false>(arr, size, reverse, nullptr);
    }

    /** This function will start to sort inplace (modify 'arr')
      *  but on the last step it will write result directly to the destination
      *  instead of finishing sorting 'arr'.
      * In this case it will fill only Result parts of the Element into destination.
      * It is handy to avoid unnecessary data movements.
      */
    static void executeLSD(Element * arr, size_t size, bool reverse, Result * destination)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (DB::isArchSupported(DB::TargetArch::GenuineIntel))
        {
            radixSortLSDInternal<true, true>(arr, size, reverse, destination);
            return;
        }
#endif
        radixSortLSDInternal<true, false>(arr, size, reverse, destination);
    }

    /** Tries to fast sort elements for common sorting patterns (unstable).
      * If fast sort cannot be performed, execute least significant digit radix sort.
      */
    static void executeLSDWithTrySort(Element * arr, size_t size)
    {
        return executeLSDWithTrySort(arr, size, false);
    }

    static void executeLSDWithTrySort(Element * arr, size_t size, bool reverse)
    {
        return executeLSDWithTrySort(arr, size, reverse, nullptr);
    }

    static void executeLSDWithTrySort(Element * arr, size_t size, bool reverse, Result * destination)
    {
        if (reverse)
        {

            if (destination)
                return executeLSDWithTrySortInternal<true>(arr, size, reverse, GreaterComparator(), destination);
            return executeLSDWithTrySortInternal<false>(arr, size, reverse, GreaterComparator(), destination);
        }

        if (destination)
            return executeLSDWithTrySortInternal<true>(arr, size, reverse, LessComparator(), destination);
        return executeLSDWithTrySortInternal<false>(arr, size, reverse, LessComparator(), destination);
    }

    /* Most significant digit radix sort
     * Is not stable, but allows partial sorting.
     * And it's more cache-friendly and usually faster than LSD variant.
     *
     * NOTE: It's beneficial over std::partial_sort only if limit is above ~2% of size for 8 bit radix.
     * NOTE: When lowering down limit to 1%, the radix of 4..6 or 10..12 bit started to become beneficial.
     * For less than 1% limit, it's not recommended to use.
     * NOTE: For huge arrays without limit, the radix 11 suddenly becomes better... but not for smaller arrays.
     * Maybe it because histogram will fit in half of L1d cache (2048 * 4 = 16384).
     *
     * Based on https://github.com/voutcn/kxsort, license:
     * The MIT License
     * Copyright (c) 2016 Dinghua Li <voutcn@gmail.com>
     *
     * Permission is hereby granted, free of charge, to any person obtaining
     * a copy of this software and associated documentation files (the
     * "Software"), to deal in the Software without restriction, including
     * without limitation the rights to use, copy, modify, merge, publish,
     * distribute, sublicense, and/or sell copies of the Software, and to
     * permit persons to whom the Software is furnished to do so, subject to
     * the following conditions:
     *
     * The above copyright notice and this permission notice shall be
     * included in all copies or substantial portions of the Software.
     *
     * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
     * EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
     * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
     * NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS
     * BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN
     * ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
     * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
     * SOFTWARE.
     */
    static void executeMSD(Element * arr, size_t size, size_t limit)
    {
        limit = std::min(limit, size);
        if (limit == 0 || size <= 1)
            return;
        radixSortMSDInternalHelper<NUM_PASSES - 1>(arr, size, limit);
    }
};


/// Helper functions for numeric types.
/// Use RadixSort with custom traits for complex types instead.

template <typename T>
void radixSortLSD(T * arr, size_t size)
{
    RadixSort<RadixSortNumTraits<T>>::executeLSD(arr, size);
}

template <typename T>
void radixSortMSD(T * arr, size_t size, size_t limit)
{
    RadixSort<RadixSortNumTraits<T>>::executeMSD(arr, size, limit);
}
