#include <Common/isValidUTF8.h>

#include <Common/ByteVectors.h>
#include <Common/TargetSpecific.h>
#include <base/unaligned.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <type_traits>

namespace DB
{

namespace UTF8::Validation
{

namespace
{

using namespace DB::ByteVectors;

/// A UTF-8 validator with no branches on the data. A state is a bit offset into the row of the table for the next byte,
/// which holds the next state for each state at that state's offset. Shifts take their count modulo 64 on x86 and
/// AArch64, so `& 63` compiles away, and a byte costs a load that does not wait for the state and a shift that does.
namespace Automaton
{

/// The states, named by what the next byte must be (Unicode, table 3-7).
enum : UInt64
{
    accept = 0,
    error = 6,
    continuation_then_accept = 12,
    continuation_then_one = 18,
    continuation_then_two = 24,
    after_e0 = 30,
    after_ed = 36,
    after_f0 = 42,
    after_f4 = 48,
};

constexpr UInt64 next(UInt64 state, UInt8 byte)
{
    const bool continuation = byte >= 0x80 && byte <= 0xBF;
    switch (state)
    {
        case accept:
            if (byte < 0x80)
                return accept;
            if (byte >= 0xC2 && byte <= 0xDF)
                return continuation_then_accept;
            if (byte == 0xE0)
                return after_e0;
            if (byte == 0xED)
                return after_ed;
            if (byte >= 0xE1 && byte <= 0xEF)
                return continuation_then_one;
            if (byte == 0xF0)
                return after_f0;
            if (byte == 0xF4)
                return after_f4;
            if (byte >= 0xF1 && byte <= 0xF3)
                return continuation_then_two;
            return error;
        case continuation_then_accept:
            return continuation ? accept : error;
        case continuation_then_one:
            return continuation ? continuation_then_accept : error;
        case continuation_then_two:
            return continuation ? continuation_then_one : error;
        case after_e0:
            return byte >= 0xA0 && byte <= 0xBF ? continuation_then_accept : error;
        case after_ed:
            return byte >= 0x80 && byte <= 0x9F ? continuation_then_accept : error;
        case after_f0:
            return byte >= 0x90 && byte <= 0xBF ? continuation_then_one : error;
        case after_f4:
            return byte >= 0x80 && byte <= 0x8F ? continuation_then_one : error;
        default:
            return error;
    }
}

constexpr std::array<UInt64, 256> makeTable()
{
    std::array<UInt64, 256> table{};
    for (size_t byte = 0; byte < 256; ++byte)
    {
        for (UInt64 state : {accept, error, continuation_then_accept, continuation_then_one, continuation_then_two, after_e0, after_ed, after_f0, after_f4})
            table[byte] |= next(state, static_cast<UInt8>(byte)) << state;
    }
    return table;
}

constexpr auto table = makeTable();

}

/// For short inputs, where the vector code has a fixed cost. Words of ASCII at the start are skipped first: they are
/// common and a word costs one test.
inline bool isValidUTF8Scalar(const UInt8 * data, size_t len)
{
    size_t pos = 0;
    while (len - pos >= 8 && (unalignedLoad<UInt64>(data + pos) & 0x8080808080808080ULL) == 0)
        pos += 8;
    UInt64 state = Automaton::accept;
    for (; pos < len; ++pos)
        state = Automaton::table[data[pos]] >> (state & 63);
    return (state & 63) == Automaton::accept;
}

/// The offset of the first ill-formed sequence that starts at or after `pos`, which must start a sequence, and before
/// `until`. If there is none, the offset of the first sequence that starts at or after `until`, or `len`.
inline size_t findInvalidScalar(const UInt8 * data, size_t len, size_t pos, size_t until)
{
    const size_t stop = std::min(until, len);
    while (pos < stop)
    {
        const UInt8 lead = data[pos];
        if (lead < 0x80)
        {
            if (stop - pos < 8)
            {
                ++pos;
                continue;
            }
            /// To the first byte of the word that is not ASCII, or past the word.
            const UInt64 high = unalignedLoad<UInt64>(data + pos) & 0x8080808080808080ULL;
            if (high == 0)
                pos += 8;
            else if constexpr (std::endian::native == std::endian::little)
                pos += std::countr_zero(high) / 8;
            else
                pos += std::countl_zero(high) / 8;
            continue;
        }

        size_t size = 0;
        UInt8 second_min = 0x80;
        UInt8 second_max = 0xBF;
        if (lead >= 0xC2 && lead <= 0xDF)
            size = 2;
        else if (lead >= 0xE0 && lead <= 0xEF)
        {
            size = 3;
            if (lead == 0xE0)
                second_min = 0xA0;
            else if (lead == 0xED)
                second_max = 0x9F;
        }
        else if (lead >= 0xF0 && lead <= 0xF4)
        {
            size = 4;
            if (lead == 0xF0)
                second_min = 0x90;
            else if (lead == 0xF4)
                second_max = 0x8F;
        }
        else
        {
            return pos;
        }

        if (len - pos < size)
            return pos;
        if (data[pos + 1] < second_min || data[pos + 1] > second_max)
            return pos;
        for (size_t i = 2; i < size; ++i)
        {
            if ((data[pos + i] & 0xC0) != 0x80)
                return pos;
        }
        pos += size;
    }
    return pos;
}

/// Error classes of a pair of consecutive bytes, after "Validating UTF-8 In Less Than One Instruction Per Byte"
/// (John Keiser, Daniel Lemire). A pair is ill-formed iff the classes of its first byte's high nibble, its first
/// byte's low nibble and its second byte's high nibble share a bit.
namespace Classes
{
    constexpr UInt8 too_short = 1 << 0;   /// A leading byte followed by a leading byte or ASCII.
    constexpr UInt8 too_long = 1 << 1;    /// ASCII followed by a continuation byte.
    constexpr UInt8 overlong_3 = 1 << 2;  /// E0 followed by 80..9F.
    constexpr UInt8 too_large = 1 << 3;   /// F4 followed by 90..BF, or F5..FF followed by 80..BF.
    constexpr UInt8 surrogate = 1 << 4;   /// ED followed by A0..BF.
    constexpr UInt8 overlong_2 = 1 << 5;  /// C0 or C1 followed by 80..BF.
    constexpr UInt8 too_large_1000 = 1 << 6; /// F5..FF followed by 80..8F.
    constexpr UInt8 overlong_4 = 1 << 6;  /// F0 followed by 80..8F.
    constexpr UInt8 two_continuations = 1 << 7; /// A continuation byte followed by a continuation byte.
    constexpr UInt8 carry = too_short | too_long | two_continuations;
}

/// The classes of the bytes of `v` as the first byte of a pair.
template <size_t N>
ALWAYS_INLINE void firstByteClasses(const UInt8VectorType<N> & v, UInt8VectorType<N> & out)
{
    using namespace Classes;
    static constexpr UInt8VectorType<16> first_high = {
        too_long, too_long, too_long, too_long, too_long, too_long, too_long, too_long,
        two_continuations, two_continuations, two_continuations, two_continuations,
        too_short | overlong_2,
        too_short,
        too_short | overlong_3 | surrogate,
        too_short | too_large | too_large_1000 | overlong_4};
    static constexpr UInt8VectorType<16> first_low = {
        carry | overlong_3 | overlong_2 | overlong_4,
        carry | overlong_2,
        carry,
        carry,
        carry | too_large,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000 | surrogate,
        carry | too_large | too_large_1000,
        carry | too_large | too_large_1000};
    UInt8VectorType<N> high;
    UInt8VectorType<N> low;
    lookup16<N>(first_high, v >> 4, high);
    lookup16<N>(first_low, v & 15, low);
    out = high & low;
}

/// A vector of input and the 1, 2 and 3 bytes before each of its lanes. The shifted vectors are loaded from memory
/// rather than shuffled from neighbours: on x86 a shuffle across lanes competes for one port with the lookups, and on
/// AArch64 a lookup whose index is a shuffle of two vectors keeps LLVM from emitting `tbl`.
template <size_t N>
struct Window
{
    UInt8VectorType<N> cur;
    UInt8VectorType<N> p1;
    UInt8VectorType<N> p2;
    UInt8VectorType<N> p3;
};

template <size_t N>
ALWAYS_INLINE void loadWindow(const UInt8 * p, Window<N> & w)
{
    SIMD::load(w.cur, p);
    SIMD::load(w.p1, p - 1);
    SIMD::load(w.p2, p - 2);
    SIMD::load(w.p3, p - 3);
}

/// The window at `data + pos` with the bytes outside `[data, data + len)` read as zeros, which are ASCII.
template <size_t N>
ALWAYS_INLINE void loadWindowMasked(const UInt8 * data, size_t pos, size_t len, Window<N> & w)
{
    static_assert(N == 16 || N == 32 || N == 64);
    using Bits = std::conditional_t<N == 64, UInt64, std::conditional_t<N == 32, UInt32, UInt16>>;
    const size_t size = len - pos;
    auto lanes = [&](size_t k) ALWAYS_INLINE
    {
        const UInt64 below_end = size + k >= 64 ? ~0ULL : (1ULL << (size + k)) - 1;
        const UInt64 after_begin = pos >= k ? ~0ULL : ~0ULL << (k - pos);
        return __builtin_bit_cast(BoolVectorType<N>, static_cast<Bits>(below_end & after_begin));
    };
    /// The addresses before `data` are computed as integers, since pointers there would be out of bounds.
    auto at = [&](size_t k) ALWAYS_INLINE { return reinterpret_cast<const UInt8 *>(reinterpret_cast<uintptr_t>(data) + pos - k); };
    w.cur = __builtin_masked_load(lanes(0), at(0), UInt8VectorType<N>{});
    w.p1 = __builtin_masked_load(lanes(1), at(1), UInt8VectorType<N>{});
    w.p2 = __builtin_masked_load(lanes(2), at(2), UInt8VectorType<N>{});
    w.p3 = __builtin_masked_load(lanes(3), at(3), UInt8VectorType<N>{});
}

/// Lanes of `w.cur` that break UTF-8.
template <size_t N>
ALWAYS_INLINE void errors(const Window<N> & w, UInt8VectorType<N> & err)
{
    using namespace Classes;
    static constexpr UInt8VectorType<16> second_high = {
        too_short, too_short, too_short, too_short, too_short, too_short, too_short, too_short,
        too_long | overlong_2 | two_continuations | overlong_3 | too_large_1000 | overlong_4,
        too_long | overlong_2 | two_continuations | overlong_3 | too_large,
        too_long | overlong_2 | two_continuations | surrogate | too_large,
        too_long | overlong_2 | two_continuations | surrogate | too_large,
        too_short, too_short, too_short, too_short};

    UInt8VectorType<N> first;
    firstByteClasses<N>(w.p1, first);
    UInt8VectorType<N> second;
    lookup16<N>(second_high, w.cur >> 4, second);
    const UInt8VectorType<N> special = first & second;

    /// A byte must be a continuation byte iff it is the third or the fourth one of a sequence, which only the
    /// `two_continuations` bit (0x80) of `special` cannot tell from a second byte.
    UInt8VectorType<N> third;
    UInt8VectorType<N> fourth;
    subSaturated<N>(w.p2, UInt8VectorType<N>{} + (0xE0 - 0x80), third);
    subSaturated<N>(w.p3, UInt8VectorType<N>{} + (0xF0 - 0x80), fourth);
    err = ((third | fourth) & 0x80) ^ special;
}

template <size_t N, size_t... I>
constexpr UInt8VectorType<N> makeIncompleteLimits(std::index_sequence<I...>)
{
    return UInt8VectorType<N>{UInt8(I == N - 1 ? 0xBF : (I == N - 2 ? 0xDF : (I == N - 3 ? 0xEF : 0xFF)))...};
}

/// Non-zero iff the last bytes of `v` start a sequence that continues past it.
template <size_t N>
ALWAYS_INLINE void incompleteAtEnd(const UInt8VectorType<N> & v, UInt8VectorType<N> & out)
{
    static constexpr UInt8VectorType<N> limits = makeIncompleteLimits<N>(std::make_index_sequence<N>{});
    subSaturated<N>(v, limits, out);
}

/// The lanes of a vector with the first and the last `part` bytes of an input of `len` bytes, in that order, that put
/// the bytes of the input in order: below `part` from the first, then from the last.
template <size_t part>
constexpr std::array<std::array<UInt8, 16>, 17> makeShortIndices()
{
    std::array<std::array<UInt8, 16>, 17> indices{};
    for (size_t len = part; len <= 2 * part; ++len)
    {
        for (size_t lane = 0; lane < 16; ++lane)
        {
            if (lane < part)
                indices[len][lane] = static_cast<UInt8>(lane);
            else if (lane < len)
                indices[len][lane] = static_cast<UInt8>(lane + 2 * part - len);
        }
    }
    return indices;
}

constexpr auto short_indices_8 = makeShortIndices<8>();
constexpr auto short_indices_4 = makeShortIndices<4>();

template <size_t k, size_t... I>
ALWAYS_INLINE void shiftLanes(const UInt8VectorType<16> & v, UInt8VectorType<16> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(UInt8VectorType<16>{}, v, (I < k ? 0 : int(16 + I - k))...);
}

/// For inputs of at most 16 bytes: all of them in one vector, from loads within them, and one window of it, which has
/// zeros before and after them.
inline bool isValidUTF8Short(const UInt8 * data, size_t len)
{
    UInt8VectorType<16> v{};
    if (len >= 8)
    {
        const UInt64 head = unalignedLoad<UInt64>(data);
        const UInt64 tail = unalignedLoad<UInt64>(data + len - 8);
        if (((head | tail) & 0x8080808080808080ULL) == 0)
            return true;
        UInt8VectorType<16> parts;
        memcpy(&parts, &head, 8);
        memcpy(reinterpret_cast<char *>(&parts) + 8, &tail, 8);
        UInt8VectorType<16> indices;
        memcpy(&indices, short_indices_8[len].data(), 16);
        v = __builtin_shufflevector(parts, indices);
    }
    else if (len >= 4)
    {
        const UInt32 head = unalignedLoad<UInt32>(data);
        const UInt32 tail = unalignedLoad<UInt32>(data + len - 4);
        if (((head | tail) & 0x80808080U) == 0)
            return true;
        UInt8VectorType<16> parts{};
        memcpy(&parts, &head, 4);
        memcpy(reinterpret_cast<char *>(&parts) + 4, &tail, 4);
        UInt8VectorType<16> indices;
        memcpy(&indices, short_indices_4[len].data(), 16);
        v = __builtin_shufflevector(parts, indices);
    }
    else if (len)
    {
        v[0] = data[0];
        v[1] = data[len >> 1];
        v[2] = data[len - 1];
    }
    UInt8VectorType<16> mask;
    lanesBelow<16>(len, mask);
    Window<16> w{};
    w.cur = v & mask;
    shiftLanes<1>(w.cur, w.p1, std::make_index_sequence<16>{});
    shiftLanes<2>(w.cur, w.p2, std::make_index_sequence<16>{});
    shiftLanes<3>(w.cur, w.p3, std::make_index_sequence<16>{});
    UInt8VectorType<16> err;
    errors<16>(w, err);
    /// A sequence that runs past the end shows as an error at the zero after it, of which there is none at 16 bytes.
    UInt8VectorType<16> incomplete;
    incompleteAtEnd<16>(w.cur, incomplete);
    if (len == 16)
        err |= incomplete;
    return !SIMD::anyNonZero(err);
}

/// For inputs of at most `N` bytes, with masked loads: one window of all of them, with zeros before and after them.
template <size_t N>
ALWAYS_INLINE bool isValidUTF8OneWindow(const UInt8 * data, size_t len)
{
    /// ASCII needs only this load.
    using Bits = std::conditional_t<N == 64, UInt64, std::conditional_t<N == 32, UInt32, UInt16>>;
    const auto lanes = __builtin_bit_cast(BoolVectorType<N>, static_cast<Bits>(len >= 64 ? ~0ULL : (1ULL << len) - 1));
    if (!SIMD::anyHighBit(__builtin_masked_load(lanes, data, UInt8VectorType<N>{})))
        return true;
    Window<N> w;
    loadWindowMasked<N>(data, 0, len, w);
    UInt8VectorType<N> err;
    errors<N>(w, err);
    /// A sequence that runs past the end shows as an error at the zero after it, of which there is none at `N` bytes.
    UInt8VectorType<N> incomplete;
    incompleteAtEnd<N>(w.cur, incomplete);
    if (len == N)
        err |= incomplete;
    return !SIMD::anyNonZero(err);
}

/// The start of the last sequence that begins before `pos`, or `pos` if none of the 3 bytes before it is a leading
/// byte. The bytes before `pos` are a valid prefix.
inline size_t sequenceStart(const UInt8 * data, size_t pos)
{
    for (size_t k = 1; k <= 3 && k <= pos; ++k)
    {
        const UInt8 byte = data[pos - k];
        if (byte >= 0xC0)
            return pos - k;
        if (byte < 0x80)
            break;
    }
    return pos;
}

/// Which bytes around the input may be read.
enum class Memory : UInt8
{
    /// Only the input.
    Exact,
    /// Only the input, and lanes outside it are masked off in loads (AVX-512).
    Masked,
    /// Also the 3 bytes before the input and the `N - 1` bytes after it.
    Padded,
};

/// Validates blocks of `unroll` vectors of `N` bytes. Each window holds the bytes before it, so a block needs nothing
/// from the previous one. With `copy`, also copies to `dst` the bytes it reads, at least the valid prefix, and writes
/// nothing after `dst + len`.
template <size_t N, size_t unroll, Memory memory, bool copy = false>
ALWAYS_INLINE size_t findInvalidImpl(const UInt8 * data, size_t len, UInt8 * dst = nullptr)
{
    static_assert(!copy || memory == Memory::Padded);
    auto copy_vector = [&](size_t at) ALWAYS_INLINE
    {
        if constexpr (copy)
        {
            UInt8VectorType<N> v;
            SIMD::load(v, data + at);
            SIMD::store(dst + at, v);
        }
    };
    /// A window would read `N` bytes, but an empty row at the end of a column has only `N - 1` after it.
    if (len == 0)
        return 0;
    if constexpr (memory == Memory::Exact)
    {
        /// The first and the last window would reach outside a short input. Narrower vectors fit in it, or the scalar
        /// code is faster. A copy to a buffer that a vector fits in costs more: a load from it waits for the stores.
        if (len < N + 3)
        {
            if constexpr (N > 16)
            {
                if (len >= 16 + 3)
                    return findInvalidImpl<16, 1, Memory::Exact>(data, len);
            }
            return isValidUTF8Scalar(data, len) ? len : findInvalidScalar(data, len, 0, len);
        }
    }

    auto fail = [&](size_t at) ALWAYS_INLINE { return findInvalidScalar(data, len, sequenceStart(data, at), len); };

    /// Validates the window at `pos`. A `head` window has the bytes before the input cleared. A `tail` window holds
    /// the end of the input, after which it reads zeros, so that a sequence running past the end is an error.
    auto window = [&]<bool head, bool tail>(size_t at) ALWAYS_INLINE
    {
        Window<N> w{};
        if constexpr (memory == Memory::Masked)
        {
            if constexpr (head || tail)
                loadWindowMasked<N>(data, at, len, w);
            else
                loadWindow<N>(data + at, w);
        }
        else
        {
            loadWindow<N>(data + at, w);
            if constexpr (head)
            {
                /// The bytes before the input become ASCII. Clearing them would let LLVM know their values and turn
                /// the lookups of `w.p1` into one per lane on AArch64, while clearing only their high bit does not.
                UInt8VectorType<N> before;
                lanesBelow<N>(1, before);
                w.p1 &= ~before | 0x7F;
                lanesBelow<N>(2, before);
                w.p2 &= ~before | 0x7F;
                lanesBelow<N>(3, before);
                w.p3 &= ~before | 0x7F;
            }
            if constexpr (tail)
            {
                /// The padding after the input becomes zeros, which may be uninitialized memory. Lane `j` of `p_k`
                /// holds the byte at `at + j - k`.
                UInt8VectorType<N> mask;
                lanesBelow<N>(len - at, mask);
                w.cur &= mask;
                lanesBelow<N>(len - at + 1, mask);
                w.p1 &= mask;
                lanesBelow<N>(len - at + 2, mask);
                w.p2 &= mask;
                lanesBelow<N>(len - at + 3, mask);
                w.p3 &= mask;
            }
        }
        if (!SIMD::anyHighBit(w.cur | w.p3))
            return true;
        UInt8VectorType<N> err;
        errors<N>(w, err);
        return !SIMD::anyNonZero(err);
    };

    size_t pos = N;
    if constexpr (memory == Memory::Exact)
    {
#if defined(__aarch64__)
        /// The sequences that start in the first 3 bytes. The vectors below have lanes LLVM can tell apart, so it
        /// would look them up one by one.
        pos = findInvalidScalar(data, len, 0, 3);
        if (pos < 3)
            return pos;
#else
        /// The pairs that end in the first 8 bytes, with zeros before them: after the first 3 every window is within
        /// the input.
        UInt64 word;
        memcpy(&word, data, 8);
        auto shifted = [&](size_t k) ALWAYS_INLINE
        {
            const UInt64 bytes = std::endian::native == std::endian::little ? word << (8 * k) : word >> (8 * k);
            return __builtin_bit_cast(UInt8VectorType<16>, UInt64VectorType<2>{bytes, 0});
        };
        Window<16> w{shifted(0), shifted(1), shifted(2), shifted(3)};
        /// Lanes 3 to 7 have the bytes before them too, and lanes 8 to 15 are zeros in every vector, which are ASCII.
        UInt8VectorType<16> err;
        errors<16>(w, err);
        if (SIMD::anyNonZero(err))
            return fail(0);
#endif
        pos = 3;
    }
    else
    {
        if (len < N)
        {
            if constexpr (copy)
                memcpy(dst, data, len);
            return window.template operator()<true, true>(0) ? len : fail(0);
        }
        copy_vector(0);
        if (!window.template operator()<true, false>(0))
            return fail(0);
    }

    constexpr size_t block = N * unroll;
    for (; pos + block <= len; pos += block)
    {
        /// The bytes before the block matter only if they start a sequence.
        UInt8VectorType<N> any;
        SIMD::load(any, data + pos - 3);
#pragma clang loop unroll(full)
        for (size_t i = 0; i < unroll; ++i)
        {
            UInt8VectorType<N> cur;
            SIMD::load(cur, data + pos + i * N);
            if constexpr (copy)
                SIMD::store(dst + pos + i * N, cur);
            any |= cur;
        }
        if (!SIMD::anyHighBit(any))
            continue;
        UInt8VectorType<N> err = {};
#pragma clang loop unroll(full)
        for (size_t i = 0; i < unroll; ++i)
        {
            Window<N> w{};
            loadWindow<N>(data + pos + i * N, w);
            UInt8VectorType<N> e;
            errors<N>(w, e);
            err |= e;
        }
        if (SIMD::anyNonZero(err))
        {
#pragma clang loop unroll(full)
            for (size_t i = 0; i + 1 < unroll; ++i)
            {
                if (!window.template operator()<false, false>(pos + i * N))
                    return fail(pos + i * N);
            }
            return fail(pos + (unroll - 1) * N);
        }
    }
    for (; pos + N <= len; pos += N)
    {
        copy_vector(pos);
        if (!window.template operator()<false, false>(pos))
            return fail(pos);
    }

    if constexpr (memory == Memory::Exact)
    {
        /// The last `N` bytes again: checking a pair twice changes nothing. They are complete at the end of the input
        /// iff they are at the end of this vector.
        const size_t last = len - N;
        if (pos < len && !window.template operator()<false, false>(last))
            return fail(last);
        UInt8VectorType<N> cur;
        SIMD::load(cur, data + last);
        UInt8VectorType<N> incomplete;
        incompleteAtEnd<N>(cur, incomplete);
        if (SIMD::anyNonZero(incomplete))
            return fail(len);
        return len;
    }
    else
    {
        if (pos < len)
        {
            copy_vector(len - N);
            return window.template operator()<false, true>(pos) ? len : fail(pos);
        }
        /// Cheaper than a window of nothing but the end.
        UInt8VectorType<N> cur;
        SIMD::load(cur, data + len - N);
        UInt8VectorType<N> incomplete;
        incompleteAtEnd<N>(cur, incomplete);
        return SIMD::anyNonZero(incomplete) ? fail(len) : len;
    }
}

/// Validates `unroll` vectors of `N` bytes per iteration. With `copy`, also copies the bytes it reads to `dst`, which
/// is all of them if they are ASCII. With `align`, the blocks after the first vector start at a multiple of `N` bytes,
/// and their loads do not cross cache lines.
template <size_t N, size_t unroll, Memory memory, bool copy = false, bool align = false>
ALWAYS_INLINE bool isASCIIImpl(const UInt8 * data, size_t len, UInt8 * dst = nullptr)
{
    static_assert(!copy || memory == Memory::Padded);
    auto copy_vector = [&](const UInt8VectorType<N> & v, size_t at) ALWAYS_INLINE
    {
        if constexpr (copy)
            SIMD::store(dst + at, v);
    };
    constexpr size_t block = N * unroll;
    UInt8VectorType<N> any{};
    size_t pos = 0;
    if (len >= block)
    {
        /// A long row that is not ASCII is usually so from its start, which one vector, in fewer cache lines, tells.
        SIMD::load(any, data);
        copy_vector(any, 0);
        if (SIMD::anyHighBit(any))
            return false;
        pos = align ? N - reinterpret_cast<uintptr_t>(data) % N : N;
        for (; pos + block <= len; pos += block)
        {
#pragma clang loop unroll(full)
            for (size_t i = 0; i < unroll; ++i)
            {
                UInt8VectorType<N> v;
                SIMD::load(v, data + pos + i * N);
                copy_vector(v, pos + i * N);
                any |= v;
            }
            if (SIMD::anyHighBit(any))
                return false;
        }
        /// The last block, which overlaps the bytes checked before.
#pragma clang loop unroll(full)
        for (size_t i = 0; i < unroll; ++i)
        {
            UInt8VectorType<N> v;
            SIMD::load(v, data + len - block + i * N);
            copy_vector(v, len - block + i * N);
            any |= v;
        }
        return !SIMD::anyHighBit(any);
    }
    for (; pos + N <= len; pos += N)
    {
        UInt8VectorType<N> v;
        SIMD::load(v, data + pos);
        copy_vector(v, pos);
        any |= v;
    }
    if constexpr (copy)
    {
        if (pos < len)
        {
            if (len >= N)
            {
                UInt8VectorType<N> v;
                SIMD::load(v, data + len - N);
                copy_vector(v, len - N);
            }
            else
            {
                memcpy(dst + pos, data + pos, len - pos);
            }
        }
    }
    if (pos < len)
    {
        UInt8VectorType<N> v{};
        if constexpr (memory == Memory::Masked)
        {
            v = __builtin_masked_load(lowLanes64(len - pos), data + pos, v);
        }
        else if constexpr (memory == Memory::Padded)
        {
            SIMD::load(v, data + pos);
            UInt8VectorType<N> mask;
            lanesBelow<N>(len - pos, mask);
            v &= mask;
        }
        else if (len >= N)
        {
            SIMD::load(v, data + len - N);
        }
        else
        {
            memcpy(&v, data + pos, len - pos);
        }
        any |= v;
    }
    return !SIMD::anyHighBit(any);
}

/// Rows checked at once: their bytes are contiguous, so one check of all of them answers for each if it passes.
constexpr size_t ascii_rows_block = 64;

/// On AArch64 one check per 256 bytes, so that the reductions of the checks do not limit the loop more than the loads.
#if defined(__aarch64__)
constexpr size_t ascii_rows_unroll = 8;
#else
constexpr size_t ascii_rows_unroll = 4;
#endif

template <size_t N, bool fixed>
ALWAYS_INLINE void isASCIIRowsImpl(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
{
    auto row_start = [&](size_t i) ALWAYS_INLINE -> size_t { return fixed ? i * n : offsets[static_cast<ptrdiff_t>(i) - 1]; };
    for (size_t block = 0; block < count; block += ascii_rows_block)
    {
        const size_t block_end = std::min(count, block + ascii_rows_block);
        const size_t begin = row_start(block);
        const size_t end = row_start(block_end);
        if (isASCIIImpl<N, ascii_rows_unroll, Memory::Padded>(chars + begin, end - begin))
        {
            memset(res + block, 1, block_end - block);
            continue;
        }
        for (size_t i = block; i < block_end; ++i)
            res[i] = isASCIIImpl<N, ascii_rows_unroll, Memory::Padded, false, true>(chars + row_start(i), row_start(i + 1) - row_start(i));
    }
}

/// Validates the rows in chunks of this many bytes, which are still in the cache when the rows are classified.
constexpr size_t rows_chunk = 16384;

/// Rows classified at a time.
constexpr size_t rows_batch = 256;

/// After an invalid row within this many rows of the start of a chunk, this many rows are validated one by one.
constexpr size_t dense_rows_threshold = 4;
constexpr size_t dense_rows = 64;

/// The bytes before the end of the valid prefix of a chunk are valid UTF-8 and end with a complete code point, so a row
/// there is valid iff it starts and ends at a boundary between code points, which a continuation byte is not. The end
/// of a row is the start of the next one, so each row costs the load of one byte.
/// With `copy`, also copies the rows before the first invalid one to `dst`, which corresponds to the start of the first
/// row, and writes at most the size of all rows there.
template <size_t N, bool fixed, bool copy = false>
ALWAYS_INLINE void isValidUTF8RowsImpl(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res, UInt8 * dst = nullptr)
{
    static_assert(!copy || !fixed);
    auto row_end = [&](size_t i) ALWAYS_INLINE -> size_t
    {
        if constexpr (fixed)
            return (i + 1) * n;
        else
            return offsets[i];
    };
    /// `offsets[-1]` is the 0 before the first row.
    auto row_start = [&](size_t i) ALWAYS_INLINE -> size_t
    {
        if constexpr (fixed)
            return i * n;
        else
            return offsets[static_cast<ptrdiff_t>(i) - 1];
    };
    /// The rows from `row` on that end at most at `end`. Galloping from `row`, since after an invalid byte the next one
    /// is often in the same or the next row.
    auto rows_ending_before = [&](size_t row, size_t end) ALWAYS_INLINE -> size_t
    {
        if constexpr (fixed)
        {
            return n == 0 ? count : std::min(count, end / n);
        }
        else
        {
            size_t low = row;
            size_t step = 1;
            while (low + step < count && offsets[low + step] <= end)
            {
                low += step;
                step *= 2;
            }
            return std::upper_bound(offsets + low, offsets + std::min(count, low + step), end) - offsets;
        }
    };
    auto is_boundary = [&](size_t pos) ALWAYS_INLINE { return static_cast<UInt8>((chars[pos] & 0xC0) != 0x80); };

    const size_t data_end = count ? row_end(count - 1) : 0;
    /// The place in `dst` of the chunk at `begin`.
    auto dst_at = [&](size_t begin) ALWAYS_INLINE -> UInt8 * { return copy ? dst + (begin - row_start(0)) : nullptr; };
    size_t row = 0;
    while (row < count)
    {
        const size_t first_row = row;
        const size_t begin = row_start(row);
        const size_t scan_end = std::min(data_end, std::max(begin + rows_chunk, row_end(row)));
        /// A chunk of ASCII is read once. Otherwise the check stops at the first block that is not ASCII.
        size_t valid_end = scan_end;
        bool ascii = isASCIIImpl<N, 4, Memory::Padded, copy>(chars + begin, scan_end - begin, dst_at(begin));
        if (!ascii)
        {
            valid_end = begin + findInvalidImpl<N, 2, Memory::Padded, copy>(chars + begin, scan_end - begin, dst_at(begin));
            ascii = isASCIIImpl<N, 4, Memory::Padded>(chars + begin, valid_end - begin);
        }
        const size_t last = rows_ending_before(row, valid_end);

        /// Without continuation bytes every row there starts and ends at a boundary.
        if (ascii)
        {
            memset(res + row, 1, last - row);
        }
        else
        {
            /// In batches, so that both loops vectorize: whether each row ends at a boundary, then whether it also
            /// starts at one, which is where the previous row ends.
            UInt8 boundaries[rows_batch + 1];
            /// The valid prefix ends with a complete code point, whatever follows it.
            auto at_boundary = [&](size_t pos) ALWAYS_INLINE -> UInt8 { return is_boundary(pos) | static_cast<UInt8>(pos == valid_end); };
            for (size_t batch = row; batch < last; batch += rows_batch)
            {
                const size_t batch_end = std::min(last, batch + rows_batch);
                boundaries[0] = at_boundary(row_start(batch));
                for (size_t i = batch; i < batch_end; ++i)
                    boundaries[i - batch + 1] = at_boundary(row_end(i));
                for (size_t i = batch; i < batch_end; ++i)
                    res[i] = (boundaries[i - batch] & boundaries[i - batch + 1]) | static_cast<UInt8>(row_start(i) == row_end(i));
            }
        }
        row = last;
        /// A row that continues after the chunk is validated with the next one. Otherwise this row has the first byte
        /// that is not valid.
        if (row < count && row_end(row) <= scan_end)
        {
            res[row] = 0;
            ++row;
            /// Invalid rows are close to each other: a chunk would stop at each of them, so validate the next rows one
            /// by one.
            if (row - first_row <= dense_rows_threshold)
            {
                const size_t dense_end = std::min(count, row + dense_rows);
                for (; row < dense_end; ++row)
                {
                    const size_t start = row_start(row);
                    const size_t size = row_end(row) - start;
                    res[row] = findInvalidImpl<N, 2, Memory::Padded>(chars + start, size) == size;
                }
            }
            if constexpr (copy)
            {
                isValidUTF8RowsImpl<N, false>(chars, offsets + row, n, count - row, res + row);
                return;
            }
        }
    }
}

template <size_t N>
ALWAYS_INLINE void isValidUTF8RowsDispatch(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
{
    if (offsets)
        isValidUTF8RowsImpl<N, false>(chars, offsets, n, count, res);
    else
        isValidUTF8RowsImpl<N, true>(chars, offsets, n, count, res);
}

template <size_t N>
ALWAYS_INLINE void isASCIIRowsDispatch(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
{
    if (offsets)
        isASCIIRowsImpl<N, false>(chars, offsets, n, count, res);
    else
        isASCIIRowsImpl<N, true>(chars, offsets, n, count, res);
}

}

}

#if USE_X86_64_MULTITARGET_CODE
/// Ice Lake rather than x86-64-v4: the code relies on VBMI (`vpermb` for lane shifts and 64-byte table lookups) and
/// GFNI (`vgf2p8affineqb` for byte shifts). AVX-512 CPUs without them (Skylake-X, Cascade Lake) use the AVX2 code.
DECLARE_X86_ICELAKE_SPECIFIC_CODE(
    inline size_t validPrefixSize(const UInt8 * data, size_t len)
    {
        return UTF8::Validation::findInvalidImpl<64, 2, UTF8::Validation::Memory::Masked>(reinterpret_cast<const UInt8 *>(data), len);
    }
    inline size_t validPrefixSizePadded(const UInt8 * data, size_t len)
    {
        return UTF8::Validation::findInvalidImpl<64, 2, UTF8::Validation::Memory::Padded>(reinterpret_cast<const UInt8 *>(data), len);
    }
    /// Below this one window costs more than the scalar code, and its ASCII shortcut mispredicts on mixed inputs.
    inline UInt8 isValidUTF8(const UInt8 * data, size_t len)
    {
        const auto * p = reinterpret_cast<const UInt8 *>(data);
        if (len <= 16)
            return UTF8::Validation::isValidUTF8OneWindow<16>(p, len);
        if (len <= 32)
            return UTF8::Validation::isValidUTF8OneWindow<32>(p, len);
        return validPrefixSize(data, len) == len;
    }
    inline bool isASCII(const UInt8 * data, size_t len)
    {
        return UTF8::Validation::isASCIIImpl<64, 4, UTF8::Validation::Memory::Masked>(reinterpret_cast<const UInt8 *>(data), len);
    }
    inline void isValidUTF8Rows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
    {
        UTF8::Validation::isValidUTF8RowsDispatch<64>(reinterpret_cast<const UInt8 *>(chars), offsets, n, count, reinterpret_cast<UInt8 *>(res));
    }
    inline void isValidUTF8RowsCopy(const UInt8 * chars, const UInt64 * offsets, size_t count, UInt8 * res, UInt8 * dst)
    {
        UTF8::Validation::isValidUTF8RowsImpl<64, false, true>(chars, offsets, 0, count, res, dst);
    }
    inline void isASCIIRows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
    {
        UTF8::Validation::isASCIIRowsDispatch<64>(reinterpret_cast<const UInt8 *>(chars), offsets, n, count, reinterpret_cast<UInt8 *>(res));
    }
)
#endif

DECLARE_DEFAULT_CODE(
    inline size_t validPrefixSize(const UInt8 * data, size_t len)
    {
        return UTF8::Validation::findInvalidImpl<ByteVectors::default_vector_bytes, 2, UTF8::Validation::Memory::Exact>(reinterpret_cast<const UInt8 *>(data), len);
    }
    inline size_t validPrefixSizePadded(const UInt8 * data, size_t len)
    {
        return UTF8::Validation::findInvalidImpl<ByteVectors::default_vector_bytes, 2, UTF8::Validation::Memory::Padded>(reinterpret_cast<const UInt8 *>(data), len);
    }
    /// One window of the input for 4 to 16 bytes, the state machine below 40 bytes, where the vector code has a fixed
    /// cost. Measured with AVX2.
    inline UInt8 isValidUTF8(const UInt8 * data, size_t len)
    {
        if (len >= 4 && len <= 16)
            return UTF8::Validation::isValidUTF8Short(reinterpret_cast<const UInt8 *>(data), len);
        if (len < 40)
            return UTF8::Validation::isValidUTF8Scalar(reinterpret_cast<const UInt8 *>(data), len);
        return validPrefixSize(data, len) == len;
    }
    inline bool isASCII(const UInt8 * data, size_t len)
    {
        return UTF8::Validation::isASCIIImpl<ByteVectors::default_vector_bytes, 4, UTF8::Validation::Memory::Exact>(reinterpret_cast<const UInt8 *>(data), len);
    }
    inline void isValidUTF8Rows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
    {
        UTF8::Validation::isValidUTF8RowsDispatch<ByteVectors::default_vector_bytes>(reinterpret_cast<const UInt8 *>(chars), offsets, n, count, reinterpret_cast<UInt8 *>(res));
    }
    inline void isValidUTF8RowsCopy(const UInt8 * chars, const UInt64 * offsets, size_t count, UInt8 * res, UInt8 * dst)
    {
        UTF8::Validation::isValidUTF8RowsImpl<ByteVectors::default_vector_bytes, false, true>(chars, offsets, 0, count, res, dst);
    }
    inline void isASCIIRows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
    {
        UTF8::Validation::isASCIIRowsDispatch<ByteVectors::default_vector_bytes>(reinterpret_cast<const UInt8 *>(chars), offsets, n, count, reinterpret_cast<UInt8 *>(res));
    }
)

namespace UTF8
{

size_t validPrefixSize(const UInt8 * data, size_t len)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::validPrefixSize(data, len);
#endif
    return TargetSpecific::Default::validPrefixSize(data, len);
}

size_t validPrefixSizePadded(const UInt8 * data, size_t len)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::validPrefixSizePadded(data, len);
#endif
    return TargetSpecific::Default::validPrefixSizePadded(data, len);
}

bool isASCII(const UInt8 * data, size_t len)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::isASCII(data, len);
#endif
    return TargetSpecific::Default::isASCII(data, len);
}

void isValidUTF8Rows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::isValidUTF8Rows(chars, offsets, n, count, res);
#endif
    TargetSpecific::Default::isValidUTF8Rows(chars, offsets, n, count, res);
}

void isValidUTF8RowsCopy(const UInt8 * chars, const UInt64 * offsets, size_t count, UInt8 * res, UInt8 * dst)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::isValidUTF8RowsCopy(chars, offsets, count, res, dst);
#endif
    TargetSpecific::Default::isValidUTF8RowsCopy(chars, offsets, count, res, dst);
}

void isASCIIRows(const UInt8 * chars, const UInt64 * offsets, size_t n, size_t count, UInt8 * res)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::isASCIIRows(chars, offsets, n, count, res);
#endif
    TargetSpecific::Default::isASCIIRows(chars, offsets, n, count, res);
}

UInt8 isValidUTF8(const UInt8 * data, UInt64 len)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::isValidUTF8(data, len);
#endif
    return TargetSpecific::Default::isValidUTF8(data, len);
}

}
}
