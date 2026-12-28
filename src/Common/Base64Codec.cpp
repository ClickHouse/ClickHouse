#include <Common/Base64Codec.h>

#include <Common/ByteVectors.h>
#include <Common/TargetSpecific.h>
#include <base/defines.h>
#include <base/simd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <utility>

#if USE_X86_64_MULTITARGET_CODE
#include <immintrin.h>
#endif

#if CH_SIMD_ARM
#include <arm_neon.h>
#endif


namespace DB::Base64
{

namespace
{

using namespace DB::ByteVectors;

/// How the kernels access memory around the input and the output.
enum class Memory : UInt8
{
    /// Only the bytes of the input and of the output.
    Exact,
    /// Only those too, with masked loads and stores for the parts of a vector (AVX-512).
    Masked,
    /// A whole vector from any position in the input or the output, as in the padded arrays of columns.
    Padded,
};

constexpr char alphabet(UInt8 value, Variant variant)
{
    if (value < 26)
        return static_cast<char>('A' + value);
    if (value < 52)
        return static_cast<char>('a' + value - 26);
    if (value < 62)
        return static_cast<char>('0' + value - 52);
    if (value == 62)
        return variant == Variant::URL ? '-' : '+';
    return variant == Variant::URL ? '_' : '/';
}

constexpr std::array<char, 64> makeEncodeTable(Variant variant)
{
    std::array<char, 64> table{};
    for (UInt8 i = 0; i < 64; ++i)
        table[i] = alphabet(i, variant);
    return table;
}

constexpr auto encode_table_normal = makeEncodeTable(Variant::Normal);
constexpr auto encode_table_url = makeEncodeTable(Variant::URL);

constexpr UInt8 whitespace = 64;
constexpr UInt8 invalid = 255;

/// Maps a character to its value, `whitespace` or `invalid`. The URL table accepts both alphabets.
constexpr std::array<UInt8, 256> makeDecodeTable(Variant variant)
{
    std::array<UInt8, 256> table{};
    for (auto & value : table)
        value = invalid;
    for (UInt8 i = 0; i < 64; ++i)
        table[static_cast<UInt8>(alphabet(i, Variant::Normal))] = i;
    if (variant == Variant::URL)
    {
        table['-'] = 62;
        table['_'] = 63;
    }
    for (char c : {' ', '\t', '\n', '\f', '\r'})
        table[static_cast<UInt8>(c)] = whitespace;
    return table;
}

constexpr auto decode_table_normal = makeDecodeTable(Variant::Normal);
constexpr auto decode_table_url = makeDecodeTable(Variant::URL);

template <Variant variant>
constexpr const std::array<UInt8, 256> & decodeTable()
{
    return variant == Variant::URL ? decode_table_url : decode_table_normal;
}

template <size_t N>
constexpr UInt8VectorType<N> toVector(const std::array<UInt8, N> & a)
{
    return __builtin_bit_cast(UInt8VectorType<N>, a);
}

constexpr UInt8VectorType<16> encodeOffsets(Variant variant)
{
    std::array<UInt8, 16> offsets{};
    offsets[0] = 'a' - 26;
    for (size_t i = 1; i <= 10; ++i)
        offsets[i] = UInt8('0' - 52);
    offsets[11] = UInt8(alphabet(62, variant) - 62);
    offsets[12] = UInt8(alphabet(63, variant) - 63);
    offsets[13] = 'A';
    return toVector(offsets);
}

constexpr UInt8 first_alphabet_class = 4;

/// Slots of the offsets from a character to its value: the high nibble of the character, or one of these.
constexpr UInt8 roll_slash = 1;
constexpr UInt8 roll_dash = 8;
constexpr UInt8 roll_underscore = 9;

struct NibbleTables
{
    /// A character is valid iff the classes of its low and high nibbles share one of `alphabet_classes`, and valid or
    /// whitespace iff they share a bit: the two lowest classes are for `\t`, `\n`, `\f`, `\r` and for ` `. So the
    /// classes they share are 0 for an invalid character, below `first_alphabet_class` for whitespace, and at least it
    /// for a valid character.
    UInt8VectorType<16> low;
    UInt8VectorType<16> high;
    /// The offset from a valid character to its value, by slot.
    UInt8VectorType<16> roll;
    UInt8 alphabet_classes;
};

/// Each high nibble with valid characters gets a class for its set of valid low nibbles. Distinct sets need distinct
/// bits, of which there are enough: the set is the same for all high nibbles of a run of letters.
constexpr NibbleTables makeNibbleTables(Variant variant)
{
    const auto & table = variant == Variant::URL ? decode_table_url : decode_table_normal;
    std::array<UInt16, 16> rows{};
    for (size_t c = 0; c < 256; ++c)
        if (table[c] < 64)
            rows[c >> 4] |= UInt16(1u << (c & 15));

    /// Six fit above the two classes of whitespace.
    std::array<UInt16, 6> classes{};
    size_t num_classes = 0;
    std::array<UInt8, 16> low{};
    std::array<UInt8, 16> high{};
    for (size_t h = 0; h < 16; ++h)
    {
        if (!rows[h])
            continue;
        size_t k = 0;
        while (k < num_classes && classes[k] != rows[h])
            ++k;
        if (k == num_classes)
        {
            classes[num_classes] = rows[h];
            ++num_classes;
        }
        high[h] = UInt8(first_alphabet_class << k);
        for (size_t l = 0; l < 16; ++l)
            if (rows[h] & (1u << l))
                low[l] |= UInt8(first_alphabet_class << k);
    }

    std::array<UInt8, 16> roll{};
    for (size_t c = 0; c < 256; ++c)
    {
        if (table[c] >= 64)
            continue;
        size_t slot = c >> 4;
        if (c == '/')
            slot = roll_slash;
        else if (variant == Variant::URL && c == '-')
            slot = roll_dash;
        else if (variant == Variant::URL && c == '_')
            slot = roll_underscore;
        roll[slot] = UInt8(table[c] - c);
    }
    const auto control_space = UInt8(1);
    const auto space = UInt8(2);
    for (char c : {'\t', '\n', '\f', '\r'})
        low[static_cast<UInt8>(c) & 15] |= control_space;
    high[0] |= control_space;
    low[' ' & 15] |= space;
    high[' ' >> 4] |= space;
    return {toVector(low), toVector(high), toVector(roll), UInt8(((1u << num_classes) - 1) * first_alphabet_class)};
}

/// Each 32-bit lane takes one 3-byte group as `b2 | b1 << 8 | b0 << 16`.
template <size_t N, size_t... I>
ALWAYS_INLINE void spreadGroups(const UInt8VectorType<N> & in, UInt8VectorType<N> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(in, in, ((I % 4 == 3) ? (I / 4 * 3) : (I / 4 * 3 + 2 - I % 4))...);
}

template <size_t N, size_t... I>
ALWAYS_INLINE void reverseLaneBytes(UInt8VectorType<N> & v, std::index_sequence<I...>)
{
    v = __builtin_shufflevector(v, v, (I / 4 * 4 + 3 - I % 4)...);
}

/// The kernels read groups of 4 bytes as 32-bit lanes in little-endian order: on big-endian targets, reverses each.
template <size_t N>
ALWAYS_INLINE void littleEndianLanes(UInt8VectorType<N> & v)
{
    if constexpr (std::endian::native == std::endian::big)
        reverseLaneBytes<N>(v, std::make_index_sequence<N>{});
}

#if USE_X86_64_MULTITARGET_CODE
/// The characters of the groups that `spreadGroups` makes: their 6-bit values with one `vpmultishiftqb` of AVX-512 VBMI,
/// as indices of `vpermb`, which reads only their low 6 bits. Intrinsics, because the same shifts per byte written as
/// vector code become about 130 instructions, and `__builtin_shufflevector` masks the indices first. Not `ALWAYS_INLINE`:
/// it is inlined once it is in a function for the same target.
X86_64_ICELAKE_FUNCTION_SPECIFIC_ATTRIBUTE inline void encodeGroups(const UInt8VectorType<64> & spread, const UInt8VectorType<64> & characters, UInt8VectorType<64> & out)
{
    static constexpr UInt8VectorType<64> shifts = {18, 12, 6, 0, 50, 44, 38, 32, 18, 12, 6, 0, 50, 44, 38, 32, 18, 12, 6, 0, 50, 44, 38, 32,
        18, 12, 6, 0, 50, 44, 38, 32, 18, 12, 6, 0, 50, 44, 38, 32, 18, 12, 6, 0, 50, 44, 38, 32, 18, 12, 6, 0, 50, 44, 38, 32,
        18, 12, 6, 0, 50, 44, 38, 32};
    const __m512i values = _mm512_multishift_epi64_epi8(__builtin_bit_cast(__m512i, shifts), __builtin_bit_cast(__m512i, spread));
    out = __builtin_bit_cast(UInt8VectorType<64>, _mm512_permutexvar_epi8(values, __builtin_bit_cast(__m512i, characters)));
}
#endif

/// The characters of the 6-bit values `i`. The offset from a value to its character depends on its range, which is
/// numbered 0 for 26..51, 1..10 for the digits, 11 and 12 for the two symbols and 13 for 0..25 (Wojciech Muła, "Base64
/// encoding with SIMD instructions").
template <size_t N, Variant variant>
ALWAYS_INLINE void translate(const UInt8VectorType<N> & i, UInt8VectorType<N> & out)
{
    static constexpr UInt8VectorType<16> offsets = encodeOffsets(variant);
    UInt8VectorType<N> range;
    subSaturated<N>(i, UInt8VectorType<N>{} + 51, range);
    UInt8VectorType<N> low;
    SIMD::maskToLanes(SIMD::less(i, UInt8VectorType<N>{} + 26), low);
    range |= low & 13;
    UInt8VectorType<N> offset;
    lookup16<N>(offsets, range, offset);
    out = i + offset;
}

/// Encodes the first `N / 4 * 3` bytes of `in` into `N` characters.
template <size_t N, Variant variant>
ALWAYS_INLINE void encodeVector(const UInt8VectorType<N> & in, UInt8VectorType<N> & out)
{
    UInt8VectorType<N> spread;
    spreadGroups<N>(in, spread, std::make_index_sequence<N>{});
    littleEndianLanes<N>(spread);
#if USE_X86_64_MULTITARGET_CODE
    /// With VBMI the shifts and the lookup of the characters are two instructions, instead of the arithmetic below.
    if constexpr (N == 64)
    {
        static constexpr auto characters = __builtin_bit_cast(UInt8VectorType<64>, variant == Variant::URL ? encode_table_url : encode_table_normal);
        encodeGroups(spread, characters, out);
        return;
    }
#endif
    const auto groups = __builtin_bit_cast(UInt32VectorType<N / 4>, spread);
    const UInt32VectorType<N / 4> indices = ((groups >> 18) & 63) | (((groups >> 12) & 63) << 8) | (((groups >> 6) & 63) << 16) | ((groups & 63) << 24);
    auto i = __builtin_bit_cast(UInt8VectorType<N>, indices);
    littleEndianLanes<N>(i);
    translate<N, variant>(i, out);
}

#if CH_SIMD_ARM
/// AArch64 encodes 48 bytes at a time with its interleaving load and a lookup in 4 registers, which are fewer
/// instructions than the spreading of groups and the arithmetic of `encodeVector`.
template <size_t... I>
ALWAYS_INLINE void deinterleave3(const UInt8VectorType<48> & in, UInt8VectorType<16> & a, UInt8VectorType<16> & b, UInt8VectorType<16> & c, std::index_sequence<I...>)
{
    a = __builtin_shufflevector(in, in, (I * 3)...);
    b = __builtin_shufflevector(in, in, (I * 3 + 1)...);
    c = __builtin_shufflevector(in, in, (I * 3 + 2)...);
}

template <size_t... I>
ALWAYS_INLINE void zipLow(const UInt8VectorType<16> & x, const UInt8VectorType<16> & y, UInt8VectorType<16> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(x, y, (I % 2 ? 16 + I / 2 : I / 2)...);
}

template <size_t... I>
ALWAYS_INLINE void zipHigh(const UInt8VectorType<16> & x, const UInt8VectorType<16> & y, UInt8VectorType<16> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(x, y, (I % 2 ? 24 + I / 2 : 8 + I / 2)...);
}

/// Stores `a[0], b[0], c[0], d[0], a[1], ...` with two rounds of `zip1` and `zip2` rather than `st4`, which is 17
/// micro-operations on Neoverse V2 and competes with the `tbl`s for the vector pipes.
ALWAYS_INLINE inline void storeInterleaved4(char * dst, const UInt8VectorType<16> & a, const UInt8VectorType<16> & b, const UInt8VectorType<16> & c, const UInt8VectorType<16> & d)
{
    constexpr auto lanes = std::make_index_sequence<16>{};
    UInt8VectorType<16> ac_low;
    UInt8VectorType<16> ac_high;
    UInt8VectorType<16> bd_low;
    UInt8VectorType<16> bd_high;
    zipLow(a, c, ac_low, lanes);
    zipHigh(a, c, ac_high, lanes);
    zipLow(b, d, bd_low, lanes);
    zipHigh(b, d, bd_high, lanes);
    UInt8VectorType<16> out;
    zipLow(ac_low, bd_low, out, lanes);
    SIMD::store(dst, out);
    zipHigh(ac_low, bd_low, out, lanes);
    SIMD::store(dst + 16, out);
    zipLow(ac_high, bd_high, out, lanes);
    SIMD::store(dst + 32, out);
    zipHigh(ac_high, bd_high, out, lanes);
    SIMD::store(dst + 48, out);
}

/// The 64 characters in 4 registers, for `vqtbl4q_u8`.
template <Variant variant>
ALWAYS_INLINE uint8x16x4_t encodeTable48()
{
    const auto & characters = variant == Variant::URL ? encode_table_url : encode_table_normal;
    return vld1q_u8_x4(reinterpret_cast<const uint8_t *>(characters.data()));
}

/// Encodes 48 bytes into 64 characters, reading and writing only them. LLVM turns the strided shuffles after the load
/// into `ld3`. One `tbl` from the 64 characters in 4 registers is an intrinsic, because LLVM emits `tbl` only for a
/// table of one register (see `lookup16`).
ALWAYS_INLINE inline void encodeBlock48(const uint8x16x4_t & table, const char * src, char * dst)
{
    UInt8VectorType<48> in;
    memcpy(&in, src, 48);
    UInt8VectorType<16> a;
    UInt8VectorType<16> b;
    UInt8VectorType<16> c;
    deinterleave3(in, a, b, c, std::make_index_sequence<16>{});
    const auto c0 = __builtin_bit_cast(UInt8VectorType<16>, vqtbl4q_u8(table, __builtin_bit_cast(uint8x16_t, UInt8VectorType<16>(a >> 2))));
    const auto c1 = __builtin_bit_cast(UInt8VectorType<16>, vqtbl4q_u8(table, __builtin_bit_cast(uint8x16_t, UInt8VectorType<16>(((a & 3) << 4) | (b >> 4)))));
    const auto c2 = __builtin_bit_cast(UInt8VectorType<16>, vqtbl4q_u8(table, __builtin_bit_cast(uint8x16_t, UInt8VectorType<16>(((b & 15) << 2) | (c >> 6)))));
    const auto c3 = __builtin_bit_cast(UInt8VectorType<16>, vqtbl4q_u8(table, __builtin_bit_cast(uint8x16_t, UInt8VectorType<16>(c & 63))));
    storeInterleaved4(dst, c0, c1, c2, c3);
}
#endif

/// Encodes `N / 4 * 3` bytes from `src` into `N` characters, reading `N` bytes.
template <size_t N, Variant variant>
ALWAYS_INLINE void encodeBlock(const char * src, char * dst)
{
    UInt8VectorType<N> in;
    SIMD::load(in, src);
    UInt8VectorType<N> out;
    encodeVector<N, variant>(in, out);
    SIMD::store(dst, out);
}

/// Encodes `groups <= N / 4` groups of 3 bytes, reading and writing only them.
template <size_t N, Variant variant>
ALWAYS_INLINE void encodeBlockMasked(const char * src, size_t groups, char * dst)
{
    static_assert(N == 64);
    const UInt8VectorType<N> in = __builtin_masked_load(lowLanes64(groups * 3), reinterpret_cast<const UInt8 *>(src));
    UInt8VectorType<N> out;
    encodeVector<N, variant>(in, out);
    __builtin_masked_store(lowLanes64(groups * 4), out, reinterpret_cast<UInt8 *>(dst));
}

/// Stores 4 characters with one store.
ALWAYS_INLINE inline void storeCharacters4(char * out, UInt8 c0, UInt8 c1, UInt8 c2, UInt8 c3)
{
    UInt32 word = 0;
    if constexpr (std::endian::native == std::endian::little)
        word = UInt32(c0) | (UInt32(c1) << 8) | (UInt32(c2) << 16) | (UInt32(c3) << 24);
    else
        word = (UInt32(c0) << 24) | (UInt32(c1) << 16) | (UInt32(c2) << 8) | UInt32(c3);
    memcpy(out, &word, 4);
}

template <Variant variant>
ALWAYS_INLINE size_t encodeTail(const UInt8 * src, size_t size, char * dst)
{
    const auto & table = variant == Variant::URL ? encode_table_url : encode_table_normal;
    char * out = dst;
    for (; size >= 3; size -= 3, src += 3)
    {
        const UInt32 group = (UInt32(src[0]) << 16) | (UInt32(src[1]) << 8) | src[2];
        storeCharacters4(out, table[group >> 18], table[(group >> 12) & 63], table[(group >> 6) & 63], table[group & 63]);
        out += 4;
    }
    if (size)
    {
        const UInt32 group = (UInt32(src[0]) << 16) | (size == 2 ? UInt32(src[1]) << 8 : 0);
        out[0] = table[group >> 18];
        out[1] = table[(group >> 12) & 63];
        out += 2;
        if (size == 2)
        {
            *out = table[(group >> 6) & 63];
            ++out;
        }
        else if constexpr (variant == Variant::Normal)
        {
            *out = '=';
            ++out;
        }
        if constexpr (variant == Variant::Normal)
        {
            *out = '=';
            ++out;
        }
    }
    return out - dst;
}

/// Encodes the last `size <= N / 4 * 3` bytes with one load of `N` bytes and one store of `N` characters.
template <size_t N, Variant variant, bool after_blocks>
ALWAYS_INLINE size_t encodeLastBlockPadded(const char * src, size_t size, char * dst)
{
    UInt8VectorType<N> in;
    SIMD::load(in, src);
    UInt8VectorType<N> mask;
    lanesBelow<N>(size, mask);
    in &= mask;
    UInt8VectorType<N> out;
    encodeVector<N, variant>(in, out);
#if USE_X86_64_MULTITARGET_CODE
    /// Only AVX-512 has masked stores of bytes: AVX2 masks 32-bit lanes, and NEON has no masked stores.
    if constexpr (N == 64 && after_blocks)
    {
        /// One masked store of the characters and the padding: after full blocks, a full store would make the next row
        /// store to these cache lines again, which fills the store buffer. For a row of one block it costs more.
        const size_t characters = (size * 4 + 2) / 3;
        const size_t encoded = variant == Variant::Normal ? (size + 2) / 3 * 4 : characters;
        UInt8VectorType<N> padding;
        lanesBelow<N>(characters, padding);
        out = (out & padding) | (UInt8VectorType<N>('=') & ~padding);
        /// `encoded` is 1 to 64.
        __builtin_masked_store(__builtin_bit_cast(BoolVectorType<64>, ~0ULL >> (64 - encoded)), out, reinterpret_cast<UInt8 *>(dst));
        return encoded;
    }
#endif
    SIMD::store(dst, out);

    /// The bytes after the end were zeros, which gives the characters of a final partial group but not its padding.
    const size_t partial = size % 3;
    size_t encoded = size / 3 * 4;
    if (partial)
    {
        if constexpr (variant == Variant::Normal)
        {
            if (partial == 1)
                dst[encoded + 2] = '=';
            dst[encoded + 3] = '=';
            encoded += 4;
        }
        else
        {
            encoded += partial + 1;
        }
    }
    return encoded;
}

template <size_t N, Variant variant, Memory memory>
ALWAYS_INLINE size_t encodeImpl(const char * src, size_t size, char * dst)
{
    constexpr size_t consumed = N / 4 * 3;
    const char * in = src;
    char * out = dst;
#if CH_SIMD_ARM
    /// Below this the scalar code is faster on Neoverse V2.
    if (size < 9)
        return encodeTail<variant>(reinterpret_cast<const UInt8 *>(in), size, out);
    /// The table stays in registers for all the blocks of the row; the generic code below does the rest.
    const uint8x16x4_t table = encodeTable48<variant>();
    for (; size >= 48; size -= 48, in += 48, out += 64)
        encodeBlock48(table, in, out);
    if (size < 9)
        return out - dst + encodeTail<variant>(reinterpret_cast<const UInt8 *>(in), size, out);
#endif
    if constexpr (memory == Memory::Padded)
    {
        if (size <= consumed)
            return size == 0 ? out - dst : out - dst + encodeLastBlockPadded<N, variant, false>(in, size, out);
        for (; size > consumed; size -= consumed, in += consumed, out += N)
            encodeBlock<N, variant>(in, out);
        return out - dst + encodeLastBlockPadded<N, variant, true>(in, size, out);
    }
    for (; size >= N; size -= consumed, in += consumed, out += N)
        encodeBlock<N, variant>(in, out);
    if constexpr (memory == Memory::Masked)
    {
        while (size >= 3)
        {
            const size_t groups = std::min(size / 3, N / 4);
            encodeBlockMasked<N, variant>(in, groups, out);
            size -= groups * 3;
            in += groups * 3;
            out += groups * 4;
        }
    }
    else if constexpr (N > 16)
    {
        for (; size >= 16; size -= 12, in += 12, out += 16)
            encodeBlock<16, variant>(in, out);
    }
    return out - dst + encodeTail<variant>(reinterpret_cast<const UInt8 *>(in), size, out);
}

/// The 4 values of each 32-bit lane, first character lowest, become 3 bytes in the first `N / 4 * 3` bytes. Done
/// within 16-byte lanes first and then on 32-bit lanes, which maps to `pshufb` and `vpermd` without AVX-512 VBMI.
template <size_t N, size_t... I>
ALWAYS_INLINE void packGroupsInLanes(const UInt8VectorType<N> & in, UInt8VectorType<N> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(in, in, ((I % 16 < 12) ? int(I / 16 * 16 + I % 16 / 3 * 4 + 2 - I % 16 % 3) : -1)...);
}

template <size_t N, size_t... I>
ALWAYS_INLINE void compactLanes(const UInt32VectorType<N / 4> & in, UInt32VectorType<N / 4> & out, std::index_sequence<I...>)
{
    out = __builtin_shufflevector(in, in, ((I < N / 16 * 3) ? int(I / 3 * 4 + I % 3) : -1)...);
}

template <size_t N>
ALWAYS_INLINE void packGroups(const UInt8VectorType<N> & in, UInt8VectorType<N> & out)
{
    UInt8VectorType<N> in_lanes;
    packGroupsInLanes<N>(in, in_lanes, std::make_index_sequence<N>{});
    UInt32VectorType<N / 4> compact;
    compactLanes<N>(__builtin_bit_cast(UInt32VectorType<N / 4>, in_lanes), compact, std::make_index_sequence<N / 4>{});
    out = __builtin_bit_cast(UInt8VectorType<N>, compact);
}

#if USE_X86_64_MULTITARGET_CODE
/// The values of the first 128 characters, with the high bit set for whitespace and invalid ones.
constexpr std::array<UInt8, 128> makeDecodeValues(Variant variant)
{
    std::array<UInt8, 128> values{};
    const auto & table = variant == Variant::URL ? decode_table_url : decode_table_normal;
    for (size_t c = 0; c < 128; ++c)
        values[c] = table[c] < 64 ? table[c] : 0x80;
    return values;
}
#endif

#if USE_X86_64_MULTITARGET_CODE
/// The bytes of 3-byte groups, from 32-bit lanes that hold each as `b2 | b1 << 8 | b0 << 16`.
constexpr std::array<UInt8, 64> makeDecodedBytes()
{
    std::array<UInt8, 64> indices{};
    for (size_t i = 0; i < 48; ++i)
        indices[i] = static_cast<UInt8>(i / 3 * 4 + 2 - i % 3);
    return indices;
}

/// Decodes 64 characters into the first 48 bytes of `out` if all are in the alphabet, with AVX-512 VBMI and BW: one
/// `vpermi2b` gives the values of the characters, two multiply-adds put each 4 of them together, and one `vpermb` packs
/// the groups. Intrinsics, because vector code does not become them: a lookup in a table of 128 is about 280
/// instructions, and each multiply-add is a shift, a mask, a shift and an add. Not `ALWAYS_INLINE`: it is inlined once
/// it is in a function for the same target.
X86_64_ICELAKE_FUNCTION_SPECIFIC_ATTRIBUTE inline bool decodeGroups(const UInt8VectorType<64> & c, const std::array<UInt8, 128> & table, UInt8VectorType<64> & out)
{
    const __m512i chars = __builtin_bit_cast(__m512i, c);
    __m512i low;
    __m512i high;
    memcpy(&low, table.data(), 64);
    memcpy(&high, table.data() + 64, 64);
    /// The index is the low 7 bits, and a character of 0x80 or more is not in the alphabet.
    const __m512i values = _mm512_permutex2var_epi8(low, chars, high);
    if (_mm512_movepi8_mask(_mm512_or_si512(values, chars)))
        return false;
    const __m512i pairs = _mm512_maddubs_epi16(values, _mm512_set1_epi32(0x01400140));
    const __m512i groups = _mm512_madd_epi16(pairs, _mm512_set1_epi32(0x00011000));
    static constexpr auto bytes = makeDecodedBytes();
    __m512i indices;
    memcpy(&indices, bytes.data(), 64);
    out = __builtin_bit_cast(UInt8VectorType<64>, _mm512_permutexvar_epi8(indices, groups));
    return true;
}
#endif

#if CH_SIMD_ARM
/// `out[i] = table[index[i]]` for indices below 16: `tbl` without the mask of `lookup16`.
template <size_t N>
ALWAYS_INLINE void lookupBelow16(const UInt8VectorType<16> & table, const UInt8VectorType<N> & index, UInt8VectorType<N> & out)
{
    if constexpr (N == 16)
    {
        out = __builtin_bit_cast(UInt8VectorType<16>, vqtbl1q_u8(__builtin_bit_cast(uint8x16_t, table), __builtin_bit_cast(uint8x16_t, index)));
    }
    else
    {
        UInt8VectorType<N / 2> low_index;
        UInt8VectorType<N / 2> high_index;
        Impl::half<N, 0>(index, low_index, std::make_index_sequence<N / 2>{});
        Impl::half<N, N / 2>(index, high_index, std::make_index_sequence<N / 2>{});
        UInt8VectorType<N / 2> low;
        UInt8VectorType<N / 2> high;
        lookupBelow16<N / 2>(table, low_index, low);
        lookupBelow16<N / 2>(table, high_index, high);
        Impl::concat<N / 2>(low, high, out, std::make_index_sequence<N>{});
    }
}

/// The values below 64 of each 32-bit lane, first lowest, as `v0 << 18 | v1 << 12 | v2 << 6 | v3` in its low 24 bits:
/// pairs in 16-bit lanes with a shift and a shift-add, then the pairs with a shift and a shift-insert.
template <size_t N>
ALWAYS_INLINE void combineValues(const UInt8VectorType<N> & values, UInt8VectorType<N> & out)
{
    if constexpr (N == 16)
    {
        const uint16x8_t lanes = __builtin_bit_cast(uint16x8_t, values);
        const uint32x4_t pairs = vreinterpretq_u32_u16(vsraq_n_u16(vshlq_n_u16(lanes, 6), lanes, 8));
        out = __builtin_bit_cast(UInt8VectorType<16>, vsliq_n_u32(vshrq_n_u32(pairs, 16), pairs, 12));
    }
    else
    {
        UInt8VectorType<N / 2> low_values;
        UInt8VectorType<N / 2> high_values;
        Impl::half<N, 0>(values, low_values, std::make_index_sequence<N / 2>{});
        Impl::half<N, N / 2>(values, high_values, std::make_index_sequence<N / 2>{});
        UInt8VectorType<N / 2> low;
        UInt8VectorType<N / 2> high;
        combineValues<N / 2>(low_values, low);
        combineValues<N / 2>(high_values, high);
        Impl::concat<N / 2>(low, high, out, std::make_index_sequence<N>{});
    }
}
#endif

/// Not 0 in the lanes of `c` that are in the alphabet.
template <size_t N, Variant variant>
ALWAYS_INLINE void alphabetClasses(const UInt8VectorType<N> & c, UInt8VectorType<N> & out)
{
    static constexpr NibbleTables tables = makeNibbleTables(variant);
    static constexpr UInt8VectorType<16> low_alphabet = tables.low & tables.alphabet_classes;
    UInt8VectorType<N> low_classes;
    UInt8VectorType<N> high_classes;
    lookup16<N>(low_alphabet, c & 15, low_classes);
    lookup16<N>(tables.high, c >> 4, high_classes);
    out = low_classes & high_classes;
}

/// The values of the characters `c`, which are in the alphabet.
template <size_t N, Variant variant>
ALWAYS_INLINE void characterValues(const UInt8VectorType<N> & c, UInt8VectorType<N> & out)
{
    static constexpr NibbleTables tables = makeNibbleTables(variant);
    /// The offset from a character to its value depends on its high nibble, except for the symbols, which get slots
    /// of their own.
    UInt8VectorType<N> is_symbol;
    SIMD::maskToLanes(SIMD::equal(c, UInt8VectorType<N>{} + '/'), is_symbol);
    UInt8VectorType<N> slot = (c >> 4) + (is_symbol & static_cast<unsigned char>(roll_slash - 2));
    if constexpr (variant == Variant::URL)
    {
        SIMD::maskToLanes(SIMD::equal(c, UInt8VectorType<N>{} + '-'), is_symbol);
        slot += is_symbol & UInt8(roll_dash - 2);
        SIMD::maskToLanes(SIMD::equal(c, UInt8VectorType<N>{} + '_'), is_symbol);
        slot += is_symbol & UInt8(roll_underscore - 5);
    }
    UInt8VectorType<N> roll;
#if CH_SIMD_ARM
    /// The slots are below 16, so the mask of `lookup16` is not needed; leaving it out takes the `tbl` intrinsic.
    lookupBelow16<N>(tables.roll, slot, roll);
#else
    lookup16<N>(tables.roll, slot, roll);
#endif
    out = c + roll;
}

/// Decodes `N` characters into the first `N / 4 * 3` bytes of `out` if none of them is whitespace or invalid.
template <size_t N, Variant variant>
ALWAYS_INLINE bool decodeVector(const UInt8VectorType<N> & c, UInt8VectorType<N> & out)
{
#if USE_X86_64_MULTITARGET_CODE
    /// With VBMI one lookup in a table of 128 gives the values and the check, instead of the nibble tables below.
    if constexpr (N == 64)
    {
        static constexpr auto table = makeDecodeValues(variant);
        return decodeGroups(c, table, out);
    }
#endif
    UInt8VectorType<N> classes;
    alphabetClasses<N, variant>(c, classes);
    if (SIMD::anyZero<N>(classes))
        return false;
    UInt8VectorType<N> values;
    characterValues<N, variant>(c, values);

#if CH_SIMD_ARM
    /// NEON shifts and inserts in one instruction, which takes fewer instructions than the shifts and masks below.
    if constexpr (std::endian::native == std::endian::little)
    {
        UInt8VectorType<N> groups;
        combineValues<N>(values, groups);
        packGroups<N>(groups, out);
        return true;
    }
#endif
    littleEndianLanes<N>(values);
    const auto lanes = __builtin_bit_cast(UInt32VectorType<N / 4>, values);
    const UInt32VectorType<N / 4> groups = ((lanes & 63) << 18) | (((lanes >> 8) & 63) << 12) | (((lanes >> 16) & 63) << 6) | (lanes >> 24);
    auto bytes = __builtin_bit_cast(UInt8VectorType<N>, groups);
    littleEndianLanes<N>(bytes);
    packGroups<N>(bytes, out);
    return true;
}

/// The first lane of `c` that is not in the alphabet, of which there must be one.
template <size_t N, Variant variant>
ALWAYS_INLINE size_t firstInvalidLane(const UInt8VectorType<N> & c)
{
    static constexpr NibbleTables tables = makeNibbleTables(variant);
    static constexpr UInt8VectorType<N> indices = Impl::laneIndices<N>(std::make_index_sequence<N>{});
    UInt8VectorType<N> low_classes;
    UInt8VectorType<N> high_classes;
    lookup16<N>(tables.low, c & 15, low_classes);
    lookup16<N>(tables.high, c >> 4, high_classes);
    UInt8VectorType<N> valid;
    SIMD::maskToLanes(SIMD::nonZero(UInt8VectorType<N>(low_classes & high_classes & tables.alphabet_classes)), valid);
    return __builtin_reduce_min(indices | valid);
}

/// For each set of 8 lanes, given as bits, the indices of its lanes in order, for a shuffle that moves them together.
constexpr std::array<std::array<UInt8, 8>, 256> makeCompactIndices()
{
    std::array<std::array<UInt8, 8>, 256> indices{};
    for (size_t bits = 0; bits < 256; ++bits)
    {
        size_t count = 0;
        for (UInt8 lane = 0; lane < 8; ++lane)
        {
            if (bits & (1U << lane))
            {
                indices[bits][count] = lane;
                ++count;
            }
        }
    }
    return indices;
}

constexpr auto compact_indices = makeCompactIndices();

template <size_t N, size_t... I>
constexpr UInt8VectorType<N> makeBitWeights(std::index_sequence<I...>)
{
    return UInt8VectorType<N>{UInt8(1U << (I % 8))...};
}

template <size_t N, size_t... I>
ALWAYS_INLINE UInt8VectorType<N / 2> pairSums(const UInt8VectorType<N> & v, std::index_sequence<I...>)
{
    return __builtin_shufflevector(v, v, int(2 * I)...) + __builtin_shufflevector(v, v, int(2 * I + 1)...);
}

/// The prefix sums of the bytes wrap around on purpose: the low 64 bits of the product.
ALWAYS_INLINE UInt64 multiplyWithWraparound(UInt64 a, UInt64 b)
{
    UInt64 product = 0;
    __builtin_mul_overflow(a, b, &product);
    return product;
}

template <size_t N>
ALWAYS_INLINE UInt8VectorType<8> sumsTo8(const UInt8VectorType<N> & v)
{
    if constexpr (N == 8)
        return v;
    else
        return sumsTo8<N / 2>(pairSums<N>(v, std::make_index_sequence<N / 2>{}));
}

/// For each 8 lanes of `keep`, which are 0xFF or 0, the bits of the kept ones, and the number kept up to their end.
/// Without an instruction that gathers a bit per lane or a scalar popcount, as on AArch64: sums of bit weights down to
/// 8 bytes, which are a scalar, then counts per byte and their prefix sums as one multiplication. Unlike a bit cast of a
/// mask, which has lane 0 in the highest bit on big-endian targets, it gives the same bits on every target.
template <size_t N>
struct LaneSets
{
    static_assert(N >= 16 && N <= 64);
    static constexpr size_t bytes_per_set = 64 / N;

    UInt64 bits;
    UInt64 ends;

    ALWAYS_INLINE explicit LaneSets(const UInt8VectorType<N> & keep)
    {
        static constexpr UInt8VectorType<N> weights = makeBitWeights<N>(std::make_index_sequence<N>{});
        const UInt8VectorType<8> sums = sumsTo8<N>(keep & weights);
        bits = __builtin_bit_cast(UInt64, sums);
        UInt64 counts = __builtin_bit_cast(UInt64, __builtin_elementwise_popcount(sums));
        /// Byte `i` of the words is lane `i`.
        if constexpr (std::endian::native == std::endian::big)
        {
            bits = std::byteswap(bits);
            counts = std::byteswap(counts);
        }
        ends = multiplyWithWraparound(counts, 0x0101010101010101ULL);
        /// The bytes of a set have different bits.
        if constexpr (bytes_per_set >= 2)
            bits |= bits >> 8;
        if constexpr (bytes_per_set >= 4)
            bits |= bits >> 16;
    }

    [[nodiscard]] ALWAYS_INLINE size_t setBits(size_t set) const { return (bits >> (set * bytes_per_set * 8)) & 0xFF; }
    [[nodiscard]] ALWAYS_INLINE size_t end(size_t set) const { return (ends >> ((set * bytes_per_set + bytes_per_set - 1) * 8)) & 0xFF; }
};

#if USE_X86_64_MULTITARGET_CODE
/// The lanes of `c` that `bits` has, moved to the start of a vector that is stored at `dst`, with `vpcompressb` of
/// AVX-512 VBMI2 into a register. An intrinsic, because `__builtin_masked_compress_store` is `vpcompressb` into memory,
/// which is many more micro-operations. Not `ALWAYS_INLINE`: it is inlined once it is in a function for the same target.
X86_64_ICELAKE_FUNCTION_SPECIFIC_ATTRIBUTE inline void compressLanes(const UInt8VectorType<64> & c, UInt64 bits, char * dst)
{
    const __m512i compressed = _mm512_maskz_compress_epi8(bits, __builtin_bit_cast(__m512i, c));
    memcpy(dst, &compressed, 64);
}
#endif

/// Writes the characters `c` of `src` that `keep` has as 0xFF to `dst` in order, and returns how many. Writes up to `N`
/// bytes more. Reads `N` bytes at `src`, unless it uses `vpcompressb`.
template <size_t N>
ALWAYS_INLINE size_t compactLanes(const char * src, [[maybe_unused]] const UInt8VectorType<N> & c, const UInt8VectorType<N> & keep, char * dst)
{
#if !CH_SIMD_X86
    /// Without an instruction that gathers a bit per lane, the counts per 8 lanes come from `LaneSets`.
    const LaneSets<N> sets(keep);
#pragma clang loop unroll(full)
    for (size_t set = 0; set < N / 8; ++set)
    {
        UInt8VectorType<8> lanes;
        UInt8VectorType<8> indices;
        memcpy(&lanes, src + set * 8, 8);
        memcpy(&indices, compact_indices[sets.setBits(set)].data(), 8);
        const UInt8VectorType<8> compacted = __builtin_shufflevector(lanes, indices);
        memcpy(dst + (set == 0 ? 0 : sets.end(set - 1)), &compacted, 8);
    }
    return sets.end(N / 8 - 1);
#else
    const auto bits = SIMD::bitMask<N>(SIMD::nonZero(keep));
#if USE_X86_64_MULTITARGET_CODE
    /// VBMI2 compresses the whole vector in one instruction.
    if constexpr (N == 64)
    {
        compressLanes(c, bits, dst);
        return std::popcount(bits);
    }
#endif
    size_t count = 0;
#pragma clang loop unroll(full)
    for (size_t part = 0; part < N / 8; ++part)
    {
        const auto part_bits = static_cast<UInt32>((bits >> (part * 8)) & 0xFF);
        UInt8VectorType<8> lanes;
        UInt8VectorType<8> indices;
        memcpy(&lanes, src + part * 8, 8);
        memcpy(&indices, compact_indices[part_bits].data(), 8);
        const UInt8VectorType<8> compacted = __builtin_shufflevector(lanes, indices);
        memcpy(dst + count, &compacted, 8);
        count += std::popcount(part_bits);
    }
    return count;
#endif
}

/// Loads the `size`, at most `N`, characters at `src` as `c`, with whitespace after them, and whether each is in the
/// alphabet as 0xFF or 0 to `valid`. Returns whether each is that or whitespace.
template <size_t N, Variant variant, Memory memory>
ALWAYS_INLINE bool classifyBlock(const char * src, size_t size, UInt8VectorType<N> & c, UInt8VectorType<N> & valid)
{
    static constexpr NibbleTables tables = makeNibbleTables(variant);
    if constexpr (memory == Memory::Masked)
    {
        c = __builtin_masked_load(lowLanes64(size), reinterpret_cast<const UInt8 *>(src), UInt8VectorType<N>(' '));
    }
    else
    {
        SIMD::load(c, src);
        if (size < N)
        {
            UInt8VectorType<N> mask;
            lanesBelow<N>(size, mask);
            c = (c & mask) | (~mask & static_cast<unsigned char>(' '));
        }
    }
    UInt8VectorType<N> low_classes;
    UInt8VectorType<N> high_classes;
    lookup16<N>(tables.low, c & 15, low_classes);
    lookup16<N>(tables.high, c >> 4, high_classes);
    const UInt8VectorType<N> classes = low_classes & high_classes;
    SIMD::maskToLanes(SIMD::nonZero(UInt8VectorType<N>(classes & tables.alphabet_classes)), valid);
    return !SIMD::anyZero<N>(classes);
}

#if CH_SIMD_ARM
template <size_t... I>
ALWAYS_INLINE void deinterleave4(const UInt8VectorType<64> & in, UInt8VectorType<16> & a, UInt8VectorType<16> & b, UInt8VectorType<16> & c, UInt8VectorType<16> & d, std::index_sequence<I...>)
{
    a = __builtin_shufflevector(in, in, (I * 4)...);
    b = __builtin_shufflevector(in, in, (I * 4 + 1)...);
    c = __builtin_shufflevector(in, in, (I * 4 + 2)...);
    d = __builtin_shufflevector(in, in, (I * 4 + 3)...);
}

template <size_t... I>
ALWAYS_INLINE void interleave3(const UInt8VectorType<16> & a, const UInt8VectorType<16> & b, const UInt8VectorType<16> & c, UInt8VectorType<48> & out, std::index_sequence<I...>)
{
    UInt8VectorType<32> ab;
    UInt8VectorType<32> cc;
    Impl::concat<16>(a, b, ab, std::make_index_sequence<32>{});
    Impl::concat<16>(c, c, cc, std::make_index_sequence<32>{});
    out = __builtin_shufflevector(ab, cc, ((I % 3) * 16 + I / 3)...);
}

/// Decodes 64 characters into 48 bytes if all are in the alphabet, reading and writing only them. LLVM turns the
/// strided shuffles after the load and before the store into `ld4` and `st3`. Without `check` the characters are known
/// to be in the alphabet, and the store does not wait for the check.
template <Variant variant, bool check = true>
ALWAYS_INLINE bool decodeBlock64(const char * src, char * dst)
{
    UInt8VectorType<64> in;
    memcpy(&in, src, 64);
    UInt8VectorType<16> c0;
    UInt8VectorType<16> c1;
    UInt8VectorType<16> c2;
    UInt8VectorType<16> c3;
    deinterleave4(in, c0, c1, c2, c3, std::make_index_sequence<16>{});
    if constexpr (check)
    {
        UInt8VectorType<16> k0;
        UInt8VectorType<16> k1;
        UInt8VectorType<16> k2;
        UInt8VectorType<16> k3;
        alphabetClasses<16, variant>(c0, k0);
        alphabetClasses<16, variant>(c1, k1);
        alphabetClasses<16, variant>(c2, k2);
        alphabetClasses<16, variant>(c3, k3);
        if (SIMD::anyZero<16>(__builtin_elementwise_min(__builtin_elementwise_min(k0, k1), __builtin_elementwise_min(k2, k3))))
            return false;
    }
    UInt8VectorType<16> v0;
    UInt8VectorType<16> v1;
    UInt8VectorType<16> v2;
    UInt8VectorType<16> v3;
    characterValues<16, variant>(c0, v0);
    characterValues<16, variant>(c1, v1);
    characterValues<16, variant>(c2, v2);
    characterValues<16, variant>(c3, v3);
    /// The bytes with shift-inserts of the values, which are below 64.
    const auto x0 = __builtin_bit_cast(uint8x16_t, v0);
    const auto x1 = __builtin_bit_cast(uint8x16_t, v1);
    const auto x2 = __builtin_bit_cast(uint8x16_t, v2);
    const auto x3 = __builtin_bit_cast(uint8x16_t, v3);
    const auto b0 = __builtin_bit_cast(UInt8VectorType<16>, vsliq_n_u8(vshrq_n_u8(x1, 4), x0, 2));
    const auto b1 = __builtin_bit_cast(UInt8VectorType<16>, vsliq_n_u8(vshrq_n_u8(x2, 2), x1, 4));
    const auto b2 = __builtin_bit_cast(UInt8VectorType<16>, vsliq_n_u8(x3, x2, 6));
    UInt8VectorType<48> out;
    interleave3(b0, b1, b2, out, std::make_index_sequence<48>{});
    memcpy(dst, &out, 48);
    return true;
}

/// Decodes 64 values at `src` into 48 bytes.
ALWAYS_INLINE void decodeValues64(const char * src, char * dst)
{
    const uint8x16x4_t v = vld4q_u8(reinterpret_cast<const uint8_t *>(src));
    uint8x16x3_t out;
    out.val[0] = vsliq_n_u8(vshrq_n_u8(v.val[1], 4), v.val[0], 2);
    out.val[1] = vsliq_n_u8(vshrq_n_u8(v.val[2], 2), v.val[1], 4);
    out.val[2] = vsliq_n_u8(v.val[3], v.val[2], 6);
    vst3q_u8(reinterpret_cast<uint8_t *>(dst), out);
}

/// Decodes the 32 values `v` into the first 24 bytes of 28 that it writes at `dst`.
ALWAYS_INLINE void decodeValues32(const UInt8VectorType<32> & v, char * dst)
{
    static_assert(std::endian::native == std::endian::little);
    static constexpr UInt8VectorType<16> bytes = {2, 1, 0, 6, 5, 4, 10, 9, 8, 14, 13, 12, 255, 255, 255, 255};
    UInt8VectorType<32> groups;
    combineValues<32>(v, groups);
    UInt8VectorType<16> low;
    UInt8VectorType<16> high;
    Impl::half<32, 0>(groups, low, std::make_index_sequence<16>{});
    Impl::half<32, 16>(groups, high, std::make_index_sequence<16>{});
    vst1q_u8(reinterpret_cast<uint8_t *>(dst), vqtbl1q_u8(__builtin_bit_cast(uint8x16_t, low), __builtin_bit_cast(uint8x16_t, bytes)));
    vst1q_u8(reinterpret_cast<uint8_t *>(dst) + 12, vqtbl1q_u8(__builtin_bit_cast(uint8x16_t, high), __builtin_bit_cast(uint8x16_t, bytes)));
}

/// Decodes `count`, a multiple of 4, values at `src`, writing up to 28 bytes more, and reading up to 31 more.
ALWAYS_INLINE void decodeValues(const char * src, size_t count, char * dst)
{
    UInt8VectorType<32> v;
    for (; count >= 32; count -= 32, src += 32, dst += 24)
    {
        SIMD::load(v, src);
        decodeValues32(v, dst);
    }
    if (count)
    {
        SIMD::load(v, src);
        UInt8VectorType<32> mask;
        lanesBelow<32>(count, mask);
        decodeValues32(v & mask, dst);
    }
}

constexpr std::array<std::array<UInt8, 8>, 256> makeCompactIndicesHigh()
{
    auto indices = makeCompactIndices();
    for (auto & set : indices)
    {
        for (auto & index : set)
            index += 8;
    }
    return indices;
}

/// The indices of `compact_indices` in the upper half of a 16-byte vector.
constexpr auto compact_indices_high = makeCompactIndicesHigh();

/// Writes the values `v` of the lanes that `sets` has to `dst` in order. Writes up to 8 bytes more.
ALWAYS_INLINE void compactValues(const UInt8VectorType<32> & v, const LaneSets<32> & sets, char * dst)
{
    UInt8VectorType<16> halves[2];
    Impl::half<32, 0>(v, halves[0], std::make_index_sequence<16>{});
    Impl::half<32, 16>(v, halves[1], std::make_index_sequence<16>{});
#pragma clang loop unroll(full)
    for (size_t set = 0; set < 4; ++set)
    {
        uint8x8_t indices;
        memcpy(&indices, (set % 2 ? compact_indices_high : compact_indices)[sets.setBits(set)].data(), 8);
        const uint8x8_t compacted = vqtbl1_u8(__builtin_bit_cast(uint8x16_t, halves[set / 2]), indices);
        memcpy(dst + (set == 0 ? 0 : sets.end(set - 1)), &compacted, 8);
    }
}
#endif

/// Characters that must follow a block for a store of the whole vector to stay within `maxDecodedSize` of the input.
template <size_t N>
constexpr ptrdiff_t full_store_slack = (N + 2) / 3 * 4;

/// With `full_store` all `N` bytes are stored, of which the last `N / 4` are overwritten later or are spare room. Without
/// `check` the characters are known to be in the alphabet, and the store does not wait for the check.
template <size_t N, Variant variant, bool masked, bool full_store = false, bool check = true>
ALWAYS_INLINE bool decodeBlock(const char * src, char * dst)
{
    UInt8VectorType<N> in;
    SIMD::load(in, src);
    UInt8VectorType<N> out;
    const bool valid = decodeVector<N, variant>(in, out);
    if constexpr (check)
    {
        if (!valid)
            return false;
    }
    if constexpr (full_store)
        SIMD::store(dst, out);
    /// One masked store instead of the pieces `memcpy` splits a size that is not a power of two into.
    else if constexpr (masked)
        __builtin_masked_store(lowLanes64(N / 4 * 3), out, reinterpret_cast<UInt8 *>(dst));
    else
        memcpy(dst, &out, N / 4 * 3);
    return true;
}

/// Decodes `chars`, a multiple of 4 below `N`, characters, reading and writing only them.
template <size_t N, Variant variant>
ALWAYS_INLINE bool decodeBlockMasked(const char * src, size_t chars, char * dst)
{
    static_assert(N == 64);
    const UInt8VectorType<N> in = __builtin_masked_load(lowLanes64(chars), reinterpret_cast<const UInt8 *>(src), UInt8VectorType<N>('A'));
    UInt8VectorType<N> out;
    if (!decodeVector<N, variant>(in, out))
        return false;
    __builtin_masked_store(lowLanes64(chars / 4 * 3), out, reinterpret_cast<UInt8 *>(dst));
    return true;
}

/// Decodes `chars`, a multiple of 4 below `N`, characters with one load of `N` characters and one store of `N` bytes.
template <size_t N, Variant variant>
ALWAYS_INLINE bool decodeBlockPadded(const char * src, size_t chars, char * dst)
{
    UInt8VectorType<N> in;
    SIMD::load(in, src);
    UInt8VectorType<N> mask;
    lanesBelow<N>(chars, mask);
    in = (in & mask) | (~mask & static_cast<unsigned char>('A'));
    UInt8VectorType<N> out;
    if (!decodeVector<N, variant>(in, out))
        return false;
    SIMD::store(dst, out);
    return true;
}

/// Whether the input may end with a last group of `pending` characters and `padding` characters `=`.
template <Variant variant>
ALWAYS_INLINE bool validEnd(size_t pending, size_t padding)
{
    /// Bit `pending * 4 + padding`. The URL variant also accepts a final chunk of two characters with one `=`.
    constexpr UInt16 normal = (1u << 0) | (1u << 10) | (1u << 13);
    constexpr UInt16 url = normal | (1u << 8) | (1u << 9) | (1u << 12);
    return ((variant == Variant::URL ? url : normal) >> (pending * 4 + padding)) & 1;
}

template <size_t N, Variant variant, Memory memory>
ALWAYS_INLINE std::optional<size_t> decodeImpl(const char * src, size_t size, char * dst)
{
#if CH_SIMD_ARM
    /// Up to 16 characters, with up to two `=` at the end and no whitespace, in one block. On Neoverse V2 the trimming
    /// and the block loop below cost more than the decode for such rows.
    if constexpr (memory == Memory::Padded)
    {
        if (size != 0 && size <= 16)
        {
            size_t padding = 0;
            if (src[size - 1] == '=' && size >= 2)
                padding = src[size - 2] == '=' ? 2 : 1;
            const size_t chars = size - padding;
            if (decodeBlockPadded<16, variant>(src, chars, dst))
            {
                if (!validEnd<variant>(chars % 4, padding))
                    return std::nullopt;
                return chars * 3 / 4;
            }
        }
    }
#endif

    const auto & table = decodeTable<variant>();
    auto is_whitespace = [&](char c) { return table[static_cast<UInt8>(c)] == whitespace; };

    /// Trailing whitespace, then up to two `=`, which may be separated by whitespace, end the input.
    size_t end = size;
    size_t padding = 0;
    while (end > 0 && is_whitespace(src[end - 1]))
        --end;
    if (end > 0 && src[end - 1] == '=')
    {
        --end;
        padding = 1;
        while (end > 0 && is_whitespace(src[end - 1]))
            --end;
        if (end > 0 && src[end - 1] == '=')
        {
            --end;
            padding = 2;
        }
    }

    const char * in = src;
    const char * const in_end = src + end;
    char * out = dst;
    UInt32 group = 0;
    size_t pending = 0;
    /// After a block fell back to the scalar loop, the scalar loop runs at least until `scalar_until`.
    const char * scalar_until = in;
#if CH_SIMD_ARM
    /// Below this the scalar loop is faster on Neoverse V2.
    if (end < 8)
        scalar_until = in_end;
#endif

    auto push = [&](UInt8 value) ALWAYS_INLINE
    {
        group = (group << 6) | value;
        ++pending;
        if (pending == 4)
        {
            out[0] = static_cast<char>(group >> 16);
            out[1] = static_cast<char>(group >> 8);
            out[2] = static_cast<char>(group);
            out += 3;
            group = 0;
            pending = 0;
        }
    };

#if CH_SIMD_ARM
    /// For whitespace too dense for whole blocks: gathers the values of the other characters of the blocks in `buffer`
    /// and decodes them from there, while the blocks have only those and whitespace. Unlike on x86, it gathers
    /// the values, computed on the whole block, so the buffer decodes with `ld4` and `st3` alone.
    auto decode_compacted = [&]() ALWAYS_INLINE
    {
        static_assert(N == 32);
        static constexpr NibbleTables tables = makeNibbleTables(variant);
        constexpr size_t blocks = 8;
        char buffer[(blocks + 1) * N + 8];
        size_t buffered = 0;
        auto decode_block = [&](size_t block_size) ALWAYS_INLINE
        {
            /// The loop waits for the loads of the input otherwise: the stores of the compaction keep it from running ahead.
            /// The address is computed as an integer, since it can be past the input.
            __builtin_prefetch(reinterpret_cast<const char *>(reinterpret_cast<uintptr_t>(in) + 512));
            UInt8VectorType<N> c;
            SIMD::load(c, in);
            if (block_size < N)
            {
                UInt8VectorType<N> mask;
                lanesBelow<N>(block_size, mask);
                c = (c & mask) | (~mask & static_cast<unsigned char>(' '));
            }
            const UInt8VectorType<N> high = c >> 4;
            UInt8VectorType<N> low_classes;
            UInt8VectorType<N> high_classes;
            lookup16<N>(tables.low, c & 15, low_classes);
            lookup16<N>(tables.high, high, high_classes);
            const UInt8VectorType<N> classes = low_classes & high_classes;
            UInt8VectorType<N> values;
            characterValues<N, variant>(c, values);
            const UInt8 min_classes = SIMD::minLane<N>(classes);
            if (min_classes >= first_alphabet_class)
            {
                SIMD::store(buffer + buffered, values);
                buffered += N;
            }
            else
            {
                if (min_classes == 0)
                    return false;
                UInt8VectorType<N> alphabet;
                SIMD::maskToLanes(SIMD::greaterOrEqual(classes, UInt8VectorType<N>{} + first_alphabet_class), alphabet);
                const LaneSets<N> sets(alphabet);
                compactValues(values, sets, buffer + buffered);
                buffered += sets.end(N / 8 - 1);
            }
            in += block_size;
            if (buffered >= blocks * N)
            {
#pragma clang loop unroll(full)
                for (size_t i = 0; i < blocks * N / 64; ++i)
                {
                    decodeValues64(buffer + i * 64, out);
                    out += 48;
                }
                buffered -= blocks * N;
                memcpy(buffer, buffer + blocks * N, N);
            }
            return true;
        };
        while (in_end - in >= ptrdiff_t(N))
        {
            if (!decode_block(N))
                break;
        }
        if (in < in_end && in_end - in < ptrdiff_t(N))
            decode_block(in_end - in);
        const size_t chars = buffered / 4 * 4;
        decodeValues(buffer, chars, out);
        out += chars / 4 * 3;
        for (size_t i = chars; i < buffered; ++i)
            push(static_cast<UInt8>(buffer[i]));
    };

    /// Line-wrapped input, as of MIME or PEM, where the first `line` characters, from 64 and a multiple of 4, were a
    /// line: decodes the lines after it in place while each has as many characters and follows whitespace.
    auto decode_lines = [&](size_t line) ALWAYS_INLINE
    {
        const size_t blocks = line / 64;
        const size_t tail = line % 64;
        while (in != in_end && is_whitespace(*in))
        {
            const char * next = in + 1;
            while (next != in_end && is_whitespace(*next))
                ++next;
            if (in_end - next < ptrdiff_t(line))
                return;
            in = next;
            for (size_t i = 0; i < blocks; ++i)
            {
                if (!decodeBlock64<variant>(in, out))
                    return;
                in += 64;
                out += 48;
            }
            if (tail)
            {
                if (!(tail <= 16 ? decodeBlockPadded<16, variant>(in, tail, out) : decodeBlockPadded<N, variant>(in, tail, out)))
                    return;
                in += tail;
                out += tail / 4 * 3;
            }
        }
    };
#else
    /// For whitespace too dense for whole blocks: gathers the other characters of the blocks in `buffer` and decodes
    /// them from there, while the blocks have only those and whitespace. It decodes several blocks at a time, since a
    /// load right after the stores of `vpcompressb` waits for them.
    auto decode_compacted = [&]() ALWAYS_INLINE
    {
        constexpr size_t blocks = 4;
        char buffer[(blocks + 1) * N + 8];
        size_t buffered = 0;
        UInt8VectorType<N> c;
        UInt8VectorType<N> valid;
        while (in < in_end)
        {
            const size_t block_size = std::min(size_t(in_end - in), N);
            /// The loop waits for the loads of the input otherwise: the stores of the compaction keep it from running ahead.
            /// The address is computed as an integer, since it can be past the input.
            __builtin_prefetch(reinterpret_cast<const char *>(reinterpret_cast<uintptr_t>(in) + 512));
            if (!classifyBlock<N, variant, memory>(in, block_size, c, valid))
                break;
            buffered += compactLanes<N>(in, c, valid, buffer + buffered);
            in += block_size;
            if (buffered >= blocks * N)
            {
#pragma clang loop unroll(full)
                for (size_t i = 0; i < blocks; ++i)
                {
                    decodeBlock<N, variant, false, false, false>(buffer + i * N, out);
                    out += N / 4 * 3;
                }
                buffered -= blocks * N;
                memcpy(buffer, buffer + blocks * N, N);
            }
        }
        const char * pos = buffer;
        for (; buffered >= N; buffered -= N, pos += N, out += N / 4 * 3)
            decodeBlock<N, variant, false>(pos, out);
        if (const size_t chars = buffered / 4 * 4)
        {
            if constexpr (memory == Memory::Masked)
                decodeBlockMasked<N, variant>(pos, chars, out);
            else
                decodeBlockPadded<N, variant>(pos, chars, out);
            pos += chars;
            out += chars / 4 * 3;
            buffered -= chars;
        }
        for (size_t i = 0; i < buffered; ++i)
            push(table[static_cast<UInt8>(pos[i])]);
    };
#endif

    /// Decodes the characters before the first one that is not in the alphabet, of the `left` at `in`, then the blocks
    /// after it with whitespace compacted away, and lets the scalar loop continue after them.
    auto stop_at_invalid = [&](size_t left) ALWAYS_INLINE
    {
        UInt8VectorType<N> c;
        if constexpr (memory == Memory::Masked)
        {
            c = __builtin_masked_load(lowLanes64(left), reinterpret_cast<const UInt8 *>(in), UInt8VectorType<N>('A'));
        }
        else
        {
            SIMD::load(c, in);
            if (left < N)
            {
                UInt8VectorType<N> mask;
                lanesBelow<N>(left, mask);
                c = (c & mask) | (~mask & static_cast<unsigned char>('A'));
            }
        }
        const size_t first_invalid = firstInvalidLane<N, variant>(c);
        const size_t chars = first_invalid / 4 * 4;
        if (chars)
        {
            if constexpr (memory == Memory::Masked)
                decodeBlockMasked<N, variant>(in, chars, out);
            else
                decodeBlockPadded<N, variant>(in, chars, out);
            in += chars;
            out += chars / 4 * 3;
        }
#if CH_SIMD_ARM
        if constexpr (memory == Memory::Padded)
        {
            /// Whitespace first after the decoded blocks from the start, as at the end of the first line. Measured
            /// on Neoverse V2, where it is faster than `decode_compacted` on such input.
            const size_t line = in - src;
            if (chars == first_invalid && line >= 64 && line % 64 <= N)
                decode_lines(line);
        }
#endif
        if constexpr (memory != Memory::Exact)
            decode_compacted();
        scalar_until = in + std::min(in_end - in, ptrdiff_t(N));
    };

    while (true)
    {
        if (pending == 0 && in >= scalar_until && memory != Memory::Exact)
        {
            constexpr bool masked = memory == Memory::Masked;
#if CH_SIMD_ARM
            /// 64 characters at a time with the interleaving load and store, before the blocks of `N`.
            while (in_end - in >= 64 && decodeBlock64<variant>(in, out))
            {
                in += 64;
                out += 48;
            }
#endif
            if constexpr (masked)
            {
                while (in_end - in >= ptrdiff_t(N) + full_store_slack<N> && decodeBlock<N, variant, true, true>(in, out))
                {
                    in += N;
                    out += N / 4 * 3;
                }
            }
            while (in_end - in >= ptrdiff_t(N) && decodeBlock<N, variant, masked, !masked>(in, out))
            {
                in += N;
                out += N / 4 * 3;
            }
            const size_t left = size_t(in_end - in);
            if (left >= N)
            {
                stop_at_invalid(left);
            }
#if CH_SIMD_ARM
            else if constexpr (!masked && N > 16)
            {
                /// The rest, with its last partial group, in one block: without masked loads the generic code below
                /// decodes only whole groups and leaves the last one to the scalar loop.
                if (left && (left <= 16 ? decodeBlockPadded<16, variant>(in, left, out) : decodeBlockPadded<N, variant>(in, left, out)))
                {
                    if (!validEnd<variant>(left % 4, padding))
                        return std::nullopt;
                    return out - dst + left * 3 / 4;
                }
                if (left >= 4)
                    stop_at_invalid(left);
                else
                    scalar_until = in_end;
            }
#endif
            else
            {
                const size_t chars = left / 4 * 4;
                bool decoded = chars != 0;
                if constexpr (masked)
                    decoded = decoded && decodeBlockMasked<N, variant>(in, chars, out);
                else
                    decoded = decoded && decodeBlockPadded<N, variant>(in, chars, out);
                if (decoded)
                {
                    in += chars;
                    out += chars / 4 * 3;
                    scalar_until = in_end;
                }
                else if (chars)
                {
                    stop_at_invalid(left);
                }
                else
                {
                    scalar_until = in_end;
                }
            }
        }
        else if (pending == 0 && in >= scalar_until)
        {
#if CH_SIMD_ARM
            /// 64 characters at a time with the interleaving load and store, before the blocks of `N`.
            while (in_end - in >= 64 && decodeBlock64<variant>(in, out))
            {
                in += 64;
                out += 48;
            }
#endif
            while (in_end - in >= ptrdiff_t(N) + full_store_slack<N> && decodeBlock<N, variant, false, true>(in, out))
            {
                in += N;
                out += N / 4 * 3;
            }
            while (in_end - in >= ptrdiff_t(N) && decodeBlock<N, variant, false>(in, out))
            {
                in += N;
                out += N / 4 * 3;
            }
            if constexpr (N > 16)
            {
                while (in_end - in >= 16 && decodeBlock<16, variant, false>(in, out))
                {
                    in += 16;
                    out += 12;
                }
            }
            scalar_until = in + std::min(in_end - in, ptrdiff_t(N));
        }

        if (in == in_end)
            break;

        const UInt8 value = table[static_cast<UInt8>(*in)];
        ++in;
        if (value < 64)
        {
            push(value);
        }
        else if (value != whitespace)
        {
            return std::nullopt;
        }
        else
        {
            /// So that a line break does not end the scalar loop on its second character.
            while (in != in_end && is_whitespace(*in))
                ++in;
        }
    }

    if (pending == 1)
        return std::nullopt;
    if (padding)
    {
        const bool complete = pending >= 2 && pending + padding == 4;
        /// The URL variant also accepts a final chunk of two characters with one `=`.
        const bool underpadded = variant == Variant::URL && pending == 2 && padding == 1;
        if (!complete && !underpadded)
            return std::nullopt;
    }
    else if (variant == Variant::Normal && pending != 0)
    {
        return std::nullopt;
    }

    if (pending)
    {
        group <<= 6 * (4 - pending);
        *out = static_cast<char>(group >> 16);
        ++out;
        if (pending == 3)
        {
            *out = static_cast<char>(group >> 8);
            ++out;
        }
    }
    return out - dst;
}

/// The rows of a `String` column, or of a `FixedString(n)` column if `offsets` is null.
struct Rows
{
    const char * chars;
    const UInt64 * offsets;
    size_t n;

    template <bool fixed>
    [[nodiscard]] ALWAYS_INLINE std::pair<size_t, size_t> row(size_t i) const
    {
        if constexpr (fixed)
            return {i * n, n};
        else
        {
            /// `offsets[-1]` is the 0 before the first row.
            const UInt64 begin = offsets[static_cast<ptrdiff_t>(i) - 1];
            return {begin, offsets[i] - begin};
        }
    }
};

template <size_t N, Variant variant, bool fixed>
ALWAYS_INLINE void encodeRowsImpl(const Rows & rows, size_t count, char * dst, UInt64 * dst_offsets)
{
    UInt64 out = 0;
    for (size_t i = 0; i < count; ++i)
    {
        const auto [begin, size] = rows.row<fixed>(i);
        /// The output is often not in the cache, and its stores would fill the store buffer while they wait for it.
        /// A few rows ahead. The address is computed as an integer, since it can be past the output.
        __builtin_prefetch(reinterpret_cast<const char *>(reinterpret_cast<uintptr_t>(dst + out) + 512), 1);
        out += encodeImpl<N, variant, Memory::Padded>(rows.chars + begin, size, dst + out);
        dst_offsets[i] = out;
    }
}

template <size_t N, Variant variant, bool fixed>
ALWAYS_INLINE size_t decodeRowsImpl(const Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, bool empty_on_invalid)
{
    UInt64 out = 0;
#if CH_SIMD_ARM
    /// Copies, which the stores to the output do not make the loop load again, and the end of the previous row.
    /// Measured on Neoverse V2.
    const char * const chars = rows.chars;
    const UInt64 * const offsets = rows.offsets;
    const size_t n = rows.n;
    UInt64 begin = 0;
    if constexpr (!fixed)
        begin = offsets[-1];
    for (size_t i = 0; i < count; ++i)
    {
        UInt64 row_end = 0;
        if constexpr (fixed)
            row_end = begin + n;
        else
            row_end = offsets[i];
        const auto decoded = decodeImpl<N, variant, Memory::Padded>(chars + begin, row_end - begin, dst + out);
        begin = row_end;
        if (decoded)
            out += *decoded;
        else if (!empty_on_invalid)
            return i;
        dst_offsets[i] = out;
    }
#else
    for (size_t i = 0; i < count; ++i)
    {
        const auto [begin, size] = rows.row<fixed>(i);
        const auto decoded = decodeImpl<N, variant, Memory::Padded>(rows.chars + begin, size, dst + out);
        if (decoded)
            out += *decoded;
        else if (!empty_on_invalid)
            return i;
        dst_offsets[i] = out;
    }
#endif
    return count;
}

template <size_t N>
ALWAYS_INLINE void encodeRowsDispatch(const Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, Variant variant)
{
    const bool fixed = rows.offsets == nullptr;
    if (variant == Variant::URL)
        fixed ? encodeRowsImpl<N, Variant::URL, true>(rows, count, dst, dst_offsets) : encodeRowsImpl<N, Variant::URL, false>(rows, count, dst, dst_offsets);
    else
        fixed ? encodeRowsImpl<N, Variant::Normal, true>(rows, count, dst, dst_offsets) : encodeRowsImpl<N, Variant::Normal, false>(rows, count, dst, dst_offsets);
}

template <size_t N>
ALWAYS_INLINE size_t decodeRowsDispatch(const Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, Variant variant, bool empty_on_invalid)
{
    const bool fixed = rows.offsets == nullptr;
    if (variant == Variant::URL)
        return fixed ? decodeRowsImpl<N, Variant::URL, true>(rows, count, dst, dst_offsets, empty_on_invalid)
                     : decodeRowsImpl<N, Variant::URL, false>(rows, count, dst, dst_offsets, empty_on_invalid);
    return fixed ? decodeRowsImpl<N, Variant::Normal, true>(rows, count, dst, dst_offsets, empty_on_invalid)
                 : decodeRowsImpl<N, Variant::Normal, false>(rows, count, dst, dst_offsets, empty_on_invalid);
}

}

}

namespace DB
{

#if USE_X86_64_MULTITARGET_CODE
/// Ice Lake rather than x86-64-v4: the code relies on VBMI (`vpermb` for 64-byte table lookups), VBMI2 (`vpcompressb`
/// to drop whitespace) and GFNI (`vgf2p8affineqb` for byte shifts). AVX-512 CPUs without them use the AVX2 code.
DECLARE_X86_ICELAKE_SPECIFIC_CODE(
    inline size_t encodeNormal(const char * src, size_t size, char * dst) { return Base64::encodeImpl<64, Base64::Variant::Normal, Base64::Memory::Masked>(src, size, dst); }
    inline size_t encodeURL(const char * src, size_t size, char * dst) { return Base64::encodeImpl<64, Base64::Variant::URL, Base64::Memory::Masked>(src, size, dst); }
    inline std::optional<size_t> decodeNormal(const char * src, size_t size, char * dst) { return Base64::decodeImpl<64, Base64::Variant::Normal, Base64::Memory::Masked>(src, size, dst); }
    inline std::optional<size_t> decodeURL(const char * src, size_t size, char * dst) { return Base64::decodeImpl<64, Base64::Variant::URL, Base64::Memory::Masked>(src, size, dst); }
    inline void encodeRows(const Base64::Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, Base64::Variant variant)
    {
        Base64::encodeRowsDispatch<64>(rows, count, dst, dst_offsets, variant);
    }
    inline size_t decodeRows(const Base64::Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, Base64::Variant variant, bool empty_on_invalid)
    {
        return Base64::decodeRowsDispatch<64>(rows, count, dst, dst_offsets, variant, empty_on_invalid);
    }
)
#endif

DECLARE_DEFAULT_CODE(
    inline size_t encodeNormal(const char * src, size_t size, char * dst) { return Base64::encodeImpl<ByteVectors::default_vector_bytes, Base64::Variant::Normal, Base64::Memory::Exact>(src, size, dst); }
    inline size_t encodeURL(const char * src, size_t size, char * dst) { return Base64::encodeImpl<ByteVectors::default_vector_bytes, Base64::Variant::URL, Base64::Memory::Exact>(src, size, dst); }
    inline std::optional<size_t> decodeNormal(const char * src, size_t size, char * dst) { return Base64::decodeImpl<ByteVectors::default_vector_bytes, Base64::Variant::Normal, Base64::Memory::Exact>(src, size, dst); }
    inline std::optional<size_t> decodeURL(const char * src, size_t size, char * dst) { return Base64::decodeImpl<ByteVectors::default_vector_bytes, Base64::Variant::URL, Base64::Memory::Exact>(src, size, dst); }
    inline void encodeRows(const Base64::Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, Base64::Variant variant)
    {
        Base64::encodeRowsDispatch<ByteVectors::default_vector_bytes>(rows, count, dst, dst_offsets, variant);
    }
    inline size_t decodeRows(const Base64::Rows & rows, size_t count, char * dst, UInt64 * dst_offsets, Base64::Variant variant, bool empty_on_invalid)
    {
        return Base64::decodeRowsDispatch<ByteVectors::default_vector_bytes>(rows, count, dst, dst_offsets, variant, empty_on_invalid);
    }
)

}

namespace DB::Base64
{

size_t encode(const char * src, size_t size, char * dst, Variant variant)
{
    const bool url = variant == Variant::URL;
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return url ? TargetSpecific::x86_64_icelake::encodeURL(src, size, dst) : TargetSpecific::x86_64_icelake::encodeNormal(src, size, dst);
#endif
    return url ? TargetSpecific::Default::encodeURL(src, size, dst) : TargetSpecific::Default::encodeNormal(src, size, dst);
}

std::optional<size_t> decode(const char * src, size_t size, char * dst, Variant variant)
{
    const bool url = variant == Variant::URL;
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return url ? TargetSpecific::x86_64_icelake::decodeURL(src, size, dst) : TargetSpecific::x86_64_icelake::decodeNormal(src, size, dst);
#endif
    return url ? TargetSpecific::Default::decodeURL(src, size, dst) : TargetSpecific::Default::decodeNormal(src, size, dst);
}

void encodeRows(const char * chars, const UInt64 * offsets, size_t n, size_t count, char * dst, UInt64 * dst_offsets, Variant variant)
{
    const Rows rows{chars, offsets, n};
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::encodeRows(rows, count, dst, dst_offsets, variant);
#endif
    TargetSpecific::Default::encodeRows(rows, count, dst, dst_offsets, variant);
}

size_t decodeRows(const char * chars, const UInt64 * offsets, size_t n, size_t count, char * dst, UInt64 * dst_offsets, Variant variant, bool empty_on_invalid)
{
    const Rows rows{chars, offsets, n};
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_icelake))
        return TargetSpecific::x86_64_icelake::decodeRows(rows, count, dst, dst_offsets, variant, empty_on_invalid);
#endif
    return TargetSpecific::Default::decodeRows(rows, count, dst, dst_offsets, variant, empty_on_invalid);
}

}
