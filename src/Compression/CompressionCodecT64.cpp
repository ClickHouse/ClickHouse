#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>
#include <Compression/CompressionCodecT64Transpose.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <base/unaligned.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/TargetSpecific.h>

#if defined(__BMI2__) || defined(__PCLMUL__)
#include <immintrin.h>
#endif
#ifdef __ARM_FEATURE_SVE2
#include <arm_sve.h>
#endif

namespace
{

/// These are bit_compress()/bit_expand() implementations from
/// https://github.com/eisenwave/cxx26-bit-permutations/blob/master/bit_permutations.hpp
/// They could be removed if bit-permutations bacome a standard.

/// Only the portable fallbacks below need these helpers, and `-Wunused-function` is an error.
#if !defined(__BMI2__) && !defined(__ARM_FEATURE_SVE2)

[[nodiscard]] constexpr int log2Floor(unsigned x) noexcept
{
    return std::numeric_limits<unsigned>::digits - std::countl_zero(x) - 1;
}

/// Each bit in `x` is converted to the parity a bit and all bits to its right.
[[nodiscard]] constexpr UInt64 bitwiseInclusiveRightParity64(UInt64 x) noexcept
{
#ifdef __PCLMUL__
    const __m128i x_128 = _mm_set_epi64x(0, x);
    const __m128i neg1_128 = _mm_set_epi64x(0, -1);
    const __m128i result_128 = _mm_clmulepi64_si128(x_128, neg1_128, 0);
    return static_cast<UInt64>(_mm_extract_epi64(result_128, 0));
#else
    constexpr int N = std::numeric_limits<UInt64>::digits;
    for (int i = 1; i < N; i <<= 1)
        x ^= x << i;
    return x;
#endif
}

#endif

[[nodiscard]] constexpr UInt64 bitCompress64(UInt64 x, UInt64 m) noexcept
{
#if defined(__BMI2__)
    return _pext_u64(x, m);
#elif defined(__ARM_FEATURE_SVE2)
    auto sv_result = svbext_u64(svdup_u64(x), svdup_u64(m));
    return static_cast<UInt64>(svorv_u64(svptrue_b64(), sv_result));
#else
    constexpr int N = std::numeric_limits<UInt64>::digits;

    x &= m;
    UInt64 mk = ~m << 1;

    for (int i = 1; i < N; i <<= 1)
    {
        const UInt64 mk_parity = bitwiseInclusiveRightParity64(mk);

        const UInt64 move = mk_parity & m;
        m = (m ^ move) | (move >> i);

        const UInt64 t = x & move;
        x = (x ^ t) | (t >> i);

        mk &= ~mk_parity;
    }
    return x;
#endif
}

[[nodiscard]] constexpr UInt64 bitExpand64(UInt64 x, UInt64 m) noexcept
{
#if defined(__BMI2__)
    return _pdep_u64(x, m);
#elif defined(__ARM_FEATURE_SVE2)
    auto sv_result = svbdep_u64(svdup_u64(x), svdup_u64(m));
    return static_cast<UInt64>(svorv_u64(svptrue_b64(), sv_result));
#else
    constexpr int N = std::numeric_limits<UInt64>::digits;
    constexpr int log_N = log2Floor(std::bit_ceil<unsigned>(N));

    const UInt64 initial_m = m;

    UInt64 array[log_N];
    UInt64 mk = ~m << 1;

    for (int i = 0; i < log_N; ++i)
    {
        const UInt64 mk_parity = bitwiseInclusiveRightParity64(mk);
        const UInt64 move = mk_parity & m;
        m = (m ^ move) | (move >> (1 << i));
        array[i] = move;
        mk &= ~mk_parity;
    }

    for (int i = log_N - 1; i >= 0; --i)
    {
        const UInt64 move = array[i];
        const UInt64 t = x << (1 << i);
        x = (x & ~move) | (t & move);
    }

    return x & initial_m;
#endif
}

}

namespace DB
{

/// Get 64 integer values, makes 64x64 bit matrix, transpose it and crop unused bits (most significant zeroes).
/// In example, if we have UInt8 with only 0 and 1 inside 64xUInt8 would be compressed into 1xUInt64.
/// It detects unused bits by calculating min and max values of data part, saving them in header in compression phase.
/// There's a special case with signed integers parts with crossing zero data. Here it stores one more bit to detect sign of value.
class CompressionCodecT64 : public ICompressionCodec
{
public:
    /// On-disk layout per codec invocation:
    ///
    ///   [ cookie            |  COOKIE_SIZE             ]  type id (low 6 bits) | mask variant (bit 6) | bit variant (bit 7)
    ///   [ unaligned prefix  |  input_size % sizeof(T)  ]  leftover bytes that don't fill a full T element, copied verbatim (bytes_to_skip)
    ///   [ header            |  header_size             ]  one (min, max) pair covering the entire matrix portion, or, for the mask
    ///                                                     variants, the (positive_mask, negative_mask, positive, negative) quadruple
    ///   [ matrix block 0    |  8·n_bits                ]  n_bits transposed bit-planes for MATRIX_SIZE elements
    ///   [ matrix block 1    |  ditto                   ]
    ///   ...
    ///   [ matrix block k-1  |  ditto                   ]  last block zero-pads if fewer than MATRIX_SIZE real elements
    ///
    /// n_bits = number of low bits stored per value after dropping high bits common to all values.
    /// Edge cases:
    ///   - n_bits = 0 (constant column): header present, no matrix blocks.
    ///   - input_size < sizeof(T): no header, no matrix blocks; output is just cookie + prefix.
    /// header_size is HEADER_SIZE for the min/max variants and 4 * sizeof(T) for the mask variants.
    /// MAX_COMPRESSED_BLOCK_SIZE bounds the payload of one matrix block (when n_bits = 64).
    static constexpr UInt32 COOKIE_SIZE = 1;
    static constexpr UInt32 MATRIX_SIZE = 64;
    static constexpr UInt32 HEADER_SIZE = 2 * sizeof(UInt64);
    static constexpr UInt32 MAX_COMPRESSED_BLOCK_SIZE = sizeof(UInt64) * MATRIX_SIZE;

    /// There're 4 compression variants:
    /// Byte - transpose bit matrix by bytes (only the last not full byte is transposed by bits). It's default.
    /// Bit - full bit-transpose of the bit matrix. It uses more resources and leads to better compression with ZSTD (but worse with LZ4).
    /// Mask variants use PEXT/PDEP x86 instruction masking logic instead of min-max over int prefixes
    enum class Variant : uint8_t
    {
        Byte = 0,
        Bit = 1,
        ByteMask = 2,   // it must be 0b10
        BitMask = 3,    // it must be 0b11
    };

    static constexpr bool isMaskVariant(Variant variant) { return variant == Variant::ByteMask || variant == Variant::BitMask; }

    /// The mask variants are experimental. Their cookie is not a valid cookie of the min/max variants (the type id has
    /// bit 6 set), so a server that does not know them refuses to read such data instead of misinterpreting it.
    static constexpr std::string_view MASK_VARIANTS_GATE_SETTING_NAME = "enable_t64_codec_mask_variants";

    /// The largest header of the mask variants: four values of an 8-byte type.
    static constexpr UInt32 MAX_MASK_HEADER_SIZE = 4 * sizeof(UInt64);

    /// The compressed size is at most the uncompressed size, plus the cookie and the header, plus the padding of the last
    /// matrix block, which stores a multiple of 8 bytes per bit-plane however few values it has.
    static constexpr UInt32 maxCompressedDataSize(UInt32 uncompressed_size, bool with_mask)
    {
        return uncompressed_size + MAX_COMPRESSED_BLOCK_SIZE + COOKIE_SIZE + (with_mask ? MAX_MASK_HEADER_SIZE : HEADER_SIZE);
    }

    // type_idx_ is required for compression, but not for decompression.
    CompressionCodecT64(std::optional<TypeIndex> type_idx_, Variant variant_);

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;
    void updateHash(SipHash & hash) const override;
    std::optional<UInt32> tryGetCompressedSize(const char * source, UInt32 source_size) const override;

protected:
    UInt32 doCompressData(const char * src, UInt32 src_size, char * dst) const override;
    UInt32 doDecompressData(const char * src, UInt32 src_size, char * dst, UInt32 uncompressed_size) const override;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override
    {
        return maxCompressedDataSize(uncompressed_size, isMaskVariant(variant));
    }

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return false; }
    [[nodiscard]] std::string_view getVariantGateSettingName() const override
    {
        return isMaskVariant(variant) ? MASK_VARIANTS_GATE_SETTING_NAME : std::string_view{};
    }
    [[nodiscard]] String getDescription() const override
    {
        return "Preprocessor. Crops unused high bits; puts them into a 64x64 bit matrix; optimized for 64-bit data types.";
    }

private:
    std::optional<TypeIndex> type_idx;
    Variant variant;
};


namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

namespace
{

/// Fixed TypeIds that numbers would not be changed between versions.
enum class MagicNumber : uint8_t
{
    UInt8       = 1,
    UInt16      = 2,
    UInt32      = 3,
    UInt64      = 4,
    Int8        = 6,
    Int16       = 7,
    Int32       = 8,
    Int64       = 9,
    Date        = 13,
    DateTime    = 14,
    DateTime64  = 15,
    Enum8       = 17,
    Enum16      = 18,
    Decimal32   = 19,
    Decimal64   = 20,
    IPv4        = 21,
    Date32      = 22,
    Time        = 23,
    Time64      = 24,
};

MagicNumber serializeTypeId(std::optional<TypeIndex> type_id)
{
    if (!type_id)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "T64 codec doesn't support compression without information about column type");

    switch (*type_id)
    {
        case TypeIndex::UInt8:      return MagicNumber::UInt8;
        case TypeIndex::UInt16:     return MagicNumber::UInt16;
        case TypeIndex::UInt32:     return MagicNumber::UInt32;
        case TypeIndex::UInt64:     return MagicNumber::UInt64;
        case TypeIndex::Int8:       return MagicNumber::Int8;
        case TypeIndex::Int16:      return MagicNumber::Int16;
        case TypeIndex::Int32:      return MagicNumber::Int32;
        case TypeIndex::Int64:      return MagicNumber::Int64;
        case TypeIndex::Date:       return MagicNumber::Date;
        case TypeIndex::Date32:     return MagicNumber::Date32;
        case TypeIndex::Time:       return MagicNumber::Time;
        case TypeIndex::Time64:     return MagicNumber::Time64;
        case TypeIndex::DateTime:   return MagicNumber::DateTime;
        case TypeIndex::DateTime64: return MagicNumber::DateTime64;
        case TypeIndex::Enum8:      return MagicNumber::Enum8;
        case TypeIndex::Enum16:     return MagicNumber::Enum16;
        case TypeIndex::Decimal32:  return MagicNumber::Decimal32;
        case TypeIndex::Decimal64:  return MagicNumber::Decimal64;
        case TypeIndex::IPv4:       return MagicNumber::IPv4;
        default:
            break;
    }

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Type is not supported by T64 codec: {}", static_cast<UInt32>(*type_id));
}

TypeIndex deserializeTypeId(uint8_t serialized_type_id)
{
    MagicNumber magic = static_cast<MagicNumber>(serialized_type_id);
    switch (magic)
    {
        case MagicNumber::UInt8:        return TypeIndex::UInt8;
        case MagicNumber::UInt16:       return TypeIndex::UInt16;
        case MagicNumber::UInt32:       return TypeIndex::UInt32;
        case MagicNumber::UInt64:       return TypeIndex::UInt64;
        case MagicNumber::Int8:         return TypeIndex::Int8;
        case MagicNumber::Int16:        return TypeIndex::Int16;
        case MagicNumber::Int32:        return TypeIndex::Int32;
        case MagicNumber::Int64:        return TypeIndex::Int64;
        case MagicNumber::Date:         return TypeIndex::Date;
        case MagicNumber::Date32:       return TypeIndex::Date32;
        case MagicNumber::DateTime:     return TypeIndex::DateTime;
        case MagicNumber::DateTime64:   return TypeIndex::DateTime64;
        case MagicNumber::Time:         return TypeIndex::Time;
        case MagicNumber::Time64:       return TypeIndex::Time64;
        case MagicNumber::Enum8:        return TypeIndex::Enum8;
        case MagicNumber::Enum16:       return TypeIndex::Enum16;
        case MagicNumber::Decimal32:    return TypeIndex::Decimal32;
        case MagicNumber::Decimal64:    return TypeIndex::Decimal64;
        case MagicNumber::IPv4:         return TypeIndex::IPv4;
    }

    throw Exception(ErrorCodes::INCORRECT_DATA, "Bad magic number in T64 codec: {}", static_cast<UInt32>(serialized_type_id));
}


UInt8 codecId()
{
    return static_cast<UInt8>(CompressionMethodByte::T64);
}

TypeIndex baseType(TypeIndex type_idx)
{
    switch (type_idx)
    {
        case TypeIndex::Int8:
            return TypeIndex::Int8;
        case TypeIndex::Int16:
            return TypeIndex::Int16;
        case TypeIndex::Int32:
        case TypeIndex::Time:
        case TypeIndex::Decimal32:
        case TypeIndex::Date32:
            return TypeIndex::Int32;
        case TypeIndex::Int64:
        case TypeIndex::Decimal64:
        case TypeIndex::Time64:
        case TypeIndex::DateTime64:
            return TypeIndex::Int64;
        case TypeIndex::UInt8:
        case TypeIndex::Enum8:
            return TypeIndex::UInt8;
        case TypeIndex::UInt16:
        case TypeIndex::Enum16:
        case TypeIndex::Date:
            return TypeIndex::UInt16;
        case TypeIndex::UInt32:
        case TypeIndex::DateTime:
        case TypeIndex::IPv4:
            return TypeIndex::UInt32;
        case TypeIndex::UInt64:
            return TypeIndex::UInt64;
        default:
            break;
    }

    return TypeIndex::Nothing;
}

template <typename T>
void load(const char * src, T * buf, UInt32 tail = 64)
{
    if constexpr (std::endian::native == std::endian::little)
    {
        memcpy(buf, src, tail * sizeof(T));
    }
    else
    {
        /// Since the algorithm uses little-endian integers, data is loaded
        /// as little-endian types on big-endian machine (s390x, etc).
        for (UInt32 i = 0; i < tail; ++i)
        {
            buf[i] = unalignedLoadLittleEndian<T>(src + i * sizeof(T));
        }
    }
}

template <typename T>
void store(const T * buf, char * dst, UInt32 tail = 64)
{
    if constexpr (std::endian::native == std::endian::little)
    {
        memcpy(dst, buf, tail * sizeof(T));
    }
    else
    {
        /// The counterpart of `load`: the data is stored as little-endian integers.
        for (UInt32 i = 0; i < tail; ++i)
        {
            unalignedStoreLittleEndian<T>(dst + i * sizeof(T), buf[i]);
        }
    }
}

MULTITARGET_FUNCTION_X86_V4(
MULTITARGET_FUNCTION_HEADER(
template <typename T, bool full>
void), transposeImpl, MULTITARGET_FUNCTION_BODY((const T * src, char * dst, UInt32 num_bits, UInt32 tail) /// NOLINT
{
    UInt32 full_bytes = num_bits / 8;
    UInt32 part_bits = num_bits % 8;

    UInt64 matrix[64] = {};
    T64Transpose::active::transposeMatrixBytes(src, matrix, tail);

    if constexpr (full)
    {
        UInt64 * matrix_line = matrix;
        for (UInt32 byte = 0; byte < full_bytes; ++byte, matrix_line += 8)
            T64Transpose::active::transpose64x8(matrix_line);
    }

    UInt32 full_size = sizeof(UInt64) * (num_bits - part_bits);
    memcpy(dst, matrix, full_size);
    dst += full_size;

    /// transpose only partially filled last byte
    if (part_bits)
    {
        UInt64 * matrix_line = &matrix[full_bytes * 8];
        T64Transpose::active::transpose64x8(matrix_line);
        memcpy(dst, matrix_line, part_bits * sizeof(UInt64));
    }
})
)

/// UIntX[64] -> UInt64[N] transposed matrix, N <= X
template <typename T, bool full = false>
ALWAYS_INLINE void transpose(const T * src, char * dst, UInt32 num_bits, UInt32 tail = 64)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
    {
        transposeImpl_x86_64_v4<T, full>(src, dst, num_bits, tail);
        return;
    }
#endif
    {
        transposeImpl<T, full>(src, dst, num_bits, tail);
    }
}

/// one_bit_expansion[b][j] = bit j of byte b.
/// With one stored bit, eight consecutive values share a byte. The row unpacks it with one 8-byte load instead of eight shifts.
constexpr auto one_bit_expansion = []
{
    std::array<std::array<UInt8, 8>, 256> table{};
    for (size_t value = 0; value < table.size(); ++value)
        for (size_t bit = 0; bit < 8; ++bit)
            table[value][bit] = (value >> bit) & 1;
    return table;
}();

/// `num_bits == 1` (flags, booleans) is common. With one stored bit, there are no planes to transpose, so the transpose is skipped.
/// Tightly vectorised. Better not to touch this function unless you really know what you are doing.
template <typename T>
NO_INLINE void decompressOneBit(const char * src, char * dst, UInt32 num_elements, T common_negative, T common_positive, T sign_bit)
{
    const UInt32 full_bytes = num_elements / 8;
    /// The loop within is vectorised. Vectorising this outer loop gave `Int8`, `Int16` and `Int32` a second copy that spilled registers.
#pragma clang loop vectorize(disable)
    for (UInt32 i = 0; i < full_bytes; ++i)
    {
        UInt32 byte_index = i;
        if constexpr (std::endian::native == std::endian::big)
            byte_index ^= 7;
        const auto & values = one_bit_expansion[static_cast<UInt8>(src[byte_index])];
        for (UInt32 bit = 0; bit < 8; ++bit)
        {
            T value = T64Transpose::restoreCommonBits(static_cast<T>(values[bit]), common_negative, common_positive, sign_bit);
            unalignedStore<T>(dst + bit * sizeof(T), value);
        }
        dst += 8 * sizeof(T);
    }

    const UInt32 tail = num_elements % 8;
    if (tail)
    {
        UInt32 byte_index = full_bytes;
        if constexpr (std::endian::native == std::endian::big)
            byte_index ^= 7;
        const auto & values = one_bit_expansion[static_cast<UInt8>(src[byte_index])];
        for (UInt32 bit = 0; bit < tail; ++bit)
        {
            T value = T64Transpose::restoreCommonBits(static_cast<T>(values[bit]), common_negative, common_positive, sign_bit);
            unalignedStore<T>(dst + bit * sizeof(T), value);
        }
    }
}

using MatrixLine [[gnu::vector_size(64)]] = UInt64;

ALWAYS_INLINE void loadPartialLine(MatrixLine & line, const char * src, UInt32 part)
{
    switch (part)
    {
        case 7: line[6] = unalignedLoad<UInt64>(src + 48); [[fallthrough]];
        case 6: line[5] = unalignedLoad<UInt64>(src + 40); [[fallthrough]];
        case 5: line[4] = unalignedLoad<UInt64>(src + 32); [[fallthrough]];
        case 4: line[3] = unalignedLoad<UInt64>(src + 24); [[fallthrough]];
        case 3: line[2] = unalignedLoad<UInt64>(src + 16); [[fallthrough]];
        case 2: line[1] = unalignedLoad<UInt64>(src + 8); [[fallthrough]];
        case 1: line[0] = unalignedLoad<UInt64>(src); [[fallthrough]];
        default: break;
    }
}

template <size_t N>
ALWAYS_INLINE void loadPlanes(UInt64 (&matrix)[N], const char * src, UInt32 num_bits)
{
    static_assert(N % 8 == 0);
    if constexpr (N == 8)
    {
        if (num_bits == N)
        {
            memcpy(matrix, src, sizeof(matrix));
            return;
        }
        for (UInt32 i = 0; i < N; ++i)
            matrix[i] = i < num_bits ? unalignedLoad<UInt64>(src + i * sizeof(UInt64)) : 0;
    }
    else
    {
        const UInt32 full_lines = num_bits / 8;
#pragma clang loop unroll(full)
        for (UInt32 line_index = 0; line_index < N / 8; ++line_index)
        {
            MatrixLine line = {};
            if (line_index < full_lines)
                memcpy(&line, src + sizeof(MatrixLine) * line_index, sizeof(line));
            else if (line_index == full_lines)
                loadPartialLine(line, src + sizeof(MatrixLine) * line_index, num_bits % 8);
            memcpy(&matrix[8 * line_index], &line, sizeof(line));
        }
    }
}

MULTITARGET_FUNCTION_X86_V4(
MULTITARGET_FUNCTION_HEADER(
template <typename T, bool full>
void), reverseTransposeImpl, MULTITARGET_FUNCTION_BODY((
    const char * src, char * dst, UInt32 num_bits, T common_negative, T common_positive, T sign_bit, UInt32 tail) /// NOLINT
{
    UInt32 part_bits = num_bits % 8;

    /// Small ranges often need at most eight stored bits.
    /// A 64-byte matrix avoids clearing unused planes and reconstructing zero high bytes.
    if (num_bits <= 8)
    {
        alignas(64) UInt64 matrix[8];
        loadPlanes(matrix, src, num_bits);

        /// Always the plane loop. The shuffle measured slower here even at six to eight planes.
        if (full || part_bits)
            T64Transpose::reverseTransposePlanes(matrix, num_bits);

        const auto * values = reinterpret_cast<const unsigned char *>(matrix);
        for (UInt32 col = 0; col < tail; ++col)
        {
            T value = static_cast<T>(values[col]);
            value = T64Transpose::restoreCommonBits(value, common_negative, common_positive, sign_bit);
            unalignedStore<T>(dst + col * sizeof(T), value);
        }
        return;
    }

    /// Aligned to its size, so that the matrix never straddles a page boundary. Otherwise, depending on the stack layout,
    /// the vector stores filling it may split across two pages on every call, which is very slow.
    alignas(sizeof(UInt64) * 64) UInt64 matrix[64];
    loadPlanes(matrix, src, num_bits);

    UInt32 full_bytes = num_bits / 8;

    if constexpr (full)
    {
        UInt64 * matrix_line = matrix;
        for (UInt32 byte = 0; byte < full_bytes; ++byte, matrix_line += 8)
            T64Transpose::active::reverseTranspose64x8(matrix_line);
    }

    if (part_bits)
    {
        UInt64 * matrix_line = &matrix[full_bytes * 8];
        /// The shuffle wins from four planes in the bit variant (`full`) and loses at every count in the byte variant.
        if (full && part_bits >= 4)
            T64Transpose::active::reverseTranspose64x8(matrix_line);
        else
            T64Transpose::reverseTransposePlanes(matrix_line, part_bits);
    }

    T64Transpose::active::reverseTransposeMatrixBytes(matrix, dst, tail, common_negative, common_positive, sign_bit);
})
)

/// UInt64[N] transposed matrix -> T[tail], upper bits restored
template <typename T, bool full = false>
ALWAYS_INLINE void reverseTranspose(const char * src, char * dst, UInt32 num_bits, T common_negative, T common_positive, T sign_bit, UInt32 tail = 64)
{
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
    {
        reverseTransposeImpl_x86_64_v4<T, full>(src, dst, num_bits, common_negative, common_positive, sign_bit, tail);
        return;
    }
#endif
    {
        reverseTransposeImpl<T, full>(src, dst, num_bits, common_negative, common_positive, sign_bit, tail);
    }
}


UInt32 getValuableBitsNumber(UInt64 min, UInt64 max)
{
    UInt64 diff_bits = min ^ max;
    if (diff_bits)
        return 64 - std::countl_zero(diff_bits);
    return 0;
}

UInt32 getValuableBitsNumber(Int64 min, Int64 max)
{
    if (min < 0 && max >= 0)
    {
        if (min + max >= 0)
            return getValuableBitsNumber(0ull, static_cast<UInt64>(max)) + 1;
        return getValuableBitsNumber(0ull, static_cast<UInt64>(~min)) + 1;
    }
    return getValuableBitsNumber(static_cast<UInt64>(min), static_cast<UInt64>(max));
}


template <typename T>
void findMinMax(const char * src, UInt32 src_size, T & min, T & max)
{
    min = unalignedLoad<T>(src);
    max = unalignedLoad<T>(src);

    const char * end = src + src_size;
    for (; src < end; src += sizeof(T))
    {
        auto current = unalignedLoad<T>(src);
        if (current < min)
            min = current;
        if (current > max)
            max = current;
    }
}

template <typename T>
void findMasks(const char * src, UInt32 src_size, T & positive_mask, T & negative_mask, T & positive, T & negative)
{
    T pos_and = -1ll;
    T pos_or = 0;
    T neg_and = -1ll;
    T neg_or = 0;

    const char * end = src + src_size;
    for (; src < end; src += sizeof(T))
    {
        auto current = unalignedLoadLittleEndian<T>(src);
        if constexpr (is_signed_v<T>)
        {
            if (current >= 0)
            {
                positive = current;
                pos_and &= current;
                pos_or |= current;
            }
            else
            {
                negative = current;
                neg_and &= current;
                neg_or |= current;
            }
        }
        else
        {
            positive = current;
            pos_and &= current;
            pos_or |= current;
        }
    }

    /// and : 0-bit mean where was at least one zero
    /// or : 1-bit means where was at least one not zero
    /// mask : 1-bit means there were both zero and not zero, so pass it to PEXT as 1
    positive_mask = ~pos_and & pos_or;
    negative_mask = ~neg_and & neg_or;

    /// which bits set to 1 after PDEP
    positive &= ~positive_mask;
    negative &= ~negative_mask;
}

template <typename T>
UInt32 getMaskBitsNumber(T positive_mask, T negative_mask, T & negative_bit)
{
    using UT = std::conditional_t<std::is_same_v<T, Int8>, unsigned char, std::make_unsigned_t<T>>;

    UT pos_mask = positive_mask;
    UT neg_mask = negative_mask;

    UInt32 num_bits = std::max(std::popcount(pos_mask), std::popcount(neg_mask));

    if constexpr (is_signed_v<T>)
    {
        if (negative_bit && num_bits == 8 * sizeof(T))
            negative_bit = 0; /// We have negatives but do not need additional bit for them

        if (negative_bit)
        {
            negative_bit = static_cast<T>(T(1) << num_bits);
            ++num_bits;
        }
    }
    else
        negative_bit = 0;

    return num_bits;
}

template <typename T>
void pext(T * buf, T positive_mask, T negative_mask, T negative_bit, UInt32 tail = 64)
{
    for (UInt32 i = 0; i < tail; ++i)
    {
        T current = buf[i];
        if (current >= 0)
            buf[i] = static_cast<T>(bitCompress64(current, positive_mask));
        else
            buf[i] = static_cast<T>(bitCompress64(current, negative_mask)) | negative_bit;
    }
}

template <typename T>
void pdep(T * buf, T positive_mask, T negative_mask, T positive, T negative, T negative_bit, UInt32 tail = 64)
{
    for (UInt32 i = 0; i < tail; ++i)
    {
        T current = buf[i];
        if (current & negative_bit)
        {
            current &= ~negative_bit;
            buf[i] = negative | static_cast<T>(bitExpand64(current, negative_mask));
        }
        else
            buf[i] = positive | static_cast<T>(bitExpand64(current, positive_mask));
    }
}


using Variant = CompressionCodecT64::Variant;

template <typename T>
using MinMaxType = std::conditional_t<is_signed_v<T>, Int64, UInt64>;

/// Describes how the input is laid out in the compressed stream. It is computed before the data is written, so that
/// the compressed size can be calculated exactly without actually compressing (see `calculateCompressedDataSize`).
template <typename T>
struct T64Layout
{
    UInt8 bytes_to_skip = 0;
    UInt32 bytes_to_compress = 0;
    UInt32 full_matrices_count = 0;
    UInt32 tail_elements = 0;
    UInt32 valuable_bits = 0;
    UInt32 header_size = 0;
    /// Only for the min/max variants.
    MinMaxType<T> min64 = 0;
    MinMaxType<T> max64 = 0;
    /// Only for the mask variants.
    T positive_mask = 0;
    T negative_mask = 0;
    T positive = 0;
    T negative = 0;
    T negative_bit = 0;
    UInt32 total_size = 0;
};

template <typename T, bool with_mask = false>
T64Layout<T> computeT64Layout(const char * src, UInt32 bytes_size)
{
    T64Layout<T> layout;
    layout.header_size = with_mask ? 4 * sizeof(T) : CompressionCodecT64::HEADER_SIZE;
    layout.bytes_to_skip = bytes_size % sizeof(T);
    layout.bytes_to_compress = bytes_size - layout.bytes_to_skip;

    if (layout.bytes_to_compress == 0)
    {
        layout.total_size = layout.bytes_to_skip;
        return layout;
    }

    const UInt32 src_size = layout.bytes_to_compress / sizeof(T);
    layout.full_matrices_count = src_size / CompressionCodecT64::MATRIX_SIZE;
    layout.tail_elements = src_size % CompressionCodecT64::MATRIX_SIZE;

    if constexpr (with_mask)
    {
        findMasks<T>(src + layout.bytes_to_skip, layout.bytes_to_compress,
                     layout.positive_mask, layout.negative_mask, layout.positive, layout.negative);
        layout.negative_bit = layout.negative_mask || layout.negative; // in-out: has-negatives -> negative-bit-position
        layout.valuable_bits = getMaskBitsNumber(layout.positive_mask, layout.negative_mask, layout.negative_bit);
    }
    else
    {
        T min;
        T max;
        findMinMax<T>(src + layout.bytes_to_skip, layout.bytes_to_compress, min, max);
        layout.min64 = static_cast<MinMaxType<T>>(min);
        layout.max64 = static_cast<MinMaxType<T>>(max);
        layout.valuable_bits = getValuableBitsNumber(layout.min64, layout.max64);
    }

    if (layout.valuable_bits == 0)
    {
        layout.total_size = layout.header_size + layout.bytes_to_skip;
        return layout;
    }

    const UInt32 dst_shift = sizeof(UInt64) * layout.valuable_bits;
    const UInt32 dst_bytes = layout.full_matrices_count * dst_shift + (layout.tail_elements ? dst_shift : 0);
    layout.total_size = layout.header_size + dst_bytes + layout.bytes_to_skip;
    return layout;
}

template <typename T, bool full, bool with_mask = false>
UInt32 compressData(const char * src, UInt32 bytes_size, char * dst)
{
    const T64Layout<T> layout = computeT64Layout<T, with_mask>(src, bytes_size);
    chassert(CompressionCodecT64::COOKIE_SIZE + layout.total_size <= CompressionCodecT64::maxCompressedDataSize(bytes_size, with_mask));

    memcpy(dst, src, layout.bytes_to_skip);
    src += layout.bytes_to_skip;
    dst += layout.bytes_to_skip;

    if (layout.bytes_to_compress == 0)
        return layout.total_size;

    /// Write header
    if constexpr (with_mask)
    {
        const T header[4] = {layout.positive_mask, layout.negative_mask, layout.positive, layout.negative};
        store(header, dst, 4);
    }
    else
    {
        memcpy(dst, &layout.min64, sizeof(MinMaxType<T>));
        memcpy(dst + 8, &layout.max64, sizeof(MinMaxType<T>));
    }
    dst += layout.header_size;

    if (layout.valuable_bits == 0)
        return layout.total_size;

    T buf[CompressionCodecT64::MATRIX_SIZE];
    const UInt32 src_shift = sizeof(T) * CompressionCodecT64::MATRIX_SIZE;
    const UInt32 dst_shift = sizeof(UInt64) * layout.valuable_bits;
    for (UInt32 i = 0; i < layout.full_matrices_count; ++i)
    {
        load<T>(src, buf, CompressionCodecT64::MATRIX_SIZE);
        if constexpr (with_mask)
            pext<T>(buf, layout.positive_mask, layout.negative_mask, layout.negative_bit, CompressionCodecT64::MATRIX_SIZE);
        transpose<T, full>(buf, dst, layout.valuable_bits);
        src += src_shift;
        dst += dst_shift;
    }

    if (layout.tail_elements)
    {
        load<T>(src, buf, layout.tail_elements);
        if constexpr (with_mask)
            pext<T>(buf, layout.positive_mask, layout.negative_mask, layout.negative_bit, layout.tail_elements);
        transpose<T, full>(buf, dst, layout.valuable_bits, layout.tail_elements);
    }

    return layout.total_size;
}

/// The mask variants: the stored bits of a value are the bits that vary within its sign group, gathered by `pext`.
/// The planes are transposed back like in the min/max variants, and `pdep` then puts the bits back to their positions.
template <typename T, bool full>
UInt32 decompressDataWithMask(const char * src, UInt32 bytes_size, char * dst, UInt32 uncompressed_size)
{
    static constexpr UInt32 header_size = 4 * sizeof(T);

    const char * const original_dst = dst;
    UInt8 bytes_to_skip = uncompressed_size % sizeof(T);
    if (bytes_to_skip > bytes_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data: compressed size ({}) is smaller"
                        " than the trailing unaligned bytes ({})", bytes_size, static_cast<UInt32>(bytes_to_skip));
    memcpy(dst, src, bytes_to_skip);

    uncompressed_size -= bytes_to_skip;
    bytes_size -= bytes_to_skip;
    src += bytes_to_skip;
    dst += bytes_to_skip;

    if (uncompressed_size == 0)
        return static_cast<UInt32>(dst - original_dst);

    UInt64 num_elements = uncompressed_size / sizeof(T);

    if (bytes_size < header_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data: compressed size ({}) is too small"
                        " to contain the header ({} bytes)", bytes_size, header_size);

    /// Read header
    T header[4]; /// positive_mask, negative_mask, positive, negative
    load<T>(src, header, 4);
    src += header_size;
    bytes_size -= header_size;

    const T positive_mask = header[0];
    const T negative_mask = header[1];
    const T positive = header[2];
    const T negative = header[3];

    T negative_bit = negative_mask || negative; // in-out: has-negatives -> negative-bit-position
    const UInt32 num_bits = getMaskBitsNumber(positive_mask, negative_mask, negative_bit);

    if (!num_bits)
    {
        for (UInt32 i = 0; i < num_elements; ++i, dst += sizeof(T))
            unalignedStoreLittleEndian<T>(dst, positive);
        return static_cast<UInt32>(dst - original_dst);
    }

    UInt32 src_shift = sizeof(UInt64) * num_bits;
    UInt32 dst_shift = sizeof(T) * CompressionCodecT64::MATRIX_SIZE;

    if (!bytes_size || bytes_size % src_shift)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data, data size ({}) is not a multiplier of {}",
                        bytes_size, src_shift);

    UInt32 num_full = bytes_size / src_shift;
    UInt32 tail = num_elements % CompressionCodecT64::MATRIX_SIZE;
    if (tail)
        --num_full;

    UInt64 expected = static_cast<UInt64>(num_full) * CompressionCodecT64::MATRIX_SIZE + tail;    /// UInt64 to avoid overflow.
    if (expected != num_elements)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress, the number of elements in the compressed data ({})"
                        " is not equal to the expected number of elements in the decompressed data ({})",
                        expected, num_elements);

    T buf[CompressionCodecT64::MATRIX_SIZE];
    for (UInt32 i = 0; i < num_full; ++i)
    {
        reverseTranspose<T, full>(src, reinterpret_cast<char *>(buf), num_bits, T{}, T{}, T{});
        pdep(buf, positive_mask, negative_mask, positive, negative, negative_bit, CompressionCodecT64::MATRIX_SIZE);
        store<T>(buf, dst, CompressionCodecT64::MATRIX_SIZE);
        src += src_shift;
        dst += dst_shift;
    }

    if (tail)
    {
        reverseTranspose<T, full>(src, reinterpret_cast<char *>(buf), num_bits, T{}, T{}, T{}, tail);
        pdep(buf, positive_mask, negative_mask, positive, negative, negative_bit, tail);
        store<T>(buf, dst, tail);
        dst += tail * sizeof(T);
    }

    return static_cast<UInt32>(dst - original_dst);
}

template <typename T, bool full>
UInt32 decompressData(const char * src, UInt32 bytes_size, char * dst, UInt32 uncompressed_size)
{
    const char * const original_dst = dst;
    UInt8 bytes_to_skip = uncompressed_size % sizeof(T);
    if (bytes_to_skip > bytes_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data: compressed size ({}) is smaller"
                        " than the trailing unaligned bytes ({})", bytes_size, static_cast<UInt32>(bytes_to_skip));
    memcpy(dst, src, bytes_to_skip);

    uncompressed_size -= bytes_to_skip;
    bytes_size -= bytes_to_skip;
    src += bytes_to_skip;
    dst += bytes_to_skip;

    if (uncompressed_size == 0)
        return static_cast<UInt32>(dst - original_dst);

    UInt64 num_elements = uncompressed_size / sizeof(T);
    MinMaxType<T> min;
    MinMaxType<T> max;

    /// Read header
    {
        if (bytes_size < CompressionCodecT64::HEADER_SIZE)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data: compressed size ({}) is too small"
                            " to contain the min/max header ({} bytes)", bytes_size, CompressionCodecT64::HEADER_SIZE);
        memcpy(&min, src, sizeof(MinMaxType<T>));
        memcpy(&max, src + 8, sizeof(MinMaxType<T>));
        src += CompressionCodecT64::HEADER_SIZE;
        bytes_size -= CompressionCodecT64::HEADER_SIZE;
    }

    UInt32 num_bits = getValuableBitsNumber(min, max);
    if (!num_bits)
    {
        T min_value = static_cast<T>(min);
        for (UInt32 i = 0; i < num_elements; ++i, dst += sizeof(T))
            unalignedStore<T>(dst, min_value);
        return static_cast<UInt32>(dst - original_dst);
    }

    UInt32 src_shift = sizeof(UInt64) * num_bits;
    UInt32 dst_shift = sizeof(T) * CompressionCodecT64::MATRIX_SIZE;

    if (!bytes_size || bytes_size % src_shift)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data, data size ({}) is not a multiplier of {}",
                        bytes_size, src_shift);

    UInt32 num_full = bytes_size / src_shift;
    UInt32 tail = num_elements % CompressionCodecT64::MATRIX_SIZE;
    if (tail)
        --num_full;

    UInt64 expected = static_cast<UInt64>(num_full) * CompressionCodecT64::MATRIX_SIZE + tail;    /// UInt64 to avoid overflow.
    if (expected != num_elements)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress, the number of elements in the compressed data ({})"
                        " is not equal to the expected number of elements in the decompressed data ({})",
                        expected, num_elements);

    T common_negative = 0;
    T common_positive = 0;
    T sign_bit = 0;
    if (num_bits < 64)
        common_negative = static_cast<T>(static_cast<UInt64>(min) >> num_bits << num_bits);

    if constexpr (is_signed_v<T>)
    {
        if (min < 0 && max >= 0 && num_bits < 64)
        {
            sign_bit = static_cast<T>(1ull << (num_bits - 1));
            common_positive = static_cast<T>(static_cast<UInt64>(max) >> num_bits << num_bits);
        }
    }

    if (num_bits == 1)
    {
        decompressOneBit(src, dst, static_cast<UInt32>(num_elements), common_negative, common_positive, sign_bit);
        dst += uncompressed_size;
        return static_cast<UInt32>(dst - original_dst);
    }

    for (UInt32 i = 0; i < num_full; ++i)
    {
        reverseTranspose<T, full>(src, dst, num_bits, common_negative, common_positive, sign_bit);
        src += src_shift;
        dst += dst_shift;
    }

    if (tail)
    {
        reverseTranspose<T, full>(src, dst, num_bits, common_negative, common_positive, sign_bit, tail);
        dst += tail * sizeof(T);
    }

    return static_cast<UInt32>(dst - original_dst);
}

template <typename T>
UInt32 compressData(const char * src, UInt32 src_size, char * dst, Variant variant)
{
    switch (variant)
    {
        case Variant::Byte:
            return compressData<T, false>(src, src_size, dst);
        case Variant::Bit:
            return compressData<T, true>(src, src_size, dst);
        case Variant::ByteMask:
            return compressData<T, false, true>(src, src_size, dst);
        case Variant::BitMask:
            return compressData<T, true, true>(src, src_size, dst);
    }
}

template <typename T>
UInt32 calculateCompressedDataSize(const char * src, UInt32 bytes_size, Variant variant)
{
    switch (variant)
    {
        case Variant::Byte:
        case Variant::Bit:
            return computeT64Layout<T, false>(src, bytes_size).total_size;
        case Variant::ByteMask:
        case Variant::BitMask:
            return computeT64Layout<T, true>(src, bytes_size).total_size;
    }
}

template <typename T>
UInt32 decompressData(const char * src, UInt32 src_size, char * dst, UInt32 uncompressed_size, Variant variant)
{
    switch (variant)
    {
        case Variant::Byte:
            return decompressData<T, false>(src, src_size, dst, uncompressed_size);
        case Variant::Bit:
            return decompressData<T, true>(src, src_size, dst, uncompressed_size);
        case Variant::ByteMask:
            return decompressDataWithMask<T, false>(src, src_size, dst, uncompressed_size);
        case Variant::BitMask:
            return decompressDataWithMask<T, true>(src, src_size, dst, uncompressed_size);
    }
}

}


std::optional<UInt32> CompressionCodecT64::tryGetCompressedSize(const char * source, UInt32 source_size) const
{
    if (!type_idx.has_value())
        return std::nullopt;

    /// Cookie byte + per-type payload (matches doCompressData output)
    switch (baseType(*type_idx))
    {
        case TypeIndex::Int8:
            return COOKIE_SIZE + calculateCompressedDataSize<Int8>(source, source_size, variant);
        case TypeIndex::Int16:
            return COOKIE_SIZE + calculateCompressedDataSize<Int16>(source, source_size, variant);
        case TypeIndex::Int32:
            return COOKIE_SIZE + calculateCompressedDataSize<Int32>(source, source_size, variant);
        case TypeIndex::Int64:
            return COOKIE_SIZE + calculateCompressedDataSize<Int64>(source, source_size, variant);
        case TypeIndex::UInt8:
            return COOKIE_SIZE + calculateCompressedDataSize<UInt8>(source, source_size, variant);
        case TypeIndex::UInt16:
            return COOKIE_SIZE + calculateCompressedDataSize<UInt16>(source, source_size, variant);
        case TypeIndex::UInt32:
            return COOKIE_SIZE + calculateCompressedDataSize<UInt32>(source, source_size, variant);
        case TypeIndex::UInt64:
            return COOKIE_SIZE + calculateCompressedDataSize<UInt64>(source, source_size, variant);
        default:
            return std::nullopt;
    }
}

UInt32 CompressionCodecT64::doCompressData(const char * src, UInt32 src_size, char * dst) const
{
    UInt8 bit_flag = static_cast<UInt8>(static_cast<UInt8>(variant) << 7);
    UInt8 mask_flag = static_cast<UInt8>((static_cast<UInt8>(variant) & 0x2) << 5);
    UInt8 cookie = static_cast<UInt8>(serializeTypeId(type_idx)) | bit_flag | mask_flag;
    memcpy(dst, &cookie, COOKIE_SIZE);
    dst += COOKIE_SIZE;
    switch (baseType(*type_idx))
    {
        case TypeIndex::Int8:
            return COOKIE_SIZE + compressData<Int8>(src, src_size, dst, variant);
        case TypeIndex::Int16:
            return COOKIE_SIZE + compressData<Int16>(src, src_size, dst, variant);
        case TypeIndex::Int32:
            return COOKIE_SIZE + compressData<Int32>(src, src_size, dst, variant);
        case TypeIndex::Int64:
            return COOKIE_SIZE + compressData<Int64>(src, src_size, dst, variant);
        case TypeIndex::UInt8:
            return COOKIE_SIZE + compressData<UInt8>(src, src_size, dst, variant);
        case TypeIndex::UInt16:
            return COOKIE_SIZE + compressData<UInt16>(src, src_size, dst, variant);
        case TypeIndex::UInt32:
            return COOKIE_SIZE + compressData<UInt32>(src, src_size, dst, variant);
        case TypeIndex::UInt64:
            return COOKIE_SIZE + compressData<UInt64>(src, src_size, dst, variant);
        default:
            break;
    }

    throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with T64 codec");
}

UInt32 CompressionCodecT64::doDecompressData(const char * src, UInt32 src_size, char * dst, UInt32 uncompressed_size) const
{
    if (!src_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data");

    UInt8 cookie = unalignedLoad<UInt8>(src);
    src += COOKIE_SIZE;
    src_size -= COOKIE_SIZE;

    UInt8 bit_flag = cookie >> 7;
    UInt8 mask_flag = (cookie >> 5) & 0x2;
    auto saved_variant = static_cast<Variant>(bit_flag | mask_flag);
    TypeIndex saved_type_id = deserializeTypeId(cookie & 0x3F);

    switch (baseType(saved_type_id))
    {
        case TypeIndex::Int8:
            return decompressData<Int8>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::Int16:
            return decompressData<Int16>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::Int32:
            return decompressData<Int32>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::Int64:
            return decompressData<Int64>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::UInt8:
            return decompressData<UInt8>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::UInt16:
            return decompressData<UInt16>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::UInt32:
            return decompressData<UInt32>(src, src_size, dst, uncompressed_size, saved_variant);
        case TypeIndex::UInt64:
            return decompressData<UInt64>(src, src_size, dst, uncompressed_size, saved_variant);
        default:
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data");
    }
}

uint8_t CompressionCodecT64::getMethodByte() const
{
    return codecId();
}

CompressionCodecT64::CompressionCodecT64(std::optional<TypeIndex> type_idx_, Variant variant_)
    : type_idx(type_idx_)
    , variant(variant_)
{
}

ASTPtr CompressionCodecT64::getCodecDescription() const
{
    switch (variant)
    {
        case Variant::Byte:
            return makeCodecDescription("T64");
        case Variant::Bit:
            return makeCodecDescription("T64", {make_intrusive<ASTLiteral>("bit")});
        case Variant::ByteMask:
            return makeCodecDescription("T64", {make_intrusive<ASTLiteral>("byte_mask")});
        case Variant::BitMask:
            return makeCodecDescription("T64", {make_intrusive<ASTLiteral>("bit_mask")});
    }
}

void CompressionCodecT64::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true);
    hash.update(type_idx.value_or(TypeIndex::Nothing));
    hash.update(variant);
}

namespace
{

bool isApplicableToType(const IDataType & type)
{
    return baseType(type.getTypeId()) != TypeIndex::Nothing;
}

}

void registerCodecT64(CompressionCodecFactory & factory)
{
    auto reg_func = [&](const ASTPtr & arguments, const IDataType * type) -> CompressionCodecPtr
    {
        Variant variant = Variant::Byte;

        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() > 1)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "T64 support zero or one parameter, given {}",
                                arguments->children.size());

            const auto children = arguments->children;
            const auto * literal = children[0]->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::String)
                throw Exception(
                    ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Wrong modification for T64. Expected: 'bit', 'byte', 'bit_mask', 'byte_mask')");
            String name = literal->value.safeGet<String>();

            /// The variant is a keyword and is matched case-insensitively, like the codec name itself.
            if (equalsCaseInsensitive(name, "byte"))
                variant = Variant::Byte;
            else if (equalsCaseInsensitive(name, "bit"))
                variant = Variant::Bit;
            else if (equalsCaseInsensitive(name, "byte_mask"))
                variant = Variant::ByteMask;
            else if (equalsCaseInsensitive(name, "bit_mask"))
                variant = Variant::BitMask;
            else
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Wrong modification for T64: {}", name);
        }

        std::optional<TypeIndex> type_idx;
        if (type)
        {
            type_idx = type->getTypeId();
            if (!isApplicableToType(*type))
                throw Exception(
                    ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "T64 codec is not supported for specified type {}", type->getName());
        }
        return std::make_shared<CompressionCodecT64>(type_idx, variant);
    };

    factory.registerCompressionCodecWithType(
        "T64",
        codecId(),
        reg_func,
        {.is_applicable_to_type = isApplicableToType,
         .variant_gate_setting_names = {String(CompressionCodecT64::MASK_VARIANTS_GATE_SETTING_NAME)}});
}
}
