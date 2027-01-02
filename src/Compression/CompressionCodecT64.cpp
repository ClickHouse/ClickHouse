#include <array>
#include <bit>
#include <cstring>
#include <type_traits>
#include <utility>
#include <variant>
#include <Compression/CompressionCodecT64Transpose.h>
#include <Compression/CompressionFactory.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/IAST.h>
#include <base/clickhouseGetEnv.h>
#include <base/simd.h>
#include <base/unaligned.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/TargetSpecific.h>
#include <Common/transformEndianness.h>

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
    ///                                                     variants, (mask, negative_mask, common, negative_common), see `T64Masks`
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
    /// The mask variants of the two do not store the bits that are the same in all values, wherever in the value they are,
    /// while Byte and Bit crop only the high bits (the common prefix of the min and max values). See `T64Masks`.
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
    extern const int SUPPORT_IS_DISABLED;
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

using MatrixLine = UInt64x8;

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

/// Inverse of `transpose64x8` reading only the first `num_bits` planes (the rest are 0): bit i of plane p becomes bit p of byte i.
template <size_t... i>
ALWAYS_INLINE void reverseTransposePlanes(const char * src, UInt64 * matrix, UInt32 num_bits, std::index_sequence<i...>)
{
    /// Output byte i takes bit i % 8 of plane byte i / 8.
    constexpr UInt8x64 pattern = {static_cast<UInt8>(1u << (i % 8))...};
    constexpr bool little = std::endian::native == std::endian::little;

    UInt8x64 output = {};
#if CH_SIMD_ARM
    /// 1 << bit in every byte, for the highest plane first.
    UInt8x16 weight = UInt8x16{} + 1;
    weight <<= num_bits - 1;
#endif

    for (UInt32 bit = num_bits; bit > 0; --bit)
    {
        UInt8x8 plane;
        SIMD::load(plane, src + (bit - 1) * sizeof(plane));
        const UInt8x64 expanded = __builtin_shufflevector(plane, plane, (little ? i / 8 : 7 - i / 8)...);
        /// 1 where the bit is set.
        const UInt8x64 hit = __builtin_convertvector(SIMD::nonZero(UInt8x64(expanded & pattern)), UInt8x64);
#if CH_SIMD_ARM
        /// One `bit` (bitwise insert) per 16 bytes.
        const UInt8x64 wide_weight = __builtin_shufflevector(weight, weight, (i % 16)...);
        output = (output & ~wide_weight) | (-hit & wide_weight);
        weight >>= 1;
#else
        /// Double the bits gathered so far and add the new one.
        output = output + output + hit;
#endif
    }

    memcpy(matrix, &output, sizeof(output));
}

ALWAYS_INLINE void reverseTransposePlanes(const char * src, UInt64 * matrix, UInt32 num_bits)
{
    reverseTransposePlanes(src, matrix, num_bits, std::make_index_sequence<64>{});
}

template <size_t N>
ALWAYS_INLINE void loadPlanes(UInt64 (&matrix)[N], const char * src, UInt32 num_bits)
{
    static_assert(N % 8 == 0);
    const UInt32 full_lines = num_bits / 8;
#pragma clang loop unroll(full)
    for (UInt32 line_index = 0; line_index < N / 8; ++line_index)
    {
        MatrixLine line = {};
        if (line_index < full_lines)
            SIMD::load(line, src + sizeof(MatrixLine) * line_index);
        else if (line_index == full_lines)
            loadPartialLine(line, src + sizeof(MatrixLine) * line_index, num_bits % 8);
        memcpy(&matrix[8 * line_index], &line, sizeof(line));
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
        if (full || part_bits)
            reverseTransposePlanes(src, matrix, num_bits);
        else
            memcpy(matrix, src, sizeof(matrix));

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
            reverseTransposePlanes(reinterpret_cast<const char *>(matrix_line), matrix_line, part_bits);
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
#if T64_CODEC_SIMD_TRANSPOSE && CH_SIMD_ARM
    /// Narrow values, the bit variants, the partial last matrix and a malformed header that claims more bits than the type has keep the generic code.
    if constexpr (!full && sizeof(T) >= 2)
    {
        if (num_bits > 8 && num_bits <= 8 * sizeof(T) && tail == CompressionCodecT64::MATRIX_SIZE)
        {
            T64Transpose::simd::reverseTransposeByteRows<T>(src, dst, num_bits, common_negative, common_positive, sign_bit);
            return;
        }
    }
#endif
    {
#if CH_SIMD_ARM
        [[clang::always_inline]]
#endif
        reverseTransposeImpl<T, full>(src, dst, num_bits, common_negative, common_positive, sign_bit, tail);
    }
}

/// Older s390x writers used the same cookie for a different min/max layout. Even the header and payload
/// length can be valid in both byte orders. Only select the old decoder explicitly for offline export.
bool readLegacyBigEndianT64()
{
    if constexpr (std::endian::native == std::endian::little)
        return false;
    static const bool legacy = []
    {
        const char * value = clickhouseGetEnv("CLICKHOUSE_T64_READ_LEGACY_BIG_ENDIAN");
        return value && std::string_view(value) == "1";
    }();
    return legacy;
}

/// The transposition puts bytes into rows in memory order and produces native `UInt64` bit planes.
/// Both the byte rows and the planes on disk are little-endian, for all variants.
template <bool full>
ALWAYS_INLINE void swapBitPlanes(char * planes, UInt32 num_bits)
{
    if constexpr (std::endian::native == std::endian::big)
    {
        /// In the byte variant, the planes of the whole bytes are rows of bytes.
        const UInt32 first = full ? 0 : num_bits - num_bits % 8;
        for (UInt32 i = first; i < num_bits; ++i)
        {
            char * plane = planes + i * sizeof(UInt64);
            unalignedStore<UInt64>(plane, std::byteswap(unalignedLoad<UInt64>(plane)));
        }
    }
}

template <typename T, bool full>
ALWAYS_INLINE void transposeLittleEndian(T * values, char * dst, UInt32 num_bits, UInt32 tail = CompressionCodecT64::MATRIX_SIZE)
{
    if constexpr (std::endian::native == std::endian::big && sizeof(T) > 1)
    {
        for (UInt32 i = 0; i < tail; ++i)
            values[i] = static_cast<T>(std::byteswap(static_cast<std::make_unsigned_t<T>>(values[i])));
    }
    transpose<T, full>(values, dst, num_bits, tail);
    swapBitPlanes<full>(dst, num_bits);
}

template <typename T, bool full>
ALWAYS_INLINE void reverseTransposeLittleEndian(
    const char * src, T * values, UInt32 num_bits, UInt32 tail = CompressionCodecT64::MATRIX_SIZE,
    T common_negative = 0, T common_positive = 0, T sign_bit = 0)
{
    if constexpr (std::endian::native == std::endian::big)
    {
        UInt64 planes[64];
        memcpy(planes, src, num_bits * sizeof(UInt64));
        swapBitPlanes<full>(reinterpret_cast<char *>(planes), num_bits);
        reverseTranspose<T, full>(reinterpret_cast<const char *>(planes), reinterpret_cast<char *>(values), num_bits, common_negative, common_positive, sign_bit, tail);
    }
    else
    {
        reverseTranspose<T, full>(src, reinterpret_cast<char *>(values), num_bits, common_negative, common_positive, sign_bit, tail);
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
    min = unalignedLoadLittleEndian<T>(src);
    max = min;

    const char * end = src + src_size;
    for (; src < end; src += sizeof(T))
    {
        auto current = unalignedLoadLittleEndian<T>(src);
        if (current < min)
            min = current;
        if (current > max)
            max = current;
    }
}

/// The mask variants store, for every value, only the bits that are not the same in all values of the block. Gathering
/// these bits of a value into its low bits is a bit compression by a mask (what the x86 `PEXT` instruction does), and
/// putting them back is a bit expansion (`PDEP`).
///
/// The instructions themselves are not used: they are microcoded on AMD Zen 1 and Zen 2, where they take tens of cycles,
/// they process one value at a time, and other architectures do not have them. This is "compress" and "expand" from
/// Hacker's Delight (7-4, 7-5) instead: log2(bits) steps, and step `i` shifts some of the bits by 2^i positions. The masks
/// of these bits (`moves`) depend only on the mask of the stored bits, which is the same for all values of a block, so
/// they are computed once per block. The steps themselves work in the width of the type, and the compiler vectorizes
/// the loops over the values.
template <typename U>
struct BitPermutation
{
    static constexpr UInt32 num_bits = 8 * sizeof(U);
    static constexpr UInt32 num_steps = std::countr_zero(num_bits);

    U mask = 0;
    U moves[num_steps] = {};

    BitPermutation() = default;

    explicit BitPermutation(U mask_)
        : mask(mask_)
    {
        U remaining = mask;
        U zeros_to_the_right = static_cast<U>(~remaining << 1);
        for (UInt32 step = 0; step < num_steps; ++step)
        {
            /// For every bit of the mask, at the position where the previous steps have left it: bit `step` of the
            /// number of zero bits of the mask below it, which is the number of positions it has to move by.
            U parity = zeros_to_the_right;
            for (UInt32 shift = 1; shift < num_bits; shift <<= 1)
                parity ^= static_cast<U>(parity << shift);

            const U move = parity & remaining;
            remaining = static_cast<U>((remaining ^ move) | (move >> (1u << step)));
            moves[step] = move;
            zeros_to_the_right &= static_cast<U>(~parity);
        }
    }

    /// A step of the compression of `x`, which has only the bits of the mask: the first step is 0.
    static ALWAYS_INLINE U compressStep(U x, U move, UInt32 step)
    {
        const U moved = x & move;
        return static_cast<U>((x ^ moved) | (moved >> (1u << step)));
    }

    /// A step of the expansion: the steps go in the reverse order, and the result has to be masked after the last one.
    static ALWAYS_INLINE U expandStep(U x, U move, UInt32 step)
    {
        const U moved = static_cast<U>(x << (1u << step));
        return static_cast<U>((x & ~move) | (moved & move));
    }

    /// Field by field: the difference of two permutations, to choose between them without a branch.
    [[nodiscard]] BitPermutation operator^(const BitPermutation & other) const
    {
        BitPermutation res;
        res.mask = mask ^ other.mask;
        for (UInt32 step = 0; step < num_steps; ++step)
            res.moves[step] = moves[step] ^ other.moves[step];
        return res;
    }
};

/// The header of the mask variants. If a block has both non-negative and negative values, they form two groups, because
/// the bits of a small negative number are the opposite of the bits of a small non-negative one, so the two together have
/// no bits in common. Otherwise all values are in the first group, and the second one is empty.
template <typename T>
struct T64Masks
{
    /// The bits that are not the same in all values of the group: these are stored.
    T mask = 0;
    T negative_mask = 0;
    /// The bits that are set in all values of the group.
    T common = 0;
    T negative_common = 0;

    /// Whether there is the second group. The sign bit is set in all its values, so `negative_common` is not zero.
    [[nodiscard]] bool hasNegativeGroup() const { return negative_mask || negative_common; }
};

template <typename T>
T64Masks<T> findMasks(const char * src, UInt32 src_size)
{
    using U = std::make_unsigned_t<T>;

    /// The bits set in all values of the group, and the bits set in any of them, for the two groups.
    U all = static_cast<U>(~U(0));
    U any = 0;
    U negative_all = static_cast<U>(~U(0));
    U negative_any = 0;

    const char * end = src + src_size;
    for (; src < end; src += sizeof(T))
    {
        const U value = static_cast<U>(unalignedLoadLittleEndian<T>(src));
        if constexpr (is_signed_v<T>)
        {
            /// All ones for a negative value. A value does not change the accumulators of the other group.
            const U is_negative = static_cast<U>(static_cast<T>(value) >> (8 * sizeof(T) - 1));
            all &= static_cast<U>(value | is_negative);
            any |= static_cast<U>(value & ~is_negative);
            negative_all &= static_cast<U>(value | ~is_negative);
            negative_any |= static_cast<U>(value & is_negative);
        }
        else
        {
            all &= value;
            any |= value;
        }
    }

    /// A bit differs between the values if it is set in some of them but not in all.
    /// For an empty group, `all` is all ones and `any` is zero, which gives zeros.
    T64Masks<T> masks;
    masks.mask = static_cast<T>(static_cast<U>(~all & any));
    masks.common = static_cast<T>(static_cast<U>(all & any));
    masks.negative_mask = static_cast<T>(static_cast<U>(~negative_all & negative_any));
    masks.negative_common = static_cast<T>(static_cast<U>(negative_all & negative_any));

    if constexpr (is_signed_v<T>)
    {
        /// The sign bit is set in all values: there are only negative values. They are the first group then, so there is
        /// one group, and no bit per value is spent to tell the groups apart.
        if (static_cast<T>(all) < 0)
        {
            masks.mask = masks.negative_mask;
            masks.common = masks.negative_common;
            masks.negative_mask = 0;
            masks.negative_common = 0;
        }
    }

    return masks;
}

/// The number of bits stored per value. If there are two groups, one more bit tells them apart: `negative_bit`, which is
/// right above the bits of the value. Otherwise `negative_bit` is zero.
template <typename T>
UInt32 getMaskBitsNumber(const T64Masks<T> & masks, T & negative_bit)
{
    using U = std::make_unsigned_t<T>;

    /// The functions of <bit> get `UInt64`: `Int8` is `signed _BitInt(8)`, and not every standard library takes its unsigned type.
    UInt32 num_bits = std::max(
        std::popcount(static_cast<UInt64>(static_cast<U>(masks.mask))), std::popcount(static_cast<UInt64>(static_cast<U>(masks.negative_mask))));
    negative_bit = 0;

    if constexpr (is_signed_v<T>)
    {
        /// The sign bit is the same within a group, so the masks written by `findMasks` leave room for the bit.
        /// A header that does not is corrupted.
        if (masks.hasNegativeGroup() && num_bits < 8 * sizeof(T))
        {
            negative_bit = static_cast<T>(static_cast<U>(U(1) << num_bits));
            ++num_bits;
        }
    }

    return num_bits;
}

/// Compresses the values of a block into the stored bits and expands them back.
///
/// Every step of `BitPermutation` is a pass over the values of its own, and a step that moves no bits is skipped. Typical
/// masks leave few steps: if the stored bits are a run of bits above constant low bits (the values are multiples of a
/// power of two), there is a step for every bit set in the number of the low bits, and if only the high bits are
/// constant, there are no steps at all.
template <typename T>
class T64MaskCoder
{
public:
    T64MaskCoder(const T64Masks<T> & masks, T negative_bit_)
        : permutation(static_cast<U>(masks.mask))
        , difference(permutation ^ BitPermutation<U>(static_cast<U>(masks.negative_mask)))
        , common(static_cast<U>(masks.common))
        , common_difference(static_cast<U>(common ^ static_cast<U>(masks.negative_common)))
        , negative_bit(static_cast<U>(negative_bit_))
    {
    }

    void compress(T * values, UInt32 count) const
    {
        /// Local copies: the compiler does not have to assume that the stores to `values` change them.
        const BitPermutation<U> first = permutation;

        if (is_signed_v<T> && negative_bit)
        {
            /// Two groups. The sign bit tells which group a value is in, and it is not one of the stored bits, because it
            /// is the same within a group. So it is kept through the steps, which do not touch it, to choose the masks.
            const BitPermutation<U> diff = difference;
            const U flag = negative_bit;

            for (UInt32 i = 0; i < count; ++i)
            {
                const U x = static_cast<U>(values[i]);
                values[i] = static_cast<T>(static_cast<U>(x & (select(first.mask, diff.mask, isNegative(x)) | sign_bit)));
            }

            for (UInt32 step = 0; step < num_steps; ++step)
            {
                const U move = first.moves[step];
                const U move_diff = diff.moves[step];
                if (!(move | move_diff))
                    continue;
                for (UInt32 i = 0; i < count; ++i)
                {
                    const U x = static_cast<U>(values[i]);
                    values[i] = static_cast<T>(BitPermutation<U>::compressStep(x, select(move, move_diff, isNegative(x)), step));
                }
            }

            /// The bit that tells the groups apart replaces the sign bit.
            for (UInt32 i = 0; i < count; ++i)
            {
                const U x = static_cast<U>(values[i]);
                values[i] = static_cast<T>(static_cast<U>((x & ~sign_bit) | (flag & isNegative(x))));
            }
        }
        else
        {
            for (UInt32 i = 0; i < count; ++i)
                values[i] = static_cast<T>(static_cast<U>(static_cast<U>(values[i]) & first.mask));

            for (UInt32 step = 0; step < num_steps; ++step)
            {
                const U move = first.moves[step];
                if (!move)
                    continue;
                for (UInt32 i = 0; i < count; ++i)
                    values[i] = static_cast<T>(BitPermutation<U>::compressStep(static_cast<U>(values[i]), move, step));
            }
        }
    }

    void expand(T * values, UInt32 count) const
    {
        const BitPermutation<U> first = permutation;
        const U first_common = common;

        if (is_signed_v<T> && negative_bit)
        {
            const BitPermutation<U> diff = difference;
            const U common_diff = common_difference;
            const U stored_bits = static_cast<U>(negative_bit - 1);
            const UInt32 flag_to_sign_shift = BitPermutation<U>::num_bits - 1 - std::countr_zero(static_cast<UInt64>(negative_bit));

            /// The bit that tells the groups apart is moved to the sign bit, where the steps keep it.
            for (UInt32 i = 0; i < count; ++i)
            {
                const U x = static_cast<U>(values[i]);
                values[i] = static_cast<T>(static_cast<U>((x & stored_bits) | (static_cast<U>(x << flag_to_sign_shift) & sign_bit)));
            }

            /// The steps of the compression in the reverse order.
            for (UInt32 n = 0; n < num_steps; ++n)
            {
                const UInt32 step = num_steps - 1 - n;
                const U move = first.moves[step];
                const U move_diff = diff.moves[step];
                if (!(move | move_diff))
                    continue;
                for (UInt32 i = 0; i < count; ++i)
                {
                    const U x = static_cast<U>(values[i]);
                    values[i] = static_cast<T>(BitPermutation<U>::expandStep(x, select(move, move_diff, isNegative(x)), step));
                }
            }

            /// The sign bit is one of the common bits of the negative values.
            for (UInt32 i = 0; i < count; ++i)
            {
                const U x = static_cast<U>(values[i]);
                const U is_negative = isNegative(x);
                values[i] = static_cast<T>(static_cast<U>(
                    (x & select(first.mask, diff.mask, is_negative)) | select(first_common, common_diff, is_negative)));
            }
        }
        else
        {
            for (UInt32 n = 0; n < num_steps; ++n)
            {
                const UInt32 step = num_steps - 1 - n;
                const U move = first.moves[step];
                if (!move)
                    continue;
                for (UInt32 i = 0; i < count; ++i)
                    values[i] = static_cast<T>(BitPermutation<U>::expandStep(static_cast<U>(values[i]), move, step));
            }

            for (UInt32 i = 0; i < count; ++i)
                values[i] = static_cast<T>(static_cast<U>((static_cast<U>(values[i]) & first.mask) | first_common));
        }
    }

private:
    using U = std::make_unsigned_t<T>;
    using S = std::make_signed_t<T>;

    static constexpr UInt32 num_steps = BitPermutation<U>::num_steps;
    static constexpr U sign_bit = static_cast<U>(U(1) << (BitPermutation<U>::num_bits - 1));

    /// All ones if the sign bit is set, to choose between the groups without a branch.
    static ALWAYS_INLINE U isNegative(U x) { return static_cast<U>(static_cast<S>(x) >> (BitPermutation<U>::num_bits - 1)); }

    /// `first`, or the value of the second group if `is_negative`, for `diff = first ^ second`.
    static ALWAYS_INLINE U select(U first, U diff, U is_negative) { return static_cast<U>(first ^ (diff & is_negative)); }

    /// Of the first group, and its difference from the one of the negative values.
    BitPermutation<U> permutation;
    BitPermutation<U> difference;
    U common;
    U common_difference;
    /// Zero if there is one group. Unsigned types have one group.
    U negative_bit;
};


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
    T64Masks<T> masks;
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
        layout.masks = findMasks<T>(src + layout.bytes_to_skip, layout.bytes_to_compress);
        layout.valuable_bits = getMaskBitsNumber(layout.masks, layout.negative_bit);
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
        const T header[4] = {layout.masks.mask, layout.masks.negative_mask, layout.masks.common, layout.masks.negative_common};
        store(header, dst, 4);
    }
    else
    {
        unalignedStoreLittleEndian<MinMaxType<T>>(dst, layout.min64);
        unalignedStoreLittleEndian<MinMaxType<T>>(dst + 8, layout.max64);
    }
    dst += layout.header_size;

    if (layout.valuable_bits == 0)
        return layout.total_size;

    /// The min/max variants store the low bits of the values as they are.
    [[maybe_unused]] const auto mask_coder = [&]
    {
        if constexpr (with_mask)
            return T64MaskCoder<T>(layout.masks, layout.negative_bit);
        else
            return std::monostate{};
    }();

    T buf[CompressionCodecT64::MATRIX_SIZE];
    const UInt32 src_shift = sizeof(T) * CompressionCodecT64::MATRIX_SIZE;
    const UInt32 dst_shift = sizeof(UInt64) * layout.valuable_bits;
    for (UInt32 i = 0; i < layout.full_matrices_count; ++i)
    {
        load<T>(src, buf, CompressionCodecT64::MATRIX_SIZE);
        if constexpr (with_mask)
            mask_coder.compress(buf, CompressionCodecT64::MATRIX_SIZE);
        transposeLittleEndian<T, full>(buf, dst, layout.valuable_bits);
        src += src_shift;
        dst += dst_shift;
    }

    if (layout.tail_elements)
    {
        load<T>(src, buf, layout.tail_elements);
        if constexpr (with_mask)
            mask_coder.compress(buf, layout.tail_elements);
        transposeLittleEndian<T, full>(buf, dst, layout.valuable_bits, layout.tail_elements);
    }

    return layout.total_size;
}

/// The mask variants: the stored bits of a value are the bits that differ within its group, see `T64Masks`.
/// The planes are transposed back like in the min/max variants, and the bits are then put back to their positions.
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
    T header[4];
    load<T>(src, header, 4);
    src += header_size;
    bytes_size -= header_size;

    const T64Masks<T> masks{.mask = header[0], .negative_mask = header[1], .common = header[2], .negative_common = header[3]};

    T negative_bit = 0;
    const UInt32 num_bits = getMaskBitsNumber(masks, negative_bit);

    /// No bits differ, and there is one group: all values are the same.
    if (!num_bits)
    {
        for (UInt32 i = 0; i < num_elements; ++i, dst += sizeof(T))
            unalignedStoreLittleEndian<T>(dst, masks.common);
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

    const T64MaskCoder<T> mask_coder(masks, negative_bit);

    /// The values are expanded in chunks of several matrices, and not right after a matrix is transposed back.
    /// The transposition stores the values one by one, and the expansion loads them in vectors: a vector load of values
    /// that are still in the store buffer cannot be forwarded from it, and waits until they are written to the cache.
    static constexpr UInt32 chunk_matrices = 8;
    T buf[chunk_matrices * CompressionCodecT64::MATRIX_SIZE];
    for (UInt32 i = 0; i < num_full;)
    {
        const UInt32 matrices = std::min(num_full - i, chunk_matrices);
        for (UInt32 j = 0; j < matrices; ++j)
        {
            reverseTransposeLittleEndian<T, full>(src, buf + j * CompressionCodecT64::MATRIX_SIZE, num_bits);
            src += src_shift;
        }
        mask_coder.expand(buf, matrices * CompressionCodecT64::MATRIX_SIZE);
        store<T>(buf, dst, matrices * CompressionCodecT64::MATRIX_SIZE);
        dst += matrices * dst_shift;
        i += matrices;
    }

    if (tail)
    {
        reverseTransposeLittleEndian<T, full>(src, buf, num_bits, tail);
        mask_coder.expand(buf, tail);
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
    const bool legacy = readLegacyBigEndianT64();
    MinMaxType<T> min;
    MinMaxType<T> max;

    /// Read header
    {
        if (bytes_size < CompressionCodecT64::HEADER_SIZE)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress T64-encoded data: compressed size ({}) is too small"
                            " to contain the min/max header ({} bytes)", bytes_size, CompressionCodecT64::HEADER_SIZE);
        min = legacy ? unalignedLoad<MinMaxType<T>>(src) : unalignedLoadLittleEndian<MinMaxType<T>>(src);
        max = legacy ? unalignedLoad<MinMaxType<T>>(src + 8) : unalignedLoadLittleEndian<MinMaxType<T>>(src + 8);
        src += CompressionCodecT64::HEADER_SIZE;
        bytes_size -= CompressionCodecT64::HEADER_SIZE;
    }

    UInt32 num_bits = getValuableBitsNumber(min, max);
    if (!num_bits)
    {
        T min_value = static_cast<T>(min);
        if (!legacy)
            transformEndianness<std::endian::little>(min_value);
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

    if constexpr (std::endian::native == std::endian::big)
    {
        if (!legacy)
        {
            T values[CompressionCodecT64::MATRIX_SIZE];
            for (UInt32 i = 0; i < num_full + (tail != 0); ++i)
            {
                const UInt32 count = i < num_full ? CompressionCodecT64::MATRIX_SIZE : tail;
                reverseTransposeLittleEndian<T, full>(src, values, num_bits, count, common_negative, common_positive, sign_bit);
                store(values, dst, count);
                src += src_shift;
                dst += count * sizeof(T);
            }
            return static_cast<UInt32>(dst - original_dst);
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
    if (!isMaskVariant(variant) && readLegacyBigEndianT64())
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot write T64 blocks in legacy big-endian read mode");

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
    /// The variant is chosen by the data, not by the codec, so the gate of the variants is checked here.
    if (refuse_gated_codecs && isMaskVariant(saved_variant))
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "The 'byte_mask' and 'bit_mask' variants of codec T64 are not accepted in compressed data received from a client or "
            "another server, because they are gated by the '{}' setting. You can allow them with the "
            "'allow_experimental_codecs_in_received_data' setting",
            MASK_VARIANTS_GATE_SETTING_NAME);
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
