#include <Compression/ICompressionCodec.h>
#include <Compression/CompressionInfo.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
#include <DataTypes/IDataType.h>
#include <base/extended_types.h>
#include <base/unaligned.h>
#include <base/sanitizer_defs.h>
#include <Parsers/IAST.h>
#include <Parsers/ASTLiteral.h>

#include <cstring>
#include <utility>


namespace DB
{

class CompressionCodecDelta : public ICompressionCodec
{
public:
    explicit CompressionCodecDelta(UInt8 delta_bytes_size_);

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;

    void updateHash(SipHash & hash) const override;

protected:
    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;
    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override { return uncompressed_size + 2; }

    [[nodiscard]] bool isCompression() const override { return false; }
    [[nodiscard]] bool isGenericCompression() const override { return false; }
    [[nodiscard]] bool isDeltaCompression() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "Preprocessor (should be followed by some compression codec). Stores difference between neighboring values; good for monotonically increasing or decreasing data.";
    }


private:
    const UInt8 delta_bytes_size;
};


namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

CompressionCodecDelta::CompressionCodecDelta(UInt8 delta_bytes_size_)
    : delta_bytes_size(delta_bytes_size_)
{
}

ASTPtr CompressionCodecDelta::getCodecDescription() const
{
    return makeCodecDescription("Delta", {make_intrusive<ASTLiteral>(static_cast<UInt64>(delta_bytes_size))});
}

uint8_t CompressionCodecDelta::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::Delta);
}

void CompressionCodecDelta::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true);
}

namespace
{

/// The supported sizes of a value in bytes. 16 and 32 are for the wide types such as `UInt128`, `Int256` or `Decimal256`,
/// but any fixed-size type of a supported size is accepted (`UUID`, `IPv6`, `FixedString(16)`, ...).
/// The same set is valid for the explicit argument of the codec and for the size stored in the header of the compressed data.
bool isValidDeltaBytesSize(size_t size)
{
    return size == 1 || size == 2 || size == 4 || size == 8 || size == 16 || size == 32;
}

/// Delta coding is modular arithmetic by definition: the difference of two values wraps around,
/// and the decoder recovers the original value by wrapping back.
template <typename T>
void NO_SANITIZE_UNSIGNED_OVERFLOW compressDataForType(const char * source, UInt32 source_size, char * dest)
{
    if (source_size % sizeof(T) != 0)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with Delta codec, data size {} is not aligned to {}", source_size, sizeof(T));

    T prev_src = 0;
    const char * const source_end = source + source_size;
    while (source < source_end)
    {
        T curr_src = unalignedLoadLittleEndian<T>(source);
        unalignedStoreLittleEndian<T>(dest, curr_src - prev_src);
        prev_src = curr_src;

        source += sizeof(T);
        dest += sizeof(T);
    }
}

/** Delta decoding is an inclusive prefix sum of the deltas, and the scalar loop is limited by the
  * loop-carried accumulator to at most one element per cycle. Instead, process the data in 16-byte
  * registers: log2(lanes) shift-and-add steps compute the prefix sum within a register, then the
  * running total of all previous registers is added to every lane, and the last lane becomes the
  * running total for the next register.
  *
  * The kernel is written with generic clang vectors; the shuffles compile to single instructions
  * on the SSE2 (x86_64) and NEON (AArch64) baselines, so no arch-specific code or runtime dispatch
  * is needed. Lanes are loaded in native byte order, so the fast path also requires a little-endian
  * build to match the little-endian on-disk format; others fall back to the scalar loop below.
  */
#if (((defined(__x86_64__) || defined(__i386__)) && defined(__SSE2__)) || (defined(__aarch64__) && defined(__ARM_NEON))) \
    && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define DELTA_CODEC_SIMD_DECOMPRESS

template <typename T>
using DeltaVec [[gnu::vector_size(16)]] = T;

/// Shift the lanes up by `shift` positions, filling the low lanes with zeros.
template <size_t shift, typename T, size_t... lane>
DeltaVec<T> shiftLanesIn(DeltaVec<T> x, std::index_sequence<lane...>)
{
    return __builtin_shufflevector(DeltaVec<T>{}, x, (lane < shift ? 0 : sizeof...(lane) + lane - shift)...);
}

template <typename T, size_t... lane>
DeltaVec<T> broadcastLastLane(DeltaVec<T> x, std::index_sequence<lane...>)
{
    return __builtin_shufflevector(x, x, (lane * 0 + sizeof...(lane) - 1)...);
}

template <typename T>
T decompressBlocks(const char * source, char * dest, size_t blocks)
{
    constexpr size_t lanes = 16 / sizeof(T);
    constexpr auto index = std::make_index_sequence<lanes>{};

    DeltaVec<T> sum{};
    for (size_t i = 0; i < blocks; ++i)
    {
        DeltaVec<T> x;
        memcpy(&x, source + i * 16, 16);
        if constexpr (lanes >= 2)
            x += shiftLanesIn<1>(x, index);
        if constexpr (lanes >= 4)
            x += shiftLanesIn<2>(x, index);
        if constexpr (lanes >= 8)
            x += shiftLanesIn<4>(x, index);
        if constexpr (lanes >= 16)
            x += shiftLanesIn<8>(x, index);
        /// Update the running total from the local prefix sum, so that the broadcast stays off
        /// the loop-carried dependency chain (which is then a single addition).
        const DeltaVec<T> carry = broadcastLastLane(x, index);
        x += sum;
        sum += carry;
        memcpy(dest + i * 16, &x, 16);
    }
    return sum[0];
}

#endif

template <typename T>
NO_SANITIZE_UNSIGNED_OVERFLOW
UInt32 decompressDataForType(const char * source, UInt32 source_size, char * dest, UInt32 output_size)
{
    if (source_size % sizeof(T) != 0)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Delta-encoded data, data size {} is not aligned to {}", source_size, sizeof(T));

    if (source_size > output_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress delta-encoded data: {} bytes of data do not fit into the output of {} bytes", source_size, output_size);

    T accumulator{};
    const char * const source_end = source + source_size;

#ifdef DELTA_CODEC_SIMD_DECOMPRESS
    /// Wide integers are not vector element types, and a 16-byte register holds at most one of them anyway.
    if constexpr (sizeof(T) <= 8)
    {
        const size_t blocks = source_size / 16;
        accumulator = decompressBlocks<T>(source, dest, blocks);
        source += blocks * 16;
        dest += blocks * 16;
    }
#endif

    while (source < source_end)
    {
        accumulator += unalignedLoadLittleEndian<T>(source);
        unalignedStoreLittleEndian<T>(dest, accumulator);
        source += sizeof(T);
        dest += sizeof(T);
    }

    return source_size;
}

}

UInt32 CompressionCodecDelta::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    UInt8 bytes_to_skip = source_size % delta_bytes_size;
    dest[0] = delta_bytes_size;
    dest[1] = bytes_to_skip; /// unused (backward compatibility)
    memcpy(&dest[2], source, bytes_to_skip);
    size_t start_pos = 2 + bytes_to_skip;
    switch (delta_bytes_size)
    {
    case 1:
        compressDataForType<UInt8>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 2:
        compressDataForType<UInt16>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 4:
        compressDataForType<UInt32>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 8:
        compressDataForType<UInt64>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 16:
        compressDataForType<UInt128>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 32:
        compressDataForType<UInt256>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    default:
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compress to delta-encoded data. Invalid byte size {}", UInt32{delta_bytes_size});
    }
    return 1 + 1 + source_size;
}

UInt32 CompressionCodecDelta::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    if (source_size < 2)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress delta-encoded data. File has wrong header");

    if (uncompressed_size == 0)
        return 0;

    UInt8 bytes_size = source[0];

    if (!isValidDeltaBytesSize(bytes_size))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress delta-encoded data. File has wrong header");

    UInt8 bytes_to_skip = uncompressed_size % bytes_size;
    UInt32 output_size = uncompressed_size - bytes_to_skip;

    if (static_cast<UInt32>(2 + bytes_to_skip) > source_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress delta-encoded data. File has wrong header");

    memcpy(dest, &source[2], bytes_to_skip);
    UInt32 source_size_no_header = source_size - bytes_to_skip - 2;
    switch (bytes_size)
    {
    case 1:
        return bytes_to_skip + decompressDataForType<UInt8>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], output_size);
    case 2:
        return bytes_to_skip + decompressDataForType<UInt16>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], output_size);
    case 4:
        return bytes_to_skip + decompressDataForType<UInt32>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], output_size);
    case 8:
        return bytes_to_skip + decompressDataForType<UInt64>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], output_size);
    case 16:
        return bytes_to_skip + decompressDataForType<UInt128>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], output_size);
    case 32:
        return bytes_to_skip + decompressDataForType<UInt256>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], output_size);
    default:
        /// This should be unreachable due to the check above
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot decompress delta-encoded data. File has unknown byte size {}", UInt32{bytes_size});
    }
}

namespace
{

/// Returns nullopt if the codec is not applicable to the type and `throw_if_not_applicable` is false.
std::optional<UInt8> getDeltaBytesSize(const IDataType & column_type, bool throw_if_not_applicable)
{
    if (!column_type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
    {
        if (!throw_if_not_applicable)
            return {};
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec Delta is not applicable for {} because the data type is not of fixed size",
            column_type.getName());
    }

    size_t max_size = column_type.getSizeOfValueInMemory();
    if (isValidDeltaBytesSize(max_size))
        return static_cast<UInt8>(max_size);
    if (!throw_if_not_applicable)
        return {};
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Codec Delta is only applicable for data types of size 1, 2, 4, 8, 16, 32 bytes. Given type {}",
        column_type.getName());
}

}

void registerCodecDelta(CompressionCodecFactory & factory)
{
    UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::Delta);
    auto codec_builder = [&](const ASTPtr & arguments, const IDataType * column_type) -> CompressionCodecPtr
    {
        /// Default bytes size is 1.
        UInt8 delta_bytes_size = 1;

        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() > 1)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "Delta codec must have 1 parameter, given {}", arguments->children.size());

            const auto children = arguments->children;
            const auto * literal = children[0]->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::Which::UInt64)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Delta codec argument must be unsigned integer");

            size_t user_bytes_size = literal->value.safeGet<UInt64>();
            if (!isValidDeltaBytesSize(user_bytes_size))
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Delta value for delta codec can be 1, 2, 4, 8, 16 or 32, given {}", user_bytes_size);
            delta_bytes_size = static_cast<UInt8>(user_bytes_size);
        }
        else if (column_type)
        {
            delta_bytes_size = *getDeltaBytesSize(*column_type, /*throw_if_not_applicable=*/ true);
        }

        return std::make_shared<CompressionCodecDelta>(delta_bytes_size);
    };
    factory.registerCompressionCodecWithType("Delta", method_code, codec_builder,
        {.is_applicable_to_type = [](const IDataType & type) { return getDeltaBytesSize(type, /*throw_if_not_applicable=*/ false).has_value(); },
         .fixes_width_without_type = true});
}

CompressionCodecPtr getCompressionCodecDelta(UInt8 delta_bytes_size)
{
    return std::make_shared<CompressionCodecDelta>(delta_bytes_size);
}

}
