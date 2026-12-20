#pragma clang diagnostic ignored "-Wreserved-identifier"

#include <Common/SipHash.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/CompressionInfo.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
#include <DataTypes/IDataType.h>
#include <base/unaligned.h>
#include <base/sanitizer_defs.h>

#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTLiteral.h>

#include <algorithm>
#include <cstring>
#include <type_traits>
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/** NOTE DoubleDelta is surprisingly bad name. The only excuse is that it comes from an academic paper.
  * Most people will think that "double delta" is just applying delta transform twice.
  * But in fact it is something more than applying delta transform twice.
  */

/** DoubleDelta column codec implementation.
 *
 * Based on Gorilla paper: http://www.vldb.org/pvldb/vol8/p1816-teller.pdf, which was extended
 * to support 64bit types. The drawback is 1 extra bit for 32-bit wide deltas: 5-bit prefix
 * instead of 4-bit prefix.
 *
 * This codec is best used against monotonic integer sequences with constant (or almost constant)
 * stride, like event timestamp for some monitoring application.
 *
 * Given input sequence a: [a0, a1, ... an]:
 *
 * First, write number of items (sizeof(int32)*8 bits):                n
 * Then write first item as is (sizeof(a[0])*8 bits):                  a[0]
 * Second item is written as delta (sizeof(a[0])*8 bits):              a[1] - a[0]
 * Loop over remaining items and calculate double delta:
 *   double_delta = a[i] - 2 * a[i - 1] + a[i - 2]
 *   Write it in compact binary form
 *   if double_delta == 0:
 *      write 1bit:                                                    0
 *   else if -63 < double_delta < 64:
 *      write 2 bit prefix:                                            10
 *      write sign bit (1 if signed):                                  x
 *      write 7-1 bits of abs(double_delta) - 1:                       xxxxxx
 *   else if -255 < double_delta < 256:
 *      write 3 bit prefix:                                            110
 *      write sign bit (1 if signed):                                  x
 *      write 9-1 bits of abs(double_delta) - 1:                       xxxxxxxx
 *   else if -2047 < double_delta < 2048:
 *      write 4 bit prefix:                                            1110
 *      write sign bit (1 if signed):                                  x
 *      write 12-1 bits of abs(double_delta) - 1:                      xxxxxxxxxxx
 *   else if double_delta fits into 32-bit int:
 *      write 5 bit prefix:                                            11110
 *      write sign bit (1 if signed):                                  x
 *      write 32-1 bits of abs(double_delta) - 1:                      xxxxxxxxxxx...
 *   else
 *      write 5 bit prefix:                                            11111
 *      write sign bit (1 if signed):                                  x
 *      write 64-1 bits of abs(double_delta) - 1:                      xxxxxxxxxxx...
 *
 * @example sequence of UInt8 values [1, 2, 3, 4, 5, 6, 7, 8, 9 10] is encoded as (codec header is omitted):
 *
 * .- 4-byte little-endian sequence length (10 == 0xa)
 * |               .- 1 byte (sizeof(UInt8) a[0]                                            : 0x01
 * |               |   .- 1 byte of delta: a[1] - a[0] = 2 - 1 = 1                          : 0x01
 * |               |   |   .- 8 zero bits since double delta for remaining 8 elements was 0 : 0x00
 * v_______________v___v___v___
 * \x0a\x00\x00\x00\x01\x01\x00
 *
 * @example sequence of Int16 values [-10, 10, -20, 20, -40, 40] is encoded as:
 *
 * .- 4-byte little endian sequence length = 6                                 : 0x00000006
 * |                .- 2 bytes (sizeof(Int16) a[0] as UInt16 = -10             : 0xfff6
 * |                |       .- 2 bytes of delta: a[1] - a[0] = 10 - (-10) = 20 : 0x0014
 * |                |       |       .- 4 encoded double deltas (see below)
 * v_______________ v______ v______ v______________________
 * \x06\x00\x00\x00\xf6\xff\x14\x00\xb8\xe2\x2e\xb1\xe4\x58
 *
 * 4 binary encoded double deltas (\xb8\xe2\x2e\xb1\xe4\x58):
 * double_delta (DD) = -20 - 2 * 10 + (-10) = -50
 * .- 2-bit prefix                                                         : 0b10
 * | .- sign-bit                                                           : 0b1
 * | |.- abs(DD) - 1 = 49                                                  : 0b110001
 * | ||
 * | ||      DD = 20 - 2 * (-20) + 10 = 70
 * | ||      .- 3-bit prefix                                               : 0b110
 * | ||      |  .- sign bit                                                : 0b0
 * | ||      |  |.- abs(DD) - 1 = 69                                       : 0b1000101
 * | ||      |  ||
 * | ||      |  ||        DD = -40 - 2 * 20 + (-20) = -100
 * | ||      |  ||        .- 3-bit prefix                                  : 0b110
 * | ||      |  ||        |    .- sign-bit                                 : 0b0
 * | ||      |  ||        |    |.- abs(DD) - 1 = 99                        : 0b1100011
 * | ||      |  ||        |    ||
 * | ||      |  ||        |    ||       DD = 40 - 2 * (-40) + 20 = 140
 * | ||      |  ||        |    ||       .- 3-bit prefix                    : 0b110
 * | ||      |  ||        |    ||       |  .- sign bit                     : 0b0
 * | ||      |  ||        |    ||       |  |.- abs(DD) - 1 = 139           : 0b10001011
 * | ||      |  ||        |    ||       |  ||
 * V_vv______V__vv________V____vv_______V__vv________,- padding bits
 * 10111000 11100010 00101110 10110001 11100100 01011000
 *
 * Compatibility tests check the encoded bytes for predefined sequences.
 */
class CompressionCodecDoubleDelta : public ICompressionCodec
{
public:
    explicit CompressionCodecDoubleDelta(UInt8 data_bytes_size_);

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;

    void updateHash(SipHash & hash) const override;

protected:

    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override;

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return false; }
    [[nodiscard]] bool isDeltaCompression() const override { return true; }
    [[nodiscard]] String getDescription() const override { return "Stores difference between neighboring delta values; suitable for time series data."; }

private:
    UInt8 data_bytes_size;
};


namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int LOGICAL_ERROR;
}

namespace
{

inline Int64 getMaxValueForByteSize(Int8 byte_size)
{
    switch (byte_size)
    {
        case sizeof(UInt8):
            return std::numeric_limits<Int8>::max();
        case sizeof(UInt16):
            return std::numeric_limits<Int16>::max();
        case sizeof(UInt32):
            return std::numeric_limits<Int32>::max();
        case sizeof(UInt64):
            return std::numeric_limits<Int64>::max();
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "only 1, 2, 4 and 8 data sizes are supported");
    }
}

struct WriteSpec
{
    const UInt8 prefix_bits;
    const UInt8 prefix;
    const UInt8 data_bits;

    [[nodiscard]] constexpr unsigned bitCount() const { return prefix_bits + data_bits; }
};

constexpr WriteSpec ZERO{1, 0b0, 0};
constexpr WriteSpec SMALL{2, 0b10, 7};
constexpr WriteSpec MEDIUM{3, 0b110, 9};
constexpr WriteSpec LARGE{4, 0b1110, 12};
constexpr WriteSpec DELTA_32{5, 0b11110, 32};
constexpr WriteSpec DELTA_64{5, 0b11111, 64};

template <typename T>
WriteSpec getDeltaWriteSpec(const T & value)
{
    // TODO: to speed up things a bit by counting number of leading zeroes instead of doing lots of comparisons
    if (value > -63 && value < 64)
    {
        return SMALL;
    }
    if (value > -255 && value < 256)
    {
        return MEDIUM;
    }
    if (value > -2047 && value < 2048)
    {
        return LARGE;
    }
    if (value > std::numeric_limits<Int32>::min() && value < std::numeric_limits<Int32>::max())
    {
        return DELTA_32;
    }

    return DELTA_64;
}

WriteSpec getDeltaMaxWriteSpecByteSize(UInt8 data_bytes_size)
{
    return getDeltaWriteSpec(getMaxValueForByteSize(data_bytes_size));
}

UInt32 getCompressedHeaderSize(UInt8 data_bytes_size)
{
    const UInt8 items_count_size = 4;
    const UInt8 first_delta_bytes_size = data_bytes_size;

    return items_count_size + data_bytes_size + first_delta_bytes_size;
}

UInt64 getCompressedDataSize(UInt8 data_bytes_size, UInt32 uncompressed_size)
{
    const UInt64 items_count = uncompressed_size / data_bytes_size;
    const auto double_delta_write_spec = getDeltaMaxWriteSpecByteSize(data_bytes_size);

    const UInt64 max_item_size_bits = double_delta_write_spec.bitCount();

    // + 7 is to round up to next byte.
    return (items_count * max_item_size_bits + 7) / 8;
}

using BitBuffer = unsigned __int128;

/// Double delta coding is modular arithmetic by definition. The deltas wrap around, and the
/// decoder recovers the original values by wrapping back.
template <typename ValueType>
UInt32 NO_SANITIZE_UNSIGNED_OVERFLOW compressDataForType(const char * source, UInt32 source_size, char * dest)
{
    static_assert(is_unsigned_v<ValueType>);
    if (source_size % sizeof(ValueType) != 0)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with DoubleDelta codec, data size {} is not aligned to {}",
                        source_size, sizeof(ValueType));

    const UInt32 items_count = source_size / sizeof(ValueType);
    unalignedStoreLittleEndian<UInt32>(dest, items_count);
    UInt32 pos = sizeof(items_count);
    if (!items_count)
        return pos;

    const ValueType first = unalignedLoadLittleEndian<ValueType>(source);
    unalignedStoreLittleEndian<ValueType>(dest + pos, first);
    pos += sizeof(ValueType);
    if (items_count == 1)
        return pos;

    ValueType value = unalignedLoadLittleEndian<ValueType>(source + sizeof(ValueType));
    ValueType delta = value - first;
    unalignedStoreLittleEndian<ValueType>(dest + pos, delta);
    pos += sizeof(ValueType);

    /// The low `pending` bits hold the unwritten suffix. Each append adds at most 64 bits,
    /// so at most one complete word needs to be flushed.
    const UInt64 capacity = pos + getCompressedDataSize(sizeof(ValueType), source_size - 2 * sizeof(ValueType));
    BitBuffer bits = 0;
    unsigned pending = 0;
    auto append = [&](unsigned width, UInt64 payload)
    {
        bits = (bits << width) | payload;
        pending += width;
        if (pending >= 64)
        {
            pending -= 64;
            if (capacity - pos < sizeof(UInt64)) [[unlikely]]
                throw Exception(ErrorCodes::CANNOT_COMPRESS, "Insufficient buffer for double-delta-encoded data");
            unalignedStoreBigEndian<UInt64>(dest + pos, static_cast<UInt64>(bits >> pending));
            pos += sizeof(UInt64);
        }
    };

    for (UInt32 i = 2; i < items_count; ++i)
    {
        const ValueType next = unalignedLoadLittleEndian<ValueType>(source + i * sizeof(ValueType));
        const ValueType next_delta = next - value;
        const ValueType change = next_delta - delta;
        value = next;
        delta = next_delta;

        if (change == 0)
        {
            /// Check the endpoint first to reject short runs cheaply, then verify every intermediate value.
            constexpr unsigned run = 32;
            if (items_count - i >= run)
            {
                const auto last = static_cast<ValueType>(value + UInt64{run - 1} * delta);
                if (unalignedLoadLittleEndian<ValueType>(source + (i + run - 1) * sizeof(ValueType)) == last)
                {
                    ValueType mismatch = 0;
                    for (unsigned j = 1; j < run - 1; ++j)
                    {
                        const auto expected = static_cast<ValueType>(value + UInt64{j} * delta);
                        mismatch |= unalignedLoadLittleEndian<ValueType>(source + (i + j) * sizeof(ValueType)) ^ expected;
                    }
                    if (!mismatch)
                    {
                        append(run, 0);
                        i += run - 1;
                        value = last;
                        continue;
                    }
                }
            }
            append(1, 0);
            continue;
        }

        /// The wrapped difference is reinterpreted as signed and sign-extended on purpose, also for 8-bit types.
        const Int64 double_delta = static_cast<std::make_signed_t<ValueType>>(change); // NOLINT(bugprone-signed-char-misuse,cert-str34-c)
        const UInt64 sign = double_delta < 0;
        /// Store the magnitude minus one. Complementing negative values also handles the signed minimum.
        const UInt64 magnitude = sign ? ~static_cast<UInt64>(double_delta) : static_cast<UInt64>(double_delta) - 1;
        const auto spec = getDeltaWriteSpec(double_delta);
        const UInt64 payload = (sign << (spec.data_bits - 1)) | magnitude;
        if (spec.data_bits == 64)
        {
            append(spec.prefix_bits, spec.prefix);
            append(spec.data_bits, payload);
        }
        else
            append(spec.bitCount(), (static_cast<UInt64>(spec.prefix) << spec.data_bits) | payload);
    }

    const unsigned tail_size = (pending + 7) / 8;
    if (capacity - pos < tail_size) [[unlikely]]
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Insufficient buffer for double-delta-encoded data");
    char tail[sizeof(UInt64)];
    unalignedStoreBigEndian<UInt64>(tail, static_cast<UInt64>(bits << (64 - pending)));
    memcpy(dest + pos, tail, tail_size);
    return pos + tail_size;
}

/// At most seven leading bits of the first word have already been consumed.
/// All prefixes in the batch must fit in the remaining bits, even if the last payload does not.
template <WriteSpec spec, unsigned count>
bool matchesPrefixes(UInt64 word)
{
    static_assert((count - 1) * spec.bitCount() + spec.prefix_bits <= 64 - 7);
    constexpr auto repeat = [](UInt64 prefix)
    {
        UInt64 result = 0;
        for (unsigned i = 0; i < count; ++i)
            result |= prefix << (64 - spec.prefix_bits - i * spec.bitCount());
        return result;
    };
    constexpr UInt64 mask = repeat((1U << spec.prefix_bits) - 1);
    return (word & mask) == repeat(spec.prefix);
}

inline UInt64 NO_SANITIZE_UNSIGNED_OVERFLOW decodeDoubleDelta(UInt64 payload, unsigned data_bits)
{
    const UInt64 sign = UInt64{1} << (data_bits - 1);
    const UInt64 magnitude = (payload & (sign - 1)) + 1;
    return (payload & sign) ? -magnitude : magnitude;
}

template <typename ValueType, WriteSpec spec, unsigned count, typename Word>
void NO_SANITIZE_UNSIGNED_OVERFLOW decodeBatch(Word bits, char * dest, UInt64 & value, UInt64 & delta)
{
    static_assert(count * spec.bitCount() <= sizeof(Word) * 8 - 7);
    for (unsigned i = 0; i < count; ++i)
    {
        if constexpr (spec.data_bits != 0)
        {
            const auto payload = static_cast<UInt64>(bits >> (sizeof(Word) * 8 - (i + 1) * spec.bitCount()));
            delta += decodeDoubleDelta(payload, spec.data_bits);
        }
        value += delta;
        unalignedStoreLittleEndian<ValueType>(dest + i * sizeof(ValueType), static_cast<ValueType>(value));
    }
}

template <typename ValueType>
UInt32 NO_SANITIZE_UNSIGNED_OVERFLOW decompressDataForType(const char * source, UInt32 source_size, char * dest, UInt32 output_size)
{
    static_assert(is_unsigned_v<ValueType>);

    if (source_size < sizeof(UInt32))
        return 0;

    UInt32 remaining = unalignedLoadLittleEndian<UInt32>(source);
    source += sizeof(remaining);
    source_size -= sizeof(remaining);
    if (remaining != output_size / sizeof(ValueType) || source_size < std::min<UInt32>(remaining, 2) * sizeof(ValueType))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress double-delta-encoded data");
    if (!remaining)
        return 0;

    /// Modular addition gives the same low bits when narrowed only at the store.
    UInt64 value = unalignedLoadLittleEndian<ValueType>(source);
    unalignedStoreLittleEndian<ValueType>(dest, static_cast<ValueType>(value));
    if (remaining == 1)
        return sizeof(ValueType);

    UInt64 delta = unalignedLoadLittleEndian<ValueType>(source + sizeof(ValueType));
    value += delta;
    unalignedStoreLittleEndian<ValueType>(dest + sizeof(ValueType), static_cast<ValueType>(value));
    source += 2 * sizeof(ValueType);
    source_size -= 2 * sizeof(ValueType);
    dest += 2 * sizeof(ValueType);
    remaining -= 2;

    size_t bit_offset = 0;
    while (remaining)
    {
        const size_t byte_offset = bit_offset / 8;
        const char * pos = source + byte_offset;
        /// Zero-pad the last word locally. Check consumption against the real size below.
        char tail[sizeof(BitBuffer)];
        if (source_size - byte_offset < sizeof(tail)) [[unlikely]]
        {
            memset(tail, 0, sizeof(tail));
            memcpy(tail, pos, source_size - byte_offset);
            pos = tail;
        }

        const UInt64 word = unalignedLoadBigEndian<UInt64>(pos) << (bit_offset % 8);
        unsigned count = 0;
        if (matchesPrefixes<ZERO, 32>(word) && remaining >= 32)
        {
            decodeBatch<ValueType, ZERO, 32>(word, dest, value, delta);
            count = 32;
            bit_offset += 32;
        }
        else if (matchesPrefixes<SMALL, 4>(word) && remaining >= 4)
        {
            decodeBatch<ValueType, SMALL, 4>(word, dest, value, delta);
            count = 4;
            bit_offset += count * SMALL.bitCount();
        }
        else if ((word >> 62) < 0b11)
        {
            /// A single zero or small difference in a mixed sequence.
            const bool nonzero = word >> 63;
            if (nonzero)
                delta += decodeDoubleDelta(word >> (64 - SMALL.bitCount()), SMALL.data_bits);
            value += delta;
            unalignedStoreLittleEndian<ValueType>(dest, static_cast<ValueType>(value));
            count = 1;
            bit_offset += nonzero ? SMALL.bitCount() : ZERO.bitCount();
        }
        else if (matchesPrefixes<DELTA_32, 2>(word) && remaining >= 2)
        {
            decodeBatch<ValueType, DELTA_32, 2>(unalignedLoadBigEndian<BitBuffer>(pos) << (bit_offset % 8), dest, value, delta);
            count = 2;
            bit_offset += count * DELTA_32.bitCount();
        }
        else if (matchesPrefixes<DELTA_64, 1>(word))
        {
            decodeBatch<ValueType, DELTA_64, 1>(unalignedLoadBigEndian<BitBuffer>(pos) << (bit_offset % 8), dest, value, delta);
            count = 1;
            bit_offset += DELTA_64.bitCount();
        }
        else if (matchesPrefixes<MEDIUM, 2>(word) && remaining >= 2)
        {
            decodeBatch<ValueType, MEDIUM, 2>(word, dest, value, delta);
            count = 2;
            bit_offset += count * MEDIUM.bitCount();
        }
        else if (matchesPrefixes<LARGE, 3>(word) && remaining >= 3)
        {
            decodeBatch<ValueType, LARGE, 3>(word, dest, value, delta);
            count = 3;
            bit_offset += count * LARGE.bitCount();
        }
        else
        {
            /// The remaining prefixes are 110, 1110 and 11110. Bits three and four distinguish them.
            constexpr WriteSpec specs[] = {MEDIUM, MEDIUM, LARGE, DELTA_32};
            const auto & spec = specs[(word >> 60) & 3];
            delta += decodeDoubleDelta(word >> (64 - spec.bitCount()), spec.data_bits);
            value += delta;
            unalignedStoreLittleEndian<ValueType>(dest, static_cast<ValueType>(value));
            count = 1;
            bit_offset += spec.bitCount();
        }

        if (bit_offset > static_cast<size_t>(source_size) * 8) [[unlikely]]
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Unexpected end of double-delta-encoded data");
        remaining -= count;
        dest += count * sizeof(ValueType);
    }

    return output_size;
}

/// Returns nullopt if the codec is not applicable to the type and `throw_if_not_applicable` is false.
std::optional<UInt8> getDataBytesSize(const IDataType & column_type, bool throw_if_not_applicable)
{
    if (!column_type.isValueRepresentedByNumber())
    {
        if (!throw_if_not_applicable)
            return {};
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec DoubleDelta is not applicable for {} because the data type is not numeric",
            column_type.getName());
    }

    const size_t max_size = column_type.getSizeOfValueInMemory();
    if (max_size == 1 || max_size == 2 || max_size == 4 || max_size == 8)
        return static_cast<UInt8>(max_size);

    if (!throw_if_not_applicable)
        return {};
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Codec DoubleDelta is only applicable for data types of size 1, 2, 4, 8 bytes. Given type {}",
        column_type.getName());
}

}


CompressionCodecDoubleDelta::CompressionCodecDoubleDelta(UInt8 data_bytes_size_)
    : data_bytes_size(data_bytes_size_)
{
}

ASTPtr CompressionCodecDoubleDelta::getCodecDescription() const
{
    return makeCodecDescription("DoubleDelta");
}

uint8_t CompressionCodecDoubleDelta::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::DoubleDelta);
}

void CompressionCodecDoubleDelta::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true);
    hash.update(data_bytes_size);
}

UInt32 CompressionCodecDoubleDelta::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    const UInt64 result = 2 // common header
            + data_bytes_size // max bytes skipped if source is not properly aligned.
            + getCompressedHeaderSize(data_bytes_size) // data-specific header
            + getCompressedDataSize(data_bytes_size, uncompressed_size);

    /// The block header stores the compressed block size as UInt32.
    if (result > std::numeric_limits<UInt32>::max() - getHeaderSize())
        throw Exception(ErrorCodes::CANNOT_COMPRESS,
            "Cannot compress with DoubleDelta codec, block of {} bytes is too large: worst-case compressed size {} does not fit into 32 bits",
            uncompressed_size, result);

    return static_cast<UInt32>(result);
}

UInt32 CompressionCodecDoubleDelta::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    UInt8 bytes_to_skip = source_size % data_bytes_size;
    dest[0] = data_bytes_size;
    dest[1] = bytes_to_skip; /// unused (backward compatibility)
    memcpy(&dest[2], source, bytes_to_skip);
    size_t start_pos = 2 + bytes_to_skip;
    UInt32 compressed_size = 0;

    switch (data_bytes_size)
    {
    case 1:
        compressed_size = compressDataForType<UInt8>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 2:
        compressed_size = compressDataForType<UInt16>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 4:
        compressed_size = compressDataForType<UInt32>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    case 8:
        compressed_size = compressDataForType<UInt64>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos]);
        break;
    default:
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compress to double delta-encoded data. Invalid byte size {}", UInt32{data_bytes_size});
    }

    return 1 + 1 + compressed_size + UInt32(bytes_to_skip);
}

UInt32 CompressionCodecDoubleDelta::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    if (source_size < 2)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress double-delta encoded data. File has wrong header");

    UInt8 bytes_size = source[0];

    if (bytes_size != 1 && bytes_size != 2 && bytes_size != 4 && bytes_size != 8)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress double-delta encoded data. File has wrong header");

    UInt8 bytes_to_skip = uncompressed_size % bytes_size;
    UInt32 output_size = uncompressed_size - bytes_to_skip;

    if (static_cast<UInt32>(2 + bytes_to_skip) > source_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress double-delta encoded data. File has wrong header");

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
    default:
        /// This should be unreachable due to the check above
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Cannot decompress with codec 'double-delta'. File has incorrect width ({})", UInt32{bytes_size});
    }
}

void registerCodecDoubleDelta(CompressionCodecFactory & factory)
{
    UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::DoubleDelta);

    auto reg_func = [&](const ASTPtr & arguments, const IDataType * column_type) -> CompressionCodecPtr
    {
        /// Default bytes size is 1
        UInt8 data_bytes_size = 1;

        // But always check against column_type if available to ensure it is also a valid type
        if (column_type != nullptr)
            data_bytes_size = *getDataBytesSize(*column_type, /*throw_if_not_applicable=*/ true);

        // Finally try to use a user argument if specified.
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() > 1)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "DoubleDelta codec must have 1 parameter, given {}", arguments->children.size());

            const auto children = arguments->children;
            const auto * literal = children[0]->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::Which::UInt64)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "DoubleDelta codec argument must be unsigned integer");

            const size_t user_bytes_size = literal->value.safeGet<UInt64>();
            if (user_bytes_size != 1 && user_bytes_size != 2 && user_bytes_size != 4 && user_bytes_size != 8)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Argument value for DoubleDelta codec can be 1, 2, 4 or 8, given {}", user_bytes_size);

            /// TODO: Maybe we should add some check between both values here instead of just override.
            data_bytes_size = static_cast<UInt8>(user_bytes_size);
        }

        return std::make_shared<CompressionCodecDoubleDelta>(data_bytes_size);
    };

    factory.registerCompressionCodecWithType("DoubleDelta", method_code, reg_func,
        {.is_applicable_to_type = [](const IDataType & type) { return getDataBytesSize(type, /*throw_if_not_applicable=*/ false).has_value(); }});
}

CompressionCodecPtr getCompressionCodecDoubleDelta(UInt8 data_bytes_size)
{
    return std::make_shared<CompressionCodecDoubleDelta>(data_bytes_size);
}

}
