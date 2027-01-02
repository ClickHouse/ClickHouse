#pragma clang diagnostic ignored "-Wreserved-identifier"

#include <Common/SipHash.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/CompressionInfo.h>
#include <Compression/CompressionFactory.h>
#include <Compression/registerCompressionCodecs.h>
#include <DataTypes/IDataType.h>
#include <base/unaligned.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTLiteral.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>


namespace DB
{

/** Gorilla column codec implementation.
 *
 * Based on Gorilla paper: https://dl.acm.org/doi/10.14778/2824032.2824078
 *
 * This codec is best used against monotonic floating sequences, like CPU usage percentage
 * or any other gauge.
 *
 * Given input sequence a: [a0, a1, ... an]
 *
 * First, write number of items (sizeof(int32)*8 bits):                n
 * Then write first item as is (sizeof(a[0])*8 bits):                  a[0]
 * Loop over remaining items and calculate xor_diff:
 *   xor_diff = a[i] ^ a[i - 1] (e.g. 00000011'10110100)
 *   Write it most significant bit first
 *   if xor_diff == 0:
 *       write 1 bit:                                                  0
 *   else:
 *       calculate leading zero bits (lzb)
 *       and trailing zero bits (tzb) of xor_diff,
 *       compare to lzb and tzb of previous xor_diff
 *       (X = sizeof(a[i]) * 8, e.g. X = 16, lzb = 6, tzb = 2)
 *       if lzb >= prev_lzb && tzb >= prev_tzb:
 *           (e.g. prev_lzb=4, prev_tzb=1)
 *           write 2 bit prefix:                                       0b10
 *           write xor_diff >> prev_tzb (X - prev_lzb - prev_tzb bits):0b00111011010
 *           (where X = sizeof(a[i]) * 8, e.g. 16)
 *       else:
 *           write 2 bit prefix:                                       0b11
 *           write 5 bits of lzb:                                      0b00110
 *           write 6 bits of (X - lzb - tzb)=(16-6-2)=8:               0b001000
 *           write (X - lzb - tzb) non-zero bits of xor_diff:          0b11101101
 *           prev_lzb = lzb
 *           prev_tzb = tzb
 *
 * @example sequence of Float32 values [0.1, 0.1, 0.11, 0.2, 0.1] is encoded as:
 *
 * .- 4-byte little endian sequence length: 5                                 : 0x00000005
 * |                .- 4 byte (sizeof(Float32) a[0] as UInt32 : -10           : 0xcdcccc3d
 * |                |               .- 4 encoded xor diffs (see below)
 * v_______________ v______________ v__________________________________________________
 * \x05\x00\x00\x00\xcd\xcc\xcc\x3d\x6a\x5a\xd8\xb6\x3c\xcd\x75\xb1\x6c\x77\x00\x00\x00
 *
 * 4 binary encoded xor diffs (\x6a\x5a\xd8\xb6\x3c\xcd\x75\xb1\x6c\x77\x00\x00\x00):
 *
 * ...........................................
 * a[i-1]   = 00111101110011001100110011001101
 * a[i]     = 00111101110011001100110011001101
 * xor_diff = 00000000000000000000000000000000
 * .- 1-bit prefix                                                           : 0b0
 * |
 * | ...........................................
 * | a[i-1]   = 00111101110011001100110011001101
 * ! a[i]     = 00111101111000010100011110101110
 * | xor_diff = 00000000001011011000101101100011
 * | lzb = 10
 * | tzb = 0
 * |.- 2-bit prefix                                                          : 0b11
 * || .- lzb (10)                                                            : 0b1010
 * || |     .- data length (32-10-0): 22                                     : 0b010110
 * || |     |     .- data                                                    : 0b1011011000101101100011
 * || |     |     |
 * || |     |     |                        ...........................................
 * || |     |     |                        a[i-1]   = 00111101111000010100011110101110
 * || |     |     |                        a[i]     = 00111110010011001100110011001101
 * || |     |     |                        xor_diff = 00000011101011011000101101100011
 * || |     |     |                        .- 2-bit prefix                            : 0b11
 * || |     |     |                        | .- lzb = 6                               : 0b00110
 * || |     |     |                        | |     .- data length = (32 - 6) = 26     : 0b011010
 * || |     |     |                        | |     |      .- data                     : 0b11101011011000101101100011
 * || |     |     |                        | |     |      |
 * || |     |     |                        | |     |      |                            ...........................................
 * || |     |     |                        | |     |      |                            a[i-1]   = 00111110010011001100110011001101
 * || |     |     |                        | |     |      |                            a[i]     = 00111101110011001100110011001101
 * || |     |     |                        | |     |      |                            xor_diff = 00000011100000000000000000000000
 * || |     |     |                        | |     |      |                            .- 2-bit prefix                            : 0b10
 * || |     |     |                        | |     |      |                            | .- data                                  : 0b11100000000000000000000000
 * VV_v____ v_____v________________________V_v_____v______v____________________________V_v_____________________________
 * 01101010 01011010 11011000 10110110 00111100 11001101 01110101 10110001 01101100 01110111 00000000 00000000 00000000
 *
 * Please also see unit tests for:
 *   * Compatibility tests solidifying encoded binary output on set of predefined sequences.
 */
class CompressionCodecGorilla : public ICompressionCodec
{
public:
    explicit CompressionCodecGorilla(UInt8 data_bytes_size_);

    [[nodiscard]] uint8_t getMethodByte() const override;
    [[nodiscard]] ASTPtr getCodecDescription() const override;

    void updateHash(SipHash & hash) const override;

protected:

    UInt32 doCompressData(const char * source, UInt32 source_size, char * dest) const override;

    UInt32 doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const override;

    [[nodiscard]] UInt32 getMaxCompressedDataSize(UInt32 uncompressed_size) const override;

    [[nodiscard]] bool isCompression() const override { return true; }
    [[nodiscard]] bool isGenericCompression() const override { return false; }
    [[nodiscard]] bool isFloatingPointTimeSeriesCodec() const override { return true; }

    [[nodiscard]] String getDescription() const override
    {
        return "Calculates XOR between current and previous value; suitable for slowly changing numbers.";
    }

private:
    const UInt8 data_bytes_size;
};


namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_SYNTAX_FOR_CODEC_TYPE;
    extern const int ILLEGAL_CODEC_PARAMETER;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr UInt8 getBitLengthOfLength(UInt8 data_bytes_size)
{
    // 1-byte value is 8 bits, and we need 4 bits to represent 8 : 1000,
    // 2-byte         16 bits        =>    5
    // 4-byte         32 bits        =>    6
    // 8-byte         64 bits        =>    7
    const UInt8 bit_lengths[] = {0, 4, 5, 0, 6, 0, 0, 0, 7};
    chassert(data_bytes_size >= 1 && data_bytes_size < sizeof(bit_lengths) && bit_lengths[data_bytes_size] != 0);
    return bit_lengths[data_bytes_size];
}


UInt32 getCompressedHeaderSize(UInt8 data_bytes_size)
{
    constexpr UInt8 items_count_size = 4;
    return items_count_size + data_bytes_size;
}

using BitBuffer = unsigned __int128;
constexpr unsigned buffer_bits = sizeof(BitBuffer) * 8;

constexpr unsigned getWindowHeaderBits(UInt8 data_bytes_size)
{
    /// Two control bits, the number of leading zeros and the XOR width.
    /// The leading zero count needs one fewer bit because the XOR is nonzero.
    const unsigned length_bits = getBitLengthOfLength(data_bytes_size);
    return 2 + (length_bits - 1) + length_bits;
}

UInt64 getCompressedDataSize(UInt8 data_bytes_size, UInt32 uncompressed_size)
{
    const UInt64 items_count = uncompressed_size / data_bytes_size;
    const UInt64 max_item_size_bits = getWindowHeaderBits(data_bytes_size) + data_bytes_size * 8;
    return (items_count * max_item_size_bits + 8) / 8;
}

template <typename T>
UInt32 compressDataForType(const char * source, UInt32 source_size, char * dest, UInt32 dest_size)
{
    constexpr unsigned value_bits = sizeof(T) * 8;
    constexpr unsigned length_bits = getBitLengthOfLength(sizeof(T));
    constexpr unsigned header_bits = getWindowHeaderBits(sizeof(T));

    if (source_size % sizeof(T) != 0)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress with Gorilla codec, data size {} is not aligned to {}", source_size, sizeof(T));

    const char * const source_end = source + source_size;
    const char * const dest_start = dest;
    const char * const dest_end = dest + dest_size;

    const UInt32 items_count = source_size / sizeof(T);
    unalignedStoreLittleEndian<UInt32>(dest, items_count);
    if (items_count == 0)
        return sizeof(items_count);

    T prev_value = unalignedLoadLittleEndian<T>(source);
    unalignedStoreLittleEndian<T>(dest + sizeof(items_count), prev_value);
    source += sizeof(T);
    dest += sizeof(items_count) + sizeof(T);

    /// Keep fewer than 64 pending bits in the low end of the accumulator.
    /// Each append adds at most 64 bits, so at most one full word needs flushing.
    BitBuffer bits = 0;
    unsigned pending = 0;
    auto append = [&](unsigned count, UInt64 value)
    {
        bits = (bits << count) | value;
        pending += count;
        if (pending >= 64)
        {
            pending -= 64;
            if (dest_end - dest < 8) [[unlikely]]
                throw Exception(ErrorCodes::CANNOT_COMPRESS, "Not enough space to compress Gorilla data");
            unalignedStoreBigEndian<UInt64>(dest, static_cast<UInt64>(bits >> pending));
            dest += sizeof(UInt64);
        }
    };

    unsigned data_bits = 0;
    unsigned trailing_zero_bits = 0;
    while (source < source_end)
    {
        const T curr_value = unalignedLoadLittleEndian<T>(source);
        source += sizeof(T);
        const UInt64 xored_data = curr_value ^ prev_value;
        prev_value = curr_value;

        if (xored_data == 0)
        {
            append(1, 0);
            continue;
        }

        const unsigned significant_bits = std::bit_width(xored_data);
        const unsigned trailing = std::countr_zero(xored_data);
        if (trailing >= trailing_zero_bits && significant_bits <= trailing_zero_bits + data_bits)
            append(2, 0b10);
        else
        {
            /// Emit the control bits and the new XOR window in a single append.
            trailing_zero_bits = trailing;
            data_bits = significant_bits - trailing;
            const unsigned leading = value_bits - significant_bits;
            append(header_bits, (0b11U << (header_bits - 2)) | (leading << length_bits) | data_bits);
        }
        append(data_bits, xored_data >> trailing_zero_bits);
    }

    /// Pad the last byte with zeros and copy only the bytes still pending.
    const unsigned tail_size = (pending + 7) / 8;
    if (dest_end - dest < tail_size) [[unlikely]]
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Not enough space to compress Gorilla data");
    char tail[sizeof(UInt64)];
    unalignedStoreBigEndian<UInt64>(tail, static_cast<UInt64>(bits << (64 - pending)));
    memcpy(dest, tail, tail_size);
    return static_cast<UInt32>(dest - dest_start + tail_size);
}

template <typename T>
UInt32 decompressDataForType(const char * source, UInt32 source_size, char * dest, UInt32 dest_size)
{
    constexpr unsigned value_bits = sizeof(T) * 8;
    constexpr unsigned length_bits = getBitLengthOfLength(sizeof(T));
    constexpr unsigned header_bits = getWindowHeaderBits(sizeof(T));

    if (source_size < sizeof(UInt32) + sizeof(T))
        return 0;

    const UInt32 items_count = unalignedLoadLittleEndian<UInt32>(source);
    if (items_count == 0)
        return 0;
    if (items_count > dest_size / sizeof(T))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data: corrupted input data.");

    T prev_value = unalignedLoadLittleEndian<T>(source + sizeof(items_count));
    unalignedStoreLittleEndian<T>(dest, prev_value);
    dest += sizeof(T);
    source += sizeof(items_count) + sizeof(T);
    source_size -= sizeof(items_count) + sizeof(T);

    /// The zero padding in the lookahead must not supply missing bits. Check
    /// incomplete headers too, before reporting an invalid XOR window.
    const auto check_available = [source_size](size_t end_bit)
    {
        if (end_bit > static_cast<size_t>(source_size) * 8) [[unlikely]]
            throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Cannot decompress Gorilla-encoded data: unexpected end of input.");
    };

    unsigned data_bits = 0;
    unsigned trailing_zero_bits = 0;
    size_t bit_offset = 0;
    UInt32 remaining = items_count - 1;

    while (remaining)
    {
        /// Even the longest record (2 + 6 + 7 + 64 bits) fits in one unaligned load,
        /// including up to seven bits belonging to the previous record.
        const size_t byte_offset = bit_offset / 8;
        const unsigned skip = bit_offset % 8;
        const char * ptr = source + byte_offset;
        char tail[sizeof(BitBuffer)];
        if (source_size - byte_offset < sizeof(BitBuffer)) [[unlikely]]
        {
            memset(tail, 0, sizeof(tail));
            memcpy(tail, ptr, source_size - byte_offset);
            ptr = tail;
        }
        const BitBuffer bits = unalignedLoadBigEndian<BitBuffer>(ptr) << skip;
        const unsigned prefix = static_cast<unsigned>(bits >> (buffer_bits - 2));

        if (prefix < 0b10)
        {
            /// Each zero bit repeats the last value. The shift inserts zeros at the
            /// low end of the word, so only the original bits can belong to the run.
            const unsigned zeros = std::min<unsigned>(std::countl_zero(bits), buffer_bits - skip);
            const UInt32 run = std::min<UInt32>(zeros, remaining);
            bit_offset += run;
            check_available(bit_offset);
            for (UInt32 i = 0; i < run; ++i)
                unalignedStoreLittleEndian<T>(dest + i * sizeof(T), prev_value);
            dest += run * sizeof(T);
            remaining -= run;
        }
        else
        {
            unsigned prefix_bits = 2;
            if (prefix == 0b11)
            {
                /// A new XOR window stores the leading zero count followed by the data width.
                const unsigned header = static_cast<unsigned>(bits >> (buffer_bits - header_bits));
                const unsigned leading_zero_bits = (header >> length_bits) & ((1U << (length_bits - 1)) - 1);
                data_bits = header & ((1U << length_bits) - 1);
                if (data_bits == 0 || leading_zero_bits + data_bits > value_bits) [[unlikely]]
                {
                    check_available(bit_offset + header_bits);
                    throw Exception(ErrorCodes::CANNOT_DECOMPRESS,
                        "Cannot decompress Gorilla-encoded data: corrupted input data. "
                        "It has {} leading zero bits and {} data bits, which is not a valid split of {} bits",
                        leading_zero_bits, data_bits, value_bits);
                }

                trailing_zero_bits = value_bits - leading_zero_bits - data_bits;
                prefix_bits = header_bits;
            }
            else if (data_bits == 0) [[unlikely]]
            {
                check_available(bit_offset + prefix_bits);
                throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data: corrupted input data.");
            }

            /// The 10 prefix reuses the previous window, including across runs of equal values.
            const unsigned record_bits = prefix_bits + data_bits;
            bit_offset += record_bits;
            check_available(bit_offset);
            const auto data = static_cast<UInt64>((bits << prefix_bits) >> (buffer_bits - data_bits));
            prev_value ^= static_cast<T>(data << trailing_zero_bits);
            unalignedStoreLittleEndian<T>(dest, prev_value);
            dest += sizeof(T);
            --remaining;

            /// A following 10 prefix reuses the same width and shift. Both XOR payloads
            /// can be extracted from this load, but the values must be restored in order.
            if constexpr (value_bits <= 32)
            {
                /// Allow for up to seven skipped bits, a new window and a reuse record.
                static_assert(7 + header_bits + value_bits + 2 + value_bits <= buffer_bits);
                const BitBuffer next = bits << record_bits;
                if (remaining && (next >> (buffer_bits - 2)) == 0b10)
                {
                    bit_offset += 2 + data_bits;
                    check_available(bit_offset);
                    const auto next_data = static_cast<UInt64>((next << 2) >> (buffer_bits - data_bits));
                    prev_value ^= static_cast<T>(next_data << trailing_zero_bits);
                    unalignedStoreLittleEndian<T>(dest, prev_value);
                    dest += sizeof(T);
                    --remaining;
                }
            }
        }
    }

    return static_cast<UInt32>(items_count * sizeof(T));
}

/// Returns nullopt if the codec is not applicable to the type and `throw_if_not_applicable` is false.
std::optional<UInt8> getDataBytesSize(const IDataType & column_type, bool throw_if_not_applicable)
{
    if (!column_type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
    {
        if (!throw_if_not_applicable)
            return {};
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec Gorilla is not applicable for {} because the data type is not of fixed size",
            column_type.getName());
    }

    size_t max_size = column_type.getSizeOfValueInMemory();
    if (max_size == 1 || max_size == 2 || max_size == 4 || max_size == 8)
        return static_cast<UInt8>(max_size);
    if (!throw_if_not_applicable)
        return {};
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Codec Gorilla is only applicable for data types of size 1, 2, 4, 8 bytes. Given type {}",
        column_type.getName());
}

}


CompressionCodecGorilla::CompressionCodecGorilla(UInt8 data_bytes_size_)
    : data_bytes_size(data_bytes_size_)
{
}

ASTPtr CompressionCodecGorilla::getCodecDescription() const
{
    return makeCodecDescription("Gorilla", {make_intrusive<ASTLiteral>(static_cast<UInt64>(data_bytes_size))});
}

uint8_t CompressionCodecGorilla::getMethodByte() const
{
    return static_cast<uint8_t>(CompressionMethodByte::Gorilla);
}

void CompressionCodecGorilla::updateHash(SipHash & hash) const
{
    getCodecDescription()->updateTreeHash(hash, /*ignore_aliases=*/ true);
    hash.update(data_bytes_size);
}

UInt32 CompressionCodecGorilla::getMaxCompressedDataSize(UInt32 uncompressed_size) const
{
    const UInt64 result = 2 // common header
            + data_bytes_size // max bytes skipped if source is not properly aligned.
            + getCompressedHeaderSize(data_bytes_size) // data-specific header
            + getCompressedDataSize(data_bytes_size, uncompressed_size);

    /// The block header stores the compressed block size as UInt32.
    if (result > std::numeric_limits<UInt32>::max() - getHeaderSize())
        throw Exception(ErrorCodes::CANNOT_COMPRESS,
            "Cannot compress with Gorilla codec, block of {} bytes is too large: worst-case compressed size {} does not fit into 32 bits",
            uncompressed_size, result);

    return static_cast<UInt32>(result);
}

UInt32 CompressionCodecGorilla::doCompressData(const char * source, UInt32 source_size, char * dest) const
{
    UInt8 bytes_to_skip = source_size % data_bytes_size;
    dest[0] = data_bytes_size;
    dest[1] = bytes_to_skip; /// unused (backward compatibility)
    memcpy(&dest[2], source, bytes_to_skip);
    const UInt32 start_pos = 2 + bytes_to_skip;
    UInt32 result_size = 0;

    const UInt32 compressed_size = getMaxCompressedDataSize(source_size) - start_pos;
    switch (data_bytes_size)
    {
    case 1:
        result_size = compressDataForType<UInt8>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos], compressed_size);
        break;
    case 2:
        result_size = compressDataForType<UInt16>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos], compressed_size);
        break;
    case 4:
        result_size = compressDataForType<UInt32>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos], compressed_size);
        break;
    case 8:
        result_size = compressDataForType<UInt64>(&source[bytes_to_skip], source_size - bytes_to_skip, &dest[start_pos], compressed_size);
        break;
    default:
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot compress to Gorilla-encoded data. Invalid byte size {}", UInt32{data_bytes_size});
    }

    return 2 + bytes_to_skip + result_size;
}

UInt32 CompressionCodecGorilla::doDecompressData(const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size) const
{
    if (source_size < 2)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data. File has wrong header");

    UInt8 bytes_size = source[0];

    if (bytes_size == 0)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data. File has wrong header");

    UInt8 bytes_to_skip = uncompressed_size % bytes_size;

    if (static_cast<UInt32>(2 + bytes_to_skip) > source_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data. File has wrong header");

    if (bytes_to_skip > uncompressed_size)
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data. File has wrong header");

    memcpy(dest, &source[2], bytes_to_skip);

    /// All data is in the skip section when data_bytes_size > uncompressed_size.
    if (bytes_to_skip == uncompressed_size)
        return uncompressed_size;
    UInt32 source_size_no_header = source_size - bytes_to_skip - 2;
    UInt32 uncompressed_size_left = uncompressed_size - bytes_to_skip;
    switch (bytes_size)
    {
    case 1:
        return bytes_to_skip + decompressDataForType<UInt8>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], uncompressed_size_left);
    case 2:
        return bytes_to_skip + decompressDataForType<UInt16>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], uncompressed_size_left);
    case 4:
        return bytes_to_skip + decompressDataForType<UInt32>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], uncompressed_size_left);
    case 8:
        return bytes_to_skip + decompressDataForType<UInt64>(&source[2 + bytes_to_skip], source_size_no_header, &dest[bytes_to_skip], uncompressed_size_left);
    default:
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress Gorilla-encoded data. File has wrong header");
    }
}

void registerCodecGorilla(CompressionCodecFactory & factory)
{
    UInt8 method_code = static_cast<UInt8>(CompressionMethodByte::Gorilla);
    auto codec_builder = [&](const ASTPtr & arguments, const IDataType * column_type) -> CompressionCodecPtr
    {
        /// Default bytes size is 1
        UInt8 data_bytes_size = 1;
        if (arguments && !arguments->children.empty())
        {
            if (arguments->children.size() > 1)
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_CODEC_TYPE, "Gorilla codec must have 1 parameter, given {}", arguments->children.size());

            const auto children = arguments->children;
            const auto * literal = children[0]->as<ASTLiteral>();
            if (!literal || literal->value.getType() != Field::Types::Which::UInt64)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Gorilla codec argument must be unsigned integer");

            size_t user_bytes_size = literal->value.safeGet<UInt64>();
            if (user_bytes_size != 1 && user_bytes_size != 2 && user_bytes_size != 4 && user_bytes_size != 8)
                throw Exception(ErrorCodes::ILLEGAL_CODEC_PARAMETER, "Argument value for Gorilla codec can be 1, 2, 4 or 8, given {}", user_bytes_size);
            data_bytes_size = static_cast<UInt8>(user_bytes_size);
        }
        else if (column_type)
        {
            data_bytes_size = *getDataBytesSize(*column_type, /*throw_if_not_applicable=*/ true);
        }

        return std::make_shared<CompressionCodecGorilla>(data_bytes_size);
    };
    factory.registerCompressionCodecWithType("Gorilla", method_code, codec_builder,
        {.is_applicable_to_type = [](const IDataType & type) { return getDataBytesSize(type, /*throw_if_not_applicable=*/ false).has_value(); },
         .fixes_width_without_type = true});
}
}
