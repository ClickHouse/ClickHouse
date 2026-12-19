#include <Compression/CompressedReadBufferBase.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <city.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <base/demangle.h>
#include <Common/Hex.h>
#include <base/unaligned.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/CompressionFactory.h>
#include <Compression/CompressionCodecMultiple.h>
#include <IO/ReadBuffer.h>
#include <IO/BufferWithOwnMemory.h>
#include <Compression/CompressionInfo.h>
#include <IO/WithFileName.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <IO/SeekableReadBuffer.h>


namespace ProfileEvents
{
    extern const Event ReadCompressedBytes;
    extern const Event CompressedReadBufferBlocks;
    extern const Event CompressedReadBufferBytes;

    extern const Event CompressedReadBufferChecksumDoesntMatch;
    extern const Event CompressedReadBufferChecksumDoesntMatchSingleBitMismatch;
    extern const Event CompressedReadBufferChecksumDoesntMatchMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_SIZE_COMPRESSED;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int CANNOT_DECOMPRESS;
    extern const int CORRUPTED_DATA;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_READ_ALL_DATA;
}

namespace
{

/// A block up to this size gets its whole buffer at once. It covers a block of the default `max_compress_block_size`
/// even when its data does not compress.
constexpr size_t MAX_COMPRESSED_BUFFER_PREALLOCATION = 2 * DBMS_DEFAULT_BUFFER_SIZE;

/// Read `size` bytes from `in` into `buffer` at `offset`, leaving the buffer `buffer_size` long. A block header
/// declares these sizes before its bytes arrive and a peer sets them, so a block past the preallocation limit grows
/// its buffer as the bytes arrive (to the limit, then doubling), instead of allocating the declared size up front.
/// The growth is exact: `PODArray::resize` would round a block over half of `DBMS_MAX_COMPRESSED_SIZE` up to twice that.
void readCompressedBlockIntoBuffer(ReadBuffer & in, PODArray<char> & buffer, size_t offset, size_t size, size_t buffer_size)
{
    if (buffer_size <= MAX_COMPRESSED_BUFFER_PREALLOCATION)
    {
        buffer.resize(buffer_size);
        in.readBigStrict(buffer.data() + offset, size);
        return;
    }

    const size_t end = offset + size;
    size_t filled = offset;
    while (filled < end)
    {
        const size_t grown = std::min(end, std::max(MAX_COMPRESSED_BUFFER_PREALLOCATION, 2 * filled));
        buffer.resize_exact(grown);

        const size_t read_bytes = in.readBig(buffer.data() + filled, grown - filled);
        if (read_bytes != grown - filled)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                            "Cannot read all data. Bytes read: {}. Bytes expected: {}.", filled - offset + read_bytes, size);

        filled = grown;
    }

    buffer.resize_exact(buffer_size);
}

/// Like CompressedReadBufferBase::validateChecksum for a block whose header and data are in different places.
void validateChecksumOfSplitBlock(
    const char * header, const char * data, size_t data_size, CompressedReadBufferBase::Checksum expected_checksum, bool external_data)
{
    constexpr size_t header_size = ICompressionCodec::getHeaderSize();
    static_assert(header_size < 16);
    chassert(header_size + data_size >= 16);

    char first_16_bytes[16];
    memcpy(first_16_bytes, header, header_size);
    memcpy(first_16_bytes + header_size, data, 16 - header_size);
    if (CityHash_v1_0_2::CityHash128WithPrefix(first_16_bytes, data + (16 - header_size), header_size + data_size - 16)
        == expected_checksum)
        return;

    PODArray<char> block(header_size + data_size);
    memcpy(block.data(), header, header_size);
    memcpy(block.data() + header_size, data, data_size);
    CompressedReadBufferBase::validateChecksum(block.data(), block.size(), expected_checksum, external_data);
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Checksum of a block in two parts does not match the checksum of the whole block");
}

}

CompressedReadBufferBase::Checksum CompressedReadBufferBase::readChecksum(const char * source)
{
    return {unalignedLoadLittleEndian<UInt64>(source), unalignedLoadLittleEndian<UInt64>(source + sizeof(UInt64))};
}

void CompressedReadBufferBase::validateChecksum(const char * data, size_t size, const Checksum expected_checksum, bool external_data)
{
    auto calculated_checksum = CityHash_v1_0_2::CityHash128(data, size);
    if (expected_checksum == calculated_checksum)
        return;

    ProfileEvents::increment(ProfileEvents::CompressedReadBufferChecksumDoesntMatch);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::CompressedReadBufferChecksumDoesntMatchMicroseconds);

    WriteBufferFromOwnString message;

    /// TODO mess up of endianness in error message.
    message << "Checksum doesn't match: corrupted data."
        " Reference: " + getHexUIntLowercase(expected_checksum)
        + ". Actual: " + getHexUIntLowercase(calculated_checksum)
        + ". Size of compressed block: " + toString(size);

    const char * message_hardware_failure = "This is most likely due to hardware failure. "
                                            "If you receive broken data over network and the error does not repeat every time, "
                                            "this can be caused by bad RAM on network interface controller or bad controller itself "
                                            "or bad RAM on network switches or bad CPU on network switches "
                                            "(look at the logs on related network switches; note that TCP checksums don't help) "
                                            "or bad RAM on host (look at dmesg or kern.log for enormous amount of EDAC errors, "
                                            "ECC-related reports, Machine Check Exceptions, mcelog; note that ECC memory can fail "
                                            "if the number of errors is huge) or bad CPU on host. If you read data from disk, "
                                            "this can be caused by disk bit rot. This exception protects ClickHouse "
                                            "from data corruption due to hardware failures.";

    int error_code = external_data ? ErrorCodes::CANNOT_DECOMPRESS : ErrorCodes::CHECKSUM_DOESNT_MATCH;

    auto flip_bit = [](char * buf, size_t pos)
    {
        buf[pos / 8] ^= 1 << pos % 8;
    };

    /// If size is too huge, then this may be caused by corruption.
    /// And anyway this is pretty heavy, so avoid burning too much CPU here.
    if (size < (1ULL << 20))
    {
        /// We need to copy data from ReadBuffer to flip bits as ReadBuffer should be immutable
        PODArray<char> tmp_buffer(data, data + size);
        char * tmp_data = tmp_buffer.data();

        /// Check if the difference caused by single bit flip in data.
        for (size_t bit_pos = 0; bit_pos < size * 8; ++bit_pos)
        {
            flip_bit(tmp_data, bit_pos);

            auto checksum_of_data_with_flipped_bit = CityHash_v1_0_2::CityHash128(tmp_data, size);
            if (expected_checksum == checksum_of_data_with_flipped_bit)
            {
                ProfileEvents::increment(ProfileEvents::CompressedReadBufferChecksumDoesntMatchSingleBitMismatch);
                message << ". The mismatch is caused by single bit flip in data block at byte " << (bit_pos / 8) << ", bit " << (bit_pos % 8) << ". "
                    << message_hardware_failure;
                throw Exception::createDeprecated(message.str(), error_code);
            }

            flip_bit(tmp_data, bit_pos);    /// Restore
        }
    }

    /// Check if the difference caused by single bit flip in stored checksum.
    size_t difference = std::popcount(expected_checksum.low64 ^ calculated_checksum.low64)
        + std::popcount(expected_checksum.high64 ^ calculated_checksum.high64);

    if (difference == 1)
    {
        ProfileEvents::increment(ProfileEvents::CompressedReadBufferChecksumDoesntMatchSingleBitMismatch);
        message << ". The mismatch is caused by single bit flip in checksum. "
            << message_hardware_failure;
        throw Exception::createDeprecated(message.str(), error_code);
    }

    throw Exception::createDeprecated(message.str(), error_code);
}

static void readHeaderAndGetCodecAndSize(
    const char * compressed_buffer,
    UInt8 header_size,
    CompressionCodecPtr & codec,
    size_t & size_decompressed,
    size_t & size_compressed_without_checksum,
    bool allow_different_codecs,
    bool external_data,
    bool refuse_gated_codecs)
{
    uint8_t method = ICompressionCodec::readMethod(compressed_buffer);
    CompressionCodecFactory::instance().checkMethodByteIsNotGated(method, /* allow_gated */ !refuse_gated_codecs);

    if (!codec)
    {
        codec = CompressionCodecFactory::instance().get(method);
    }
    else if (method != codec->getMethodByte())
    {
        if (allow_different_codecs)
        {
            codec = CompressionCodecFactory::instance().get(method);
        }
        else
        {
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Data compressed with different methods, given method "
                            "byte 0x{}, previous method byte 0x{}",
                            getHexUIntLowercase(method), getHexUIntLowercase(codec->getMethodByte()));
        }
    }

    if (external_data)
        codec->setExternalDataFlag();
    if (refuse_gated_codecs)
        codec->setRefuseGatedCodecsFlag();

    size_compressed_without_checksum = codec->readCompressedBlockSize(compressed_buffer);
    size_decompressed = codec->readDecompressedBlockSize(compressed_buffer);

    /// This is for clang static analyzer.
    chassert(size_decompressed > 0);

    if (size_compressed_without_checksum > DBMS_MAX_COMPRESSED_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Too large size_compressed_without_checksum: {}. "
                        "Most likely corrupted data.", size_compressed_without_checksum);

    if (size_decompressed > DBMS_MAX_DECOMPRESSED_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Too large size_decompressed: {}. "
                        "Most likely corrupted data.", size_decompressed);

    if (size_compressed_without_checksum < header_size)
        throw Exception(external_data ? ErrorCodes::CANNOT_DECOMPRESS : ErrorCodes::CORRUPTED_DATA, "Can't decompress data: "
            "the compressed data size ({}, this should include header size) is less than the header size ({})",
            size_compressed_without_checksum, static_cast<size_t>(header_size));
}

/// Read compressed data into compressed_buffer. Get size of decompressed data from block header. Checksum if need.
/// Returns number of compressed bytes read.
size_t CompressedReadBufferBase::readCompressedData(
    size_t & size_decompressed,
    size_t & size_compressed_without_checksum,
    bool always_copy,
    char * data_to,
    size_t data_to_size,
    bool * read_to_data_to)
{
    if (read_to_data_to)
        *read_to_data_to = false;

    if (compressed_in->eof())
        return 0;

    constexpr UInt8 header_size = ICompressionCodec::getHeaderSize();
    constexpr size_t size_header_plus_checksum = sizeof(Checksum) + header_size;
    Checksum checksum;

    if (!always_copy && compressed_in->available() >= size_header_plus_checksum)
    {
        own_compressed_buffer_header_init = false;
        checksum = readChecksum(compressed_in->position());

        readHeaderAndGetCodecAndSize(
            compressed_in->position() + sizeof(Checksum),
            header_size,
            codec,
            size_decompressed,
            size_compressed_without_checksum,
            allow_different_codecs,
            external_data,
            refuse_gated_codecs);
        compressed_in->position() += size_header_plus_checksum;
    }
    else
    {
        own_compressed_buffer.resize(size_header_plus_checksum);
        compressed_in->readStrict(own_compressed_buffer.data(), size_header_plus_checksum);
        own_compressed_buffer_header_init = true;
        checksum = readChecksum(own_compressed_buffer.data());

        readHeaderAndGetCodecAndSize(
            own_compressed_buffer.data() + sizeof(Checksum),
            header_size,
            codec,
            size_decompressed,
            size_compressed_without_checksum,
            allow_different_codecs,
            external_data,
            refuse_gated_codecs);
    }

    auto additional_size_at_the_end_of_buffer = codec->getAdditionalSizeAtTheEndOfBuffer();

    // Is whole compressed block available in 'compressed_in->' buffer?
    bool whole_block_in_compressed_in = !own_compressed_buffer_header_init
        && compressed_in->available() >= size_compressed_without_checksum - header_size + additional_size_at_the_end_of_buffer;

    if (data_to && read_to_data_to && !whole_block_in_compressed_in && !always_copy && codec->isNone()
        && size_compressed_without_checksum >= 16 && size_compressed_without_checksum - header_size == size_decompressed
        && size_decompressed <= data_to_size)
    {
        /// own_compressed_buffer keeps the checksum and the header, as for a copied block, for addDiagnostics.
        if (!own_compressed_buffer_header_init)
        {
            own_compressed_buffer.resize(size_header_plus_checksum);
            memcpy(own_compressed_buffer.data(), compressed_in->position() - size_header_plus_checksum, size_header_plus_checksum);
            own_compressed_buffer_header_init = true;
        }

        compressed_in->readBigStrict(data_to, size_decompressed);

        if (!disable_checksum)
            validateChecksumOfSplitBlock(own_compressed_buffer.data() + sizeof(Checksum), data_to, size_decompressed, checksum, external_data);

        ProfileEvents::increment(ProfileEvents::CompressedReadBufferBlocks);
        ProfileEvents::increment(ProfileEvents::CompressedReadBufferBytes, size_decompressed);
        ProfileEvents::increment(ProfileEvents::ReadCompressedBytes, size_compressed_without_checksum + sizeof(Checksum));

        compressed_buffer = nullptr;
        *read_to_data_to = true;
        return size_compressed_without_checksum + sizeof(Checksum);
    }

    if (whole_block_in_compressed_in)
    {
        compressed_buffer = compressed_in->position() - header_size;
        compressed_in->position() += size_compressed_without_checksum - header_size;
    }
    else if (!own_compressed_buffer_header_init)
    {
        /// We read directly from compressed_in but we can't get the full buffer now. We need to copy it, so we'll read everything,
        /// including the header and checksum again as it's simpler than regenerating it
        compressed_in->position() -= size_header_plus_checksum;
        readCompressedBlockIntoBuffer(
            *compressed_in,
            own_compressed_buffer,
            0,
            size_header_plus_checksum + size_compressed_without_checksum - header_size,
            sizeof(Checksum) + size_compressed_without_checksum + additional_size_at_the_end_of_buffer);
        own_compressed_buffer_header_init = true;
        compressed_buffer = own_compressed_buffer.data() + sizeof(Checksum);
    }
    else
    {
        readCompressedBlockIntoBuffer(
            *compressed_in,
            own_compressed_buffer,
            size_header_plus_checksum,
            size_compressed_without_checksum - header_size,
            sizeof(Checksum) + size_compressed_without_checksum + additional_size_at_the_end_of_buffer);
        compressed_buffer = own_compressed_buffer.data() + sizeof(Checksum);
    }

    if (!disable_checksum)
        validateChecksum(compressed_buffer, size_compressed_without_checksum, checksum, external_data);

    ProfileEvents::increment(ProfileEvents::ReadCompressedBytes, size_compressed_without_checksum + sizeof(Checksum));
    return size_compressed_without_checksum + sizeof(Checksum);
}

static void readHeaderAndGetCodec(const char * compressed_buffer, size_t size_decompressed, CompressionCodecPtr & codec,
                                  bool allow_different_codecs, bool external_data, bool refuse_gated_codecs)
{
    ProfileEvents::increment(ProfileEvents::CompressedReadBufferBlocks);
    ProfileEvents::increment(ProfileEvents::CompressedReadBufferBytes, size_decompressed);

    uint8_t method = ICompressionCodec::readMethod(compressed_buffer);
    CompressionCodecFactory::instance().checkMethodByteIsNotGated(method, /* allow_gated */ !refuse_gated_codecs);

    if (!codec)
    {
        codec = CompressionCodecFactory::instance().get(method);
    }
    else if (codec->getMethodByte() != method)
    {
        if (allow_different_codecs)
        {
            codec = CompressionCodecFactory::instance().get(method);
        }
        else
        {
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Data compressed with different methods, given method "
                            "byte 0x{}, previous method byte 0x{}",
                            getHexUIntLowercase(method), getHexUIntLowercase(codec->getMethodByte()));
        }
    }

    if (external_data)
        codec->setExternalDataFlag();
    if (refuse_gated_codecs)
        codec->setRefuseGatedCodecsFlag();
}

std::optional<CompressedReadBufferBase::CompressedBlock> CompressedReadBufferBase::readCompressedBlock()
{
    size_t decompressed_bytes = 0;
    size_t compressed_with_header = 0;
    if (readCompressedData(decompressed_bytes, compressed_with_header, /*always_copy=*/false) == 0)
        return {};

    return CompressedBlock{.data = std::string_view(compressed_buffer, compressed_with_header), .decompressed_bytes = decompressed_bytes};
}

void CompressedReadBufferBase::decompressTo(char * to, size_t size_decompressed, size_t size_compressed_without_checksum)
{
    readHeaderAndGetCodec(compressed_buffer, size_decompressed, codec, allow_different_codecs, external_data, refuse_gated_codecs);
    codec->decompress(compressed_buffer, static_cast<UInt32>(size_compressed_without_checksum), to);
}

void CompressedReadBufferBase::decompress(BufferBase::WorkingBuffer & to, size_t size_decompressed, size_t size_compressed_without_checksum)
{
    readHeaderAndGetCodec(compressed_buffer, size_decompressed, codec, allow_different_codecs, external_data, refuse_gated_codecs);

    if (codec->isNone())
    {
        /// Shortcut for NONE codec to avoid extra memcpy.
        /// We doing it by changing the buffer `to` to point to existing uncompressed data.

        UInt8 header_size = ICompressionCodec::getHeaderSize();
        if (size_compressed_without_checksum < header_size)
            throw Exception(external_data ? ErrorCodes::CANNOT_DECOMPRESS : ErrorCodes::CORRUPTED_DATA,
                "Can't decompress data: the compressed data size ({}, this should include header size) is less than the header size ({})",
                    size_compressed_without_checksum, static_cast<size_t>(header_size));

        if (size_compressed_without_checksum - header_size != size_decompressed)
            throw Exception(external_data ? ErrorCodes::CANNOT_DECOMPRESS : ErrorCodes::CORRUPTED_DATA,
                "Can't decompress data: the compressed data size without header ({}) does not match size_decompressed ({}) "
                "for a codec that stores data uncompressed",
                    size_compressed_without_checksum - header_size, size_decompressed);

        to = BufferBase::Buffer(compressed_buffer + header_size, compressed_buffer + size_compressed_without_checksum);
    }
    else
        codec->decompress(compressed_buffer, static_cast<UInt32>(size_compressed_without_checksum), to.begin());
}

bool CompressedReadBufferBase::tryGetFSSTEncodedBlock(
    size_t size_decompressed, size_t size_compressed_without_checksum, CompressionCodecFSST::EncodedBlock & block, PODArray<char> & buffer)
{
    static constexpr auto fsst_method = static_cast<uint8_t>(CompressionMethodByte::FSST);
    const int error_code = external_data ? ErrorCodes::CANNOT_DECOMPRESS : ErrorCodes::CORRUPTED_DATA;
    const UInt8 header_size = ICompressionCodec::getHeaderSize();

    const char * data = compressed_buffer + header_size;
    size_t data_size = size_compressed_without_checksum - header_size;

    /// The method byte is checked before `readHeaderAndGetCodec`, which accounts the block in the profile events:
    /// a block that is not taken here is decompressed as usual and accounted there.
    const uint8_t method = ICompressionCodec::readMethod(compressed_buffer);
    if (method == static_cast<uint8_t>(CompressionMethodByte::Multiple))
    {
        /// The method bytes of the chain follow the number of codecs, in the order of compression.
        if (data_size < 2 || static_cast<uint8_t>(data[1]) != fsst_method)
            return false;

        readHeaderAndGetCodec(compressed_buffer, size_decompressed, codec, allow_different_codecs, external_data, refuse_gated_codecs);
        /// `readHeaderAndGetCodec` passed the flags of this buffer to the codec, which checks the stages and passes the flags to them.
        assert_cast<const CompressionCodecMultiple &>(*codec).decompressAllStagesButFirst(data, static_cast<UInt32>(data_size), buffer);

        /// `decompressAllStagesButFirst` checked that the block is long enough for the header.
        const UInt32 inner_size_compressed = unalignedLoadLittleEndian<UInt32>(&buffer[1]);
        const UInt32 inner_size_decompressed = unalignedLoadLittleEndian<UInt32>(&buffer[5]);
        if (ICompressionCodec::readMethod(buffer.data()) != fsst_method || inner_size_compressed != buffer.size()
            || inner_size_decompressed != size_decompressed)
            throw Exception(error_code, "Malformed FSST-encoded block of a codec chain");

        data = buffer.data() + header_size;
        data_size = buffer.size() - header_size;
    }
    else if (method == fsst_method)
    {
        readHeaderAndGetCodec(compressed_buffer, size_decompressed, codec, allow_different_codecs, external_data, refuse_gated_codecs);
    }
    else
    {
        return false;
    }

    if (CompressionCodecFSST::parseBlock(data, data_size, size_decompressed, block, error_code, /*read_index=*/ true))
        return true;

    /// The block is stored without encoding: decompress it as usual, which accounts it in the profile events once more.
    return false;
}

void CompressedReadBufferBase::addDiagnostics(Exception & e) const
{
    /// Error messages can look really scary when we can't decompress something.
    /// It makes sense to give more information to help debugging such issues.
    std::optional<off_t> current_pos;
    if (auto * seekable_in = dynamic_cast<SeekableReadBuffer *>(compressed_in))
        current_pos = seekable_in->tryGetPosition();
    UInt8 header_size = ICompressionCodec::getHeaderSize();
    String header_hex = own_compressed_buffer_header_init ?
        hexString(own_compressed_buffer.data(), std::min(own_compressed_buffer.size(), sizeof(Checksum) + header_size)) :
        String("<uninitialized>"); // We do not print uninitialized memory because it's a security vulnerability and triggers msan

    e.addMessage("While reading or decompressing {} (position: {}, typename: {}, compressed data header: {})",
                 getFileNameFromReadBuffer(*compressed_in),
                 (current_pos ? std::to_string(*current_pos) : "?"),
                 demangle(typeid(*compressed_in).name()),
                 header_hex);
}

/// 'compressed_in' could be initialized lazily, but before first call of 'readCompressedData'.
CompressedReadBufferBase::CompressedReadBufferBase(ReadBuffer * in, bool allow_different_codecs_, bool external_data_)
    : compressed_in(in), own_compressed_buffer(0), allow_different_codecs(allow_different_codecs_), external_data(external_data_)
{
}

void CompressedReadBufferBase::seek(size_t, size_t)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "CompressedReadBufferBase does not implements seek");
}

off_t CompressedReadBufferBase::getPosition() const
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "CompressedReadBufferBase does not implement getPosition");
}

CompressedReadBufferBase::~CompressedReadBufferBase() = default; /// Proper destruction of unique_ptr of forward-declared type.

}
