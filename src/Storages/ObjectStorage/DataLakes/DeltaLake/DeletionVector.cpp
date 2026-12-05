#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeletionVector.h>

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <AggregateFunctions/AggregateFunctionGroupBitmapData.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/logger_useful.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <Storages/ObjectStorage/DataLakes/Common/Common.h>
#include <Storages/ObjectStorage/Utils.h>
#include <base/unaligned.h>

#include <Poco/Checksum.h>

#include <array>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace DeltaLake
{

namespace
{

/// The magic number of the portable serialization of a 64-bit Roaring bitmap (`RoaringBitmapArray`).
constexpr UInt32 PORTABLE_BITMAP_MAGIC = 1681511377;
constexpr UInt8 FILE_FORMAT_VERSION = 1;
/// The length of a UUID in the Z85 encoding.
constexpr size_t ENCODED_UUID_LENGTH = 20;

constexpr std::string_view Z85_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

std::array<Int8, 256> makeZ85DecodeTable()
{
    std::array<Int8, 256> table{};
    table.fill(-1);
    for (size_t i = 0; i < Z85_ALPHABET.size(); ++i)
        table[static_cast<UInt8>(Z85_ALPHABET[i])] = static_cast<Int8>(i);
    return table;
}

/// `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx` for the 16 bytes of a UUID in the network byte order.
std::string formatUUID(std::string_view bytes)
{
    chassert(bytes.size() == 16);
    std::string result;
    result.reserve(36);
    for (size_t i = 0; i < bytes.size(); ++i)
    {
        if (i == 4 || i == 6 || i == 8 || i == 10)
            result += '-';
        result += hexDigitLowercase(static_cast<UInt8>(bytes[i]) >> 4);
        result += hexDigitLowercase(static_cast<UInt8>(bytes[i]) & 0xF);
    }
    return result;
}

/// The portable serialization of a 64-bit bitmap: the number of buckets, and for every bucket the high 32 bits
/// of its values and the 32-bit bitmap of their low bits in the standard portable format of Roaring bitmaps.
DeletedRows parseBitmap(std::string_view data, const std::string & source)
{
    auto throw_truncated = [&]()
    {
        throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "The deletion vector {} is truncated", source);
    };

    if (data.size() < sizeof(UInt32))
        throw_truncated();

    const auto magic = unalignedLoadLittleEndian<UInt32>(data.data());
    if (magic != PORTABLE_BITMAP_MAGIC)
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA,
            "The deletion vector {} has the magic number {}, expected {}", source, magic, PORTABLE_BITMAP_MAGIC);
    data.remove_prefix(sizeof(UInt32));

    if (data.size() < sizeof(UInt64))
        throw_truncated();
    const auto num_buckets = unalignedLoadLittleEndian<UInt64>(data.data());
    data.remove_prefix(sizeof(UInt64));

    DeletedRows result;
    std::vector<uint32_t> values;
    for (UInt64 i = 0; i < num_buckets; ++i)
    {
        if (data.size() < sizeof(UInt32))
            throw_truncated();
        const UInt64 high_bits = unalignedLoadLittleEndian<UInt32>(data.data());
        data.remove_prefix(sizeof(UInt32));

        const size_t bucket_size = roaring::api::roaring_bitmap_portable_deserialize_size(data.data(), data.size());
        if (bucket_size == 0)
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "The deletion vector {} has an invalid bitmap", source);

        roaring::api::roaring_bitmap_t * bucket = roaring::api::roaring_bitmap_portable_deserialize_safe(data.data(), data.size());
        if (!bucket)
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "The deletion vector {} has an invalid bitmap", source);
        SCOPE_EXIT({ roaring::api::roaring_bitmap_free(bucket); });

        const char * reason = nullptr;
        if (!roaring::api::roaring_bitmap_internal_validate(bucket, &reason))
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA, "The deletion vector {} has an invalid bitmap: {}", source, reason ? reason : "unknown reason");

        values.resize(roaring::api::roaring_bitmap_get_cardinality(bucket));
        roaring::api::roaring_bitmap_to_uint32_array(bucket, values.data());
        for (const auto value : values)
            result.add((high_bits << 32) | value);

        data.remove_prefix(bucket_size);
    }
    return result;
}

}

std::string DeletionVectorDescriptor::getUniqueId() const
{
    if (offset)
        return fmt::format("{}{}@{}", storage_type, path_or_inline_dv, *offset);
    return storage_type + path_or_inline_dv;
}

std::string decodeZ85(std::string_view encoded)
{
    static const auto decode_table = makeZ85DecodeTable();

    if (encoded.size() % 5 != 0)
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA, "The length of a Z85 encoded string must be a multiple of 5, got {}", encoded.size());

    /// Writers encode the data whose size is not a multiple of 4 bytes in two ways: by padding the data with zero
    /// bytes, or by encoding the last 1 to 3 bytes into a group which starts with as many `#` as bytes are missing.
    /// A full group cannot start with `#`: its value would not fit into 4 bytes.
    const bool has_tail = !encoded.empty() && encoded[encoded.size() - 5] == '#';
    const size_t full_groups_size = has_tail ? encoded.size() - 5 : encoded.size();

    std::string result;
    result.reserve(encoded.size() / 5 * 4);
    for (size_t pos = 0; pos < full_groups_size; pos += 5)
    {
        UInt64 value = 0;
        for (size_t i = 0; i < 5; ++i)
        {
            const auto digit = decode_table[static_cast<UInt8>(encoded[pos + i])];
            if (digit < 0)
                throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid character at position {} of a Z85 encoded string", pos + i);
            value = value * 85 + static_cast<UInt64>(digit);
        }
        if (value > std::numeric_limits<UInt32>::max())
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid group at position {} of a Z85 encoded string", pos);

        for (int shift = 24; shift >= 0; shift -= 8)
            result += static_cast<char>((value >> shift) & 0xFF);
    }

    if (has_tail)
    {
        size_t missing_bytes = 0;
        while (missing_bytes < 5 && encoded[full_groups_size + missing_bytes] == '#')
            ++missing_bytes;
        if (missing_bytes > 3)
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid last group of a Z85 encoded string");

        UInt64 value = 0;
        for (size_t i = full_groups_size + missing_bytes; i < encoded.size(); ++i)
        {
            const auto digit = decode_table[static_cast<UInt8>(encoded[i])];
            if (digit < 0)
                throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid character at position {} of a Z85 encoded string", i);
            value = value * 85 + static_cast<UInt64>(digit);
        }

        const int bytes = 4 - static_cast<int>(missing_bytes);
        if (value >= (1ULL << (8 * bytes)))
            throw DB::Exception(DB::ErrorCodes::INCORRECT_DATA, "Invalid last group of a Z85 encoded string");
        for (int shift = 8 * (bytes - 1); shift >= 0; shift -= 8)
            result += static_cast<char>((value >> shift) & 0xFF);
    }
    return result;
}

DeletedRows readDeletionVector(
    const DeletionVectorDescriptor & descriptor,
    const IKernelHelper & helper,
    const DB::ObjectStoragePtr & object_storage,
    const DB::ContextPtr & context,
    const LoggerPtr & log)
{
    if (descriptor.storage_type == "i")
        return parseBitmap(decodeZ85(descriptor.path_or_inline_dv), "stored inline");

    std::string path;
    if (descriptor.storage_type == "u")
    {
        /// An optional directory prefix, and the UUID of the file.
        const auto & encoded = descriptor.path_or_inline_dv;
        if (encoded.size() < ENCODED_UUID_LENGTH)
            throw DB::Exception(
                DB::ErrorCodes::INCORRECT_DATA,
                "The path of a deletion vector must have at least {} characters, got {}", ENCODED_UUID_LENGTH, encoded.size());

        const auto prefix = encoded.substr(0, encoded.size() - ENCODED_UUID_LENGTH);
        const auto file_name = "deletion_vector_" + formatUUID(decodeZ85(std::string_view(encoded).substr(prefix.size()))) + ".bin";
        path = DB::resolvePathInsideTable(helper.getDataPath(), prefix.empty() ? file_name : prefix + "/" + file_name);
    }
    else if (descriptor.storage_type == "p")
    {
        path = helper.resolveDataFilePath(descriptor.path_or_inline_dv, context);
    }
    else
    {
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA, "Unknown storage type of a deletion vector: `{}`", descriptor.storage_type);
    }

    if (descriptor.size_in_bytes < static_cast<Int32>(sizeof(UInt32)))
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA, "The deletion vector in the file `{}` has an invalid size {}", path, descriptor.size_in_bytes);
    if (descriptor.offset && *descriptor.offset < 1)
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA, "The deletion vector in the file `{}` has an invalid offset {}", path, *descriptor.offset);

    DB::RelativePathWithMetadata object(path);
    auto buf = DB::createReadBuffer(object, object_storage, context, log);

    /// The file starts with the version of the format. A deletion vector is its size, the bitmap and the checksum
    /// of the bitmap. One file can have the deletion vectors of several data files.
    UInt8 version = 0;
    DB::readBinary(version, *buf);
    if (version != FILE_FORMAT_VERSION)
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA, "The file of deletion vectors `{}` has the version {}, expected {}",
            path, static_cast<UInt32>(version), static_cast<UInt32>(FILE_FORMAT_VERSION));

    if (descriptor.offset && *descriptor.offset != 1)
        buf->seek(*descriptor.offset, SEEK_SET);

    UInt32 size = 0;
    DB::readBinaryBigEndian(size, *buf);
    if (size != static_cast<UInt32>(descriptor.size_in_bytes))
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA,
            "The deletion vector in the file `{}` has the size {}, but the transaction log records the size {}",
            path, size, descriptor.size_in_bytes);

    std::string data(size, '\0');
    buf->readStrict(data.data(), size);

    UInt32 expected_checksum = 0;
    DB::readBinaryBigEndian(expected_checksum, *buf);

    Poco::Checksum checksum(Poco::Checksum::TYPE_CRC32);
    checksum.update(data.data(), size);
    if (checksum.checksum() != expected_checksum)
        throw DB::Exception(
            DB::ErrorCodes::INCORRECT_DATA,
            "Checksum mismatch of the deletion vector in the file `{}`: got {}, expected {}",
            path, checksum.checksum(), expected_checksum);

    return parseBitmap(data, fmt::format("in the file `{}`", path));
}

DB::DataLakeObjectMetadata::ExcludedRowsPtr toRowsBitmap(const DeletedRows & rows)
{
    if (rows.isEmpty())
        return nullptr;

    auto bitmap = std::make_shared<DB::DataLakeObjectMetadata::ExcludedRows>();
    for (const auto row : rows)
        bitmap->add(row);
    return bitmap;
}

}

#endif
