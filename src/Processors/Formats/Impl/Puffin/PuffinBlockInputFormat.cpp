#include <algorithm>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <IO/Deflate/Checksums.h>
#include <lz4frame.h>
#include <roaring/roaring.hh>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <Poco/Dynamic/Var.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Common/Exception.h>
#include <Core/Defines.h>
#include <IO/ReadBuffer.h>
#include <base/arithmeticOverflow.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Processors/Formats/Impl/Puffin/PuffinBlockInputFormat.h>
#include <Processors/Formats/Impl/Puffin/PuffinCommon.h>
#include <IO/ReadBufferFromMemory.h>

#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LZ4_DECODER_FAILED;
}

namespace
{

constexpr UInt8 PUFFIN_FOOTER_COMPRESSED_FLAG = 0x01;
constexpr size_t PUFFIN_FOOTER_TRAILER_SIZE = 12;
constexpr size_t PUFFIN_FOOTER_LZ4_MAX_RATIO = 255;
constexpr size_t PUFFIN_FOOTER_MAX_PAYLOAD_SIZE = 16 * 1024 * 1024;
constexpr UInt64 PUFFIN_DV_MAX_MATERIALIZED_POSITIONS = 100'000'000;
constexpr size_t PUFFIN_DV_MAX_BLOB_SIZE = 2ULL * 1024 * 1024 * 1024;

UInt64 positionFromKeyAndSubPosition(UInt32 key, UInt32 sub_position)
{
    return (static_cast<UInt64>(key) << 32) | static_cast<UInt64>(sub_position);
}

void checkMagic(const UInt8 * p, const char * context)
{
    if (std::memcmp(p, PUFFIN_MAGIC, 4) != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Puffin magic ({})", context);
}

void validatePuffinBlobBounds(Int64 offset, Int64 length, size_t blob_region_end, size_t blob_index)
{
    if (offset < static_cast<Int64>(sizeof(PUFFIN_MAGIC)) || length < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: offset/length out of bounds", blob_index);

    Int64 end = 0;
    if (common::addOverflow(offset, length, end))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: offset/length out of bounds", blob_index);

    if (static_cast<UInt64>(end) > blob_region_end)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: offset/length out of bounds", blob_index);
}

void validatePuffinFooterFlags(const UInt8 flags[4])
{
    if (flags[1] != 0 || flags[2] != 0 || flags[3] != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Puffin footer flags");
    if ((flags[0] & ~PUFFIN_FOOTER_COMPRESSED_FLAG) != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown Puffin footer flags");
}

String decompressPuffinFooterPayload(const char * data, size_t size, size_t max_payload_size)
{
    LZ4F_dctx * dctx = nullptr;
    size_t ret = LZ4F_createDecompressionContext(&dctx, LZ4F_VERSION);
    if (LZ4F_isError(ret))
        throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Failed to create LZ4 decompression context: {}", LZ4F_getErrorName(ret));

    struct DecompressionContextGuard
    {
        LZ4F_dctx * dctx;
        explicit DecompressionContextGuard(LZ4F_dctx * dctx_) : dctx(dctx_) { }
        ~DecompressionContextGuard() { LZ4F_freeDecompressionContext(dctx); }
    };
    DecompressionContextGuard guard(dctx);

    LZ4F_frameInfo_t frame_info{};
    size_t header_size = size;
    ret = LZ4F_getFrameInfo(dctx, &frame_info, data, &header_size);
    if (LZ4F_isError(ret))
        throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Failed to read LZ4 frame info for Puffin footer: {}", LZ4F_getErrorName(ret));

    const char * src = data + header_size;
    size_t src_remaining = size - header_size;

    size_t max_by_ratio = 0;
    if (common::mulOverflow(size, PUFFIN_FOOTER_LZ4_MAX_RATIO, max_by_ratio))
        throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Puffin footer compressed payload is too large");

    if (frame_info.contentSize == 0)
        throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Puffin footer LZ4 frame must declare content size");

    const size_t max_decompressed_size = std::min(max_by_ratio, max_payload_size);
    if (frame_info.contentSize > max_decompressed_size)
    {
        if (max_decompressed_size == max_payload_size)
            throw Exception(
                ErrorCodes::LZ4_DECODER_FAILED,
                "Puffin footer LZ4 content size {} exceeds absolute decompression limit {}",
                frame_info.contentSize,
                max_payload_size);

        throw Exception(
            ErrorCodes::LZ4_DECODER_FAILED,
            "Puffin footer LZ4 content size {} exceeds decompression limit {}",
            frame_info.contentSize,
            max_decompressed_size);
    }

    String result;
    result.resize(static_cast<size_t>(frame_info.contentSize));

    size_t dst_offset = 0;
    while (true)
    {
        size_t src_read = src_remaining;
        size_t dst_write = result.size() - dst_offset;
        ret = LZ4F_decompress(dctx, result.data() + dst_offset, &dst_write, src, &src_read, nullptr);
        if (LZ4F_isError(ret))
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Failed to decompress Puffin footer: {}", LZ4F_getErrorName(ret));

        src += src_read;
        src_remaining -= src_read;
        dst_offset += dst_write;

        if (ret == 0)
            break;

        if (dst_write == 0 && src_read == 0)
            throw Exception(ErrorCodes::LZ4_DECODER_FAILED, "Puffin footer LZ4 frame is incomplete");

        if (dst_offset == result.size())
            throw Exception(
                ErrorCodes::LZ4_DECODER_FAILED,
                "Puffin footer decompressed size exceeds declared content size {}",
                frame_info.contentSize);
    }

    if (dst_offset != frame_info.contentSize)
        throw Exception(
            ErrorCodes::LZ4_DECODER_FAILED,
            "Puffin footer LZ4 decompressed size {} does not match content size {}",
            dst_offset,
            frame_info.contentSize);

    if (src_remaining != 0)
        throw Exception(
            ErrorCodes::LZ4_DECODER_FAILED,
            "Puffin footer LZ4 frame has {} trailing bytes",
            src_remaining);

    result.resize(dst_offset);
    return result;
}

void requireBlobMetadataField(const Poco::JSON::Object::Ptr & blob_obj, const char * field_name, size_t blob_index)
{
    if (!blob_obj->has(field_name) || blob_obj->isNull(field_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: missing required field '{}'", blob_index, field_name);
}

bool isJSONInteger(const Poco::Dynamic::Var & value)
{
    return value.isInteger() && !value.isBoolean();
}

std::optional<Int64> tryJSONIntegerAsInt64(const Poco::Dynamic::Var & value)
{
    if (value.isInteger() && !value.isSigned())
    {
        const auto as_uint64 = value.convert<UInt64>();
        if (as_uint64 > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            return std::nullopt;
        return static_cast<Int64>(as_uint64);
    }

    return value.convert<Int64>();
}

Int64 requireBlobMetadataInt64(const Poco::JSON::Object::Ptr & blob_obj, const char * field_name, size_t blob_index)
{
    requireBlobMetadataField(blob_obj, field_name, blob_index);
    const Poco::Dynamic::Var & value = blob_obj->get(field_name);
    if (!isJSONInteger(value))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: field '{}' must be an integer", blob_index, field_name);

    auto as_int64 = tryJSONIntegerAsInt64(value);
    if (!as_int64)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: field '{}' is out of Int64 range", blob_index, field_name);
    return *as_int64;
}

Int32 requireBlobMetadataFieldsElementInt32(const Poco::Dynamic::Var & value, size_t blob_index, size_t field_index)
{
    if (!isJSONInteger(value))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: fields[{}] must be an integer", blob_index, field_index);

    auto as_int64 = tryJSONIntegerAsInt64(value);
    if (!as_int64)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: fields[{}] is out of Int64 range", blob_index, field_index);

    if (*as_int64 < std::numeric_limits<Int32>::min() || *as_int64 > std::numeric_limits<Int32>::max())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: fields[{}] is out of Int32 range", blob_index, field_index);

    return static_cast<Int32>(*as_int64);
}

String requireJSONStringValue(const Poco::Dynamic::Var & value, size_t blob_index, const char * field_name)
{
    if (!value.isString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: field '{}' must be a string", blob_index, field_name);
    return value.extract<String>();
}

String requireBlobMetadataString(const Poco::JSON::Object::Ptr & blob_obj, const char * field_name, size_t blob_index)
{
    requireBlobMetadataField(blob_obj, field_name, blob_index);
    return requireJSONStringValue(blob_obj->get(field_name), blob_index, field_name);
}

void requireDeletionVectorV1Properties(const PuffinBlob & blob, size_t blob_index)
{
    static constexpr const char * required_properties[] = {"referenced-data-file", "cardinality"};
    for (const char * key : required_properties)
    {
        auto it = blob.properties.find(key);
        if (it == blob.properties.end() || it->second.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Puffin blob {}: deletion-vector-v1 missing required property '{}'",
                blob_index,
                key);
    }

    UInt64 cardinality = 0;
    if (!tryParse(cardinality, blob.properties.at("cardinality")))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Puffin blob {}: deletion-vector-v1 property 'cardinality' must be an unsigned integer",
            blob_index);
}

void validateDatasketchesThetaV1Properties(const PuffinBlob & blob, size_t blob_index)
{
    auto it = blob.properties.find("ndv");
    if (it == blob.properties.end())
        return;
    UInt64 ndv = 0;
    if (!tryParse(ndv, it->second))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Puffin blob {}: apache-datasketches-theta-v1 property 'ndv' must be an unsigned integer",
            blob_index);
}

void parseStringValuedProperties(
    const Poco::JSON::Object::Ptr & props_obj,
    MapWithMemoryTracking<String, String> * out,
    bool for_blob,
    size_t blob_index)
{
    for (const auto & [key, val] : *props_obj)
    {
        if (!val.isString())
        {
            if (for_blob)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: property '{}' must be a string", blob_index, key);
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin footer property '{}' must be a string", key);
        }
        if (out)
            out->emplace(key, val.extract<String>());
    }
}

void parseBlobProperties(const Poco::JSON::Object::Ptr & blob_obj, PuffinBlob & blob, size_t blob_index, bool required)
{
    if (!blob_obj->has("properties"))
    {
        if (required)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: missing required field 'properties'", blob_index);
        return;
    }

    if (blob_obj->isNull("properties"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: field 'properties' must be an object", blob_index);

    auto props_obj = blob_obj->getObject("properties");
    if (!props_obj)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: field 'properties' must be an object", blob_index);

    parseStringValuedProperties(props_obj, &blob.properties, /*for_blob=*/true, blob_index);
}

void validateFileMetadataProperties(const Poco::JSON::Object::Ptr & footer_obj)
{
    if (!footer_obj->has("properties"))
        return;

    if (footer_obj->isNull("properties"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin footer field 'properties' must be an object");

    auto props_obj = footer_obj->getObject("properties");
    if (!props_obj)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin footer field 'properties' must be an object");

    parseStringValuedProperties(props_obj, /*out=*/nullptr, /*for_blob=*/false, /*blob_index=*/0);
}

VectorWithMemoryTracking<PuffinBlob> parseFooterJSON(const String & footer_json, size_t blob_region_end)
{
    Poco::JSON::Parser parser;
    Poco::Dynamic::Var root;
    try
    {
        root = parser.parse(footer_json);
    }
    catch (const Exception &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse Puffin footer JSON: {}", e.displayText());
    }

    if (root.type() != typeid(Poco::JSON::Object::Ptr))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin footer JSON must be an object");

    auto obj = root.extract<Poco::JSON::Object::Ptr>();

    validateFileMetadataProperties(obj);

    if (!obj->has("blobs") || obj->isNull("blobs"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin footer is missing required field 'blobs'");

    auto blobs_arr = obj->getArray("blobs");
    if (!blobs_arr)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin footer field 'blobs' must be an array");

    VectorWithMemoryTracking<PuffinBlob> blobs;
    for (size_t i = 0; i < blobs_arr->size(); ++i)
    {
        auto blob_obj = blobs_arr->getObject(static_cast<unsigned>(i));
        if (!blob_obj)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: must be an object", i);

        PuffinBlob blob;

        blob.type = requireBlobMetadataString(blob_obj, "type", i);
        blob.snapshot_id = requireBlobMetadataInt64(blob_obj, "snapshot-id", i);
        blob.sequence_number = requireBlobMetadataInt64(blob_obj, "sequence-number", i);
        blob.offset = requireBlobMetadataInt64(blob_obj, "offset", i);
        blob.length = requireBlobMetadataInt64(blob_obj, "length", i);

        if (blob.type == PUFFIN_DELETION_VECTOR_BLOB_TYPE)
        {
            if (blob_obj->has("compression-codec"))
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Puffin blob {}: deletion-vector-v1 must omit 'compression-codec'",
                    i);

            parseBlobProperties(blob_obj, blob, i, /*required=*/true);
            requireDeletionVectorV1Properties(blob, i);
        }
        else if (blob.type == PUFFIN_DATASKETCHES_THETA_BLOB_TYPE)
        {
            if (blob_obj->has("compression-codec") && !blob_obj->isNull("compression-codec"))
                blob.compression_codec = requireBlobMetadataString(blob_obj, "compression-codec", i);

            parseBlobProperties(blob_obj, blob, i, /*required=*/false);
            validateDatasketchesThetaV1Properties(blob, i);
        }
        else
        {
            /// Like Iceberg's `FileMetadataParser`, a null `compression-codec` means no compression.
            if (blob_obj->has("compression-codec") && !blob_obj->isNull("compression-codec"))
                blob.compression_codec = requireBlobMetadataString(blob_obj, "compression-codec", i);

            parseBlobProperties(blob_obj, blob, i, /*required=*/false);
        }

        requireBlobMetadataField(blob_obj, "fields", i);
        auto fields_arr = blob_obj->getArray("fields");
        if (!fields_arr)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob {}: field 'fields' must be an array", i);

        for (size_t j = 0; j < fields_arr->size(); ++j)
            blob.fields.push_back(requireBlobMetadataFieldsElementInt32(fields_arr->get(static_cast<unsigned>(j)), i, j));

        validatePuffinBlobBounds(blob.offset, blob.length, blob_region_end, i);

        blobs.push_back(std::move(blob));
    }
    return blobs;
}

VectorWithMemoryTracking<PuffinBlob> readPuffinFooterFromSeekable(SeekableReadBuffer & seekable, size_t file_size, size_t max_payload_size)
{
    if (file_size < 16)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin file too small");

    seekable.seek(0, SEEK_SET);
    char magic_buf[4];
    seekable.readStrict(magic_buf, 4);
    checkMagic(reinterpret_cast<const UInt8 *>(magic_buf), "header");

    seekable.seek(static_cast<off_t>(file_size - PUFFIN_FOOTER_TRAILER_SIZE), SEEK_SET);
    Int32 footer_length_signed = 0;
    readBinaryLittleEndian(footer_length_signed, seekable);

    UInt8 flags[4] = {};
    seekable.readStrict(reinterpret_cast<char *>(flags), sizeof(flags));

    char trailing_buf[4];
    seekable.readStrict(trailing_buf, 4);
    checkMagic(reinterpret_cast<const UInt8 *>(trailing_buf), "trailing");
    validatePuffinFooterFlags(flags);

    if (footer_length_signed <= 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Puffin footer length: {}", footer_length_signed);

    UInt64 footer_trailer_size = 0;
    if (common::addOverflow(
            static_cast<UInt64>(footer_length_signed),
            static_cast<UInt64>(PUFFIN_FOOTER_TRAILER_SIZE),
            footer_trailer_size)
        || footer_trailer_size > file_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Puffin footer length: {}", footer_length_signed);

    const size_t footer_length = static_cast<size_t>(footer_length_signed);
    const size_t payload_start = file_size - PUFFIN_FOOTER_TRAILER_SIZE - footer_length;
    /// Footer layout is Magic | FooterPayload | …; require a distinct footer-open Magic after the
    /// file header Magic (payload_start == 4 would reuse the header Magic when blobs is empty).
    if (payload_start < 2 * sizeof(PUFFIN_MAGIC))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid Puffin footer length: {}", footer_length_signed);

    if (footer_length > max_payload_size)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Puffin footer payload size {} exceeds absolute limit {}",
            footer_length,
            max_payload_size);

    seekable.seek(static_cast<off_t>(payload_start - sizeof(PUFFIN_MAGIC)), SEEK_SET);
    char leading_magic_buf[4];
    seekable.readStrict(leading_magic_buf, 4);
    checkMagic(reinterpret_cast<const UInt8 *>(leading_magic_buf), "footer");

    String footer_payload(footer_length, '\0');
    seekable.seek(static_cast<off_t>(payload_start), SEEK_SET);
    seekable.readStrict(footer_payload.data(), footer_length);

    String footer_json;
    if ((flags[0] & PUFFIN_FOOTER_COMPRESSED_FLAG) != 0)
        footer_json = decompressPuffinFooterPayload(footer_payload.data(), footer_payload.size(), max_payload_size);
    else
        footer_json = std::move(footer_payload);

    const size_t blob_region_end = payload_start - sizeof(PUFFIN_MAGIC);
    return parseFooterJSON(footer_json, blob_region_end);
}

}

PuffinFooter readPuffinFooter(ReadBuffer & buf, bool seekable_read, bool limit_footer_size)
{
    PuffinFooter result;
    const size_t max_payload_size = limit_footer_size ? PUFFIN_FOOTER_MAX_PAYLOAD_SIZE : std::numeric_limits<size_t>::max();

    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&buf);
    auto file_size_opt = tryGetFileSizeFromReadBuffer(buf);

    if (seekable_read && seekable && seekable->checkIfActuallySeekable() && file_size_opt)
    {
        result.blobs = readPuffinFooterFromSeekable(*seekable, *file_size_opt, max_payload_size);
    }
    else
    {
        result.data.resize(sizeof(PUFFIN_MAGIC));
        const size_t magic_read = buf.read(reinterpret_cast<char *>(result.data.data()), sizeof(PUFFIN_MAGIC));
        if (magic_read < sizeof(PUFFIN_MAGIC))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin file too small");
        checkMagic(result.data.data(), "header");

        VectorWithMemoryTracking<UInt8> tmp(DEFAULT_BLOCK_SIZE);
        while (!buf.eof())
        {
            size_t n = buf.read(reinterpret_cast<char *>(tmp.data()), tmp.size());
            result.data.insert(result.data.end(), tmp.data(), tmp.data() + n);
        }

        ReadBufferFromMemory mem_buf(result.data.data(), result.data.size());
        result.blobs = readPuffinFooterFromSeekable(mem_buf, result.data.size(), max_payload_size);
    }

    return result;
}

String readPuffinBlobBytes(
    const PuffinBlob & blob, ReadBuffer & buf, const VectorWithMemoryTracking<UInt8> & data, bool seekable_read)
{
    const size_t length = static_cast<size_t>(blob.length);

    /// When the footer path buffered the whole file, copy from that buffer — the original input
    /// may still look Seekable (e.g. a consumed pipe) but must not be seeked.
    if (!data.empty())
    {
        if (static_cast<UInt64>(blob.offset) + static_cast<UInt64>(blob.length) > data.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob offset/length out of bounds of buffered data");

        return String(reinterpret_cast<const char *>(data.data() + blob.offset), length);
    }

    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&buf);
    if (!seekable_read || !seekable || !seekable->checkIfActuallySeekable())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read Puffin blob: input is not seekable and was not buffered");

    seekable->seek(blob.offset, SEEK_SET);
    String result(length, '\0');
    seekable->readStrict(result.data(), length);
    return result;
}

namespace
{

void readDeletionVectorEnvelopePrefix(
    const PuffinBlob & blob, ReadBuffer & buf, const VectorWithMemoryTracking<UInt8> & data, bool seekable_read, UInt8 header[8])
{
    if (!data.empty())
    {
        if (static_cast<UInt64>(blob.offset) + 8 > data.size())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Puffin blob offset/length out of bounds of buffered data");
        std::memcpy(header, data.data() + static_cast<size_t>(blob.offset), 8);
        return;
    }

    auto * seekable = dynamic_cast<SeekableReadBuffer *>(&buf);
    if (!seekable_read || !seekable || !seekable->checkIfActuallySeekable())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read Puffin blob: input is not seekable and was not buffered");

    seekable->seek(blob.offset, SEEK_SET);
    seekable->readStrict(reinterpret_cast<char *>(header), 8);
}

String readDeletionVectorBlobBytes(
    const PuffinBlob & blob, ReadBuffer & buf, const VectorWithMemoryTracking<UInt8> & data, bool seekable_read)
{
    if (blob.length < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector blob length is negative");

    if (static_cast<UInt64>(blob.length) > PUFFIN_DV_MAX_BLOB_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Deletion vector blob length {} exceeds absolute limit {}",
            blob.length,
            PUFFIN_DV_MAX_BLOB_SIZE);

    if (static_cast<UInt64>(blob.length) < 12)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector blob is too small");

    UInt8 header[8];
    readDeletionVectorEnvelopePrefix(blob, buf, data, seekable_read, header);

    ReadBufferFromMemory header_buf(reinterpret_cast<const UInt8 *>(header), sizeof(header));
    UInt32 combined_length = 0;
    readBinaryBigEndian(combined_length, header_buf);
    if (std::memcmp(header + sizeof(UInt32), DELETION_VECTOR_MAGIC, sizeof(DELETION_VECTOR_MAGIC)) != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector magic");

    if (combined_length < sizeof(DELETION_VECTOR_MAGIC))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector combined length: {}", combined_length);

    UInt64 expected_blob_size = 0;
    if (common::addOverflow(static_cast<UInt64>(combined_length), UInt64{8}, expected_blob_size))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector combined length: {}", combined_length);

    if (static_cast<UInt64>(blob.length) != expected_blob_size)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Deletion vector blob size {} does not match combined length {}",
            blob.length,
            combined_length);

    return readPuffinBlobBytes(blob, buf, data, seekable_read);
}

roaring::Roaring readRoaringPortableSafe(const char * data, size_t size, Int32 key)
{
    roaring::Roaring bitmap;
    try
    {
        bitmap = roaring::Roaring::readSafe(data, size);
    }
    catch (const std::exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to deserialize deletion vector roaring bitmap at key {}: {}", key, e.what());
    }

    /// `readSafe` only checks byte bounds: a structurally invalid bitmap can crash iteration or yield wrong positions.
    const char * reason = nullptr;
    if (!bitmap.internal_validate(&reason))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Failed to deserialize deletion vector roaring bitmap at key {}: {}",
            key,
            reason ? reason : "invalid bitmap structure");

    return bitmap;
}

template <typename OnPosition>
void deserializeRoaringPositionBitmap(std::string_view bytes, std::optional<UInt64> declared_cardinality, OnPosition && on_position)
{
    if (bytes.size() < sizeof(Int64))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector bitmap is too small");

    const char * ptr = bytes.data();
    size_t remaining = bytes.size();

    /// Iceberg deletion-vector roaring layout stores count and keys as little-endian.
    const Int64 bitmap_count = unalignedLoadLittleEndian<Int64>(ptr);
    ptr += sizeof(Int64);
    remaining -= sizeof(Int64);

    if (bitmap_count < 0 || bitmap_count > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector bitmap count: {}", bitmap_count);

    Int32 last_key = -1;
    Int32 remaining_count = static_cast<Int32>(bitmap_count);
    UInt64 running_cardinality = 0;

    while (remaining_count > 0)
    {
        if (remaining < sizeof(Int32))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector bitmap is truncated while reading key");

        const Int32 key = unalignedLoadLittleEndian<Int32>(ptr);
        ptr += sizeof(Int32);
        remaining -= sizeof(Int32);

        if (key < 0 || key > DELETION_VECTOR_MAX_KEY)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector bitmap key: {}", key);
        if (key <= last_key)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector bitmap keys must be sorted in ascending order");

        auto bitmap = readRoaringPortableSafe(ptr, remaining, key);

        const size_t bitmap_size = bitmap.getSizeInBytes(/*portable=*/true);
        if (bitmap_size > remaining)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector roaring bitmap at key {} exceeds blob size", key);

        const UInt64 bitmap_cardinality = bitmap.cardinality();
        UInt64 new_running_cardinality = 0;
        if (common::addOverflow(running_cardinality, bitmap_cardinality, new_running_cardinality))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector cardinality overflows UInt64");

        if (declared_cardinality.has_value() && new_running_cardinality > *declared_cardinality)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Deletion vector cardinality {} exceeds declared cardinality {}",
                new_running_cardinality,
                *declared_cardinality);

        running_cardinality = new_running_cardinality;

        for (UInt32 sub_position : bitmap)
        {
            const UInt64 position = positionFromKeyAndSubPosition(static_cast<UInt32>(key), sub_position);
            if (position > static_cast<UInt64>(DELETION_VECTOR_MAX_POSITION))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector position {} is out of supported range", position);
            on_position(position);
        }

        ptr += bitmap_size;
        remaining -= bitmap_size;
        last_key = key;
        --remaining_count;
    }

    if (remaining != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector bitmap has {} trailing bytes", remaining);

    if (declared_cardinality.has_value() && running_cardinality != *declared_cardinality)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Deletion vector cardinality {} does not match deserialized row count {}",
            *declared_cardinality,
            running_cardinality);
}

std::string_view extractDeletionVectorPayload(std::string_view blob)
{
    if (blob.size() < 12)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector blob is too small");

    const auto * blob_bytes = reinterpret_cast<const UInt8 *>(blob.data());
    ReadBufferFromMemory mem_buf(blob.data(), blob.size());
    UInt32 combined_length = 0;
    readBinaryBigEndian(combined_length, mem_buf);
    if (combined_length < sizeof(DELETION_VECTOR_MAGIC))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector combined length: {}", combined_length);

    const size_t vector_size = combined_length - sizeof(DELETION_VECTOR_MAGIC);
    const size_t expected_blob_size = sizeof(UInt32) + combined_length + sizeof(UInt32);
    if (blob.size() != expected_blob_size)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector blob size {} does not match combined length {}", blob.size(), combined_length);

    if (std::memcmp(blob_bytes + sizeof(UInt32), DELETION_VECTOR_MAGIC, sizeof(DELETION_VECTOR_MAGIC)) != 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid deletion vector magic");

    const UInt8 * crc_input = blob_bytes + sizeof(UInt32);
    const size_t crc_input_size = combined_length;
    mem_buf.ignore(combined_length);
    UInt32 expected_crc = 0;
    readBinaryBigEndian(expected_crc, mem_buf);
    const UInt32 actual_crc = Deflate::crc32(0, crc_input, crc_input_size);
    if (expected_crc != actual_crc)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deletion vector CRC mismatch");

    return std::string_view(blob.data() + 2 * sizeof(UInt32), vector_size);
}

void deserializeDeletionVectorV1(std::string_view blob, UInt64 expected_cardinality, ColumnUInt64 & positions)
{
    if (expected_cardinality > PUFFIN_DV_MAX_MATERIALIZED_POSITIONS)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Deletion vector cardinality {} exceeds materialization limit {}",
            expected_cardinality,
            PUFFIN_DV_MAX_MATERIALIZED_POSITIONS);

    deserializeRoaringPositionBitmap(
        extractDeletionVectorPayload(blob), expected_cardinality, [&](UInt64 position) { positions.insertValue(position); });
}

NamesAndTypesList getPuffinMetadataSchema()
{
    return {
        {"blob_type", make_intrusive<DataTypeString>()},
        {"snapshot_id", make_intrusive<DataTypeInt64>()},
        {"sequence_number", make_intrusive<DataTypeInt64>()},
        {"fields", make_intrusive<DataTypeArray>(make_intrusive<DataTypeInt32>())},
        {"offset", make_intrusive<DataTypeInt64>()},
        {"length", make_intrusive<DataTypeInt64>()},
        {"compression_codec", make_intrusive<DataTypeString>()},
        {"properties", make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>())},
    };
}

NamesAndTypesList getPuffinSchema()
{
    return {
        {"referenced_data_file", make_intrusive<DataTypeString>()},
        {"deleted_rows", make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())},
    };
}

void checkPuffinFormatHeader(const Block & header, const NamesAndTypesList & expected_schema, const char * format_name)
{
    UnorderedMapWithMemoryTracking<String, DataTypePtr> name_to_type;
    for (const auto & [name, type] : expected_schema)
        name_to_type[name] = type;

    String allowed_columns;
    for (const auto & [name, type] : expected_schema)
    {
        if (!allowed_columns.empty())
            allowed_columns += ", ";
        allowed_columns += name;
    }

    for (const auto & [name, type] : header.getNamesAndTypes())
    {
        auto it = name_to_type.find(name);
        if (it == name_to_type.end())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected column: {}. {} format allows only the next columns: {}",
                name,
                format_name,
                allowed_columns);

        if (!it->second->equals(*type))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected type {} for column {}. Expected type: {}",
                type->getName(),
                name,
                it->second->getName());
    }
}

void checkPuffinMetadataHeader(const Block & header)
{
    checkPuffinFormatHeader(header, getPuffinMetadataSchema(), "PuffinMetadata");
}

void checkPuffinHeader(const Block & header)
{
    checkPuffinFormatHeader(header, getPuffinSchema(), "Puffin");
}

}

void forEachDeletionVectorPosition(std::string_view blob, const std::function<void(UInt64)> & on_position)
{
    deserializeRoaringPositionBitmap(extractDeletionVectorPayload(blob), /*declared_cardinality=*/ std::nullopt, on_position);
}

PuffinMetadataInputFormat::PuffinMetadataInputFormat(ReadBuffer & buf, SharedHeader header_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &buf)
    , seekable_read(format_settings_.seekable_read)
{
    checkPuffinMetadataHeader(getPort().getHeader());
}

Chunk PuffinMetadataInputFormat::read()
{
    if (!initialized)
    {
        blob_index = 0;
        footer = readPuffinFooter(*in, seekable_read);
        footer.data.clear();
        footer.data.shrink_to_fit();
        initialized = true;
    }
    if (footer.blobs.size() <= blob_index)
        return {};

    const PuffinBlob & blob = footer.blobs[blob_index];
    ++blob_index;

    auto col_type = ColumnString::create();
    auto col_snap = ColumnInt64::create();
    auto col_seq = ColumnInt64::create();
    auto col_fields_data = ColumnInt32::create();
    auto col_fields_offsets = ColumnArray::ColumnOffsets::create();
    auto col_offset = ColumnInt64::create();
    auto col_length = ColumnInt64::create();
    auto col_codec = ColumnString::create();
    auto col_props_keys = ColumnString::create();
    auto col_props_vals = ColumnString::create();
    auto col_props_offsets = ColumnArray::ColumnOffsets::create();

    col_type->insertData(blob.type.data(), blob.type.size());
    col_snap->insertValue(blob.snapshot_id);
    col_seq->insertValue(blob.sequence_number);
    for (Int32 f : blob.fields)
        col_fields_data->insertValue(f);
    col_fields_offsets->insertValue(blob.fields.size());
    col_offset->insertValue(blob.offset);
    col_length->insertValue(blob.length);
    col_codec->insertData(blob.compression_codec.data(), blob.compression_codec.size());
    for (const auto & [k, v] : blob.properties)
    {
        col_props_keys->insertData(k.data(), k.size());
        col_props_vals->insertData(v.data(), v.size());
    }
    col_props_offsets->insertValue(blob.properties.size());

    auto col_fields = ColumnArray::create(std::move(col_fields_data), std::move(col_fields_offsets));
    MutableColumns prop_cols;
    prop_cols.push_back(std::move(col_props_keys));
    prop_cols.push_back(std::move(col_props_vals));
    MutableColumnPtr col_props_tuple = ColumnTuple::create(std::move(prop_cols));
    MutableColumnPtr col_props_arr = ColumnArray::create(std::move(col_props_tuple), std::move(col_props_offsets));
    MutableColumnPtr col_props = ColumnMap::create(std::move(col_props_arr));

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> built;
    built.emplace("blob_type",         std::move(col_type));
    built.emplace("snapshot_id",       std::move(col_snap));
    built.emplace("sequence_number",   std::move(col_seq));
    built.emplace("fields",            std::move(col_fields));
    built.emplace("offset",            std::move(col_offset));
    built.emplace("length",            std::move(col_length));
    built.emplace("compression_codec", std::move(col_codec));
    built.emplace("properties",        std::move(col_props));

    const Block & out_header = getPort().getHeader();
    MutableColumns result;
    result.reserve(out_header.columns());
    for (const auto & col_with_name : out_header)
        result.push_back(std::move(built.at(col_with_name.name)));
    return Chunk(std::move(result), 1);
}

PuffinInputFormat::PuffinInputFormat(ReadBuffer & buf, SharedHeader header_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &buf)
    , seekable_read(format_settings_.seekable_read)
{
    checkPuffinHeader(getPort().getHeader());
    need_deleted_rows = getPort().getHeader().has("deleted_rows");
}

Chunk PuffinInputFormat::read()
{
    if (!initialized)
    {
        blob_index = 0;
        footer = readPuffinFooter(*in, seekable_read);
        if (!need_deleted_rows)
        {
            footer.data.clear();
            footer.data.shrink_to_fit();
        }
        initialized = true;
    }

    while (blob_index < footer.blobs.size())
    {
        const size_t current_blob_index = blob_index;
        const auto & blob = footer.blobs[blob_index];
        ++blob_index;

        if (blob.type != PUFFIN_DELETION_VECTOR_BLOB_TYPE)
            continue;

        const auto & referenced_data_file = blob.properties.at("referenced-data-file");

        UInt64 expected_cardinality = 0;
        if (!tryParse(expected_cardinality, blob.properties.at("cardinality")))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Puffin blob {}: deletion-vector-v1 property 'cardinality' must be an unsigned integer",
                current_blob_index);

        auto col_file = ColumnString::create();
        col_file->insertData(referenced_data_file.data(), referenced_data_file.size());

        MutableColumnPtr col_rows;
        if (need_deleted_rows)
        {
            const String blob_data = readDeletionVectorBlobBytes(blob, *in, footer.data, seekable_read);
            auto col_rows_data = ColumnUInt64::create();
            deserializeDeletionVectorV1(blob_data, expected_cardinality, *col_rows_data);

            auto col_rows_offsets = ColumnArray::ColumnOffsets::create();
            col_rows_offsets->insertValue(col_rows_data->size());
            col_rows = ColumnArray::create(std::move(col_rows_data), std::move(col_rows_offsets));
        }

        const Block & out_header = getPort().getHeader();
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> built;
        built.emplace("referenced_data_file", std::move(col_file));
        if (need_deleted_rows)
            built.emplace("deleted_rows", std::move(col_rows));

        MutableColumns result;
        result.reserve(out_header.columns());
        for (const auto & col_with_name : out_header)
            result.push_back(std::move(built.at(col_with_name.name)));
        return Chunk(std::move(result), 1);
    }

    return {};
}

void PuffinMetadataInputFormat::resetParser()
{
    IInputFormat::resetParser();
    initialized = false;
    blob_index = 0;
    footer = {};
}

void PuffinInputFormat::resetParser()
{
    IInputFormat::resetParser();
    initialized = false;
    blob_index = 0;
    footer = {};
}

PuffinMetadataSchemaReader::PuffinMetadataSchemaReader(ReadBuffer & in_)
    : ISchemaReader(in_)
{
}

NamesAndTypesList PuffinMetadataSchemaReader::readSchema()
{
    return getPuffinMetadataSchema();
}

PuffinSchemaReader::PuffinSchemaReader(ReadBuffer & in_)
    : ISchemaReader(in_)
{
}

NamesAndTypesList PuffinSchemaReader::readSchema()
{
    return getPuffinSchema();
}

void registerInputFormatPuffin(FormatFactory & factory)
{
    factory.registerInputFormat(
        "PuffinMetadata",
        [](ReadBuffer & buf, const Block & sample, const RowInputFormatParams &, const FormatSettings & settings)
        { return std::make_shared<PuffinMetadataInputFormat>(buf, std::make_shared<const Block>(sample), settings); },
        /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("PuffinMetadata");

    factory.setDocumentation("PuffinMetadata", Documentation{
        .description = R"DOCS_MD(
## Description {#description}

Special input format for reading [Apache Iceberg Puffin](https://iceberg.apache.org/puffin-spec/) file footer metadata.
It outputs one row per blob entry from the footer `BlobMetadata` list.

Blobs of any type are listed. `deletion-vector-v1` blobs must omit `compression-codec` and have the `referenced-data-file` and `cardinality` properties, and `apache-datasketches-theta-v1` blobs must have the `ndv` property with an unsigned integer.

Fixed output columns:
- `blob_type` (`String`) - blob type, for example `deletion-vector-v1`
- `snapshot_id` (`Int64`) - snapshot id of the blob
- `sequence_number` (`Int64`) - sequence number of the blob
- `fields` (`Array(Int32)`) - list of field ids the blob applies to
- `offset` (`Int64`) - offset of the blob payload in the file
- `length` (`Int64`) - length of the blob payload in bytes
- `compression_codec` (`String`) - compression codec of the blob payload, if present
- `properties` (`Map(String, String)`) - blob-specific properties

Optional top-level `FileMetadata.properties` in the footer (for example `created-by`) are type-checked when present but are not returned as columns. If the key is present it must be a JSON object with string values (null is rejected).

LZ4-compressed and uncompressed puffin footers are supported. Footer payload size (and declared LZ4 content size) is bounded by a compression ratio where applicable and an absolute ceiling; oversized footers are rejected before allocation.

## Example usage {#example-usage}

Inspect footer blobs:

```sql
SELECT blob_type, snapshot_id, sequence_number, offset, length, compression_codec,
       mapKeys(properties), mapValues(properties)
FROM file(deletes.puffin, PuffinMetadata);
```

Pair with the `Puffin` format to read `deletion-vector-v1` blob payloads.
)DOCS_MD",
        .related = {"Puffin"},
    });

    factory.registerInputFormat(
        "Puffin",
        [](ReadBuffer & buf, const Block & sample, const RowInputFormatParams &, const FormatSettings & settings)
        { return std::make_shared<PuffinInputFormat>(buf, std::make_shared<const Block>(sample), settings); },
        /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("Puffin");

    factory.setDocumentation("Puffin", Documentation{
        .description = R"DOCS_MD(
## Description {#description}

Format for reading and writing [Apache Iceberg Puffin](https://iceberg.apache.org/puffin-spec/) files.

The format exposes deleted row positions from `deletion-vector-v1` blobs. Blobs of other types, such as `apache-datasketches-theta-v1`, are skipped, as the Puffin specification requires; use `PuffinMetadata` to see them.
If a puffin file contains multiple `deletion-vector-v1` blobs, the format outputs one row per such blob.

Fixed output columns:
- `referenced_data_file` (`String`) - location of the data file the deletion vector applies to (`referenced-data-file` blob property)
- `deleted_rows` (`Array(UInt64)`) - 64-bit row positions deleted according to the deletion vector roaring bitmap

When used as an output format, the input must have the same two columns that the format produces when reading: the referenced data file (`String` or `LowCardinality(String)`) and the deleted row positions (an integer, one position per row, or an array of integers). The file contains one `deletion-vector-v1` blob per distinct referenced data file, ordered by the data file location, so a Puffin file with several deletion vectors can be copied as is. Positions of all rows with the same referenced data file are merged into one deletion vector, deduplicated and sorted; negative positions, positions above the Iceberg deletion vector limit and empty data file locations are rejected. Blob metadata is written the way Apache Iceberg writes deletion vectors: `fields` is `[2147483645]` (the `_pos` metadata column id), `snapshot-id` and `sequence-number` are `-1`, and the `referenced-data-file` and `cardinality` properties are set. The footer is uncompressed, so the resulting file can be registered in an Iceberg v3 table as a deletion vector delete file and read by other engines such as Apache Spark. Use `PuffinMetadata` on the written file to obtain `offset` and `length` of each blob for the `content_offset` and `content_size_in_bytes` manifest fields.

With the setting `output_format_puffin_blob_type` set to `apache-datasketches-theta-v1`, the format writes column statistics the way Apache Iceberg does instead: every input column becomes one `apache-datasketches-theta-v1` blob with a compact Apache DataSketches Theta sketch (default seed and size) over the non-null values of the column, and the `ndv` property is set to the estimated number of distinct values. Values are fed to the sketch in the Iceberg single-value binary serialization of the column type, so the sketches can be merged with ones written by Apache Spark: `Bool` as `boolean`, `Int8`, `UInt8`, `Int16`, `UInt16` and `Int32` as `int`, `UInt32`, `Int64` and `UInt64` as `long` (values of `UInt64` above the `Int64` range keep their bits), `Float32` as `float`, `Float64` as `double`, `Date` and `Date32` as `date`, `DateTime` and `DateTime64` with up to 6 digits of precision as `timestamp` (in microseconds), `String` as `string`, `FixedString` as `fixed`, `UUID` as `uuid` and `Decimal` as `decimal`; `Nullable` and `LowCardinality` of these types are supported too. Empty strings are ignored, like Iceberg does. The `fields` of the blobs are taken from the setting `output_format_puffin_field_ids`, `snapshot-id` and `sequence-number` from the settings `output_format_puffin_snapshot_id` and `output_format_puffin_sequence_number`; all three settings are required, because readers attach the statistics to the columns and the snapshot they name. The result can be registered as an Iceberg statistics file.

Deletion vectors whose declared `cardinality` exceeds an absolute materialization ceiling are rejected when `deleted_rows` is requested. Footer `deletion-vector-v1` properties (including that `cardinality` parses as an unsigned integer) are always validated. Selecting only `referenced_data_file` skips on-disk payload I/O and therefore also skips envelope, CRC, roaring deserialize, and the materialization ceiling — intentionally, so a path-only projection does not read up to the blob-size cap.

On-disk `deletion-vector-v1` blob length is bounded by an absolute ceiling (aligned with Iceberg's 2 GiB content-size check). When `deleted_rows` is requested, the reader peeks the envelope header (combined length and magic) before allocating the full payload; CRC is verified after the bounded read.

LZ4-compressed and uncompressed puffin footers are supported. Footer payload size (and declared LZ4 content size) is bounded by a compression ratio where applicable and an absolute ceiling; oversized footers are rejected before allocation.

Only a subset of output columns can be requested. A user-provided structure with unexpected column names or types is rejected when the format is created.

## Example usage {#example-usage}

Read deleted row positions with the referenced data file:

```sql
SELECT referenced_data_file, deleted_rows
FROM file(deletes.puffin, Puffin);
```

Expand deleted positions into individual rows:

```sql
SELECT referenced_data_file, row_number
FROM file(deletes.puffin, Puffin)
ARRAY JOIN deleted_rows AS row_number
ORDER BY referenced_data_file, row_number;
```

Use `PuffinMetadata` to inspect footer blob descriptors before reading deletion vectors.

Write deletion vectors for two data files into one Puffin file:

```sql
INSERT INTO FUNCTION file('deletes.puffin', Puffin)
SELECT * FROM values('referenced_data_file String, deleted_rows Array(UInt64)',
    ('s3://bucket/warehouse/db/table/data/00000-0-data.parquet', [2, 5, 7]),
    ('s3://bucket/warehouse/db/table/data/00001-0-data.parquet', [100, 65536]));
```

Write Theta sketches of two columns as an Iceberg statistics file:

```sql
INSERT INTO FUNCTION file('stats.puffin', Puffin)
SETTINGS output_format_puffin_blob_type = 'apache-datasketches-theta-v1', output_format_puffin_field_ids = '1,2',
    output_format_puffin_snapshot_id = 3051729675574597004, output_format_puffin_sequence_number = 1
SELECT number AS id, toString(number % 10) AS name FROM numbers(1000);

SELECT fields, properties['ndv'] FROM file('stats.puffin', PuffinMetadata);
```
)DOCS_MD",
        .related = {"PuffinMetadata"},
    });
}

void registerPuffinSchemaReaders(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "PuffinMetadata",
        [](ReadBuffer & buf, const FormatSettings &)
        { return std::make_shared<PuffinMetadataSchemaReader>(buf); });

    factory.registerSchemaReader(
        "Puffin",
        [](ReadBuffer & buf, const FormatSettings &)
        { return std::make_shared<PuffinSchemaReader>(buf); });
}

}
