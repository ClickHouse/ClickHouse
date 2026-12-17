#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>

#include <Common/Exception.h>

#include <filesystem>
#include <limits>

#include <Poco/UUID.h>

#include <boost/algorithm/string/case_conv.hpp>
#include <fmt/format.h>

#if USE_AVRO

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

std::string toIcebergMetadataCompressionExtension(CompressionMethod method)
{
    /// Iceberg only defines gzip compression for metadata files, and its file
    /// extension is "gz" (org.apache.iceberg.TableMetadataParser.Codec).
    if (method == CompressionMethod::Gzip)
        return "gz";
    return toContentEncodingName(method);
}

FileNamesGenerator::FileNamesGenerator(
    const String & table_location_,
    bool use_uuid_in_metadata_,
    CompressionMethod compression_method_,
    const String & format_name_)
    : table_location(table_location_)
    , use_uuid_in_metadata(use_uuid_in_metadata_)
    , compression_method(compression_method_)
    , format_name(boost::to_lower_copy(format_name_))
{
    if (!table_location.empty() && table_location.back() != '/')
        table_location += '/';
}

FileNamesGenerator::FileNamesGenerator(const FileNamesGenerator & other)
{
    initial_version = other.initial_version;
    table_location = other.table_location;
    data_location = other.data_location;
    use_uuid_in_metadata = other.use_uuid_in_metadata;
    compression_method = other.compression_method;
    format_name = other.format_name;
    metadata_uuid = other.metadata_uuid;
    use_v_prefix_in_metadata = other.use_v_prefix_in_metadata;
}

FileNamesGenerator & FileNamesGenerator::operator=(const FileNamesGenerator & other)
{
    if (this == &other)
        return *this;

    initial_version = other.initial_version;
    table_location = other.table_location;
    data_location = other.data_location;
    use_uuid_in_metadata = other.use_uuid_in_metadata;
    compression_method = other.compression_method;
    format_name = other.format_name;
    metadata_uuid = other.metadata_uuid;
    use_v_prefix_in_metadata = other.use_v_prefix_in_metadata;

    return *this;
}

void FileNamesGenerator::setNextVersion(Int32 base_version, const String & metadata_path)
{
    initial_version = static_cast<Int64>(base_version) + 1;
    if (use_uuid_in_metadata)
        return;

    metadata_uuid.clear();
    const String filename = std::filesystem::path(metadata_path).filename();
    const auto dash = filename.find_first_of(".-");
    if (dash == String::npos || filename[dash] != '-')
        return;

    const auto uuid = filename.substr(dash + 1, filename.find('.', dash) - dash - 1);
    if (!Poco::UUID{}.tryParse(uuid))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid UUID in Iceberg metadata filename '{}'", filename);
    metadata_uuid = uuid;
    use_v_prefix_in_metadata = filename.starts_with('v');
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateDataFileName()
{
    auto uuid_str = uuid_generator.createRandom().toString();
    if (!data_location.empty())
        return Iceberg::IcebergPathFromMetadata(fmt::format("{}/data-{}.{}", data_location, uuid_str, format_name));
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}data/data-{}.{}", table_location, uuid_str, format_name));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateManifestEntryName()
{
    auto uuid_str = uuid_generator.createRandom().toString();
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/{}.avro", table_location, uuid_str));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateStatisticsFileName(Int64 snapshot_id)
{
    auto uuid_str = uuid_generator.createRandom().toString();
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/{}-{}.stats", table_location, snapshot_id, uuid_str));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateManifestListName(Int64 snapshot_id, Int32 format_version)
{
    auto uuid_str = uuid_generator.createRandom().toString();
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/snap-{}-{}-{}.avro", table_location, snapshot_id, format_version, uuid_str));
}

GeneratedMetadataFileWithInfo FileNamesGenerator::generateMetadataPathWithInfo()
{
    auto compression_suffix = toIcebergMetadataCompressionExtension(compression_method);
    if (!compression_suffix.empty())
        compression_suffix = "." + compression_suffix;
    if (initial_version > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg metadata version cannot be incremented");
    const auto used_version = static_cast<Int32>(initial_version++);
    if (!use_uuid_in_metadata && metadata_uuid.empty())
    {
        return GeneratedMetadataFileWithInfo{
            .path = Iceberg::IcebergPathFromMetadata(
                fmt::format("{}metadata/v{}{}.metadata.json", table_location, used_version, compression_suffix)),
            .version = used_version,
            .compression_method = compression_method};
    }
    else
    {
        auto uuid_str = metadata_uuid.empty() ? uuid_generator.createRandom().toString() : metadata_uuid;
        return GeneratedMetadataFileWithInfo{
            .path = Iceberg::IcebergPathFromMetadata(
                fmt::format(
                    "{}metadata/{}{:05d}-{}{}.metadata.json",
                    table_location,
                    use_v_prefix_in_metadata ? "v" : "",
                    used_version,
                    uuid_str,
                    compression_suffix)),
            .version = used_version,
            .compression_method = compression_method};
    }
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateVersionHint()
{
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/version-hint.text", table_location));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generatePositionDeleteFile()
{
    auto uuid_str = uuid_generator.createRandom().toString();
    if (!data_location.empty())
        return Iceberg::IcebergPathFromMetadata(fmt::format("{}/{}-deletes.{}", data_location, uuid_str, format_name));
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}data/{}-deletes.{}", table_location, uuid_str, format_name));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateDeletionVectorFile()
{
    auto uuid_str = uuid_generator.createRandom().toString();
    if (!data_location.empty())
        return Iceberg::IcebergPathFromMetadata(fmt::format("{}/{}-deletes.puffin", data_location, uuid_str));
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}data/{}-deletes.puffin", table_location, uuid_str));
}

}

#endif
