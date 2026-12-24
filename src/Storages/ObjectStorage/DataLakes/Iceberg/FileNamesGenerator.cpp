#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>

#include <Common/Exception.h>

#include <filesystem>
#include <limits>
#include <string_view>

#include <Poco/UUID.h>
#include <Poco/UUIDGenerator.h>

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
    bool has_catalog_,
    CompressionMethod compression_method_,
    const String & format_name_)
    : table_location(table_location_)
    , has_catalog(has_catalog_)
    , compression_method(compression_method_)
    , format_name(boost::to_lower_copy(format_name_))
{
    if (!table_location.empty() && table_location.back() != '/')
        table_location += '/';
}

void FileNamesGenerator::setBaseMetadata(Int32 base_version, const String & metadata_path)
{
    if (!has_catalog)
    {
        const String filename = std::filesystem::path(metadata_path).filename();
        const auto stem = std::string_view(filename).substr(0, filename.find('.'));
        if (const auto dash = stem.find('-'); dash != std::string_view::npos)
        {
            String uuid(stem.substr(dash + 1));
            if (!Poco::UUID{}.tryParse(uuid))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid UUID in Iceberg metadata filename '{}'", filename);
            base_uuid_name = UUIDMetadataName{std::move(uuid), filename.starts_with('v')};
        }
        else
            base_uuid_name.reset();
    }
    next_version = static_cast<Int64>(base_version) + 1;
}

static String generateFileUUID()
{
    static Poco::UUIDGenerator generator;
    return generator.createRandom().toString();
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateDataFileName()
{
    const auto uuid_str = generateFileUUID();
    if (!data_location.empty())
        return Iceberg::IcebergPathFromMetadata(fmt::format("{}/data-{}.{}", data_location, uuid_str, format_name));
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}data/data-{}.{}", table_location, uuid_str, format_name));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateManifestEntryName()
{
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/{}.avro", table_location, generateFileUUID()));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateStatisticsFileName(Int64 snapshot_id)
{
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/{}-{}.stats", table_location, snapshot_id, generateFileUUID()));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateManifestListName(Int64 snapshot_id, Int32 format_version)
{
    return Iceberg::IcebergPathFromMetadata(
        fmt::format("{}metadata/snap-{}-{}-{}.avro", table_location, snapshot_id, format_version, generateFileUUID()));
}

GeneratedMetadataFileWithInfo FileNamesGenerator::generateMetadataPathWithInfo()
{
    if (next_version > std::numeric_limits<Int32>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Iceberg metadata version cannot be incremented");
    const auto version = static_cast<Int32>(next_version++);

    String stem;
    if (has_catalog)
        stem = fmt::format("{:05d}-{}", version, generateFileUUID());
    else if (base_uuid_name)
        stem = fmt::format("{}{:05d}-{}", base_uuid_name->has_v_prefix ? "v" : "", version, base_uuid_name->uuid);
    else
        stem = fmt::format("v{}", version);

    const auto codec = toIcebergMetadataCompressionExtension(compression_method);
    if (!codec.empty())
        stem.append(".").append(codec);

    return GeneratedMetadataFileWithInfo{
        .path = Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/{}.metadata.json", table_location, stem)),
        .version = version,
        .compression_method = compression_method};
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateVersionHint()
{
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}metadata/version-hint.text", table_location));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generatePositionDeleteFile()
{
    const auto uuid_str = generateFileUUID();
    if (!data_location.empty())
        return Iceberg::IcebergPathFromMetadata(fmt::format("{}/{}-deletes.{}", data_location, uuid_str, format_name));
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}data/{}-deletes.{}", table_location, uuid_str, format_name));
}

Iceberg::IcebergPathFromMetadata FileNamesGenerator::generateDeletionVectorFile()
{
    const auto uuid_str = generateFileUUID();
    if (!data_location.empty())
        return Iceberg::IcebergPathFromMetadata(fmt::format("{}/{}-deletes.puffin", data_location, uuid_str));
    return Iceberg::IcebergPathFromMetadata(fmt::format("{}data/{}-deletes.puffin", table_location, uuid_str));
}

}

#endif
