#include <Disks/DiskType.h>
#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>

#include <Common/Exception.h>

#include <Poco/String.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int UNKNOWN_ELEMENT_IN_CONFIG;
    extern const int LOGICAL_ERROR;
}

MetadataStorageType metadataTypeFromString(const String & type)
{
    auto check_type = Poco::toLower(type);
    if (check_type == "local")
        return MetadataStorageType::Local;
    if (check_type == "plain")
        return MetadataStorageType::Plain;
    if (check_type == "plain_rewritable")
        return MetadataStorageType::PlainRewritable;
    if (check_type == "web")
        return MetadataStorageType::StaticWeb;
    if (check_type == "web_index")
        return MetadataStorageType::WebIndex;
    if (check_type == "keeper")
        return MetadataStorageType::Keeper;
    if (check_type == "memory")
        return MetadataStorageType::Memory;

    throw Exception(ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG,
                    "MetadataStorageFactory: unknown metadata storage type: {}", type);
}

bool DataSourceDescription::operator==(const DataSourceDescription & other) const
{
    return std::tie(type, object_storage_type, description, is_encrypted, zookeeper_name) == std::tie(other.type, other.object_storage_type, other.description, other.is_encrypted, other.zookeeper_name);
}

bool DataSourceDescription::sameKind(const DataSourceDescription & other) const
{
    std::string_view our_description = description;
    if (our_description.ends_with('/') && our_description.length() > 1)
        our_description = our_description.substr(0, our_description.length() - 1);

    std::string_view other_description = other.description;
    if (other_description.ends_with('/') && other_description.length() > 1)
        other_description = other_description.substr(0, other_description.length() - 1);

    return std::tie(type, object_storage_type, our_description)
        == std::tie(other.type, other.object_storage_type, other_description);
}

String DataSourceDescription::name() const
{
    switch (type)
    {
        case DataSourceType::Local:
            return "local";
        case DataSourceType::RAM:
            return "memory";
        case DataSourceType::ObjectStorage:
        {
            switch (object_storage_type)
            {
                case ObjectStorageType::S3:
                    return "s3";
                case ObjectStorageType::GCS:
                    return "gcs";
                case ObjectStorageType::HDFS:
                    return "hdfs";
                case ObjectStorageType::SFTP:
                    return "sftp";
                case ObjectStorageType::Azure:
                    return "azure_blob_storage";
                case ObjectStorageType::Local:
                    return "local_blob_storage";
                case ObjectStorageType::Web:
                    return "web";
                case ObjectStorageType::None:
                    return "none";
                case ObjectStorageType::Max:
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected object storage type: Max");
            }
        }
    }
}

String DataSourceDescription::toString() const
{
    return fmt::format("{} (description = '{}', is_encrypted = {}, is_cached = {}, zookeeper_name = '{}')",
                       name(), description, is_encrypted, is_cached, zookeeper_name);
}

bool isPlainLocalDisk(const IDisk & disk)
{
    /// Only `DiskLocal` reports `DataSourceType::Local`; wrapper disks (`DiskEncrypted`, cached)
    /// propagate the delegate's description with `is_encrypted` / `is_cached` set, and any
    /// object storage (including remote) reports `DataSourceType::ObjectStorage`.
    const auto description = disk.getDataSourceDescription();
    return description.type == DataSourceType::Local && !description.is_encrypted && !description.is_cached;
}

bool isDiskObjectStorage(std::shared_ptr<const IDisk> disk)
{
    while (auto delegate_disk = disk->getDelegateDiskIfExists())
        disk = delegate_disk;

    return std::dynamic_pointer_cast<const DiskObjectStorage>(disk) != nullptr;

}

}
