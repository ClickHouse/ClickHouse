#pragma once

#include <Interpreters/Context_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Formats/ReadSchemaUtils.h>
#include <Storages/ObjectStorage/IObjectIterator.h>

namespace DB
{

class StorageObjectStorageConfiguration;
using StorageObjectStorageConfigurationPtr = std::shared_ptr<StorageObjectStorageConfiguration>;

class ReadBufferIterator : public IReadBufferIterator, WithContext
{
public:
    ReadBufferIterator(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        const ObjectIterator & file_iterator_,
        const std::optional<FormatSettings> & format_settings_,
        SchemaCache & schema_cache_,
        ObjectInfos & read_keys_,
        const ContextPtr & context_);

    Data next() override;

    bool tryReadRemainingSchemas(const ReadFileSchema & read_schema, const ConsumeFileSchema & consume) override;

    void setNumRowsToLastFile(size_t num_rows) override;

    void setSchemaToLastFile(const ColumnsDescription & columns) override;

    [[nodiscard]] String getLastFilePath() const override;

    void setFormatName(const String & format_name) override;

    [[nodiscard]] bool supportsLastReadBufferRecreation() const override { return true; }

    std::unique_ptr<ReadBuffer> recreateLastReadBuffer() override;

private:
    std::unique_ptr<ReadBuffer> openReadBuffer(ObjectInfo & object, bool skip_empty_files) const;

    [[nodiscard]] SchemaCache::Key getKeyForSchemaCache(const ObjectInfo & object_info, const String & format_name) const;
    [[nodiscard]] SchemaCache::Keys getKeysForSchemaCache() const;
    std::optional<ColumnsDescription> tryGetColumnsFromCache(
        const ObjectInfos::iterator & begin, const ObjectInfos::iterator & end);

    ObjectStoragePtr object_storage;
    const StorageObjectStorageConfigurationPtr configuration;
    const ObjectIterator file_iterator;
    const std::optional<FormatSettings> & format_settings;
    const StorageObjectStorageQuerySettings query_settings;
    SchemaCache & schema_cache;
    ObjectInfos & read_keys;
    std::optional<String> format;

    size_t prev_read_keys_size;
    ObjectInfoPtr current_object_info;
    bool first = true;
};
}
