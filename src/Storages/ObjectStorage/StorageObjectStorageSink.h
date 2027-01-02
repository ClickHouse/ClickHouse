#pragma once
#include <Storages/PartitionedSink.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IOutputFormat;
using OutputFormatPtr = std::shared_ptr<IOutputFormat>;

class StorageObjectStorageSink final : public SinkToStorage
{
public:
    StorageObjectStorageSink(
        const std::string & path_,
        ObjectStoragePtr object_storage,
        const std::optional<FormatSettings> & format_settings_,
        SharedHeader sample_block_,
        ContextPtr context,
        const String & format,
        const String & compression_method,
        FormatFilterInfoPtr format_filter_info = nullptr,
        bool fail_if_exists = false);

    ~StorageObjectStorageSink() override;

    String getName() const override { return "StorageObjectStorageSink"; }

    void consume(Chunk & chunk) override;

    void onFinish() override;

    const String & getPath() const { return path; }

    size_t getFileSize() const;

private:
    const String path;
    SharedHeader sample_block;
    std::unique_ptr<WriteBuffer> write_buf;
    OutputFormatPtr writer;
    std::optional<size_t> result_file_size;

    void finalizeBuffers();
    void releaseBuffers();
    void cancelBuffers();
};

SinkPtr createSplitObjectSink(
    size_t limit, const ObjectStoragePtr & storage, const StorageObjectStorageConfigurationPtr & configuration,
    const StorageObjectStorageQuerySettings & settings, const std::optional<FormatSettings> & format_settings,
    const SharedHeader & header, const ContextPtr & context, const PartitionedWriteAccessCheck & write_access_check);

class PartitionedStorageObjectStorageSink final : public PartitionedSink
{
public:
    PartitionedStorageObjectStorageSink(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration_,
        std::optional<FormatSettings> format_settings_,
        SharedHeader sample_block_,
        ContextPtr context_,
        PartitionedWriteAccessCheck write_access_check_);

    SinkPtr createSinkForPartition(const String & partition_id) override;

    /// Returns the object path of the last object written by `createSinkForPartition`.
    /// This is the final resolved path (after any rewrite by `checkAndGetNewFileOnInsertIfNeeded`),
    /// not the partition id passed to `createSinkForPartition`.
    const String & getLastWrittenObjectPath() const { return last_written_object_path; }

private:
    ObjectStoragePtr object_storage;
    StorageObjectStorageConfigurationPtr configuration;

    const StorageObjectStorageQuerySettings query_settings;
    const std::optional<FormatSettings> format_settings;
    SharedHeader sample_block;
    const ContextPtr context;
    const PartitionedWriteAccessCheck write_access_check;
    String last_written_object_path;
};

}
