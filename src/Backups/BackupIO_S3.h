#pragma once

#include "config.h"

#if USE_AWS_S3
#include <Backups/BackupIO_Default.h>
#include <Disks/DiskType.h>
#include <Disks/IDisk.h>
#include <IO/S3Common.h>
#include <IO/S3Settings.h>
#include <Interpreters/Context_fwd.h>
#include <Common/BlobStorageLogWriter.h>
#include <IO/S3/S3Capabilities.h>

#include <functional>
#include <map>
#include <mutex>
#include <optional>


namespace DB
{

class S3BackupDiskClientFactory
{
public:
    struct Entry
    {
        std::shared_ptr<S3::Client> backup_client;
        std::weak_ptr<const S3::Client> disk_reported_client;
    };
    using CreateFn = std::function<Entry(DiskPtr)>;
    explicit S3BackupDiskClientFactory(const CreateFn & create_fn_);
    std::shared_ptr<S3::Client> getOrCreate(DiskPtr disk);

private:
    const CreateFn create_fn;

    mutable std::mutex clients_mutex;
    /// Disk name to client entry;
    std::unordered_map<std::string, Entry> clients TSA_GUARDED_BY(clients_mutex);
};

/// What the server-side copies between a backup and a disk on the native Google Cloud Storage client need beside the S3
/// settings of the backup: the retry settings of the backup, which the requests of the disk client get instead of its own,
/// and the default storage classes of the destination buckets, looked up once per backup instead of once per file.
struct GCSNativeCopyState
{
    explicit GCSNativeCopyState(const ContextPtr & context);

    UInt64 retry_attempts = 0;
    UInt64 retry_initial_backoff_ms = 0;
    UInt64 retry_max_backoff_ms = 0;

    std::mutex mutex;
    /// The name of the disk whose credentials looked it up, and the bucket, to the storage class, or null if it cannot be told.
    std::map<std::pair<String, String>, std::optional<String>> default_storage_classes TSA_GUARDED_BY(mutex);
};

/// Represents a backup stored to AWS S3.
class BackupReaderS3 : public BackupReaderDefault
{
public:
    BackupReaderS3(
        const S3::URI & s3_uri_,
        const String & access_key_id_,
        std::string_view secret_access_key_,
        const String & role_arn,
        const String & role_session_name,
        const String & external_id,
        const std::optional<S3::S3AuthSettings> & named_collection_auth,
        bool allow_s3_native_copy,
        const ReadSettings & read_settings_,
        const WriteSettings & write_settings_,
        const ContextPtr & context_,
        bool is_internal_backup);
    ~BackupReaderS3() override;

    bool fileExists(const String & file_name) override;
    UInt64 getFileSize(const String & file_name) override;
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & file_name) override;
    [[nodiscard]] bool isRemote() const override { return true; }

    void copyFileToDisk(const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
                        DiskPtr destination_disk, const String & destination_path, WriteMode write_mode) override;

    /// Overridden to use the native ranged server-side copy (copyS3FileRange) instead of buffers.
    void copyFileRangeToDisk(const String & path_in_backup, size_t offset, size_t size, size_t file_size,
                             bool encrypted_in_backup, DiskPtr destination_disk, const String & destination_path,
                             WriteMode write_mode) override;

    [[nodiscard]] std::map<String, String> getSerializedSettings() const override;

private:
    void copyToDiskImpl(const String & path_in_backup, size_t offset, size_t size, size_t file_size, bool is_range,
                        bool encrypted_in_backup, DiskPtr destination_disk, const String & destination_path,
                        WriteMode write_mode);

    /// Restores a whole file to a disk on the native Google Cloud Storage client with a server-side copy.
    /// Returns false, having written nothing, if that is not possible.
    bool tryCopyFileToGCSDisk(const String & path_in_backup, size_t file_size, bool encrypted_in_backup,
                              DiskPtr destination_disk, const String & destination_path, WriteMode write_mode);

    const S3::URI s3_uri;
    const DataSourceDescription data_source_description;
    S3Settings s3_settings;
    std::shared_ptr<S3::Client> client;
    S3BackupDiskClientFactory disk_client_factory;
    GCSNativeCopyState gcs_native_copy_state;
};


class BackupWriterS3 : public BackupWriterDefault
{
public:
    BackupWriterS3(
        const S3::URI & s3_uri_,
        const String & access_key_id_,
        std::string_view secret_access_key_,
        const String & role_arn,
        const String & role_session_name,
        const String & external_id,
        const std::optional<S3::S3AuthSettings> & named_collection_auth,
        bool allow_s3_native_copy,
        const String & storage_class_name,
        const ReadSettings & read_settings_,
        const WriteSettings & write_settings_,
        const ContextPtr & context_,
        bool is_internal_backup);
    ~BackupWriterS3() override;

    bool fileExists(const String & file_name) override;
    UInt64 getFileSize(const String & file_name) override;
    std::unique_ptr<WriteBuffer> writeFile(const String & file_name) override;
    std::unique_ptr<WriteBuffer> writeFileIfNotExists(const String & file_name) override;
    /// `writeFileIfNotExists` writes with `If-None-Match: *`, so it cannot replace an existing object.
    bool supportsAtomicCreateIfNotExists() const override { return true; }

    void copyDataToFile(const String & path_in_backup, const CreateReadBufferFunction & create_read_buffer, UInt64 start_pos, UInt64 length) override;
    bool copyFileFromDiskNatively(
        const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
        override;
    void copyFileFromDiskWithFallback(
        const String & path_in_backup, DiskPtr src_disk, const String & src_path, bool copy_encrypted, UInt64 start_pos, UInt64 length)
        override;

    bool copyFileFromBlobPath(
        const String & path_in_backup,
        DiskPtr src_disk,
        const String & src_blob_key,
        const String & src_blob_namespace,
        bool copy_encrypted,
        UInt64 start_pos,
        UInt64 length,
        UInt64 src_object_size,
        const CreateReadBufferFunction & create_fallback_read_buffer) override;

    void copyFile(const String & destination, const String & source, size_t size) override;

    void removeFile(const String & file_name) override;
    void removeFiles(const Strings & file_names) override;

    std::map<String, String> getSerializedSettings() const override;

private:
    std::unique_ptr<ReadBuffer> readFile(const String & file_name, size_t expected_file_size) override;
    std::unique_ptr<WriteBuffer> writeFileImpl(const String & file_name, const WriteSettings & file_write_settings);

    /// Backs up a whole object of a disk on the native Google Cloud Storage client with a server-side copy.
    /// Returns false if that is not possible.
    bool tryCopyObjectFromGCSDisk(const String & path_in_backup, DiskPtr src_disk, const String & src_bucket, const String & src_key,
                                  bool copy_encrypted, UInt64 size);

    const S3::URI s3_uri;
    const DataSourceDescription data_source_description;
    S3Settings s3_settings;
    std::shared_ptr<S3::Client> client;
    S3Capabilities s3_capabilities;
    S3BackupDiskClientFactory disk_client_factory;
    GCSNativeCopyState gcs_native_copy_state;
    BlobStorageLogWriterPtr blob_storage_log;
};

}

#endif
