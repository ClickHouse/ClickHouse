#pragma once

#include "config.h"

#if USE_SSH

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/SFTP/SFTPSession.h>
#include <Common/Logger.h>

namespace DB
{

/// Read-only access to the files on an SFTP server, used by the `SFTP` table engine and the `sftp` table function.
/// The keys are absolute paths on the server.
class SFTPObjectStorage : public IObjectStorage
{
public:
    explicit SFTPObjectStorage(const SFTPConnectionParameters & parameters);

    [[nodiscard]] std::string getName() const override { return "SFTP"; }

    [[nodiscard]] ObjectStorageType getType() const override { return ObjectStorageType::SFTP; }

    [[nodiscard]] std::string getCommonKeyPrefix() const override { return url; }

    [[nodiscard]] std::string getDescription() const override { return url; }

    [[nodiscard]] bool exists(const StoredObject & object) const override;

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) override;

    void removeObjectIfExists(const StoredObject & object) override;

    void removeObjectsIfExist( /// NOLINT
        const StoredObjects & objects,
        StoredObjects * successful_objects = nullptr) override;

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    [[nodiscard]] ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;

    [[nodiscard]] std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;

    /// Lists the files in the directory `path` and its subdirectories.
    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    [[nodiscard]] String getObjectsNamespace() const override { return ""; }

    [[nodiscard]] ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    [[nodiscard]] bool isRemote() const override { return true; }

    [[nodiscard]] bool isReadOnly() const override { return true; }

    void checkRemoteHostFilter(const RemoteHostFilter & filter) const override;

    void startup() override { }

    void shutdown() override { }

    /// A successful `tryGetObjectMetadata` does not prove that the file can be read, because `stat` needs only the permission
    /// to traverse the directories, so this opens the file. It is done before a cache answers without reading the file,
    /// see `authorizeObjectRead`. Returns false if the file does not exist, and throws then if `must_exist`.
    [[nodiscard]] bool checkReadAccess(const std::string & path, bool must_exist) const;

    /// The modification time has a precision of one second, so the etag made of it and of the size is not strong.
    static ObjectMetadata makeObjectMetadata(const SFTPFileInfo & info);

private:
    [[noreturn]] void throwReadOnly(const String & operation) const;

    void listDirectory(SFTPSession & session, const String & path, RelativePathsWithMetadata & children, size_t max_keys) const;

    /// The key of an object is its absolute path, but the URL can be prepended to it, as for `HDFS`.
    [[nodiscard]] String getPath(const String & key) const;

    SFTPSessionPoolPtr session_pool;
    /// `sftp://user@host:port`, without the password.
    String url;
    LoggerPtr log;
};

}

#endif
