#pragma once

#include "config.h"

#if USE_SSH

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/ObjectStorage/SFTP/SFTPClient.h>


namespace DB
{

/** Files on an SFTP server as objects, for the `sftp` table function and the `SFTP` table engine.
  * Reading only: there is neither a disk nor a write path on top of it.
  *
  * The key of an object is the path of the file. It starts with `/`, and the keys that start with `/~/`
  * are relative to the directory where the server puts the user after login, normally the home directory:
  * `sftp://host/~/file` and `sftp://host/home/user/file` are the same file if `/home/user` is that directory.
  */
class SFTPObjectStorage : public IObjectStorage
{
public:
    /// `url_` is the address of the server without the credentials and the path, as it is shown to users.
    SFTPObjectStorage(
        SFTPConnectionParameters parameters, const SFTPClientSettings & settings, const String & url_, BackgroundSchedulePoolPtr schedule_pool);

    /// The timeouts and the limit of connections that a query asks for.
    static SFTPClientSettings getClientSettings(const ContextPtr & context);

    /// It is called for a table before every query that uses it, so the timeouts and the limit of connections
    /// are the ones of the query that reads the table, not of the session that has created or attached it.
    /// What the security of the connection depends on is not changed here, see `StorageSFTPConfiguration::createObjectStorage`.
    void applyNewSettings(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        ContextPtr context,
        const ApplyNewSettingsOptions & options) override;

    [[nodiscard]] std::string getName() const override { return "SFTPObjectStorage"; }

    [[nodiscard]] ObjectStorageType getType() const override { return ObjectStorageType::SFTP; }

    [[nodiscard]] std::string getCommonKeyPrefix() const override { return url; }

    [[nodiscard]] std::string getDescription() const override { return url; }

    [[nodiscard]] std::string getDataLocation() const override { return url; }

    [[nodiscard]] bool exists(const StoredObject & object) const override;

    [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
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

    /// The files of the directory `path` and of the directories below it.
    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    /// The same, one directory at a time.
    [[nodiscard]] ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t max_keys,
        bool with_tags,
        const std::optional<std::string> & start_after) const override;

    [[nodiscard]] bool supportsIterationWithDirectoryFilter() const override { return true; }

    [[nodiscard]] ObjectStorageIteratorPtr iterateWithDirectoryFilter(
        const std::string & path_prefix,
        std::function<bool(const std::string & directory)> should_descend) const override;

    [[nodiscard]] String getObjectsNamespace() const override { return ""; }

    [[nodiscard]] ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    [[nodiscard]] bool isRemote() const override { return true; }

    [[nodiscard]] bool isReadOnly() const override { return true; }

    void checkRemoteHostFilter(const RemoteHostFilter & filter) const override;

    void startup() override { }

    void shutdown() override { }

    /// SFTP has nothing like an ETag, so the identifier of a version of a file is made of its modification time
    /// and its size. The time has the precision of a second, and a file can be rewritten within a second
    /// to the same size, so this identifier is not strong (`ObjectMetadata::etag_is_strong`):
    /// it is shown in the `_etag` virtual column, but it is never a key of a cache of the content.
    /// A server may tell neither the size nor the modification time: then they are marked as unknown in the metadata,
    /// so that a file is not taken for an empty one, and what the caches have about it is not taken for valid.
    static ObjectMetadata makeObjectMetadata(const SFTPFileAttributes & attributes);

    /// The path that is sent to the server for the key of an object.
    static String getServerPath(const String & key);

private:
    [[noreturn]] void throwReadOnly() const;

    const SFTPClientPtr client;
    const String url;
};

}

#endif
