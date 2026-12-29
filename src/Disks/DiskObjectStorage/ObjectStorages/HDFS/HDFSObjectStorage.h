#pragma once
#include "config.h"


#if USE_HDFS

#include <Disks/IDisk.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>
#include <Common/Logger.h>
#include <memory>
#include <optional>
#include <Poco/Util/AbstractConfiguration.h>

namespace DB
{

struct HDFSObjectStorageSettings
{
    HDFSObjectStorageSettings(int min_bytes_for_seek_, int replication_)
        : min_bytes_for_seek(min_bytes_for_seek_)
        , replication(replication_)
    {}

    size_t min_bytes_for_seek;
    int replication;
    bool read_only = false;
};


class HDFSObjectStorage : public IObjectStorage
{
public:

    using SettingsPtr = std::unique_ptr<HDFSObjectStorageSettings>;

    HDFSObjectStorage(
        const String & hdfs_root_path_,
        SettingsPtr settings_,
        const Poco::Util::AbstractConfiguration & config_,
        bool lazy_initialize,
        const String & disk_name_ = {},
        HDFSDatanodeCheck datanode_check_ = HDFSDatanodeCheck::Always)
        : config(config_)
        , settings(std::move(settings_))
        , disk_name(disk_name_)
        , datanode_check(datanode_check_)
        , log(getLogger("HDFSObjectStorage(" + hdfs_root_path_ + ")"))
    {
        const size_t begin_of_path = hdfs_root_path_.find('/', hdfs_root_path_.find("//") + 2);
        url = hdfs_root_path_;
        url_without_path = url.substr(0, begin_of_path);
        if (begin_of_path < url.size())
            data_directory = url.substr(begin_of_path);
        else
            data_directory = "/";

        /// A disk reads its configuration now, while it is available, but does not run `kinit` or connect before the first use,
        /// so a server with an HDFS disk starts while the namenode or the KDC is down.
        if (!lazy_initialize)
            client_parameters = loadHDFSClientParameters(url, config, datanode_check);
    }

    std::string getName() const override { return "HDFS"; }

    std::string getDiskName() const override { return disk_name; }

    std::string getCommonKeyPrefix() const override { return url; }

    std::string getDescription() const override { return url; }

    std::string getDataLocation() const override { return url; }

    ObjectStorageType getType() const override { return ObjectStorageType::HDFS; }

    bool exists(const StoredObject & object) const override;

    /// Check read permission at the NameNode without downloading file contents.
    void checkReadAccess(const std::string & path) const;

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    /// Open the file for write and return WriteBufferFromFileBase object.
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

    ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;

    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;

    /// Build the `ObjectMetadata` for an HDFS file from its modification time (in seconds)
    /// and its size. The synthesised etag is
    /// always marked non-strong (`ObjectMetadata::etag_is_strong = false`), so it powers
    /// the `_etag` virtual column. Filesystem caching additionally requires immutable files.
    /// Exposed (and `static`) so this contract can be unit-tested without a live NameNode.
    static ObjectMetadata makeObjectMetadata(Int64 last_modified, Int64 size);

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    String getObjectsNamespace() const override { return ""; }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return true; }

    void checkRemoteHostFilter(const RemoteHostFilter & filter) const override;

    bool isReadOnly() const override { return settings->read_only; }

    void startup() override { }

    void shutdown() override { }

private:
    /// The client is created on the first use.
    HDFS::ClientPtr getClient() const;
    [[nodiscard]] std::string extractObjectKeyFromURL(const StoredObject & object) const;

    static std::string makeETag(Int64 last_modified, Int64 size);

    /// Remove file. Throws exception if file doesn't exists or it's a directory.
    void removeObject(const StoredObject & object);

    void removeObjects(const StoredObjects & objects);

    void throwIfReadonly() const;

    const Poco::Util::AbstractConfiguration & config;

    /// Read in the constructor without `lazy_initialize`, otherwise the client reads `config` at the first use.
    std::optional<HDFSClientParameters> client_parameters;

    mutable std::mutex client_mutex;
    mutable HDFS::ClientPtr client;

    SettingsPtr settings;
    std::string disk_name;
    /// How the client checks the addresses of the datanodes with `remote_url_allow_hosts`: a disk says it, a table has the default.
    const HDFSDatanodeCheck datanode_check;
    std::string url;
    std::string url_without_path;
    std::string data_directory;

    LoggerPtr log;
};

}

#endif
