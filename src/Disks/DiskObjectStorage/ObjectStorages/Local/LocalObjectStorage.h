#pragma once


#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/SharedMutex.h>

#include <shared_mutex>

#include <filesystem>


namespace Poco
{
    class Logger;
}

namespace DB
{

struct LocalObjectStorageSettings
{
    LocalObjectStorageSettings(String disk_name_, String key_prefix_, bool read_only_)
        : disk_name(disk_name_), key_prefix(key_prefix_), read_only(read_only_)
    {
    }

    String disk_name;
    String key_prefix;
    bool read_only = false;
};

/// The path `path` names inside the key prefix `base_path`. A path that already resolves inside the
/// prefix is taken as it is, otherwise it is joined with the prefix, and anything that lands outside
/// the prefix is rejected. Callers that need the identity of a table path — not just the path to
/// read it from — must go through this function rather than reproduce the join, because the two
/// branches disagree for a path that is relative to the working directory and already inside the
/// prefix.
std::filesystem::path resolvePathRelativelyToBase(const String & path, const String & base_path);

/// Treat local disk as an object storage (for interface compatibility).
class LocalObjectStorage : public IObjectStorage
{
public:
    explicit LocalObjectStorage(LocalObjectStorageSettings settings_);

    std::string getName() const override { return "Local"; }

    std::string getDiskName() const override { return settings.disk_name; }

    ObjectStorageType getType() const override { return ObjectStorageType::Local; }

    std::string getCommonKeyPrefix() const override { return settings.key_prefix; }

    std::string getDescription() const override { return description; }

    bool isReadOnly() const override { return settings.read_only; }

    bool exists(const StoredObject & object) const override;

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    SmallObjectDataWithMetadata readSmallObjectAndGetObjectMetadata( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        size_t max_size_bytes,
        std::optional<size_t> read_hint = {}) const override;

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

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    bool existsOrHasAnyChild(const std::string & path) const override;

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void shutdown() override;

    void startup() override;

    String getObjectsNamespace() const override { return ""; }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return false; }

    /// With `object_storage_write_atomically` the data is written to a temporary file which is then renamed.
    /// Not on Windows, where `writeObject` refuses atomic and conditional writes.
#if defined(OS_WINDOWS)
    bool supportsAtomicWrite() const override { return false; }
#else
    bool supportsAtomicWrite() const override { return true; }
#endif

    ReadSettings patchSettings(const ReadSettings & read_settings) const override;

    ObjectStoragePtr cloneImpl() const override;

private:
    void removeObject(const StoredObject & object) const;
    void removeObjects(const StoredObjects &  objects) const;

    void throwIfReadonly() const;
    std::filesystem::path resolvePathRelativelyToKeyPrefix(const String & path) const;

    LocalObjectStorageSettings settings;
    LoggerPtr log;
    std::string description;

    /// Removing an object also removes its directory if it became empty, and a local filesystem has no atomic
    /// "create a file in a directory unless it is being removed": a concurrent writer that has just created the directory
    /// would fail to create its file, and even path resolution canonicalizes the path and fails if a component vanishes
    /// in the middle. So the removal is exclusive with the operations resolving a path, which are shared among themselves.
    mutable SharedMutex directories_mutex;
};

std::filesystem::path resolvePathRelativelyToBase(const String & path, const String & base_path);
}
