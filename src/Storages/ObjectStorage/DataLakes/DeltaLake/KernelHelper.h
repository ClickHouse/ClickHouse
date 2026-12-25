#pragma once
#include "config.h"

#if USE_DELTA_KERNEL_RS
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelObjectStorage.h>
#include <base/defines.h>

#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

struct ExclusiveEngineBuilder;
struct SharedExternEngine;

#if USE_AZURE_BLOB_STORAGE
namespace DB::AzureBlobStorage
{
struct ConnectionParams;
}
#endif

namespace DeltaLake
{

using KernelEnginePtr = std::shared_ptr<::SharedExternEngine>;

/**
 * A helper class to manage different storage types,
 * their data location, authentication, connection.
 */
class IKernelHelper
{
public:
    virtual ~IKernelHelper() = default;

    /// Returns path to table metadata in object storage with object store location.
    /// Example: "s3://bucket/path/to/table/data".
    [[nodiscard]] virtual const std::string & getTableLocation() const = 0;

    /// The location to register in a data lake catalog, in the form its reader resolves back to this table.
    [[nodiscard]] virtual std::string getCatalogLocation() const { return getTableLocation(); }

    /// Returns only data path.
    /// Example: "path/to/table/data"
    /// (while full location would be "s3://bucket/path/to/table/data")
    [[nodiscard]] virtual const std::string & getDataPath() const = 0;

    /// Object storage path of a data file from its `add.path`: a path relative to the table root,
    /// or an absolute URI, which a shallow clone uses for the files of its source table.
    [[nodiscard]] virtual std::string resolveDataFilePath(const std::string & path, const DB::ContextPtr & context) const;

    /// Create "EngineBuilder" which allows to work with
    /// delta-kernel-rs ffi api and performs all interactions
    /// with object storage layer.
    [[nodiscard]] virtual ::ExclusiveEngineBuilder * createBuilder() const = 0;

    /// One engine (one connection pool) shared by all users of this helper; rebuilt when `getCredentialsFingerprint` changes.
    [[nodiscard]] KernelEnginePtr getEngine() const;

    /// The engine for reads: `getEngine`, or a new engine if the table is read through `readThroughObjectStorage`.
    [[nodiscard]] KernelEnginePtr getReadEngine(ObjectMetadataCachePtr metadata_cache = {}) const;

    void readThroughObjectStorage(DB::ObjectStoragePtr object_storage) { read_object_storage = std::move(object_storage); }

    [[nodiscard]] bool readsThroughObjectStorage() const { return read_object_storage != nullptr; }

    /// Make the table location ready for a brand-new table; the local helper creates the root directory, object stores (S3/Azure) default to a no-op.
    virtual void prepareForTableCreation() const {}

    /// Hash of current credentials; override for providers with rotating sessions.
    [[nodiscard]] virtual DB::UInt128 getCredentialsFingerprint() const { return {}; }

    /// Invokes the underlying ObjectStorage's catalog-vended credentials refresh callback
    /// (Glue / Unity / REST). Returns true if a refresh happened. Used by the kernel's
    /// `ExpiredToken` recovery path — the kernel's Rust object_store can't refresh on its
    /// own, and vended creds are static in the C++ client until this callback fires.
    virtual bool refreshCredentials() { return false; }

protected:
    [[nodiscard]] virtual std::string getTableDirectoryKey() const { return getDataPath(); }

    /// Throws if the headers that the engine sends with its requests are forbidden.
    virtual void checkRequestHeaders() const {}

private:
    DB::ObjectStoragePtr read_object_storage;

    mutable std::mutex engine_mutex;
    mutable KernelEnginePtr engine TSA_GUARDED_BY(engine_mutex);
    mutable DB::UInt128 engine_credentials_fingerprint TSA_GUARDED_BY(engine_mutex) {};
};

using KernelHelperPtr = std::shared_ptr<IKernelHelper>;

/// Builds a kernel engine from `builder`, which it consumes. Every engine built here runs on one task executor
/// shared by the whole process, so the number of kernel threads does not grow with the number of tables.
[[nodiscard]] ::SharedExternEngine * buildEngine(::ExclusiveEngineBuilder * builder);

/// Releases the process's reference to the shared task executor. Call it after the tables are shut down:
/// engines that are still alive keep the executor running, and the last of them to be freed stops it.
void shutdownKernelTaskExecutor();

#if USE_AZURE_BLOB_STORAGE
/// Computes the ordered list of delta-kernel-rs object_store builder options
/// (the name/value pairs later passed to `::set_builder_option`) for the given
/// Azure connection params. Extracted from `AzureKernelHelper::createBuilder` so that
/// the option-selection logic - in particular, that `azure_storage_account_name` is
/// always emitted, including on the vended-credentials / SAS path used by Unity catalog -
/// is unit-testable without the delta-kernel FFI.
std::vector<std::pair<std::string, std::string>> getAzureBuilderOptions(
    const DB::AzureBlobStorage::ConnectionParams & connection_params);
#endif

}

namespace DB
{

/// Create an instance of IKernelHelper from passed ConfigurationPtr.
/// Depending on the type of the passed StorageObjectStorage::IConfiguration object,
/// it would create S3KernelHelper, AzureKernelHelper, etc.
DeltaLake::KernelHelperPtr getKernelHelper(
    const StorageObjectStorageConfigurationPtr & configuration,
    const ObjectStoragePtr & object_storage);

}

#endif
