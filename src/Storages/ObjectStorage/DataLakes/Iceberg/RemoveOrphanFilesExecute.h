#pragma once

#include "config.h"

#if USE_AVRO

#include <Databases/DataLake/ICatalog.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>

#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <IO/WriteSettings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>

#include <boost/noncopyable.hpp>

#include <memory>
#include <mutex>
#include <shared_mutex>

namespace DB::Iceberg
{

/// `add_files` registers files that can be older than the age cutoff of `remove_orphan_files`, which protects only new
/// files, so cleanup could delete a file between its scan and the registration commit. On one server, the two exclude
/// each other per table: a registration holds the lock shared from reading its files to its commit, and a cleanup holds
/// it exclusively from its scan to its last deletion. Commands on other servers or engines are covered by
/// `OrphanCleanupLease`.
struct OrphanCleanupLock
{
    /// Declared first, so that the locks below are released before the mutex can be destroyed.
    std::shared_ptr<std::shared_timed_mutex> mutex;
    std::unique_lock<std::shared_timed_mutex> exclusive_lock;
    std::shared_lock<std::shared_timed_mutex> shared_lock;
};

/// Waits for at most `lock_acquire_timeout`.
OrphanCleanupLock acquireOrphanCleanupLock(const String & table_path, bool exclusive, const ContextPtr & context);

/// A marker object in the table location, which makes `add_files` and `remove_orphan_files` exclude each other across
/// servers and engines that share the table. The constructor writes its own marker first, and only then looks for the
/// fresh markers of the other kind: of two concurrent commands, the one that writes second sees the other and fails, so
/// the two never both proceed. It relies on the storage listing an object right after it is written, and fails if it does
/// not list its own marker. A marker older than an hour, left by a crashed command, is ignored; the age is measured by the
/// clock of the storage, not of the server. A command calls `renew` between the steps that the lease protects: it rewrites
/// the marker so that a command of any length keeps the lease, and fails if the marker could have been ignored since the
/// last write, because the other kind could have started then. The marker is removed by the destructor, unless the
/// command could not tell whether its last protected step completed: then `keepMarker` leaves it to expire by itself.
class OrphanCleanupLease : private boost::noncopyable
{
public:
    enum class Kind : uint8_t
    {
        ADD_FILES,
        CLEANUP,
    };

    /// Throws `ABORTED` and leaves no marker if a fresh marker of the other kind exists.
    OrphanCleanupLease(ObjectStoragePtr object_storage_, const String & table_path, Kind kind, const ContextPtr & context);
    ~OrphanCleanupLease();

    /// Throws `ABORTED` if the marker may already be ignored by a command of the other kind, and rewrites it if it is not new.
    void renew();

    /// Leaves the marker in place when the lease is destroyed. For a command whose protected step may still complete
    /// after it failed: a commit of `add_files` or a deletion of `remove_orphan_files` whose request was not confirmed
    /// can land after the command has returned, so the other kind must stay excluded until the marker expires.
    void keepMarker() { keep_marker = true; }

private:
    void writeMarker();

    ObjectStoragePtr object_storage;
    WriteSettings write_settings;
    String marker_path;
    LoggerPtr log;
    bool keep_marker = false;
    /// Restarted before each write of the marker, so it never shows less than the age of the marker.
    Stopwatch watch;
};

Pipe executeRemoveOrphanFiles(
    const ASTPtr & args,
    ContextPtr context,
    ObjectStoragePtr object_storage,
    const DataLakeStorageSettings & data_lake_settings,
    const PersistentTableComponents & persistent_components,
    std::shared_ptr<DataLake::ICatalog> catalog,
    const String & table_name);

}

#endif
