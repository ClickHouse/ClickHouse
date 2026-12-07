#pragma once

#include "config.h"

#if USE_AVRO

#include <Databases/DataLake/ICatalog.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>

#include <memory>
#include <mutex>
#include <shared_mutex>

namespace DB::Iceberg
{

/// `add_files` registers files that can be older than the age cutoff of `remove_orphan_files`, which protects only new
/// files, so cleanup could delete a file between its scan and the registration commit. On one server, the two exclude
/// each other per table: a registration holds the lock shared from reading its files to its commit, and a cleanup holds
/// it exclusively from its scan to its last deletion. Commands on other servers or engines are not covered.
struct OrphanCleanupLock
{
    /// Declared first, so that the locks below are released before the mutex can be destroyed.
    std::shared_ptr<std::shared_timed_mutex> mutex;
    std::unique_lock<std::shared_timed_mutex> exclusive_lock;
    std::shared_lock<std::shared_timed_mutex> shared_lock;
};

/// Waits for at most `lock_acquire_timeout`.
OrphanCleanupLock acquireOrphanCleanupLock(const String & table_path, bool exclusive, const ContextPtr & context);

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
