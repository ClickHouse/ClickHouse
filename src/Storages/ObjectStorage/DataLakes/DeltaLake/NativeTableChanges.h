#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Common/Logger.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ITableChanges.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/NativeTableSnapshot.h>

namespace DeltaLake
{

/// The change data feed which is read from the transaction log with the formats and the object storages
/// of ClickHouse, without delta-kernel-rs.
///
/// The changes of a commit are in its `cdc` files, which have the changed rows and their change types.
/// A commit without `cdc` files changes the table by adding and removing whole data files (`add` and `remove`
/// actions with `dataChange`), or by replacing the deletion vector of a data file: the rows which are only
/// in the new deletion vector are deleted, and the rows which are only in the old one are inserted.
class NativeTableChanges final : public ITableChanges
{
public:
    /// `start_snapshot_` and `end_snapshot_` are the snapshots of the first and the last versions of the range.
    /// Throws if the range has no change data feed: it is not enabled, or the schema of the table changes.
    NativeTableChanges(
        std::shared_ptr<const NativeTableSnapshot> start_snapshot_,
        std::shared_ptr<const NativeTableSnapshot> end_snapshot_,
        KernelHelperPtr helper_,
        DB::ObjectStoragePtr object_storage_,
        LoggerPtr log_);

    [[nodiscard]] DB::NamesAndTypesList getSchema() const override { return schema; }

    [[nodiscard]] DB::ObjectIterator iterate(
        const DB::ActionsDAG * filter_dag,
        const DB::NameToNameMap & physical_names_map,
        DB::IDataLakeMetadata::FileProgressCallback callback,
        DB::ContextPtr context) const override;

private:
    class Iterator;

    const std::shared_ptr<const NativeTableSnapshot> start_snapshot;
    const std::shared_ptr<const NativeTableSnapshot> end_snapshot;
    const KernelHelperPtr helper;
    const DB::ObjectStoragePtr object_storage;
    const LoggerPtr log;

    DB::NamesAndTypesList schema;
};

}

#endif
