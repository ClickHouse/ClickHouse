#pragma once

#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/IObjectIterator.h>

#include <memory>
#include <optional>

namespace DB
{
class ActionsDAG;
}

namespace DeltaLake
{

/// The first version of the changes, and the last one (the latest version of the table, if not specified).
using TableChangesVersionRange = std::pair<size_t, std::optional<size_t>>;

/// The change data feed of a Delta Lake table: the rows inserted, deleted and updated in a range of versions
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#add-cdc-file).
///
/// There are two implementations: `TableChanges` reads the transaction log with delta-kernel-rs,
/// and `NativeTableChanges` reads it with the formats and the object storages of ClickHouse.
class ITableChanges
{
public:
    virtual ~ITableChanges() = default;

    /// The table columns and the columns of the change data feed.
    [[nodiscard]] virtual DB::NamesAndTypesList getSchema() const = 0;

    /// Iterates over the data files of the change data feed. `physical_names_map` is the column mapping of the table,
    /// as in the snapshot of the last version of the range. `filter_dag` is used to skip data files by their statistics.
    [[nodiscard]] virtual DB::ObjectIterator iterate(
        const DB::ActionsDAG * filter_dag,
        const DB::NameToNameMap & physical_names_map,
        DB::IDataLakeMetadata::FileProgressCallback callback,
        DB::ContextPtr context) const = 0;
};

using ITableChangesPtr = std::shared_ptr<ITableChanges>;

}
