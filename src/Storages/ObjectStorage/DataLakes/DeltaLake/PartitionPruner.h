#pragma once
#include "config.h"

#if USE_DELTA_KERNEL_RS
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/KeyDescription.h>

namespace DB
{
class ActionsDAG;
class NamesAndTypesList;
using Names = std::vector<std::string>;
}

namespace DeltaLake
{

class PartitionPruner
{
public:
    /// `require_ready_sets` makes `IN` conditions whose sets are not built yet unknown instead of building them.
    PartitionPruner(
        const DB::ActionsDAG & filter_dag,
        const DB::NamesAndTypesList & table_schema_,
        const DB::Names & partition_columns_,
        const DB::NameToNameMap & physical_names_map_,
        DB::ContextPtr context,
        bool require_ready_sets = false);

    [[nodiscard]] bool canBePruned(const DB::ObjectInfo & object_info) const;
    /// The same by the transform of a data file, which holds its partition values.
    [[nodiscard]] bool canBePruned(const DB::ActionsDAG & schema_transform) const;

    /// Whether the table is partitioned, so `canBePruned` can rule a file out by its partition values.
    /// Otherwise `canBePruned` is false for every file, and does not need the file's transform.
    [[nodiscard]] bool hasPartitionKeyCondition() const { return key_condition.has_value(); }

private:
    std::optional<DB::KeyCondition> key_condition;
    DB::KeyDescription partition_key;
    /// The same key over the schema's Nullable types, for a partition tuple that holds NULL.
    std::optional<DB::KeyCondition> nullable_key_condition;
    DB::KeyDescription nullable_partition_key;
    DB::Names physical_partition_columns;
};

}

#endif
