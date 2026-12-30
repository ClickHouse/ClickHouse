#include <atomic>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <memory>
#include <optional>
#include <string_view>
#include <Interpreters/MergeTreeTransaction.h>
#include <Storages/System/StorageSystemParts.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapStore.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>

#include <Access/ContextAccess.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Interpreters/ProcessList.h>
#include <Storages/MergeTree/MergeTreeIndices.h>


namespace
{

/// The `unique_key_bitmap_versions` column: the delete-bitmap files on `part`, in the store's order.
DB::Array getUniqueKeyBitmapVersions(DB::DeleteBitmapStore & store, const DB::MergeTreePartInfo & part)
{
    DB::Array versions;
    const auto files = store.listBitmaps(part);
    versions.reserve(files.size());
    for (const auto & file : files)
        versions.push_back(file.toString());
    return versions;
}

std::string_view getRemovalStateDescription(DB::DataPartRemovalState state)
{
    switch (state)
    {
    case DB::DataPartRemovalState::NOT_ATTEMPTED:
        return "Cleanup thread hasn't seen this part yet";
    case DB::DataPartRemovalState::VISIBLE_TO_TRANSACTIONS:
        return "Part maybe visible for transactions";
    case DB::DataPartRemovalState::NON_UNIQUE_OWNERSHIP:
        return "Part ownership is not unique";
    case DB::DataPartRemovalState::NOT_REACHED_REMOVAL_TIME:
        return "Part hasn't reached removal time yet";
    case DB::DataPartRemovalState::HAS_SKIPPED_MUTATION_PARENT:
        return "Waiting mutation parent to be removed";
    case DB::DataPartRemovalState::EMPTY_PART_COVERS_OTHER_PARTS:
        return "Waiting for covered parts to be removed first";
    case DB::DataPartRemovalState::PINNED_BY_DELETE_BITMAP:
        return "Holds the delete bitmap of another part that is still visible to readers";
    case DB::DataPartRemovalState::REMOVE:
        return "Part was selected to be removed";
    case DB::DataPartRemovalState::REMOVE_ROLLED_BACK:
        return "Part was selected to be removed but then it had been rolled back. The remove will be retried";
    case DB::DataPartRemovalState::REMOVE_RETRY:
        return "Retry to remove part";
    }
}

}

namespace DB
{

StorageSystemParts::StorageSystemParts(const StorageID & table_id_)
    : StorageSystemPartsBase(table_id_,
    ColumnsDescription{
        {"partition",                                   make_intrusive<DataTypeString>(),    "Partition identifier (string representation derived from the table partition key expression)."},
        {"name",                                        make_intrusive<DataTypeString>(),    R"(
Name of the data part. The part naming structure can be used to determine many aspects of the data, ingest, and merge patterns. The part naming format is the following:

```text
<partition_id>_<minimum_block_number>_<maximum_block_number>_<level>_<data_version>
```

* Definitions:
  - `partition_id` - identifies the partition key
  - `minimum_block_number` - identifies the minimum block number in the part. ClickHouse always merges continuous blocks
  - `maximum_block_number` - identifies the maximum block number in the part
  - `level` - incremented by one with each additional merge on the part. A level of 0 indicates this is a new part that has not been merged. It is important to remember that all parts in ClickHouse are always immutable
  - `data_version` - optional value, incremented when a part is mutated (again, mutated data is always only written to a new part, since parts are immutable)
)"},
        {"uuid",                                        make_intrusive<DataTypeUUID>(),      "The UUID of data part."},
        {"part_type",                                   make_intrusive<DataTypeString>(),    "The data part storing format. Possible values: `Wide` — each column is stored in a separate file, `Compact` — all columns are stored in one file. Data storing format is controlled by the `min_bytes_for_wide_part` and `min_rows_for_wide_part` settings of the MergeTree table."},
        {"part_storage_type",                           make_intrusive<DataTypeString>(),    "The type of `DataPartStorage`. Possible values: `Packed` - most part files are stored in a single archive (projections and a few service files such as `txn_version.txt` are written separately), `Full` - each file is stored separately."},
        {"active",                                      make_intrusive<DataTypeUInt8>(),     "Flag that indicates whether the data part is active. If a data part is active, it's used in a table. Otherwise, it's about to be deleted. Inactive data parts appear after merging and mutating operations."},
        {"marks",                                       make_intrusive<DataTypeUInt64>(),    "The number of marks. To get the approximate number of rows in a data part, multiply marks by the index granularity (usually 8192) (this hint does not work for adaptive granularity)."},
        {"rows",                                        make_intrusive<DataTypeUInt64>(),    "The number of rows."},
        {"files",                                       make_intrusive<DataTypeUInt64>(),    "The number of files in the data part."},
        {"bytes_on_disk",                               make_intrusive<DataTypeUInt64>(),    "Total size of all the data part files in bytes."},
        {"data_compressed_bytes",                       make_intrusive<DataTypeUInt64>(),    "Total size of compressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"data_uncompressed_bytes",                     make_intrusive<DataTypeUInt64>(),    "Total size of uncompressed data in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"primary_key_size",                            make_intrusive<DataTypeUInt64>(),    "The amount of memory (in bytes) used by primary key values in the primary.idx/cidx file on disk."},
        {"marks_bytes",                                 make_intrusive<DataTypeUInt64>(),    "The size of the file with marks."},
        {"secondary_indices_compressed_bytes",          make_intrusive<DataTypeUInt64>(),    "Total size of compressed data for secondary indices in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"secondary_indices_uncompressed_bytes",        make_intrusive<DataTypeUInt64>(),    "Total size of uncompressed data for secondary indices in the data part. All the auxiliary files (for example, files with marks) are not included."},
        {"secondary_indices_marks_bytes",               make_intrusive<DataTypeUInt64>(),    "The size of the file with marks for secondary indices."},
        {"secondary_indices_materialized",              make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The names of the secondary (data skipping) indices that are materialized in this data part. A secondary index declared on the table is only listed here for parts in which it has actually been written; an index added with `ALTER TABLE ... ADD INDEX` but not yet materialized into existing parts (see `ALTER TABLE ... MATERIALIZE INDEX`) is absent for those parts. The check follows the table's `escape_index_filenames` setting, matching what the read path can actually use: an index written into an older part under the other filename policy (possible only for tables whose setting was changed by older versions) is reported as absent until it is rewritten with `ALTER TABLE ... MATERIALIZE INDEX`. An index whose name contains `/` on a table with `escape_index_filenames = 0` (a legacy state that can no longer be reached) is reported as absent, although queries that use it fail with an exception instead of skipping it. Only index data that the part owns is counted, so an index file left in the part directory but missing from `checksums.txt` is reported as absent as well, and a multistream index (such as `text`) is only listed when the part holds every one of its streams together with their marks files. Implicitly created indices (such as those added by `add_minmax_index_for_numeric_columns`) are only listed for users with `SHOW COLUMNS` on the table, because their names contain the names of the source columns."},
        {"modification_time",                           make_intrusive<DataTypeDateTime>(),  "The time the directory with the data part was modified. This usually corresponds to the time of data part creation."},
        {"remove_time",                                 make_intrusive<DataTypeDateTime>(),  "The time when the data part became inactive."},
        {"refcount",                                    make_intrusive<DataTypeUInt32>(),    "The number of places where the data part is used. A value greater than 2 indicates that the data part is used in queries or merges."},
        {"min_date",                                    make_intrusive<DataTypeDate>(),      "The minimum value of the date key in the data part."},
        {"max_date",                                    make_intrusive<DataTypeDate>(),      "The maximum value of the date key in the data part."},
        {"min_time",                                    make_intrusive<DataTypeDateTime>(),  "The minimum value of the date and time key in the data part."},
        {"max_time",                                    make_intrusive<DataTypeDateTime>(),  "The maximum value of the date and time key in the data part."},
        {"partition_id",                                make_intrusive<DataTypeString>(),    "ID of the partition."},
        {"min_block_number",                            make_intrusive<DataTypeInt64>(),     "The minimum number of data parts that make up the current part after merging."},
        {"max_block_number",                            make_intrusive<DataTypeInt64>(),     "The maximum number of data parts that make up the current part after merging."},
        {"level",                                       make_intrusive<DataTypeUInt32>(),    "Depth of the merge tree. Zero means that the current part was created by insert rather than by merging other parts."},
        {"data_version",                                make_intrusive<DataTypeUInt64>(),    "Number that is used to determine which mutations should be applied to the data part (mutations with a version higher than data_version)."},
        {"primary_key_bytes_in_memory",                 make_intrusive<DataTypeUInt64>(),    "The amount of memory (in bytes) used by primary key values. Will be 0 when `primary_key_lazy_load` is enabled and the key is not loaded. When non-zero the bytes live in the part itself and are accounted within `jemalloc.mergetree_arena.active_bytes`. They are NEVER counted in `PrimaryIndexCacheBytes` — those are mutually exclusive per part: an index lives either in the part (this metric) or in the shared `PrimaryIndexCache` (the other), depending on `primary_key_lazy_load` and `use_primary_key_cache`."},
        {"primary_key_bytes_in_memory_allocated",       make_intrusive<DataTypeUInt64>(),    "The amount of memory (in bytes) reserved for primary key values. Will be 0 when `primary_key_lazy_load` is enabled and the key is not loaded. When non-zero, included in `jemalloc.mergetree_arena.active_bytes`. See the note on `primary_key_bytes_in_memory` for the relationship with `PrimaryIndexCacheBytes`."},
        {"index_granularity_bytes_in_memory",           make_intrusive<DataTypeUInt64>(),    "The amount of memory (in bytes) used by index granularity values (will be 0 in case of primary_key_lazy_load=1 and use_primary_key_cache=1). When non-zero the bytes are part-owned and accounted within `jemalloc.mergetree_arena.active_bytes`."},
        {"index_granularity_bytes_in_memory_allocated", make_intrusive<DataTypeUInt64>(),    "The amount of memory (in bytes) reserved for index granularity values (will be 0 in case of primary_key_lazy_load=1 and use_primary_key_cache=1). When non-zero, included in `jemalloc.mergetree_arena.active_bytes`."},
        {"is_frozen",                                   make_intrusive<DataTypeUInt8>(),     "Flag that shows that a partition data backup exists. 1, the backup exists. 0, the backup does not exist. For more details, see FREEZE PARTITION."},

        {"database",                                    make_intrusive<DataTypeString>(),    "Name of the database."},
        {"table",                                       make_intrusive<DataTypeString>(),    "Name of the table."},
        {"engine",                                      make_intrusive<DataTypeString>(),    "Name of the table engine without parameters."},
        {"disk_name",                                   make_intrusive<DataTypeString>(),    "Name of a disk that stores the data part."},
        {"path",                                        make_intrusive<DataTypeString>(),    "Absolute path to the folder with data part files."},

        {"hash_of_all_files",                           make_intrusive<DataTypeString>(),    "sipHash128 of compressed files."},
        {"hash_of_uncompressed_files",                  make_intrusive<DataTypeString>(),    "sipHash128 of uncompressed files (files with marks, index file etc.)."},
        {"uncompressed_hash_of_compressed_files",       make_intrusive<DataTypeString>(),    "sipHash128 of data in the compressed files as if they were uncompressed."},

        {"delete_ttl_info_min",                         make_intrusive<DataTypeDateTime>(),  "The minimum value of the date and time key for TTL DELETE rule."},
        {"delete_ttl_info_max",                         make_intrusive<DataTypeDateTime>(),  "The maximum value of the date and time key for TTL DELETE rule."},

        {"move_ttl_info.expression",                    make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "Array of expressions. Each expression defines a TTL MOVE rule."},
        {"move_ttl_info.min",                           make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "Array of date and time values. Each element describes the minimum key value for a TTL MOVE rule."},
        {"move_ttl_info.max",                           make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "Array of date and time values. Each element describes the maximum key value for a TTL MOVE rule."},

        {"default_compression_codec",                   make_intrusive<DataTypeString>(), "The name of the codec used to compress this data part when a column has no explicit codec or uses `CODEC(Default)`. `UNKNOWN` means this codec could not be recovered exactly from the part metadata. With `enable_adaptive_codec_selection`, individual blocks of such columns may use other codecs; see [`mergeTreeCodecBlockCounts`](/reference/functions/table-functions/mergeTreeCodecBlockCounts)."},

        {"recompression_ttl_info.expression",           make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "The TTL expression."},
        {"recompression_ttl_info.min",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL."},
        {"recompression_ttl_info.max",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL."},

        {"group_by_ttl_info.expression",                make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "The TTL expression."},
        {"group_by_ttl_info.min",                       make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL."},
        {"group_by_ttl_info.max",                       make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL."},

        {"rows_where_ttl_info.expression",              make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()),   "The TTL expression."},
        {"rows_where_ttl_info.min",                     make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The minimum value of the calculated TTL expression within this part. Used to understand whether we have at least one row with expired TTL."},
        {"rows_where_ttl_info.max",                     make_intrusive<DataTypeArray>(make_intrusive<DataTypeDateTime>()), "The maximum value of the calculated TTL expression within this part. Used to understand whether we have all rows with expired TTL."},

        {"projections",                                 make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The list of projection names calculated for this part."},

        {"visible",                                     make_intrusive<DataTypeUInt8>(), "Flag which indicated whether this part is visible for SELECT queries."},
        {"creation_tid",                                getTransactionIDDataType(), "ID of transaction that has created/is trying to create this object."},
        {"removal_tid_lock",                            make_intrusive<DataTypeUInt64>(), "Hash of removal_tid, used to lock an object for removal."},
        {"removal_tid",                                 getTransactionIDDataType(), "ID of transaction that has removed/is trying to remove this object"},
        {"creation_csn",                                make_intrusive<DataTypeUInt64>(), "CSN of transaction that has created this object"},
        {"removal_csn",                                 make_intrusive<DataTypeUInt64>(), "CSN of transaction that has removed this object"},

        {"has_lightweight_delete",                      make_intrusive<DataTypeUInt8>(), "The flag which indicated whether the part has lightweight delete mask."},
        {"unique_key_bitmap_versions",                  make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Delete-bitmap sidecars on this part: one written for another part reads as `for_<target>`, one carried in from a retired source part as `<csn>_for_<target>`. Empty without a unique key."},

        {"last_removal_attempt_time",                   make_intrusive<DataTypeDateTime>(), "The last time the server tried to delete this part."},
        {"removal_state",                               make_intrusive<DataTypeString>(), "The current state of part removal process."},
    }
    )
{
}

struct StorageSystemParts::PartsProcessingState : StorageProcessingState
{
    bool can_show_ttl_expressions = false;
    bool can_read_ttl_values = false;
    /// Names of implicitly created skip indices contain the names of their source columns.
    bool can_show_columns = false;
    /// The skip-index objects of the table, built on first use for the `secondary_indices_materialized` column.
    std::optional<MergeTreeIndices> skip_indices;
};

StorageSystemPartsBase::StorageProcessingStatePtr StorageSystemParts::prepareStorage(
    ContextPtr context, const StoragesInfo & info, const std::vector<UInt8> & /*columns_mask*/)
{
    auto state = std::make_unique<PartsProcessingState>();
    const auto access = context->getAccess();
    /// A TTL expression names the table's columns, and its values are computed from the table's rows.
    state->can_show_columns = access->isGranted(AccessType::SHOW_COLUMNS, info.database, info.table);
    state->can_show_ttl_expressions = state->can_show_columns;
    state->can_read_ttl_values = access->isGranted(AccessType::SELECT, info.database, info.table);
    return state;
}

void StorageSystemParts::processPart(
    ContextPtr context,
    MutableColumns & columns,
    const std::vector<UInt8> & columns_mask,
    const StoragesInfo & info,
    const MergeTreeData::DataPartPtr & part,
    MergeTreeData::DataPartState part_state,
    bool has_state_column,
    StorageProcessingState & storage_state)
{
    using State = MergeTreeDataPartState;

    const auto & state = assert_cast<const PartsProcessingState &>(storage_state);

    std::unique_ptr<ColumnSize> columns_size;
    auto get_columns_size = [&]()
    {
        if (!columns_size)
            columns_size = std::make_unique<ColumnSize>(part->getTotalColumnsSize());
        return *columns_size;
    };
    std::unique_ptr<ColumnSize> secondary_indexes_size;
    auto get_secondary_indexes_size = [&]()
    {
        if (!secondary_indexes_size)
            secondary_indexes_size = std::make_unique<ColumnSize>(part->getTotalSecondaryIndicesSize());
        return *secondary_indexes_size;
    };

    size_t src_index = 0;
    size_t res_index = 0;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->partition.serializeToString(storage_state.partition_key_samples.get(*part)));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->name);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->uuid);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getTypeName());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getDataPartStorage().getType().toString());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part_state == State::Active);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getMarksCount());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->rows_count);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->checksums.files.size());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getBytesOnDisk());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_columns_size().data_compressed);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_columns_size().data_uncompressed);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        auto index_size = part->getIndexSizeFromFile();
        columns[res_index]->insert(index_size.data_compressed > 0 ? index_size.data_compressed : index_size.data_uncompressed);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_columns_size().marks);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_secondary_indexes_size().data_compressed);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_secondary_indexes_size().data_uncompressed);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_secondary_indexes_size().marks);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        /// The lookup deliberately uses the table's current `escape_index_filenames` policy:
        /// an index file written under the other policy is invisible to the read path as well,
        /// so reporting such an index as materialized would be a false positive. For the same
        /// reason it uses `hasMaterializedSecondaryIndex` rather than `hasSecondaryIndex`:
        /// only index data the part owns (per `checksums.txt`, or inside `skp_idx.packed`)
        /// counts, never an orphan file left in the part directory, and every substream the
        /// reader would open has to be there.
        auto & parts_state = assert_cast<PartsProcessingState &>(storage_state);
        if (!parts_state.skip_indices)
        {
            /// The skip-index objects of the table, built once for all its parts: `hasMaterializedSecondaryIndex`
            /// needs the concrete index type to know which substreams the read path would open.
            auto metadata_snapshot = info.storage->getInMemoryMetadataPtr(context, false);
            parts_state.skip_indices = MergeTreeIndexFactory::instance().getMany(
                metadata_snapshot, metadata_snapshot->secondary_indices, *info.data->getSettings());
        }

        Array materialized_indices;
        for (const auto & skip_index : *parts_state.skip_indices)
        {
            /// The name of an implicitly created index contains the name of its source column,
            /// so it is hidden without `SHOW COLUMNS`, like in `system.data_skipping_indices`.
            if (!state.can_show_columns && skip_index->index.isImplicitlyCreated())
                continue;
            if (part->hasMaterializedSecondaryIndex(*skip_index))
                materialized_indices.push_back(skip_index->index.name);
        }
        columns[res_index]->insert(materialized_indices);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt64>(part->modification_time));
        ++res_index;
    }
    ++src_index;

    if (columns_mask[src_index])
    {
        time_t remove_time = part->remove_time.load(std::memory_order_relaxed);
        columns[res_index]->insert(static_cast<UInt64>(remove_time == std::numeric_limits<time_t>::max() ? 0 : remove_time));
        ++res_index;
    }
    ++src_index;

    /// Don't count the reference held by the enumeration in the returned refcount.
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt64>(part.use_count() - 1));
        ++res_index;
    }
    ++src_index;

    auto min_max_date = part->getMinMaxDate();
    auto min_max_time = part->getMinMaxTime();

    if (columns_mask[src_index])
    {
        columns[res_index]->insert(min_max_date.first);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(min_max_date.second);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt32>(min_max_time.first));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt32>(min_max_time.second));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->info.getPartitionId());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->info.min_block);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->info.max_block);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->info.level);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt64>(part->info.getDataVersion()));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getIndexSizeInBytes());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getIndexSizeInAllocatedBytes());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getIndexGranularityBytes());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getIndexGranularityAllocatedBytes());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->is_frozen.load(std::memory_order_relaxed));
        ++res_index;
    }
    ++src_index;

    if (columns_mask[src_index])
    {
        columns[res_index]->insert(info.database);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(info.table);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(info.engine);
        ++res_index;
    }
    ++src_index;

    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->getDataPartStorage().getDiskName());
        ++res_index;
    }
    ++src_index;

    if (columns_mask[src_index])
    {
        /// The full path changes at clean up thread, so do not read it if parts can be deleted or renamed, avoid the race.
        if (part_state != State::Deleting && part_state != State::DeleteOnDestroy && part_state != State::Temporary && part_state != State::PreActive)
        {
            columns[res_index]->insert(part->getDataPartStorage().getFullPath());
            ++res_index;
        }
        else
        {
            columns[res_index]->insertDefault();
            ++res_index;
        }
    }
    ++src_index;

    {
        MinimalisticDataPartChecksums helper;
        if (columns_mask[src_index] || columns_mask[src_index + 1] || columns_mask[src_index + 2])
            helper.computeTotalChecksums(part->checksums);

        if (columns_mask[src_index])
        {
            auto checksum = helper.hash_of_all_files;
            columns[res_index]->insert(getHexUIntLowercase(checksum));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            auto checksum = helper.hash_of_uncompressed_files;
            columns[res_index]->insert(getHexUIntLowercase(checksum));
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            auto checksum = helper.uncompressed_hash_of_compressed_files;
            columns[res_index]->insert(getHexUIntLowercase(checksum));
            ++res_index;
        }
        ++src_index;
    }

    /// delete_ttl_info
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(state.can_read_ttl_values ? static_cast<UInt32>(part->ttl_infos.table_ttl.min) : UInt32{0});
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(state.can_read_ttl_values ? static_cast<UInt32>(part->ttl_infos.table_ttl.max) : UInt32{0});
        ++res_index;
    }
    ++src_index;

    auto add_ttl_info_map = [&](const TTLInfoMap & ttl_info_map)
    {
        Array expression_array;
        Array min_array;
        Array max_array;
        if (columns_mask[src_index])
            expression_array.reserve(ttl_info_map.size());
        if (columns_mask[src_index + 1])
            min_array.reserve(ttl_info_map.size());
        if (columns_mask[src_index + 2])
            max_array.reserve(ttl_info_map.size());
        for (const auto & [expression, ttl_info] : ttl_info_map)
        {
            if (columns_mask[src_index])
                expression_array.emplace_back(state.can_show_ttl_expressions ? expression : String{});
            if (columns_mask[src_index + 1])
                min_array.push_back(state.can_read_ttl_values ? static_cast<UInt32>(ttl_info.min) : UInt32{0});
            if (columns_mask[src_index + 2])
                max_array.push_back(state.can_read_ttl_values ? static_cast<UInt32>(ttl_info.max) : UInt32{0});
        }
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(expression_array);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(min_array);
            ++res_index;
        }
        ++src_index;
        if (columns_mask[src_index])
        {
            columns[res_index]->insert(max_array);
            ++res_index;
        }
        ++src_index;
    };

    add_ttl_info_map(part->ttl_infos.moves_ttl);

    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->default_codec_is_approximate ? "UNKNOWN" : part->default_codec->getCodecDescription()->formatForLogging());
        ++res_index;
    }
    ++src_index;

    add_ttl_info_map(part->ttl_infos.recompression_ttl);
    add_ttl_info_map(part->ttl_infos.group_by_ttl);
    add_ttl_info_map(part->ttl_infos.rows_where_ttl);

    if (columns_mask[src_index])
    {
        Array projections;
        for (const auto & [name, _] : part->getProjectionParts())
            projections.push_back(name);

        columns[res_index]->insert(projections);
        ++res_index;
    }
    ++src_index;

    if (columns_mask[src_index])
    {
        auto txn = context->getCurrentTransaction();
        if (txn)
        {
            columns[res_index]->insert(part->version->isVisible(txn->getSnapshot(), txn->tid));
            ++res_index;
        }
        else
        {
            columns[res_index]->insert(part_state == State::Active);
            ++res_index;
        }
    }
    ++src_index;

    auto get_tid_as_field = [](const TransactionID & tid) -> Field
    {
        return Tuple{tid.start_csn, tid.local_tid, tid.host_id, tid.session_node_version};
    };

    auto current_version_info = part->version->getInfo();
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_tid_as_field(current_version_info.creation_tid));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->version->getRemovalTIDLockHash());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(get_tid_as_field(current_version_info.removal_tid));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(current_version_info.creation_csn);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(current_version_info.removal_csn);
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(part->hasLightweightDelete());
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        /// Empty for a part the store does not track (neither Active nor Outdated).
        if (info.data->hasUniqueKey())
        {
            columns[res_index]->insert(getUniqueKeyBitmapVersions(info.data->uniqueKeyTxnManager().deleteBitmapStore(), part->info));
            ++res_index;
        }
        else
        {
            columns[res_index]->insertDefault();
            ++res_index;
        }
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(static_cast<UInt64>(part->last_removal_attempt_time.load(std::memory_order_relaxed)));
        ++res_index;
    }
    ++src_index;
    if (columns_mask[src_index])
    {
        columns[res_index]->insert(getRemovalStateDescription(part->removal_state.load(std::memory_order_relaxed)));
        ++res_index;
    }
    ++src_index;

    /// _state column should be the latest.
    /// Do not use part->getState*, it can be changed from different thread
    if (has_state_column)
    {
        columns[res_index]->insert(IMergeTreeDataPart::stateString(part_state));
        ++res_index;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemParts) }
