#pragma once

#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <base/types.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <IO/ReadBufferFromString.h>

namespace DB
{

class MergeTreeData;
class WriteBuffer;
class ReadBuffer;

/** The basic parameters of ReplicatedMergeTree table engine for saving in ZooKeeper.
 * Lets you verify that they match local ones.
 */
struct ReplicatedMergeTreeTableMetadata
{
    static constexpr int REPLICATED_MERGE_TREE_METADATA_LEGACY_VERSION = 1;
    static constexpr int REPLICATED_MERGE_TREE_METADATA_WITH_ALL_MERGE_PARAMETERS = 2;

    String date_column;
    String sampling_expression;
    UInt64 index_granularity{};
    /// Merging related params
    int merging_params_mode{};
    int merge_params_version = REPLICATED_MERGE_TREE_METADATA_WITH_ALL_MERGE_PARAMETERS;
    String sign_column;
    String version_column;
    String is_deleted_column;
    String columns_to_sum;
    String graphite_params_hash;
    String primary_key;
    MergeTreeDataFormatVersion data_format_version;
    String partition_key;
    String sorting_key;
    String skip_indices;
    String projections;
    String constraints;
    String ttl_table;
    UInt64 index_granularity_bytes{};
    /// The keys that the table had before `ALTER ... MODIFY ORDER BY / MODIFY PRIMARY KEY` changed them, written as
    /// a sequence of `PREVIOUS [PRIMARY KEY expr] ORDER BY expr` clauses. See `StorageInMemoryMetadata::previous_sorting_keys`.
    String previous_sorting_keys;

    ReplicatedMergeTreeTableMetadata() = default;
    explicit ReplicatedMergeTreeTableMetadata(const MergeTreeData & data, const StorageMetadataPtr & metadata_snapshot);

    /// Sets `primary_key`, `sorting_key` and `previous_sorting_keys` to what the keys of `metadata` are.
    void setKeys(const StorageInMemoryMetadata & metadata);

    /// The version of the sorting key of the table: the number of its previous sorting keys.
    [[nodiscard]] UInt32 getSortingKeyVersion() const;

    void read(ReadBuffer & in);
    /// Pure deserialization without any backward-compatibility normalization.
    static ReplicatedMergeTreeTableMetadata parseRaw(const String & s);
    /// Parse and normalize: removes implicit indices from `skip_indices` for backward
    /// compatibility with older replicas (before 25.12) that stored them in Keeper.
    /// `columns` must match the column set described by the same metadata source as `s`
    /// (e.g. entry.columns_str for ALTER entries), not necessarily the current table columns.
    static ReplicatedMergeTreeTableMetadata parseAndNormalize(
        const String & s,
        const ColumnsDescription & columns,
        bool add_minmax_index_for_numeric_columns,
        bool add_minmax_index_for_string_columns,
        ContextPtr context);

    void write(WriteBuffer & out) const;
    [[nodiscard]] String toString() const;

    struct Diff
    {
        /// The primary key or the sorting key. They are stored together: without an explicitly defined primary key,
        /// the sorting key is what is stored as the primary key. So if any of them has changed, both are taken.
        bool sorting_key_changed = false;
        String new_sorting_key;
        String new_primary_key;

        bool previous_sorting_keys_changed = false;
        String new_previous_sorting_keys;

        bool sampling_expression_changed = false;
        String new_sampling_expression;

        bool skip_indices_changed = false;
        String new_skip_indices;

        bool constraints_changed = false;
        String new_constraints;

        bool projections_changed = false;
        String new_projections;

        bool ttl_table_changed = false;
        String new_ttl_table;

        [[nodiscard]] bool empty() const
        {
            return !sorting_key_changed && !previous_sorting_keys_changed && !sampling_expression_changed && !skip_indices_changed
                && !projections_changed && !ttl_table_changed && !constraints_changed;
        }

        [[nodiscard]] StorageInMemoryMetadata getNewMetadata(const ColumnsDescription & new_columns, const VirtualColumnsDescription & virtuals, ContextPtr context, const StorageInMemoryMetadata & old_metadata) const;
    };

    [[nodiscard]] bool checkEquals(
        const ReplicatedMergeTreeTableMetadata & from_zk,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const std::string & table_name_for_error_message,
        ContextPtr context,
        bool check_index_granularity = true,
        bool strict_check = true,
        LoggerPtr logger = nullptr) const;

    [[nodiscard]] Diff checkAndFindDiff(
        const ReplicatedMergeTreeTableMetadata & from_zk,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const std::string & table_name_for_error_message,
        ContextPtr context,
        bool check_index_granularity = true) const;

private:
    void checkImmutableFieldsEquals(
        const ReplicatedMergeTreeTableMetadata & from_zk,
        const ColumnsDescription & columns,
        const VirtualColumnsDescription & virtuals,
        const std::string & table_name_for_error_message,
        ContextPtr context,
        bool check_index_granularity = true) const;

    bool index_granularity_bytes_found_in_zk = false;
};


}
