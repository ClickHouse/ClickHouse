#pragma once

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Core/Joins.h>
#include <Core/Names.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinOperator.h>
#include <Storages/TableLockHolder.h>

#include <memory>
#include <optional>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

class IKeyValueEntity;
class StorageJoin;
class TableJoin;
struct ExplainFormatSettings;

class IVolume;
using VolumePtr = std::shared_ptr<IVolume>;

class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;

/// A conjunction of key equalities and of conditions that read one side only.
struct PhysicalJoinClause
{
    /// Columns of the left and the right input of the join.
    struct Key
    {
        String left;
        String right;
        bool null_safe = false;
    };

    /// The last key of an `ASOF` join is the one compared by the inequality.
    VectorWithMemoryTracking<Key> keys;

    /// Columns with the conditions on one side, empty if there is none.
    String left_filter_column;
    String right_filter_column;

    void addKey(const String & left, const String & right, bool null_safe) { keys.push_back({left, right, null_safe}); }

    [[nodiscard]] Names getKeyNames(JoinTableSide side) const;
};

/// The table with the `Join` engine on the right side of a join. Its hash table is used as is.
struct JoinEngineTable
{
    std::shared_ptr<StorageJoin> storage;
    /// Taken when the join is planned: the hash table must not change until the end of the query.
    TableLockHolder lock;
    /// See `TableJoin::setUsingPromotedRightKeys`.
    NameSet using_promoted_right_keys;
};

/// What a physical join computes, without the algorithm. Unlike in `JoinStepLogical`, the expressions
/// over one input are already calculated below the join, so the keys and the conditions are columns of the inputs.
struct PhysicalJoinDescription
{
    explicit PhysicalJoinDescription(JoinSettings join_settings_) : join_settings(std::move(join_settings_)) { }

    /// `expression` and `residual_filter` are empty: they became the fields below and the filter above the join.
    JoinOperator join_operator;
    JoinSettings join_settings;
    bool join_use_nulls = false;

    /// Set for a join whose condition is a constant.
    std::optional<bool> constant_condition;

    /// A disjunction. Empty for `CROSS` and `PASTE` joins and for a constant condition.
    VectorWithMemoryTracking<PhysicalJoinClause> clauses;
    ASOFJoinInequality asof_inequality = ASOFJoinInequality::GreaterOrEquals;

    /// The part of the `ON` condition that reads both sides and is not an equality of keys.
    ExpressionActionsPtr mixed_condition;

    /// The headers the algorithm is built for.
    SharedHeader left_header;
    SharedHeader right_header;
    /// Columns of both sides needed above the join. Can have duplicates.
    Names used_columns;

    UnorderedMapWithMemoryTracking<String, Float64> right_columns_avg_bytes;
    /// Right columns that an expression computes, see `TableJoin::setRightColumnComputed`.
    NameSet right_computed_columns;

    /// The right side is a key-value storage. Only the `Direct` algorithm looks the keys up in it, for the other
    /// ones it is an ordinary stream.
    std::shared_ptr<const IKeyValueEntity> right_key_value_storage;
    /// The right side is a table with the `Join` engine. The right keys are then the key columns of the table, in their order.
    std::optional<JoinEngineTable> right_join_table;
    /// From the columns of `right_header` to the columns of the storage. Empty if the right side is not a prepared storage.
    UnorderedMapWithMemoryTracking<String, String> right_storage_column_names;

    VolumePtr tmp_volume;
    TemporaryDataOnDiskScopePtr tmp_data;

    [[nodiscard]] JoinKind getKind() const { return join_operator.kind; }
    [[nodiscard]] JoinStrictness getStrictness() const { return join_operator.strictness; }

    /// Columns of the right side among `used_columns`.
    [[nodiscard]] Names getColumnsAddedByJoin() const;

    /// The clauses in the form of `TableJoin::formatClauses`.
    [[nodiscard]] String formatClauses() const;
    [[nodiscard]] String formatClausesPretty(const ExplainFormatSettings & settings) const;
};

enum class PhysicalJoinAlgorithm : uint8_t
{
    Hash,
    /// A hash join that switches to an external join when it exceeds the memory threshold.
    SpillingHash,
    GraceHash,
    PartialMerge,
    FullSortingMerge,
    /// `join_algorithm = 'auto'`: a hash join that switches to a partial merge join.
    Switching,
    /// `CROSS` join and a join with a constant condition.
    Constant,
    Paste,
    /// Lookups in a key-value storage, there is no right stream.
    Direct,
    /// The hash table of a table with the `Join` engine, there is no right stream.
    JoinEngine,
};

/// Whether the join has only the left input, see `FilledJoinStep`.
inline bool isFilledJoin(PhysicalJoinAlgorithm algorithm)
{
    return algorithm == PhysicalJoinAlgorithm::Direct || algorithm == PhysicalJoinAlgorithm::JoinEngine;
}

/// The algorithm chosen for a join and everything the choice decided about its execution.
struct SelectedJoinAlgorithm
{
    PhysicalJoinAlgorithm type = PhysicalJoinAlgorithm::Hash;

    /// `FullSortingMerge` only: the join was selected as `parallel_full_sorting_merge`.
    bool parallel_full_sorting_merge = false;
    /// `FullSortingMerge` only: the position of NULLs in the order of the inputs.
    int null_direction = 1;

    bool any_take_last_row = false;

    /// The hash family.
    bool parallel_hash_layout = false;
    size_t max_threads = 1;
    size_t probe_streams_cutoff = 0;
    bool allow_packed_string_keys = true;
    NameSet row_store_candidate_columns = {};
    HashJoinStatsCollectingParams stats_collecting_params = {};

    size_t grace_hash_join_initial_buckets = 0;
    size_t grace_hash_join_max_buckets = 0;
    size_t max_bytes_before_external_join = 0;
};

/// Properties of an `IJoin` that the query plan depends on.
struct JoinAlgorithmTraits
{
    String name;
    JoinPipelineType pipeline_type = JoinPipelineType::FillRightFirst;
    bool supports_parallel_join = false;
    bool has_delayed_blocks = false;
    bool can_preserve_left_block_order = false;
    bool supports_clone = false;
    bool supports_clone_for_shard = false;
    bool any_take_last_row = false;

    static JoinAlgorithmTraits of(const IJoin & join);

    bool operator==(const JoinAlgorithmTraits &) const = default;
};

/// The only place where a `TableJoin` is made from the description.
std::shared_ptr<TableJoin> makeTableJoin(const PhysicalJoinDescription & description);

/// Makes a new join with an empty state.
JoinPtr createJoin(const PhysicalJoinDescription & description, const SelectedJoinAlgorithm & algorithm);

/// Makes a join that is never executed, to get the header and the traits. It does not reserve memory for the hash table,
/// and does not use the data of a table with the `Join` engine.
JoinPtr createJoinPrototype(const PhysicalJoinDescription & description, SelectedJoinAlgorithm algorithm);

}
