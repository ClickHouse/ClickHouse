#pragma once

#include <Core/Joins.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/IKeyValueEntity.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/JoinOperator.h>
#include <QueryPipeline/SizeLimits.h>

#include <base/types.h>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <optional>
#include <unordered_map>
#include <utility>

namespace DB
{

class Block;
class ExpressionActions;
class StorageJoin;
class IKeyValueEntity;

struct Settings;
struct ExplainFormatSettings;

class IVolume;
using VolumePtr = std::shared_ptr<IVolume>;

class TableJoin
{
public:
    /// Corresponds to one disjunct
    struct JoinOnClause
    {
        Names key_names_left;
        Names key_names_right; /// For a join with a `Join` table: the names of the columns of the table.

        /** JOIN ON a1 == a2 AND b1 <=> b2 AND c1 == c2 AND d1 <=> d2
          * key_names_left:  [a1, b1, c1, d1]
          * key_names_right: [a2, b2, c2, d2]
          * nullsafe_compare_key_indexes: {1, 3}
          */
        std::unordered_set<size_t> nullsafe_compare_key_indexes;

        std::string analyzer_left_filter_condition_column_name;
        std::string analyzer_right_filter_condition_column_name;

        JoinOnClause() = default;

        void addKey(const String & left_name, const String & right_name, bool null_safe_comparison)
        {
            key_names_left.push_back(left_name);
            key_names_right.push_back(right_name);
            if (null_safe_comparison)
                nullsafe_compare_key_indexes.insert(key_names_left.size() - 1);
        }

        [[nodiscard]] std::pair<String, String> condColumnNames() const
        {
            return {analyzer_left_filter_condition_column_name, analyzer_right_filter_condition_column_name};
        }

        [[nodiscard]] size_t keysCount() const
        {
            chassert(key_names_left.size() == key_names_right.size());
            return key_names_right.size();
        }

        [[nodiscard]] String formatDebug(bool short_format = false) const
        {
            const auto & [left_cond, right_cond] = condColumnNames();

            if (short_format)
            {
                return fmt::format("({}) = ({}){}{}", fmt::join(key_names_left, ", "), fmt::join(key_names_right, ", "),
                                   !left_cond.empty() ? " AND " + left_cond : "", !right_cond.empty() ? " AND " + right_cond : "");
            }

            return fmt::format(
                "Left keys: [{}] Right keys [{}] Condition columns: '{}', '{}'",
                 fmt::join(key_names_left, ", "), fmt::join(key_names_right, ", "), left_cond, right_cond);
        }

        [[nodiscard]] bool isEmpty() const
        {
            return key_names_left.empty() && key_names_right.empty()
                && analyzer_left_filter_condition_column_name.empty() && analyzer_right_filter_condition_column_name.empty();
        }

        [[nodiscard]] String formatPretty(const ExplainFormatSettings & settings) const;
    };

    using Clauses = std::vector<JoinOnClause>;

    static std::string formatClauses(const Clauses & clauses, bool short_format = false);
    static std::string formatClausesPretty(const Clauses & clauses, const ExplainFormatSettings & settings);

private:
    SizeLimits size_limits;
    const size_t default_max_bytes = 0;
    const bool join_use_nulls = false;
    const UInt64 cross_join_min_rows_to_compress = 1000;
    const UInt64 cross_join_min_bytes_to_compress = 10000;
    const size_t max_joined_block_rows = 0;
    const size_t max_joined_block_bytes = 0;
    const bool joined_block_split_single_row = false;
    const bool parallel_non_joined_rows_processing = true;
    std::vector<JoinAlgorithm> join_algorithms;
    const size_t partial_merge_join_rows_in_right_blocks = 0;
    const size_t partial_merge_join_left_table_buffer_bytes = 0;
    const size_t max_files_to_merge = 0;
    const String temporary_files_codec = "LZ4";
    const UInt64 temporary_files_buffer_size = DBMS_DEFAULT_BUFFER_SIZE;
    const size_t output_by_rowlist_perkey_rows_threshold = 0;
    const size_t sort_right_minimum_perkey_rows = 0;
    const size_t sort_right_maximum_table_rows = 0;
    const bool allow_join_sorting = false;
    const bool enable_lazy_columns_replication = false;
    const bool enable_software_prefetch_in_join = false;
    const HashJoinAmacMode enable_amac_in_hash_join = HashJoinAmacMode::AUTO;
    /// Old behaviour of `max_rows_in_join` / `max_bytes_in_join`: they spill instead of capping the right side.
    const bool legacy_join_size_limits_trigger_spilling = false;
    const size_t max_bytes_before_external_join = 0;
    const HashJoinLayout hash_join_layout = HashJoinLayout::AUTO;
    const bool enable_join_fixed_hash_table_conversion = false;
    const bool enable_join_key_only_hash_tables = false;
    const bool enable_robin_hood_hash_for_joins = false;
    const bool enable_robin_hood_hash_under_memory_pressure = false;
    const bool join_runtime_filter_from_fixed_hash_table = false;
    /// The planner turns it off for a join that is faster with exact keys, see `shouldPackStringJoinKeys` in `PlannerJoins.cpp`.
    bool enable_packed_string_keys_in_hash_join = false;

    /// Decision by the planner whether to enable row store tranformation or not.
    NameSet row_store_candidate_columns;
    std::unordered_map<String, Float64> right_columns_avg_bytes;
    /// Right columns that an expression computes, whose average size can differ from the one in `right_columns_avg_bytes`.
    NameSet right_columns_computed;

    Clauses clauses;
    /// Originally used for inequal join. If there is no any inequal join condition, it will be nullptr.
    std::shared_ptr<ExpressionActions> mixed_join_expression = nullptr;

    JoinKind join_kind = JoinKind::Inner;
    JoinStrictness join_strictness = JoinStrictness::Unspecified;
    JoinSetOperation set_operation = JoinSetOperation::None;
    VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> shared_runtime_filter_descriptors;

    ASOFJoinInequality asof_inequality = ASOFJoinInequality::GreaterOrEquals;

    NamesAndTypesList columns_from_left_table;
    NamesAndTypesList result_columns_from_left_table;

    /// All columns which can be read from joined table.
    NamesAndTypesList columns_from_joined_table;
    /// Columns will be added to block by JOIN.
    /// It's a subset of columns_from_joined_table
    NamesAndTypesList columns_added_by_join;

    /// Special-storage right keys whose type is corrected after the join by a USING promotion.
    /// Filled by JoinStepLogical; empty means no key is promoted.
    NameSet using_promoted_right_keys;

    VolumePtr tmp_volume;

    TemporaryDataOnDiskScopePtr tmp_data;

    std::shared_ptr<StorageJoin> right_storage_join;

    std::shared_ptr<const IKeyValueEntity> right_kv_storage;

    std::optional<bool> join_expression_value = std::nullopt;


    /// Which statistics EXPLAIN ANALYZ` needs from this join
    JoinAnalyzeMode analyze_mode = JoinAnalyzeMode::None;

    void assertHasOneOnExpr() const;

public:
    TableJoin(const Settings & settings, JoinAnalyzeMode analyze_mode_, VolumePtr tmp_volume_, TemporaryDataOnDiskScopePtr tmp_data_);
    TableJoin(const JoinSettings & settings, bool join_use_nulls_, VolumePtr tmp_volume_, TemporaryDataOnDiskScopePtr tmp_data_);

    /// for StorageJoin
    TableJoin(SizeLimits limits, bool use_nulls, JoinKind kind, JoinStrictness strictness,
              const Names & key_names_right);

    TableJoin(const TableJoin & rhs) = default;

    [[nodiscard]] JoinKind kind() const;
    void setKind(JoinKind kind);
    [[nodiscard]] JoinStrictness strictness() const;
    [[nodiscard]] bool sameStrictnessAndKind(JoinStrictness, JoinKind) const;
    [[nodiscard]] const SizeLimits & sizeLimits() const { return size_limits; }

    VolumePtr getGlobalTemporaryVolume() { return tmp_volume; }


    [[nodiscard]] JoinAnalyzeMode analyzeMode() const { return analyze_mode; }

    [[nodiscard]] bool collectAnalyzeStats() const { return analyze_mode != JoinAnalyzeMode::None; }
    [[nodiscard]] bool collectExactMatches() const { return analyze_mode == JoinAnalyzeMode::Exact; }

    TemporaryDataOnDiskScopePtr getTempDataOnDisk();

    [[nodiscard]] const std::vector<JoinAlgorithm> & getEnabledJoinAlgorithms() const { return join_algorithms; }

    static bool isEnabledAlgorithm(const std::vector<JoinAlgorithm> & join_algorithms, JoinAlgorithm val);

    [[nodiscard]] bool isEnabledAlgorithm(JoinAlgorithm val) const
    {
        return isEnabledAlgorithm(join_algorithms, val);
    }

    [[nodiscard]] bool joinUseNulls() const { return join_use_nulls; }

    [[nodiscard]] UInt64 crossJoinMinRowsToCompress() const { return cross_join_min_rows_to_compress; }

    [[nodiscard]] UInt64 crossJoinMinBytesToCompress() const { return cross_join_min_bytes_to_compress; }

    [[nodiscard]] bool forceNullableRight() const
    {
        return join_use_nulls && isLeftOrFull(kind());
    }

    [[nodiscard]] bool forceNullableLeft() const
    {
        return join_use_nulls && isRightOrFull(kind());
    }

    [[nodiscard]] size_t outputByRowListPerkeyRowsThreshold() const { return output_by_rowlist_perkey_rows_threshold; }
    [[nodiscard]] size_t sortRightMinimumPerkeyRows() const { return sort_right_minimum_perkey_rows; }
    [[nodiscard]] size_t sortRightMaximumTableRows() const { return sort_right_maximum_table_rows; }
    [[nodiscard]] bool allowJoinSorting() const { return allow_join_sorting; }
    [[nodiscard]] size_t defaultMaxBytes() const { return default_max_bytes; }
    [[nodiscard]] bool joinedBlockAllowSplitSingleRow() const { return joined_block_split_single_row; }
    [[nodiscard]] bool allowParallelNonJoinedRowsProcessing() const { return parallel_non_joined_rows_processing; }
    [[nodiscard]] bool preferParallelHashLayout(
        HashJoinLayout layout, std::optional<UInt64> rhs_size_estimation, UInt64 parallel_hash_join_threshold) const;
    [[nodiscard]] size_t maxJoinedBlockRows() const { return max_joined_block_rows; }
    [[nodiscard]] size_t maxJoinedBlockBytes() const { return max_joined_block_bytes; }
    [[nodiscard]] size_t maxRowsInRightBlock() const { return partial_merge_join_rows_in_right_blocks; }
    [[nodiscard]] size_t maxBytesInLeftBuffer() const { return partial_merge_join_left_table_buffer_bytes; }
    [[nodiscard]] size_t maxFilesToMerge() const { return max_files_to_merge; }
    [[nodiscard]] const String & temporaryFilesCodec() const { return temporary_files_codec; }
    [[nodiscard]] UInt64 temporaryFilesBufferSize() const { return temporary_files_buffer_size; }
    [[nodiscard]] bool enableColumnsLazyReplication() const { return enable_lazy_columns_replication; }
    [[nodiscard]] bool enableSoftwarePrefetchInJoin() const { return enable_software_prefetch_in_join; }
    [[nodiscard]] HashJoinAmacMode hashJoinAmacMode() const { return enable_amac_in_hash_join; }
    [[nodiscard]] bool legacyJoinSizeLimitsTriggerSpilling() const { return legacy_join_size_limits_trigger_spilling; }
    [[nodiscard]] size_t maxBytesBeforeExternalJoin() const { return max_bytes_before_external_join; }
    [[nodiscard]] HashJoinLayout hashJoinLayout() const { return hash_join_layout; }
    [[nodiscard]] bool enableJoinFixedHashTableConversion() const { return enable_join_fixed_hash_table_conversion; }
    [[nodiscard]] bool enableJoinKeyOnlyHashTables() const { return enable_join_key_only_hash_tables; }
    [[nodiscard]] bool enableRobinHoodHashForJoins() const { return enable_robin_hood_hash_for_joins; }
    [[nodiscard]] bool enableRobinHoodHashUnderMemoryPressure() const { return enable_robin_hood_hash_under_memory_pressure; }
    [[nodiscard]] bool joinRuntimeFilterFromFixedHashTable() const { return join_runtime_filter_from_fixed_hash_table; }
    [[nodiscard]] bool enablePackedStringKeysInHashJoin() const { return enable_packed_string_keys_in_hash_join; }
    void setPackedStringKeysInHashJoinEnabled(bool value) { enable_packed_string_keys_in_hash_join = value; }
    void setRowStoreCandidateColumns(NameSet columns) { row_store_candidate_columns = std::move(columns); }
    [[nodiscard]] const NameSet & getRowStoreCandidateColumns() const { return row_store_candidate_columns; }
    [[nodiscard]] bool isRowStoreEnabled() const { return !row_store_candidate_columns.empty(); }
    void setRightColumnAvgBytes(const String & name, Float64 avg_bytes) { right_columns_avg_bytes[name] = avg_bytes; }
    void setRightColumnComputed(const String & name) { right_columns_computed.insert(name); }
    [[nodiscard]] Float64 getRightColumnAvgBytes(const String & name) const
    {
        if (auto it = right_columns_avg_bytes.find(name); it != right_columns_avg_bytes.end())
            return it->second;
        return 0;
    }
    /// The average size in bytes of the only key of the hash table, with the 8-byte offset of a `ColumnString`.
    /// 0 is unknown, also for a join with `OR`, with several keys, or on a key that an expression computes.
    [[nodiscard]] Float64 getRightHashKeyAvgBytes() const;

    [[nodiscard]] const VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & getSharedRuntimeFilterDescriptors() const
    {
        return shared_runtime_filter_descriptors;
    }
    /// For a join whose hash table holds only a part of the right side, which must not replace the
    /// runtime filter of the whole right side.
    void clearSharedRuntimeFilterDescriptors() { shared_runtime_filter_descriptors.clear(); }

    [[nodiscard]] bool oneDisjunct() const;

    /// Takes the kind, the strictness, the set operation and the runtime filters of the operator.
    void setJoinOperator(const JoinOperator & join_operator);
    [[nodiscard]] JoinSetOperation setOperation() const { return set_operation; }

    JoinOnClause & getOnlyClause() { assertHasOneOnExpr(); return clauses[0]; }
    [[nodiscard]] const JoinOnClause & getOnlyClause() const { assertHasOneOnExpr(); return clauses[0]; }

    std::vector<JoinOnClause> & getClauses() { return clauses; }
    [[nodiscard]] const std::vector<JoinOnClause> & getClauses() const { return clauses; }

    [[nodiscard]] const std::shared_ptr<ExpressionActions> & getMixedJoinExpression() const { return mixed_join_expression; }
    std::shared_ptr<ExpressionActions> & getMixedJoinExpression() { return mixed_join_expression; }

    /// The right keys of all clauses, in order.
    [[nodiscard]] Names getAllRightKeyNames() const;

    /// The right keys that the join returns. `right_column_labels` gives the names of the keys in the result.
    [[nodiscard]] NameSet requiredRightKeys(const JoinRightColumnLabels & right_column_labels = {}) const;

    [[nodiscard]] bool isJoinWithConstant() const
    {
        return join_expression_value.has_value();
    }

    [[nodiscard]] std::optional<bool> getJoinExpressionValue() const
    {
        return join_expression_value;
    }

    void setJoinExpressionValue(bool join_expression_value_)
    {
        join_expression_value = join_expression_value_;
    }

    void setAsofInequality(ASOFJoinInequality inequality) { asof_inequality = inequality; }
    [[nodiscard]] ASOFJoinInequality getAsofInequality() const { return asof_inequality; }

    /// The columns of both inputs. Call it before `setUsedColumns`.
    void setInputColumns(NamesAndTypesList left_output_columns, NamesAndTypesList right_output_columns);
    /// The input columns that the join returns.
    void setUsedColumns(const Names & column_names);
    [[nodiscard]] const NamesAndTypesList & getOutputColumns(JoinTableSide side) const;

    /// `StorageJoin` sets the right keys to the names of its key columns, and the left keys to the order of its keys.
    void setRightKeys(const Names & keys) { getOnlyClause().key_names_right = keys; }
    void setLeftKeys(const Names & keys) { getOnlyClause().key_names_left = keys; }

    Block getRequiredRightKeys(
        const Block & right_table_keys, const JoinRightColumnLabels & right_column_labels, std::vector<String> & keys_sources) const;

    void setUsingPromotedRightKeys(NameSet keys) { using_promoted_right_keys = std::move(keys); }

    void setStorageJoin(std::shared_ptr<const IKeyValueEntity> storage);
    void setStorageJoin(std::shared_ptr<StorageJoin> storage);

    [[nodiscard]] std::shared_ptr<StorageJoin> getStorageJoin() const { return right_storage_join; }

    [[nodiscard]] bool isSpecialStorage() const { return right_storage_join || right_kv_storage; }

    std::shared_ptr<const IKeyValueEntity> getStorageKeyValue() { return right_kv_storage; }
};

bool allowHashJoinCacheKeys(
    const std::vector<JoinAlgorithm> & join_algorithms,
    JoinKind kind,
    bool is_special_storage,
    bool one_disjunct);
}
