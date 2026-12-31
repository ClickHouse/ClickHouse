#pragma once

#include <Interpreters/PreparedSets.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/IAccumulatingTransform.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Processors/TTL/ITTLAlgorithm.h>
#include <Processors/TTL/TTLDeleteAlgorithm.h>

namespace DB
{

class Block;
class WriteBuffer;

class TTLTransform final : public IAccumulatingTransform
{
public:
    TTLTransform(
        const ContextPtr & context,
        SharedHeader header_,
        const MergeTreeData & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        const MergeTreeData::MutableDataPartPtr & data_part_,
        const NamesAndTypesList & expired_columns_,
        time_t current_time,
        bool apply_ttl_,
        bool force_,
        std::shared_ptr<WriteBuffer> ttl_skip_flags_ = nullptr,
        std::optional<NameSet> rewritten_columns_ = {}
    );

    String getName() const override { return "TTL"; }

    Status prepare() override;

    PreparedSets::Subqueries getSubqueries() { return std::move(subqueries_for_sets); }

    static SharedHeader addExpiredColumnsToBlock(const SharedHeader & header, const NamesAndTypesList & expired_columns_);

    /// Finalizes ttl infos and updates data part
    void finalize();

protected:
    void consume(Chunk chunk) override;
    Chunk generate() override;

private:
    VectorWithMemoryTracking<TTLAlgorithmPtr> algorithms;
    const TTLDeleteAlgorithm * delete_algorithm = nullptr;
    bool all_data_dropped = false;
    /// If false, only fills default values for `expired_columns`: no TTL algorithm runs and the part keeps its TTL infos.
    /// TODO: move the fill into its own step, build `TTLStep` only when the merge applies TTL, and drop this flag.
    const bool apply_ttl = true;
    /// If set, `consume` writes one byte per input row to it: 1 if dropped, 0 if kept, as the skip flag of `RowSourcePart`.
    const std::shared_ptr<WriteBuffer> ttl_skip_flags;
    /// The column in which `consume` tags each row with its position in the chunk, if `ttl_skip_flags` is set.
    String ttl_row_position_column_name;
    /// The columns that a mutation writes. Not set if the whole part is written.
    const std::optional<NameSet> rewritten_columns;

    PreparedSets::Subqueries subqueries_for_sets;

    /// ttl_infos and empty_columns are updating while reading
    const MergeTreeData::MutableDataPartPtr & data_part;

    NamesAndTypesList expired_columns;

    struct ExpiredColumnData
    {
        DataTypePtr type;
        ExpressionActionsPtr default_expression;
        String default_column_name;
        bool shares_nested_offsets;
    };
    UnorderedMapWithMemoryTracking<String, ExpiredColumnData> expired_columns_data;

    /// Index in `algorithms` -> the array of a `Nested` table that this column TTL resets.
    UnorderedMapWithMemoryTracking<size_t, String> nested_arrays_with_ttl;
    /// The arrays of `Nested` tables that the new part stores or that a key reads. The latter have to keep their value even if not stored.
    NameOrderedSet nested_arrays_of_part;
    /// The arrays of `Nested` tables that the new part records as missing (`skip_empty_columns_on_insert`): their value is `[]`.
    NameOrderedSet nested_arrays_stored_as_empty;
    /// The arrays of `Nested` tables with a column TTL that the mutation does not write keep their TTL infos.
    TTLInfoMap ttl_infos_of_kept_arrays;

    /// A `MATERIALIZED` column whose expression reads a column that a column TTL resets to its default.
    /// Its stored value describes the pre-expiry data, so it is recomputed once the TTL algorithms that
    /// reset the columns it reads have run.
    struct DependentMaterializedColumn
    {
        String name;
        ExpressionActionsPtr expression;
        String result_column_name;
        Names required_columns;
    };

    /// The dependents to recompute at one point of the `algorithms` sequence.
    struct RecomputeStage
    {
        /// Run this stage right before `algorithms[before_algorithm]`.
        size_t before_algorithm;
        VectorWithMemoryTracking<DependentMaterializedColumn> columns;
    };

    /// Ordered by `before_algorithm`.
    VectorWithMemoryTracking<RecomputeStage> recompute_stages;

    /// The `MATERIALIZED` columns that resetting `reset_columns` makes stale, grouped into levels: a
    /// dependent may read another dependent (`m2 MATERIALIZED m1 + 1`), and a column of level `i` reads
    /// only columns of the lower levels, so recomputing level by level always reads an already
    /// recomputed value. `columns_to_leave_alone` are never recomputed, even when they are stale.
    static VectorWithMemoryTracking<VectorWithMemoryTracking<DependentMaterializedColumn>> analyzeDependentMaterializedColumns(
        const MergeTreeData & storage,
        const StorageMetadataPtr & metadata_snapshot,
        const NameSet & reset_columns,
        const NameSet & columns_to_leave_alone);

    /// Recomputes `dependents` in the block the TTL algorithms have already worked on.
    static void recomputeDependentColumns(Block & block, const VectorWithMemoryTracking<DependentMaterializedColumn> & dependents);

    /// Runs the TTL algorithms, recomputing the dependents in between.
    void executeAlgorithms(Block & block);

    /// Throws if an array whose sizes a column TTL changed does not match the others of its `Nested` table in `nested_arrays_of_part`.
    void checkResizedArrays(const Block & block, const Names & resized_arrays) const;

    LoggerPtr log;
};

}
