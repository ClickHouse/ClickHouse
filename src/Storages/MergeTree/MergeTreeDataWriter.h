#pragma once

#include <Core/Block.h>

#include <IO/WriteBufferFromFile.h>
#include <Compression/CompressedWriteBuffer.h>


#include <Interpreters/sortBlock.h>

#include <Processors/Chunk.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergedBlockOutputStream.h>
#include <Storages/MergeTree/InsertBlockInfo.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>


namespace DB
{

class DeduplicationInfo;
using DeduplicationInfoPtr = std::shared_ptr<DeduplicationInfo>;
enum class UniqueKeyConflictAction : uint8_t;

void buildScatterSelector(
    const ColumnRawPtrs & columns,
    PODArray<size_t> & partition_num_to_first_row,
    IColumn::Selector & selector,
    size_t max_parts,
    ContextPtr context);

struct MergeTreeTemporaryPart
{
    /// temporary_directory_lock must be declared before part, because members are destroyed
    /// in reverse declaration order. The part destructor removes the temporary directory on disk
    /// (via removeIfNeeded), and this must happen while the lock is still held. Otherwise,
    /// ReplicatedMergeTreeCleanupThread can race: it checks temporary_parts, finds the name
    /// already unregistered, and removes the directory before the part destructor gets to it.
    scope_guard temporary_directory_lock;

    MergeTreeData::MutableDataPartPtr part;

    /// UNIQUE KEY tables only: the key index until `finalize`. Declared after `part`, as it refers to the part's storage.
    std::unique_ptr<SSTIndexWriter> unique_key_index_writer;

    struct Stream
    {
        std::unique_ptr<MergedBlockOutputStream> stream;
        MergedBlockOutputStream::Finalizer finalizer;
        /// Projection whose part this stream wrote; empty when it wrote `part` itself.
        String projection_name = {};
    };

    std::vector<Stream> streams;

    /// Marks of a projection whose stream was finalized, and released, before prewarmCaches() runs.
    struct ProjectionMarks
    {
        String projection_name;
        PlainMarksByName marks;
        PlainMarksByName index_marks;
    };

    std::vector<ProjectionMarks> released_projection_marks;

    /// UNIQUE KEY tables only: part row `i` was written from block row `sort_permutation[i]`.
    /// Empty when the part keeps the block's row order.
    IColumn::Permutation sort_permutation;
    /// UNIQUE KEY tables only: the conflict action read once for both the keys the block repeats and the commit's conflicts.
    UniqueKeyConflictAction unique_key_conflict_action{};

    void cancel();
    void finalize();
    void prewarmCaches();
};

using MergeTreeTemporaryPartPtr = std::unique_ptr<MergeTreeTemporaryPart>;
using BlocksWithPartition = std::vector<BlockWithPartition>;

/** Writes new parts of data to the merge tree.
  */
class MergeTreeDataWriter
{
public:
    explicit MergeTreeDataWriter(MergeTreeData & data_)
        : data(data_)
        , log(getLogger(data.getLogName() + " (Writer)"))
    {
    }

    /** Split the block to blocks, each of them must be written as separate part.
      *  (split rows by partition)
      * Works deterministically: if same block was passed, function will return same result in same order.
      * When out_selector is set, it receives the row -> partition-index mapping (empty when the block
      * is not split, i.e. a single resulting partition). Deduplication needs it to attribute each
      * source row to the partition it landed in.
      */
    static BlocksWithPartition splitBlockIntoParts(
        Block && block,
        size_t max_parts,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        IColumn::Selector * out_selector = nullptr);

    /// This structure contains not completely written temporary part.
    /// Some writes may happen asynchronously, e.g. for blob storages.
    /// You should call finalize() to wait until all data is written.

    /** All rows must correspond to same partition.
      * Returns part with unique name starting with 'tmp_', yet not added to MergeTreeData.
      * `may_have_leftover`: see `MergeTreeData::claimTemporaryPartDirectory`.
      * `defer_fsync`: do not fsync the part files even if `fsync_after_insert` is enabled,
      * because the caller will fsync them later, before acknowledging the insert.
      * `txn`, when set, stamps the part's `creation_tid` instead of the context's transaction: an
      * INSERT commits each partition under its own, and for `INSERT ... SELECT` the context's is the SELECT's.
      */
    MergeTreeTemporaryPartPtr writeTempPart(
        BlockWithPartition & block,
        StorageMetadataPtr metadata_snapshot,
        ContextPtr context,
        bool may_have_leftover = true,
        bool defer_fsync = false,
        const MergeTreeTransactionPtr & txn = nullptr);

    MergeTreeTemporaryPartPtr writeTempPatchPart(
        BlockWithPartition & block,
        StorageMetadataPtr metadata_snapshot,
        String partition_id,
        PatchPartIndex patch_part_index,
        ContextPtr context,
        bool may_have_leftover = true);

    [[nodiscard]] MergeTreeData::MergingParams::Mode getMergingMode() const
    {
        return data.merging_params.mode;
    }

    /// For insertion.
    /// `compression_codec` is the codec chosen for the parent part; the projection inherits it so
    /// that a projection of a large (`ZSTD(3)`) part is not always written with `LZ4`.
    static MergeTreeTemporaryPartPtr writeProjectionPart(
        const MergeTreeData & data,
        Block block,
        const ProjectionDescription & projection,
        IMergeTreeDataPart * parent_part,
        CompressionCodecPtr compression_codec,
        bool merge_is_needed,
        ContextPtr context);

    /// For mutation: MATERIALIZE PROJECTION, and for rebuilding a projection during a merge.
    /// `compression_codec` is the codec chosen for the parent part; see `writeProjectionPart`.
    /// `base_data_settings`, when set, replaces the live table settings: a merge freezes the settings it
    /// runs with at selection time (when it prices its memory reservation), and the projection writer must
    /// observe the same snapshot - a concurrent `ALTER ... MODIFY SETTING` of `max_compress_block_size`,
    /// the wide-part thresholds or `materialize_skip_indexes_on_merge` would otherwise make this writer
    /// allocate buffers the reservation did not price. The projection's own `WITH SETTINGS` are applied on
    /// top of that snapshot, exactly as they are applied to the live settings.
    static MergeTreeTemporaryPartPtr writeTempProjectionPart(
        const MergeTreeData & data,
        Block block,
        const ProjectionDescription & projection,
        IMergeTreeDataPart * parent_part,
        CompressionCodecPtr compression_codec,
        size_t block_num,
        bool use_selected_codec,
        bool is_explicit_recompression,
        ContextPtr context,
        const MergeTreeSettingsPtr & base_data_settings = {});

    static Block mergeBlock(
        Block && block,
        const StorageMetadataPtr & metadata_snapshot,
        const SortDescription & sort_description_by_names,
        IColumn::Permutation *& permutation,
        const MergeTreeData::MergingParams & merging_params);

private:
    MergeTreeTemporaryPartPtr writeTempPartImpl(
        BlockWithPartition & block_with_partition,
        StorageMetadataPtr metadata_snapshot,
        String partition_id,
        std::optional<PatchPartIndex> patch_part_index,
        ContextPtr context,
        UInt64 block_number,
        bool may_have_leftover,
        bool defer_fsync,
        const MergeTreeTransactionPtr & txn = nullptr);

    /// `is_insert` tells whether the parent part is created by an insert.
    static MergeTreeTemporaryPartPtr writeProjectionPartImpl(
        const String & part_name,
        bool is_temp,
        bool is_insert,
        IMergeTreeDataPart * parent_part,
        const MergeTreeData & data,
        Block block,
        const ProjectionDescription & projection,
        CompressionCodecPtr compression_codec,
        MergeTreeIndices indices,
        const WriteSettings & write_settings,
        bool merge_is_needed,
        bool try_adaptive_codec,
        bool use_selected_codec,
        ContextPtr context,
        const MergeTreeSettingsPtr & base_data_settings);

    MergeTreeData & data;
    LoggerPtr log;
};

}
