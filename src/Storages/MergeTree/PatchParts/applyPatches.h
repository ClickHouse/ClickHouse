#pragma once
#include <Storages/MergeTree/PatchParts/PatchPartInfo.h>
#include <Storages/MergeTree/PatchParts/PatchJoinCache.h>
#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <Core/Block.h>
#include <Core/Names.h>

namespace DB
{

struct KeyDescription;

/// Represents a patch that can be applied to the result block to update the data.
struct PatchIndices
{
    /// Blocks with data from patch parts.
    Blocks patch_blocks;
    /// Index of row to update in the result block.
    PaddedPODArray<UInt64> result_row_indices;
    /// Index of patch block to take the updated row from.
    PaddedPODArray<UInt64> patch_block_indices;
    /// Index of row in patch block to take the updated row from.
    PaddedPODArray<UInt64> patch_row_indices;

    [[nodiscard]] bool empty() const { return patch_blocks.empty(); }
    [[nodiscard]] size_t getNumSources() const { return patch_blocks.size(); }

    [[nodiscard]] size_t getNumRows() const
    {
        chassert(result_row_indices.size() == patch_row_indices.size());
        return result_row_indices.size();
    }
};

using PatchIndicesPtr = std::shared_ptr<const PatchIndices>;
using PatchesIndices = std::vector<PatchIndicesPtr>;

struct PatchReadResult
{
    virtual ~PatchReadResult() = default;
    [[nodiscard]] virtual bool empty() const = 0;
};

using PatchReadResultPtr = std::shared_ptr<const PatchReadResult>;

struct PatchMergeReadResult : public PatchReadResult
{
    Block block;
    /// Offsets of the source part covered by the read range. Not set if the range has no rows of that part.
    std::optional<UInt64> min_part_offset;
    std::optional<UInt64> max_part_offset;

    [[nodiscard]] bool empty() const override { return block.rows() == 0; }
};

struct PatchJoinReadResult : public PatchReadResult
{
    PatchJoinCache::Entries entries;

    [[nodiscard]] bool empty() const override { return entries.empty(); }
};

/// v2 patch-read result. Sort-key result columns are materialized on `block` by the reader.
struct PatchMergeOnKeyReadResult : public PatchReadResult
{
    Block block;

    [[nodiscard]] bool empty() const override { return block.rows() == 0; }
};

/// A read result of a patch part with the set of result-block columns updated from it.
struct PatchReadResultToApply
{
    PatchPartInfoForReader patch;
    PatchReadResultPtr read_result;
    Names updated_columns;
};

/// Builds patches of all modes from patch read results and applies them to result_block.
/// Patches updating the same set of columns are combined and applied together.
/// `key_columns` supplies the sorting key columns used for MergeOnKey key comparisons.
/// If `patched_columns` is set, the names of the columns of `result_block` in which
/// at least one row was updated are added to it.
void applyPatchesToBlock(
    Block & result_block,
    Block & versions_block,
    const Block & key_columns,
    const std::vector<PatchReadResultToApply> & patch_read_results,
    UInt64 source_data_version,
    const String & part_name,
    NameSet * patched_columns = nullptr);

/// Helpers defined in applyPatches.cpp, shared with the legacy formats (applyPatchesLegacy.cpp).
PaddedSpan<const UInt64> getColumnUInt64Data(const Block & block, const String & column_name);
PaddedPODArray<UInt64> & getColumnUInt64Data(Block & block, const String & column_name);
bool canApplyPatchInplace(const IColumn & column);
/// The name of the column of a versions block with the data versions of `column_name`.
String getDataVersionColumnName(const String & column_name);
IColumn::Versions & addDataVersionForColumn(Block & block, const String & column_name, UInt64 num_rows, UInt64 data_version);
/// If `updated_columns` is set, the header has only these columns.
Block getUpdatedHeader(const PatchesIndices & patches, const NameSet * updated_columns = nullptr);
/// Adds to `patched_columns` the columns of `result_block` with data that `patches` update in at least one row.
/// If `updated_columns` is set, only these columns are considered, as in `getUpdatedHeader`.
void addPatchedColumns(const Block & result_block, const PatchesIndices & patches, NameSet & patched_columns, const NameSet * updated_columns = nullptr);

/// Applies each patch as-is, without combining row indices across patches.
/// Patches may have multiple source blocks (e.g. built by applyPatchesMergeOnKey).
void applyPatchesIndices(
    Block & result_block,
    Block & versions_block,
    const PatchesIndices & patches,
    const Block & updated_header,
    UInt64 source_data_version);

}
