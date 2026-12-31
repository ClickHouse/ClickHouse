#pragma once

#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Interpreters/ExpressionActionsSettings.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Storages/MergeTree/MergeTreeRangeReader.h>

#include <algorithm>


namespace DB
{

struct MergeTreeReaderSettings;
class IMergeTreeDataPartInfoForReader;
struct IMergeTreeIndex;

/// Adds to `subcolumn_sources` the subcolumns extracted from another column, see `getSubcolumnPrefixInPart`.
/// `add_column_for_rows_count`: if the part has none of the columns, add another one, to know the number of rows.
NameSet injectRequiredColumns(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const IndexReadTasks & index_read_tasks,
    bool with_subcolumns,
    Names & columns,
    SubcolumnSources * subcolumn_sources = nullptr,
    bool add_column_for_rows_count = true);

/// How the subcolumn `column_in_storage` is read from the part, see `getConvertibleSubcolumnPrefix`. Nothing for a column, or for a
/// subcolumn of a column the part does not have.
std::optional<ConvertibleSubcolumnPrefix> getSubcolumnPrefixInPart(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const AlterConversionsPtr & alter_conversions,
    const NameAndTypePair & column_in_storage,
    bool share_nested,
    std::optional<size_t> max_prefix_size = {});

/// The column that the subcolumn `column_in_storage` is extracted from when `prefix` is not the whole subcolumn: the subcolumn of
/// the prefix, or the whole column.
String getSubcolumnSourceName(
    const StorageSnapshotPtr & storage_snapshot,
    const GetColumnsOptions & options,
    const NameAndTypePair & column_in_storage,
    const ConvertibleSubcolumnPrefix & prefix);

/// The size of the prefix of the subcolumn name that `source_name` is, see `getSubcolumnSourceName`.
size_t getSubcolumnSourcePrefixSize(const String & source_name, const NameAndTypePair & column_in_storage);

/// Whether the virtual columns of a text index can be read from the index in a part (direct read).
/// Otherwise they are computed by their default expressions from the column data.
///
/// The decision has to be made at two places, and they must agree: `injectRequiredColumns` decides
/// whether to read the columns that the default expressions depend on, and
/// `MergeTreeReadTask::createReaders` decides whether to create the index reader for the step.
/// If the former assumes a direct read and the latter does not, the main reader has to evaluate
/// the default expressions on a block that does not contain the columns they refer to.
bool canReadTextIndexInPart(const IMergeTreeIndex & index, const IMergeTreeDataPartInfoForReader & part_info);

PrewhereExprStepPtr createLightweightDeleteStep(bool remove_filter_column);

/// Makes the subcolumns that a patch part cannot provide as they are extracted from a source in the main part as well, and adds
/// the sources to `columns_to_read`.
void addSourcesOfSubcolumnsForPatches(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    MergeTreeReadTaskColumns & result,
    const StorageSnapshotPtr & storage_snapshot,
    const GetColumnsOptions & options,
    const PatchPartsForReader & patch_parts,
    Names & columns_to_read);

void addPatchPartsColumns(
    MergeTreeReadTaskColumns & result,
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const IndexReadTasks & index_read_tasks,
    const GetColumnsOptions & options,
    const PatchPartsForReader & patch_parts,
    const Names & all_columns_to_read,
    bool has_lightweight_delete);

/// The options with which `getReadTaskColumns` looks up the columns to read.
GetColumnsOptions getReadTaskColumnsOptions(bool with_subcolumns);

MergeTreeReadTaskColumns getReadTaskColumns(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & required_columns,
    const FilterDAGInfoPtr & row_level_filter,
    const PrewhereInfoPtr & prewhere_info,
    const PrewhereExprSteps & mutation_steps,
    const IndexReadTasks & index_read_tasks,
    const ExpressionActionsSettings & actions_settings,
    const MergeTreeReaderSettings & reader_settings,
    bool with_subcolumns);

MergeTreeReadTaskColumns getReadTaskColumnsForMerge(
    const IMergeTreeDataPartInfoForReader & data_part_info_for_reader,
    const StorageSnapshotPtr & storage_snapshot,
    const Names & required_columns,
    const PrewhereExprSteps & mutation_steps);

struct MergeTreeBlockSizePredictor
{
    MergeTreeBlockSizePredictor(
        const MergeTreeDataPartInfoForReaderPtr & data_part_,
        const Names & columns,
        const Block & sample_block,
        const StorageMetadataPtr & metadata_snapshot_,
        bool allow_subcolumns_sizes_calculation);

    /// Reset some values for correct statistics calculating
    void startBlock();

    /// Updates statistic for more accurate prediction
    void update(const Block & sample_block, const Columns & columns, size_t num_rows, double decay = calculateDecay());

    /// Return current block size (after update())
    [[nodiscard]] size_t getBlockSize() const
    {
        return block_size_bytes;
    }

    /// Predicts what number of rows should be read to exhaust byte quota per column
    [[nodiscard]] size_t estimateNumRowsForMaxSizeColumn(size_t bytes_quota) const
    {
        /// Below we calculate the following expression: `bytes_quota / max_size_per_row` and then cast its result to size_t.
        /// The problem is that the conversion to double (`max_size_per_row` is double) can overflow size_t if `bytes_quota` is close to `SIZE_MAX`
        /// and an attempt to convert this value back to size_t will result in undefined behavior.
        /// ATST, if `bytes_quota` is close to `SIZE_MAX`, we can safely ignore it and assume that no limit was set.
        if (static_cast<double>(bytes_quota) >= static_cast<double>(std::numeric_limits<size_t>::max()))
            return 0;

        double max_size_per_row
            = std::max<double>({max_size_per_row_fixed, static_cast<double>(static_cast<UInt64>(1)), max_size_per_row_dynamic});
        return (static_cast<double>(bytes_quota) > static_cast<double>(block_size_rows) * max_size_per_row)
            ? static_cast<size_t>(static_cast<double>(bytes_quota) / max_size_per_row) - block_size_rows
            : 0;
    }

    /// Predicts what number of rows should be read to exhaust byte quota per block
    [[nodiscard]] size_t estimateNumRows(size_t bytes_quota) const
    {
        return (bytes_quota > block_size_bytes)
            ? static_cast<size_t>((bytes_quota - block_size_bytes) / std::max<size_t>(1, static_cast<size_t>(bytes_per_row_current)))
            : 0;
    }

    void updateFilteredRowsRation(size_t rows_was_read, size_t rows_was_filtered, double decay = calculateDecay())
    {
        double alpha = std::pow(1. - decay, rows_was_read);
        double current_ration = static_cast<double>(rows_was_filtered) / std::max(1.0, static_cast<double>(rows_was_read));
        filtered_rows_ratio = current_ration < filtered_rows_ratio
            ? current_ration
            : alpha * filtered_rows_ratio + (1.0 - alpha) * current_ration;
    }

    /// Aggressiveness of bytes_per_row updates. See update() implementation.
    /// After n=NUM_UPDATES_TO_TARGET_WEIGHT updates v_{n} = (1 - TARGET_WEIGHT) * v_{0} + TARGET_WEIGHT * v_{target}
    static constexpr double TARGET_WEIGHT = 0.5;
    static constexpr size_t NUM_UPDATES_TO_TARGET_WEIGHT = 8192;
    static double calculateDecay() { return 1. - std::pow(TARGET_WEIGHT, 1. / NUM_UPDATES_TO_TARGET_WEIGHT); }

protected:
    MergeTreeDataPartInfoForReaderPtr data_part;
    /// Tells a column of the table from a same-named subcolumn of another column of the part.
    StorageMetadataPtr metadata_snapshot;

    struct ColumnInfo
    {
        String name;
        double bytes_per_row_global = 0;
        double bytes_per_row = 0;
        size_t size_bytes = 0;
        /// For subcolumns, the output column may be much smaller than the data actually
        /// read from disk (e.g. a Map subcolumn extracts one key but reads the whole Map).
        /// When set, `bytes_per_row` will not drop below `bytes_per_row_global`.
        bool is_subcolumn = false;
    };

    std::vector<ColumnInfo> dynamic_columns_infos;
    size_t fixed_columns_bytes_per_row = 0;

    double max_size_per_row_fixed = 0;
    double max_size_per_row_dynamic = 0;

    size_t number_of_rows_in_part;

    /// Columns with values of a fixed size that are read from the part, with the size of a value.
    /// Together with the initial `dynamic_columns_infos` this is the estimation of all columns read from the part.
    /// Columns that are read only by `PREWHERE` steps are absent from the result block, so when the estimation
    /// is reinitialized in `update` they are taken from here instead of being dropped.
    std::vector<std::pair<String, size_t>> fixed_columns_from_part;

    bool is_initialized_in_update = false;
    bool allow_subcolumns_sizes_calculation = false;

    void initialize(const Block & sample_block, const Columns & columns, const Names & names, bool from_update = false);

public:

    size_t block_size_bytes = 0;
    size_t block_size_rows = 0;

    /// Total statistics
    double bytes_per_row_current = 0;
    double bytes_per_row_global = 0;

    double filtered_rows_ratio = 0;
};

}
