#pragma once

#include <Storages/MergeTree/IMergeTreeDataPart.h>

namespace DB
{

/// Calculates the compressed size of each column of a Compact part from its marks, fed in the order of the marks file: the bytes
/// from the offset of a mark to the next larger offset belong to the column of that mark. If a column starts inside a compressed
/// block of another column, or the sizes do not add up to the size of the data file, the sizes are unknown.
class CompactPartColumnSizesFromMarks
{
public:
    explicit CompactPartColumnSizesFromMarks(size_t num_columns);

    /// `column` is the position of the column of the mark, `std::nullopt` if it is unknown.
    void addMark(std::optional<size_t> column, UInt64 offset_in_compressed_file, UInt64 offset_in_decompressed_block);

    /// The sizes in the order of the column positions, empty if they are unknown.
    std::vector<UInt64> finish(UInt64 data_file_size);

private:
    std::vector<UInt64> sizes;
    std::optional<size_t> current_column;
    UInt64 current_offset = 0;
    bool has_marks = false;
    bool shares_blocks = false;
};

/** In compact format all columns are stored in one file (`data.bin`).
  * Data is split in granules and columns are serialized sequentially in one granule.
  * Granules are written one by one in data file.
  * Marks are also stored in single file (`data.mrk3`).
  * In compact format one mark is an array of marks for every column and a number of rows in granule.
  * Format of other data part files is not changed.
  * It's considered to store only small parts in compact format (up to 10M).
  * NOTE: New Compact parts aren't created for tables with non-adaptive granularity (a Compact
  *       part is always adaptive), but an existing Compact part can still be loaded by such a table.
  * NOTE: In compact part the uncompressed size of a single column is unknown. Its compressed size is known only if
  *       every column starts a new compressed block (always so with `compress_per_column_in_compact_parts`).
  */
class MergeTreeDataPartCompact : public IMergeTreeDataPart
{
public:
    static constexpr auto DATA_FILE_NAME = "data";
    static constexpr auto DATA_FILE_NAME_WITH_EXTENSION = "data.bin";

    MergeTreeDataPartCompact(
        const MergeTreeData & storage_,
        const MergeTreeSettings & storage_settings,
        const String & name_,
        const MergeTreePartInfo & info_,
        const MutableDataPartStoragePtr & data_part_storage_,
        const IMergeTreeDataPart * parent_part_,
        PartDirIntent intent);

    Strings getPreferredFileOrder() const override;

    bool isStoredOnReadonlyDisk() const override;

    bool isStoredOnRemoteDisk() const override;

    bool isStoredOnRemoteDiskWithZeroCopySupport() const override;

    bool hasColumnFiles(const NameAndTypePair & column) const override;

    std::optional<time_t> getColumnModificationTime(const String & column_name) const override;

    std::optional<String> getFirstFileNameForColumn(const NameAndTypePair & /* column */) const override { return DATA_FILE_NAME; }

    void loadMarksToCache(const Names & column_names, MarkCache * mark_cache) const override;
    void removeMarksFromCache(MarkCache * mark_cache) const override;

    ~MergeTreeDataPartCompact() override;

    static void loadIndexGranularityImpl(
        MergeTreeIndexGranularityPtr & index_granularity_,
        const MergeTreeIndexGranularityInfo & index_granularity_info_,
        size_t marks_per_granule,
        const IDataPartStorage & data_part_storage_,
        const MergeTreeSettings & storage_settings,
        const std::vector<std::optional<size_t>> * column_of_mark = nullptr,
        CompactPartColumnSizesFromMarks * column_sizes = nullptr);

    /// Sets the compressed sizes of the columns calculated by the writer of the part.
    void setColumnCompressedSizes(const std::vector<std::pair<String, UInt64>> & sizes);
    /// Takes the compressed sizes of the columns of `source`, whose data files this part has.
    void copyColumnCompressedSizes(const MergeTreeDataPartCompact & source);

protected:
    void doCheckConsistency(bool require_part_metadata) const override;

    /// Not listed by `calculateEachColumnSizes`, so `getColumnSizes` still has none of them.
    ColumnSize getUnlistedColumnSize(const String & column_name) const override;

    /// A subcolumn of a Compact part is charged the compressed size of its column.
    std::vector<ColumnSize> calculateSubcolumnSizes(const NamesAndTypesList & subcolumns) const override;

private:
     /// Loads marks index granularity into memory
     void loadIndexGranularity() override;

     /// Only the total size: the compressed sizes of the columns are served by `getUnlistedColumnSize`.
     void calculateEachColumnSizes(ColumnSizeByName & each_columns_size, ColumnSize & total_size) const override;

     /// The position of the column of each mark of a granule, empty if the columns do not match the marks.
     std::vector<std::optional<size_t>> getColumnOfEachMark() const;

     /// In the order of `getColumns`, empty if unknown. Set before the part is used and not changed after.
     std::vector<UInt64> column_compressed_sizes;
};

}
