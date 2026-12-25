#pragma once
#include <functional>
#include <optional>
#include <Storages/MergeTree/MarkRange.h>

namespace DB
{

class Block;

enum class MergeTreeIndexGranularityType
{
    ADAPTIVE = 0,
    CONSTANT = 1,
};

/// Class that contains information about index granularity in rows of IMergeTreeDataPart
class MergeTreeIndexGranularity
{
protected:
    virtual void writeDataImpl(WriteBuffer & out) const = 0;
    virtual void readDataImpl(ReadBuffer & in) = 0;

public:
    friend std::shared_ptr<MergeTreeIndexGranularity> readIndexGranularity(ReadBuffer & in);
    friend void writeIndexGranularity(std::shared_ptr<MergeTreeIndexGranularity> index_granularity, WriteBuffer & out);

    MergeTreeIndexGranularity() = default;
    MergeTreeIndexGranularity(const MergeTreeIndexGranularity &) = default;
    MergeTreeIndexGranularity & operator=(const MergeTreeIndexGranularity &) = default;
    virtual ~MergeTreeIndexGranularity() = default;

    [[nodiscard]] virtual MergeTreeIndexGranularityType getType() const = 0;

    /// Returns granularity if it is constant for whole part (except last granule).
    [[nodiscard]] virtual std::optional<size_t> getConstantGranularity() const = 0;
    /// Return count of rows between marks
    [[nodiscard]] virtual size_t getRowsCountInRange(size_t begin, size_t end) const = 0;
    /// Return count of rows between marks
    [[nodiscard]] size_t getRowsCountInRange(const MarkRange & range) const;
    /// Return sum of rows between all ranges
    [[nodiscard]] size_t getRowsCountInRanges(const MarkRanges & ranges) const;

    /// Return number of marks, starting from `from_marks` that contain `number_of_rows`
    [[nodiscard]] virtual size_t countMarksForRows(size_t from_mark, size_t number_of_rows) const = 0;

    /// Return number of rows, starting from `from_mark`, that contains amount of `number_of_rows`
    /// and possible some offset_in_rows from `from_mark`
    ///                                     1    2  <- answer
    /// |-----|---------------------------|----|----|
    ///       ^------------------------^-----------^
    ////  from_mark  offset_in_rows    number_of_rows
    [[nodiscard]] virtual size_t countRowsForRows(size_t from_mark, size_t number_of_rows, size_t offset_in_rows) const = 0;

    /// Total marks
    [[nodiscard]] virtual size_t getMarksCount() const = 0;
    /// Total rows
    [[nodiscard]] virtual size_t getTotalRows() const = 0;

    /// Total number marks without final mark if it exists
    [[nodiscard]] size_t getMarksCountWithoutFinal() const;

    /// Rows after mark to next mark
    [[nodiscard]] virtual size_t getMarkRows(size_t mark_index) const = 0;

    /// Return amount of rows before mark
    [[nodiscard]] size_t getMarkStartingRow(size_t mark_index) const;

    /// Return the mark associated with the target row offset.
    [[nodiscard]] virtual MarkRange getMarkRangeForRowOffset(size_t row_offset) const = 0;

    /// Amount of rows after last mark
    [[nodiscard]] size_t getLastMarkRows() const;

    /// Amount of rows after last non-final mark
    [[nodiscard]] size_t getLastNonFinalMarkRows() const;

    [[nodiscard]] virtual bool hasFinalMark() const = 0;
    [[nodiscard]] bool empty() const { return getMarksCount() == 0; }

    /// Add new mark with rows_count.
    virtual void appendMark(size_t rows_count) = 0;

    /// Sets last mark equal to rows_count.
    virtual void adjustLastMark(size_t rows_count) = 0;
    void addRowsToLastMark(size_t rows_count);
    [[nodiscard]] size_t getMarksCountForSkipIndex(size_t skip_index_granularity) const;

    [[nodiscard]] virtual uint64_t getBytesSize() const = 0;
    [[nodiscard]] virtual uint64_t getBytesAllocated() const = 0;

    /// Possibly optimizes values in memory (for example, to constant value).
    /// Returns new optimized index granularity structure or nullptr if no optimization is not applicable.
    virtual std::shared_ptr<MergeTreeIndexGranularity> optimize() = 0;
    [[nodiscard]] virtual std::string describe() const = 0;

    /// Deep-copy, so a written part's granularity can be re-homed into the dedicated MergeTree arena.
    [[nodiscard]] virtual std::shared_ptr<MergeTreeIndexGranularity> clone() const = 0;
};

using MergeTreeIndexGranularityPtr = std::shared_ptr<MergeTreeIndexGranularity>;

size_t computeIndexGranularity(
    size_t rows,
    size_t bytes_uncompressed,
    size_t index_granularity_bytes,
    size_t fixed_index_granularity_rows,
    bool blocks_are_granules,
    bool can_use_adaptive_index_granularity);

/// the marks a writer appends for a block, the first `index_offset` rows go into the mark left open
/// a wide part keeps its last mark open, a compact part closes it
void fillIndexGranularityForWidePart(
    MergeTreeIndexGranularity & index_granularity, size_t index_offset, size_t index_granularity_for_block, size_t rows_in_block);
void fillIndexGranularityForCompactPart(
    MergeTreeIndexGranularity & index_granularity, size_t index_offset, size_t index_granularity_for_block, size_t rows_in_block);

/// The rows of the previous blocks that wait in the last row group of a part in Parquet format, which is not full yet,
/// and their size as it is counted for the limit on the size of a row group.
struct ParquetRowGroupsFilling
{
    size_t open_rows = 0;
    double open_bytes = 0;
};

/// The marks a writer appends for a block of a part in Parquet format, where the granules are the row groups of the file.
/// A row group has at most `max_rows` rows, and at most `max_bytes` bytes if every row of the block takes `bytes_per_row`
/// (zero `max_bytes` means no limit for bytes), but at least one row. A row group that the block does not fill is left
/// open: it is completed by the next blocks, whose rows can have another size, so it takes as many of their rows as fit
/// into what is left of the limits. So all the row groups are full, except the last one of the part.
void fillIndexGranularityForParquetPart(
    MergeTreeIndexGranularity & index_granularity,
    ParquetRowGroupsFilling & filling,
    size_t rows_in_block,
    double bytes_per_row,
    size_t max_rows,
    size_t max_bytes);

/// Uncompressed size of the block as it will be written into a data part, used to choose the index
/// granularity against index_granularity_bytes. Equal to Block::bytes() except for AggregateFunction
/// state columns, whose true size Block::bytes() cannot report (their states live in shared arenas
/// that ColumnAggregateFunction::byteSize() intentionally does not count).
size_t getBlockSizeForGranularity(const Block & block);

struct MergeTreeSettings;
struct MergeTreeIndexGranularityInfo;

/// get_bytes_uncompressed is called only when the constant-granularity path uses the size, since
/// its sources are costly: the block size serializes AggregateFunction states, the size of the
/// source parts of a merge reads their prefixes.
MergeTreeIndexGranularityPtr createMergeTreeIndexGranularity(
    size_t rows,
    const std::function<size_t()> & get_bytes_uncompressed,
    const MergeTreeSettings & settings,
    const MergeTreeIndexGranularityInfo & info,
    bool blocks_are_granules);

/// Overload for the write path, sized by getBlockSizeForGranularity.
MergeTreeIndexGranularityPtr createMergeTreeIndexGranularity(
    const Block & block,
    const MergeTreeSettings & settings,
    const MergeTreeIndexGranularityInfo & info,
    bool blocks_are_granules);

MergeTreeIndexGranularityPtr readIndexGranularity(ReadBuffer & in);
void writeIndexGranularity(MergeTreeIndexGranularityPtr index_granularity, WriteBuffer & out);

}
