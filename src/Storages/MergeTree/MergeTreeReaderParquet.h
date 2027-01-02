#pragma once

#include "config.h"

#if USE_PARQUET

#include <Storages/MergeTree/IMergeTreeReader.h>
#include <IO/ReadBufferFromFileBase.h>

namespace DB
{

namespace Parquet
{
struct Reader;
struct ColumnsCacheOptions;
struct FileFooter;
struct SharedFileColumnChunks;
}

/// Reads data parts in Parquet format. See `MergeTreeDataPartParquet`.
///
/// The granules of such parts are the row groups of the Parquet file, which are usually large,
/// so the reader can read a part of a row group and continue reading it on the next call.
class MergeTreeReaderParquet : public IMergeTreeReader
{
public:
    MergeTreeReaderParquet(
        MergeTreeDataPartInfoForReaderPtr data_part_info_for_read_,
        NamesAndTypesList columns_,
        const VirtualFields & virtual_fields_,
        const StorageSnapshotPtr & storage_snapshot_,
        const MergeTreeSettingsPtr & storage_settings_,
        UncompressedCache * uncompressed_cache_,
        ColumnsCache * columns_cache_,
        MarkCache * mark_cache_,
        MarkRanges mark_ranges_,
        MergeTreeReaderSettings settings_,
        ValueSizeMap avg_value_size_hints_,
        const ReadBufferFromFileBase::ProfileCallback & profile_callback_);

    ~MergeTreeReaderParquet() override;

    size_t readRows(size_t from_mark, size_t current_range_last_mark,
                    bool continue_reading, size_t max_rows_to_read,
                    MutableColumns & res_columns, Columns & shared_columns) override;

    bool canReadIncompleteGranules() const override { return true; }

    void updateAllMarkRanges(const MarkRanges & ranges) override;

    /// The data of a Parquet file is not in compressed blocks: what is registered is the ranges of the column chunks
    /// that the reader loads from the file. A column chunk is loaded as a whole when its row group is started.
    void registerReadRanges() override;

    /// A column of the part that a reader reads from the file, see `getColumnsReadFromFile`.
    struct ColumnReadFromFile
    {
        String name;
        /// The column is stored in the binary format of ClickHouse (see `MergeTreeDataPartWriterParquet::canStoreTypeInParquet`),
        /// so it is read, and written to the columns cache, as a column of strings.
        bool binary = false;
    };
    using ColumnsReadFromFile = std::vector<ColumnReadFromFile>;

    /// The columns of the part, which a reader of `columns` reads from the file. Such a column is read, and written
    /// to the columns cache, as a whole, whichever of its subcolumns are requested, so it is what a read is charged
    /// for in the estimate of the writes to the columns cache, and what the size of a read task is calculated from.
    ///
    /// The columns are resolved by the reader itself, so the estimates cannot diverge from what is read: it accounts
    /// for the pending renames (including the renames of the elements of `Nested`), the subcolumns (including
    /// the dynamic ones, e.g. the paths of `JSON`), the columns dropped by pending mutations, and the columns read
    /// for the offsets of the missing elements of `Nested`. Nothing is read from the part.
    [[nodiscard]] static ColumnsReadFromFile getColumnsReadFromFile(
        MergeTreeDataPartInfoForReaderPtr data_part_info_for_read_,
        NamesAndTypesList columns_,
        const StorageSnapshotPtr & storage_snapshot_,
        const MergeTreeSettingsPtr & storage_settings_,
        MergeTreeReaderSettings settings_);

private:
    /// How to obtain the requested column (an element of `columns_to_read`) from the columns read from the file.
    struct RequestedColumn
    {
        /// Position of the column read from the file in `sample_block`. Unset if the column is missing in the part.
        std::optional<size_t> position_in_sample_block;
        /// If set, the requested column is a subcolumn of the column read from the file.
        std::optional<String> subcolumn_name;
        /// Only the array offsets of the column read from the file are needed (for a missing column of `Nested`).
        bool only_offsets = false;
    };

    /// A column of the part, which is read from the file.
    struct ColumnInFile
    {
        NameAndTypePair column_in_part;
        size_t position_in_part = 0;
        /// The values are stored in the ClickHouse binary format.
        bool binary = false;
    };

    /// The state of reading the file. It is created anew when the reader has to go back to a row group
    /// that was already read, because the decoder of a column chunk can only move forward.
    struct State;

    void fillColumns();
    void findColumnForOffsetsOfMissingNested(size_t pos, std::optional<size_t> & position_in_part);
    size_t addColumnInFile(const NameAndTypePair & column_in_part, size_t position_in_part);

    /// Null if the columns cache is not used.
    std::shared_ptr<const Parquet::ColumnsCacheOptions> getColumnsCacheOptions();

    void initState();
    void seek(size_t row_group);
    void finishRowGroup(size_t row_group);
    /// Decodes rows [start_row, start_row + num_rows) of the row group and appends them to `res_columns`.
    void readRowsFromRowGroup(size_t row_group, size_t start_row, size_t num_rows, MutableColumns & res_columns);
    /// Decodes rows [start_row, start_row + num_rows) of the row group, returns the columns as in the file.
    Columns decodeRows(size_t row_group, size_t start_row, size_t num_rows);
    /// Appends rows [start, start + num_rows) of the columns as in the file to `res_columns`.
    void appendRows(const Columns & columns_from_file, size_t start, size_t num_rows, MutableColumns & res_columns);

    ReadBufferFromFileBase::ProfileCallback profile_callback;

    std::vector<RequestedColumn> requested_columns;
    std::vector<ColumnInFile> columns_in_file;

    /// The columns read by the Parquet reader, with names as in the file and with the types of the part
    /// (or `String` for the columns stored in binary format).
    Block sample_block;

    std::unique_ptr<State> state;

    /// The footer of the file and its column chunks parsed so far. Unlike the state, they are immutable and do not
    /// depend on the mark ranges, so they are kept for the next states: otherwise every task would read the footer
    /// and parse the column chunks of all row groups again when `ParquetMetadataCache` is disabled or does not
    /// retain the entry, and the time to create a state would grow with the size of the part.
    std::shared_ptr<const Parquet::FileFooter> file_footer;
    std::shared_ptr<Parquet::SharedFileColumnChunks> file_column_chunks;

    /// The ranges of the column chunks loaded from the data file since the last `registerReadRanges`.
    /// Its file key is set at the first flush.
    ReadRangesRegistry::FileRanges ranges_read;

    /// The invalidation generation of the columns cache, captured when the first state is created. The state is
    /// created anew for the next task or a backward seek, and the writes of all states are checked against this
    /// generation, like the writes of the other readers (see `IMergeTreeReader::cache_table_generation`): otherwise
    /// a reader that began before `SYSTEM DROP COLUMNS CACHE` would repopulate the cache from its next state.
    std::optional<UInt64> columns_cache_generation;
};

}

#endif
