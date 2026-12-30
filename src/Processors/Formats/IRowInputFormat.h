#pragma once

#include <string>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn_fwd.h>
#include <Core/BlockMissingValues.h>
#include <Processors/Formats/IInputFormat.h>
#include <QueryPipeline/SizeLimits.h>
#include <Poco/Timespan.h>
#include <DataTypes/Serializations/SerializationInfo.h>

class Stopwatch;

namespace DB
{

/// Contains extra information about read data.
struct RowReadExtension
{
    /// IRowInputFormat::read output. It contains non zero for columns that actually read from the source and zero otherwise.
    /// It's used to attach defaults for partially filled rows.
    VectorWithMemoryTracking<UInt8> read_columns;
};

/// How often a row loop asks whether the query was cancelled. One `read` can parse a whole insert
/// block, so cancellation must be observed inside it. Shared with `ValuesBlockInputFormat::read`.
static constexpr size_t CANCELLATION_CHECK_PERIOD_ROWS = 8192;

/// Common parameters for generating blocks.
struct RowInputFormatParams
{
    size_t max_block_size_rows = 0;
    size_t max_block_size_bytes = 0;
    size_t min_block_size_rows = 0;
    size_t min_block_size_bytes = 0;
    size_t max_block_wait_ms = 0;
    UInt64 allow_errors_num = 0;
    Float64 allow_errors_ratio = 0;
    bool connection_handling = false;

    Poco::Timespan max_execution_time = 0;
    OverflowMode timeout_overflow_mode = OverflowMode::THROW;
};

bool checkTimeLimit(const RowInputFormatParams & params, const Stopwatch & stopwatch);

/// Row oriented input format: reads data row by row.
class IRowInputFormat : public IInputFormat
{
public:
    using Params = RowInputFormatParams;

    IRowInputFormat(SharedHeader header, ReadBuffer & in_, Params params_);

    Chunk read() override;

    void resetParser() override;

protected:
    /** Read next row and append it to the columns.
      * If no more rows - return false.
      */
    virtual bool readRow(MutableColumns & columns, RowReadExtension & extra) = 0;

    struct ReadRowsResult
    {
        /// If it is zero, the next row has to be read with `readRow`: it can be the end of the data,
        /// a row that is not entirely in the buffer, or a row with an error.
        size_t rows = 0;
        /// The number of the next rows to read with `readRow` before `readRows` is called again. A format asks for it
        /// when its batches end before they are full, to bound the work that is lost on them and on the calls in vain.
        size_t rows_to_read_one_by_one = 0;
    };

    /** Read several next rows at once and append them to the columns, if the format can do it faster
      * than `readRow` does it for every row. The result must be the same as with `readRow`.
      * Reads at most `max_rows` rows; the sum of `byteSizeAt` of the appended values is less than `max_bytes`.
      * The values that were replaced with defaults are recorded in `missing_values`.
      */
    virtual ReadRowsResult readRows(MutableColumns & /*columns*/, size_t /*max_rows*/, size_t /*max_bytes*/, BlockMissingValues & /*missing_values*/) { return {}; }

    /// Whether `readRows` can read the rows of the format with its settings.
    /// If it cannot, the rows are read only with `readRow`, with no other work per row.
    virtual bool supportsReadRows() const { return false; }

    /// Count some rows. Called in a loop until it returns 0, and the return values are added up.
    /// `max_block_size` is the recommended number of rows after which to stop, if the implementation
    /// involves scanning the data. If the implementation just takes the count from metadata,
    /// `max_block_size` can be ignored.
    virtual size_t countRows(size_t max_block_size);
    virtual bool supportsCountRows() const { return false; }
    virtual bool supportsCustomSerializations() const { return false; }

    virtual void readPrefix() {}                /// delimiter before begin of result
    virtual void readSuffix() {}                /// delimiter after end of result

    /// Under parallel parsing, only the first segment normally has the prefix (e.g. the `CSVWithNames`
    /// header): later segments start with `total_rows` set by `setRowsReadBefore` and skip `readPrefix`.
    /// A format whose segmentation engine repeats the prefix in every segment returns true here, so
    /// `readPrefix` is called once per segment.
    virtual bool everySegmentHasPrefix() const { return false; }

    /// Skip data until next row.
    /// This is intended for text streams, that allow skipping of errors.
    /// By default - throws not implemented exception.
    virtual bool allowSyncAfterError() const { return false; }
    virtual void syncAfterError();

    /// In case of parse error, try to roll back and parse last one or two rows very carefully
    ///  and collect as much as possible diagnostic information about error.
    /// If not implemented, returns empty string.
    virtual std::string getDiagnosticInfo() { return {}; }
    /// Get diagnostic info and raw data for a row
    virtual std::pair<std::string, std::string> getDiagnosticAndRawData() { return std::make_pair("", ""); }

    void logError();

    const BlockMissingValues * getMissingValues() const override { return &block_missing_values; }

    size_t getRowNum() const { return total_rows; }

    /// `total_rows` is incremented for the failing row before a parse error propagates (the same
    /// counter produces the "(at row N)" part of the message), so at that point it is the 1-based
    /// number of the row the parser had reached. An error thrown before any row was read (e.g. from
    /// a header in readPrefix) reports the first row, so the diagnostic may sample at least one row.
    [[nodiscard]] std::optional<size_t> getRowsReachedOnParseError() const override { return std::max<size_t>(getDataRowNum(), 1); }

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

    size_t getNumSkippedRowsWithErrors() const override { return num_errors; }

    void setRowsReadBefore(size_t rows) override { total_rows = rows; }
    void setHeaderRowsReadBefore(size_t rows) override { header_rows_read_before = rows; }
    void setSerializationHints(const SerializationInfoByName & hints) override;

    Serializations serializations;

private:
    struct BatchOfBlock
    {
        size_t rows = 0;
        /// The sum of `byteSizeAt` of the values of the rows, if it is needed.
        size_t bytes = 0;
    };

    /// Reads the next rows of a block with `readRows`, if there are `rows` rows of `total_bytes` bytes in it.
    BatchOfBlock readBatchOfBlock(MutableColumns & columns, size_t rows, size_t total_bytes, bool need_total_bytes);

    Params params;

    size_t total_rows = 0;
    /// See setHeaderRowsReadBefore.
    size_t header_rows_read_before = 0;

    /// The number of the current row among the data rows, excluding the header rows counted in `total_rows`.
    [[nodiscard]] size_t getDataRowNum() const { return total_rows - std::min(header_rows_read_before, total_rows); }
    size_t num_errors = 0;
    bool prefix_read = false;
    /// What the last call of `readRows` asked for, see `ReadRowsResult`.
    size_t rows_to_read_one_by_one = 0;

    BlockMissingValues block_missing_values;
    size_t approx_bytes_read_for_chunk = 0;
    bool got_connection_exception = false;
};

}
