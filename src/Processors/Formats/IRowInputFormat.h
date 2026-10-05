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

    /// Like `read`, but appends the rows to `columns` (which may already hold rows) instead of
    /// returning a new chunk. Returns the number of appended rows, 0 at the end of input.
    /// Lets a caller that accumulates many small inputs (e.g. one Kafka message each) avoid
    /// creating, filling and copying a chunk per input. Only valid if `supportsReadInto`.
    size_t readInto(MutableColumns & columns);

    /// Whether `readRow` works with columns that already hold rows from earlier inputs, and
    /// the format needs no per-chunk post-processing (e.g. `finalize`) of the columns.
    virtual bool supportsReadInto() const { return false; }

    /// `supportsReadInto`, and the format reads with the default serializations, which are what
    /// the caller's columns (`header.cloneEmptyColumns`) use. Custom ones (`setSerializationHints`)
    /// would make `read` create e.g. sparse columns instead.
    bool canReadInto() const;

    void resetParser() override;

protected:
    /** Read next row and append it to the columns.
      * If no more rows - return false.
      */
    virtual bool readRow(MutableColumns & columns, RowReadExtension & extra) = 0;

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

    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }

    void setRowsReadBefore(size_t rows) override { total_rows = rows; }
    void setSerializationHints(const SerializationInfoByName & hints) override;

    Serializations serializations;

private:
    void readPrefixIfNeeded();

    /// Shared row loop of `read` and `readInto`. Sets `only_count` if it counted rows instead of reading them.
    size_t readRows(MutableColumns & columns, bool & only_count);

    Params params;

    size_t total_rows = 0;
    size_t num_errors = 0;
    bool prefix_read = false;

    BlockMissingValues block_missing_values;
    size_t approx_bytes_read_for_chunk = 0;
    bool got_connection_exception = false;
};

}
