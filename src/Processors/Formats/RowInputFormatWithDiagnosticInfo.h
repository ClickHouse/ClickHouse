#pragma once

#include <Processors/Formats/IRowInputFormat.h>
#include <IO/ReadBuffer.h>
#include <limits>


namespace DB
{

class RowInputFormatWithDiagnosticInfo : public IRowInputFormat
{
public:
    RowInputFormatWithDiagnosticInfo(SharedHeader header_, ReadBuffer & in_, const Params & params_);

    std::pair<String, String> getDiagnosticAndRawDataImpl(bool is_errors_record, size_t bytes_read_before_buffer = 0);
    String getDiagnosticInfo() override;
    std::pair<String, String> getDiagnosticAndRawData() override;

    void resetParser() override;

protected:
    void updateDiagnosticInfo();
    /// The same as if `updateDiagnosticInfo` was called at the start of every row of a batch of rows
    /// that have been read from the buffer without refilling it. The offsets are from the start of the buffer.
    void updateDiagnosticInfoAfterBatch(size_t rows, size_t offset_of_previous_row, size_t offset_of_last_row);
    bool deserializeFieldAndPrintDiagnosticInfo(const String & col_name, const DataTypePtr & type, IColumn & column,
                                                WriteBuffer & out, size_t file_column);

    /// True when `syncAfterError` has already consumed the row-between delimiter before the next row,
    /// so `readRow` must not expect it again.
    bool row_between_delimiter_already_skipped = false;

    /// Print diagnostics for the row at the current position; `row_number` is its 1-based number
    /// (during diagnostics `getRowNum` already counts the failed row).
    /// `is_row_between_delimiter_already_skipped` is true when the delimiter before this row was already
    /// consumed by error recovery, so the replay must not expect it.
    virtual bool parseRowAndPrintDiagnosticInfo(MutableColumns & columns, WriteBuffer & out, size_t row_number,
                                                bool is_row_between_delimiter_already_skipped) = 0;
    virtual void tryDeserializeField(const DataTypePtr & type, IColumn & column, size_t file_column) = 0;
    virtual bool isGarbageAfterField(size_t after_input_pos_idx, ReadBuffer::Position pos) = 0;
    /// Replaces the buffer and keeps the parse state.
    virtual void switchReadBuffer(ReadBuffer & in_) = 0;

private:
    /// How many bytes were read, not counting those still in the buffer.
    size_t bytes_read_at_start_of_buffer_on_current_row = 0;
    size_t bytes_read_at_start_of_buffer_on_prev_row = 0;

    size_t offset_of_current_row = std::numeric_limits<size_t>::max();
    size_t offset_of_prev_row = std::numeric_limits<size_t>::max();

    bool current_row_between_delimiter_already_skipped = false;
    bool prev_row_between_delimiter_already_skipped = false;

    /// For alignment of diagnostic info.
    size_t max_length_of_column_name = 0;
    size_t max_length_of_data_type_name = 0;
};

}
