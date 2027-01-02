#include <Processors/Formats/RowInputFormatWithDiagnosticInfo.h>
#include <Formats/verbosePrintString.h>
#include <IO/Operators.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <DataTypes/IDataType.h>
#include <base/scope_guard.h>

#include <cstdint>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

static String alignedName(const String & name, size_t max_length)
{
    size_t spaces_count = max_length >= name.size() ? max_length - name.size() : 0;
    return name + ", " + std::string(spaces_count, ' ');
}


RowInputFormatWithDiagnosticInfo::RowInputFormatWithDiagnosticInfo(SharedHeader header_, ReadBuffer & in_, const Params & params_)
    : IRowInputFormat(std::move(header_), in_, params_)
{
}

void RowInputFormatWithDiagnosticInfo::updateDiagnosticInfo()
{
    bytes_read_at_start_of_buffer_on_prev_row = bytes_read_at_start_of_buffer_on_current_row;
    bytes_read_at_start_of_buffer_on_current_row = in->count() - in->offset();

    offset_of_prev_row = offset_of_current_row;
    offset_of_current_row = in->offset();
    prev_row_between_delimiter_already_skipped = current_row_between_delimiter_already_skipped;
    current_row_between_delimiter_already_skipped = row_between_delimiter_already_skipped;
}

void RowInputFormatWithDiagnosticInfo::updateDiagnosticInfoAfterBatch(size_t rows, size_t offset_of_previous_row, size_t offset_of_last_row)
{
    const size_t bytes_read_at_start_of_buffer = in->count() - in->offset();

    if (rows > 1)
    {
        bytes_read_at_start_of_buffer_on_prev_row = bytes_read_at_start_of_buffer;
        offset_of_prev_row = offset_of_previous_row;
    }
    else
    {
        bytes_read_at_start_of_buffer_on_prev_row = bytes_read_at_start_of_buffer_on_current_row;
        offset_of_prev_row = offset_of_current_row;
    }

    bytes_read_at_start_of_buffer_on_current_row = bytes_read_at_start_of_buffer;
    offset_of_current_row = offset_of_last_row;
    /// Batches are read only by CSV and TSV, which have no row-between delimiter and whose
    /// `syncAfterError` never sets the recovery flag. Clear the state and the live flag anyway,
    /// so that a reader supporting both features cannot keep it across a batch.
    row_between_delimiter_already_skipped = false;
    prev_row_between_delimiter_already_skipped = false;
    current_row_between_delimiter_already_skipped = false;
}

std::pair<String, String> RowInputFormatWithDiagnosticInfo::getDiagnosticAndRawDataImpl(bool is_errors_record, size_t bytes_read_before_buffer)
{
    WriteBufferFromOwnString out_diag;
    WriteBufferFromOwnString out_data;

    if (in->eof())
        return std::make_pair(
            "Buffer has gone, cannot extract information about what has been parsed.",
            "Buffer has gone, cannot extract information about what has been parsed.");

    const auto & header = getPort().getHeader();
    MutableColumns columns = header.cloneEmptyColumns(serializations);

    auto make_row_not_in_buffer_result = [&]() -> std::pair<String, String>
    {
        out_diag << "Could not print diagnostic info because the row with error is no longer in the read buffer (rare case)\n";
        out_data << "Could not collect raw data because the row with error is no longer in the read buffer (rare case)\n";
        return std::make_pair(out_diag.str(), out_data.str());
    };

    /// It is possible to display detailed diagnostics only if the row with error is still in the read buffer.
    /// The previous row may already have fallen out of the buffer (e.g. if the row with error is the first
    /// row after a buffer refill, or the first row of the input), it is printed only if it is still in the buffer.
    size_t bytes_read_at_start_of_buffer = bytes_read_before_buffer + in->count() - in->offset();
    if (bytes_read_at_start_of_buffer != bytes_read_at_start_of_buffer_on_current_row)
        return make_row_not_in_buffer_result();

    max_length_of_column_name = 0;
    for (size_t i = 0; i < header.columns(); ++i)
        max_length_of_column_name = std::max(header.safeGetByPosition(i).name.size(), max_length_of_column_name);

    max_length_of_data_type_name = 0;
    for (size_t i = 0; i < header.columns(); ++i)
        max_length_of_data_type_name = std::max(header.safeGetByPosition(i).type->getName().size(), max_length_of_data_type_name);

    /// Roll back the cursor to the beginning of the previous or current row and parse all over again. But now we derive detailed information.

    /// No previous row: `offset_of_prev_row` is max, so only the current row is printed even if byte counts match.
    const bool previous_row_in_buffer = bytes_read_at_start_of_buffer_on_prev_row == bytes_read_at_start_of_buffer;
    if (!is_errors_record && previous_row_in_buffer && offset_of_prev_row <= in->buffer().size())
    {
        in->position() = in->buffer().begin() + offset_of_prev_row;

        const size_t row_number = getRowNum() - 1;
        out_diag << "\nRow " << row_number << ":\n";
        if (!parseRowAndPrintDiagnosticInfo(columns, out_diag, row_number, prev_row_between_delimiter_already_skipped))
        {
            /// The previous row can be a tolerated malformed row; still print the current row
            /// if it is still in the read buffer. `count() - offset()` is `BufferBase::bytes`,
            /// and `bytes_read_before_buffer` is 0 here (`!is_errors_record`).
            const bool current_row_in_buffer = offset_of_current_row <= in->buffer().size()
                && bytes_read_at_start_of_buffer_on_current_row == in->count() - in->offset();
            if (!current_row_in_buffer)
                return make_row_not_in_buffer_result();

            columns = header.cloneEmptyColumns(serializations);
            in->position() = in->buffer().begin() + offset_of_current_row;
        }
    }
    else
    {
        if (in->buffer().size() < offset_of_current_row)
        {
            out_diag << "Could not print diagnostic info because parsing of data hasn't started.\n";
            out_data << "Could not collect raw data because parsing of data hasn't started.\n";
            return std::make_pair(out_diag.str(), out_data.str());
        }

        in->position() = in->buffer().begin() + offset_of_current_row;
    }

    char * data = in->position();
    while (data < in->buffer().end() && *data != '\n' && *data != '\r' && *data != '\0')
    {
        out_data << *data;
        ++data;
    }

    const size_t row_number = getRowNum();
    out_diag << "\nRow " << row_number << ":\n";
    parseRowAndPrintDiagnosticInfo(columns, out_diag, row_number, current_row_between_delimiter_already_skipped);
    out_diag << "\n";

    return std::make_pair(out_diag.str(), out_data.str());
}

String RowInputFormatWithDiagnosticInfo::getDiagnosticInfo()
{
    auto diagnostic_and_raw_data = getDiagnosticAndRawDataImpl(false);
    return std::get<0>(diagnostic_and_raw_data);
}

std::pair<String, String> RowInputFormatWithDiagnosticInfo::getDiagnosticAndRawData()
{
    /// `syncAfterError` continues from the current position of `in`, so `in` must not be moved or refilled here.
    ReadBuffer & original_buf = *in;
    ReadBufferFromMemory data(original_buf.buffer().begin(), original_buf.buffer().size());
    data.position() += original_buf.offset();
    PeekableReadBuffer replay_buf(data);

    switchReadBuffer(replay_buf);
    SCOPE_EXIT(switchReadBuffer(original_buf));

    return getDiagnosticAndRawDataImpl(/*is_errors_record=*/ true, original_buf.count() - original_buf.offset());
}

bool RowInputFormatWithDiagnosticInfo::deserializeFieldAndPrintDiagnosticInfo(const String & col_name,
                                                                              const DataTypePtr & type,
                                                                              IColumn & column,
                                                                              WriteBuffer & out,
                                                                              size_t file_column)
{
    out << "Column " << file_column << ", " << std::string((file_column < 10 ? 2 : file_column < 100 ? 1 : 0), ' ')
        << "name: " << alignedName(col_name, max_length_of_column_name)
        << "type: " << alignedName(type->getName(), max_length_of_data_type_name);

    auto * prev_position = in->position();
    const size_t prev_count = in->count();
    std::exception_ptr exception;

    try
    {
        tryDeserializeField(type, column, file_column);
    }
    catch (...)
    {
        exception = std::current_exception();
    }
    auto * curr_position = in->position();

    /// After a refill, or a rollback to the own memory of `PeekableReadBuffer`, the positions are in different buffers.
    const auto count_diff = static_cast<std::ptrdiff_t>(in->count()) - static_cast<std::ptrdiff_t>(prev_count);
    if (count_diff != reinterpret_cast<std::intptr_t>(curr_position) - reinterpret_cast<std::intptr_t>(prev_position))
    {
        out << "Could not print the parsed text because the read buffer was refilled (rare case)\n";
        return false;
    }

    if (curr_position < prev_position)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parsing is non-deterministic.");

    if (isNativeNumber(type) || isDate(type) || isDateTime(type) || isDateTime64(type))
    {
        /// An empty string instead of a value.
        if (curr_position == prev_position)
        {
            out << "ERROR: text ";
            verbosePrintString(prev_position, std::min(prev_position + 10, in->buffer().end()), out);
            out << " is not like " << type->getName() << "\n";
            return false;
        }
    }

    out << "parsed text: ";
    verbosePrintString(prev_position, curr_position, out);

    if (exception)
    {
        if (type->getName() == "DateTime")
            out << "ERROR: DateTime must be in YYYY-MM-DD hh:mm:ss or NNNNNNNNNN (unix timestamp, exactly 10 digits) format.\n";
        else if (type->getName() == "Date")
            out << "ERROR: Date must be in YYYY-MM-DD format.\n";
        else
            out << "ERROR\n";
        // Print exception message
        out << getExceptionMessage(exception, false) << '\n';
        return false;
    }

    out << "\n";

    if (type->haveMaximumSizeOfValue())
    {
        if (isGarbageAfterField(file_column, curr_position))
        {
            out << "ERROR: garbage after " << type->getName() << ": ";
            verbosePrintString(curr_position, std::min(curr_position + 10, in->buffer().end()), out);
            out << "\n";

            if (type->getName() == "DateTime")
                out << "ERROR: DateTime must be in YYYY-MM-DD hh:mm:ss or NNNNNNNNNN (unix timestamp, exactly 10 digits) format.\n";
            else if (type->getName() == "Date")
                out << "ERROR: Date must be in YYYY-MM-DD format.\n";

            return false;
        }
    }

    return true;
}

void RowInputFormatWithDiagnosticInfo::resetParser()
{
    IRowInputFormat::resetParser();
    bytes_read_at_start_of_buffer_on_current_row = 0;
    bytes_read_at_start_of_buffer_on_prev_row = 0;
    offset_of_current_row = std::numeric_limits<size_t>::max();
    offset_of_prev_row = std::numeric_limits<size_t>::max();
    current_row_between_delimiter_already_skipped = false;
    prev_row_between_delimiter_already_skipped = false;
    row_between_delimiter_already_skipped = false;
    max_length_of_column_name = 0;
    max_length_of_data_type_name = 0;
}


}
